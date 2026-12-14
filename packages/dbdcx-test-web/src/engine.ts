// The engine that the host module drives: the extension's instances, each in an instance worker of its own, on one
// shared WebAssembly.Memory. Calls are promises, so calls on different instances run in parallel. The functions of the
// host that the extension imports arrive here as messages and go into the host module.

import {
    CHANNEL_BYTES,
    type CoreValue,
    type FromInstance,
    type HostArgument,
    type ToInstance,
    YIELD_FLAG,
} from './protocol';

const STACK_BYTES = 256 * 1024;

/// Asks for the threads of all instances back once this many calls ran at the same time.
class YieldTrigger {
    private running = 0;
    private reached = false;

    constructor(private readonly needed: number) {}

    /// Whether every running call should give its thread back.
    started(): boolean {
        this.running++;
        this.reached ||= this.needed > 0 && this.running >= this.needed;
        return this.reached;
    }

    returned(): void {
        this.running--;
    }
}

/// The exports of the host module that the engine needs.
export interface HostModule {
    memoryLimits(module: Uint8Array): Uint32Array;
}

type Pending = { resolve: (message: FromInstance) => void; reject: (error: Error) => void };
type Request = ToInstance extends infer M ? (M extends { id: number } ? Omit<M, 'id'> : never) : never;

/// The instance workers that are not terminated. While the host awaits an answer, the awaiting code is reachable only
/// through the worker's own message handler. Firefox collects such a cycle together with the worker, and the answer
/// never arrives; this set keeps the workers reachable.
const liveWorkers = new Set<InstanceWorker>();

class InstanceWorker {
    readonly worker = new Worker(new URL('./instance_worker.ts', import.meta.url), { type: 'module' });
    readonly channel = new SharedArrayBuffer(CHANNEL_BYTES);
    private readonly pending = new Map<number, Pending>();
    private ready: Pending | null = null;
    private lastId = 0;

    constructor(
        private readonly host: HostModule,
        readonly index: number,
    ) {
        liveWorkers.add(this);
        this.worker.onmessage = ({ data }: MessageEvent<FromInstance>) => this.receive(data);
        this.worker.onerror = event => this.fail(new Error(event.message));
    }

    private receive(message: FromInstance): void {
        if (message.type === 'import') {
            // A function of the host, which the extension calls synchronously: it writes its result into the memory, or
            // returns a number. Wake the instance, also if the function failed
            const functions = this.host as unknown as Record<string, (...args: HostArgument[]) => number | void>;
            const signal = new Int32Array(this.channel);
            let outcome = 1;
            try {
                // Only the functions of an interface ask who calls
                const args = message.name === 'callImport' ? [this.index, ...message.args] : message.args;
                signal[1] = functions[message.name](...args) ?? 0;
            } catch (error) {
                console.error(`${message.name}:`, error);
                outcome = 2;
            }
            Atomics.store(signal, 0, outcome);
            Atomics.notify(signal, 0);
            return;
        }
        if (message.type === 'ready') {
            this.ready?.resolve(message);
            return;
        }
        const pending = this.pending.get(message.id);
        this.pending.delete(message.id);
        if (message.type === 'failed') (pending ?? this.ready)?.reject(new Error(message.error));
        else pending?.resolve(message);
    }

    private fail(error: Error): void {
        this.ready?.reject(error);
        for (const pending of this.pending.values()) pending.reject(error);
        this.pending.clear();
    }

    init(module: WebAssembly.Module, memory: WebAssembly.Memory, role: 'owner' | 'attached', startArgument = 0) {
        return new Promise<FromInstance>((resolve, reject) => {
            this.ready = { resolve, reject };
            const message: ToInstance = { type: 'init', module, memory, channel: this.channel, role, startArgument };
            this.worker.postMessage(message);
        });
    }

    request(message: Request): Promise<FromInstance> {
        const id = ++this.lastId;
        return new Promise((resolve, reject) => {
            this.pending.set(id, { resolve, reject });
            this.worker.postMessage({ ...message, id } as ToInstance);
        });
    }

    /// Asks for the instance back (true), or resets the yield flag.
    setYieldFlag(value: boolean): void {
        Atomics.store(new Int32Array(this.channel), YIELD_FLAG, value ? 1 : 0);
    }

    async call(name: string, args: CoreValue[]): Promise<number> {
        this.setYieldFlag(false);
        const message = await this.request({ type: 'call', name, args });
        return message.type === 'done' ? message.value : 0;
    }

    terminate(): void {
        this.worker.terminate();
        liveWorkers.delete(this);
    }
}

/// Holds every response until `needed` requests were sent, so that many calls wait on HTTP at once whatever the
/// timing. If it never opens, the run hangs and the test fails with its timeout. It has no timer to release responses:
/// a timer also wakes the host worker and so hides hangs of later tests.
class Gate {
    opened: boolean;
    private sent = 0;
    private readonly waiting: (() => void)[] = [];

    constructor(private readonly needed: number) {
        this.opened = needed === 0;
    }

    pass(): Promise<void> {
        if (++this.sent >= this.needed && !this.opened) {
            this.opened = true;
            for (const release of this.waiting.splice(0)) release();
        }
        if (this.opened) return Promise.resolve();
        return new Promise(resolve => this.waiting.push(resolve));
    }
}

interface Thread {
    instance: number;
    handle: number;
    threadId: number;
    startArgument: number;
}

export class Engine {
    private constructor(
        readonly memory: WebAssembly.Memory,
        private readonly workers: InstanceWorker[],
        private readonly threads: Thread[],
        private readonly base: string,
        private readonly gate: Gate,
        private readonly trigger: YieldTrigger,
    ) {}

    /// Loads the extension, initializes the owner and attaches `instances - 1` instances to reserved threads.
    static async create(
        url: string,
        host: HostModule,
        options: { instances: number; base: string; gateRequests?: number; yieldWhenRunning?: number },
    ): Promise<Engine> {
        const bytes = new Uint8Array(await (await fetch(url)).arrayBuffer());
        // Synchronously, which workers may: WebKit can fail to wake an idle worker when WebAssembly.compile is done
        const module = new WebAssembly.Module(bytes);
        const [initial, maximum] = host.memoryLimits(bytes);
        const memory = new WebAssembly.Memory({ initial, maximum, shared: true });
        const owner = new InstanceWorker(host, 0);
        await owner.init(module, memory, 'owner');
        const workers = [owner];
        const threads: Thread[] = [];
        for (let instance = 1; instance < options.instances; instance++) {
            const reserved = await owner.request({ type: 'reserve', stackBytes: STACK_BYTES });
            if (reserved.type !== 'reserved') throw new Error('reserving a thread failed');
            const worker = new InstanceWorker(host, instance);
            await worker.init(module, memory, 'attached', reserved.startArgument);
            workers.push(worker);
            threads.push({ instance, ...reserved });
        }
        const gate = new Gate(options.gateRequests ?? 0);
        const trigger = new YieldTrigger(options.yieldWhenRunning ?? 0);
        return new Engine(memory, workers, threads, options.base, gate, trigger);
    }

    get instances(): number {
        return this.workers.length;
    }

    /// Calls an export of the extension; resolves with its result, or 0.
    async call(instance: number, name: string, args: CoreValue[]): Promise<number> {
        const done = this.workers[instance].call(name, args);
        // The call just reset the flag of its instance: set again, the extension finds the request when it asks
        if (this.trigger.started()) for (const worker of this.workers) worker.setYieldFlag(true);
        try {
            return (await done) >>> 0;
        } finally {
            this.trigger.returned();
        }
    }

    /// Whether the request gate opened because enough requests were sent.
    get gateOpened(): boolean {
        return this.gate.opened;
    }

    /// Sends a request of the extension through the request gate; mock pages come from the static pages of the site.
    /// Without credentials and redirects (runtime contract, HTTP).
    async fetch(
        method: string,
        url: string,
        headers: [string, string][],
        body: Uint8Array<ArrayBuffer>,
    ): Promise<{ status: number; headers: [string, string][]; body: Uint8Array }> {
        await this.gate.pass();
        const page = /^http:\/\/mock\/pages\/(\d+)$/.exec(url);
        const target = page ? new URL(`pages/${page[1]}.txt`, this.base) : new URL(url);
        const response = await fetch(target, {
            method,
            headers,
            // Not even an empty body is allowed in a GET
            body: body.length > 0 ? body : undefined,
            credentials: 'omit',
            redirect: 'error',
        });
        return {
            status: response.status,
            headers: [...response.headers],
            body: new Uint8Array(await response.arrayBuffer()),
        };
    }

    /// Runs the exit path of every reserved thread, joins it and terminates the workers.
    async release(): Promise<void> {
        const owner = this.workers[0];
        for (const thread of this.threads) {
            await this.workers[thread.instance].request({
                type: 'exit',
                threadId: thread.threadId,
                startArgument: thread.startArgument,
            });
            if ((await owner.call('dbdcx_thread_join', [thread.handle])) !== 0) throw new Error('joining failed');
        }
        for (const worker of this.workers) worker.terminate();
    }
}
