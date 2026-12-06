// The engine that the host module drives: the extension's instances, each in an instance worker of its own, on one
// shared WebAssembly.Memory. Calls are promises, so steps on different instances run in parallel. The extension's
// HTTP imports arrive here as messages and go into the host module.

import { CHANNEL_BYTES, type FromInstance, type ToInstance } from './protocol';

const STACK_BYTES = 256 * 1024;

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
    result = 0;
    yieldFlag = 0;
    private readonly pending = new Map<number, Pending>();
    private ready: Pending | null = null;
    private lastId = 0;

    constructor(private readonly host: HostModule) {
        liveWorkers.add(this);
        this.worker.onmessage = ({ data }: MessageEvent<FromInstance>) => this.receive(data);
        this.worker.onerror = event => this.fail(new Error(event.message));
    }

    private receive(message: FromInstance): void {
        if (message.type === 'import') {
            // A synchronous import of the extension: answer through the channel and wake the instance
            const call = (this.host as unknown as Record<string, (...args: number[]) => unknown>)[message.name];
            const value = call(...message.args);
            new BigInt64Array(this.channel, 8, 1)[0] = typeof value === 'bigint' ? value : BigInt((value as number) ?? 0);
            const signal = new Int32Array(this.channel, 0, 1);
            Atomics.store(signal, 0, 1);
            Atomics.notify(signal, 0);
            return;
        }
        if (message.type === 'ready') {
            this.result = message.result;
            this.yieldFlag = message.yieldFlag;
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

    async call(name: string, args: number[]): Promise<number> {
        const message = await this.request({ type: 'call', name, args });
        return message.type === 'done' ? message.value : 0;
    }

    terminate(): void {
        this.worker.terminate();
        liveWorkers.delete(this);
    }
}

/// Holds every response until `needed` requests were sent, so that many morsels wait on HTTP at once whatever the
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
        private readonly yieldOnDispatch: boolean,
    ) {}

    /// Loads the extension, initializes the owner and attaches `instances - 1` instances to reserved threads.
    static async create(
        url: string,
        host: HostModule,
        options: { instances: number; base: string; gateRequests?: number; yieldOnDispatch?: boolean },
    ): Promise<Engine> {
        const bytes = new Uint8Array(await (await fetch(url)).arrayBuffer());
        // Synchronously, which workers may: WebKit can fail to wake an idle worker when WebAssembly.compile is done
        const module = new WebAssembly.Module(bytes);
        const [initial, maximum] = host.memoryLimits(bytes);
        const memory = new WebAssembly.Memory({ initial, maximum, shared: true });
        const owner = new InstanceWorker(host);
        await owner.init(module, memory, 'owner');
        const workers = [owner];
        const threads: Thread[] = [];
        for (let instance = 1; instance < options.instances; instance++) {
            const reserved = await owner.request({ type: 'reserve', stackBytes: STACK_BYTES });
            if (reserved.type !== 'reserved') throw new Error('reserving a thread failed');
            const worker = new InstanceWorker(host);
            await worker.init(module, memory, 'attached', reserved.startArgument);
            workers.push(worker);
            threads.push({ instance, ...reserved });
        }
        const gate = new Gate(options.gateRequests ?? 0);
        return new Engine(memory, workers, threads, options.base, gate, options.yieldOnDispatch ?? false);
    }

    get instances(): number {
        return this.workers.length;
    }

    resultRecord(instance: number): number {
        return this.workers[instance].result;
    }

    yieldFlag(instance: number): number {
        return this.workers[instance].yieldFlag;
    }

    callStep(instance: number, operation: number, handle: number, input: number, length: number): Promise<number> {
        const worker = this.workers[instance];
        const done = worker.call('dbdcx_worker_step', [operation, handle, input, length, worker.result]);
        // The host core reset the flag before this call: set again, the step finds the request when it checks
        if (this.yieldOnDispatch && worker.yieldFlag !== 0) {
            Atomics.store(new Int32Array(this.memory.buffer), worker.yieldFlag >>> 2, 1);
        }
        return done;
    }

    async alloc(instance: number, size: number): Promise<number> {
        return (await this.workers[instance].call('dbdcx_worker_alloc', [size])) >>> 0;
    }

    free(instance: number, pointer: number): Promise<number> {
        return this.workers[instance].call('dbdcx_worker_free', [pointer]);
    }

    async input(instance: number, handle: number, length: number): Promise<number> {
        return (await this.workers[instance].call('dbdcx_worker_input', [handle, length])) >>> 0;
    }

    /// Whether the request gate opened because enough requests were sent.
    get gateOpened(): boolean {
        return this.gate.opened;
    }

    /// Sends a request of the extension through the request gate; mock pages come from the static pages of the site.
    /// Without credentials and redirects (worker contract, HTTP).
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
