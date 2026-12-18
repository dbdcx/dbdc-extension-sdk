// The engine that the host module drives: the instances of the component of the extension, each in an instance worker of
// its own, with a memory of its own. Calls are promises, so calls on different instances run in parallel. The functions
// of the host that the extension imports arrive here as messages and go into the host module.

import { loadStreaming } from '@dbdcx/loader';

import {
    CHANNEL_BYTES,
    type Create,
    type FromInstance,
    LENGTH,
    MAX_DATA_BYTES,
    Outcome,
    type ToInstance,
    YIELD_FLAG,
    encode,
} from './protocol';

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
    /// Runs a function of the host for an instance: `<interface>#<function>`. Returns `{ok}`, or `{err}` with the error
    /// case of its `result`; throws if the extension made a mistake.
    callImport(instance: number, name: string, args: unknown[]): object;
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
    readonly data = new SharedArrayBuffer(4, { maxByteLength: MAX_DATA_BYTES });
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
            // A function of the host, which the extension calls synchronously: its outcome goes into the channel. Wake
            // the instance, also if the function failed
            const signal = new Int32Array(this.channel);
            let outcome: Outcome;
            let value: unknown;
            try {
                const result = this.host.callImport(this.index, message.name, message.args) as { ok?: unknown; err?: unknown };
                [outcome, value] = 'err' in result ? [Outcome.Err, result.err] : [Outcome.Ok, result.ok];
            } catch (error) {
                console.error(`${message.name}:`, error);
                [outcome, value] = [Outcome.Trap, String(error)];
            }
            Atomics.store(signal, LENGTH, encode(value, this.data));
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

    init(module: WebAssembly.Module) {
        return new Promise<FromInstance>((resolve, reject) => {
            this.ready = { resolve, reject };
            const message: ToInstance = { type: 'init', module, channel: this.channel, data: this.data };
            this.worker.postMessage(message);
        });
    }

    async request(message: Request): Promise<unknown> {
        const id = ++this.lastId;
        const answer = await new Promise<FromInstance>((resolve, reject) => {
            this.pending.set(id, { resolve, reject });
            this.worker.postMessage({ ...message, id } as ToInstance);
        });
        return answer.type === 'done' ? answer.value : undefined;
    }

    /// Asks for the instance back (true), or resets the yield flag.
    setYieldFlag(value: boolean): void {
        Atomics.store(new Int32Array(this.channel), YIELD_FLAG, value ? 1 : 0);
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

export class Engine {
    private constructor(
        /// The file of the extension, whose manifest declares its functions
        readonly component: Uint8Array,
        private readonly workers: InstanceWorker[],
        private readonly base: string,
        private readonly gate: Gate,
        private readonly trigger: YieldTrigger,
    ) {}

    /// Loads the extension, the URL of its component, and sends its code module to an instance worker for each
    /// instance: it is compiled once, while it downloads.
    static async create(
        url: string,
        host: HostModule,
        options: { instances: number; base: string; gateRequests?: number; yieldWhenRunning?: number },
    ): Promise<Engine> {
        const response = await fetch(new URL(url, self.location.href));
        const component = new Uint8Array(await response.clone().arrayBuffer());
        const { module } = await loadStreaming(response);
        const workers = Array.from({ length: options.instances }, (_, index) => new InstanceWorker(host, index));
        await Promise.all(workers.map(worker => worker.init(module)));
        const gate = new Gate(options.gateRequests ?? 0);
        const trigger = new YieldTrigger(options.yieldWhenRunning ?? 0);
        return new Engine(component, workers, options.base, gate, trigger);
    }

    get instances(): number {
        return this.workers.length;
    }

    /// Creates a resource of the extension; resolves with its handle.
    async create(instance: number, create: Create): Promise<number> {
        return (await this.workers[instance].request({ type: 'create', create })) as number;
    }

    /// Calls the function of a resource, or its `-resume`; resolves with what it returned, as jco gives it.
    async call(instance: number, handle: number, resume: boolean): Promise<unknown> {
        const worker = this.workers[instance];
        worker.setYieldFlag(false);
        const done = worker.request({ type: 'call', handle, resume });
        // The call just reset the flag of its instance: set again, the extension finds the request when it asks
        if (this.trigger.started()) for (const worker of this.workers) worker.setYieldFlag(true);
        try {
            return await done;
        } finally {
            this.trigger.returned();
        }
    }

    /// Drops a resource, which cancels its call.
    async drop(instance: number, handle: number): Promise<void> {
        await this.workers[instance].request({ type: 'drop', handle });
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

    /// Terminates the workers.
    release(): void {
        for (const worker of this.workers) worker.terminate();
    }
}
