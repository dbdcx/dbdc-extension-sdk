// The extension in a browser: its instances on one shared WebAssembly.Memory, as an engine of the host module.
//
// The owner is initialized once; further instances attach to threads that the owner reserves (worker contract,
// Threads And Stacks). The host module calls `callStep` on any instance; the extension's HTTP imports call back into
// the host module's table. Requests to http://mock/pages/<n> are served from the static pages of the test site.

const STACK_BYTES = 256 * 1024;
const ENOSYS = 52;

/// The limited preview1 services of the worker contract: clocks, randomness, empty arguments and environment,
/// discarded output; everything else is ENOSYS.
function preview1(module, view) {
    const services = {
        clock_time_get: (_id, _precision, out) => {
            const nanos = BigInt(Math.round((performance.timeOrigin + performance.now()) * 1e6));
            view().setBigUint64(out >>> 0, nanos, true);
            return 0;
        },
        random_get: (pointer, length) => {
            // getRandomValues refuses shared buffers: fill a copy
            const bytes = crypto.getRandomValues(new Uint8Array(length >>> 0));
            new Uint8Array(view().buffer, pointer >>> 0, length >>> 0).set(bytes);
            return 0;
        },
        fd_write: (_fd, iovs, count, written) => {
            const memory = view();
            let total = 0;
            for (let i = 0; i < count; i++) total += memory.getUint32((iovs >>> 0) + i * 8 + 4, true);
            memory.setUint32(written >>> 0, total, true);
            return 0;
        },
        environ_sizes_get: (count, size) => (view().setUint32(count >>> 0, 0, true), view().setUint32(size >>> 0, 0, true), 0),
        args_sizes_get: (count, size) => (view().setUint32(count >>> 0, 0, true), view().setUint32(size >>> 0, 0, true), 0),
        environ_get: () => 0,
        args_get: () => 0,
        sched_yield: () => 0,
        proc_exit: code => {
            throw new Error(`the worker called proc_exit(${code})`);
        },
    };
    const imports = {};
    for (const { module: name, name: field } of WebAssembly.Module.imports(module)) {
        if (name === 'wasi_snapshot_preview1') imports[field] = services[field] ?? (() => ENOSYS);
    }
    return imports;
}

class Instance {
    constructor(instance) {
        this.exports = instance.exports;
        this.result = this.exports.dbdcx_worker_alloc(16) >>> 0;
        if (this.result === 0) throw new Error('no memory for the result record');
        this.yieldFlag = this.exports.dbdcx_worker_yield_flag?.() >>> 0 ?? 0;
    }
}

export class Extension {
    static async load(url, host, { attached = 2, base = location.href } = {}) {
        const bytes = new Uint8Array(await (await fetch(url)).arrayBuffer());
        const module = await WebAssembly.compile(bytes);
        const [initial, maximum] = host.memoryLimits(bytes);
        const memory = new WebAssembly.Memory({ initial, maximum, shared: true });
        return new Extension(module, memory, host, base).#start(attached);
    }

    constructor(module, memory, host, base) {
        this.module = module;
        this.memory = memory;
        this.base = base;
        this.reservation = null;
        this.lastThreadId = 0;
        const view = () => new DataView(memory.buffer);
        this.imports = {
            env: { memory },
            wasi: {
                'thread-spawn': startArgument => {
                    // Only within a reservation, and only once
                    if (!this.reservation || this.reservation.startArgument !== null || startArgument === 0) return -1;
                    this.reservation.startArgument = startArgument >>> 0;
                    return ++this.lastThreadId;
                },
            },
            wasi_snapshot_preview1: preview1(module, view),
            'dbdcx:worker/http': {
                start: host.http_start,
                ready: host.http_ready,
                body_ready: host.http_ready,
                subscribe_response: host.http_subscribe,
                subscribe_body: host.http_subscribe,
                pollable_drop: () => {},
                take_response: host.http_take_response,
                read_body: host.http_read_body,
                drop: host.http_drop,
            },
        };
        this.list = [];
        this.threads = [];
    }

    async #start(attached) {
        const owner = await WebAssembly.instantiate(this.module, this.imports);
        owner.exports._initialize();
        this.list.push(new Instance(owner));
        for (let i = 0; i < attached; i++) {
            this.reservation = { startArgument: null };
            const handle = owner.exports.dbdcx_thread_create(STACK_BYTES) >>> 0;
            const { startArgument } = this.reservation;
            this.reservation = null;
            if (handle === 0 || startArgument === null) throw new Error('reserving a thread failed');
            const threadId = this.lastThreadId;
            const instance = await WebAssembly.instantiate(this.module, this.imports);
            instance.exports.dbdcx_thread_attach(startArgument);
            this.list.push(new Instance(instance));
            this.threads.push({ handle, threadId, startArgument, instance: this.list.length - 1 });
        }
        return this;
    }

    get instances() {
        return this.list.length;
    }

    callStep(instance, operation, handle, input, length) {
        const target = this.list[instance];
        return target.exports.dbdcx_worker_step(operation, handle, input, length, target.result);
    }

    resultRecord(instance) {
        return this.list[instance].result;
    }

    alloc(instance, size) {
        return this.list[instance].exports.dbdcx_worker_alloc(size) >>> 0;
    }

    free(instance, pointer) {
        this.list[instance].exports.dbdcx_worker_free(pointer);
    }

    yieldFlag(instance) {
        return this.list[instance].yieldFlag;
    }

    /// Sends a request of the extension; mock pages come from the static site.
    async fetch(method, url) {
        const page = /^http:\/\/mock\/pages\/(\d+)$/.exec(url);
        const target = page ? new URL(`pages/${page[1]}.txt`, this.base) : new URL(url);
        const response = await fetch(target, { method });
        return { status: response.status, body: new Uint8Array(await response.arrayBuffer()) };
    }

    /// Runs the exit path of every reserved thread and joins it.
    release() {
        const owner = this.list[0].exports;
        for (const thread of this.threads) {
            this.list[thread.instance].exports.wasi_thread_start(thread.threadId, thread.startArgument);
            if (owner.dbdcx_thread_join(thread.handle) !== 0) throw new Error('joining a reserved thread failed');
        }
        this.threads = [];
    }
}
