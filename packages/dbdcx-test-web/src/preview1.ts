// The limited preview1 services of the runtime contract: clocks, randomness, empty arguments and environment,
// discarded output; every other function returns ENOSYS.

const ENOSYS = 52;

type Service = (...args: never[]) => number | void;

export function preview1(module: WebAssembly.Module, memory: WebAssembly.Memory): Record<string, Service> {
    // A fresh view per call: the buffer changes when the memory grows
    const view = () => new DataView(memory.buffer);
    const zeros = (count: number, size: number) => {
        view().setUint32(count >>> 0, 0, true);
        view().setUint32(size >>> 0, 0, true);
        return 0;
    };
    const services: Record<string, Service> = {
        clock_time_get: (_id: number, _precision: bigint, out: number) => {
            const nanos = BigInt(Math.round((performance.timeOrigin + performance.now()) * 1e6));
            view().setBigUint64(out >>> 0, nanos, true);
            return 0;
        },
        random_get: (pointer: number, length: number) => {
            // getRandomValues refuses shared buffers: fill a copy
            const bytes = crypto.getRandomValues(new Uint8Array(length >>> 0));
            new Uint8Array(memory.buffer, pointer >>> 0, length >>> 0).set(bytes);
            return 0;
        },
        fd_write: (_fd: number, iovs: number, count: number, written: number) => {
            const memoryView = view();
            let total = 0;
            for (let i = 0; i < count; i++) total += memoryView.getUint32((iovs >>> 0) + i * 8 + 4, true);
            memoryView.setUint32(written >>> 0, total, true);
            return 0;
        },
        environ_sizes_get: zeros,
        args_sizes_get: zeros,
        environ_get: () => 0,
        args_get: () => 0,
        sched_yield: () => 0,
        proc_exit: (code: number) => {
            throw new Error(`the extension called proc_exit(${code})`);
        },
    };
    const imports: Record<string, Service> = {};
    for (const { module: name, name: field } of WebAssembly.Module.imports(module)) {
        if (name === 'wasi_snapshot_preview1') imports[field] = services[field] ?? (() => ENOSYS);
    }
    return imports;
}
