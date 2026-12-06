// An instance worker: one instance of the extension on the shared memory, in a thread of its own. The owner
// initializes the heap and reserves threads; an attached instance attaches to one. The host worker then calls its
// exports, one call at a time.

import { errorText } from './errors';
import { preview1 } from './preview1';
import type { FromInstance, ToInstance, WorkerScope } from './protocol';

const scope = self as unknown as WorkerScope<ToInstance, FromInstance>;

/// The imports of `dbdcx:worker/http` and the exports of the host module that implement them.
const HTTP_IMPORTS: Record<string, string> = {
    start: 'http_start',
    ready: 'http_ready',
    body_ready: 'http_ready',
    subscribe_response: 'http_subscribe',
    subscribe_body: 'http_subscribe',
    take_response: 'http_take_response',
    read_body: 'http_read_body',
    drop: 'http_drop',
};

type Export = (...args: number[]) => number | undefined;

let exports: Record<string, Export> = {};
let reservation: { startArgument: number | null } | null = null;
let lastThreadId = 0;

function instantiate(message: Extract<ToInstance, { type: 'init' }>): WebAssembly.Instance {
    const signal = new Int32Array(message.channel, 0, 1);
    const value = new BigInt64Array(message.channel, 8, 1);
    // A synchronous call of the host: post it and wait until the host worker wrote the value
    const hostCall = (name: string, args: number[]): bigint => {
        Atomics.store(signal, 0, 0);
        scope.postMessage({ type: 'import', name, args: args.map(arg => arg >>> 0) });
        Atomics.wait(signal, 0, 0);
        return value[0];
    };
    const http: Record<string, (...args: number[]) => number | bigint | void> = { pollable_drop: () => {} };
    for (const [name, host] of Object.entries(HTTP_IMPORTS)) {
        http[name] = name === 'start' ? (...args) => hostCall(host, args) : (...args) => Number(hostCall(host, args));
    }
    const imports = {
        env: { memory: message.memory },
        wasi: {
            'thread-spawn': (startArgument: number) => {
                // Only within a reservation of the owner, and only once
                if (!reservation || reservation.startArgument !== null || startArgument === 0) return -1;
                reservation.startArgument = startArgument >>> 0;
                return ++lastThreadId;
            },
        },
        wasi_snapshot_preview1: preview1(message.module, message.memory),
        'dbdcx:worker/http': http,
        'dbdcx:worker/secrets': { read: (...args: number[]) => Number(hostCall('secrets_read', args)) },
    };
    // Synchronously, like the compilation in engine.ts
    return new WebAssembly.Instance(message.module, imports as unknown as WebAssembly.Imports);
}

async function handle(message: ToInstance): Promise<void> {
    switch (message.type) {
        case 'init': {
            const instance = instantiate(message);
            exports = instance.exports as unknown as Record<string, Export>;
            if (message.role === 'owner') exports._initialize();
            else exports.dbdcx_thread_attach(message.startArgument);
            const result = (exports.dbdcx_worker_alloc(16) ?? 0) >>> 0;
            const yieldFlag = (exports.dbdcx_worker_yield_flag?.() ?? 0) >>> 0;
            scope.postMessage({ type: 'ready', result, yieldFlag });
            return;
        }
        case 'call':
            scope.postMessage({ type: 'done', id: message.id, value: exports[message.name](...message.args) ?? 0 });
            return;
        case 'reserve': {
            reservation = { startArgument: null };
            const handle = (exports.dbdcx_thread_create(message.stackBytes) ?? 0) >>> 0;
            const { startArgument } = reservation;
            reservation = null;
            if (handle === 0 || startArgument === null) throw new Error('reserving a thread failed');
            scope.postMessage({ type: 'reserved', id: message.id, handle, threadId: lastThreadId, startArgument });
            return;
        }
        case 'exit':
            exports.wasi_thread_start(message.threadId, message.startArgument);
            scope.postMessage({ type: 'done', id: message.id, value: 0 });
            return;
    }
}

scope.onmessage = ({ data }) => {
    handle(data).catch(error => {
        const id = 'id' in data ? data.id : -1;
        scope.postMessage({ type: 'failed', id, error: errorText(error) });
    });
};
