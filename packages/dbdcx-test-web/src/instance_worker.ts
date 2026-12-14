// An instance worker: one instance of the extension on the shared memory, in a thread of its own. The owner
// initializes the heap and reserves threads; an attached instance attaches to one. The host worker then calls its
// exports, one call at a time.

import { errorText } from './errors';
import { preview1 } from './preview1';
import {
    type CoreValue,
    type FromInstance,
    type HostArgument,
    type ToInstance,
    type WorkerScope,
    YIELD_FLAG,
} from './protocol';

const scope = self as unknown as WorkerScope<ToInstance, FromInstance>;

/// A function that the extension imports, whatever its arguments.
type HostFunction = (...args: never[]) => number | void;
type Export = (...args: CoreValue[]) => number | undefined;

let exports: Record<string, Export> = {};
let reservation: { startArgument: number | null } | null = null;
let lastThreadId = 0;

function instantiate(message: Extract<ToInstance, { type: 'init' }>): WebAssembly.Instance {
    const signal = new Int32Array(message.channel);
    // Calls a function of the host synchronously: post it and wait until the host worker has run it
    const call = (name: string, ...args: HostArgument[]): number => {
        Atomics.store(signal, 0, 0);
        scope.postMessage({ type: 'import', name, args });
        Atomics.wait(signal, 0, 0);
        if (Atomics.load(signal, 0) !== 1) throw new Error(`${name} failed`);
        return signal[1];
    };
    const hostFunctions: Record<string, Record<string, HostFunction>> = {};
    for (const { module, name } of WebAssembly.Module.imports(message.module)) {
        // The functions of the host, which finds them by their names
        if (module.startsWith('dbdcx:runtime/')) {
            const functions = (hostFunctions[module] ??= {});
            functions[name] = (...args: CoreValue[]) => call('callImport', module, name, args);
        }
        if (!module.startsWith('[export]')) continue;
        // Those for the resources of the extension: `[resource-new]executor` of `[export]<interface>` etc.
        const [, operation, resource] = /^\[resource-(new|rep|drop)\](.+)$/.exec(name) ?? [];
        const interfaceName = module.slice('[export]'.length);
        // The type of the resource in the table of the host: `resource_id` of the host core
        const id = `${interfaceName}#${resource}`;
        const functions = (hostFunctions[module] ??= {});
        if (operation === 'new') functions[name] = (address: number) => call('resource_new', id, address);
        else if (operation === 'rep') functions[name] = (handle: number) => call('resource_rep', id, handle);
        else if (operation === 'drop') {
            // The extension drops a resource that it did not return
            const destructor = `${interfaceName}#[dtor]${resource}`;
            functions[name] = (handle: number) => void exports[destructor](call('resource_remove', id, handle));
        }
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
        ...hostFunctions,
        'dbdcx:runtime/scheduler@0.1.0': { 'should-yield': () => Atomics.load(signal, YIELD_FLAG) },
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
            scope.postMessage({ type: 'ready' });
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
