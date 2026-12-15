// An instance worker: one instance of the component of the extension, transpiled by jco, in a thread of its own. The
// host worker creates its resources, calls their functions and drops them, one call at a time.

import * as wasi from '@bytecodealliance/preview2-shim';

import { errorText } from './errors';
import { type FromInstance, LENGTH, Outcome, type ToInstance, type WorkerScope, YIELD_FLAG, decode } from './protocol';

const scope = self as unknown as WorkerScope<ToInstance, FromInstance>;

/// The symbol of destructors, as jco takes it: not every browser has `Symbol.dispose`
const dispose: typeof Symbol.dispose = Symbol.dispose ?? Symbol.for('dispose');

/// A resource of the extension, as jco makes it: its functions are methods, its destructor is `dispose`.
type Resource = Record<string | symbol, (...args: unknown[]) => unknown>;
type Constructor = new (...args: unknown[]) => Resource;
/// The exports of the component by interface, with the classes of their resources.
type Exports = Record<string, Record<string, Constructor>>;

let exports: Exports = {};
const resources = new Map<number, Resource>();
let lastHandle = 0;

/// The functions of the host by interface, as jco calls them, and their names in the WIT.
const HOST_FUNCTIONS: Record<string, Record<string, string>> = {
    'dbdcx:runtime/tasks': { produceMorsel: 'produce-morsel', takeResult: 'take-result' },
    'dbdcx:runtime/http': { start: 'start', getResponse: 'get-response', readBody: 'read-body', close: 'close' },
    'dbdcx:runtime/secrets': { read: 'read' },
    'dbdcx:runtime/logging': { log: 'log' },
    'dbdcx:functions/execution': { reportMetrics: 'report-metrics' },
};

/// The resources of the host, with their methods. Their handles are those of the host.
const HOST_RESOURCES: Record<string, Record<string, string>> = {
    RandomReader: { opened: 'opened', size: 'size', startRead: 'start-read' },
    PendingRead: { get: 'get' },
    StreamReader: { opened: 'opened', next: 'next', startSkip: 'start-skip' },
    PendingSkip: { get: 'get' },
};

/// `random-reader` for `RandomReader`.
const kebab = (name: string) => name.replace(/[A-Z]/g, (letter, at) => (at > 0 ? '-' : '') + letter.toLowerCase());
/// `monotonicClock` for `monotonic-clock`.
const camel = (name: string) => name.replace(/-([a-z])/g, (_, letter: string) => letter.toUpperCase());

function imports(channel: SharedArrayBuffer, data: SharedArrayBuffer): Record<string, unknown> {
    const signal = new Int32Array(channel);
    // Calls a function of the host synchronously: post it and wait until the host worker has run it
    const call = (name: string, args: unknown[]): unknown => {
        Atomics.store(signal, 0, 0);
        scope.postMessage({ type: 'import', name, args });
        Atomics.wait(signal, 0, 0);
        const outcome = Atomics.load(signal, 0) as Outcome;
        const value = decode(data, Atomics.load(signal, LENGTH));
        if (outcome === Outcome.Err) throw { payload: value };
        if (outcome === Outcome.Trap) throw new Error(`${name}: ${String(value)}`);
        return value;
    };
    const interfaces: Record<string, Record<string, unknown>> = {};
    for (const [name, functions] of Object.entries(HOST_FUNCTIONS)) {
        interfaces[name] = Object.fromEntries(
            Object.entries(functions).map(([js, wit]) => [js, (...args: unknown[]) => call(`${name}#${wit}`, args)]),
        );
    }
    // The resources of external sources are handles of the host, which jco wraps
    const sources = 'dbdcx:runtime/external-sources';
    type HostClass = new (handle: number) => { handle: number };
    const classes: Record<string, HostClass> = {};
    // What starts something returns a resource
    const started: Record<string, string> = { startRead: 'PendingRead', startSkip: 'PendingSkip' };
    for (const [className, methods] of Object.entries(HOST_RESOURCES)) {
        const resource = kebab(className);
        class HostResource {
            constructor(readonly handle: number) {}
            [dispose]() {
                call(`${sources}#[resource-drop]${resource}`, [this.handle]);
            }
        }
        for (const [js, wit] of Object.entries(methods)) {
            Object.defineProperty(HostResource.prototype, js, {
                value(this: HostResource, ...args: unknown[]) {
                    const value = call(`${sources}#[method]${resource}.${wit}`, [this.handle, ...args]);
                    return started[js] ? new classes[started[js]](value as number) : value;
                },
            });
        }
        classes[className] = HostResource;
    }
    const open = (className: string, wit: string) => (binding: number, index: number) =>
        new classes[className](call(`${sources}#${wit}`, [binding, index]) as number);
    interfaces[sources] = {
        ...classes,
        openRandomReader: open('RandomReader', 'open-random-reader'),
        openStreamReader: open('StreamReader', 'open-stream-reader'),
    };
    interfaces['dbdcx:runtime/scheduler'] = { shouldYield: () => Atomics.load(signal, YIELD_FLAG) === 1 };
    // WASI: `wasi:cli/environment` is `cli.environment` of the shim
    const shim = wasi as unknown as Record<string, Record<string, unknown>>;
    return new Proxy(interfaces, {
        get(target, key: string) {
            const [, pkg, name] = /^wasi:([a-z-]+)\/([a-z-]+)/.exec(key) ?? [];
            return pkg ? shim[pkg]?.[camel(name)] : target[key];
        },
    });
}

async function instantiate(message: Extract<ToInstance, { type: 'init' }>): Promise<Exports> {
    const { instantiate } = (await import(/* @vite-ignore */ new URL('extension.js', message.url).href)) as {
        instantiate: (
            getCoreModule: (name: string) => Promise<WebAssembly.Module>,
            imports: Record<string, unknown>,
            instantiateCore: (module: WebAssembly.Module, imports: WebAssembly.Imports) => WebAssembly.Instance,
        ) => Promise<Exports>;
    };
    // Compiled and instantiated synchronously, which workers may: WebKit can fail to wake an idle worker when
    // WebAssembly.compile is done
    const getCoreModule = async (name: string) =>
        new WebAssembly.Module(await (await fetch(new URL(name, message.url))).arrayBuffer());
    return instantiate(getCoreModule, imports(message.channel, message.data), (module, imports) => {
        return new WebAssembly.Instance(module, imports);
    });
}

function create(message: Extract<ToInstance, { type: 'create' }>): number {
    const { create } = message;
    let resource: Resource;
    if ('kind' in create) {
        const kind = create.kind === 'scalar' ? exports.scalarFunction : exports.tableFunction;
        resource = new kind[create.resource === 'planner' ? 'Planner' : 'Executor'](create.bytes);
    } else {
        const name = create.resource === 'worker' ? 'Worker' : 'MorselGenerator';
        resource = new exports.taskExecution[name](create.body, create.bytes);
    }
    resources.set(++lastHandle, resource);
    return lastHandle;
}

function resource(handle: number): Resource {
    const found = resources.get(handle);
    if (!found) throw new Error(`there is no resource ${handle}`);
    return found;
}

/// Calls the function of a resource: `describe` of a planner, `run` of the others.
function call(message: Extract<ToInstance, { type: 'call' }>): unknown {
    const target = resource(message.handle);
    const name = 'describe' in target ? 'describe' : 'run';
    return target[message.resume ? `${name}Resume` : name]();
}

async function handle(message: ToInstance): Promise<void> {
    switch (message.type) {
        case 'init':
            exports = await instantiate(message);
            scope.postMessage({ type: 'ready' });
            return;
        case 'create':
            scope.postMessage({ type: 'done', id: message.id, value: create(message) });
            return;
        case 'call':
            scope.postMessage({ type: 'done', id: message.id, value: call(message) });
            return;
        case 'drop':
            resource(message.handle)[dispose]();
            resources.delete(message.handle);
            scope.postMessage({ type: 'done', id: message.id, value: undefined });
            return;
    }
}

scope.onmessage = ({ data }) => {
    handle(data).catch(error => {
        const id = 'id' in data ? data.id : -1;
        scope.postMessage({ type: 'failed', id, error: errorText(error) });
    });
};
