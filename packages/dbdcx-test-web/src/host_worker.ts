// The host worker: the host module (dbdcx-test-core compiled to wasm32) and the engine of the extension's instance
// workers. The page sends scenarios; the host module runs them with its scheduler.

import * as host from '../wasm/dbdcx_test_web';
import { Engine } from './engine';
import { errorText } from './errors';
import type { HostRequest, HostResponse, TableArgument, Value, WorkerScope } from './protocol';

const scope = self as unknown as WorkerScope<HostRequest, HostResponse>;
const ready = load();

/// Loads the host module, compiled and instantiated synchronously.
async function load(): Promise<void> {
    const response = await fetch(new URL('../wasm/dbdcx_test_web_bg.wasm', import.meta.url));
    host.initSync({ module: await response.arrayBuffer() });
}

interface ExtensionArgs {
    extension: string;
    base: string;
    instances: number;
    gateRequests?: number;
    yieldWhenRunning?: number;
}

interface CallSiteArgs extends ExtensionArgs {
    name: string;
    /// A scalar function; a table function otherwise
    scalar?: boolean;
    /// BigInts
    arguments?: number[];
    /// The most workers at a time
    parallelism: number;
    inputs?: number[][][];
}

interface FederationArgs extends ExtensionArgs {
    name: string;
    sources: { table?: string; arguments: (string | null)[] }[];
    direct?: boolean;
}

interface TableCallArgs extends ExtensionArgs {
    name: string;
    arguments: TableArgument[];
    /// The most workers at a time
    parallelism: number;
}

interface ScalarCallArgs extends ExtensionArgs {
    name: string;
    /// The arguments of each row
    rows: Value[][];
    /// The arguments of the next parameters, the same for every row
    constants?: Value[];
    /// The most workers at a time
    parallelism: number;
}

async function withEngine<T>(args: ExtensionArgs, run: (engine: Engine) => Promise<T>): Promise<T> {
    const engine = await Engine.create(args.extension, host, args);
    try {
        return await run(engine);
    } finally {
        await engine.release();
    }
}

const scenarios: Record<string, (args: never) => Promise<unknown>> = {
    async environment() {
        return { crossOriginIsolated: self.crossOriginIsolated, sharedMemory: typeof SharedArrayBuffer === 'function' };
    },

    /// A function on the scheduler of the host module. Inputs are lists of batches, batches lists of values.
    runCallSite(args: CallSiteArgs) {
        return withEngine(args, async engine => {
            const summary = await host.runCallSite(
                engine,
                args.name,
                args.scalar ?? false,
                args.arguments ?? [],
                args.parallelism,
                args.inputs ?? [],
            );
            return { ...summary, gateOpened: engine.gateOpened };
        });
    },

    /// A table function with values or external sources as arguments, bound to its parameters in the manifest; returns
    /// the rows as text.
    runTableCall(args: TableCallArgs) {
        return withEngine(args, async engine => {
            const { name, arguments: values, parallelism } = args;
            return await host.runTableCall(engine, name, values, parallelism);
        });
    },

    /// A scalar function on rows of arguments, bound like those of a table function; returns a result for each row as
    /// text.
    runScalarCall(args: ScalarCallArgs) {
        return withEngine(args, async engine => {
            const { name, rows, constants, parallelism } = args;
            return await host.runScalarCall(engine, name, rows, constants ?? [], parallelism);
        });
    },

    federation(args: FederationArgs) {
        return withEngine(args, engine => host.federation(engine, args.name, args.sources, args.direct ?? false));
    },

    cancelHttpWait(args: ExtensionArgs) {
        return withEngine(args, engine => host.cancelHttpWait(engine));
    },
};

scope.onmessage = async ({ data: { id, scenario, args } }) => {
    try {
        await ready;
        const run = scenarios[scenario] as (args: unknown) => Promise<unknown>;
        if (!run) throw new Error(`unknown scenario ${scenario}`);
        scope.postMessage({ id, result: await run(args) });
    } catch (error) {
        scope.postMessage({ id, error: errorText(error) });
    }
};
