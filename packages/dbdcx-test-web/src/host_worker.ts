// The host worker: the host module (dbdcx-test-core compiled to wasm32) and the engine of the extension's instance
// workers. The page sends scenarios; the host module runs them with its scheduler.

import * as host from '../wasm/dbdcx_test_web';
import { Engine } from './engine';
import { errorText } from './errors';
import type { HostRequest, HostResponse, Secret, TableArgument, WorkerScope } from './protocol';

const scope = self as unknown as WorkerScope<HostRequest, HostResponse>;
const ready = load();

/// Loads the host module. Compiled and instantiated synchronously, like the extension (engine.ts).
async function load(): Promise<void> {
    const response = await fetch(new URL('../wasm/dbdcx_test_web_bg.wasm', import.meta.url));
    host.initSync({ module: await response.arrayBuffer() });
}

interface ExtensionArgs {
    extension: string;
    base: string;
    instances: number;
    gateRequests?: number;
    yieldOnDispatch?: boolean;
}

interface CallSiteArgs extends ExtensionArgs {
    name: string;
    /// A scalar function; a table function otherwise
    scalar?: boolean;
    settings: Record<string, number>;
    locals: number;
    inputs?: number[][][];
}

interface TableCallArgs extends ExtensionArgs {
    name: string;
    arguments: TableArgument[];
    settings: Record<string, string>;
    secrets: Record<string, Secret>;
    locals: number;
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
                args.settings,
                args.locals,
                args.inputs ?? [],
            );
            return { ...summary, gateOpened: engine.gateOpened };
        });
    },

    /// A table function with strings or external sources as arguments, string settings and secrets; returns the rows as text.
    runTableCall(args: TableCallArgs) {
        return withEngine(args, async engine => {
            const { name, arguments: values, settings, secrets, locals } = args;
            return await host.runTableCall(engine, name, values, settings, secrets, locals);
        });
    },

    cancelHttpWait(args: ExtensionArgs) {
        return withEngine(args, engine => host.cancelHttpWait(engine));
    },

    resumeOnAnotherInstance(args: ExtensionArgs) {
        return withEngine(args, engine => host.resumeOnAnotherInstance(engine));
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
