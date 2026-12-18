// The page of `dbdcx_browser_test`: the tests of an extension in another repository. They are modules that the driver
// serves next to this bundle, so such a repository needs neither npm nor a bundler.

import { assert, assertEqual } from './assert';
import { type RunSummary, TestHost } from './index';
import { runMocha } from './mocha';
import type { TableArgument, Value } from './protocol';

/// A call of a table function of the extension.
export interface TableCall {
    /// The selector of the function
    name: string;
    arguments?: TableArgument[];
    /// The instances of the extension, each in a Web Worker; 3 by default
    instances?: number;
    /// The most workers at a time; 8 by default
    parallelism?: number;
    /// Asks every running call of the extension to yield once this many ran at the same time; never by default
    yieldWhenRunning?: number;
}

export interface TableResult extends RunSummary {
    /// The values as text, null for NULL; rows of different workers have no order
    rows: (string | null)[][];
}

/// A call of a scalar function of the extension on rows of arguments.
export interface ScalarCall {
    /// The selector of the function
    name: string;
    /// The arguments of each row, which are its varying arguments
    rows: Value[][];
    /// The arguments of the next parameters, constants for every row, e.g. options
    constants?: Value[];
    /// The instances of the extension, each in a Web Worker; 3 by default
    instances?: number;
    /// The most workers at a time; 8 by default
    parallelism?: number;
    /// Asks every running call of the extension to yield once this many ran at the same time; never by default
    yieldWhenRunning?: number;
}

export interface ScalarResult extends RunSummary {
    /// The result of each row as text, null for NULL, in the order of the rows
    results: (string | null)[];
}

/// What a test module gets: it exports by default a function of this that defines tests with Mocha.
export interface TestContext {
    /// Runs a call to its end; rejects with the error of the extension. The arguments are bound to the parameters of the
    /// function in the manifest, as hosts bind them: a value gets the type of its parameter, as SQL converts it, and
    /// optional parameters may be left out.
    run(call: TableCall): Promise<TableResult>;
    /// The same for a scalar function.
    scalar(call: ScalarCall): Promise<ScalarResult>;
    /// The URL of the server of the test, if it has one
    server: string | null;
    assert: typeof assert;
    assertEqual: typeof assertEqual;
}

const base = new URL('./', location.href).href;

runMocha(async () => {
    const response = await fetch(new URL('tests.json', base));
    const { tests, server }: { tests: string[]; server: string | null } = await response.json();
    const host = new TestHost();
    const run = (call: TableCall) =>
        host.run<TableResult>('runTableCall', {
            extension: new URL('extension.wasm', base).href,
            base,
            instances: 3,
            parallelism: 8,
            arguments: [],
            ...call,
        });
    const scalar = (call: ScalarCall) =>
        host.run<ScalarResult>('runScalarCall', {
            extension: new URL('extension.wasm', base).href,
            base,
            instances: 3,
            parallelism: 8,
            ...call,
        });
    const context: TestContext = { run, scalar, server, assert, assertEqual };
    for (const test of tests) {
        const module: { default(context: TestContext): void } = await import(/* @vite-ignore */ new URL(test, base).href);
        module.default(context);
    }
});
