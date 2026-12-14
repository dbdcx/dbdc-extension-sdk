// The page of `dbdcx_browser_test`: the tests of an extension in another repository. They are modules that the driver
// serves next to this bundle, so such a repository needs neither npm nor a bundler.

import { assert, assertEqual } from './assert';
import { type RunSummary, TestHost } from './index';
import { runMocha } from './mocha';
import type { Secret, TableArgument } from './protocol';

/// A call of a table function of the extension.
export interface TableCall {
    /// The selector of the function
    name: string;
    arguments?: TableArgument[];
    settings?: Record<string, string>;
    /// By their type; the extension can read them
    secrets?: Record<string, Secret>;
    /// The instances of the extension, each in a Web Worker; 3 by default
    instances?: number;
    /// The most workers at a time; 8 by default
    parallelism?: number;
}

export interface TableResult extends RunSummary {
    /// The values as text, null for NULL; rows of different workers have no order
    rows: (string | null)[][];
}

/// What a test module gets: it exports by default a function of this that defines tests with Mocha.
export interface TestContext {
    /// Runs a call to its end; rejects with the error of the extension.
    run(call: TableCall): Promise<TableResult>;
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
            settings: {},
            secrets: {},
            ...call,
        });
    const context: TestContext = { run, server, assert, assertEqual };
    for (const test of tests) {
        const module: { default(context: TestContext): void } = await import(/* @vite-ignore */ new URL(test, base).href);
        module.default(context);
    }
});
