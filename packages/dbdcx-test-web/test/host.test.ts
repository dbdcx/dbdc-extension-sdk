// The browser test host: the host module drives the extension's instances, each in a Web Worker of its own, run by
// @dbdcx/loader. The extensions are the same components that the native test host runs.
//
// No test depends on timing: responses are held until enough requests are in flight, calls spin until enough of them run
// at the same time, and a broken host makes a test fail or time out instead of passing by luck.

import { type RunSummary, TestHost } from '../src/index';
import { assert, assertEqual } from '../src/assert';
import type { TableArgument } from '../src/protocol';

const base = new URL('./', location.href).href;
/// The URL of a test extension (packages/dbdcx-test-extensions), its component.
const extension = (name: string) => new URL(`./extensions/${name}.wasm`, location.href).href;
let host: TestHost;

before(() => {
    host = new TestHost();
});

after(() => host.terminate());

describe('the browser', () => {
    it('is cross-origin isolated, so instance workers can wait for the host', async () => {
        const environment = await host.run<{ crossOriginIsolated: boolean; sharedMemory: boolean }>('environment');
        assert(environment.crossOriginIsolated, 'the host worker is not cross-origin isolated');
        assert(environment.sharedMemory, 'SharedArrayBuffer is missing');
    });
});

describe('query federation', () => {
    type Source = { table?: string; arguments: (string | null)[] };
    type Plan = { dialect: string; schema?: string; table?: string; target?: string[]; nativeTypes: (string | null)[] };
    const run = (sources: Source[], direct = false, name = 'remote_query') =>
        host.run<{ plans: Plan[]; rows?: string[][] }>('federation', {
            extension: extension('federation'), base, instances: 1, name, sources, direct,
        });
    const table = (schema: string, table: string, token = 'test-token'): Source => ({
        table,
        arguments: [null, 'mock://warehouse', 'v_', token, schema],
    });
    const customers = table('sales', 'customers');

    it('passes direct SQL unchanged and retains defaults for unqualified SQL', async () => {
        const sql = 'SELECT text FROM customers';
        const result = await run([{ arguments: [sql, ...customers.arguments.slice(1)] }], true);
        assertEqual(result.rows, [['sales | v_ | ' + sql]], 'original arguments');
        assertEqual(result.plans, [{ dialect: 'postgresql_15', nativeTypes: [null] }], 'all parameters identify the target');
    });

    it('preserves an explicitly empty target selection without credentials', async () => {
        const result = await run([{ table: 'places', arguments: [null, null] }], false, 'public_query');
        assertEqual(result.plans[0].target, [], 'empty selection');
        assertEqual(result.plans[0].schema, 'public', 'known NULL uses the default');
    });

    it('combines two resolved sources and checks the final projection', async () => {
        const result = await run([customers, table('inventory', 'orders')]);
        assertEqual(result.plans[0], {
            dialect: 'postgresql_15', schema: 'sales', table: 'v_customers',
            target: ['connection_url', 'token'], nativeTypes: ['VARCHAR(40)'],
        }, 'table discovery');
        assertEqual(result.plans[1].schema, 'inventory', 'second schema');
        const sql = 'SELECT o.text AS order_text, c.text AS customer_text FROM "sales"."v_customers" c ' +
            'JOIN "inventory"."v_orders" o ON c.text = o.text';
        assertEqual(result.rows, [[sql, 'customer']], 'one execution in projection order');
    });

    it('declines a join across different credentials', async () => {
        const result = await run([customers, table('inventory', 'orders', 'different')]);
        assertEqual(result.plans.length, 2, 'both tables were described');
        assert(result.rows === undefined, 'no executor ran');
    });
});

describe('the host module', () => {
    it('runs the same call on one instance worker or on several', async () => {
        const pages = 24;
        const parallelism = 8;
        const expected = Array.from({ length: pages }, (_, page) => `page ${page}`).sort();
        for (const instances of [1, 2, 4]) {
            const run = await host.run<RunSummary>('runCallSite', {
                extension: extension('scheduler'),
                base,
                instances,
                name: 'fetch_pages',
                arguments: [pages, 0],
                parallelism,
                gateRequests: parallelism,
            });
            assertEqual([...run.outputs].sort(), expected, `every page is emitted once, on ${instances} instances`);
            assertEqual([run.progress, run.workSubmissions, run.workers], [pages, 1, parallelism], 'the reports count every page');
            assert(run.gateOpened, `all ${parallelism} requests were in flight at once`);
            assert(run.maxRunning <= instances, `one call per instance: ${run.maxRunning}`);
            assertEqual(run.liveRequests, 0, 'the extension dropped every request');
            assertEqual(run.liveResources, 0, 'the host dropped every resource');
        }
    });

    it('resumes a call that waits for several requests', async () => {
        const pages = 12;
        const ahead = 4;
        const run = await host.run<RunSummary>('runCallSite', {
            extension: extension('scheduler'),
            base,
            instances: 1,
            name: 'prefetch_pages',
            arguments: [pages, ahead],
            parallelism: 1,
            gateRequests: ahead,
        });
        const expected = Array.from({ length: pages }, (_, page) => `page ${page}`).sort();
        assertEqual([...run.outputs].sort(), expected, 'every page is emitted once');
        assert(run.gateOpened, `${ahead} requests were in flight`);
        assertEqual([run.maxWaiting, run.workers], [1, 1], 'there is only one worker');
        assertEqual(run.liveRequests, 0, 'the extension dropped every request');
    });

    it('runs a submission on multiple instances at the same time', async () => {
        // They spin until the host wants its threads back, and it does only when both run at once
        const run = await host.run<RunSummary>('runCallSite', {
            extension: extension('scheduler'),
            base,
            instances: 2,
            name: 'wait_for_yield_request',
            arguments: [2],
            parallelism: 2,
            yieldWhenRunning: 2,
        });
        assertEqual(run.outputs, ['yielded', 'yielded'], 'both workers finished');
        assertEqual([run.yields, run.metrics['1']], [2, 2], 'each yielded once');
    });

    it('asks a spinning instance worker to yield through should-yield', async () => {
        const run = await host.run<RunSummary>('runCallSite', {
            extension: extension('scheduler'),
            base,
            instances: 1,
            name: 'wait_for_yield_request',
            arguments: [0],
            parallelism: 1,
            yieldWhenRunning: 1,
        });
        assertEqual(run.outputs, ['yielded'], 'it yielded when asked and finished');
        assertEqual([run.yields, run.metrics['1']], [1, 1], 'it yielded once');
    });

    it('submits work based on the previous worker results', async () => {
        for (const instances of [1, 3]) {
            const run = await host.run<RunSummary>('runCallSite', {
                extension: extension('scheduler'),
                base,
                instances,
                name: 'walk_tree',
                arguments: [3],
                parallelism: 4,
            });
            assertEqual([run.workSubmissions, run.outputs.length], [5, 16], 'one submission for each level and one for the end');
            assertEqual(run.outputs.at(-1), 'done', 'the last submission began after all others');
        }
    });

    it('gives shared state to the workers and their results to the executor', async () => {
        for (const instances of [1, 3]) {
            const run = await host.run<RunSummary>('runCallSite', {
                extension: extension('scheduler'),
                base,
                instances,
                name: 'sum_state',
                arguments: [1000, 5],
                parallelism: 2,
            });
            assertEqual(run.outputs, ['499500'], 'the sum of the results of the workers');
        }
    });

    it('passes the errors of the extension on', async () => {
        const call = { extension: extension('scheduler'), base, instances: 1, name: 'no_such_function', parallelism: 1 };
        const error = await host.run('runCallSite', call).then(
            () => null,
            (reason: Error) => reason.message,
        );
        assert(error?.includes('no table function named'), `the error is ${error}`);
    });

    it('runs a call with strings and returns rows', async () => {
        const call = (values: string[]) =>
            host.run<{ columns: string[]; rows: (string | null)[][] }>('runTableCall', {
                extension: extension('arguments'),
                base,
                instances: 2,
                name: 'echo',
                arguments: values,
                parallelism: 1,
            });
        const result = await call(['https://example.com']);
        assertEqual([result.columns, result.rows], [['value'], [['https://example.com'], [null]]], 'the value and a NULL');
        const missing = await call([]).catch((error: Error) => error.message);
        assert(String(missing).includes('argument 1 of echo, text, is missing'), `an argument that is missing: ${missing}`);
    });

    it('keeps what the extension logs', async () => {
        const run = await host.run<RunSummary>('runTableCall', {
            extension: extension('logging'),
            base,
            instances: 2,
            name: 'log',
            arguments: ['naïve'],
            parallelism: 1,
        });
        const logs = [
            ['info', 'planning', '{"message":"for \\"naïve\\""}'],
            ['warning', 'running', '{"text":"naïve"}'],
            ['trace', 'working', '{"message":"on naïve"}'],
            ['trace', 'working', '{"message":"still"}'],
            ['error', 'failed', '{"text":"naïve","retries":2}'],
        ];
        assertEqual(run.logs, logs, 'the events of the planner, the executor and the worker, in order');
    });

    it('reads external sources in ranges and as streams', async () => {
        const call = (name: string, args: TableArgument[]) =>
            host.run<RunSummary & { rows: (string | null)[][] }>('runTableCall', {
                extension: extension('external_sources'),
                base,
                instances: 2,
                name,
                arguments: args,
                parallelism: 2,
            });
        const long = '0123456789'.repeat(10_000);
        const files = [
            { path: 's3://bucket/a.csv', content: 'header\n1' },
            { path: 's3://bucket/b.csv', content: long },
            { path: 's3://bucket/c.csv.gz', content: new TextEncoder().encode(long), sequential: true },
        ];
        const run = await call('read_external_sources', [files]);
        assertEqual(run.columns, ['header'], 'planning read the first source');
        const expected = ['s3://bucket/a.csv: header\n1', `s3://bucket/b.csv: ${long}`, `s3://bucket/c.csv.gz: ${long}`];
        assertEqual(run.rows.map(([row]) => row).sort(), expected, 'every source is read');
        assert(run.externalSourceWaits > 0, 'the workers waited for the sources');
        assertEqual(run.liveExternalSources, 0, 'the extension dropped every reader, stream and read');

        const skipped = await call('read_external_range', [files, 'stream', 7, 0]);
        assertEqual(skipped.rows, [['7:1']], 'the stream skipped the header');
        const missing = await call('read_external_range', [[{ path: 'gone' }], 'random', 0, 1]).catch(
            (error: Error) => error.message,
        );
        assert(String(missing).includes('gone does not exist'), `a missing source: ${missing}`);
        const text = await call('read_external_range', [files, 'stream', '7', 0]).catch((error: Error) => error.message);
        const mismatch = 'argument 3 of read_external_range, offset, is Utf8 and not Int64';
        assert(String(text).includes(mismatch), `text for a BigInt: ${text}`);
    });

    it('runs a scalar function on rows of arguments in the types of its parameters', async () => {
        const run = await host.run<RunSummary & { results: (string | null)[] }>('runScalarCall', {
            extension: extension('simple'),
            base,
            instances: 2,
            name: 'double',
            rows: [[3], [11n], [null]],
            parallelism: 2,
        });
        assertEqual(run.results, ['6', '22', null], 'a result for each row, in order');
    });

    it('gives a scalar function constants after its columns, and NULL for those left out', async () => {
            const call = (constants: unknown[]) =>
                host.run<RunSummary & { results: (string | null)[] }>('runScalarCall', {
                    extension: extension('arguments'),
                    base,
                    instances: 2,
                    name: 'affix',
                    rows: [['a'], [null], ['b']],
                    constants,
                    parallelism: 2,
                });
            assertEqual((await call(['<', '>'])).results, ['<a>', null, '<b>'], 'a prefix and a suffix');
            assertEqual((await call(['<'])).results, ['<a', null, '<b'], 'the suffix left out is NULL');
            const missing = await call([]).catch((error: Error) => error.message);
            assert(String(missing).includes('argument 2 of affix, prefix, is missing'), `no prefix: ${missing}`);
    });

    it('begins the next submission after the previous one finishes', async () => {
        const run = await host.run<RunSummary>('runCallSite', {
            extension: extension('lifecycle'),
            base,
            instances: 3,
            name: 'phases',
            arguments: [2],
            parallelism: 2,
        });
        assertEqual(run.outputs, ['phase 1', 'phase 1', 'phase 2', 'phase 2'], 'the phases ran in order');
    });

    it('infers the schema of a call over HTTP and hands plan data to the execution', async () => {
        const run = await host.run<RunSummary>('runCallSite', {
            extension: extension('lifecycle'),
            base,
            instances: 2,
            name: 'infer_schema',
            parallelism: 1,
        });
        assertEqual(run.columns, ['page 0'], 'the schema comes from the response');
        assertEqual(run.outputs, ['planned page 0'], 'the execution got the plan data');
        assertEqual(run.droppedRequests, 1, 'only planning sent a request');
        assertEqual(run.liveRequests, 0, 'the extension dropped every request');
    });

    it('waits on HTTP before, during and after work', async () => {
        const run = await host.run<RunSummary>('runCallSite', {
            extension: extension('lifecycle'),
            base,
            instances: 2,
            name: 'fetch_around_work',
            parallelism: 1,
        });
        assertEqual(run.outputs, ['page 0, page 1, page 2'], 'in this order');
        assertEqual(run.liveRequests, 0, 'the extension dropped every request');
    });

    it('evaluates a scalar function for every batch of its argument', async () => {
        const run = await host.run<RunSummary>('runCallSite', {
            extension: extension('simple'),
            base,
            instances: 2,
            name: 'double',
            scalar: true,
            parallelism: 2,
            inputs: [[[1, 2, 3], [4]]],
        });
        assertEqual(run.columns, ['result'], 'the output column of a scalar function');
        assertEqual(run.values.sort(), [[2, 4, 6], [8]], 'one output per batch with one value per row');
    });

    it('keeps the state of a serial scalar function between batches', async () => {
        const run = await host.run<RunSummary>('runCallSite', {
            extension: extension('simple'),
            base,
            instances: 2,
            name: 'batch_number',
            scalar: true,
            parallelism: 4,
            inputs: [[[1, 2], [3, 4], [5, 6]]],
        });
        assertEqual(run.values.sort(), [[0, 0], [1, 1], [2, 2]], 'one evaluator counts its batches');
    });

    it('runs a source function with Arrow output', async () => {
        const run = await host.run<RunSummary>('runCallSite', {
            extension: extension('simple'),
            base,
            instances: 2,
            name: 'integers',
            arguments: [10],
            parallelism: 2,
        });
        const values = run.values.flat().sort((a, b) => Number(a) - Number(b));
        assertEqual(values, [0, 1, 2, 3, 4, 5, 6, 7, 8, 9], 'every row once');
    });

    it('reads a breaking input to its end before the output', async () => {
        const run = await host.run<RunSummary>('runCallSite', {
            extension: extension('inputs'),
            base,
            instances: 2,
            name: 'sum_rows',
            arguments: [0, 0],
            parallelism: 2,
            inputs: [[[1, 2], [3], [4, 5, 6], [7]]],
        });
        assertEqual(run.outputs, ['sum 28, 7 rows, 4 batches'], 'the workers read the whole input');
    });

    it('gives the build side to the workers that read the probe side', async () => {
        const probe = [[1, 2, 3], [4, 5], [6, 7, 8]];
        const build = [[2, 4], [6, 9]];
        const run = await host.run<RunSummary>('runCallSite', {
            extension: extension('inputs'),
            base,
            instances: 2,
            name: 'enrich_rows',
            arguments: [0],
            parallelism: 2,
            inputs: [probe, build],
        });
        assertEqual([...run.outputs].sort(), ['2', '4', '6'], 'the probe side emits the rows of the build side');
    });

    it('waits on HTTP while it consumes an input', async () => {
        const parallelism = 4;
        const run = await host.run<RunSummary>('runCallSite', {
            extension: extension('inputs'),
            base,
            instances: 3,
            name: 'fetch_rows',
            parallelism,
            gateRequests: parallelism,
            inputs: [[[0, 1], [2, 3], [4, 5], [6, 7]]],
        });
        const expected = Array.from({ length: 8 }, (_, value) => `${value}: page ${value}`);
        assertEqual([...run.outputs].sort(), expected, 'every row kept its value while it waited');
        assert(run.gateOpened, `${parallelism} batches waited at once, on 3 instances`);
        assertEqual(run.liveRequests, 0, 'the extension dropped every request');
    });

    it('cancels a call that waits on HTTP', async () => {
        const result = await host.run('cancelHttpWait', { extension: extension('lifecycle'), base, instances: 1 });
        assertEqual(result, { liveRequests: 0, droppedRequests: 1, liveResources: 0 }, 'canceling dropped the request');
    });
});
