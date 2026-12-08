// The browser test host: the host module drives the extension's instances, each in a Web Worker of its own, on one
// shared memory. The extensions are the same modules that the native test host runs.
//
// No test depends on timing: responses are held until enough requests are in flight, morsels wait for each other or
// for a yield request, and a broken host makes a test fail or time out instead of passing by luck.

import { type RunSummary, TestHost } from '../src/index';
import { assert, assertEqual } from '../src/assert';
import type { TableArgument } from '../src/protocol';

const base = new URL('./', location.href).href;
/// The URL of a test extension (packages/dbdcx-test-extensions).
const extension = (name: string) => new URL(`./extensions/${name}.wasm`, location.href).href;
let host: TestHost;

before(() => {
    host = new TestHost();
});

after(() => host.terminate());

describe('the browser', () => {
    it('is cross-origin isolated, so the extension can have a shared memory', async () => {
        const environment = await host.run<{ crossOriginIsolated: boolean; sharedMemory: boolean }>('environment');
        assert(environment.crossOriginIsolated, 'the host worker is not cross-origin isolated');
        assert(environment.sharedMemory, 'SharedArrayBuffer is missing');
    });
});

describe('the host module', () => {
    it('keeps every instance worker busy while waiting morsels hold none', async () => {
        const pages = 24;
        const locals = 8;
        const run = await host.run<RunSummary>('runCallSite', {
            extension: extension('scheduler'),
            base,
            instances: 3,
            name: 'fetch_pages',
            settings: { pages },
            locals,
            gateRequests: locals,
        });
        const expected = Array.from({ length: pages }, (_, page) => `page ${page}`).sort();
        assertEqual([...run.outputs].sort(), expected, 'every page is emitted once');
        assertEqual(run.progress, pages, 'the reports count every page');
        assert(run.gateOpened, `all ${locals} requests were in flight at once, from 3 instances`);
        // When the gate opened, at most the 2 calls still running elsewhere had not reported their wait yet
        assert(run.maxWaiting >= locals - 2, `at least ${locals - 2} morsels waited at once: ${run.maxWaiting}`);
        assertEqual(run.maxRunning, 3, 'a call was started on every instance');
        assertEqual(run.liveRequests, 0, 'the extension dropped every request');
        assertEqual(run.liveResources, 0, 'the host dropped every resource');
    });

    it('resumes a morsel that waits for several requests', async () => {
        const pages = 12;
        const ahead = 4;
        const run = await host.run<RunSummary>('runCallSite', {
            extension: extension('scheduler'),
            base,
            instances: 2,
            name: 'prefetch_pages',
            settings: { pages, ahead },
            locals: 1,
            gateRequests: ahead,
        });
        const expected = Array.from({ length: pages }, (_, page) => `page ${page}`).sort();
        assertEqual([...run.outputs].sort(), expected, 'every page is emitted once');
        assert(run.gateOpened, `one local had ${ahead} requests in flight`);
        assertEqual(run.maxWaiting, 1, 'there is one morsel');
        assertEqual(run.liveRequests, 0, 'the extension dropped every request');
    });

    it('runs morsels at the same time in different instance workers', async () => {
        // Each morsel waits until the other arrived: they finish only if two workers run them in parallel
        const run = await host.run<RunSummary>('runCallSite', {
            extension: extension('scheduler'),
            base,
            instances: 2,
            name: 'rendezvous',
            settings: { parties: 2 },
            locals: 2,
        });
        assertEqual(run.outputs, ['met', 'met'], 'both morsels met');
    });

    it('resumes a call on another instance worker', async () => {
        const result = await host.run('resumeOnAnotherInstance', { extension: extension('scheduler'), base, instances: 2 });
        assertEqual(result, { output: 'page 0' }, 'instance 1 read the response that instance 0 asked for');
    });

    it('asks a spinning instance worker to yield through the yield flag', async () => {
        // The host sets the flag of an instance whenever it hands it a call; the morsel spins until it sees the
        // flag
        const run = await host.run<RunSummary>('runCallSite', {
            extension: extension('scheduler'),
            base,
            instances: 2,
            name: 'wait_for_yield_request',
            settings: {},
            locals: 1,
            yieldOnDispatch: true,
        });
        assertEqual(run.outputs, ['yielded'], 'the morsel yielded when asked and finished');
        assertEqual(run.yields, 1, 'it yielded once');
        assertEqual(run.metrics['1'], 1, 'the yields metric counts the yield');
    });

    it('passes the errors of the extension on', async () => {
        const call = { extension: extension('scheduler'), base, instances: 1, name: 'no_such_function', settings: {}, locals: 1 };
        const error = await host.run('runCallSite', call).then(
            () => null,
            (reason: Error) => reason.message,
        );
        assert(error?.includes('no table function named'), `the error is ${error}`);
    });

    it('runs a call with strings and secrets and returns rows', async () => {
        const call = (url: string) =>
            host.run<{ columns: string[]; rows: (string | null)[][] }>('runTableCall', {
                extension: extension('secrets'),
                base,
                instances: 2,
                name: 'read_secret',
                arguments: ['token', url],
                settings: {},
                secrets: { credentials: { scope: 'https://example.com/', fields: { token: 'secret' } } },
                locals: 1,
            });
        const result = await call('https://example.com/login');
        assertEqual([result.columns, result.rows], [['value'], [['secret'], [null]]], 'the field and a NULL');
        const refused = await call('https://example.org/login').catch((error: Error) => error.message);
        assert(String(refused).includes('cannot be read'), `outside the scope: ${refused}`);
    });

    it('reads external sources in ranges and as streams', async () => {
        const call = (name: string, args: TableArgument[]) =>
            host.run<RunSummary & { rows: (string | null)[][] }>('runTableCall', {
                extension: extension('external_sources'),
                base,
                instances: 2,
                name,
                arguments: args,
                settings: {},
                secrets: {},
                locals: 2,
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
        assert(run.externalSourceWaits > 0, 'the morsels waited for the sources');
        assertEqual(run.liveExternalSources, 0, 'the extension dropped every reader, stream and read');

        const skipped = await call('read_external_range', [files, 'stream', '7', '0']);
        assertEqual(skipped.rows, [['7:1']], 'the stream skipped the header');
        const missing = await call('read_external_range', [[{ path: 'gone' }], 'random', '0', '1']).catch(
            (error: Error) => error.message,
        );
        assert(String(missing).includes('gone does not exist'), `a missing source: ${missing}`);
    });

    it('runs a chain of steps in which each step names the next one', async () => {
        const run = await host.run<RunSummary>('runCallSite', {
            extension: extension('lifecycle'),
            base,
            instances: 2,
            name: 'chain',
            settings: { steps: 3 },
            locals: 2,
        });
        assertEqual(run.outputs, ['step 1', 'step 2', 'step 3'], 'the steps ran in chain order');
    });

    it('infers the schema of a call over HTTP and hands plan data to the execution', async () => {
        const run = await host.run<RunSummary>('runCallSite', {
            extension: extension('lifecycle'),
            base,
            instances: 2,
            name: 'infer_schema',
            settings: {},
            locals: 1,
        });
        assertEqual(run.columns, ['page 0'], 'the schema comes from the response');
        assertEqual(run.outputs, ['planned page 0'], 'the execution got the plan data');
        assertEqual(run.droppedRequests, 1, 'only planning sent a request');
        assertEqual(run.liveRequests, 0, 'the extension dropped every request');
    });

    it('waits on HTTP while preparing, beginning work and finishing', async () => {
        const run = await host.run<RunSummary>('runCallSite', {
            extension: extension('lifecycle'),
            base,
            instances: 2,
            name: 'fetch_in_lifecycle',
            settings: {},
            locals: 1,
        });
        const expected = ['page 0, page 5, page 1, page 3, none', 'page 0, page 5, page 2, page 3, page 4'];
        assertEqual(run.outputs, expected, 'the morsels see what the operations around them fetched');
        assertEqual(run.liveRequests, 0, 'the extension dropped every request');
    });

    it('evaluates a scalar function for every batch of its argument', async () => {
        const run = await host.run<RunSummary>('runCallSite', {
            extension: extension('simple'),
            base,
            instances: 2,
            name: 'double',
            scalar: true,
            settings: { drop_rows: 0 },
            locals: 2,
            inputs: [[[1, 2, 3], [4]]],
        });
        assertEqual(run.columns, ['result'], 'the output column of a scalar function');
        assertEqual(run.values.sort(), [[2, 4, 6], [8]], 'one output per batch with one value per row');
    });

    it('keeps the local state of a scalar function between batches', async () => {
        const run = await host.run<RunSummary>('runCallSite', {
            extension: extension('simple'),
            base,
            instances: 2,
            name: 'batch_number',
            scalar: true,
            settings: { first: 5 },
            locals: 4,
            inputs: [[[1, 2], [3, 4], [5, 6]]],
        });
        assertEqual(run.values.sort(), [[5, 5], [6, 6], [7, 7]], 'one local counts its batches');
    });

    it('runs a source function with Arrow output', async () => {
        const run = await host.run<RunSummary>('runCallSite', {
            extension: extension('simple'),
            base,
            instances: 2,
            name: 'integers',
            settings: { count: 10 },
            locals: 2,
        });
        const values = run.values.flat().sort((a, b) => Number(a) - Number(b));
        assertEqual(values, [0, 1, 2, 3, 4, 5, 6, 7, 8, 9], 'every row once');
    });

    it('consumes a breaking input before work begins', async () => {
        const run = await host.run<RunSummary>('runCallSite', {
            extension: extension('inputs'),
            base,
            instances: 2,
            name: 'sum_rows',
            settings: { serial: 0, emit_early: 0 },
            locals: 2,
            inputs: [[[1, 2], [3], [4, 5, 6], [7]]],
        });
        assertEqual(run.outputs, ['sum 28, 7 rows, 4 batches, 2 locals'], 'two locals consumed the whole input');
    });

    it('finishes the build side and its tail before the probe side', async () => {
        const probe = [[1, 2, 3], [4, 5], [6, 7, 8]];
        const build = [[2, 4], [6, 9]];
        const run = await host.run<RunSummary>('runCallSite', {
            extension: extension('inputs'),
            base,
            instances: 2,
            name: 'enrich_rows',
            settings: {},
            locals: 2,
            inputs: [probe, build],
        });
        assertEqual([...run.outputs].sort(), ['2', '4', '6'], 'the probe side emits the rows of the build side');
    });

    it('waits on HTTP while it consumes an input', async () => {
        const locals = 4;
        const run = await host.run<RunSummary>('runCallSite', {
            extension: extension('inputs'),
            base,
            instances: 3,
            name: 'fetch_rows',
            settings: {},
            locals,
            gateRequests: locals,
            inputs: [[[0, 1], [2, 3], [4, 5], [6, 7]]],
        });
        const expected = Array.from({ length: 8 }, (_, value) => `${value}: page ${value}`);
        assertEqual([...run.outputs].sort(), expected, 'every row kept its value while it waited');
        assert(run.gateOpened, `${locals} batches waited at once, on 3 instances`);
        assertEqual(run.liveRequests, 0, 'the extension dropped every request');
    });

    it('creates one local for a serial step', async () => {
        const locals = async (serial: number) => {
            const run = await host.run<RunSummary>('runCallSite', {
                extension: extension('lifecycle'),
                base,
                instances: 2,
                name: 'count_locals',
                settings: { serial },
                locals: 3,
            });
            return [...run.outputs].sort();
        };
        assertEqual(await locals(1), ['local 0 of 1'], 'a serial step has one local');
        const all = ['local 0 of 3', 'local 1 of 3', 'local 2 of 3'];
        assertEqual(await locals(0), all, 'a parallel step has the locals that the host wants');
    });

    it('cancels a morsel that waits on HTTP from another instance', async () => {
        const result = await host.run('cancelHttpWait', { extension: extension('scheduler'), base, instances: 2 });
        assertEqual(result, { liveRequests: 0, droppedRequests: 1, liveResources: 0 }, 'canceling dropped the request');
    });
});
