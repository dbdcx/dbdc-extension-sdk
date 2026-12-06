// The browser tests, with Mocha's HTML reporter: a static page that also works on GitHub Pages. The summary in
// globalThis.__DBDCX_BROWSER_TESTS__ is what the Playwright driver reads.

import mochaUrl from 'mocha/mocha.js?url';
import 'mocha/mocha.css';
import { Host } from './host.js';

const summary = (globalThis.__DBDCX_BROWSER_TESTS__ = { status: 'running', passed: 0, failed: 0, failures: [] });

function assert(condition, message) {
    if (!condition) throw new Error(message);
}

function assertEqual(actual, expected, message) {
    const [a, e] = [JSON.stringify(actual), JSON.stringify(expected)];
    assert(a === e, `${message}: expected ${e}, got ${a}`);
}

const site = new URL('./', location.href).href;
const extension = new URL('./suspend.wasm', location.href).href;

function defineTests(host) {
    describe('the browser', () => {
        it('is cross-origin isolated, so the extension can have a shared memory', async () => {
            const environment = await host.run('environment');
            assert(environment.crossOriginIsolated, 'the worker is not cross-origin isolated');
            assert(environment.sharedMemory, 'SharedArrayBuffer is missing');
        });
    });

    describe('the host module', () => {
        it('drives suspending morsels across instances with a coroutine', async () => {
            const pages = 24;
            const run = await host.run('fetchPages', { extension, base: site, attached: 2, pages, locals: 8 });
            const expected = Array.from({ length: pages }, (_, page) => `page ${page}`).sort();
            assertEqual([...run.outputs].sort(), expected, 'every page is emitted once');
            assertEqual(run.progress, pages, 'the reports count every page');
            assertEqual(run.httpWaits, pages, 'every page waits on HTTP');
            assert(run.maxWaiting > 3, `more morsels waited than there are instances: ${run.maxWaiting}`);
            assert(run.migrations > 0, 'morsels resume on other instances');
            assertEqual(run.liveRequests, 0, 'the extension dropped every request');
        });

        it('cancels a morsel that waits on HTTP', async () => {
            const result = await host.run('cancelHttpWait', { extension, base: site, attached: 1 });
            assertEqual(result, { liveRequests: 0, droppedRequests: 1 }, 'canceling dropped the request');
        });
    });
}

async function main() {
    const script = document.createElement('script');
    script.src = mochaUrl;
    await new Promise((resolve, reject) => {
        script.onload = resolve;
        script.onerror = () => reject(new Error(`failed to load Mocha from ${mochaUrl}`));
        document.head.append(script);
    });
    mocha.setup({ ui: 'bdd', reporter: 'html', timeout: 60_000 });
    defineTests(new Host());
    const runner = mocha.run();
    runner.on('pass', () => summary.passed++);
    runner.on('fail', (test, error) => {
        summary.failed++;
        summary.failures.push({ title: test.fullTitle(), error: String(error?.stack ?? error) });
    });
    runner.on('end', () => {
        summary.status = summary.failed === 0 && summary.passed > 0 ? 'passed' : 'failed';
    });
}

main().catch(error => {
    summary.failures.push({ title: 'setup', error: String(error?.stack ?? error) });
    summary.status = 'failed';
});
