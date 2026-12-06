// Runs Mocha with its HTML reporter, so the site also works when published. The summary in
// globalThis.__DBDCX_BROWSER_TESTS__ is what the Playwright driver reads.

import mochaUrl from 'mocha/mocha.js?url';
import 'mocha/mocha.css';
import { errorText } from './errors';

interface Summary {
    status: 'running' | 'passed' | 'failed';
    passed: number;
    failed: number;
    failures: { title: string; error: string }[];
    durations: { title: string; ms: number }[];
}

const summary: Summary = { status: 'running', passed: 0, failed: 0, failures: [], durations: [] };
(globalThis as unknown as { __DBDCX_BROWSER_TESTS__: Summary }).__DBDCX_BROWSER_TESTS__ = summary;

async function run(define: () => Promise<void>): Promise<void> {
    const script = document.createElement('script');
    script.src = mochaUrl;
    await new Promise((resolve, reject) => {
        script.onload = resolve;
        script.onerror = () => reject(new Error(`failed to load Mocha from ${mochaUrl}`));
        document.head.append(script);
    });
    mocha.setup({ ui: 'bdd', reporter: 'html', timeout: 120_000 });
    await define();
    const runner = mocha.run();
    runner.on('pass', () => summary.passed++);
    runner.on('test end', test => summary.durations.push({ title: test.fullTitle(), ms: test.duration ?? 0 }));
    runner.on('fail', (test, error) => {
        summary.failed++;
        summary.failures.push({ title: test.fullTitle(), error: errorText(error) });
    });
    runner.on('end', () => {
        summary.status = summary.failed === 0 && summary.passed > 0 ? 'passed' : 'failed';
    });
}

/// Runs the tests that `define` defines.
export function runMocha(define: () => Promise<void>): void {
    run(define).catch(error => {
        summary.failures.push({ title: 'setup', error: errorText(error) });
        summary.status = 'failed';
    });
}
