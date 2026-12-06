// Runs the test site in a browser with Playwright: serves the bundle cross-origin isolated, opens it and waits for
// the summary of the Mocha run in globalThis.__DBDCX_BROWSER_TESTS__. Adapted from the browser tests of dashql.
import { createReadStream, realpathSync, statSync } from 'node:fs';
import { createServer } from 'node:http';
import { extname, resolve, sep } from 'node:path';
import * as playwright from 'playwright-core';

const root = resolve(process.argv[2]);
const browserName = process.env.DBDCX_BROWSER ?? 'chromium';
const executablePath = process.env.DBDCX_BROWSER_EXECUTABLE;
const mimeTypes = {
    '.html': 'text/html',
    '.js': 'text/javascript',
    '.css': 'text/css',
    '.wasm': 'application/wasm',
    '.txt': 'text/plain',
};
const server = createServer((request, response) => {
    const pathname = new URL(request.url ?? '/', 'http://localhost').pathname;
    const file = resolve(root, decodeURIComponent(pathname).replace(/^\//, '') || 'index.html');
    if (!file.startsWith(`${root}${sep}`)) {
        response.writeHead(403).end('Forbidden');
        return;
    }
    try {
        if (!statSync(file).isFile()) throw new Error('Not a file');
        response.writeHead(200, {
            'Content-Type': mimeTypes[extname(file)] ?? 'application/octet-stream',
            'Cross-Origin-Embedder-Policy': 'require-corp',
            'Cross-Origin-Opener-Policy': 'same-origin',
        });
        createReadStream(file).pipe(response);
    } catch {
        response.writeHead(404).end('Not found');
    }
});
await new Promise((resolveListening, reject) => {
    server.once('error', reject);
    server.listen(0, '127.0.0.1', resolveListening);
});
let browser;
const errors = [];
try {
    browser = await playwright[browserName].launch({ executablePath: realpathSync(executablePath), headless: true });
    const page = await browser.newPage();
    page.on('console', message => {
        if (message.type() === 'error') errors.push(message.text());
    });
    page.on('pageerror', error => errors.push(`${error.message}\n${error.stack ?? ''}`));
    await page.goto(`http://127.0.0.1:${server.address().port}/index.html`, { waitUntil: 'domcontentloaded' });
    await page.waitForFunction(() => ['passed', 'failed'].includes(globalThis.__DBDCX_BROWSER_TESTS__?.status), null, {
        polling: 100,
        timeout: Number.parseInt(process.env.DBDCX_BROWSER_TEST_TIMEOUT ?? '300000', 10),
    });
    const summary = await page.evaluate(() => globalThis.__DBDCX_BROWSER_TESTS__);
    console.log(`${browserName}: ${summary.passed} passed, ${summary.failed} failed`);
    for (const { title, ms } of summary.durations ?? []) console.log(`  ${ms} ms  ${title}`);
    for (const failure of summary.failures) console.error(`${failure.title}\n${failure.error}`);
    if (summary.status !== 'passed') process.exitCode = 1;
} catch (error) {
    console.error(error);
    process.exitCode = 1;
} finally {
    await browser?.close();
    server.closeAllConnections();
    await new Promise(resolveClosed => server.close(resolveClosed));
}
if (errors.length > 0) {
    console.error(errors.join('\n'));
    process.exitCode = 1;
}
