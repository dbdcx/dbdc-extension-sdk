// Runs the test site in a browser with Playwright: serves the bundle cross-origin isolated, opens it and waits for
// the summary of the Mocha run in globalThis.__DBDCX_BROWSER_TESTS__. Adapted from the browser tests of dashql.
//
// For the tests of an extension (bazel/browser_test.bzl) it also serves the extension and the test modules, and runs the
// server that they talk to: an executable that prints its port and ends when its stdin is closed.
import { spawn } from 'node:child_process';
import { createReadStream, readdirSync, realpathSync, statSync } from 'node:fs';
import { createServer } from 'node:http';
import { basename, dirname, extname, join, resolve, sep } from 'node:path';
import { createInterface } from 'node:readline';
import * as playwright from 'playwright-core';

const root = resolve(process.argv[2]);
const page = process.env.DBDCX_PAGE ?? 'index.html';
const browserName = process.env.DBDCX_BROWSER ?? 'chromium';
const executablePath = process.env.DBDCX_BROWSER_EXECUTABLE;
const mimeTypes = {
    '.html': 'text/html',
    '.js': 'text/javascript',
    '.mjs': 'text/javascript',
    '.css': 'text/css',
    '.wasm': 'application/wasm',
    '.txt': 'text/plain',
};
const isolation = {
    'Cross-Origin-Embedder-Policy': 'require-corp',
    'Cross-Origin-Opener-Policy': 'same-origin',
};
// Files outside the bundle by their path in the site. An extension is its component
const files = new Map();
if (process.env.DBDCX_EXTENSION) files.set('extension.wasm', process.env.DBDCX_EXTENSION);
// Instead of those in the bundle, e.g. the same extensions in another language
for (const extension of (process.env.DBDCX_EXTENSIONS ?? '').split(' ').filter(Boolean)) {
    files.set(`extensions/${basename(extension)}`, extension);
}

// The package hyperdb-wasm, for the tests of an extension in Hyper
const hyper = process.env.DBDCX_HYPER ? dirname(process.env.DBDCX_HYPER) : null;
if (hyper) {
    for (const name of readdirSync(hyper, { recursive: true })) files.set(`hyper/${name}`, join(hyper, name));
}

/// The file of a path in the site that is outside the bundle; undefined if it is in the bundle.
const outside = name => files.get(name);
const tests = (process.env.DBDCX_TESTS ?? '').split(' ').filter(Boolean);
// With their names, by which SQL tests are reported
tests.forEach((test, index) => files.set(`tests/${index}/${basename(test)}`, test));
// What SQL tests read
const fixtures = new Map();
for (const file of (process.env.DBDCX_FILES ?? '').split(' ').filter(Boolean)) {
    const name = basename(file);
    if (fixtures.has(name)) throw new Error(`two files of the tests are named ${name}`);
    fixtures.set(name, file);
    files.set(`files/${name}`, file);
}

/// Starts the server of the tests: its process and its URL.
async function startServer(executable) {
    const child = spawn(executable, { stdio: ['pipe', 'pipe', 'inherit'] });
    const failed = new Promise((_, reject) => child.once('error', reject));
    const port = (async () => {
        for await (const line of createInterface({ input: child.stdout })) {
            if (/^\d+$/.test(line.trim())) return line.trim();
        }
        throw new Error('the server of the tests ended without printing its port');
    })();
    return { child, url: `http://127.0.0.1:${await Promise.race([port, failed])}` };
}

const testServer = process.env.DBDCX_SERVER ? await startServer(process.env.DBDCX_SERVER) : null;
const server = createServer((request, response) => {
    const pathname = new URL(request.url ?? '/', 'http://localhost').pathname;
    const name = decodeURIComponent(pathname).replace(/^\//, '') || page;
    if (name === 'tests.json') {
        response.writeHead(200, { 'Content-Type': 'application/json', ...isolation });
        const modules = [...files.keys()].filter(file => file.startsWith('tests/'));
        response.end(JSON.stringify({ tests: modules, files: [...fixtures.keys()], server: testServer?.url ?? null }));
        return;
    }
    const external = outside(name);
    const file = external ?? resolve(root, name);
    if (external === undefined && !file.startsWith(`${root}${sep}`)) {
        response.writeHead(403).end('Forbidden');
        return;
    }
    try {
        if (!statSync(file).isFile()) throw new Error('Not a file');
        response.writeHead(200, {
            'Content-Type': mimeTypes[extname(file.replace(/\.br$/, ''))] ?? 'application/octet-stream',
            ...(file.endsWith('.br') ? { 'Content-Encoding': 'br' } : {}),
            ...isolation,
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
    const tab = await browser.newPage();
    tab.on('console', message => {
        if (message.type() === 'error') errors.push(message.text());
    });
    tab.on('pageerror', error => errors.push(`${error.message}\n${error.stack ?? ''}`));
    await tab.goto(`http://127.0.0.1:${server.address().port}/${page}`, { waitUntil: 'domcontentloaded' });
    await tab.waitForFunction(() => ['passed', 'failed'].includes(globalThis.__DBDCX_BROWSER_TESTS__?.status), null, {
        polling: 100,
        timeout: Number.parseInt(process.env.DBDCX_BROWSER_TEST_TIMEOUT ?? '300000', 10),
    });
    const summary = await tab.evaluate(() => globalThis.__DBDCX_BROWSER_TESTS__);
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
    if (testServer) {
        const exited = new Promise(resolveExited => testServer.child.once('exit', resolveExited));
        testServer.child.stdin.end();
        if (testServer.child.exitCode === null) await exited;
    }
}
if (errors.length > 0) {
    console.error(errors.join('\n'));
    process.exitCode = 1;
}
