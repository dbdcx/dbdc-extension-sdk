// Playwright controls the browser. Serve a private, cross-origin isolated site for this component.
import { randomUUID } from 'node:crypto';
import { createReadStream, readdirSync, realpathSync } from 'node:fs';
import { createServer } from 'node:http';
import { dirname, join, relative, resolve } from 'node:path';
import { createInterface } from 'node:readline';
import { buffer } from 'node:stream/consumers';
import * as playwright from 'playwright-core';

const [entry, directory] = process.argv.slice(2);
const dist = dirname(entry);
const prefix = '/' + randomUUID() + '/';
const assets = new Map([
    ['browser.mjs', new URL('./browser.mjs', import.meta.url)],
    ['extension.wasm', join(directory, 'extension.wasm')],
]);
for (const name of readdirSync(dist, { recursive: true, withFileTypes: true })) {
    if (name.isFile()) {
        const path = join(name.parentPath, name.name);
        assets.set('hyper/' + relative(dist, path), path);
    }
}

let inputs = [];
let result;
const server = createServer(async (request, response) => {
    const url = new URL(request.url, 'http://localhost');
    if (!url.pathname.startsWith(prefix)) return response.writeHead(404).end();
    const name = url.pathname.slice(prefix.length);
    response.setHeader('Cross-Origin-Opener-Policy', 'same-origin');
    response.setHeader('Cross-Origin-Embedder-Policy', 'require-corp');
    if (!name) {
        response.writeHead(200, { 'Content-Type': 'text/html' }).end('<!doctype html><title>Hyper Wasm</title>');
    } else if (name === 'result' && request.method === 'POST') {
        try {
            result = await buffer(request);
            response.writeHead(204).end();
        } catch {
            response.destroy();
        }
    } else {
        const file = /^input\/[0-9]+$/.test(name) ? inputs[name.slice(6)] : assets.get(name);
        if (!file) return response.writeHead(404).end();
        if (name.startsWith('input/')) response.setHeader('Cache-Control', 'no-store');
        if (name.endsWith('.wasm.br')) {
            response.setHeader('Content-Type', 'application/wasm');
            response.setHeader('Content-Encoding', 'br');
        } else if (name.endsWith('.js') || name.endsWith('.mjs')) {
            response.setHeader('Content-Type', 'text/javascript');
        }
        createReadStream(file).on('error', () => response.destroy()).pipe(response);
    }
});

let browser;
try {
    await new Promise((resolve, reject) => server.once('error', reject).listen(0, '127.0.0.1', resolve));
    // A CLI caller may have changed directory since Bazel resolved the browser's rootpath.
    const { JS_BINARY__RUNFILES, JS_BINARY__WORKSPACE, DBDCX_BROWSER, DBDCX_BROWSER_EXECUTABLE } = process.env;
    const executablePath = realpathSync(resolve(JS_BINARY__RUNFILES, JS_BINARY__WORKSPACE, DBDCX_BROWSER_EXECUTABLE));
    browser = await playwright[DBDCX_BROWSER].launch({ executablePath, headless: true });
    const page = await browser.newPage();
    page.on('pageerror', error => console.error(error));
    await page.goto(`http://127.0.0.1:${server.address().port}${prefix}`);
    // Each response is a byte count and raw Arrow IPC, or a JSON error string.
    for await (const line of createInterface({ input: process.stdin })) {
        try {
            const { directory, ...request } = JSON.parse(line);
            const files = readdirSync(directory, { recursive: true, withFileTypes: true }).filter(f => f.isFile());
            inputs = files.map(f => join(f.parentPath, f.name));
            request.files = inputs.map(path => relative(directory, path));
            await page.evaluate(async call => (await import('./browser.mjs')).execute(call), request);
            if (!result) throw new Error('Hyper Wasm returned no Arrow data');
            process.stdout.write(result.length + '\n');
            process.stdout.write(result);
        } catch (error) {
            process.stdout.write(JSON.stringify(error.message) + '\n');
        } finally {
            inputs = [];
            result = undefined;
        }
    }
} finally {
    await browser?.close();
    server.closeAllConnections();
    server.close();
}
