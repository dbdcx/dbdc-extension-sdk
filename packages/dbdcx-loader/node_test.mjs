// @dbdcx/loader in Node.js: every test extension loads, from bytes, streamed and from its cloned code module, and an
// instance gets the exports of its interfaces. The functions of the host are stubs that no test calls.
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { resolve } from 'node:path';
import { pathToFileURL } from 'node:url';

const loader = pathToFileURL(resolve(process.env.DBDCX_LOADER, 'index.js'));
const { load, loadStreaming, fromModule, contracts } = await import(loader.href);

/// Any function or class by any name; calling one fails the test.
const stubs = new Proxy(
    {},
    {
        get: (_, name) =>
            class {
                constructor() {
                    throw new Error(`the test called ${String(name)}`);
                }
            },
    },
);
const imports = Object.fromEntries(
    [
        'dbdcx:runtime/tasks',
        'dbdcx:runtime/scheduler',
        'dbdcx:runtime/logging',
        'dbdcx:runtime/http',
        'dbdcx:runtime/external-sources',
        'dbdcx:functions/execution',
    ].map(name => [name, stubs]),
);

/// A response with the bytes in chunks of `size`, which counts the chunks that were read.
function response(bytes, size, init) {
    const stream = new ReadableStream({
        start() {
            this.at = 0;
        },
        pull(controller) {
            if (this.at >= bytes.length) return controller.close();
            controller.enqueue(bytes.slice(this.at, this.at + size));
            this.at += size;
            stream.read = this.at;
        },
    });
    stream.read = 0;
    return { response: new Response(stream, init), stream };
}

/// Two instances of an extension, with the exports of its interfaces.
async function check(path, extension) {
    assert.ok(contracts.includes(extension.contract), `${path}: contract ${extension.contract}`);
    for (let instance = 0; instance < 2; instance++) {
        const exports = await extension.instantiate(imports);
        for (const name of ['taskExecution', 'scalarFunction', 'tableFunction']) {
            assert.equal(typeof exports[name], 'object', `${path}: ${name}`);
        }
        assert.equal(typeof exports.tableFunction.Planner, 'function', `${path}: tableFunction.Planner`);
    }
}

assert.ok(contracts.length > 0, 'the package runs no contract');
const paths = process.env.DBDCX_EXTENSIONS.split(' ');
for (const path of paths) {
    const bytes = await readFile(path);
    const extension = await load(bytes);
    await check(path, extension);
    // The code module, cloned like a message to a worker
    const module = structuredClone(extension.module);
    const received = await fromModule(module);
    assert.equal(received.module, module);
    assert.equal(received.contract, extension.contract);
    await check(path, received);
    // Streamed in chunks of 4 KiB, smaller than the rest of the component after the code module, and in a promise of
    // the response, like fetch gives
    const streamed = response(bytes, 4096);
    await check(path, await loadStreaming(Promise.resolve(streamed.response)));
    assert.ok(streamed.stream.read < bytes.length, `${path}: the rest of the component was downloaded`);
    console.log(`${path}: contract ${extension.contract}`);
}

const bytes = await readFile(paths[0]);
// Chunks of odd sizes, smaller than the sections; the whole component in one chunk
for (const size of [1, 7, 4093, bytes.length]) {
    const { contract } = await loadStreaming(response(bytes, size).response);
    assert.ok(contracts.includes(contract), `chunks of ${size}: contract ${contract}`);
}
await assert.rejects(loadStreaming(response(bytes.subarray(0, bytes.length / 2), 65536).response), /truncated/);
await assert.rejects(load(bytes.subarray(0, bytes.length / 2)), /truncated/);
await assert.rejects(loadStreaming(new Response('missing', { status: 404 })), /404/);
await assert.rejects(load(new Uint8Array([0, 0x61, 0x73, 0x6d, 1, 0, 0, 0])), /not a component/);
await assert.rejects(
    loadStreaming(response(new Uint8Array([0, 0x61, 0x73, 0x6d, 1, 0, 0, 0]), 3).response),
    /not a component/,
);
