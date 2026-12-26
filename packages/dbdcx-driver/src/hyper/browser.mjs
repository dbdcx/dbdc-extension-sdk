// Runs in the selected browser. Both the engine and the extension execute in its Web Workers.
import { createBrowserClient } from './hyper/raw.browser.js';

function check(result) {
    if (result.state === 'ok') return result.payload;
    const error = result.error;
    if (error?.sqlState) {
        const detail = error.detail ? `\nDETAIL: ${error.detail}` : '';
        throw new Error(`server error (${error.sqlState}): ${error.message}${detail}`);
    }
    throw new Error(error ?? `Unexpected Hyper response: ${result.state}`);
}

function handle(result) {
    const bytes = check(result);
    return new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength).getUint32(0, true);
}

async function query(client, connection, sql) {
    const id = handle(await client.startQuery(connection, sql));
    const chunks = [];
    try {
        for (;;) {
            const result = await client.pollQuery(id);
            if (result.state === 'done') return chunks;
            if (result.state === 'chunk') chunks.push(result.payload);
            else if (result.state === 'pending') await new Promise(resolve => setTimeout(resolve, 1));
            else check(result);
        }
    } finally {
        // Hyper can finish cleanup asynchronously, even after an error.
        for (;;) {
            const result = await client.finishQuery(id);
            if (result.state !== 'pending') {
                check(result);
                break;
            }
            await new Promise(resolve => setTimeout(resolve, 1));
        }
    }
}

async function blob(path) {
    const response = await fetch(path);
    if (!response.ok) throw new Error(`Failed to load ${path}: ${response.status}`);
    return response.blob();
}

let client;
let configuration;
export async function execute({ create, select, settings, files }) {
    const key = JSON.stringify(settings);
    if (!client || configuration !== key || client.failure) {
        await client?.terminate();
        client = createBrowserClient({ storage: 'memory' });
        configuration = undefined;
        await client.ready();
        check(await client.initialize(settings));
        const guest = { 'extension.wasm': await blob('extension.wasm') };
        check(await client.mount({ kind: 'memory-directory', files: guest }, '/mnt/external/guest', 'read'));
        configuration = key;
    }

    // Only the component persists. Source files, Arrow inputs and permissions belong to one call.
    const inputs = await Promise.all(files.map(async (name, i) => [name, await blob('input/' + i)]));
    if (inputs.length) {
        const source = { kind: 'memory-directory', files: Object.fromEntries(inputs) };
        check(await client.mount(source, '/mnt/external/inputs', 'read'));
    }
    try {
        const connection = handle(await client.connect());
        try {
            await query(client, connection, create);
            const chunks = await query(client, connection, select);
            const response = await fetch('result', { method: 'POST', body: new Blob(chunks) });
            if (!response.ok) throw new Error(`Failed to return Arrow data: ${response.status}`);
        } finally {
            check(await client.disconnect(connection));
        }
    } finally {
        if (inputs.length) check(await client.unmount('/mnt/external/inputs'));
    }
}
