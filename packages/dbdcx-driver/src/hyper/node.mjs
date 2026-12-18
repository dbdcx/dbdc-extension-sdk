// The raw Node client passes Hyper's Arrow IPC chunks through without a JS Arrow dependency.
import { createInterface } from 'node:readline';
import { setTimeout as delay } from 'node:timers/promises';
import { pathToFileURL } from 'node:url';

const [entry, storagePath] = process.argv.slice(2);
const { createNodeClient } = await import(pathToFileURL(entry));

function check(result) {
    if (result.state === 'ok') return result.payload;
    const error = result.error;
    if (error?.sqlState) throw new Error(`server error (${error.sqlState}): ${error.message}`);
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
            else if (result.state === 'pending') await delay(1);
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
            await delay(1);
        }
    }
}

let client;
let configuration;
async function execute({ create, select, settings }) {
    const key = JSON.stringify(settings);
    if (!client || configuration !== key || client.failure) {
        await client?.terminate();
        client = createNodeClient({ storagePath });
        configuration = undefined;
        await client.ready();
        check(await client.initialize(settings));
        configuration = key;
    }
    // A separate connection gives each call a private temporary function and HTTP grant.
    const connection = handle(await client.connect());
    try {
        await query(client, connection, create);
        return await query(client, connection, select);
    } finally {
        check(await client.disconnect(connection));
    }
}

// One JSON request per line. A response is a byte count and raw Arrow IPC, or a JSON error string.
try {
    for await (const line of createInterface({ input: process.stdin })) {
        try {
            const chunks = await execute(JSON.parse(line));
            process.stdout.write(chunks.reduce((size, chunk) => size + chunk.byteLength, 0) + '\n');
            for (const chunk of chunks) process.stdout.write(chunk);
        } catch (error) {
            process.stdout.write(JSON.stringify(error.message) + '\n');
        }
    }
} finally {
    await client?.terminate();
}
