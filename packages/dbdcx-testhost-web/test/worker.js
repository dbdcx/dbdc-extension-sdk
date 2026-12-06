// The Web Worker of the tests: the host module drives the extension here, off the main thread, where waiting on the
// shared memory is allowed. The page sends scenarios, the worker answers with their summaries.

import init, * as host from './host/dbdcx_testhost_web.js';
import { Extension } from './extension.js';

const ready = init();

const scenarios = {
    async fetchPages({ extension, base, attached, pages, locals }) {
        const engine = await Extension.load(extension, host, { attached, base });
        try {
            return await host.fetchPages(engine, pages, locals);
        } finally {
            engine.release();
        }
    },
    async cancelHttpWait({ extension, base, attached }) {
        const engine = await Extension.load(extension, host, { attached, base });
        try {
            return await host.cancelHttpWait(engine);
        } finally {
            engine.release();
        }
    },
    async environment() {
        return { crossOriginIsolated: self.crossOriginIsolated, sharedMemory: typeof SharedArrayBuffer === 'function' };
    },
};

self.onmessage = async ({ data: { id, scenario, args } }) => {
    try {
        await ready;
        self.postMessage({ id, result: await scenarios[scenario](args ?? {}) });
    } catch (error) {
        self.postMessage({ id, error: String(error?.stack ?? error) });
    }
};
