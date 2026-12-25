// Loads dbdcx extensions in JavaScript: browsers, Node.js and other runtimes. An extension is a component; this runs
// its code module with glue that this package generated for its version of the contract, and with a WASI of its own
// (wasi.js). No JavaScript comes from the extension (docs/design/versioning.md).

import { CONTRACTS } from './contracts.js';
import { createWasi } from './wasi.js';

/// The versions of the contract that this package runs extensions of.
export const contracts = Object.freeze(Object.keys(CONTRACTS));

/// The name under which the glue asks for the code module of the extension.
const CODE_MODULE = 'extension.core.wasm';

const COMPONENT = [0x00, 0x61, 0x73, 0x6d, 0x0d, 0x00, 0x01, 0x00];

/// Finds the code module of a component, its first core module (the extension's own, which wasm-tools packed), in the
/// chunks that `read` gives: the component's own sections before it are skipped. Returns its size and the bytes of it
/// in the chunk that was read last; the next chunks have the rest.
async function findCodeModule(read) {
    let chunk = new Uint8Array(0);
    let at = 0;
    // Whether there is a byte at `at`
    const fill = async () => {
        while (at === chunk.length) {
            const { done, value } = await read();
            if (done) return false;
            chunk = value;
            at = 0;
        }
        return true;
    };
    const truncated = () => new Error('the component is truncated');
    const byte = async () => {
        if (!(await fill())) throw truncated();
        return chunk[at++];
    };
    const leb = async () => {
        let value = 0;
        for (let shift = 0; ; shift += 7) {
            if (shift > 28) throw new Error('the component has a size that is too large');
            const next = await byte();
            value += (next & 0x7f) * 2 ** shift;
            if ((next & 0x80) === 0) return value;
        }
    };

    for (const expected of COMPONENT) {
        if (!(await fill()) || chunk[at++] !== expected) throw new Error('the extension is not a component');
    }
    for (;;) {
        if (!(await fill())) throw new Error('the component has no core module');
        const id = chunk[at++];
        let size = await leb();
        // A core module section
        if (id === 1) return { size, head: chunk.subarray(at, at + Math.min(size, chunk.length - at)) };
        while (size > 0) {
            if (!(await fill())) throw truncated();
            const skipped = Math.min(size, chunk.length - at);
            at += skipped;
            size -= skipped;
        }
    }
}

/// The code module, from a stream of a component in which findCodeModule found it: `head` and then the next chunks of
/// `reader`, up to its end. The rest of the component, the adapter and the wiring, is not downloaded.
function codeModuleStream({ size, head }, reader) {
    let remaining = size - head.length;
    return new ReadableStream({
        start(controller) {
            if (head.length > 0) controller.enqueue(head);
            if (remaining === 0) {
                controller.close();
                reader.cancel().catch(() => {});
            }
        },
        async pull(controller) {
            const { done, value } = await reader.read();
            if (done) {
                controller.error(new Error('the component is truncated'));
                return;
            }
            const piece = value.subarray(0, remaining);
            remaining -= piece.length;
            controller.enqueue(piece);
            if (remaining === 0) {
                controller.close();
                reader.cancel().catch(() => {});
            }
        },
        cancel: reason => reader.cancel(reason),
    });
}

/// The version of the contract in the names of a code module's imports and exports of dbdcx interfaces, e.g.
/// `dbdcx:runtime/work-execution@0.3.0-draft#[constructor]worker`.
export function contractOf(module) {
    const names = [
        ...WebAssembly.Module.imports(module).map(entry => entry.module),
        ...WebAssembly.Module.exports(module).map(entry => entry.name),
    ];
    const versions = new Set(
        names.filter(name => name.startsWith('dbdcx:')).map(name => /@([^#]+)/.exec(name)?.[1]).filter(Boolean),
    );
    if (versions.size !== 1) {
        throw new Error(
            versions.size === 0
                ? 'the extension imports and exports no interface of dbdcx'
                : `the extension uses several versions of the contract: ${[...versions].join(', ')}`,
        );
    }
    return [...versions][0];
}

const decodeBase64 =
    Uint8Array.fromBase64 ?? (text => Uint8Array.from(atob(text), character => character.charCodeAt(0)));

/// The helper modules of a version's glue, compiled once.
const helpers = new Map();

async function glueOf(contract) {
    const load = CONTRACTS[contract];
    if (!load) {
        throw new Error(
            `the extension is for contract ${contract}, but this @dbdcx/loader runs ${contracts.join(', ')}`,
        );
    }
    if (!helpers.has(contract)) {
        const { instantiate, modules } = await load();
        const compiled = await Promise.all(
            Object.entries(modules).map(async ([name, base64]) => [name, await WebAssembly.compile(decodeBase64(base64))]),
        );
        helpers.set(contract, { instantiate, modules: Object.fromEntries(compiled) });
    }
    return helpers.get(contract);
}

/// An extension, compiled: instantiate it as often as it should run calls in parallel.
export class DBDCExtension {
    #glue;

    constructor(contract, module, glue) {
        /// The version of the contract that the extension was built for
        this.contract = contract;
        /// The code module of the extension
        this.module = module;
        this.#glue = glue;
    }

    /// An instance: its exports by interface. `imports` are the functions of the host by interface, without version,
    /// e.g. `dbdcx:runtime/work`; WASI comes from this package and cannot be replaced.
    async instantiate(imports, options = {}) {
        const { instantiate, modules } = this.#glue;
        const getCoreModule = name => (name === CODE_MODULE ? this.module : modules[name]);
        return instantiate(getCoreModule, { ...imports, ...createWasi(options.output) });
    }
}

/// Compiles an extension: the bytes of its component.
export async function load(bytes) {
    const view = ArrayBuffer.isView(bytes)
        ? new Uint8Array(bytes.buffer, bytes.byteOffset, bytes.byteLength)
        : new Uint8Array(bytes);
    let read = false;
    const { size, head } = await findCodeModule(async () =>
        read ? { done: true } : ((read = true), { done: false, value: view }),
    );
    if (head.length < size) throw new Error('the component is truncated');
    return fromModule(await WebAssembly.compile(head));
}

/// Compiles an extension while it downloads: a response, or the promise of one, with its component. The sections of
/// the component before its code module are skipped, the code module is compiled as it arrives, like
/// `WebAssembly.compileStreaming` does, and the rest of the component is not downloaded.
export async function loadStreaming(source) {
    const response = await source;
    if (!response.ok) throw new Error(`${response.url || 'the extension'}: ${response.status} ${response.statusText}`);
    if (!response.body) throw new Error(`${response.url || 'the extension'}: the response has no body`);
    const reader = response.body.getReader();
    let found;
    try {
        found = await findCodeModule(() => reader.read());
    } catch (error) {
        reader.cancel().catch(() => {});
        throw error;
    }
    const code = new Response(codeModuleStream(found, reader), { headers: { 'Content-Type': 'application/wasm' } });
    return fromModule(await WebAssembly.compileStreaming(code));
}

/// The extension of a code module that is already compiled, such as the `module` of an extension that was posted to a
/// worker: its version, and the glue of it.
export async function fromModule(module) {
    const contract = contractOf(module);
    return new DBDCExtension(contract, module, await glueOf(contract));
}
