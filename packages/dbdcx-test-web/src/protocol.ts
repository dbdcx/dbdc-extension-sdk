// The messages between the workers of the browser test host.
//
// The page talks to the host worker (index.ts ↔ host_worker.ts); the host worker talks to one instance worker per
// instance of the extension (engine.ts ↔ instance_worker.ts). An instance worker runs the component of the extension,
// run by @dbdcx/loader. It calls the functions of the host synchronously: it posts `import` and waits on the signal of its
// channel; the host worker runs the function in the host module and writes its outcome into the channel. Only
// `should-yield` needs no message: the instance worker reads the yield flag in the channel.

/// Three Int32: a signal, which is 0 while the host runs the function, then an `Outcome`; the length of the outcome in
/// the data of the channel; and the yield flag, which is 1 if the host wants the instance back.
export const CHANNEL_BYTES = 12;
export const LENGTH = 1;
export const YIELD_FLAG = 2;
/// The most bytes of an outcome
export const MAX_DATA_BYTES = 1 << 30;

/// How a function of the host ended: with its value, with the error case of its `result`, or with a trap.
export const enum Outcome {
    Ok = 1,
    Err = 2,
    Trap = 3,
}

/// A resource of the extension that the host creates.
export type Create =
    | { resource: 'planner' | 'executor'; kind: 'scalar' | 'table'; bytes: Uint8Array }
    | { resource: 'worker' | 'morsel-generator'; body: number; bytes: Uint8Array };

export type ToInstance =
    | { type: 'init'; module: WebAssembly.Module; channel: SharedArrayBuffer; data: SharedArrayBuffer }
    | { type: 'create'; id: number; create: Create }
    | { type: 'call'; id: number; handle: number; resume: boolean }
    | { type: 'drop'; id: number; handle: number };

export type FromInstance =
    | { type: 'ready' }
    | { type: 'done'; id: number; value: unknown }
    | { type: 'failed'; id: number; error: string }
    | { type: 'import'; name: string; args: unknown[] };

/// Writes a value of the host module into the data of a channel: JSON, and the bytes of its `Uint8Array`s behind it.
/// Returns its length.
export function encode(value: unknown, data: SharedArrayBuffer): number {
    const bytes: Uint8Array[] = [];
    let offset = 0;
    const json = JSON.stringify(value, (_key, value: unknown) => {
        if (value instanceof Uint8Array) {
            bytes.push(value);
            offset += value.length;
            return { $bytes: [offset - value.length, value.length] };
        }
        if (typeof value === 'bigint') return { $bigint: value.toString() };
        return value;
    });
    // `undefined` has no JSON
    const text = new TextEncoder().encode(json ?? 'null');
    const length = 4 + text.length + offset;
    if (data.byteLength < length) data.grow(length);
    const view = new Uint8Array(data);
    new DataView(data).setUint32(0, text.length, true);
    view.set(text, 4);
    let at = 4 + text.length;
    for (const piece of bytes) {
        view.set(piece, at);
        at += piece.length;
    }
    return length;
}

/// Reads what `encode` wrote. `null` becomes `undefined`, which is what jco takes for the cases of options.
export function decode(data: SharedArrayBuffer, length: number): unknown {
    const view = new Uint8Array(data, 0, length).slice();
    const textLength = new DataView(view.buffer).getUint32(0, true);
    const bytes = view.subarray(4 + textLength);
    const json = new TextDecoder().decode(view.subarray(4, 4 + textLength));
    return JSON.parse(json, (_key, value: unknown) => {
        if (value === null) return undefined;
        if (typeof value !== 'object') return value;
        const { $bytes, $bigint } = value as { $bytes?: [number, number]; $bigint?: string };
        if ($bytes) return bytes.slice($bytes[0], $bytes[0] + $bytes[1]);
        if ($bigint !== undefined) return BigInt($bigint);
        return value;
    });
}

/// A file of an argument with external sources, which the host reads for the extension.
export interface ExternalSourceFile {
    path: string;
    /// Missing: the file does not exist
    content?: string | Uint8Array;
    /// Whether it has no random access, and so no known size
    sequential?: boolean;
}

/// A value of an argument, which the host converts to the type of its parameter as SQL converts it: text, a boolean, a
/// number (an integer if it has no fraction), a BigInt, bytes, an array for a list, or null for NULL.
export type Value = string | boolean | number | bigint | Uint8Array | null | Value[];

/// An argument of a table function: a value, or external sources for a parameter that takes them.
export type TableArgument = Value | ExternalSourceFile[];

export interface HostRequest {
    id: number;
    scenario: string;
    args: Record<string, unknown>;
}

export type HostResponse = { id: number; result: unknown } | { id: number; error: string };

/// The scope of a dedicated worker, without pulling the WebWorker library into the page's types.
export interface WorkerScope<In, Out> {
    postMessage(message: Out): void;
    onmessage: ((event: MessageEvent<In>) => void) | null;
}
