// The messages between the workers of the browser test host.
//
// The page talks to the host worker (index.ts ↔ host_worker.ts); the host worker talks to one instance worker per
// instance of the extension (engine.ts ↔ instance_worker.ts). An instance worker calls functions of the host
// synchronously: it posts `import` and waits on the signal of its channel; the host worker runs the function, which
// writes its result into the memory of the extension or returns a number, and wakes it. Only `should-yield` needs no
// message: the instance worker reads the yield flag in the channel.

/// Three Int32: a signal, which is 0 while the host runs the function, then 1, or 2 if it failed; the result; and the
/// yield flag, which is 1 if the host wants the instance back.
export const CHANNEL_BYTES = 12;
/// The index of the yield flag.
export const YIELD_FLAG = 2;

/// An argument of an import or an export of the extension: a bigint for 64 bits.
export type CoreValue = number | bigint;

/// An argument of a function of the host module: names, a number, or the arguments of an import.
export type HostArgument = string | number | CoreValue[];

export type ToInstance =
    | {
          type: 'init';
          module: WebAssembly.Module;
          memory: WebAssembly.Memory;
          channel: SharedArrayBuffer;
          role: 'owner' | 'attached';
          startArgument: number;
      }
    | { type: 'call'; id: number; name: string; args: CoreValue[] }
    | { type: 'reserve'; id: number; stackBytes: number }
    | { type: 'exit'; id: number; threadId: number; startArgument: number };

export type FromInstance =
    | { type: 'ready' }
    | { type: 'done'; id: number; value: number }
    | { type: 'reserved'; id: number; handle: number; threadId: number; startArgument: number }
    | { type: 'failed'; id: number; error: string }
    | { type: 'import'; name: string; args: HostArgument[] };

/// A secret that the extension can read, for URLs that start with the scope.
export interface Secret {
    scope: string;
    fields: Record<string, string>;
}

/// A file of an argument with external sources, which the host reads for the extension.
export interface ExternalSourceFile {
    path: string;
    /// Missing: the file does not exist
    content?: string | Uint8Array;
    /// Whether it has no random access, and so no known size
    sequential?: boolean;
}

/// An argument of a table function: a string, or external sources.
export type TableArgument = string | ExternalSourceFile[];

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
