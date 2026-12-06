// The messages between the workers of the browser test host.
//
// The page talks to the host worker (index.ts ↔ host_worker.ts); the host worker talks to one instance worker per
// instance of the extension (engine.ts ↔ instance_worker.ts). An instance worker calls the host's imports
// synchronously: it posts `import` and waits on the signal of its channel; the host worker writes the value and wakes
// it.

/// Int32 signal at byte 0, BigInt64 value at byte 8.
export const CHANNEL_BYTES = 16;

export type ToInstance =
    | {
          type: 'init';
          module: WebAssembly.Module;
          memory: WebAssembly.Memory;
          channel: SharedArrayBuffer;
          role: 'owner' | 'attached';
          startArgument: number;
      }
    | { type: 'call'; id: number; name: string; args: number[] }
    | { type: 'reserve'; id: number; stackBytes: number }
    | { type: 'exit'; id: number; threadId: number; startArgument: number };

export type FromInstance =
    | { type: 'ready'; result: number; yieldFlag: number }
    | { type: 'done'; id: number; value: number }
    | { type: 'reserved'; id: number; handle: number; threadId: number; startArgument: number }
    | { type: 'failed'; id: number; error: string }
    | { type: 'import'; name: string; args: number[] };

/// A secret that the extension can read, for URLs that start with the scope.
export interface Secret {
    scope: string;
    fields: Record<string, string>;
}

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
