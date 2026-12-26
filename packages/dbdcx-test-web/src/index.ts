// The browser test host from the page: a host worker that runs scenarios on the extension's instance workers.

import type { HostRequest, HostResponse } from './protocol';

/// The summary of a run of a call site.
export interface RunSummary {
    /// The output columns that `describe` returned
    columns: string[];
    /// Every output: its text if it is one row of text, as the test extensions emit, otherwise null
    outputs: (string | null)[];
    /// The values of the outputs that are Arrow streams with a BigInt column
    values: (number | null)[][];
    progress: number;
    metrics: Record<string, number>;
    workSubmissions: number;
    workers: number;
    httpWaits: number;
    externalSourceWaits: number;
    yields: number;
    maxWaiting: number;
    maxRunning: number;
    liveRequests: number;
    droppedRequests: number;
    /// The readers, streams and reads of external sources that the extension has not dropped
    liveExternalSources: number;
    /// The resources that the host has not dropped
    liveResources: number;
    /// Whether the request gate opened because enough requests were in flight
    gateOpened: boolean;
    /// What the extension logged, in order: `[level, topic, json]`
    logs: [string, string, string][];
}

export class TestHost {
    private readonly worker = new Worker(new URL('./host_worker.ts', import.meta.url), { type: 'module' });
    private readonly pending = new Map<number, { resolve: (value: unknown) => void; reject: (error: Error) => void }>();
    private lastId = 0;

    constructor() {
        this.worker.onmessage = ({ data }: MessageEvent<HostResponse>) => {
            const pending = this.pending.get(data.id);
            this.pending.delete(data.id);
            if ('error' in data) pending?.reject(new Error(data.error));
            else pending?.resolve(data.result);
        };
    }

    run<T>(scenario: string, args: Record<string, unknown> = {}): Promise<T> {
        const id = ++this.lastId;
        return new Promise<T>((resolve, reject) => {
            this.pending.set(id, { resolve: value => resolve(value as T), reject });
            const request: HostRequest = { id, scenario, args };
            this.worker.postMessage(request);
        });
    }

    terminate(): void {
        this.worker.terminate();
    }
}
