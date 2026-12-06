// The page's side of the Web Worker that runs the host module: scenarios as promises.

export class Host {
    constructor() {
        this.worker = new Worker(new URL('./worker.js', import.meta.url), { type: 'module' });
        this.pending = new Map();
        this.lastId = 0;
        this.worker.onmessage = ({ data: { id, result, error } }) => {
            const { resolve, reject } = this.pending.get(id);
            this.pending.delete(id);
            if (error) reject(new Error(error));
            else resolve(result);
        };
    }

    run(scenario, args = {}) {
        const id = ++this.lastId;
        return new Promise((resolve, reject) => {
            this.pending.set(id, { resolve, reject });
            this.worker.postMessage({ id, scenario, args });
        });
    }
}
