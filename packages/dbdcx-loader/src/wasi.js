// The WASI of every instance: the interfaces that the adapter of WASI preview 1 imports, the same in browsers, Node.js
// and other runtimes. An extension gets clocks and random bytes, writes stdout and stderr to the host, and nothing more:
// no environment, no arguments, no stdin, no files, no terminal. `exit` traps.

const dispose = Symbol.dispose ?? Symbol.for('dispose');

/// A stream that ended: what reading stdin gives.
const closed = () => {
    throw { tag: 'closed' };
};

/// Nanoseconds of the monotonic clock.
const monotonicNow = () => BigInt(Math.round(performance.now() * 1e6));

/// A cell to wait on where Atomics.wait may block (workers, Node.js); null where it may not (main threads).
let waitCell;
function sleepUntil(deadline) {
    for (let remaining = deadline - monotonicNow(); remaining > 0n; remaining = deadline - monotonicNow()) {
        if (waitCell === undefined) {
            try {
                waitCell = new Int32Array(new SharedArrayBuffer(4));
                Atomics.wait(waitCell, 0, 0, 0);
            } catch {
                waitCell = null;
            }
        }
        if (waitCell) Atomics.wait(waitCell, 0, 0, Number(remaining) / 1e6);
    }
}

class Pollable {
    /// The monotonic time at which it is ready, in nanoseconds; ready at once without one.
    #deadline;
    constructor(deadline = 0n) {
        this.#deadline = deadline;
    }
    ready() {
        return monotonicNow() >= this.#deadline;
    }
    block() {
        sleepUntil(this.#deadline);
    }
    get deadline() {
        return this.#deadline;
    }
    [dispose]() {}
}

/// The indices of the pollables that are ready, after waiting for the first of them.
function poll(pollables) {
    if (pollables.length === 0) throw new Error('poll needs at least one pollable');
    const first = pollables.reduce((first, pollable) => (pollable.deadline < first ? pollable.deadline : first), Infinity);
    sleepUntil(first);
    return new Uint32Array(pollables.flatMap((pollable, index) => (pollable.ready() ? [index] : [])));
}

class IoError {
    #message;
    constructor(message) {
        this.#message = message;
    }
    toDebugString() {
        return this.#message;
    }
    [dispose]() {}
}

class InputStream {
    read() {
        closed();
    }
    blockingRead() {
        closed();
    }
    skip() {
        closed();
    }
    blockingSkip() {
        closed();
    }
    subscribe() {
        return new Pollable();
    }
    [dispose]() {}
}

/// The most bytes that one write may have.
const WRITE_PERMIT = 1n << 20n;

class OutputStream {
    #write;
    constructor(write) {
        this.#write = write;
    }
    checkWrite() {
        return WRITE_PERMIT;
    }
    write(bytes) {
        this.#write(bytes);
    }
    blockingWriteAndFlush(bytes) {
        this.#write(bytes);
    }
    flush() {}
    blockingFlush() {}
    subscribe() {
        return new Pollable();
    }
    writeZeroes(length) {
        this.#write(new Uint8Array(Number(length)));
    }
    blockingWriteZeroesAndFlush(length) {
        this.#write(new Uint8Array(Number(length)));
    }
    splice() {
        closed();
    }
    blockingSplice() {
        closed();
    }
    [dispose]() {}
}

/// Resources that an instance never gets: there are no files and no terminals.
class Descriptor {
    [dispose]() {}
}
class DirectoryEntryStream {
    [dispose]() {}
}
class TerminalInput {
    [dispose]() {}
}
class TerminalOutput {
    [dispose]() {}
}

/// Writes the lines of stdout and stderr to the console.
function consoleOutput() {
    const decoders = { stdout: new TextDecoder(), stderr: new TextDecoder() };
    const lines = { stdout: '', stderr: '' };
    return (stream, bytes) => {
        const text = lines[stream] + decoders[stream].decode(bytes, { stream: true });
        const parts = text.split('\n');
        lines[stream] = parts.pop();
        for (const line of parts) (stream === 'stderr' ? console.error : console.log)(line);
    };
}

/// The largest buffer that crypto.getRandomValues fills at once.
const RANDOM_CHUNK = 65536;

/// The WASI imports of one instance, by interface. `output(stream, bytes)` gets what it writes to stdout and stderr.
export function createWasi(output = consoleOutput()) {
    const stdout = new OutputStream(bytes => output('stdout', bytes));
    const stderr = new OutputStream(bytes => output('stderr', bytes));
    const stdin = new InputStream();
    return {
        'wasi:cli/environment': { getArguments: () => [], getEnvironment: () => [] },
        'wasi:cli/exit': {
            exit(status) {
                throw new Error(`the extension exited${status?.tag === 'err' ? ' with an error' : ''}`);
            },
        },
        'wasi:cli/stdin': { getStdin: () => stdin },
        'wasi:cli/stdout': { getStdout: () => stdout },
        'wasi:cli/stderr': { getStderr: () => stderr },
        'wasi:cli/terminal-input': { TerminalInput },
        'wasi:cli/terminal-output': { TerminalOutput },
        'wasi:cli/terminal-stdin': { getTerminalStdin: () => undefined },
        'wasi:cli/terminal-stdout': { getTerminalStdout: () => undefined },
        'wasi:cli/terminal-stderr': { getTerminalStderr: () => undefined },
        'wasi:clocks/monotonic-clock': {
            now: monotonicNow,
            resolution: () => 1000n,
            subscribeInstant: instant => new Pollable(instant),
            subscribeDuration: duration => new Pollable(monotonicNow() + duration),
        },
        'wasi:clocks/wall-clock': {
            now() {
                const milliseconds = Date.now();
                return { seconds: BigInt(Math.floor(milliseconds / 1000)), nanoseconds: (milliseconds % 1000) * 1e6 };
            },
            resolution: () => ({ seconds: 0n, nanoseconds: 1e6 }),
        },
        'wasi:filesystem/preopens': { getDirectories: () => [] },
        'wasi:filesystem/types': { Descriptor, DirectoryEntryStream, filesystemErrorCode: () => undefined },
        'wasi:io/error': { Error: IoError },
        'wasi:io/poll': { Pollable, poll },
        'wasi:io/streams': { InputStream, OutputStream },
        'wasi:random/random': {
            getRandomBytes(length) {
                const bytes = new Uint8Array(Number(length));
                for (let at = 0; at < bytes.length; at += RANDOM_CHUNK) {
                    crypto.getRandomValues(bytes.subarray(at, at + RANDOM_CHUNK));
                }
                return bytes;
            },
            getRandomU64: () => crypto.getRandomValues(new BigUint64Array(1))[0],
        },
    };
}
