/** The versions of the contract that this package runs extensions of, e.g. `0.1.0`. */
export declare const contracts: readonly string[];

/** The functions of the host, or the exports of an instance, by interface, e.g. `dbdcx:runtime/tasks`. */
export type DBDCInterfaces = Record<string, Record<string, unknown>>;

export interface DBDCInstanceOptions {
    /** Gets what the instance writes to stdout and stderr; by default their lines go to the console. */
    output?: (stream: 'stdout' | 'stderr', bytes: Uint8Array) => void;
}

/** An extension, compiled: instantiate it as often as it should run calls in parallel. */
export declare class DBDCExtension {
    /** The version of the contract that the extension was built for */
    readonly contract: string;
    /** The code module of the extension */
    readonly module: WebAssembly.Module;
    /**
     * An instance: its exports by interface, e.g. `taskExecution`. `imports` are the functions of the host by
     * interface, without version, e.g. `dbdcx:runtime/tasks`; WASI comes from this package and cannot be replaced.
     */
    instantiate(imports: DBDCInterfaces, options?: DBDCInstanceOptions): Promise<DBDCInterfaces>;
}

/** Compiles an extension: the bytes of its component. */
export declare function load(bytes: BufferSource): Promise<DBDCExtension>;

/**
 * Compiles an extension while it downloads: a response, or the promise of one, with its component. The code module is
 * compiled as it arrives, like `WebAssembly.compileStreaming` does, and the rest of the component is not downloaded.
 */
export declare function loadStreaming(source: Response | PromiseLike<Response>): Promise<DBDCExtension>;

/**
 * The extension of a code module that is already compiled, such as the `module` of an extension that was posted to a
 * worker.
 */
export declare function fromModule(module: WebAssembly.Module): Promise<DBDCExtension>;

/** The version of the contract in the names of a code module's imports and exports of dbdcx interfaces. */
export declare function contractOf(module: WebAssembly.Module): string;
