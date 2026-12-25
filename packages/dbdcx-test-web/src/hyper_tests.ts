// The page of `dbdcx_hyper_test`: SQL tests of an extension in Hyper. It installs the extension with the public API of
// hyperdb-wasm, which declares the functions of the manifest, like an application does.

import { assert, assertEqual } from './assert';
import { runMocha } from './mocha';

/// What the page uses of hyperdb-wasm, which is not part of the bundle.
interface Table {
    schema: { fields: { name: string }[] };
    numRows: number;
    getChildAt(column: number): { get(row: number): unknown } | null;
}
interface Connection {
    installExtension(
        source: { bytes: Uint8Array },
        options?: { functions: { name: string; httpAllowedOrigins: string[] }[] },
    ): Promise<{ name: string }[]>;
    query(sql: string): Promise<Table>;
    close(): Promise<void>;
}
interface Database {
    connect(): Promise<Connection>;
    mount(directory: object, options: { path: string }): Promise<unknown>;
}
interface HyperModule {
    HyperDB: { create(options: object): Promise<Database> };
    MemoryDirectory: new (options: { files: Record<string, Blob> }) => object;
}

export interface QueryResult {
    /// The names of the columns
    columns: string[];
    /// The values as text, null for NULL. Without ORDER BY, rows have no order
    rows: (string | null)[][];
}

/// What a test module gets: it exports by default a function of this that defines tests with Mocha.
export interface HyperTestContext {
    /// Runs a statement in Hyper, where the functions of the extension have the names of the manifest; rejects with the
    /// error of Hyper, which does not have the message of the extension. Columns are booleans, numbers or text; cast
    /// others to text in SQL, e.g. dates and numerics.
    sql(statement: string): Promise<QueryResult>;
    /// Makes files available to Hyper. Returns their paths in the same order, for parameters that are external sources.
    files(files: Record<string, Uint8Array | string>): Promise<string[]>;
    /// The URL of the server of the test, if it has one. The extension may send requests only to it
    server: string | null;
    assert: typeof assert;
    assertEqual: typeof assertEqual;
}

function text(value: unknown, column: string): string | null {
    if (value === null || value === undefined) return null;
    if (['string', 'number', 'bigint', 'boolean'].includes(typeof value)) return String(value);
    throw new Error(`cast the column ${column} to text`);
}

const base = new URL('./', location.href).href;

runMocha(async () => {
    const { tests, server }: { tests: string[]; server: string | null } = await (
        await fetch(new URL('tests.json', base))
    ).json();
    const hyper: HyperModule = await import(/* @vite-ignore */ new URL('hyper/browser.js', base).href);
    const database = await hyper.HyperDB.create({
        storage: 'memory',
        settings: {
            experimental_udf_creation: true,
            http_location_allow_http: true,
            http_location_allowlist: server ? [new URL(server).hostname] : [],
        },
    });
    const bytes = new Uint8Array(await (await fetch(new URL('extension.wasm', base))).arrayBuffer());
    let connection = await database.connect();
    const functions = await connection.installExtension({ bytes });
    if (server) {
        // Origins are granted per function. The functions are temporary, so another connection does not have them
        await connection.close();
        connection = await database.connect();
        const granted = functions.map(({ name }) => ({ name, httpAllowedOrigins: [new URL(server).origin] }));
        await connection.installExtension({ bytes }, { functions: granted });
    }

    const sql = async (statement: string): Promise<QueryResult> => {
        const table = await connection.query(statement);
        const columns = table.schema.fields.map(field => field.name);
        const vectors = columns.map((_, index) => table.getChildAt(index));
        const rows = Array.from({ length: table.numRows }, (_, row) =>
            vectors.map((vector, index) => text(vector?.get(row), columns[index])),
        );
        return { columns, rows };
    };
    let mounts = 0;
    const files = async (contents: Record<string, Uint8Array | string>): Promise<string[]> => {
        const path = `/mnt/external/files${mounts++}`;
        const blobs = Object.entries(contents).map(([name, content]) => [name, new Blob([content as BlobPart])]);
        await database.mount(new hyper.MemoryDirectory({ files: Object.fromEntries(blobs) }), { path });
        return Object.keys(contents).map(name => `${path}/${name}`);
    };
    const context: HyperTestContext = { sql, files, server, assert, assertEqual };
    for (const test of tests) {
        const module: { default(context: HyperTestContext): void } = await import(
            /* @vite-ignore */ new URL(test, base).href
        );
        module.default(context);
    }
});
