// The page of `dbdcx_hyper_test`: SQL tests of an extension in Hyper (sql_tests.ts). It installs the extension with the
// public API of hyperdb-wasm and names the functions of the manifest, like an application does. The statements of
// all files run on one connection.

import { runMocha } from './mocha';
import { parseSqlTests, runSqlTest, type SqlTest, substitute, type Value } from './sql_tests';

/// What the page uses of hyperdb-wasm, which is not part of the bundle.
interface Table {
    schema: { fields: { name: string }[] };
    numRows: number;
    getChildAt(column: number): { get(row: number): unknown } | null;
}
interface Connection {
    installExtension(
        source: { bytes: Uint8Array },
        options?: { functions: { name: string; httpAllowedOrigins?: string[] }[] },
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

/// A value of a result.
function value(value: unknown, column: string): Value {
    if (value === null || value === undefined) return null;
    if (['string', 'number', 'bigint', 'boolean'].includes(typeof value)) return value as Value;
    throw new Error(`cast the column ${column} to text`);
}

const base = new URL('./', location.href).href;
const load = async (path: string) => {
    const response = await fetch(new URL(path, base));
    if (!response.ok) throw new Error(`${path}: ${response.status}`);
    return response;
};
const FILES = '/mnt/external/files';

runMocha(async () => {
    const { tests, files, server }: { tests: string[]; files: string[]; server: string | null } = await (
        await load('tests.json')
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
    if (files.length > 0) {
        const contents = await Promise.all(files.map(async name => [name, await (await load(`files/${name}`)).blob()]));
        await database.mount(new hyper.MemoryDirectory({ files: Object.fromEntries(contents) }), { path: FILES });
    }
    const bytes = new Uint8Array(await (await load('extension.wasm')).arrayBuffer());
    let connection = await database.connect();
    const functions = await connection.installExtension({ bytes });
    // Applications grant origins per function, so they install the functions by name, which needs unique names. The
    // functions are temporary, so another connection does not have them
    await connection.close();
    connection = await database.connect();
    const origins = server ? { httpAllowedOrigins: [new URL(server).origin] } : {};
    await connection.installExtension({ bytes }, { functions: functions.map(({ name }) => ({ name, ...origins })) });

    const query = async (sql: string): Promise<Value[][]> => {
        const table = await connection.query(sql);
        const vectors = table.schema.fields.map(({ name }, index) => ({ name, vector: table.getChildAt(index) }));
        return Array.from({ length: table.numRows }, (_, row) =>
            vectors.map(({ name, vector }) => value(vector?.get(row), name)),
        );
    };
    const variables: Record<string, string> = { files: FILES };
    if (server) Object.assign(variables, { server, server_port: new URL(server).port });
    for (const path of tests) {
        const name = path.replace(/^tests\/\d+\//, '');
        const text = substitute(await (await load(path)).text(), variables);
        let records: SqlTest[];
        try {
            records = parseSqlTests(text);
        } catch (error) {
            throw new Error(`${name}: ${(error as Error).message}`);
        }
        for (const record of records) {
            it(`${name}:${record.line}`, () => runSqlTest(record, query));
        }
    }
});
