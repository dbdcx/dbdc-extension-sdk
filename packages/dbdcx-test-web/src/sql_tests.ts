// The format of the SQL tests of `dbdcx_hyper_test`: a part of the format of Hyper's own .test files, with the same
// meaning. The rest is rejected. The README of dbdcx-driver describes it for authors of extensions.

/// A statement and what it must do.
export interface SqlTest {
    /// The line where it starts, from 1
    line: number;
    sql: string;
    expect:
        | { kind: 'ok' }
        /// It fails, with one of these SQLSTATEs and from this source, if there are any
        | { kind: 'error'; states: string[]; source: string | null }
        /// It returns these rows. The signature has a letter per column, which says how its values are rendered
        | { kind: 'rows'; signature: string; tsv: boolean; sorted: boolean; rows: string[][] };
}

export type Value = string | number | bigint | boolean | null;

/// The tests of a file. An empty line ends a record; between records, lines that start with `#` are comments.
export function parseSqlTests(text: string): SqlTest[] {
    const lines = text.split(/\r?\n/);
    const tests: SqlTest[] = [];
    let at = 0;
    while (at < lines.length) {
        const line = at + 1;
        const head = lines[at++].trim();
        if (!head || head.startsWith('#')) continue;
        const block: string[] = [];
        while (at < lines.length && lines[at].trim()) block.push(lines[at++]);
        try {
            tests.push({ line, ...parseRecord(head, block) });
        } catch (error) {
            throw new Error(`line ${line}: ${(error as Error).message}`);
        }
    }
    if (tests.length === 0) throw new Error('the file has no tests');
    return tests;
}

function parseRecord(head: string, block: string[]): Omit<SqlTest, 'line'> {
    const separator = block.indexOf('----');
    const statement = /^statement (?:ok|(error)(?: ([0-9A-Z]{5}(?:,[0-9A-Z]{5})*)(?: ([a-z]+))?)?)$/.exec(head);
    if (statement) {
        if (separator >= 0) throw new Error('a statement has no results, use query');
        if (block.length === 0) throw new Error('there is no SQL');
        const [, error, states, source] = statement;
        return {
            sql: block.join('\n'),
            expect: error
                ? { kind: 'error', states: states?.split(',') ?? [], source: source ?? null }
                : { kind: 'ok' },
        };
    }
    const query = /^query (tsv )?([NI]+)(?: (nosort|rowsort))?$/.exec(head);
    if (!query) {
        throw new Error(
            'expected statement ok, statement error [<SQLSTATE>,... [<source>]] or ' +
                `query [tsv] <N or I per column> [nosort|rowsort], got: ${head}`,
        );
    }
    if (separator < 0) throw new Error('a query needs ---- before its results, also if it has none');
    if (separator === 0) throw new Error('there is no SQL');
    const [tsv, signature] = [!!query[1], query[2]];
    const results = block.slice(separator + 1);
    const width = signature.length;
    if (!tsv && results.length % width) throw new Error(`${results.length} values are no rows of ${width} columns`);
    const rows = tsv
        ? results.map(row => row.split('\t'))
        : Array.from({ length: results.length / width }, (_, row) => results.slice(row * width, (row + 1) * width));
    const odd = rows.find(row => row.length !== width);
    if (odd) throw new Error(`the row "${odd.join('\\t')}" has ${odd.length} values between tabs, not ${width}`);
    const sql = block.slice(0, separator).join('\n');
    return { sql, expect: { kind: 'rows', signature, tsv, sorted: query[3] === 'rowsort', rows } };
}

/// A value as in the files: as it is for `N`, as the nearest integer for `I`, with halves away from zero.
function render(value: Value, format: string): string {
    if (value === null) return 'NULL';
    if (value === '') return '(empty)';
    if (format === 'I' && typeof value === 'number') {
        return String(BigInt(Math.sign(value) * Math.round(Math.abs(value))));
    }
    const text = String(value);
    if (/[\t\r\n]/.test(text)) throw new Error(`a value has a tab or a line break: ${JSON.stringify(text)}`);
    return text;
}

/// What an error of hyperdb-wasm says about itself.
interface HyperError {
    message: string;
    sqlState?: string;
    errorSource?: string;
    /// The message of the extension, if it failed
    detail?: string;
}

const describeError = ({ sqlState, errorSource, message, detail }: HyperError) =>
    `${sqlState} ${errorSource}: ${message}${detail ? `\nDETAIL: ${detail}` : ''}`;

/// Runs a test; rejects with what was different.
export async function runSqlTest({ sql, expect }: SqlTest, query: (sql: string) => Promise<Value[][]>): Promise<void> {
    let result: Value[][];
    try {
        result = await query(sql);
    } catch (thrown) {
        const error = thrown as HyperError;
        if (expect.kind !== 'error') throw new Error(`${describeError(error)}\n\n${sql}`);
        const { states, source } = expect;
        if (states.length && !states.includes(error.sqlState ?? '')) {
            throw new Error(`expected the SQLSTATE ${states.join(' or ')}, got ${describeError(error)}\n\n${sql}`);
        }
        if (source && source !== error.errorSource?.toLowerCase()) {
            throw new Error(`expected an error of the source ${source}, got ${describeError(error)}\n\n${sql}`);
        }
        return;
    }
    if (expect.kind === 'ok') return;
    if (expect.kind === 'error') throw new Error(`the statement did not fail:\n${sql}`);

    const { signature, tsv, sorted, rows } = expect;
    const odd = result.find(row => row.length !== signature.length);
    if (odd) throw new Error(`the query has ${odd.length} columns, not ${signature.length}:\n${sql}`);
    const actual = result.map(row => row.map((value, column) => render(value, signature[column])));
    // Like Hyper, sorts only what the query returns: the file has the rows in this order
    const key = (row: string[]) => row.join('\t');
    if (sorted) actual.sort((a, b) => (key(a) < key(b) ? -1 : key(a) > key(b) ? 1 : 0));
    if (actual.length !== rows.length || actual.some((row, index) => key(row) !== key(rows[index]))) {
        const block = (rows: string[][]) => rows.map(row => row.join(tsv ? '\t' : '\n')).join('\n') || '(no rows)';
        throw new Error(`other results\nexpected:\n${block(rows)}\ngot:\n${block(actual)}\n\n${sql}`);
    }
}

/// Replaces `${name}`; other text stays, because SQL and scripts within it can have dollar signs.
export function substitute(text: string, variables: Record<string, string>): string {
    return text.replace(/\$\{(\w+)\}/g, (all, name: string) => variables[name] ?? all);
}
