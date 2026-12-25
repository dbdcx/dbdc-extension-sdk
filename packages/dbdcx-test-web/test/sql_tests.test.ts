// The format of the SQL tests of extensions, without Hyper.

import { assert, assertEqual } from '../src/assert';
import { parseSqlTests, runSqlTest, substitute, type Value } from '../src/sql_tests';

const failure = async (run: () => unknown): Promise<string> => {
    try {
        await run();
    } catch (error) {
        return (error as Error).message;
    }
    return 'no error';
};

/// The error of a record whose statement returns these rows, or fails.
const check = (record: string, result: Value[][] | Error) =>
    failure(() =>
        runSqlTest(parseSqlTests(record)[0], async () => {
            if (result instanceof Error) throw result;
            return result;
        }),
    );

describe('SQL tests', () => {
    it('are records between empty lines', () => {
        const tests = parseSqlTests(
            [
                '# A comment\n',
                'statement ok\nCREATE TABLE t(x int)\n',
                'query NI rowsort\nSELECT a,\n  b\n----\nx y\n1\nz\n2\n',
                'query tsv NN\nSELECT\n----\na b\tc\n',
                'statement error 22012,22003 user\nSELECT 1/0\n',
            ].join('\n'),
        );
        const rows = (signature: string, tsv: boolean, sorted: boolean, rows: string[][]) => ({
            kind: 'rows' as const,
            signature,
            tsv,
            sorted,
            rows,
        });
        assertEqual(
            tests,
            [
                { line: 3, sql: 'CREATE TABLE t(x int)', expect: { kind: 'ok' } },
                { line: 6, sql: 'SELECT a,\n  b', expect: rows('NI', false, true, [['x y', '1'], ['z', '2']]) },
                { line: 15, sql: 'SELECT', expect: rows('NN', true, false, [['a b', 'c']]) },
                { line: 20, sql: 'SELECT 1/0', expect: { kind: 'error', states: ['22012', '22003'], source: 'user' } },
            ],
            'the records',
        );
    });

    it('reject what they do not support, instead of skipping it', async () => {
        const cases = [
            ['', 'no tests'],
            ['SELECT 1', 'line 1: expected statement ok'],
            ['query T\nSELECT 1\n----\n1', 'expected statement ok'],
            ['query regex\nSELECT 1\n----\n1', 'expected statement ok'],
            ['query N valuesort\nSELECT 1\n----\n1', 'expected statement ok'],
            ['statement error division by zero\nSELECT 1/0', 'expected statement ok'],
            ['query N\nSELECT 1', 'needs ----'],
            ['query N\n----\n1', 'no SQL'],
            ['query NN\nSELECT 1, 2\n----\n1', '1 values are no rows of 2 columns'],
            ['query tsv NN\nSELECT 1, 2\n----\n1 2', '1 values between tabs, not 2'],
            ['statement ok\nSELECT 1\n----\n1', 'use query'],
        ];
        for (const [text, message] of cases) {
            const error = await failure(() => parseSqlTests(text));
            assert(error.includes(message), `${JSON.stringify(text)}: ${error}`);
        }
    });

    it('compare rows', async () => {
        const rows: Value[][] = [[null, 1n], ['', 2]];
        const flat = 'query NN\nSELECT\n----\nNULL\n1\n(empty)\n2';
        const tsv = 'query tsv NN\nSELECT\n----\nNULL\t1\n(empty)\t2';
        for (const record of [flat, tsv]) {
            assertEqual(await check(record, rows), 'no error', 'the same rows');
            for (const other of [[], [rows[0]], [rows[1], rows[0]], [rows[0], ['', 3]]]) {
                assert((await check(record, other)).includes('other results'), `${other}`);
            }
            assert((await check(record, [[1], [2]])).includes('1 columns, not 2'), 'fewer columns');
            assert((await check(record, new Error('broken'))).includes('broken'), 'an error');
        }
        assertEqual(await check('query N\nSELECT\n----', []), 'no error', 'no rows');
        assert((await check('query N\nSELECT\n----\na', [['a\nb']])).includes('line break'), 'a value of two lines');
    });

    it('sort the rows of the query, as text', async () => {
        const rowsort = (values: string) => `query N rowsort\nSELECT\n----\n${values}`;
        assertEqual(await check(rowsort('10\n9'), [[9], [10]]), 'no error', 'in any order');
        assert((await check(rowsort('9\n10'), [[9], [10]])).includes('other results'), 'the file is not sorted');
        assert((await check(rowsort('1\n2'), [[1], [1]])).includes('other results'), 'other rows');
    });

    it('round the columns of the format I', async () => {
        const values = [[2.5], [-2.5], [2.4], [-0.1], [1e21], [7n], [null], ['a']];
        const expected = '3\n-3\n2\n0\n1000000000000000000000\n7\nNULL\na';
        assertEqual(await check(`query I\nSELECT\n----\n${expected}`, values), 'no error', 'the integers');
        assertEqual(await check('query N\nSELECT\n----\n2.5', [[2.5]]), 'no error', 'N keeps the fraction');
    });

    it('expect errors', async () => {
        const error = Object.assign(new Error('division'), { sqlState: '22012', errorSource: 'User' });
        for (const head of ['', ' 22012', ' 22003,22012', ' 22012 user']) {
            assertEqual(await check(`statement error${head}\nSELECT`, error), 'no error', head);
        }
        assert((await check('statement error 22003\nSELECT', error)).includes('got 22012'), 'another SQLSTATE');
        assert((await check('statement error 22012 system\nSELECT', error)).includes('source system'), 'another source');
        assert((await check('statement error\nSELECT', [])).includes('did not fail'), 'no error');
    });

    it('replace only the variables that they know', () => {
        assertEqual(substitute("'${server}/$.x/${y}'", { server: 'http://a' }), "'http://a/$.x/${y}'", 'the text');
    });
});
