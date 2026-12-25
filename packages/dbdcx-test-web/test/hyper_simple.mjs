// The extension `simple` in Hyper: scalar functions, one with a result of a type that Arrow does not have, and a table
// function.

export default ({ sql, assertEqual }) => {
    describe('simple', () => {
        it('evaluates a scalar function', async () => {
            const { columns, rows } = await sql('SELECT x, double(x) AS y FROM (VALUES (1), (2), (NULL)) AS t(x) ORDER BY x');
            assertEqual(columns, ['x', 'y'], 'the columns');
            assertEqual(rows, [['1', '2'], ['2', '4'], [null, null]], 'the rows');
        });

        it('takes JSON of a scalar function', async () => {
            const { rows } = await sql("SELECT (number_json(x) ->> 'number') FROM (VALUES (3)) AS t(x)");
            assertEqual(rows, [['3']], 'a field of the object');
        });

        it('scans a table function', async () => {
            const { rows } = await sql('SELECT count(*), sum(value) FROM integers(1000)');
            assertEqual(rows, [['1000', '499500']], 'every number once');
        });
    });
};
