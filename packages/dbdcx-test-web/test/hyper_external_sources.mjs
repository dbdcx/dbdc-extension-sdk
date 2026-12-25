// The extension `external_sources` in Hyper, which reads the files that the test mounts.

export default ({ sql, files, assertEqual }) => {
    it('reads files', async () => {
        const [a, b] = await files({ 'a.txt': 'text\n1', 'b.txt': '2' });
        const { columns, rows } = await sql(`SELECT * FROM read_external_sources(ARRAY['${a}', '${b}']) ORDER BY 1`);
        assertEqual([columns, rows], [['text'], [[`${a}: text\n1`], [`${b}: 2`]]], 'a row for each file');
    });
};
