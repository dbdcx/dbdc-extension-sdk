#!/usr/bin/env bash
set -euo pipefail
runner="$PWD/$1"
simple="$PWD/$2"
lifecycle="$PWD/$3"
sources="$PWD/$4"
examples="$PWD/$5"
cd "$TEST_TMPDIR"
"$runner" run "$lifecycle" --case "$examples/http.json" --trace >rows 2>trace
grep -Fx 'first, second, third' rows
grep -Fx 'Run' trace
"$runner" run "$sources" --case "$examples/sources.json" >rows
grep -Fx 2345 rows
"$runner" run "$simple" --case "$examples/integers.json" --output-dir batches --debug
if "$runner" run "$simple" --case "$examples/integers.json" --output-dir batches 2>error; then exit 1; fi
grep -F 'must be empty' error
mkdir cases
cat > cases/double.json <<'JSON'
{"function":"double","kind":"scalar","settings":{"drop_rows":"0"},"arguments":[{"input":"../batches/000000.arrow"}],"expected":{"rows":4}}
JSON
"$runner" test "$simple" --cases cases | grep -Fx 'PASS cases/double.json'
echo '{"function":"integers","settings":{"count":"10"},"expected":{"rows":1}}' >cases/wrong.json
if "$runner" test "$simple" --cases cases 2>error; then exit 1; fi
grep -F 'expected 1 rows, got 10' error
echo '{"function":"fetch_around_task"}' >unmatched.json
if "$runner" run "$lifecycle" --case unmatched.json 2>error; then exit 1; fi
grep -F 'no HTTP fixture' error
