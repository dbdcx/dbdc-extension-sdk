#!/usr/bin/env bash
set -euo pipefail
driver="$PWD/$1"
simple="$PWD/$2"
lifecycle="$PWD/$3"
sources="$PWD/$4"
examples="$PWD/$5"
cd "$TEST_TMPDIR"
test "${driver##*/}" = dbdcx-driver
"$driver" --help >help
for command in run lldb test; do
    grep -q "^dbdcx-driver $command " help
done
"$driver" run "$lifecycle" --backend wasmtime --case "$examples/http.json" --trace >rows 2>trace
grep -Fx 'first, second, third' rows
grep -Fx 'Run' trace
if "$driver" run "$lifecycle" --case "$examples/http.json" --allow-http http://mock 2>error; then exit 1; fi
grep -F 'cannot combine --allow-http with mock HTTP responses' error
if "$driver" run "$lifecycle" --case "$examples/http.json" --allow-http 'http://*.example.com' 2>error; then exit 1; fi
grep -F 'expected an HTTP origin' error
"$driver" run "$sources" --case "$examples/sources.json" >rows
grep -Fx 2345 rows
# The Rust client of native Hyper leaves the detail of an error out, which has the message of the extension
if [[ ${DBDCX_BACKEND:-} != hyper ]]; then
    cp "$examples/part.txt" .
    sed 's/"random", 2, 4/"random", -1, 4/' "$examples/sources.json" >negative.json
    if "$driver" run "$sources" --case negative.json 2>error; then exit 1; fi
    grep -F 'the offset and the length must not be negative' error
fi
"$driver" run "$simple" --case "$examples/integers.json" --output-dir batches --debug --backend wasmtime
"$driver" run "$simple" --case "$examples/integers.json" >rows
grep -Fx 9 rows
if [[ ${DBDCX_BACKEND:-} = hyper && -n ${HYPERD_PATH:-} ]]; then
    DBDCX_BACKEND=wasmtime HYPERD_PATH=/missing "$driver" run "$simple" --case "$examples/integers.json" \
        --hyperd "$HYPERD_PATH" --trace >rows 2>trace
    grep -F 'Hyper server: ' trace
    grep -Fx 9 rows
fi
if [[ ${DBDCX_BACKEND:-} = hyper-wasm ]]; then
    "$driver" run "$simple" --case "$examples/integers.json" --trace >rows 2>trace
    package=$(sed -n 's/^Hyper Wasm package: //p' trace)
    test -f "$package/dist/raw.browser.js"
    if DBDCX_BROWSER=node "$driver" run "$simple" --case "$examples/integers.json" 2>error; then exit 1; fi
    grep -F 'unknown DBDCX_BROWSER' error
    DBDCX_BACKEND=wasmtime HYPER_WASM_PATH=/missing "$driver" run "$simple" --case "$examples/integers.json" \
        --hyper-wasm-path "$package" >rows
    grep -Fx 9 rows
fi
if [[ ${DBDCX_BACKEND:-} = hyper || ${DBDCX_BACKEND:-} = hyper-wasm ]]; then
    if "$driver" run "$lifecycle" --case "$examples/http.json" 2>error; then exit 1; fi
    grep -F 'mock HTTP responses require the wasmtime backend' error
fi
if "$driver" run "$simple" --case "$examples/integers.json" --output-dir batches 2>error; then exit 1; fi
grep -F 'must be empty' error
mkdir cases
cat > cases/double.json <<'JSON'
{"function":"double","kind":"scalar","arguments":[{"input":"../batches/000000.arrow"}],"expected":{"rows":4}}
JSON
"$driver" test "$simple" --cases cases | grep -Fx 'PASS cases/double.json'
echo '{"function":"integers","arguments":[10],"expected":{"rows":1}}' >cases/wrong.json
if "$driver" test "$simple" --cases cases 2>error; then exit 1; fi
grep -F 'expected 1 rows, got 10' error
echo '{"function":"integers","arguments":[10],"expected":{"batches":42}}' >cases/wrong.json
if "$driver" test "$simple" --cases cases 2>error; then exit 1; fi
grep -F 'expected 42 batches' error
echo '{"function":"fetch_around_work"}' >unmatched.json
if "$driver" run "$lifecycle" --backend wasmtime --case unmatched.json 2>error; then exit 1; fi
grep -F 'no HTTP fixture' error
if "$driver" run "$simple" --backend unknown --case "$examples/integers.json" 2>error; then exit 1; fi
grep -F 'unknown dbdcx backend' error
if "$driver" run "$simple" --hyperd "$PWD/missing" --case "$examples/integers.json" 2>error; then exit 1; fi
grep -E 'Hyper support is disabled|hyperd .*missing' error
if "$driver" run "$simple" --hyper-wasm-path "$PWD/missing" --case "$examples/integers.json" 2>error; then exit 1; fi
grep -E 'Hyper Wasm support is disabled|hyperdb-wasm .*missing' error
if "$driver" run "$simple" --backend hyper-wasm --hyperd /missing --case "$examples/integers.json" 2>error; then exit 1; fi
grep -F 'matching path override' error
