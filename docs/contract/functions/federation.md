# Query Federation (0.2.0-draft)

A table function opts into query federation by returning `Description.federation` in the
[draft functions schema](../../../spec/current/functions/functions.fbs). An ordinary caller can ignore this field.

## Planning

| Source | What the host passes to `describe_call` | What the function returns alongside its Arrow schema |
| --- | --- | --- |
| Remote table | `Metadata.federation.table_name` in place of SQL | The dialect and the resolved table name |
| Query | SQL as the first constant string argument | The dialect |

The host checks that it supports the dialect. For a table, it also checks that the function returned a resolved
`qualified_name`. The table component is required. The database and schema qualifiers are optional. The function
returns unquoted components so the host can quote each one according to the dialect.

A column's Arrow field can carry its remote SQL type in `dbdcx:native_type` (`NATIVE_TYPE` in both SDKs).
For example, the host may need to distinguish `VARCHAR(40)` from `TEXT` when generating a cast, even if both arrive
as Arrow strings. The dialect determines which type names the host understands and when it needs them.

## Execution

The host combines sources only when the configured function, effective settings and dialect identify the same target.
It sends fresh metadata to `run` with the same function name and settings, the final SQL as the first argument and the
expected output columns in `result_schema`, a schema-only Arrow IPC stream. The executor reads `string_argument(0)`
for direct and composed queries alike. It produces the final projection, which can differ from either source schema.
Federated sources have no table inputs or source-specific `plan_data`.

See the [test that combines two sources](../../../packages/dbdcx-test-native/tests/federation.rs).
