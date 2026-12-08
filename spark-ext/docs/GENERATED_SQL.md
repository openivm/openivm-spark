# Generated SQL dialect

The Spark SQL generation boundary translates DuckDB pattern operators `~~`,
`!~~`, `~~*` and `!~~*` to LIKE, NOT LIKE, ILIKE and NOT ILIKE. String literals,
quoted identifiers and comments are protected; source business SQL is unchanged.
The native infinity literal `1e1000` is restored as a Spark DOUBLE infinity;
the native `main.trim` builtin is restored as an unqualified Spark `trim` call.

Native compilation preserves semicolons inside string literals and quoted
identifiers. Initial-load statement extraction recognizes terminators only
outside quoted regions and comments, preserving literal values through CREATE
and incremental REFRESH.

For native binding failures, unqualified-column `UNIX_TIMESTAMP`, boolean `LOWER`, and
`TIMESTAMPDIFF(SECOND, ...)` calls are retried through a Spark-evaluated bridge.
Other argument shapes are not covered by this retry.

The expression bridge preserves Spark evaluation for supported expressions
while the native compiler classifies the view. Literal-only date arithmetic
using `DATE_ADD` and `DATE_SUB` is folded with Spark semantics into typed date
literals so native planning can evaluate static date cutoffs.
Daily `EXPLODE(SEQUENCE(...))`
with DATE column bounds and `INTERVAL 1 DAY` is supported, including multiple
generators. Struct ordering keys are bridged only for bounded `MAX_BY` shapes;
this is not a general translation of Spark struct ordering to DuckDB.
The compiler expands `MAX_BY(STRUCT(*), ...)` row fields and struct projections
using the analyzed Spark schema. Direct `MAX(NAMED_STRUCT(...))` and
`COUNT(DISTINCT NAMED_STRUCT(...))` use native structs for planning, but
Spark evaluates the original aggregate and struct expressions.

Numeric `ROWS` frame bounds are emitted as Spark integer literals instead of
DuckDB's BIGINT casts. `RANGE` frame bounds retain their original types.

See [materialized views](MATERIALIZED_VIEWS.md) for refresh strategies and
[generated action diagnostics](EXECUTION_TELEMETRY.md#generated-action-diagnostics)
for compiler-source attribution limits.
