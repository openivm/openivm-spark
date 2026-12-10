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
The two-argument `WINDOW(timestamp_column, '1 day')` time bucket is supported
as a projection or grouping key over one table or named CTE. It filters null
timestamps within that SELECT and produces Spark's `start`/`end` timestamp
struct on fixed 24-hour epoch boundaries, independent of session time zone.
Sliding windows, offsets, and `TIMESTAMP_NTZ` inputs are not lowered by this rule.

Daily `EXPLODE(SEQUENCE(...))`
with DATE column bounds and `INTERVAL 1 DAY` is supported, including multiple
generators. Array `EXPLODE` and `EXPLODE_OUTER` are planned as row-local
expansions; supported array expressions such as `TRANSFORM(SEQUENCE(...), ...)`
are evaluated by Spark. A single `LATERAL VIEW` with explicit outputs can
also use array `EXPLODE`, `POSEXPLODE`, `INLINE`, or literal-row-count `STACK`,
including `OUTER`. This does not extend to map generators, wildcard lateral
projections, or multi-column `STACK` in the SELECT list. Deterministic source-free
calendars are STATIC and eligible for STRICT. REFRESH writes no Delta commit
when the stored rows are intact and the relevant Spark settings are unchanged.
If a settings change or recovery requires a rebuild, AUTO can rebuild the view
and STRICT rejects the refresh. Source-free calendars with changing inputs such as `CURRENT_DATE()`
use the original Spark query for AUTO full refresh and SHOW.

Struct ordering keys are bridged only for bounded `MAX_BY` shapes;
this is not a general translation of Spark struct ordering to DuckDB.
An inline `NAMED_STRUCT` ranking key may use explicit string, timestamp, and
decimal casts and same-type `COALESCE` defaults. Spark evaluates those fields,
including `TRY_CAST` and decimal ordering, from the original expressions.
Typed NULL arrays in payloads also retain their original Spark array type.
A single-argument `TRANSFORM` lambda that projects a cast of a struct field
to a one-field string struct uses Spark's original expression, including its
null-element and empty-array behavior.
The compiler expands `MAX_BY(STRUCT(*), ...)` row fields and struct projections
using the analyzed Spark schema. Direct `MAX(NAMED_STRUCT(...))` and
`COUNT(DISTINCT NAMED_STRUCT(...))` use native structs for planning when
every field value is a column reference, a supported scalar literal (numeric,
string, boolean, or NULL), a supported nested struct, or an expression already
handled by the Spark expression bridge. Other computed fields, such as
`id + 1`, are not lowered by this rule. Spark evaluates the resulting aggregate
and struct expressions.

Numeric `ROWS` frame bounds are emitted as Spark integer literals instead of
DuckDB's BIGINT casts. `RANGE` frame bounds retain their original types.

Native scalar equality `MARK` joins in stored recompute queries are emitted as
Spark `IN` subqueries. This preserves nullable marks and does not multiply left
rows when the right side has duplicates.

See [materialized views](MATERIALIZED_VIEWS.md) for refresh strategies and
[generated action diagnostics](EXECUTION_TELEMETRY.md#generated-action-diagnostics)
for compiler-source attribution limits.
