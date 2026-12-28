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
generators. Array `EXPLODE` and `EXPLODE_OUTER` are planned as row-local
expansions; supported array expressions such as `TRANSFORM(SEQUENCE(...), ...)`
are evaluated by Spark. A single `LATERAL VIEW` with explicit outputs can
also use array `EXPLODE`, `POSEXPLODE`, `INLINE`, or literal-row-count `STACK`,
including `OUTER`. This does not extend to map generators, wildcard lateral
projections, or multi-column `STACK` in the SELECT list. Deterministic source-free
calendars are STATIC and eligible for STRICT. REFRESH writes no Delta commit
when the stored rows are intact and the relevant Spark settings are unchanged.
When a session's settings differ from the ones CREATE recorded, as a new
session's catalog options or ids do, REFRESH recomputes the view's rows and
still writes no commit if they equal the rows it holds. If the rows differ,
the recompute fails (as it can after ANSI mode changes), or a recovery requires
a rebuild, AUTO rebuilds the view and STRICT rejects the refresh, naming
`static_settings_changed` for a settings change. Source-free calendars with changing inputs such as `CURRENT_DATE()`
use the original Spark query for AUTO full refresh and SHOW.

Struct ordering keys are bridged only for bounded `MAX_BY` shapes;
this is not a general translation of Spark struct ordering to DuckDB.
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
