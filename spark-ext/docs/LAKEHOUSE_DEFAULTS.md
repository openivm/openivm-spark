# Lakehouse defaults

One Spark environment can serve any number of lakehouses. When a setting is not
set, OpenIVM derives it from the lakehouse that holds each view or streaming
table. On Microsoft Fabric the environment then needs only the OpenIVM JAR,
`spark.sql.extensions` and `spark.openivm.enabled=true`.

Every explicit setting still wins, inside the lakehouse of the view or
streaming table it serves (see
[Explicit settings stay in the view's lakehouse](#explicit-settings-stay-in-the-views-lakehouse)).
An application that sets `spark.openivm.stateSync.uri` (or the guarded
state-sync URI) derives nothing that belongs to its state tree, so its paths and
its relation-local subscriptions stay byte-for-byte as before.

## Lakehouse databases

A database is a lakehouse database when the catalog reports its location as
`<root>/Tables` or `<root>/Tables/<schema>`. `<root>` is its lakehouse, for
example `abfss://<workspace>@onelake.dfs.fabric.microsoft.com/<lakehouse>`.
OpenIVM reads that location from the database a view or streaming table names,
or from the current database when the name has none. A Fabric session catalog
refuses to look a schema up by the schema's own name, although SQL resolves it,
so OpenIVM then reads the location `DESCRIBE SCHEMA` reports. It refuses a table
or view looked up by that name the same way (#430). A view's catalog row, and
the dependency key of every view that reads it, keep the schema's own name, such
as `dbo`, so OpenIVM then reads those relations under the database SQL resolves
the name to. A session learns that database at its first refused lookup in the
schema and reads every later relation in it there directly.

## What OpenIVM derives

| Setting | Derived when unset | Scope |
| --- | --- | --- |
| `spark.openivm.managedTablesRoot` | `<root>/Tables`, so a view is stored at `<database location>/<view>` | each view and streaming table, from its own database |
| `spark.openivm.stateSync.uri` | `<root>/Files/_openivm-state-sync` | the Spark application |
| `spark.openivm.streaming.checkpointArchive.uri` | `<root>/Files/_openivm-archive` | the Spark application |
| `spark.openivm.telemetry.oneLakeDir` | `<root>/Files/_openivm-telemetry` | the Spark application |
| OpenIVM work area (view deltas, guards, drop receipts, the Delta catalog default) | `spark.sql.warehouse.dir` when it is inside `<root>/Files`, else `<root>/Files/_ivm-warehouse` | the Spark application |
| `spark.openivm.statePath` | `/tmp/openivm-state` when `spark.sql.warehouse.dir` is not on the local filesystem | the Spark application |
| `spark.openivm.changeFeed.mode` | `cdf` when the default filesystem or the configured warehouse is on a OneLake host, else `intercept` | the Spark application |
| `spark.openivm.catalogPreservesColumnCase` | `true` for a view in a lakehouse database, else `false` | each new view |

These are the values a single-lakehouse Fabric deployment sets by hand, so an
existing deployment that drops its settings keeps the same strings. For
example, schema `dbo` of a lakehouse reported at
`abfss://<workspace>@msit-onelake.dfs.fabric.microsoft.com/<lakehouse>/Tables/dbo`
derives `…/<lakehouse>/Tables` and `…/<lakehouse>/Files/_openivm-state-sync`.

`spark.sql.warehouse.dir` and the options of catalogs a view never reads, such
as a warehouse of an unused Iceberg catalog, are not part of the SQL settings a
view records (see [Materialized views](MATERIALIZED_VIEWS.md)). A view recorded
by an earlier release still includes them, so keep them unchanged until the
view is recreated or rebuilt.

## One home lakehouse per Spark application

A Spark application keeps one OpenIVM state tree. With the default `rocksdb`
catalog backend that tree holds the view catalog itself, and state sync
publishes it whole. So when `spark.openivm.stateSync.uri` is not set, the first
command that names a view or streaming table in a lakehouse binds the
application's **home lakehouse**, before it opens any state. The state-sync,
archive, telemetry and work-area defaults then follow that lakehouse for the
rest of the application.

A later CREATE, REFRESH, ALTER, DROP, EXPLAIN, `SHOW REFRESH SQL` or VERIFY of
a view, or a streaming-table command, for an object in another lakehouse fails
with `LakehouseHomeConflictException` before it changes anything. Its state would
land in a tree that the object's own lakehouse never restores. Maintain it from
another Spark application, one per lakehouse, or set
`spark.openivm.stateSync.uri` to a location outside every lakehouse to keep one
state location for several lakehouses. Reading inputs from other lakehouses is
unaffected.

Off OneLake, the views of a database outside every lakehouse keep their state
only on the driver. The first view or streaming table decides that for the
whole application too, so its state stays in one place:

- After a first object outside every lakehouse, the application keeps its state
  only on its driver. A command for an object in a lakehouse fails before it
  changes anything, because binding the lakehouse then would publish the
  driver's state to it and restore the lakehouse's own state over that.
- After a first object in a lakehouse, a command for an object outside every
  lakehouse fails before it changes anything. Its state would land in the
  lakehouse, and an application that starts with that object never restores
  it.

Both fail with `LakehouseHomeConflictException`, which names the application's
first view or streaming table. Maintain the views of a lakehouse from an
application whose first view or streaming table is in that lakehouse, and views
outside every lakehouse from another application, or set
`spark.openivm.stateSync.uri` to keep one state location for both.

A command decides the home only if it leaves OpenIVM state on the driver or
succeeds. A command that fails, or a dry run (`EXPLAIN CREATE MATERIALIZED
VIEW`, `SHOW REFRESH SQL FOR CREATE`, `SHOW OPENIVM REFRESH ELIGIBILITY` or a
scope inspection), leaves the home undecided when the driver held no OpenIVM
state before it and holds none after it, so the next command decides. One that
opened OpenIVM state, such as one that restored a lakehouse's published state,
keeps the home it decided, since binding another home over that state would
restore over it.

One application at a time may maintain views in a home lakehouse. Two
applications that share a home lakehouse, or the same
`spark.openivm.stateSync.uri`, must run one after another, or each set its own
`spark.openivm.stateSync.uri`. OpenIVM refuses a second writer before it changes
anything; see
[one writer application per state-sync root](STATE_SYNCHRONIZATION.md#one-writer-application-per-state-sync-root).

On OneLake, an application that does not set `spark.openivm.stateSync.uri` can
keep its state only in a lakehouse. A command for a view or streaming table in
a database that is not a lakehouse schema, or that the catalog cannot locate,
fails with `LakehouseHomeUnresolvedException` before it changes anything. Set
`spark.openivm.stateSync.uri` and `spark.openivm.managedTablesRoot` to maintain
one there.

A lakehouse catalog can miss a schema that exists for a moment. Such an
application therefore remembers where it first found each lakehouse schema. A
later lookup that fails uses that location while its folder exists, so a schema
that was dropped still fails. A lookup that location can't serve is tried four
times, over about 1.3 seconds, before the command fails. A lookup that finds a
schema somewhere else than it first did fails with
`LakehouseDatabaseMovedException`, and from then on a failed lookup of that
schema fails too. Maintain that schema's views from a new Spark application, or
set `spark.openivm.stateSync.uri` and `spark.openivm.managedTablesRoot`. A
failed lookup of a database that
`spark.openivm.deltaInputs.skipChangeCommits.databases` lists uses the location
last found for it while that folder exists, so a miss doesn't make a new view
read its inputs exactly. A listed database that was never found is looked up
again only when a new view's input may lie in it, and CREATE then fails rather
than read that input exactly (see
[Inputs without annotations](MATERIALIZED_VIEWS.md#inputs-without-annotations)).

## Explicit settings stay in the view's lakehouse

A CREATE, REFRESH, ALTER, DROP, EXPLAIN or `SHOW REFRESH SQL` of a view, or a
streaming-table command, fails with `LakehouseRootMismatchException` before it
changes anything when one of these settings names a location in another
lakehouse than the object's own:

- `spark.openivm.managedTablesRoot`: OpenIVM would create the object's Delta
  table in that lakehouse's `Tables` folder, which registers it as one of that
  lakehouse's own tables.
- `spark.openivm.stateSync.uri` and the guarded state-sync URI: the object's
  state would land in a tree its own lakehouse never restores.
- `spark.openivm.streaming.checkpointArchive.uri` and
  `spark.openivm.telemetry.oneLakeDir`.

The error names the setting, both lakehouses and the fix: unset the setting so
OpenIVM derives it from the lakehouse of each view, or point it at the object's
lakehouse. A setting inside the object's own lakehouse keeps working, so a
single-lakehouse deployment keeps its paths, and a location outside every
lakehouse is not compared. A location's lakehouse is the folder that holds its
outermost `Tables` or `Files` folder. OneLake names a lakehouse's workspace and
item by GUID or by name, so OpenIVM compares two of them only in the same form,
and never refuses two spellings of one lakehouse.

On OneLake, an object in a database that is not a lakehouse schema has no
lakehouse of its own. Unless `spark.openivm.managedTablesRoot` is set, its table
would land under `spark.sql.warehouse.dir`, so when that is in a lakehouse the
command fails with the same exception. Create the object in a lakehouse schema,
or set `spark.openivm.managedTablesRoot` to the `Tables` folder of its lakehouse.

`SHOW OPENIVM REFRESH PROFILE` and `SHOW OPENIVM QUERY LOG` name no object. An
application restores the state its home lakehouse published only when its first
view or streaming-table command binds that home, so before then these commands
would show only the driver's own state. When the current database is in a
lakehouse that has published state, they fail with `OPENIVM_STATE_NOT_RESTORED`
instead of returning that partial answer: run them after a command on a view or
streaming table in that lakehouse, or set `spark.openivm.stateSync.uri` when the
application starts. An application whose first view or streaming table is
outside every lakehouse never restores a lakehouse's state, so there they fail
the same way: run them from an application whose first view or streaming table
is in that lakehouse. They never bind the home themselves, because the
application's first view may be in another lakehouse.

`VERIFY MATERIALIZED VIEW` and the `RefreshEvidence` reads name their view, so,
like a command on it, they bind the home when the view is in a lakehouse. An
application whose first statement verifies such a view, or reads its evidence
by refresh ID, restores its lakehouse's published state first. One that fails
decides the home only as a failed command does.

## Runtime and startup settings

`spark.openivm.managedTablesRoot`, `spark.openivm.streaming.checkpointArchive.uri`,
`spark.openivm.telemetry.oneLakeDir` and `spark.openivm.catalogPreservesColumnCase`
are read per statement and can be changed with `SET`. `spark.openivm.statePath`,
`spark.openivm.stateSync.uri` and `spark.openivm.changeFeed.mode` are read from
the Spark application's configuration when it starts. Their derived values are
computed once per application and do not change afterwards.

## Moving an application to derived locations

An application that drops `spark.openivm.stateSync.uri`, or whose home lakehouse
changes, starts with whatever its new state-sync location holds, often nothing.
OpenIVM copies no state between locations.

- A streaming table keeps what it needs to resume in its own table folder: the
  native checkpoint, the definition manifest and lookup state under
  `_openivm-checkpoint`. The state tree holds only its dependency record, and
  `CREATE STREAMING TABLE` writes that record again from the definition manifest
  when it is missing, then resumes from the checkpoint. Re-issue the CREATE of a
  stream before the streams that read it, as a dbt run does. Until then, a
  stream whose source is a streaming table fails with "missing durable
  dependency metadata" before it changes anything.
- A materialized view keeps its maintenance state only in the state tree. Keep
  its application on the location that holds that state.
- Finish pending streaming DROPs and rebuilds first. Their receipts live in the
  work area, which moves with the home lakehouse.

The previous location keeps the records it holds. An application that keeps
using it never acts on records of objects it does not maintain, and publishes
them unchanged, so an application that returns there resumes, one application
at a time.

## Change-feed mode on OneLake

Writers outside a Spark session (pipelines, other engines, other notebooks)
bypass DML interception, so on OneLake only `cdf` sees every change. No
intercept deployment runs there, and every other environment keeps the
`intercept` default.

## Column case

A lakehouse catalog stores column names verbatim, and there the case-preserving
wrapper view cannot be built. A new view in a lakehouse database therefore
keeps its mixed-case columns in its own table. The choice is part of each
view's recorded layout, so existing views keep the layout they were created
with.

## Extended statistics on Fabric

Fabric collects extended statistics with extra Spark jobs every time it writes
a Delta table and, while the table's `delta.stats.extended.inject` is true,
gives them to Spark's optimizer. A view's refreshes pay for that collection on
every write, and the deletion vectors most refreshes write leave the statistics
stale, so Spark can underestimate a view and broadcast it
([Microsoft's guidance](https://learn.microsoft.com/fabric/data-engineering/automated-table-statistics)).
A table's own properties override Fabric's session settings, so OpenIVM turns
both off on each view's own table:

- CREATE writes `delta.stats.extended.collect=false` and
  `delta.stats.extended.inject=false` with the view's other table properties.
  A view that names either property in its own TBLPROPERTIES keeps its value.
- A view created before gets them only when
  `spark.openivm.delta.disableExtendedStats.existingViews=true`: once, in one
  metadata-only commit after its next REFRESH, or when CREATE IF NOT EXISTS
  restates it, again leaving a property the view names. Until then, such a
  restatement takes the view's locks instead of returning without them. Its
  refreshes treat that commit as maintenance, and readers of its changes see
  no rows from it.
  It is off by default because a release without this change refuses that
  commit on a refresh of a STRICT view, so a rollback to such a release would
  stop those views. Turn it on once no deployment rolls back that far.
- Source tables, streaming tables and any other table are left alone.

Open-source Delta rejects an unknown `delta.*` property unless
`spark.databricks.delta.allowArbitraryProperties.enabled` is true, so there
OpenIVM sets neither. `spark.openivm.delta.disableExtendedStats=false` leaves
both properties to Fabric. These settings are read per statement.

## Defaults for view definitions

Two session settings let a project, such as a dbt project, set view options
once instead of on every model. Each is read when CREATE runs, and CREATE
records what it used, so changing them never changes an existing view.

| Setting | Effect when a CREATE does not say | Default |
| --- | --- | --- |
| `spark.openivm.create.defaultRefreshPolicy` | The [refresh policy](MATERIALIZED_VIEWS.md#per-view-refresh-policy) | `AUTO` |
| `spark.openivm.deltaInputs.skipChangeCommits.databases` | Which databases' [unannotated inputs](MATERIALIZED_VIEWS.md#inputs-without-annotations) skip change commits | empty: every input is exact |

In CDF mode an unmanaged input without a change feed no longer fails CREATE: the
view reads it through its Delta log.
