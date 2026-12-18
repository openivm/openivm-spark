# Backing-count reads in generated DISTINCT refresh

**GAIN: NO. SF100 Batch 2: N/A (not measured).** This evidence-only draft makes
no product or test changes over `e1aa5dcda9b87dd8b8528063511cdad0c0acc534`.
No additional gain over that revision has been established.

## What pinned main already does

The eligible direct CDF writer groups signed changes by the full projected
tuple and uses the count on the matched Delta target row. It matches NULL keys
safely, checks count bounds and deletes the final copy at zero. A separate route
repairs bounded count buckets when the input qualifies. The shipped profile
labels are `cdf_distinct_count_merge` and `cdf_distinct_count_repair`, respectively.
The generated case in
[`DirectCdfDistinctSpec`](../spark-ext/ivm-it/src/test/scala/org/openivm/spark/commands/DirectCdfDistinctSpec.scala)
exercises the direct merge and checks downstream output. The older prototype
below is not needed for this behavior.

## Historical fixture: separate backing-count read

The following observations and SQL belong to the historical comparison of
`899d03101d30bda09b91710bc172538a67f0553a` with prototype
`9d7596e828397954ef7c9bb749f8abdf7244d4e8`, not a new change over pinned main.

For a supported deterministic `EXPLODE` followed by `DISTINCT`, the opt-in
`counted_distinct_projection` builds signed changes from the feed. It already keeps
one backing row per distinct tuple and stores the exact `openivm_distinct_count`.
There is no source-survivor rescan to eliminate in this path. An `OUTER POSEXPLODE`
control also retained exact backing counts: it did not activate the opt-in Spark
projection path, but the native aggregate program maintained them incrementally.

The residual work is in applying the changes. The CDF projection left-joins grouped
signed deltas to the backing table to produce absolute counts. Delta's `MERGE`
then reads that table separately to match and apply those counts. In the first
refresh below, Spark's physical plans showed three backing-table file scans,
including the scan that projects the old count. The refresh read 72,085 task input
records for a backing cardinality of about 24,000. Task input includes merge and
other refresh work; it is not a count of sources rescanned or an estimate of savings.

### Reproduce the historical comparison

Use the pinned devcontainer and a fresh Spark session with both the Delta and
OpenIVM extensions, a clean warehouse and a `local[2]` master. Create the
event-log directory first and set these options at Spark startup:

```text
spark.openivm.enabled=true
spark.openivm.changeFeed.mode=cdf
spark.openivm.refresh.countedDistinctWrites.enabled=true
spark.openivm.refresh.countedDistinctProjection.enabled=true
spark.openivm.profile.refresh=true
spark.openivm.refresh.runtimeEmptyDeltaSkip.enabled=true
spark.openivm.stateSync.async.enabled=false
spark.databricks.delta.history.metricsEnabled=true
spark.eventLog.enabled=true
spark.eventLog.compress=false
spark.eventLog.dir=file:/tmp/membership-witness-events
spark.sql.shuffle.partitions=4
```

```sql
CREATE TABLE membership_input (id BIGINT, items ARRAY<INT>) USING DELTA
TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true');
INSERT INTO membership_input
SELECT id, array(CAST(id % 23993 AS INT), CAST(id % 23993 AS INT),
                 CAST((id + 1) % 23993 AS INT)) FROM range(72000);
INSERT INTO membership_input VALUES
  (-1, array(51000, 51000, CAST(NULL AS INT))),
  (-2, array(51000)), (-3, array()), (-4, NULL), (-5, array(51001));

CREATE MATERIALIZED VIEW generated_members
TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='1fc69b2955c9071d1fc69b2955c9071d')
REFRESH POLICY INCREMENTAL STRICT AS
SELECT DISTINCT member FROM (
  SELECT g.elem AS member
  FROM membership_input s LATERAL VIEW OUTER EXPLODE(s.items) g AS elem
) gen;

CREATE MATERIALIZED VIEW membership_size REFRESH POLICY INCREMENTAL STRICT AS
SELECT COUNT(*) AS n FROM generated_members;

DELETE FROM membership_input WHERE id IN (-2, -4, 19);
REFRESH MATERIALIZED VIEW generated_members EXPECT QUERY HASH '1fc69b2955c9071d1fc69b2955c9071d' IF EXISTS;
REFRESH MATERIALIZED VIEW membership_size;
```

Repeat the two refreshes after deleting `(-1, -3, 23)` by ID, then after setting
`items = array(51002, 51002, CAST(NULL AS INT))` on ID `-5`. The three mutations
cover a surviving duplicate, removal of a final copy and of NULL membership, and
reintroduction of NULL. Compare `SELECT member FROM generated_members` and a fresh
execution of the defining query with `EXCEPT ALL` in both directions. Check that
`membership_size` equals the fresh distinct count, and that grouping the exploded
rows with `COUNT(*)` matches the hidden backing counts. An unchanged replay must
not advance either MV's Delta data version.

Set a Spark job group around only `REFRESH MATERIALIZED VIEW generated_members`.
In `SHOW OPENIVM REFRESH PROFILE`, verify `counted_distinct_projection`; in the
Spark event log, attribute file scans and successful-task input/output counters to
that job group's executions. Use the backing table's Delta history to cross-check
rows written. Exclude the mutation, downstream refresh and oracle queries from metering.
The synthetic parity check passed on Spark 3.5 and Spark 4.1, including a separate
outer-join case where either side changed. The 4.1 run used a second fixture size
(106,000 rows and 35,003 generated keys).

The historical prototype aggregates signed changes before the merge and
applies them against the matched target row. It retains null-safe key matching,
validates count bounds before adding, and deletes the target row when its count
reaches zero. The merge commit continues to supply Delta CDF for downstream
views. Interception retains its staged counts and membership signs.

In the historical prototype, `counted_distinct_projection_direct_merge`
identifies that implementation. It is not the profile label for the writer
now on main. Across three refreshes per historical Spark target:

| Spark | Old baseline task input | Prototype task input | Task output (each) | Read plus write reduction |
| --- | ---: | ---: | ---: | ---: |
| 3.5 | 315,355 | 210,247 | 25 | 33.3274% |
| 4.1 | 315,271 | 210,163 | 25 | 33.3363% |

Delta write counts were unchanged. These are task work counters, not an
end-to-end elapsed-time gain or a comparison against pinned main.
