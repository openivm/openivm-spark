package org.openivm.spark.commands

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{FeatureGate, MvCatalog, MvMetadata, RefreshPolicy}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import scala.util.Try

/** REFRESH ... FULL of a view that reads a widened column rewrites its table's schema, and a backing table's public
  * view takes the new types after the write (#476). Both are journaled before the write: a failure or a crash after
  * either step leaves, once recovered, the view's rows, types, policy and fingerprint as they were, and the next
  * REFRESH ... FULL rebuilds it.
  */
class RefreshFullRetypeRecoveryCdfSpec extends IvmParitySpecBase("refresh-full-retype") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")

  private val hash = "4d2c8e1f6a3b4c5d8e9f0a1b2c3d4e5f"

  private def meta(view: String): MvMetadata = MvCatalog.lookup(spark, TableIdentifier(view)).get

  private def journaled(view: String): Boolean =
    meta(view).properties.keySet.exists(key =>
      key == MvMetadata.SourceVersionAdvancePreMvVersionKey || key == RefreshPolicyTransition.ViewPinVersionKey
    )

  private def state(view: String) = {
    val m = meta(view)
    (
      m.sourceSchemaFingerprint,
      m.refreshPolicy,
      DeltaLog.forTable(spark, new Path(m.location)).update().schema,
      spark.table(view).schema,
      spark.table(view).collect().map(_.toString).sorted.toList,
      journaled(view)
    )
  }

  private def types(view: String) = spark.table(view).schema.fields.toSeq.map(f => f.name -> f.dataType)

  private def widened(table: String): Unit = {
    sql(s"CREATE TABLE $table (id INT, g STRING, a SMALLINT) USING DELTA")
    sql(s"INSERT INTO $table VALUES (1, 'a', 10), (2, 'b', 20), (3, 'a', 30)")
  }

  private def widen(table: String): Unit = {
    sql(s"ALTER TABLE $table SET TBLPROPERTIES ('delta.enableTypeWidening' = 'true')")
    sql(s"ALTER TABLE $table ALTER COLUMN a TYPE INT")
    sql(s"INSERT INTO $table VALUES (4, 'b', 40000)")
  }

  /** Stops a REFRESH ... FULL of `view` after `step` with a failure or as a crash, and checks that the view is, once
    * recovered, as it was.
    */
  private def interrupted(view: String, step: String, crash: Boolean): Unit = withClue(s"$view $step crash=$crash: ") {
    val before = state(view)
    val stopped = Try(CommandConcurrencyInjection.withAfterSchemaRewrite { reached =>
      if (reached == step)
        throw (if (crash) new CommandConcurrencyInjection.SimulatedCrash(step)
               else new IllegalStateException(s"injected failure after $step"))
    }(sql(s"REFRESH MATERIALIZED VIEW $view FULL").collect()))
    stopped.isFailure shouldBe true
    if (crash) {
      journaled(view) shouldBe true
      // The next statement recovers the view first, then refuses the widened column as before.
      intercept[AnalysisException](
        sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").collect()
      ).getMessage should include("INCOMPATIBLE_VIEW_SCHEMA_CHANGE")
    }
    state(view) shouldBe before
  }

  private def rebuilt(view: String, query: String): Unit = {
    sql(s"REFRESH MATERIALIZED VIEW $view FULL").collect()
    types(view) shouldBe spark.sql(query).schema.fields.toSeq.map(f => f.name -> f.dataType)
    meta(view).refreshPolicy shouldBe RefreshPolicy.IncrementalStrict
    journaled(view) shouldBe false
    assertMvCorrect(view, query)
  }

  private def create(view: String, query: String): Unit =
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}' = '$hash') " +
        s"REFRESH POLICY INCREMENTAL STRICT AS $query"
    ).collect()

  private def incremental(view: String, query: String): Unit = {
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS")
      .head()
      .getAs[String](
        "outcome"
      ) shouldBe "incremental_executed"
    assertMvCorrect(view, query)
  }

  it("restores a backing table and its public view when a retyping REFRESH ... FULL stops after either step") {
    widened("rfr_src")
    val query = "SELECT g, MAX(a) AS top, COUNT(*) AS n FROM rfr_src GROUP BY g HAVING COUNT(*) > 0"
    create("rfr_tops", query)
    meta("rfr_tops").usesBackingDataTable shouldBe true
    widen("rfr_src")
    for (step <- Seq("table", "view"); crash <- Seq(false, true)) interrupted("rfr_tops", step, crash)
    rebuilt("rfr_tops", query)
    sql("INSERT INTO rfr_src VALUES (5, 'a', 50000)")
    incremental("rfr_tops", query)
  }

  it("restores a view's own table when a retyping REFRESH ... FULL stops after its write") {
    widened("rfr_own")
    val query = "SELECT id, g, a FROM rfr_own"
    create("rfr_ids", query)
    meta("rfr_ids").usesBackingDataTable shouldBe false
    widen("rfr_own")
    Seq(false, true).foreach(crash => interrupted("rfr_ids", "table", crash))
    rebuilt("rfr_ids", query)
    sql("INSERT INTO rfr_own VALUES (6, 'b', 60000)")
    incremental("rfr_ids", query)
  }
}
