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
  * REFRESH ... FULL rebuilds it. Until the next statement recovers it, a view that reads it refuses, naming that
  * rebuild, then reads the restored rows, and follows the completed rebuild without one of its own (#494).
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

  it("rebuilds a strict star view after a publisher reorders its source columns") {
    val source = "rfr_star_src"
    val out    = "rfr_star_out"
    val view   = "rfr_star_view"
    val query  = s"SELECT * FROM $out"
    sql(s"CREATE TABLE $source USING DELTA AS SELECT 1 AS a, 10 AS b, 100 AS c")
    sql(
      s"CREATE TABLE $out USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true') AS SELECT * FROM $source"
    )
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
        s"REFRESH POLICY INCREMENTAL STRICT AS $query"
    )
    sql(
      "CREATE MATERIALIZED VIEW rfr_star_publisher " +
        s"TBLPROPERTIES ('openivm.publish.table'='$out', 'openivm.publish.replace'='true') " +
        s"REFRESH POLICY INCREMENTAL STRICT AS SELECT c, b, a FROM $source"
    )
    intercept[AnalysisException](sql(s"REFRESH MATERIALIZED VIEW $view")).getMessage should include(
      "INCOMPATIBLE_VIEW_SCHEMA_CHANGE"
    )
    sql(s"REFRESH MATERIALIZED VIEW $view FULL")
    spark.table(view).columns.toSeq shouldBe Seq("c", "b", "a")
    assertMvCorrect(view, query)
    sql(s"INSERT INTO $source VALUES (2, 20, 200)")
    refreshMv("rfr_star_publisher")
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head().getAs[String]("outcome") shouldBe
      "incremental_executed"
    assertMvCorrect(view, query)
  }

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
    if (crash) journaled(view) shouldBe true
    // The next statement recovers the view first, then refuses the widened column as before. Only a stop that left its
    // journal for that statement, as a crash does, says its last rebuild stopped and was undone (#494).
    val refused = intercept[AnalysisException](
      sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").collect()
    ).getMessage
    refused should include("INCOMPATIBLE_VIEW_SCHEMA_CHANGE")
    refused.contains("its last rebuild stopped before it completed and was undone") shouldBe crash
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

  /** A view that reads only `upstream`'s unchanged columns, while a REFRESH ... FULL of `upstream` that retypes its table
    * stopped after `step` as a crash would, refuses naming that rebuild and keeps its rows. Once the upstream's next
    * statement restored it, the view reads the restored rows.
    */
  private def readerStopped(upstream: String, reader: String, query: String, step: String): Unit =
    withClue(s"$reader over $upstream stopped after $step: ") {
      val rows = spark.table(reader).collect().map(_.toString).sorted.toList
      Try(CommandConcurrencyInjection.withAfterSchemaRewrite { reached =>
        if (reached == step) throw new CommandConcurrencyInjection.SimulatedCrash(step)
      }(sql(s"REFRESH MATERIALIZED VIEW $upstream FULL").collect())).isFailure shouldBe true
      val refused = intercept[AnalysisException](refreshMv(reader)).getMessage
      refused should include("MATERIALIZED_VIEW_UPSTREAM_REBUILD_INTERRUPTED")
      refused should include("REFRESH MATERIALIZED VIEW")
      refused should include(s"`$upstream` FULL")
      spark.table(reader).collect().map(_.toString).sorted.toList shouldBe rows
      intercept[AnalysisException](refreshMv(upstream)).getMessage should include("INCOMPATIBLE_VIEW_SCHEMA_CHANGE")
      journaled(upstream) shouldBe false
      refreshMv(reader)
      assertMvCorrect(reader, query)
    }

  /** Each stop leaves the reader typed and then working; the upstream's completed REFRESH ... FULL then leaves it
    * following its rows without a FULL of its own (#494).
    */
  private def readersFollow(table: String, upstream: String, query: String, reader: String, read: String)(
      steps: String*
  ): Unit = {
    create(upstream, query)
    create(reader, read)
    widen(table)
    steps.foreach(readerStopped(upstream, reader, read, _))
    rebuilt(upstream, query)
    incremental(reader, read)
    sql(s"INSERT INTO $table VALUES (7, 'c', 70000)")
    incremental(upstream, query)
    incremental(reader, read)
  }

  it("keeps the readers of a backing table typed, then following, when its retyping REFRESH ... FULL stops (#494)") {
    widened("rfr_bk")
    val query = "SELECT g, MAX(a) AS top, AVG(a) AS m, COUNT(*) AS n FROM rfr_bk GROUP BY g"
    readersFollow("rfr_bk", "rfr_bk_tops", query, "rfr_bk_reader", "SELECT g, n FROM rfr_bk_tops")("table", "view")
    meta("rfr_bk_tops").usesBackingDataTable shouldBe true
  }

  it("keeps the readers of a view's own table typed, then following, when its retyping REFRESH ... FULL stops (#494)") {
    widened("rfr_ow")
    readersFollow(
      "rfr_ow",
      "rfr_ow_rows",
      "SELECT id, g, a FROM rfr_ow",
      "rfr_ow_reader",
      "SELECT id, g FROM rfr_ow_rows"
    )(
      "table"
    )
    meta("rfr_ow_rows").usesBackingDataTable shouldBe false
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

  it("names the stopped rebuild, not an earlier build, when its journal was lost (#494)") {
    sql("CREATE TABLE rfr_lost (id INT, g STRING, x DECIMAL(10,2)) USING DELTA")
    sql("INSERT INTO rfr_lost VALUES (1, 'a', 10.25), (2, 'b', 20.50), (3, 'a', 30.75)")
    val query = "SELECT g, SUM(x) AS s, AVG(x) AS m, COUNT(*) AS n FROM rfr_lost GROUP BY g"
    create("rfr_lost_sums", query)
    meta("rfr_lost_sums").usesBackingDataTable shouldBe true
    // Delta 3.2 widens no DECIMAL in place, so the source is replaced with its new type, as a reload does.
    spark
      .table("rfr_lost")
      .selectExpr("id", "g", "CAST(x AS DECIMAL(12,2)) AS x")
      .write
      .format("delta")
      .mode("overwrite")
      .option("overwriteSchema", "true")
      .saveAsTable("rfr_lost")
    sql("INSERT INTO rfr_lost VALUES (4, 'b', 1234567890.12)")
    Try(CommandConcurrencyInjection.withAfterSchemaRewrite { reached =>
      if (reached == "view") throw new CommandConcurrencyInjection.SimulatedCrash(reached)
    }(sql("REFRESH MATERIALIZED VIEW rfr_lost_sums FULL").collect())).isFailure shouldBe true
    // A driver that never published the journal restores the entry without it, as builds before #494 left it.
    val stopped = meta("rfr_lost_sums")
    MvCatalog.upsert(
      spark,
      stopped.copy(properties =
        stopped.properties -- Seq(
          MvMetadata.SourceVersionAdvancePreMvVersionKey,
          MvMetadata.SourceVersionAdvanceCascadePathKey,
          RefreshPolicyTransition.ViewPinVersionKey,
          RefreshPolicyTransition.ViewPinSchemaKey,
          RefreshPolicyTransition.RetypeJournalKey
        )
      )
    )
    val refused = intercept[AnalysisException](
      sql(s"REFRESH MATERIALIZED VIEW rfr_lost_sums EXPECT QUERY HASH '$hash' IF EXISTS").collect()
    ).getMessage
    refused should include("rebuild stopped before it completed and was undone")
    refused should include("REFRESH MATERIALIZED VIEW `rfr_lost_sums` FULL")
    refused should not include "earlier build"
    rebuilt("rfr_lost_sums", query)
  }
}
