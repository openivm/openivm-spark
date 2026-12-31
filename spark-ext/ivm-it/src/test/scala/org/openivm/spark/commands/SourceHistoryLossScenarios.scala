package org.openivm.spark.commands

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{FeatureGate, MvCatalog, MvMetadata}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** Views whose source lost change history they had not read (#413, #419). A view a STRING input feeds proves its
  * stored rows against the input versions its last refresh recorded (#363). Once VACUUM removed a source's history the
  * view had not read, that proof read files that no longer exist: after a maintenance commit on the view's own table,
  * or in a new session, as every scheduled dbt run starts, every refresh failed with Spark's raw FILE_NOT_EXIST. A
  * same-SQL CREATE OR REPLACE kept such views stale, and any other view too, such as a ROW_NUMBER window or a view
  * grouped by a number, which INCREMENTAL STRICT then refused on every refresh. Each view now rebuilds under AUTO from
  * current snapshots, as for lost history, INCREMENTAL STRICT refuses that recompute with cdf_change_data_unavailable
  * before any write, and a same-SQL CREATE OR REPLACE rebuilds it under either policy, after which it refreshes
  * incrementally, also from a new driver.
  */
abstract class SourceHistoryLossScenarios(slug: String)
    extends IvmParitySpecBase(slug)
    with CdfMode
    with CdfAgeFixture {

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey                    -> "false",
    FeatureGate.StatePathKey                                -> s"$warehouseDir/state",
    "spark.databricks.delta.retentionDurationCheck.enabled" -> "false"
  )

  private val hash = "0123456789abcdef0123456789abcdef"

  private def ident(view: String) = spark.sessionState.sqlParser.parseTableIdentifier(view)

  protected def meta(view: String): MvMetadata = MvCatalog.lookup(spark, ident(view)).get

  protected def backingVersion(view: String): Long =
    DeltaLog.forTable(spark, new Path(meta(view).location)).update().version

  protected def create(view: String, policy: String, query: String, orReplace: Boolean = false): Unit =
    sql(
      s"CREATE ${if (orReplace) "OR REPLACE " else ""}MATERIALIZED VIEW $view " +
        s"TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') REFRESH POLICY $policy AS $query"
    )

  protected def refresh(view: String): (String, String) = {
    val row = sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()
    row.getAs[String]("outcome") -> row.getAs[String]("reason")
  }

  /** Views of several shapes under AUTO and INCREMENTAL STRICT, maintained once incrementally, whose source then loses
    * the history they have not read: changes to it, a rewrite and a VACUUM. With deletion vectors, as Fabric creates
    * tables, the rewrite also purges them.
    */
  protected def stranded(prefix: String, deletionVectors: Boolean = false): Seq[(String, String, String)] = {
    val (src, dim) = (s"${prefix}_src", s"${prefix}_dim")
    val vectors    = if (deletionVectors) " TBLPROPERTIES ('delta.enableDeletionVectors'='true')" else ""
    sql(s"CREATE TABLE $src (id INT, g STRING, v INT, owner STRING) USING DELTA$vectors")
    sql(
      s"INSERT INTO $src VALUES " +
        (1 to 60).map(i => s"($i, '${"abcde".charAt(i % 5)}', ${i * 7 % 23 + 1}, 'o${i % 4}')").mkString(", ")
    )
    sql(s"CREATE TABLE $dim (g STRING, label STRING) USING DELTA")
    sql(s"INSERT INTO $dim VALUES ('a', 'A'), ('b', 'B'), ('c', 'C'), ('d', 'D')")
    val shapes = Seq(
      "agg"  -> s"SELECT g, COUNT(*) AS n, SUM(v) AS s FROM $src GROUP BY g",
      "mm"   -> s"SELECT g, MIN(v) AS lo, MAX(v) AS hi FROM $src GROUP BY g",
      "cd"   -> s"SELECT g, COUNT(DISTINCT owner) AS o FROM $src GROUP BY g",
      "win"  -> s"SELECT id, g, v, ROW_NUMBER() OVER (PARTITION BY g ORDER BY v DESC, id) AS rn FROM $src",
      "join" -> s"SELECT a.id, a.g, a.v, b.label FROM $src a JOIN $dim b ON a.g = b.g",
      "flt"  -> s"SELECT id, g, v FROM $src WHERE v > 5",
      "num"  -> s"SELECT v, COUNT(*) AS n FROM $src GROUP BY v"
    )
    val views = for {
      (code, query)    <- shapes
      (policy, suffix) <- Seq("AUTO" -> "a", "INCREMENTAL STRICT" -> "s")
    } yield {
      val view = s"${prefix}_${code}_$suffix"
      create(view, policy, query)
      (view, query, policy)
    }
    sql(s"INSERT INTO $src VALUES (61, 'a', 9, 'o1'), (62, 'b', 4, 'o2')")
    sql(s"UPDATE $src SET v = v + 1 WHERE id IN (3, 7)")
    views.foreach { case (view, query, _) =>
      withClue(s"$view: ") {
        refresh(view)._1 shouldBe "incremental_executed"
        assertMvCorrect(view, query)
      }
    }
    sql(s"INSERT INTO $src VALUES (63, 'c', 11, 'o3')")
    sql(s"UPDATE $src SET v = v + 2 WHERE id IN (5, 10)")
    sql(s"DELETE FROM $src WHERE id IN (4, 9)")
    sql(s"UPDATE $dim SET label = 'AA' WHERE g = 'a'")
    sql(s"OPTIMIZE $src")
    if (deletionVectors) sql(s"REORG TABLE $src APPLY (PURGE)")
    ageCommits(src)
    sql(s"VACUUM $src RETAIN 0 HOURS")
    views
  }

  /** INCREMENTAL STRICT refuses the recompute lost history needs before any write and names REFRESH ... FULL, and a
    * same-SQL CREATE OR REPLACE rebuilds the view too.
    */
  private def refusesThenRebuilds(view: String, query: String): Unit = {
    val version = backingVersion(view)
    val refused = intercept[Exception](refresh(view))
    refused.getMessage should include("INCREMENTAL STRICT refuses a full refresh")
    refused.getMessage should include("cdf_change_data_unavailable")
    refused.getMessage should include("Recompute it in place with REFRESH MATERIALIZED VIEW")
    backingVersion(view) shouldBe version
    intercept[Exception](create(view, "INCREMENTAL STRICT", query, orReplace = true)).getMessage should include(
      "cdf_change_data_unavailable"
    )
    backingVersion(view) shouldBe version
    sql(s"REFRESH MATERIALIZED VIEW $view FULL")
    assertMvCorrect(view, query)
  }

  /** The first refresh after the loss: AUTO rebuilds the view from current snapshots, and INCREMENTAL STRICT refuses
    * until a same-SQL CREATE OR REPLACE rebuilds it.
    */
  protected def recovers(views: Seq[(String, String, String)]): Unit =
    views.foreach { case (view, query, policy) =>
      withClue(s"$view: ") {
        if (policy == "AUTO") {
          refresh(view) shouldBe ("full_refresh_executed" -> "cdf_rebaseline")
          assertMvCorrect(view, query)
        } else refusesThenRebuilds(view, query)
      }
    }

  /** Each rebuilt view follows its source incrementally again from the next run's new driver, as every scheduled dbt
    * run starts.
    */
  protected def incremental(prefix: String, views: Seq[(String, String, String)]): Unit = {
    ExactTextCdf.forgetProofsForTesting()
    sql(s"INSERT INTO ${prefix}_src VALUES (70, 'd', 3, 'o2'), (71, 'e', 12, 'o0')")
    views.foreach { case (view, query, _) =>
      withClue(s"$view after its rebuild: ") {
        refresh(view)._1 shouldBe "incremental_executed"
        assertMvCorrect(view, query)
      }
    }
  }
}
