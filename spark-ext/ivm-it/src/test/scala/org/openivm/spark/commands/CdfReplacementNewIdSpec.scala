package org.openivm.spark.commands

import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A change-data-feed source that SQL CREATE OR REPLACE TABLE AS SELECT republishes gets a new Delta table ID while its
  * log goes on. Every view that reads it the usual way reads the republish as the exact difference between the rows it
  * last read and the rows the source gives it now, stays incremental under INCREMENTAL STRICT and AUTO, and adopts the
  * new ID, so the next republish is read the same way (#503).
  */
class CdfReplacementNewIdSpec extends IvmParitySpecBase("cdf-replacement-new-id") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey                    -> "false",
    "spark.databricks.delta.retentionDurationCheck.enabled" -> "false"
  )

  private val hash = "7c3e1a9b5d2f4e6a8b0c1d2e3f4a5b6c"

  private def create(view: String, policy: String, query: String): Unit =
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}' = '$hash') " +
        s"REFRESH POLICY $policy AS $query"
    ).collect()

  private def refresh(view: String): String =
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head().getAs[String]("outcome")

  private def tableId(table: String): String =
    DeltaLog
      .forTable(spark, spark.sessionState.catalog.getTableMetadata(TableIdentifier(table)).location.toString)
      .update()
      .metadata
      .id

  // A dbt table model republishes its table this way: the table gets a new ID in the same log.
  private def republish(table: String, rows: String, columns: String): Unit = {
    val before = tableId(table)
    sql(s"CREATE OR REPLACE TABLE $table USING DELTA AS SELECT * FROM VALUES $rows AS t($columns)").collect()
    tableId(table) should not be before
  }

  private def latest(table: String): String =
    "SELECT id, k, a FROM (SELECT id, k, a, ROW_NUMBER() OVER (PARTITION BY k ORDER BY id DESC, STRUCT(*)) AS rn " +
      s"FROM (SELECT id, k, a FROM $table) x) t WHERE rn = 1"

  private def refreshAll(views: Seq[(String, (String, String))], expected: String): Unit =
    views.foreach { case (view, (_, query)) =>
      withClue(s"$view: ") {
        refresh(view) shouldBe expected
        assertMvCorrect(view, query)
      }
    }

  it("reads each republish under a new table ID as the difference of its rows and keeps every view incremental") {
    sql("CREATE TABLE cri_s (id INT, k STRING, a INT) USING DELTA")
    sql("INSERT INTO cri_s VALUES (1, 'a', 10), (2, 'b', 20), (3, 'a', 30)")
    sql("CREATE TABLE cri_d (k STRING, label STRING) USING DELTA")
    sql("INSERT INTO cri_d VALUES ('a', 'A'), ('b', 'B')")
    val views = Seq(
      "cri_p"  -> ("INCREMENTAL STRICT", "SELECT id, k, a FROM cri_s"),
      "cri_g"  -> ("INCREMENTAL STRICT", "SELECT k, SUM(a) AS sa, MAX(a) AS ma, COUNT(*) AS n FROM cri_s GROUP BY k"),
      "cri_w"  -> ("INCREMENTAL STRICT", latest("cri_s")),
      "cri_j"  -> ("INCREMENTAL STRICT", "SELECT s.id, s.a, d.label FROM cri_s s JOIN cri_d d ON s.k = d.k"),
      "cri_l"  -> ("INCREMENTAL STRICT", "SELECT s.id, d.label FROM cri_s s LEFT JOIN cri_d d ON s.k = d.k"),
      "cri_pa" -> ("AUTO", "SELECT id, k, a FROM cri_s"),
      "cri_r"  -> ("INCREMENTAL STRICT", "SELECT k, sa FROM cri_g")
    )
    views.foreach { case (view, (policy, query)) => create(view, policy, query) }
    sql("INSERT INTO cri_s VALUES (4, 'b', 40)")
    refreshAll(views, "incremental_executed")
    republish("cri_s", "(2, 'b', 20), (3, 'a', 31), (10, 'a', 1000), (11, 'c', 2000)", "id, k, a")
    refreshAll(views, "incremental_executed")
    sql("INSERT INTO cri_s VALUES (12, 'c', 3000)")
    refreshAll(views, "incremental_executed")
    republish("cri_s", "(3, 'a', 31), (12, 'c', 3000), (13, 'b', 5)", "id, k, a")
    refreshAll(views, "incremental_executed")
  }

  it("reads a republish that also replaces a joined dimension in the same refresh") {
    sql("CREATE TABLE cri_f (id INT, k STRING, a INT) USING DELTA")
    sql("INSERT INTO cri_f VALUES (1, 'a', 10), (2, 'b', 20), (3, 'c', 30)")
    sql("CREATE TABLE cri_e (k STRING, label STRING) USING DELTA")
    sql("INSERT INTO cri_e VALUES ('a', 'A'), ('b', 'B')")
    val views = Seq(
      "cri_fj" -> ("INCREMENTAL STRICT",
      "SELECT e.label, SUM(f.a) AS total, COUNT(*) AS n FROM cri_f f JOIN cri_e e ON f.k = e.k GROUP BY e.label"),
      "cri_fl" -> ("INCREMENTAL STRICT", "SELECT f.id, e.label FROM cri_f f LEFT JOIN cri_e e ON f.k = e.k")
    )
    views.foreach { case (view, (policy, query)) => create(view, policy, query) }
    republish("cri_e", "('a', 'A2'), ('c', 'C')", "k, label")
    sql("INSERT INTO cri_f VALUES (4, 'a', 40)")
    refreshAll(views, "incremental_executed")
    republish("cri_f", "(1, 'a', 11), (3, 'c', 30), (5, 'b', 50)", "id, k, a")
    republish("cri_e", "('a', 'A2'), ('b', 'B2'), ('c', 'C')", "k, label")
    refreshAll(views, "incremental_executed")
  }

  it("consumes a republish of the same rows without a write, each time it comes") {
    sql("CREATE TABLE cri_c (id INT, k STRING) USING DELTA")
    sql("INSERT INTO cri_c VALUES (1, 'a'), (2, 'b')")
    val views = Seq(
      "cri_n"  -> ("INCREMENTAL STRICT", "SELECT COUNT(*) AS n FROM cri_c"),
      "cri_cp" -> ("INCREMENTAL STRICT", "SELECT id, k FROM cri_c"),
      "cri_cg" -> ("AUTO", "SELECT k, COUNT(*) AS n FROM cri_c GROUP BY k")
    )
    views.foreach { case (view, (policy, query)) => create(view, policy, query) }
    Seq(1, 2).foreach { round =>
      withClue(s"republish $round: ") {
        val versions = views.map { case (view, _) => view -> mvDataVersion(view) }
        republish("cri_c", "(2, 'b'), (1, 'a')", "id, k")
        refreshAll(views, "noop_fast_exit")
        versions.foreach { case (view, version) => mvDataVersion(view) shouldBe version }
      }
    }
    republish("cri_c", "(1, 'a'), (2, 'b'), (3, 'b')", "id, k")
    refreshAll(views, "incremental_executed")
  }

  it("reads a republish and the changes after it in one refresh") {
    sql("CREATE TABLE cri_a (id INT, k STRING, a INT) USING DELTA")
    sql("INSERT INTO cri_a VALUES (1, 'a', 10), (2, 'b', 20)")
    val views = Seq(
      "cri_ap" -> ("INCREMENTAL STRICT", "SELECT id, k, a FROM cri_a"),
      "cri_ag" -> ("INCREMENTAL STRICT", "SELECT k, SUM(a) AS sa, COUNT(*) AS n FROM cri_a GROUP BY k"),
      "cri_aa" -> ("AUTO", "SELECT k, SUM(a) AS sa FROM cri_a GROUP BY k")
    )
    views.foreach { case (view, (policy, query)) => create(view, policy, query) }
    sql("INSERT INTO cri_a VALUES (3, 'a', 30)")
    republish("cri_a", "(2, 'b', 21), (4, 'c', 40)", "id, k, a")
    sql("INSERT INTO cri_a VALUES (5, 'c', 50)")
    sql("INSERT INTO cri_a VALUES (6, 'a', 60)")
    refreshAll(views, "incremental_executed")
    republish("cri_a", "(4, 'c', 40), (5, 'c', 51), (7, 'b', 70)", "id, k, a")
    sql("DELETE FROM cri_a WHERE id = 4")
    sql("INSERT INTO cri_a VALUES (8, 'a', 80)")
    refreshAll(views, "incremental_executed")
  }

  it("refuses typed under STRICT and rebuilds under AUTO once VACUUM removed the rows the views last read") {
    sql("CREATE TABLE cri_v (id INT, k STRING, a INT) USING DELTA")
    sql("INSERT INTO cri_v VALUES (1, 'a', 10), (2, 'b', 20)")
    val query = "SELECT id, k, a FROM cri_v"
    create("cri_vs", "INCREMENTAL STRICT", query)
    create("cri_va", "AUTO", query)
    republish("cri_v", "(2, 'b', 20), (6, 'c', 60)", "id, k, a")
    sql("VACUUM cri_v RETAIN 0 HOURS").collect()
    val version = mvDataVersion("cri_vs")
    val refused = intercept[AnalysisException](refresh("cri_vs")).getMessage
    Seq(
      CdfCreateSnapshots.SourceReplacedErrorClass,
      "INCREMENTAL STRICT refuses a full refresh",
      "cri_v: source_identity_changed",
      "the rows the view last read can no longer be read",
      "REFRESH MATERIALIZED VIEW `cri_vs` FULL"
    ).foreach(fragment => refused should include(fragment))
    mvDataVersion("cri_vs") shouldBe version
    refresh("cri_va") shouldBe "full_refresh_executed"
    assertMvCorrect("cri_va", query)
    sql("REFRESH MATERIALIZED VIEW cri_vs FULL").collect()
    assertMvCorrect("cri_vs", query)
    sql("INSERT INTO cri_v VALUES (7, 'c', 70)")
    refreshAll(Seq("cri_vs" -> ("", query), "cri_va" -> ("", query)), "incremental_executed")
    republish("cri_v", "(2, 'b', 20), (7, 'c', 71)", "id, k, a")
    refreshAll(Seq("cri_vs" -> ("", query), "cri_va" -> ("", query)), "incremental_executed")
  }
}
