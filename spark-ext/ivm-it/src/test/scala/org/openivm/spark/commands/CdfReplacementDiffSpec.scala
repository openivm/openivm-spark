package org.openivm.spark.commands

import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A change-data-feed source replaced in place, by CREATE OR REPLACE TABLE AS SELECT as an overwriteSchema write records
  * it, is read as the exact difference between the rows each view last read and the rows it reads now. Its views stay
  * incremental, under INCREMENTAL STRICT too, whether the replacement keeps the source's schema (#478) or retypes only
  * columns they don't read (#477).
  */
class CdfReplacementDiffSpec extends IvmParitySpecBase("cdf-replacement-diff") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey                    -> "false",
    "spark.databricks.delta.retentionDurationCheck.enabled" -> "false"
  )

  private val hash = "5e2f8a1c7b3d4e6f9a0b1c2d3e4f5a6b"

  private def create(view: String, policy: String, query: String): Unit =
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}' = '$hash') " +
        s"REFRESH POLICY $policy AS $query"
    ).collect()

  private def refresh(view: String): String =
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head().getAs[String]("outcome")

  private def replace(table: String, select: String): Unit =
    spark.sql(select).write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(table)

  private def latest(table: String, order: String): String =
    s"SELECT id, k, a FROM (SELECT id, k, a, ROW_NUMBER() OVER (PARTITION BY k ORDER BY $order) AS rn " +
      s"FROM (SELECT id, k, a FROM $table) x) t WHERE rn = 1"

  private def refreshAll(views: Seq[(String, (String, String))], expected: String): Unit =
    views.foreach { case (view, (_, query)) =>
      withClue(s"$view: ") {
        refresh(view) shouldBe expected
        assertMvCorrect(view, query)
      }
    }

  it("reads a same-schema replacement as the difference of its rows and keeps every view incremental") {
    sql("CREATE TABLE crd_s (id INT, k STRING, a INT) USING DELTA")
    sql("INSERT INTO crd_s VALUES (1, 'a', 10), (2, 'b', 20), (3, 'a', 30)")
    sql("CREATE TABLE crd_d (k STRING, label STRING) USING DELTA")
    sql("INSERT INTO crd_d VALUES ('a', 'A'), ('b', 'B')")
    val views = Seq(
      "crd_p"  -> ("INCREMENTAL STRICT", "SELECT id, k, a FROM crd_s"),
      "crd_g"  -> ("INCREMENTAL STRICT", "SELECT k, SUM(a) AS sa, MAX(a) AS ma, COUNT(*) AS n FROM crd_s GROUP BY k"),
      "crd_w"  -> ("INCREMENTAL STRICT", latest("crd_s", "id DESC, STRUCT(*)")),
      "crd_j"  -> ("INCREMENTAL STRICT", "SELECT s.id, s.a, d.label FROM crd_s s JOIN crd_d d ON s.k = d.k"),
      "crd_l"  -> ("INCREMENTAL STRICT", "SELECT s.id, d.label FROM crd_s s LEFT JOIN crd_d d ON s.k = d.k"),
      "crd_pa" -> ("AUTO", "SELECT id, k, a FROM crd_s"),
      "crd_r"  -> ("INCREMENTAL STRICT", "SELECT k, sa FROM crd_g")
    )
    views.foreach { case (view, (policy, query)) => create(view, policy, query) }
    sql("INSERT INTO crd_s VALUES (4, 'b', 40)")
    refreshAll(views, "incremental_executed")
    replace("crd_s", "SELECT * FROM VALUES (2, 'b', 20), (3, 'a', 31), (10, 'a', 1000), (11, 'c', 2000) AS t(id, k, a)")
    refreshAll(views, "incremental_executed")
    sql("INSERT INTO crd_s VALUES (12, 'c', 3000)")
    refreshAll(views, "incremental_executed")
  }

  it("keeps windows and a projection incremental across a replacement that retypes only a column they don't read") {
    sql("CREATE TABLE crd_u (id INT, k STRING, a INT, u INT) USING DELTA")
    sql("INSERT INTO crd_u VALUES (1, 'a', 10, 100), (2, 'b', 20, 200), (3, 'a', 30, 300)")
    val views = Seq(
      "crd_ws" -> ("INCREMENTAL STRICT", latest("crd_u", "id DESC, STRUCT(*)")),
      "crd_wc" -> ("INCREMENTAL STRICT", latest("crd_u", "id DESC, a DESC")),
      "crd_up" -> ("INCREMENTAL STRICT", "SELECT id, k, a FROM crd_u")
    )
    views.foreach { case (view, (policy, query)) => create(view, policy, query) }
    sql("INSERT INTO crd_u VALUES (4, 'b', 40, 400)")
    refreshAll(views, "incremental_executed")
    replace(
      "crd_u",
      "SELECT id, k, a, CAST(u AS BIGINT) AS u FROM VALUES (2, 'b', 20, 200), (10, 'a', 1000, 5000000000), " +
        "(11, 'c', 2000, 2) AS t(id, k, a, u)"
    )
    refreshAll(views, "incremental_executed")
    sql("INSERT INTO crd_u VALUES (12, 'c', 3000, 6000000000)")
    refreshAll(views, "incremental_executed")
  }

  it("consumes an identical reload without a write and follows one that only changes how many rows there are") {
    sql("CREATE TABLE crd_c (id INT, k STRING) USING DELTA")
    sql("INSERT INTO crd_c VALUES (1, 'a'), (2, 'b')")
    val views = Seq(
      "crd_n"  -> ("INCREMENTAL STRICT", "SELECT COUNT(*) AS n FROM crd_c"),
      "crd_cp" -> ("INCREMENTAL STRICT", "SELECT id, k FROM crd_c")
    )
    views.foreach { case (view, (policy, query)) => create(view, policy, query) }
    replace("crd_c", "SELECT * FROM VALUES (2, 'b'), (1, 'a') AS t(id, k)")
    refreshAll(views, "noop_fast_exit")
    replace("crd_c", "SELECT * FROM VALUES (1, 'a'), (2, 'b'), (3, 'b') AS t(id, k)")
    refreshAll(views, "incremental_executed")
  }

  it("keeps the earlier handling while the difference is off, then reads the same pending replacement") {
    sql("CREATE TABLE crd_f (id INT, k STRING, a INT) USING DELTA")
    sql("INSERT INTO crd_f VALUES (1, 'a', 10), (2, 'b', 20)")
    create("crd_fs", "INCREMENTAL STRICT", "SELECT id, k, a FROM crd_f")
    create("crd_fa", "AUTO", "SELECT id, k, a FROM crd_f")
    replace("crd_f", "SELECT * FROM VALUES (2, 'b', 20), (5, 'c', 50) AS t(id, k, a)")
    spark.conf.set(FeatureGate.ReplacementDiffEnabledKey, "false")
    try {
      intercept[IllegalStateException](refresh("crd_fs")).getMessage should include(
        "replacement_or_unavailable_classifier"
      )
      refresh("crd_fa") shouldBe "full_refresh_executed"
      assertMvCorrect("crd_fa", "SELECT id, k, a FROM crd_f")
    } finally spark.conf.unset(FeatureGate.ReplacementDiffEnabledKey)
    refresh("crd_fs") shouldBe "incremental_executed"
    assertMvCorrect("crd_fs", "SELECT id, k, a FROM crd_f")
  }

  it("recomputes as before when VACUUM removed the rows the views last read") {
    sql("CREATE TABLE crd_v (id INT, k STRING, a INT) USING DELTA")
    sql("INSERT INTO crd_v VALUES (1, 'a', 10), (2, 'b', 20)")
    create("crd_vs", "INCREMENTAL STRICT", "SELECT id, k, a FROM crd_v")
    create("crd_va", "AUTO", "SELECT id, k, a FROM crd_v")
    replace("crd_v", "SELECT * FROM VALUES (2, 'b', 20), (6, 'c', 60) AS t(id, k, a)")
    sql("VACUUM crd_v RETAIN 0 HOURS")
    val refused = intercept[IllegalStateException](refresh("crd_vs")).getMessage
    refused should (include("INCREMENTAL STRICT refuses a full refresh") and
      include("REFRESH MATERIALIZED VIEW `crd_vs` FULL"))
    refresh("crd_va") shouldBe "full_refresh_executed"
    assertMvCorrect("crd_va", "SELECT id, k, a FROM crd_v")
    sql("REFRESH MATERIALIZED VIEW crd_vs FULL").collect()
    assertMvCorrect("crd_vs", "SELECT id, k, a FROM crd_v")
    sql("INSERT INTO crd_v VALUES (7, 'c', 70)")
    refresh("crd_vs") shouldBe "incremental_executed"
    assertMvCorrect("crd_vs", "SELECT id, k, a FROM crd_v")
  }

  it("reads a source that RESTOREs returned to its own table through another replaced one as a difference") {
    sql("CREATE TABLE crd_rs (id INT, k STRING, a INT) USING DELTA")
    sql("INSERT INTO crd_rs VALUES (1, 'a', 10), (2, 'b', 20)")
    val query = "SELECT k, SUM(a) AS sa, COUNT(*) AS n FROM crd_rs GROUP BY k"
    create("crd_rsg", "INCREMENTAL STRICT", query)
    def latestVersion = spark.sql("DESCRIBE HISTORY crd_rs LIMIT 1").head().getAs[Long]("version")
    val own           = latestVersion
    sql("CREATE OR REPLACE TABLE crd_rs USING DELTA AS SELECT * FROM VALUES (3, 'c', 30) AS t(id, k, a)")
    val other = latestVersion
    sql("CREATE OR REPLACE TABLE crd_rs USING DELTA AS SELECT * FROM VALUES (4, 'd', 40) AS t(id, k, a)")
    sql(s"RESTORE TABLE crd_rs TO VERSION AS OF $other")
    sql(s"RESTORE TABLE crd_rs TO VERSION AS OF $own")
    sql("INSERT INTO crd_rs VALUES (5, 'a', 50)")
    refresh("crd_rsg") shouldBe "incremental_executed"
    assertMvCorrect("crd_rsg", query)
  }

  it("rebuilds a view whose read column a replacement retyped, and its readers catch up") {
    sql("CREATE TABLE crd_t (id INT, k STRING, a INT) USING DELTA")
    sql("INSERT INTO crd_t VALUES (1, 'a', 10), (2, 'b', 20)")
    val upstream = "SELECT k, SUM(a) AS sa, MAX(a) AS ma FROM crd_t GROUP BY k"
    create("crd_tg", "INCREMENTAL STRICT", upstream)
    create("crd_ts", "INCREMENTAL STRICT", "SELECT k, sa FROM crd_tg")
    create("crd_tm", "INCREMENTAL STRICT", "SELECT k, ma FROM crd_tg")
    replace(
      "crd_t",
      "SELECT id, k, CAST(a AS BIGINT) AS a FROM VALUES (2, 'b', 20), (3, 'c', 3000000000) AS t(id, k, a)"
    )
    def refuses(view: String): Unit = {
      val error = intercept[org.apache.spark.sql.AnalysisException](refresh(view)).getMessage
      error should include("INCOMPATIBLE_VIEW_SCHEMA_CHANGE")
      error should include(s"REFRESH MATERIALIZED VIEW `$view` FULL")
    }
    refuses("crd_tg")
    sql("REFRESH MATERIALIZED VIEW crd_tg FULL").collect()
    assertMvCorrect("crd_tg", upstream)
    refresh("crd_ts") shouldBe "incremental_executed"
    assertMvCorrect("crd_ts", "SELECT k, sa FROM crd_tg")
    refuses("crd_tm")
    sql("REFRESH MATERIALIZED VIEW crd_tm FULL").collect()
    assertMvCorrect("crd_tm", "SELECT k, ma FROM crd_tg")
    sql("INSERT INTO crd_t VALUES (4, 'a', 4000000000)")
    Seq("crd_tg" -> upstream, "crd_ts" -> "SELECT k, sa FROM crd_tg", "crd_tm" -> "SELECT k, ma FROM crd_tg").foreach {
      case (view, query) =>
        withClue(s"$view: ") {
          refresh(view) shouldBe "incremental_executed"
          assertMvCorrect(view, query)
        }
    }
  }
}
