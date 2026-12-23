package org.openivm.spark.parity

import org.openivm.spark.commands.MaterializedViewLifecycle
import org.openivm.spark.common.{FeatureGate, StagingCatalog, StagingDelta}
import org.openivm.spark.parity.base.{InterceptMode, IvmParitySpecBase}

/** Intercepted writes stage the rows they commit when their expressions read the clock or are
  * nondeterministic, and their views refresh incrementally to exactly the source rows.
  */
class InterceptNondeterministicDmlSpec extends IvmParitySpecBase("intercept-nondet-dml") with InterceptMode {

  override protected def extraSparkConf: Map[String, String] =
    Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")

  private val Hash = "0123456789abcdef0123456789abcdef"

  private def fixture(table: String): Seq[(String, String)] = {
    sql(s"CREATE TABLE $table (id INT, v DOUBLE, tag STRING, ts TIMESTAMP) USING DELTA")
    sql(
      s"INSERT INTO $table VALUES (1, 1.0, 'a', TIMESTAMP'2026-01-01 00:00:00'), " +
        "(2, 2.0, 'b', TIMESTAMP'2026-01-01 00:00:00'), (3, 3.0, 'a', TIMESTAMP'2026-01-01 00:00:00')"
    )
    val views = Seq(
      s"${table}_proj" -> s"SELECT id, v, tag, ts FROM $table",
      s"${table}_agg"  -> s"SELECT tag, MAX(ts) AS latest, SUM(v) AS total, COUNT(*) AS n FROM $table GROUP BY tag"
    )
    views.foreach { case (name, query) =>
      sql(
        s"CREATE MATERIALIZED VIEW $name " +
          s"TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$Hash') AS $query"
      )
    }
    views
  }

  private def refreshAndCheck(views: Seq[(String, String)]): Unit =
    views.foreach { case (name, query) =>
      val outcome = sql(s"REFRESH MATERIALIZED VIEW $name EXPECT QUERY HASH '$Hash' IF EXISTS").head()
      withClue(s"$name: ")(outcome.getAs[String]("outcome") shouldBe "incremental_executed")
      assertMvCorrect(name, query)
    }

  private def pendingOps(table: String): Set[String] =
    StagingCatalog.collectFor(spark, s"${table}_proj", Seq(s"default.$table")).map(_.opType).toSet

  describe("intercepted writes that read the clock") {
    it("stage the instant an UPDATE commits for current_timestamp()") {
      val views = fixture("indm_upd")
      sql("UPDATE indm_upd SET ts = current_timestamp() WHERE id = 1")
      refreshAndCheck(views)
    }

    it("share one instant across SET values, the WHERE predicate and a later DELETE") {
      val views = fixture("indm_where")
      sql(
        "UPDATE indm_where SET ts = localtimestamp(), tag = CAST(current_date() AS STRING), v = v + 1 " +
          "WHERE ts < current_timestamp() AND id >= 2"
      )
      refreshAndCheck(views)
      sql("DELETE FROM indm_where WHERE ts < current_timestamp() - INTERVAL 1 DAY")
      refreshAndCheck(views)
    }

    it("stage the instant an INSERT commits for current_timestamp()") {
      val views = fixture("indm_ins")
      sql("INSERT INTO indm_ins SELECT 20, 0.5, 'clock', current_timestamp()")
      sql("INSERT INTO indm_ins VALUES (21, 0.25, 'clock', current_timestamp())")
      refreshAndCheck(views)
    }

    it("capture what a MERGE commits for current_timestamp()") {
      val views = fixture("indm_merge")
      sql("""
        MERGE INTO indm_merge t USING (SELECT col1 AS id FROM VALUES (1), (9)) s ON t.id = s.id
        WHEN MATCHED THEN UPDATE SET t.ts = current_timestamp(), t.v = t.v + 1
        WHEN NOT MATCHED THEN INSERT (id, v, tag, ts) VALUES (s.id, 9.0, 'c', current_timestamp())
      """)
      refreshAndCheck(views)
    }
  }

  describe("intercepted writes with nondeterministic expressions") {
    it("capture the rows an INSERT ... SELECT with rand() and uuid() committed") {
      val views = fixture("indm_rand")
      sql(
        "INSERT INTO indm_rand SELECT CAST(id + 10 AS INT), CAST(round(rand() * 100) AS DOUBLE), uuid(), " +
          "current_timestamp() FROM range(5)"
      )
      pendingOps("indm_rand") shouldBe Set(StagingDelta.OpTypes.Insert)
      refreshAndCheck(views)
    }
  }
}
