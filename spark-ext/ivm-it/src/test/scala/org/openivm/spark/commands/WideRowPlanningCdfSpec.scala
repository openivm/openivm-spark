package org.openivm.spark.commands

import org.openivm.spark.common.{FeatureGate, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import scala.concurrent.{Await, Future}
import scala.concurrent.ExecutionContext.Implicits.global
import scala.concurrent.duration._

/** Spark's constraint propagation copies an expression over n columns 2^n times where a projection renames them: a
  * refresh of a view that orders by whole rows must still be planned in seconds.
  */
class WideRowPlanningCdfSpec extends IvmParitySpecBase("wide-row-planning") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.ProfileRefreshKey -> "true")

  private val texts = (1 to 26).map(i => s"c$i")

  // Spark 3.5 has no SELECT * EXCEPT.
  private def columns(keep: String => Boolean) = (Seq("id", "ts", "seen") ++ texts :+ "event_date").filter(keep)

  private def latest(source: String): String =
    s"""WITH ranked AS (
       |  SELECT id, seen, ${texts.take(9).mkString(", ")}, ts AS fetched, ROW_NUMBER() OVER (
       |    PARTITION BY id ORDER BY ts DESC NULLS LAST, seen DESC, STRUCT(*)) AS rn
       |  FROM $source
       |  WHERE event_date >= DATE_FORMAT(DATE_SUB(CURRENT_DATE(), 30), 'yyyyMMdd')
       |)
       |SELECT id, seen, ${texts.take(9).mkString(", ")}, fetched AS loaded FROM ranked
       |WHERE rn = 1 AND (c1 IS NOT NULL OR c2 IS NOT NULL)""".stripMargin

  private def inTime[A](body: => A): A = Await.result(Future(body), 3.minutes)

  private def refreshInTime(view: String): Unit = inTime(sql(s"REFRESH MATERIALIZED VIEW $view"))

  private def rows(first: Int, n: Int): String =
    s"SELECT CAST(id + $first AS INT), 1, TIMESTAMP'2026-01-01 00:00:00' + make_interval(0, 0, 0, 0, 0, 0, id), " +
      s"${texts.map(c => s"concat('$c-', id)").mkString(", ")}, " +
      s"DATE_FORMAT(DATE_SUB(CURRENT_DATE(), CAST(id % 40 AS INT)), 'yyyyMMdd') FROM range($n)"

  private def source(name: String): Unit = {
    sql(
      s"CREATE TABLE $name (id INT, ts INT, seen TIMESTAMP, ${texts.map(c => s"$c STRING").mkString(", ")}, " +
        "event_date STRING) USING DELTA PARTITIONED BY (event_date)"
    )
    sql(s"INSERT INTO $name ${rows(0, 80)}")
  }

  it("refreshes a view ordered by whole wide rows after updates, a deletion and replacement characters") {
    source("wrp_rows")
    sql(s"CREATE MATERIALIZED VIEW wrp_latest REFRESH POLICY INCREMENTAL STRICT AS ${latest("wrp_rows")}")
    sql("UPDATE wrp_rows SET c3 = concat('a', decode(X'EFBFBD', 'UTF-8')), ts = 2 WHERE id IN (1, 2)")
    sql("DELETE FROM wrp_rows WHERE id = 5")
    sql("INSERT INTO wrp_rows SELECT * FROM wrp_rows WHERE id = 7")
    refreshInTime("wrp_latest")
    assertMvCorrect("wrp_latest", latest("wrp_rows"))
  }

  it("refreshes it after an update that its source skips, and again after an append") {
    source("wrp_skipped")
    val input = "wrp_skipped WITH ('changeFeedMode'='cdf','skipChangeCommits'='true')"
    sql(s"CREATE MATERIALIZED VIEW wrp_appends REFRESH POLICY INCREMENTAL STRICT AS ${latest(input)}")
    sql("CREATE TABLE wrp_accepted USING DELTA AS SELECT * FROM wrp_skipped")
    Seq(100, 200).foreach { base =>
      val more = rows(base, 8)
      Seq("wrp_skipped", "wrp_accepted").foreach(t => sql(s"INSERT INTO $t $more"))
      sql(s"UPDATE wrp_skipped SET c2 = 'skipped' WHERE id = $base OR id = 3")
      refreshInTime("wrp_appends")
      assertMvCorrect("wrp_appends", latest("wrp_accepted"))
    }
  }

  Seq(true, false).foreach { dated =>
    it(
      s"refreshes a view that returns and renames every wide column, ${if (dated) "with" else "without"} a date window"
    ) {
      val window = if (dated) "WHERE event_date >= DATE_FORMAT(DATE_SUB(CURRENT_DATE(), 30), 'yyyyMMdd')" else ""
      def whole(source: String): String =
        s"""SELECT id AS key, ts, seen AS at, ${texts.map(c => s"$c AS out_$c").mkString(", ")}, event_date FROM (
           |  SELECT *, ROW_NUMBER() OVER (PARTITION BY id ORDER BY ts DESC, STRUCT(*)) AS rn FROM $source $window
           |) WHERE rn = 1""".stripMargin
      def plain(source: String): String =
        s"""SELECT ${columns(_ => true).mkString(", ")} FROM (
           |  SELECT *, ROW_NUMBER() OVER (PARTITION BY id ORDER BY ts DESC, STRUCT(*)) AS rn FROM $source $window
           |) WHERE rn = 1""".stripMargin
      val rows = s"wrp_every_$dated"
      source(rows)
      sql(s"CREATE TABLE ${rows}_accepted USING DELTA AS SELECT * FROM $rows")
      val skipping = s"$rows WITH ('changeFeedMode'='cdf','skipChangeCommits'='true')"
      val views = Seq("renamed" -> (whole _), "plain" -> (plain _)).flatMap { case (kind, body) =>
        Seq(
          (s"${rows}_$kind", body(rows), body(rows)),
          (s"${rows}_${kind}_skip", body(skipping), body(s"${rows}_accepted"))
        )
      }
      views.foreach { case (view, body, _) =>
        sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $body")
      }
      Seq(100, 200).foreach { base =>
        val more = this.rows(base, 8)
        Seq(rows, s"${rows}_accepted").foreach(t => sql(s"INSERT INTO $t $more"))
        sql(s"UPDATE $rows SET c2 = 'changed-$base', ts = ts + 1 WHERE id = $base OR id = 3")
        views.foreach { case (view, _, expected) =>
          withClue(s"$view: ") {
            refreshInTime(view)
            // Spark cannot plan EXCEPT ALL over the query itself.
            sql(s"CREATE OR REPLACE TABLE ${rows}_expected USING DELTA AS $expected")
            assertMvCorrect(view, s"SELECT * FROM ${rows}_expected")
          }
        }
      }
    }
  }

  it("refreshes a wide UNION that stores a hidden key and has too many changed rows to broadcast") {
    Seq("wrp_left", "wrp_right").foreach(source)
    val body =
      s"""SELECT id, ts, seen, lower(c1) AS c1, ${texts.tail.mkString(", ")}, event_date FROM (
         |  SELECT * FROM wrp_left
         |  UNION SELECT id, ts + 1, seen, ${texts.mkString(", ")}, event_date FROM wrp_right)""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW wrp_union REFRESH POLICY INCREMENTAL STRICT AS $body")
    sql("UPDATE wrp_left SET c2 = 'changed' WHERE id = 3")
    sql("DELETE FROM wrp_right WHERE id = 3")
    MvCommandHelper.withSessionConf(spark, Map("spark.sql.autoBroadcastJoinThreshold" -> "-1")) {
      refreshInTime("wrp_union")
    }
    assertMvCorrect("wrp_union", body)
  }

  it("compares a view that orders and renames whole rows with its stored rows") {
    source("wrp_compared")
    val others = columns(_ != "c2").mkString(", ")
    def body(c2: String): String =
      s"""SELECT id AS key, ${texts.map(c => s"$c AS out_$c").mkString(", ")} FROM (
         |  SELECT $others, $c2 AS c2, ROW_NUMBER() OVER (PARTITION BY id ORDER BY ts DESC, STRUCT(*)) AS rn
         |  FROM wrp_compared
         |) WHERE rn = 1""".stripMargin
    sql(s"CREATE TABLE wrp_stored USING DELTA AS ${body("c2")}")
    val location = spark.sql("DESCRIBE DETAIL wrp_stored").head().getAs[String]("location")
    val changed  = body("IF(id = 3, 'changed', c2)")
    inTime {
      def stored = spark.table("wrp_stored")
      ClockedCdf.differs(stored, spark.sql(body("c2"))) shouldBe false
      ClockedCdf.differs(stored, spark.sql(changed)) shouldBe true
      FullSourceSnapshot.holdsRows(spark, location, body("c2")) shouldBe true
      FullSourceSnapshot.holdsRows(spark, location, changed) shouldBe false
      val changes = RecomputeDiff.changes(spark.sql(changed), stored, stored.schema)
      WindowRankOne.withStagedChanges(changes)(_.select("key", "out_c2").collect().map(_.toString).toSet) shouldBe
        Set("[3,changed]", "[3,c2-3]")
    }
    spark.conf.getOption("spark.sql.constraintPropagation.enabled").getOrElse("true") shouldBe "true"
  }

  it("proves the rows of wide views again on the first refresh of another build") {
    val counts = (1 to 40).map(i => s"n$i")
    sql(
      s"CREATE TABLE wrp_reports (id STRING, run STRING, at TIMESTAMP, ${texts.take(6).map(c => s"$c STRING").mkString(", ")}, " +
        s"${counts.map(c => s"$c BIGINT").mkString(", ")}) USING DELTA"
    )
    def report(first: Int, n: Int): Unit = {
      val values = texts.take(6).map(c => s"concat('$c-', id)") ++ counts.indices.map(i => s"id + $i")
      sql(
        s"INSERT INTO wrp_reports SELECT concat('r', id % 20), concat('s', id), timestamp_seconds(1700000000 + id), " +
          s"${values.mkString(", ")} FROM range($first, ${first + n})"
      )
    }
    report(0, 60)
    sql("CREATE TABLE wrp_owners USING DELTA AS SELECT id AS owner_key, concat('c1-', id) AS owner FROM range(200)")
    val latestReport =
      s"""WITH ranked AS (
         |  SELECT *, ROW_NUMBER() OVER (PARTITION BY id ORDER BY at DESC, STRUCT(*)) AS rn
         |  FROM wrp_reports WHERE id IS NOT NULL AND run IS NOT NULL
         |)
         |SELECT run, id, at, ${texts.take(5).mkString(", ")}, ${counts.mkString(", ")}, c6 AS region
         |FROM ranked WHERE rn = 1""".stripMargin
    val numbered =
      s"""WITH runs AS (SELECT id, COUNT(*) AS n, SUM(CASE WHEN n1 > 9 THEN 1 ELSE 0 END) AS high FROM wrp_reports GROUP BY id)
         |SELECT CAST(ROW_NUMBER() OVER (ORDER BY e.run, STRUCT(*)) AS INT) AS fact_key, e.id, o.owner_key, e.run,
         |  ${texts.take(5).map(c => s"e.$c").mkString(", ")}, ${counts.take(20).map(c => s"e.$c").mkString(", ")},
         |  ${counts.drop(20).take(10).map(c => s"CAST(e.$c AS INT) AS $c").mkString(", ")},
         |  CAST(COALESCE(r.n, 0) AS INT) AS runs, CAST(COALESCE(r.high, 0) AS INT) AS high,
         |  CASE WHEN e.at IS NULL THEN CAST(CURRENT_TIMESTAMP() AS DOUBLE) / 3600.0 END AS age,
         |  CONCAT('https://example.com/', TRIM(e.run), '/', e.id) AS url
         |FROM wrp_reports e LEFT JOIN wrp_owners o ON e.c1 = o.owner LEFT JOIN runs r ON e.id = r.id""".stripMargin
    val views = Seq("wrp_latest_report" -> latestReport, "wrp_numbered" -> numbered)
    views.foreach { case (view, body) =>
      sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $body")
    }
    report(60, 5)
    views.foreach { case (view, _) => refreshInTime(view) }
    report(65, 5)
    spark.conf.set(MaintenanceBuild.TestBuildKey, "next")
    ExactTextCdf.forgetProofsForTesting()
    try
      views.foreach { case (view, body) =>
        withClue(s"$view: ") {
          refreshInTime(view)
          RefreshProfileCatalog
            .scanAll(spark)
            .filter(r => r.viewName.endsWith(view) && r.stepName == "stored_rows_proof")
            .map(_.detail)
            .mkString(";") should include regex "outcome=(proved|checked)"
          sql(s"CREATE OR REPLACE TABLE wrp_expected USING DELTA AS $body")
          assertMvCorrect(view, "SELECT * FROM wrp_expected")
        }
      }
    finally spark.conf.unset(MaintenanceBuild.TestBuildKey)
  }
}
