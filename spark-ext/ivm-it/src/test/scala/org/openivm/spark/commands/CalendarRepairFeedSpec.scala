package org.openivm.spark.commands

import java.time.Instant

import org.apache.spark.sql.functions.lit
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class CalendarRepairFeedSpec     extends CalendarRepairFeedCases(true)
class CalendarRepairNoDvFeedSpec extends CalendarRepairFeedCases(false)

abstract class CalendarRepairFeedCases(dv: Boolean)
    extends IvmParitySpecBase(s"calendar-repair-feed-$dv")
    with CdfMode {
  override protected def extraSparkConf: Map[String, String] =
    Map("spark.sql.session.timeZone" -> "UTC", "spark.openivm.delta.enableDeletionVectors" -> dv.toString)

  for (
    (label, incoming) <- Seq(
      "late"                -> "(DATE '2026-03-07', 1, 999)",
      "mixed"               -> "(DATE '2026-03-07', 1, 998),(DATE '2026-03-09', 1, 999)",
      "reranked"            -> "(DATE '2026-03-07', 1, 0),(DATE '2026-03-07', 1, 0)",
      "unchanged"           -> "(DATE '2026-03-07', 1, 999)",
      "ordinary_duplicates" -> "uid IN (801, 802)",
      "ordinary_rerank"     -> "uid = 601"
    )
  ) it(s"publishes only the exact calendar ranking changes for $label rows") {
    val src = s"crf_${dv}_${label}_src"
    val mv  = s"crf_${dv}_${label}_mv"
    def query(from: String, clock: String): String = {
      val ranked = s"""SELECT d AS batch,k,id,rank() OVER(PARTITION BY d,k ORDER BY id) AS r
       |FROM $from WHERE d >= date_sub($clock,7)""".stripMargin
      if (label == "unchanged") s"SELECT * FROM ($ranked) ranked WHERE r <= 10" else ranked
    }
    def at[A](day: Int)(f: => A): A =
      EvaluationClock.withFixedClock(Instant.parse(f"2026-03-$day%02dT00:00:00Z"))(f)
    val ordinary = label.startsWith("ordinary")
    sql(
      s"CREATE TABLE $src(d DATE,k INT,id INT,uid LONG) USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true')"
    )
    sql(s"""INSERT INTO $src SELECT date_add(DATE '2026-03-01', CAST(id DIV 100 AS INT)),
           |CAST(id % 10 AS INT), CAST(id AS INT), id FROM range(800)""".stripMargin)
    if (label == "ordinary_duplicates")
      sql(s"INSERT INTO $src SELECT DATE '2026-03-07',1,691,id FROM range(800,803)")
    val old = sql(query(src, "DATE '2026-03-08'")).localCheckpoint(eager = true)
    try {
      val opts   = if (ordinary) src else s"$src WITH ('changeFeedMode'='log','skipChangeCommits'='true')"
      val layout = if (dv != ordinary) "PARTITIONED BY (batch)" else ""
      at(8)(
        sql(
          s"CREATE MATERIALIZED VIEW $mv $layout REFRESH POLICY INCREMENTAL STRICT AS ${query(opts, "current_date()")}"
        ).collect()
      )
      val before = mvDataVersion(mv)
      val target =
        org.apache.spark.sql.delta.DeltaLog.forTable(spark, new org.apache.hadoop.fs.Path(mvDataLocation(mv)))
      target.update().metadata.configuration.get("delta.enableDeletionVectors").contains("true") shouldBe dv
      if (ordinary) sql(s"DELETE FROM $src WHERE $incoming")
      else sql(s"INSERT INTO $src (d,k,id) VALUES $incoming")
      val day = if (ordinary || label == "unchanged") 8 else 9
      at(day)(refreshMv(mv))
      val text = query(src, f"DATE '2026-03-$day%02d'")
      assertMvCorrect(mv, text)
      val now = sql(text)
      val expected = old
        .exceptAll(now)
        .withColumn("_change_type", lit("delete"))
        .unionByName(now.exceptAll(old).withColumn("_change_type", lit("insert")))
      val feed = if (label == "unchanged") {
        mvDataVersion(mv) shouldBe before
        expected.limit(0)
      } else
        spark.read
          .format("delta")
          .option("readChangeFeed", "true")
          .option("startingVersion", before + 1)
          .load(mvDataLocation(mv))
          .selectExpr("batch", "k", "id", "r", "_change_type")
      val extra   = feed.exceptAll(expected).count()
      val missing = expected.exceptAll(feed).count()
      (extra, missing) shouldBe (0L, 0L)
    } finally old.unpersist()
  }
}
