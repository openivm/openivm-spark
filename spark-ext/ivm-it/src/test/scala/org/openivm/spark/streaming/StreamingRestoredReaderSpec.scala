package org.openivm.spark.streaming

import org.apache.hadoop.fs.{FileUtil, Path}
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{FeatureGate, MvProjectionSource}
import org.openivm.spark.parity.base.{CdfMode, InterceptMode, IvmParityMode, IvmParitySpecBase}

import java.io.File

/** Readers of a streaming table whose target was restored wait until its stream is recovered (#252). */
abstract class StreamingRestoredReaderCases extends IvmParitySpecBase("stream-restored-reader") {
  self: IvmParityMode =>

  override protected def extraSparkConf: Map[String, String] =
    Map(FeatureGate.StreamingCheckpointArchiveUriKey -> new File(warehouseDir, "archive").toURI.toString)

  override def afterAll(): Unit =
    try if (spark != null) spark.streams.active.foreach(_.stop())
    finally super.afterAll()

  private def declare(target: String, source: String): String =
    s"CREATE STREAMING TABLE $target OPTIONS ('trigger'='availableNow') " +
      s"TBLPROPERTIES ('delta.enableChangeDataFeed'='true') AS SELECT id FROM STREAM $source"

  private def run(ddl: String): Unit = {
    val id = sql(ddl).head().getAs[String]("query_id")
    Option(spark.streams.get(id)).foreach(_.awaitTermination())
  }

  private def location(table: String): String =
    spark.sql(s"DESCRIBE DETAIL $table").head().getAs[String]("location")

  private def version(table: String): Long =
    DeltaLog.forTable(spark, new Path(location(table))).update().version

  private def copy(from: String, to: String): Unit = {
    val conf = spark.sessionState.newHadoopConf()
    val fs   = new Path(from).getFileSystem(conf)
    if (fs.exists(new Path(to))) assert(fs.delete(new Path(to), true))
    assert(FileUtil.copy(fs, new Path(from), fs, new Path(to), false, conf))
    DeltaLog.clearCache()
  }

  private def refused(statement: String): Unit =
    intercept[Exception](sql(statement).collect()).getMessage should include("cannot prove target continuity")

  // Three availableNow runs write rows 1, 2 and 3. Returns the target version after the first run.
  private def stream(prefix: String): (String, String, Long) = {
    val (source, target) = (s"${prefix}_src", s"${prefix}_st")
    sql(s"CREATE TABLE $source (id INT) USING DELTA").collect()
    sql(s"INSERT INTO $source VALUES (1)").collect()
    run(declare(target, source))
    val first = version(target)
    Seq(2, 3).foreach { id =>
      sql(s"INSERT INTO $source VALUES ($id)").collect()
      run(declare(target, source))
    }
    (source, target, first)
  }

  it("refuses AUTO and STRICT refreshes over a restored streaming table and stays exact through a storage copy") {
    val prefix                  = s"strr_${modeLabel}_copy"
    val (source, target, first) = stream(prefix)
    val (auto, strict)          = (s"${prefix}_auto", s"${prefix}_strict")
    val grouped                 = s"SELECT id % 2 AS k, count(*) AS n, sum(id) AS s FROM $target GROUP BY id % 2"
    sql(s"CREATE MATERIALIZED VIEW $auto AS $grouped").collect()
    sql(s"CREATE MATERIALIZED VIEW $strict REFRESH POLICY INCREMENTAL STRICT AS SELECT id FROM $target").collect()
    val saved = new File(warehouseDir, s"$prefix-saved").toURI.toString
    copy(location(target), saved)
    val versions = Seq(auto, strict).map(view => view -> mvDataVersion(view)).toMap

    sql(s"RESTORE TABLE $target TO VERSION AS OF $first").collect()
    sql(s"INSERT INTO $source VALUES (4)").collect()
    assertMvCorrect(target, "SELECT 1 AS id")
    Seq(auto, strict).foreach { view =>
      refused(s"REFRESH MATERIALIZED VIEW $view")
      mvDataVersion(view) shouldBe versions(view)
    }
    refused(s"ALTER MATERIALIZED VIEW $auto SET REFRESH POLICY FULL")
    mvDataVersion(auto) shouldBe versions(auto)
    assertMvCorrect(auto, "SELECT * FROM VALUES (1, 2L, 4L), (0, 1L, 2L) AS t(k, n, s)")
    assertMvCorrect(strict, "SELECT * FROM VALUES (1), (2), (3) AS t(id)")
    refused(declare(target, source))

    copy(saved, location(target))
    run(declare(target, source))
    assertMvCorrect(target, s"SELECT id FROM $source")
    Seq(auto, strict).foreach(refreshMv)
    assertMvCorrect(auto, grouped)
    assertMvCorrect(strict, s"SELECT id FROM $source")
  }

  it("refuses new readers of a restored streaming table until DROP and CREATE rebuild it") {
    val prefix                   = s"strr_${modeLabel}_drop"
    val (source, target, first)  = stream(prefix)
    val (view, late, downstream) = (s"${prefix}_mv", s"${prefix}_late", s"${prefix}_down")
    sql(s"CREATE MATERIALIZED VIEW $view AS SELECT id FROM $target").collect()
    val at = spark
      .sql(s"DESCRIBE HISTORY $target")
      .where(s"version = $first")
      .selectExpr("CAST(timestamp AS STRING)")
      .head()
      .getString(0)
    sql(s"RESTORE TABLE delta.`${location(target)}` TO TIMESTAMP AS OF '$at'").collect()
    sql(s"INSERT INTO $source VALUES (4)").collect()

    refused(s"CREATE MATERIALIZED VIEW $late AS SELECT id FROM $target")
    spark.catalog.tableExists(late) shouldBe false
    refused(declare(downstream, target))
    spark.catalog.tableExists(downstream) shouldBe false
    refused(s"REFRESH MATERIALIZED VIEW $view")
    assertMvCorrect(view, "SELECT * FROM VALUES (1), (2), (3) AS t(id)")

    sql(s"DROP STREAMING TABLE $target").collect()
    spark.catalog.tableExists(view) shouldBe false
    run(declare(target, source))
    assertMvCorrect(target, s"SELECT id FROM $source")
    sql(s"CREATE MATERIALIZED VIEW $late AS SELECT id FROM $target").collect()
    run(declare(downstream, target))
    assertMvCorrect(late, s"SELECT id FROM $source")
    assertMvCorrect(downstream, s"SELECT id FROM $source")
  }

  it("refuses a reader of a restored streaming table that also reads a view's public projection") {
    val prefix                 = s"strr_${modeLabel}_peer"
    val (_, target, first)     = stream(prefix)
    val (base, upstream, view) = (s"${prefix}_base", s"${prefix}_up", s"${prefix}_mv")
    sql(s"CREATE TABLE $base (id INT) USING DELTA").collect()
    sql(s"INSERT INTO $base VALUES (10)").collect()
    sql(s"CREATE MATERIALIZED VIEW $upstream AS SELECT id AS Id FROM $base").collect()
    MvProjectionSource.isProjection(spark, upstream) shouldBe true
    sql(s"CREATE MATERIALIZED VIEW $view AS SELECT Id AS id FROM $upstream UNION ALL SELECT id FROM $target").collect()
    sql(s"INSERT INTO $base VALUES (11)").collect()
    Seq(upstream, view).foreach(refreshMv)
    val rows = "SELECT * FROM VALUES (1), (2), (3), (10), (11) AS t(id)"
    assertMvCorrect(view, rows)
    val version = mvDataVersion(view)

    sql(s"RESTORE TABLE $target TO VERSION AS OF $first").collect()
    sql(s"INSERT INTO $base VALUES (12)").collect()
    refreshMv(upstream)
    refused(s"REFRESH MATERIALIZED VIEW $view")
    mvDataVersion(view) shouldBe version
    assertMvCorrect(view, rows)
  }
}

class StreamingRestoredReaderSpec extends StreamingRestoredReaderCases with InterceptMode

class StreamingRestoredReaderCdfSpec extends StreamingRestoredReaderCases with CdfMode
