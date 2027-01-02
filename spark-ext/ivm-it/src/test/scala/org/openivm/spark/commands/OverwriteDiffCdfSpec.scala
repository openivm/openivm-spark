package org.openivm.spark.commands

import org.apache.spark.scheduler.{SparkListener, SparkListenerTaskEnd}
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.openivm.spark.analyzer.DeltaWriteTransactions
import org.openivm.spark.common.{FeatureGate, FloatingPointBits, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.io.File
import java.lang.management.ManagementFactory

abstract class OverwriteDiffSpecBase(slug: String) extends IvmParitySpecBase(slug) with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey                           -> "true",
    "spark.sql.shuffle.partitions"                          -> "4",
    "spark.databricks.delta.stats.collect"                  -> "true",
    "spark.databricks.delta.retentionDurationCheck.enabled" -> "false"
  )

  protected val exact = "WITH ('changeFeedMode'='log', 'skipChangeCommits'='false')"

  protected def create(view: String, query: String): Unit =
    sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $query").collect()

  private def same(actual: DataFrame, expected: DataFrame): Unit = ClockedCdf.differs(actual, expected) shouldBe false

  /** Refreshes `view`, checks its rows against `query` and its change feed against the rows it changed, all of them
    * with `whole`, and returns how the refresh says it wrote them.
    */
  protected def refreshed(
      view: String,
      query: String,
      whole: Boolean = false,
      around: (() => Unit) => Unit = refresh => refresh()
  ): String = {
    val (path, before) = (mvDataLocation(view), mvDataVersion(view))
    around(() => refreshMv(view))
    val after                                = mvDataVersion(view)
    def at(version: Long)                    = spark.read.format("delta").option("versionAsOf", version).load(path)
    def less(from: DataFrame, to: DataFrame) = if (whole) from else FloatingPointBits.exceptAll(from, to)
    same(at(after), spark.sql(query))
    if (after != before) {
      after shouldBe before + 1L
      val feed = spark.read.format("delta").option("readChangeFeed", "true").option("startingVersion", after).load(path)
      def images(kind: String) =
        feed.where(s"_change_type = '$kind'").drop("_change_type", "_commit_version", "_commit_timestamp")
      same(images("insert"), less(at(after), at(before)))
      same(images("delete"), less(at(before), at(after)))
    }
    steps(view).last
  }

  protected def steps(view: String): Seq[String] =
    sql("SHOW OPENIVM REFRESH PROFILE")
      .where(s"view_name LIKE '%$view' AND step_name = '${OverwriteDiff.Step}'")
      .orderBy("profile_timestamp")
      .collect()
      .toSeq
      .map(_.getAs[String]("detail"))

}

class OverwriteDiffCdfSpec extends OverwriteDiffSpecBase("overwrite-diff") {
  override protected def sparkMaster: String = "local[2]"

  it("writes only the copies that differ after an overwrite whose old files are gone, and nothing for equal rows") {
    val (src, mv, child) = ("owd_rows", "owd_rows_mv", "owd_rows_child")
    sql(
      s"CREATE TABLE $src (id INT, t STRING, d DOUBLE, b BINARY, s STRUCT<a: INT, x: DOUBLE>, l ARRAY<STRING>) USING DELTA"
    )
    def row(
        id: String,
        t: String,
        d: String = "1D",
        s: String = "named_struct('a', 1, 'x', 1D)",
        l: String = "'p', 'q'"
    ) =
      s"SELECT $id, $t, CAST($d AS DOUBLE), CAST($t AS BINARY), CAST($s AS STRUCT<a: INT, x: DOUBLE>), array($l)"
    val copied = Seq.fill(3)(row("1", "'copied'")) ++ Seq.fill(2)(row("NULL", "NULL", "NULL", "NULL"))
    val before = copied ++ Seq(
      row("2", "'Case'"),
      row("3", "'space'"),
      row("4", "'zero'", "'-0.0'"),
      row("5", "'null'", s = "NULL"),
      row("6", "'order'"),
      row("7", "'kept'"),
      row("7", "'KEPT'", "'-0.0'"),
      row("7", "'KEPT'", "0D")
    )
    val after = copied.drop(1) ++ Seq(row("NULL", "NULL", "NULL", "NULL")) ++ Seq(
      row("2", "'CASE'"),
      row("3", "'space '"),
      row("4", "'zero'", "0D"),
      row("5", "'null'", s = "named_struct('a', NULL, 'x', NULL)"),
      row("6", "'order'", l = "'q', 'p'")
    ) ++ before.takeRight(3)
    sql(s"INSERT INTO $src ${before.mkString(" UNION ALL ")}")
    val query = s"SELECT t AS name, s, id, d, b, l FROM %s"
    create(mv, query.format(s"$src $exact"))
    create(child, s"SELECT name, COUNT(*) AS n FROM $mv GROUP BY name")

    sql(s"INSERT OVERWRITE $src ${after.mkString(" UNION ALL ")}")
    sql(s"VACUUM $src RETAIN 0 HOURS")
    refreshed(mv, query.format(src)) should startWith("written=difference;removed=6;added=6;compared=26")
    refreshMv(child)
    assertMvCorrect(child, s"SELECT t AS name, COUNT(*) AS n FROM $src GROUP BY t")

    val version = mvDataVersion(mv)
    sql(s"INSERT OVERWRITE $src ${after.reverse.mkString(" UNION ALL ")}")
    refreshed(mv, query.format(src)) shouldBe "written=nothing;compared=26"
    mvDataVersion(mv) shouldBe version
    val compared = steps(mv).size
    refreshMv(mv)
    steps(mv).size shouldBe compared
  }

  it("finds the same stored copies of a row surplus in whatever order they arrive") {
    val rows   = spark.sql("SELECT 1 AS id UNION ALL SELECT 2")
    val stored = Seq("(1, 7L)", "(1, 5L), (2, 9L)", "(1, 6L), (2, 8L)", "(2, 4L)")
    def surplus(order: Seq[String]): Set[Long] = {
      val files = order.map(f => spark.sql(s"SELECT * FROM VALUES $f AS t(id, ${OverwriteDiff.At})").coalesce(1))
      val (schema, found) = OverwriteDiff.unmatched(rows, files.reduce(_ union _), spark.sparkContext.longAccumulator)
      StreamingDatasetAccess.fromInternalRows(spark, found, schema).collect().map(_.getLong(1)).toSet
    }
    stored.permutations.map(surplus).toSet shouldBe Set(Set(6L, 7L, 8L, 9L))
  }

  it("does not write the difference again after a refresh that stopped before it was recorded") {
    val (src, mv) = ("owd_stopped", "owd_stopped_mv")
    sql(s"CREATE TABLE $src (id INT, v INT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1, 1), (2, 2), (3, 3)")
    create(mv, s"SELECT id, v FROM $src $exact")
    sql(s"INSERT OVERWRITE $src VALUES (1, 1), (2, 0), (3, 3)")
    intercept[Exception](CommandConcurrencyInjection.withBeforeRefreshFinalize(sys.error("stopped"))(refreshMv(mv)))
    val written = mvDataVersion(mv)
    refreshMv(mv)
    mvDataVersion(mv) shouldBe written
    steps(mv).size should be <= 1
    assertMvCorrect(mv, s"SELECT id, v FROM $src")
  }

  it("compares a view of several rows each only where computing it again cannot give others") {
    val src = "owd_grouped"
    sql(s"CREATE TABLE $src (id INT, g INT, d DOUBLE) USING DELTA")
    sql(s"INSERT INTO $src SELECT CAST(id AS INT), CAST(id % 3 AS INT), id / 7 FROM range(9)")
    val (counts, sums) = ("owd_counts_mv", "owd_sums_mv")
    create(counts, s"SELECT g, COUNT(*) AS n FROM $src $exact GROUP BY g")
    create(sums, s"SELECT g, CAST(SUM(d) AS DECIMAL(18, 2)) AS d FROM $src $exact GROUP BY g")
    sql(s"INSERT OVERWRITE $src SELECT CAST(id AS INT), CAST(id % 3 AS INT), id / 7 FROM range(10)")
    refreshed(counts, s"SELECT g, COUNT(*) AS n FROM $src GROUP BY g") should startWith(
      "written=difference;removed=1;added=1;compared=6"
    )
    refreshMv(sums)
    assertMvCorrect(sums, s"SELECT g, CAST(SUM(d) AS DECIMAL(18, 2)) AS d FROM $src GROUP BY g")
    steps(sums) shouldBe empty
  }

  it("removes and appends rows where the other side has none") {
    val (src, mv) = ("owd_empty", "owd_empty_mv")
    sql(s"CREATE TABLE $src (id INT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1), (1), (2)")
    create(mv, s"SELECT id FROM $src $exact")
    sql(s"INSERT OVERWRITE $src SELECT 1 WHERE false")
    refreshed(mv, s"SELECT id FROM $src") should startWith("written=difference;removed=3;added=0")
    sql(s"INSERT INTO $src VALUES (3)")
    refreshMv(mv)
    sql(s"INSERT OVERWRITE $src VALUES (3), (3), (4)")
    refreshed(mv, s"SELECT id FROM $src") should startWith("written=difference;removed=0;added=2")
  }

  it("overwrites without reading a row where a copied column moved to other values, and names it") {
    val src = "owd_loaded"
    sql(s"CREATE TABLE $src (id INT, v INT, loaded TIMESTAMP, run STRING, day DATE) USING DELTA")
    def load(day: Int, changed: Int): Unit =
      sql(
        s"INSERT OVERWRITE $src SELECT CAST(id AS INT), CAST(IF(id < $changed, -id, id) AS INT), " +
          s"TIMESTAMP'2030-01-0$day 01:02:03.000$day', '${day}f6c1e0a-5b7d-4c7e-9a3f-2d8b6e1c4f90', " +
          s"IF(id = 0, NULL, DATE'2030-01-0$day') FROM range(50)"
      )
    load(1, changed = 0)
    val (stamped, traced, dated, plain) = ("owd_loaded_mv", "owd_traced_mv", "owd_dated_mv", "owd_plain_mv")
    create(stamped, s"SELECT id, loaded AS loaded_at FROM $src $exact WHERE id < 40")
    create(traced, s"SELECT id, run FROM $src $exact")
    create(dated, s"SELECT id, day FROM $src $exact")
    create(plain, s"SELECT id, v FROM $src $exact")
    load(2, changed = 3)
    refreshed(stamped, s"SELECT id, loaded AS loaded_at FROM $src WHERE id < 40", whole = true) shouldBe
      "written=overwrite;reason=column_moved;column=loaded_at"
    refreshed(traced, s"SELECT id, run FROM $src", whole = true) shouldBe
      "written=overwrite;reason=column_moved;column=run"
    // A row without the date can be one that did not change.
    refreshed(dated, s"SELECT id, day FROM $src") should startWith("written=difference;removed=49;added=49")
    refreshed(plain, s"SELECT id, v FROM $src") should startWith("written=difference;removed=2;added=2")
  }

  it("overwrites where most of many rows changed, and then pauses comparing, each time longer") {
    val (src, mv) = ("owd_dense", "owd_dense_mv")
    val query     = s"SELECT id, v FROM $src"
    sql(s"CREATE TABLE $src (id BIGINT, v BIGINT) USING DELTA")
    sql(s"INSERT INTO $src SELECT id, id FROM range(100000)")
    create(mv, s"$query $exact")
    def pause = MvCatalog.lookup(spark, TableIdentifier(mv)).get.properties.get(OverwriteDiff.PauseProperty)
    def overwritten(rows: String, whole: Boolean): String = {
      sql(s"INSERT OVERWRITE $src $rows")
      refreshed(mv, query, whole)
    }
    overwritten("SELECT id, IF(id < 50000, id, id - 1) FROM range(100000)", whole = false) should startWith(
      "written=difference;removed=50000;added=50000;compared=200000"
    )
    pause shouldBe None
    overwritten("SELECT id, IF(id > 50000, id, id - 1) FROM range(100000)", whole = true) should startWith(
      "written=overwrite;reason=mostly_changed;"
    )
    pause shouldBe Some("1/1")
    overwritten("SELECT id, id FROM range(100000)", whole = true) shouldBe
      "written=overwrite;reason=mostly_changed_before"
    pause shouldBe Some("0/1")
    overwritten("SELECT id, id FROM range(300000)", whole = true) shouldBe "written=overwrite;reason=row_counts"
    overwritten("SELECT id, id - 1 FROM range(300000)", whole = true) should startWith(
      "written=overwrite;reason=mostly_changed;"
    )
    pause shouldBe Some("3/3")
  }

  it("overwrites a table that cannot delete by position, as before") {
    val (src, mv) = ("owd_plain", "owd_plain_table_mv")
    sql(s"CREATE TABLE $src (id INT, v INT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1, 1), (2, 2)")
    create(mv, s"SELECT id, v FROM $src $exact")
    sql(s"ALTER TABLE delta.`${mvDataLocation(mv)}` SET TBLPROPERTIES ('delta.enableDeletionVectors'='false')")
    sql(s"INSERT OVERWRITE $src VALUES (1, 1), (2, 3)")
    refreshed(mv, s"SELECT id, v FROM $src", whole = true) shouldBe "written=overwrite;reason=unsupported_table"
  }
}

class OverwriteDiffLostExecutorCdfSpec extends OverwriteDiffSpecBase("overwrite-diff-lost") {
  override protected def sparkMaster: String = "local-cluster[2,1,1024]"

  override protected def extraSparkConf: Map[String, String] = super.extraSparkConf ++ Map(
    "spark.sql.adaptive.coalescePartitions.enabled" -> "false",
    "spark.executor.extraClassPath"                 -> sys.props("java.class.path"),
    "spark.executor.extraJavaOptions" -> ManagementFactory.getRuntimeMXBean.getInputArguments.toArray
      .map(_.toString)
      .filter(a => a.startsWith("--add-opens") || a.startsWith("--add-exports"))
      .mkString(" "),
    "spark.executorEnv.JAVA_HOME" -> sys.props("java.home"),
    "spark.executorEnv.SPARK_SCALA_VERSION" -> scala.util.Properties.versionNumberString
      .split('.')
      .take(2)
      .mkString("."),
    "spark.executorEnv.SPARK_SQL_TESTING" -> "1"
  )

  override protected def stopSpark(): Unit = {
    val app = Option(spark).map(_.sparkContext.applicationId)
    try super.stopSpark()
    finally app.foreach(id => deleteDir(new File("work", id)))
  }

  it("stays exact where an executor is lost while the commit reads the difference it found") {
    val (src, mv) = ("owd_lost", "owd_lost_mv")
    sql(s"CREATE TABLE $src (id INT, v INT) USING DELTA")
    (1 to 2).foreach(_ =>
      sql(s"INSERT INTO $src SELECT /*+ REPARTITION(3) */ CAST(id AS INT), CAST(0 AS INT) FROM range(600)")
    )
    create(mv, s"SELECT id, v FROM $src $exact")
    sql(s"INSERT OVERWRITE $src SELECT CAST(id AS INT), CAST(IF(id % 20 = 0, 1, 0) AS INT) FROM range(600)")
    val target               = DeltaLog.forTable(spark, mvDataLocation(mv)).dataPath
    @volatile var lost       = Option.empty[String]
    @volatile var committing = false
    // Takes the executor that finished the commit's first task, with the rows and the shuffle output it holds.
    val killer = new SparkListener {
      override def onTaskEnd(end: SparkListenerTaskEnd): Unit =
        if (committing && lost.isEmpty) {
          lost = Some(end.taskInfo.executorId)
          spark.sparkContext.killExecutor(end.taskInfo.executorId)
        }
    }
    spark.sparkContext.addSparkListener(killer)
    try
      refreshed(
        mv,
        s"SELECT id, v FROM $src",
        around = refresh =>
          DeltaWriteTransactions.preparing { txn =>
            committing ||= txn.deltaLog.dataPath == target
            txn
          }(refresh())
      ) should startWith("written=difference;removed=630;added=30;compared=1800")
    finally spark.sparkContext.removeSparkListener(killer)
    lost should not be empty
  }
}
