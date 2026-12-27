package org.openivm.spark.commands

import org.apache.hadoop.fs.Path
import org.apache.parquet.hadoop.ParquetFileReader
import org.apache.parquet.hadoop.util.HadoopInputFile
import org.apache.spark.OpenIvmCostCountBus
import org.apache.spark.scheduler.{SparkListener, SparkListenerTaskEnd}
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.util.concurrent.atomic.AtomicInteger

/** A view's table keeps Parquet row groups of the configured size through its CREATE, its refreshes and a rewrite at
  * the session's larger size, so a view whose rows fit one file still scans in a task per row group (#578).
  */
class RowGroupSizingSpec extends IvmParitySpecBase("row-group-sizing") with CdfMode {
  private val cap = 256L * 1024L
  // FeatureGate.WriteRowGroupBytesKey, named as users set it.
  private val capKey = "spark.openivm.write.rowGroupBytes"

  override protected def sparkMaster: String = "local[4]"
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey        -> "true",
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    FeatureGate.DeltaAutoCompactKey      -> "false",
    capKey                               -> cap.toString,
    "spark.sql.session.timeZone"         -> "UTC",
    "spark.sql.shuffle.partitions"       -> "4",
    // A scan splits files at a row group's size, as a large table's scan does at its own.
    "spark.sql.files.openCostInBytes"   -> cap.toString,
    "spark.sql.files.maxPartitionBytes" -> cap.toString
  )

  private val hash  = "8d1f3b5a7c9e2d4f6a8c0e1b3d5f7a9c"
  private val whole = (1024L * 1024L * 1024L).toString

  private def withConf[A](settings: (String, String)*)(body: => A): A = {
    settings.foreach { case (k, v) => spark.conf.set(k, v) }
    try body
    finally settings.foreach { case (k, _) => spark.conf.unset(k) }
  }

  private def create(view: String, query: String, properties: String = ""): Unit =
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash'$properties) " +
        s"REFRESH POLICY INCREMENTAL STRICT AS $query"
    ).collect()

  private def refresh(view: String): String =
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head().getString(5)

  private def table(view: String): String = s"delta.`${mvDataLocation(view)}`"

  private def property(view: String): Option[String] =
    DeltaLog.forTable(spark, new Path(mvDataLocation(view))).update().metadata.configuration.get("parquet.block.size")

  /** The row groups of each data file of `view`'s table. */
  private def rowGroups(view: String): Seq[Int] = {
    val log  = DeltaLog.forTable(spark, new Path(mvDataLocation(view)))
    val conf = spark.sessionState.newHadoopConf()
    log.update().allFiles.collect().toSeq.map { file =>
      val reader = ParquetFileReader.open(HadoopInputFile.fromPath(new Path(log.dataPath, file.path), conf))
      try reader.getRowGroups.size()
      finally reader.close()
    }
  }

  /** The tasks that read rows of `view` in a scan of all of its columns. */
  private def scanTasks(view: String): Int = {
    val sc    = spark.sparkContext
    val tasks = new AtomicInteger()
    val listener = new SparkListener {
      override def onTaskEnd(event: SparkListenerTaskEnd): Unit =
        Option(event.taskMetrics).filter(_.inputMetrics.recordsRead > 0L).foreach(_ => tasks.incrementAndGet())
    }
    OpenIvmCostCountBus.drain(sc)
    sc.addSparkListener(listener)
    try {
      spark.table(view).selectExpr("sum(hash(*))").collect()
      OpenIvmCostCountBus.drain(sc)
      tasks.get()
    } finally sc.removeSparkListener(listener)
  }

  private def rows(table: String, from: Long, until: Long): Unit =
    sql(
      s"INSERT INTO $table SELECT concat('k', CAST(id % 997 AS STRING)), sha2(CAST(id AS STRING), 256), id " +
        s"FROM range($from, $until, 1, 4)"
    ).collect()

  private def source(name: String): Unit = {
    sql(s"CREATE TABLE $name (k STRING, v STRING, id BIGINT) USING DELTA")
    rows(name, 0L, 40000L)
  }

  it("writes a view's table in row groups of the cap through its refreshes and an OPTIMIZE at 1 GiB row groups") {
    source("rgs_src")
    val query = "SELECT k, v, id FROM rgs_src"
    create("rgs_view", query)
    property("rgs_view") shouldBe Some(cap.toString)
    rowGroups("rgs_view").sum should be >= 4
    scanTasks("rgs_view") should be >= 4
    assertMvCorrect("rgs_view", query)

    rows("rgs_src", 40000L, 50000L)
    refresh("rgs_view") shouldBe "incremental_executed"
    assertMvCorrect("rgs_view", query)

    // A rewrite with the session at Fabric's 1 GiB row groups keeps the table's.
    withConf("parquet.block.size" -> whole) {
      sql(s"OPTIMIZE ${table("rgs_view")}").collect()
    }
    rowGroups("rgs_view") should have size 1
    rowGroups("rgs_view").head should be >= 4
    scanTasks("rgs_view") should be >= 4
    assertMvCorrect("rgs_view", query)
    rows("rgs_src", 50000L, 52000L)
    refresh("rgs_view") shouldBe "incremental_executed"
    assertMvCorrect("rgs_view", query)
  }

  it("keeps the row-group size a view's TBLPROPERTIES name") {
    source("rgs_own_src")
    val query = "SELECT k, v, id FROM rgs_own_src"
    create("rgs_own", query, s", 'parquet.block.size'='$whole'")
    property("rgs_own") shouldBe Some(whole)
    rowGroups("rgs_own").forall(_ == 1) shouldBe true
    assertMvCorrect("rgs_own", query)
  }

  it("caps the row groups of a view created without the cap once its table names it, refreshing incrementally") {
    source("rgs_old_src")
    val query = "SELECT k, v, id FROM rgs_old_src"
    // A view created before the cap, as on JAR-30.2.
    withConf(capKey -> "0", "parquet.block.size" -> whole) {
      create("rgs_old", query)
    }
    property("rgs_old") shouldBe None
    rowGroups("rgs_old").forall(_ == 1) shouldBe true

    sql(s"ALTER TABLE ${table("rgs_old")} SET TBLPROPERTIES ('parquet.block.size' = '$cap')").collect()
    rows("rgs_old_src", 40000L, 50000L)
    refresh("rgs_old") shouldBe "incremental_executed"
    assertMvCorrect("rgs_old", query)
    withConf("parquet.block.size" -> whole) {
      sql(s"OPTIMIZE ${table("rgs_old")}").collect()
    }
    rowGroups("rgs_old") should have size 1
    rowGroups("rgs_old").head should be >= 4
    assertMvCorrect("rgs_old", query)
  }
}
