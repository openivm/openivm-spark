package org.openivm.spark.commands

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.delta.files.TahoeBatchFileIndex
import org.apache.spark.sql.execution.datasources.{HadoopFsRelation, LogicalRelation}
import org.openivm.spark.common.CdfChangePropagation.ResolvedSource
import org.openivm.spark.common.{DeltaTableVersion, FeatureGate}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class LockedDeltaScanSpec extends IvmParitySpecBase("locked-delta-scan") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.WindowSnapshotCacheEnabledKey -> "true")

  it("binds only the captured snapshot and preserves removals and partition filters") {
    sql("""CREATE TABLE scan_items(id INT, region STRING) USING DELTA PARTITIONED BY (region)
       TBLPROPERTIES ('delta.enableDeletionVectors'='false','delta.checkpointInterval'='4')""")
    sql("INSERT INTO scan_items VALUES (1,'a'),(2,'b'),(3,NULL),(3,NULL)")
    val first   = DeltaTableVersion.latestOption(spark, "scan_items").get
    val current = spark.table("scan_items")
    val log     = DeltaTableVersion.deltaLogFromPlan(current.queryExecution.analyzed).get
    def bind(rows: DataFrame, version: Long): DataFrame =
      LockedDeltaScan.bind(ResolvedSource(rows, log, version))
    val captured = bind(current, first)
    sql("CREATE TABLE unrelated (id INT) USING DELTA")
    sql("INSERT INTO unrelated VALUES (1)")
    val other = spark.table("unrelated")
    assert(bind(other, first) eq other)
    val multi = current.unionByName(current)
    assert(bind(multi, first) eq multi)
    // Delta 3.2 doesn't populate the file list. Missing proof must leave the relation alone.
    val hasFileList = log.update().checksumOpt.flatMap(_.allFiles).isDefined
    if (spark.version.startsWith("4.")) assert(hasFileList)
    assert((captured ne current) == hasFileList)
    sql("DELETE FROM scan_items WHERE region='a'")
    sql("INSERT INTO scan_items VALUES (4,'c')")
    val after = spark.table("scan_items")
    assert(bind(after, first) eq after)
    def ids(rows: DataFrame): Seq[Int] = rows.collect().toSeq.map(_.getInt(0)).sorted
    if (hasFileList) ids(captured) shouldBe Seq(1, 2, 3, 3)
    val updated = bind(after, first + 2)
    assert((updated ne after) == hasFileList)
    ids(updated) shouldBe Seq(2, 3, 3, 4)
    ids(updated.where("region IS NULL OR region='c'")) shouldBe Seq(3, 3, 4)
    val pinned = sql(s"SELECT * FROM scan_items VERSION AS OF $first")
    assert(bind(pinned, first) eq pinned)
    assert(LockedDeltaScan.pinned(after, first + 2) eq after)
    assert(LockedDeltaScan.pinned(pinned, first + 2) eq pinned)
    val versioned = LockedDeltaScan.pinned(pinned, first)
    ids(versioned) shouldBe Seq(1, 2, 3, 3)
    val now   = sql(s"SELECT * FROM scan_items VERSION AS OF ${first + 2}")
    val fixed = LockedDeltaScan.pinned(now, first + 2)
    assert((fixed ne now) == hasFileList)
    ids(fixed) shouldBe Seq(2, 3, 3, 4)
    sql("INSERT INTO scan_items VALUES (5,'a')")
    val later = spark.table("scan_items")
    assert(bind(later, first + 3) eq later)
    ids(fixed) shouldBe Seq(2, 3, 3, 4)
  }

  it("binds the file list of a windowed plan's direct relation reads") {
    sql("""CREATE TABLE scan_window(k INT, v INT) USING DELTA
       TBLPROPERTIES ('delta.enableDeletionVectors'='false','delta.checkpointInterval'='4')""")
    sql("INSERT INTO scan_window VALUES (1,10),(1,20),(2,30)")
    val source = "default.scan_window"
    val plan = spark
      .sql("SELECT k, ROW_NUMBER() OVER (PARTITION BY k ORDER BY v) AS rn FROM scan_window")
      .queryExecution
      .analyzed
    val captured = CdfCreateSnapshots.capture(spark, Seq(source), Map(source -> spark.table(source).schema), Nil, plan)
    val log      = DeltaTableVersion.deltaLogFromPlan(spark.table(source).queryExecution.analyzed).get
    val hasFileList = log.update().checksumOpt.flatMap(_.allFiles).isDefined
    sql("INSERT INTO scan_window VALUES (3,40)")
    val rows = captured.initialRows(spark, plan, Map(source -> spark.table(source)))
    rows.count() shouldBe 3L
    val locked = rows.queryExecution.analyzed.collect { case scan: LogicalRelation =>
      scan.relation match {
        case files: HadoopFsRelation => files.location.isInstanceOf[TahoeBatchFileIndex]
        case _                       => false
      }
    }
    locked shouldBe Seq(hasFileList)
  }
}
