package org.openivm.spark.commands

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.delta.actions.AddCDCFile
import org.openivm.spark.common.{DeltaSourceChanges, DeltaTableVersion}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class SkippedCompensationReadsSpec extends IvmParitySpecBase("skipped-compensation-reads") with CdfMode {
  it("prepares a skipped update from its explicit change images without scanning copied rows") {
    val src = "scr_sparse_updates"
    sql(s"CREATE TABLE $src (id BIGINT, v BIGINT) USING DELTA TBLPROPERTIES (" +
      "'delta.enableChangeDataFeed'='true', 'delta.enableDeletionVectors'='false')")
    sql(s"INSERT INTO $src SELECT /*+ COALESCE(1) */ id, id FROM range(4096)")
    val log    = DeltaTableVersion.deltaLogOption(spark, src).get
    val before = log.update()
    sql(s"UPDATE $src SET v = -v WHERE id = 17")
    val end = log.update().version
    val cdc = log.getChanges(end, failOnDataLoss = true).next()._2.collect { case f: AddCDCFile => f }
    cdc should have size 1
    def images(mode: String): (Vector[(Long, Long)], Vector[(Long, Long)]) = {
      val plan = DeltaSourceChanges.plan(log, before.metadata.id, before.version, end, mode, skip = true, managed = false)
      val sides = plan.skippedFiles(spark)
      sides should have size 1
      val (plus, minus) = sides.head
      def read(rows: org.apache.spark.sql.DataFrame) = rows.collect().toVector.map(r => r.getLong(0) -> r.getLong(1))
      read(plus) -> read(minus)
    }
    val raw = images("log")
    raw._1.size -> raw._2.size shouldBe (4096 -> 4096)
    val sparse = images("cdf")
    sparse._1.size -> sparse._2.size shouldBe (1 -> 1)
    sparse shouldBe (Vector(17L -> 17L) -> Vector(17L -> -17L))
    val file = new Path(log.dataPath, cdc.head.path)
    file.getFileSystem(spark.sessionState.newHadoopConf()).delete(file, false) shouldBe true
    val fallback = images("cdf")
    fallback._1.sorted shouldBe raw._1.sorted
    fallback._2.sorted shouldBe raw._2.sorted
  }
}
