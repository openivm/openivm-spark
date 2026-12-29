package org.openivm.spark.commands

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.delta.actions.AddCDCFile
import org.apache.spark.sql.execution.{FileSourceScanExec, SparkPlan}
import org.apache.spark.sql.execution.adaptive.{AdaptiveSparkPlanExec, QueryStageExec}
import org.openivm.spark.common.{DeltaSourceChanges, DeltaTableVersion}
import org.openivm.spark.parity.base.CdfMode

class SkippedCompensationReadsSpec extends VerifyMaterializedViewSpecBase("skipped-compensation-reads") with CdfMode {
  it("prepares a skipped update from its explicit change images without scanning copied rows") {
    val src = "scr_sparse_updates"
    sql(
      s"CREATE TABLE $src (id BIGINT, v BIGINT) USING DELTA TBLPROPERTIES (" +
        "'delta.enableChangeDataFeed'='true', 'delta.enableDeletionVectors'='false')"
    )
    sql(s"INSERT INTO $src SELECT /*+ COALESCE(1) */ id, id FROM range(4096)")
    val mv = "scr_sparse_updates_mv"
    sql(
      s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS " +
        s"SELECT id, v FROM $src WITH ('changeFeedMode'='cdf','skipChangeCommits'='true')"
    ).collect()
    val log    = DeltaTableVersion.deltaLogOption(spark, src).get
    val before = log.update()
    sql(s"UPDATE $src SET v = -v WHERE id = 17")
    val end = log.update().version
    val cdc = log.getChanges(end, failOnDataLoss = true).next()._2.collect { case f: AddCDCFile => f }
    cdc should have size 1
    def images(mode: String, beforeRead: () => Unit = () => ()): (Vector[(Long, Long)], Vector[(Long, Long)]) = {
      val plan =
        DeltaSourceChanges.plan(log, before.metadata.id, before.version, end, mode, skip = true, managed = false)
      plan.prepareSkipped(spark) { sides =>
        beforeRead()
        sides should have size 1
        val (plus, minus)                              = sides.head
        def read(rows: org.apache.spark.sql.DataFrame) = rows.collect().toVector.map(r => r.getLong(0) -> r.getLong(1))
        read(plus) -> read(minus)
      }
    }
    val raw = images("log")
    raw._1.size -> raw._2.size shouldBe (4096 -> 4096)
    val sparse = images("cdf")
    sparse._1.size                      -> sparse._2.size shouldBe (1 -> 1)
    sparse shouldBe (Vector(17L -> 17L) -> Vector(17L -> -17L))
    sql(s"INSERT INTO $src VALUES (17, 17)")
    refreshMv(mv)
    assertMvCorrect(mv, "SELECT id, id AS v FROM range(4096) UNION ALL SELECT 17L, 17L")
    val replay = verify(mv)
    withClue(replay.toString) { outcome(replay) shouldBe (("PASS", null)) }
    val data = new Path(log.dataPath, before.allFiles.head().path)
    val fs   = data.getFileSystem(spark.sessionState.newHadoopConf())
    val held = new Path(data.getParent, data.getName + ".held")
    fs.rename(data, held) shouldBe true
    try {
      val error = intercept[Exception](images("cdf"))
      Iterator.iterate[Throwable](error)(_.getCause).takeWhile(_ != null).map(_.toString).mkString("\n") should include(
        data.getName
      )
    } finally fs.rename(held, data) shouldBe true
    val file     = new Path(log.dataPath, cdc.head.path)
    val fallback = images("cdf", () => if (fs.exists(file)) { fs.delete(file, false) shouldBe true; () })
    fallback._1.sorted shouldBe raw._1.sorted
    fallback._2.sorted shouldBe raw._2.sorted
  }

  it("reads each copy-on-write image once when netting a skipped log-mode UPDATE") {
    val src = "scr_log_net"
    val mv  = "scr_log_net_mv"
    sql(
      s"CREATE TABLE $src (id BIGINT, v DOUBLE) USING DELTA TBLPROPERTIES (" +
        "'delta.enableChangeDataFeed'='false','delta.enableDeletionVectors'='false')"
    )
    sql(s"INSERT INTO $src SELECT /*+ COALESCE(1) */ id DIV 2, CAST(id DIV 2 AS DOUBLE) FROM range(4096)")
    sql(
      s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS " +
        s"SELECT id, v FROM $src WITH ('changeFeedMode'='log','skipChangeCommits'='true')"
    ).collect()
    val log = DeltaTableVersion.deltaLogOption(spark, src).get
    val old = log.update()
    sql(s"UPDATE $src SET v = CAST('-0.0' AS DOUBLE) WHERE id = 0")
    val plan = DeltaSourceChanges.plan(
      log,
      old.metadata.id,
      old.version,
      log.update().version,
      "log",
      skip = true,
      managed = false
    )
    plan.prepareSkipped(spark) { files =>
      files should have size 1
      val (plus, minus) = files.head
      val net           = SkippedCompensation.net(plus, minus)
      val result = net
        .collect()
        .toVector
        .map(r => (r.getLong(0), java.lang.Double.doubleToRawLongBits(r.getDouble(1)), r.getInt(2)))
      result.sorted shouldBe (Vector.fill(2)((0L, 0L, 1)) ++ Vector.fill(2)((0L, Long.MinValue, -1))).sorted
      def scans(p: SparkPlan): Long = p match {
        case a: AdaptiveSparkPlanExec => scans(a.executedPlan)
        case q: QueryStageExec        => scans(q.plan)
        case f: FileSourceScanExec    => f.metrics("numOutputRows").value
        case other                    => other.children.map(scans).sum
      }
      scans(net.queryExecution.executedPlan) shouldBe 8192L
    }
    sql(s"INSERT INTO $src VALUES (0, 0.0D)")
    refreshMv(mv)
    assertMvCorrect(
      mv,
      "SELECT id DIV 2 AS id, CAST(id DIV 2 AS DOUBLE) AS v FROM range(4096) UNION ALL SELECT 0L, 0.0D"
    )
    val replay = verify(mv)
    withClue(replay.toString) { outcome(replay) shouldBe (("PASS", null)) }
  }
}
