package org.openivm.spark.commands

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.delta.commands.MergeIntoCommand
import org.apache.spark.sql.execution.{QueryExecution, SparkPlan}
import org.apache.spark.sql.execution.command.ExecutedCommandExec
import org.apache.spark.sql.util.QueryExecutionListener
import org.openivm.spark.common.{FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.util.concurrent.{LinkedBlockingQueue, TimeUnit}

class AppendStatePartitionSpec extends IvmParitySpecBase("append-state-partition") with CdfMode {
  override protected def sparkMaster: String = "local[2]"
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey                             -> "true",
    FeatureGate.StateSyncAsyncEnabledKey                      -> "false",
    FeatureGate.DeltaAutoCompactKey                           -> "false",
    "spark.databricks.delta.history.metricsEnabled"           -> "true",
    "spark.databricks.delta.merge.deletionVectors.persistent" -> "true",
    "spark.sql.session.timeZone"                              -> "UTC"
  )

  private val json    = new ObjectMapper()
  private val hash    = "d1f3b5a7c9e1f3a5b7d9f1a3c5e7b9d1"
  private val options = "WITH ('changeFeedMode'='log','skipChangeCommits'='true')"

  private def query(prefix: String, tagged: Boolean, rightPartition: Boolean = false): String = {
    val reads  = if (tagged) options else ""
    val region = if (rightPartition) "COALESCE(a.value, b.winner.r)" else "b.winner.r"
    s"""WITH base AS (
       |  SELECT k, MAX_BY(NAMED_STRUCT('at', at, 'r', r, 'live', live), STRUCT(seq, *)) AS winner
       |  FROM ${prefix}_base $reads GROUP BY k
       |), attrs AS (
       |  SELECT k, MAX_BY(value, STRUCT(seq, *)) AS value FROM ${prefix}_attrs $reads GROUP BY k
       |)
       |SELECT b.k, YEAR(b.winner.at) * 100 + MONTH(b.winner.at) AS ym,
       |  CAST(b.winner.at AS DATE) AS d, $region AS r, a.value
       |FROM base b LEFT JOIN attrs a ON b.k <=> a.k WHERE b.winner.live""".stripMargin
  }

  private def refresh(prefix: String): Map[String, Long] = {
    val target = new Path(mvDataLocation(s"${prefix}_mv"))
    val scans  = new LinkedBlockingQueue[Map[String, Long]]()
    val listener = new QueryExecutionListener {
      override def onFailure(name: String, qe: QueryExecution, error: Exception): Unit = ()
      override def onSuccess(name: String, qe: QueryExecution, durationNs: Long): Unit = {
        def visit(plan: SparkPlan): Unit = {
          plan match {
            case command: ExecutedCommandExec =>
              command.cmd match {
                case merge: MergeIntoCommand if merge.targetFileIndex.path == target =>
                  scans.add(plan.metrics.map { case (key, value) => key -> value.value })
                case _ => ()
              }
            case _ => ()
          }
          plan.children.foreach(visit)
          plan.innerChildren.collect { case child: SparkPlan => child }.foreach(visit)
        }
        visit(qe.executedPlan)
      }
    }
    spark.listenerManager.register(listener)
    try {
      val receipt  = sql(s"REFRESH MATERIALIZED VIEW ${prefix}_mv EXPECT QUERY HASH '$hash' IF EXISTS").head()
      val evidence = json.readTree(RefreshEvidence.evidence(spark, s"${prefix}_mv", receipt.getString(4)))
      evidence.path("append_state").path("shape").asText() shouldBe "summarized"
      val metrics = scans.poll(10, TimeUnit.SECONDS)
      assert(metrics != null, s"No MERGE metrics for $target")
      metrics
    } finally spark.listenerManager.unregister(listener)
  }

  private def seed(prefix: String, rightPartition: Boolean = false): Unit = {
    sql(s"CREATE TABLE ${prefix}_base (k STRING, at TIMESTAMP, r STRING, seq BIGINT, live BOOLEAN) USING DELTA")
    sql(s"CREATE TABLE ${prefix}_attrs (k STRING, seq BIGINT, value STRING) USING DELTA")
    sql(
      s"INSERT INTO ${prefix}_base SELECT IF(id = 0, NULL, concat('k', id)), " +
        "IF(id < 10, NULL, CAST(date_add(DATE '2026-01-01', CAST(id DIV 10 AS INT)) AS TIMESTAMP)), " +
        "IF(id < 10, NULL, concat('r', CAST(id DIV 10 % 3 AS STRING))), 0, true FROM range(960)"
    ).collect()
    sql(
      s"INSERT INTO ${prefix}_attrs SELECT IF(id = 0, NULL, concat('k', id)), 0, 'original' FROM range(960)"
    ).collect()
    sql(
      s"CREATE MATERIALIZED VIEW ${prefix}_mv USING DELTA " +
        s"""TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash', """ +
        """'openivm.contract.notNullColumns'='["value"]', 'delta.enableDeletionVectors'='true') """ +
        s"PARTITIONED BY (ym, d, r) REFRESH POLICY INCREMENTAL STRICT " +
        s"AS ${query(prefix, tagged = true, rightPartition = rightPartition)}"
    ).collect()
    sql(s"INSERT INTO ${prefix}_attrs VALUES ('k950', 1, 'warm')").collect()
    refresh(prefix)("numTargetFilesAfterSkipping") should be >= 96L
  }

  private def moved(prefix: String, key: String, date: String, sequence: Int = 1): Unit =
    sql(
      s"INSERT INTO ${prefix}_base VALUES ($key, TIMESTAMP '$date', 'moved', $sequence, true)"
    ).collect()

  private def check(prefix: String, rightPartition: Boolean = false): Unit =
    assertMvCorrect(s"${prefix}_mv", query(prefix, tagged = false, rightPartition = rightPartition))

  it("prunes old and new winner partitions, including NULLs, removed owners and right-only updates") {
    val prefix = "apsp_move"
    seed(prefix)
    moved(prefix, "'k11'", "2027-01-01 00:00:00")
    moved(prefix, "NULL", "2027-01-02 00:00:00")
    sql(
      s"INSERT INTO ${prefix}_base VALUES " +
        "('k21', NULL, NULL, 1, true), ('k31', TIMESTAMP '2027-01-03 00:00:00', 'removed', 1, false)"
    ).collect()
    sql(s"INSERT INTO ${prefix}_attrs VALUES ('k51', 1, 'right-only')").collect()
    val metrics = refresh(prefix)
    withClue(metrics) {
      metrics("numTargetFilesBeforeSkipping") should be >= 96L
      metrics("numTargetFilesAfterSkipping") should be <= 6L
      metrics("numTargetRowsCopied") shouldBe 0L
    }
    check(prefix)
  }

  it("uses the accepted old cut after a failed write left newer whole or delta summaries") {
    Seq(false, true).foreach { deltas =>
      val prefix = s"apsp_retry_$deltas"
      spark.conf.set(FeatureGate.MaintainedDeltasEnabledKey, deltas.toString)
      try {
        seed(prefix)
        val previous = mvDataVersion(s"${prefix}_mv")
        moved(prefix, "'k11'", "2027-02-01 00:00:00")
        sql(s"INSERT INTO ${prefix}_attrs VALUES ('k11', 2, NULL)").collect()
        intercept[Exception](refresh(prefix)).getMessage should include("DELTA_NOT_NULL_CONSTRAINT_VIOLATED")
        mvDataVersion(s"${prefix}_mv") shouldBe previous
        if (deltas) {
          val meta = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(s"${prefix}_mv")).get
          val root = MaintainedReads.rootOf(spark, meta.location)
          val fs   = root.getFileSystem(spark.sessionState.newHadoopConf())
          val layers = fs.listStatus(root).toSeq.filter(_.isDirectory).flatMap { folder =>
            fs.listStatus(folder.getPath).filter(_.getPath.getName.startsWith("d"))
          }
          layers should not be empty
        }
        moved(prefix, "'k11'", "2027-03-01 00:00:00", sequence = 2)
        sql(s"INSERT INTO ${prefix}_attrs VALUES ('k11', 3, 'recovered')").collect()
        refresh(prefix)("numTargetFilesAfterSkipping") should be <= 2L
        check(prefix)
      } finally spark.conf.unset(FeatureGate.MaintainedDeltasEnabledKey)
    }
  }

  it("keeps an unbounded incremental repair when the old summaries are unavailable") {
    val prefix = "apsp_missing"
    seed(prefix)
    val meta = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(s"${prefix}_mv")).get
    val root = MaintainedReads.rootOf(spark, meta.location)
    root.getFileSystem(spark.sessionState.newHadoopConf()).delete(root, true) shouldBe true
    moved(prefix, "'k11'", "2027-04-01 00:00:00")
    refresh(prefix)("numTargetFilesAfterSkipping") should be >= 96L
    check(prefix)
    moved(prefix, "'k11'", "2027-05-01 00:00:00", sequence = 2)
    refresh(prefix)("numTargetFilesAfterSkipping") should be <= 2L
    check(prefix)
  }

  it("does not infer left-side partitions for columns that also depend on a nullable joined summary") {
    val prefix = "apsp_joined"
    seed(prefix, rightPartition = true)
    sql(s"INSERT INTO ${prefix}_attrs VALUES ('k11', 2, 'another-region')").collect()
    refresh(prefix)("numTargetFilesAfterSkipping") should be >= 96L
    check(prefix, rightPartition = true)
  }
}
