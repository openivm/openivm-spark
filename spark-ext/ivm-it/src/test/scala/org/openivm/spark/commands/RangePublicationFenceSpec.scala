package org.openivm.spark.commands

import java.time.Instant
import java.util.concurrent.{Callable, Executors, TimeUnit}

import scala.util.Try

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.delta.{DeltaLog, OptimisticTransaction, TransactionExecutionObserver}
import org.openivm.spark.analyzer.DeltaWriteTransactions
import org.openivm.spark.common.{CdfWatermarkCatalog, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class RangePublicationFenceSpec extends IvmParitySpecBase("range-publication-fence") with CdfMode {
  override protected def extraSparkConf: Map[String, String] =
    Map(
      "spark.sql.files.maxRecordsPerFile"                     -> "1",
      "spark.openivm.deltaInputs.skipChangeCommits.databases" -> "rpf_skip"
    )

  private val pool = Executors.newSingleThreadExecutor()

  override def afterAll(): Unit =
    try pool.shutdownNow()
    finally super.afterAll()

  private def at(day: Int): Instant = Instant.parse(f"2026-03-$day%02dT10:00:00Z")

  private def runCase(prefix: String, dense: Boolean, maintenance: Boolean, subscription: Boolean = false): Unit = {
    val segments = s"${prefix}_segments"
    val entries  = if (subscription) s"rpf_skip.${prefix}_entries" else s"${prefix}_entries"
    val view     = s"${prefix}_view"
    if (subscription) sql("CREATE DATABASE IF NOT EXISTS rpf_skip")
    sql(s"CREATE TABLE $segments (k STRING, a INT, b INT) USING DELTA")
    sql(s"CREATE TABLE $entries (k STRING) USING DELTA")
    sql(s"INSERT INTO $segments VALUES ('a',1,3),('b',1,3),('c',2,5)")
    sql(s"INSERT INTO $entries VALUES ('a'),('b'),('c')")
    val clock = if (dense) ", CURRENT_TIMESTAMP() AS as_of" else ""
    val body = s"""
      |WITH marks AS (
      |  SELECT k, a AS pos, 1 AS sign FROM $segments
      |  UNION ALL SELECT k, b + 1 AS pos, -1 AS sign FROM $segments
      |), totals AS (
      |  SELECT k, pos, SUM(sign) AS change FROM marks GROUP BY k, pos
      |), population AS (
      |  SELECT k, COUNT(*) AS n FROM $entries GROUP BY k
      |), running AS (
      |  SELECT t.k, t.pos, p.n, SUM(change) OVER (
      |    PARTITION BY t.k ORDER BY t.pos, p.n ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
      |  ) AS active
      |  FROM totals t LEFT JOIN population p ON t.k <=> p.k
      |)
      |SELECT pos, active$clock FROM running WHERE pos <= DAYOFMONTH(CURRENT_TIMESTAMP())
      |""".stripMargin
    EvaluationClock.withFixedClock(at(3)) {
      sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $body")
    }
    val id         = spark.sessionState.sqlParser.parseTableIdentifier(view)
    def meta       = MvCatalog.lookup(spark, id).get
    val initial    = meta
    val log        = DeltaLog.forTable(spark, new Path(initial.location))
    val before     = log.update()
    val cursors    = CdfWatermarkCatalog.getAll(spark, view, initial.sourceTables)
    val prior      = spark.read.format("delta").option("versionAsOf", before.version).load(initial.location)
    val extraClock = if (dense) ", TIMESTAMP '2026-03-03 10:00:00' AS as_of" else ""
    val sentinel   = s"SELECT 99 AS pos, CAST(99 AS BIGINT) AS active$extraClock"
    val external   = spark.newSession()
    var landed     = false
    val writer = new TransactionExecutionObserver {
      def startingTransaction(f: => OptimisticTransaction): OptimisticTransaction = f
      def preparingCommit[T](f: => T): T                                          = f
      def beginDoCommit(): Unit =
        if (!landed && OptimisticTransaction.getActive().exists(_.deltaLog.dataPath == log.dataPath)) {
          landed = true
          pool
            .submit(new Callable[Unit] {
              def call(): Unit = {
                SparkSession.setActiveSession(external)
                require(OptimisticTransaction.getActive().isEmpty)
                external.conf.set("spark.sql.files.maxRecordsPerFile", "0")
                if (maintenance) external.sql(s"OPTIMIZE delta.`${initial.location}`").collect()
                else external.sql(sentinel).write.format("delta").mode("append").save(initial.location)
              }
            })
            .get(120, TimeUnit.SECONDS)
        }
      def transactionCommitted(): Unit                = ()
      def transactionAborted(): Unit                  = ()
      def beginBackfill(): Unit                       = ()
      def beginPostCommit(): Unit                     = ()
      def createChild(): TransactionExecutionObserver = this
    }
    val result = Try {
      EvaluationClock.withFixedClock(at(4)) {
        TransactionExecutionObserver.withObserver(writer)(refreshMv(view))
      }
    }
    assert(landed)
    assert(result.isFailure, "a stale refresh must refuse before publishing")
    val after = log.update()
    assert(after.version == before.version + 1L, "refresh committed after the competing writer")
    assert(after.metadata == before.metadata && after.protocol == before.protocol)
    val expected = if (maintenance) prior else prior.unionByName(spark.sql(sentinel))
    val actual   = spark.read.format("delta").load(initial.location)
    assert(actual.exceptAll(expected).count() == 0L && expected.exceptAll(actual).count() == 0L)
    assert(meta.lastVersion == initial.lastVersion && meta.changeWatermarks == initial.changeWatermarks)
    assert(meta.properties.get(RangeAggregateState.Property) == initial.properties.get(RangeAggregateState.Property))
    assert(CdfWatermarkCatalog.getAll(spark, view, initial.sourceTables) == cursors)
    if (maintenance) {
      val actions = spark.read.json(log.logPath.toString + f"/${after.version}%020d.json")
      assert(actions.where("remove IS NOT NULL").count() > 0L)
      assert(actions.where("add.dataChange = true OR remove.dataChange = true").count() == 0L)
    }
    EvaluationClock.withFixedClock(at(4)) {
      if (!maintenance) {
        if (subscription) {
          assert(Try(refreshMv(view)).isFailure)
          assert(log.update().version == after.version && meta.lastVersion == initial.lastVersion)
          sql(s"DROP MATERIALIZED VIEW $view")
          sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $body")
        } else sql(s"ALTER MATERIALIZED VIEW $view SET REFRESH POLICY AUTO")
      }
      refreshMv(view)
    }
    assertMvCorrect(view, body.replace("CURRENT_TIMESTAMP()", s"TIMESTAMP '${at(4)}'"))
    assert(meta.lastVersion == DeltaLog.forTable(spark, new Path(meta.location)).update().version)
  }

  it("fences a sparse range append against a competing blind append") {
    runCase("rpf_sa", dense = false, maintenance = false)
  }
  it("fences a range overwrite against a competing blind append") {
    runCase("rpf_oa", dense = true, maintenance = false)
  }
  it("fences a sparse range append against OPTIMIZE and recovers") {
    runCase("rpf_sm", dense = false, maintenance = true)
  }
  it("fences a range overwrite against OPTIMIZE and recovers") {
    runCase("rpf_om", dense = true, maintenance = true)
  }
  it("fences a mixed-input subscription append against a competing blind append") {
    runCase("rpf_ssa", dense = false, maintenance = false, subscription = true)
  }
  it("fences a mixed-input subscription overwrite against a competing blind append") {
    runCase("rpf_soa", dense = true, maintenance = false, subscription = true)
  }
  it("fences a mixed-input subscription append against OPTIMIZE and recovers") {
    runCase("rpf_ssm", dense = false, maintenance = true, subscription = true)
  }
  it("fences a mixed-input subscription overwrite against OPTIMIZE and recovers") {
    runCase("rpf_som", dense = true, maintenance = true, subscription = true)
  }
  it("allows a fenced write to auto-compact its own committed target") {
    sql("CREATE TABLE rpf_ac (id BIGINT) USING DELTA")
    sql("INSERT INTO rpf_ac VALUES (1), (2), (3)")
    val location = spark.sessionState.catalog
      .getTableMetadata(spark.sessionState.sqlParser.parseTableIdentifier("rpf_ac"))
      .location
      .toString
    val log    = DeltaLog.forTable(spark, new Path(location))
    val before = log.update()
    MvCommandHelper.withSessionConf(
      spark,
      Map(
        "spark.databricks.delta.autoCompact.enabled"     -> "true",
        "spark.databricks.delta.autoCompact.minNumFiles" -> "1",
        "spark.databricks.delta.autoCompact.maxFileSize" -> "1048576",
        "spark.sql.files.maxRecordsPerFile"              -> "0"
      )
    ) {
      DeltaWriteTransactions.fenced(before) {
        spark.sql("SELECT CAST(4 AS BIGINT) AS id").write.format("delta").mode("append").save(location)
      }
    }
    val after = log.update()
    assert(after.version == before.version + 2L, "the fenced write suppressed its auto-compaction")
    assert(after.metadata == before.metadata && after.protocol == before.protocol)
    val actions = spark.read.json(log.logPath.toString + f"/${after.version}%020d.json")
    assert(actions.where("remove IS NOT NULL").count() > 0L)
    assert(actions.where("add.dataChange = true OR remove.dataChange = true").count() == 0L)
    val expected = spark.sql("SELECT CAST(id AS BIGINT) AS id FROM VALUES (1), (2), (3), (4) AS t(id)")
    val actual   = spark.read.format("delta").load(location)
    assert(actual.exceptAll(expected).count() == 0L && expected.exceptAll(actual).count() == 0L)
  }
}
