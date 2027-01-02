package org.openivm.spark.commands

import org.apache.spark.OpenIvmCostCountBus
import org.apache.spark.scheduler.{SparkListener, SparkListenerTaskEnd}
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{FeatureGate, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.util.concurrent.atomic.AtomicLong

/** A refresh reads the rows a large view stores once, however few or many of them it replaces. */
class SingleReadWriteCdfSpec extends IvmParitySpecBase("single-read-write") with CdfMode {
  override protected def extraSparkConf: Map[String, String] =
    Map(FeatureGate.ProfileRefreshKey -> "true", FeatureGate.RepairLimitMinMsKey -> "1")

  private def rowsRead(body: => Unit): Long = {
    val read = new AtomicLong()
    val listener = new SparkListener {
      override def onTaskEnd(end: SparkListenerTaskEnd): Unit =
        Option(end.taskMetrics).foreach(m => read.addAndGet(m.inputMetrics.recordsRead))
    }
    OpenIvmCostCountBus.drain(spark.sparkContext)
    spark.sparkContext.addSparkListener(listener)
    try {
      body
      OpenIvmCostCountBus.drain(spark.sparkContext)
      read.get()
    } finally spark.sparkContext.removeSparkListener(listener)
  }

  private def same(left: DataFrame, right: DataFrame): Unit = {
    left.exceptAll(right).count() shouldBe 0L
    right.exceptAll(left).count() shouldBe 0L
  }

  /** What the commits after `version` of the table at `path` changed is the difference of `before` and `after`. */
  private def feeds(path: String, version: Long, before: DataFrame, after: DataFrame): Unit = {
    val feed = spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", version + 1L)
      .load(path)
    def images(kind: String) = feed.where(s"_change_type = '$kind'").select(before.columns.toSeq.map(feed.col): _*)
    same(before.unionByName(images("insert")), after.unionByName(images("delete")))
  }

  it("replaces the rows of keys in one read, with NULL keys, duplicates and keys that no stored row has") {
    val rows  = 300000L
    val texts = (1 to 5).map(i => s"md5(concat('$i-', id)) AS s$i")
    sql(
      "CREATE TABLE srw_keys (k BIGINT, d DATE, s1 STRING, s2 STRING, s3 STRING, s4 STRING, s5 STRING) USING DELTA " +
        "TBLPROPERTIES ('delta.enableDeletionVectors' = 'true')"
    )
    spark
      .range(0L, rows, 1L, 4)
      .selectExpr(
        Seq("IF(id % 1000 = 7, NULL, id % 50000) AS k", "DATE'2026-01-01' + CAST(id % 3 AS INT) AS d") ++ texts: _*
      )
      .write
      .mode("append")
      .insertInto("srw_keys")
    val path = spark.sql("DESCRIBE DETAIL srw_keys").head().getAs[String]("location")
    val log  = DeltaLog.forTable(spark, path)
    log.update().sizeInBytes should be > 16L * 1024 * 1024
    val version = log.update().version
    val before  = spark.read.format("delta").option("versionAsOf", version).load(path)
    val keys = spark.sql(
      "SELECT CAST(k AS BIGINT) AS k, d FROM VALUES (NULL, DATE'2026-01-02'), (11, DATE'2026-01-03'), " +
        "(11, DATE'2026-01-03'), (12, DATE'2026-01-01'), (99999999, DATE'2026-01-01') t(k, d)"
    )
    val fresh = spark.sql(
      "SELECT CAST(k AS BIGINT) AS k, d, s AS s1, s AS s2, s AS s3, s AS s4, CAST(NULL AS STRING) AS s5 FROM VALUES " +
        "(NULL, DATE'2026-01-02', 'n'), (11, DATE'2026-01-03', 'x'), (11, DATE'2026-01-03', 'x'), " +
        "(99999999, DATE'2026-01-01', 'new') t(k, d, s)"
    )
    rowsRead(WindowActiveKeys.replaceKeys("srw_keys", keys, fresh)) should be < 2L * rows
    log.update().version shouldBe version + 1L
    val after = UnionRepairKeys.restrict(before, keys, exclude = true).unionByName(fresh)
    same(spark.read.format("delta").load(path), after)
    feeds(path, version, before, after)
  }

  it("computes a view once whose program would compute it to find the changes of a DISTINCT below a join") {
    sql("CREATE TABLE srw_grants (account INT, alias STRING, note STRING) USING DELTA")
    sql("CREATE TABLE srw_customers (customer INT, account BIGINT) USING DELTA")
    sql("INSERT INTO srw_grants SELECT id % 60, concat(' P', id % 25, ' '), concat('n', id) FROM range(600)")
    sql("INSERT INTO srw_customers SELECT id + 100, id FROM range(50)")
    val body =
      """WITH granted AS (
        |  SELECT DISTINCT CAST(account AS BIGINT) AS account, LOWER(TRIM(alias)) AS alias FROM srw_grants
        |  WHERE account IS NOT NULL AND alias IS NOT NULL
        |)
        |SELECT c.customer, g.alias FROM granted g INNER JOIN srw_customers c ON g.account = c.account""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW srw_access REFRESH POLICY INCREMENTAL STRICT AS $body")
    val changes = Seq(
      Seq("DELETE FROM srw_grants WHERE account = 7", "INSERT INTO srw_grants VALUES (8, 'new', 'x'), (8, 'NEW', 'y')"),
      Seq("UPDATE srw_customers SET customer = 999 WHERE account = 9"),
      Seq("UPDATE srw_grants SET note = 'other'")
    )
    changes.foreach { statements =>
      statements.foreach(sql)
      val version = mvDataVersion("srw_access")
      val before  = spark.read.format("delta").option("versionAsOf", version).load(mvDataLocation("srw_access"))
      val known   = RefreshProfileCatalog.scanAll(spark).map(_.refreshId).toSet
      refreshMv("srw_access")
      assertMvCorrect("srw_access", body)
      val steps = RefreshProfileCatalog.scanAll(spark).filterNot(s => known(s.refreshId))
      withClue(steps.map(s => s.stepName -> s.detail)) {
        steps.exists(_.stepName == "execute_refresh_sql_stmt") shouldBe false
        steps.count(_.stepName == "recompute_diff") shouldBe 1
      }
      if (mvDataVersion("srw_access") > version)
        feeds(mvDataLocation("srw_access"), version, before, spark.sql(body))
    }
  }
}
