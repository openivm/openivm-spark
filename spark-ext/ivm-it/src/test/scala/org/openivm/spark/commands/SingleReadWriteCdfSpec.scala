package org.openivm.spark.commands

import org.apache.spark.{OpenIvmCostCountBus, TaskContext}
import org.apache.spark.scheduler.{SparkListener, SparkListenerTaskEnd}
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.functions.lit
import org.openivm.spark.analyzer.DeltaWriteTransactions
import org.openivm.spark.common.{FeatureGate, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.util.concurrent.atomic.AtomicLong

/** A refresh reads the rows a large view stores once, however few or many of them it replaces. */
class SingleReadWriteCdfSpec extends IvmParitySpecBase("single-read-write") with CdfMode {
  override protected def extraSparkConf: Map[String, String] =
    Map(
      FeatureGate.ProfileRefreshKey                                         -> "true",
      FeatureGate.StateSyncAsyncEnabledKey                                  -> "false",
      FeatureGate.RepairLimitMinMsKey                                       -> "1",
      "spark.databricks.delta.optimize.zorder.checkStatsCollection.enabled" -> "false"
    )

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
    val among = Some("v.d >= DATE'2026-01-01'")
    rowsRead(WindowActiveKeys.replaceKeys("srw_keys", keys, fresh, among = among)) should be < 2L * rows
    log.update().version shouldBe version + 1L
    val after = UnionRepairKeys.restrict(before, keys, exclude = true).unionByName(fresh)
    same(spark.read.format("delta").load(path), after)
    feeds(path, version, before, after)

    // A change that removes a row the table does not hold applies, as a MERGE applies it.
    val held    = spark.createDataFrame(java.util.Arrays.asList(after.where("k = 42").head()), after.schema)
    val missing = held.withColumn("s5", lit("missing"))
    val net =
      held.unionByName(missing).withColumn(DistinctPresence.SignColumn, lit(-1L).cast("decimal(38,0)"))
    NetProjection.write(net, "srw_keys", path, version + 1L)((_, _) => None)
    log.update().version shouldBe version + 2L
    same(spark.read.format("delta").load(path), after.exceptAll(held))
  }

  it(
    "replaces whole rows although each stage that reads the changes rounds another row's sum, as after a lost executor"
  ) {
    val session = spark
    import session.implicits._
    val texts = (1 to 5).map(i => s"md5(concat('$i-', k)) AS s$i")
    sql(
      "CREATE TABLE srw_sums (k BIGINT, x DOUBLE, s1 STRING, s2 STRING, s3 STRING, s4 STRING, s5 STRING) USING DELTA " +
        "TBLPROPERTIES ('delta.enableDeletionVectors' = 'true')"
    )
    spark.range(200000L).selectExpr("id AS k", "0.3D AS x").selectExpr("*" +: texts: _*).write.insertInto("srw_sums")
    val path   = spark.sql("DESCRIBE DETAIL srw_sums").head().getAs[String]("location")
    val before = spark.read.format("delta").option("versionAsOf", 1L).load(path)
    DeltaLog.forTable(spark, path).update().sizeInBytes should be > 16L * 1024 * 1024
    val changed = spark
      .range(0L, 1L, 1L, 1)
      .mapPartitions(rows => rows.map(_ => TaskContext.get().stageId() % 1000L))
      .toDF("k")
      .selectExpr("k", "explode(array(0.3D, 0.1D + 0.2D)) AS x")
      .selectExpr("*" +: texts: _*)
      .selectExpr("*", "IF(x = 0.3D, 0L, 1L) AS openivm_diff_new_rows", "IF(x = 0.3D, 1L, 0L) AS openivm_diff_old_rows")
    RecomputeDiff.write(spark, path, changed, before.schema) shouldBe (1L -> 1L)
    same(spark.read.format("delta").load(path).drop("x"), before.drop("x"))
    spark.read.format("delta").load(path).where("x <> 0.3D").count() shouldBe 1L
  }

  it("repeats a write whose table OPTIMIZE rewrites while the rows to replace are located") {
    val hash  = "0123456789abcdef0123456789abcdef"
    val texts = (1 to 4).map(i => s"s$i")
    sql(s"CREATE TABLE srw_facts (id BIGINT, account BIGINT, ${texts.map(_ + " STRING").mkString(", ")}) USING DELTA")
    sql("CREATE TABLE srw_names (id BIGINT, name STRING) USING DELTA")
    sql(
      s"INSERT INTO srw_facts SELECT id, id % 1000, ${texts.map(t => s"md5(concat('$t', id))").mkString(", ")} " +
        "FROM range(250000)"
    )
    sql("INSERT INTO srw_names SELECT id, concat('n', id) FROM range(1000)")
    sql("CREATE TABLE srw_members (id BIGINT, label STRING) USING DELTA")
    sql("INSERT INTO srw_members SELECT id, md5(CAST(id AS STRING)) FROM range(1100000)")
    val columns = s"f.id, ${texts.map("f." + _).mkString(", ")}, n.name"
    val views = Seq(
      "srw_compared" ->
        s"""WITH named AS (SELECT DISTINCT CAST(id AS BIGINT) AS id, LOWER(TRIM(name)) AS name FROM srw_names)
           |SELECT $columns FROM named n INNER JOIN srw_facts f ON n.id = f.account""".stripMargin,
      // One group of more rows than a refresh compares by position, so it replaces the group by its key.
      "srw_keyed" ->
        """SELECT id, label, a, b, COUNT(*) OVER (PARTITION BY a, b) AS n FROM (
          |  SELECT id, label, CASE WHEN id < -9 THEN 1 ELSE 0 END AS a, CASE WHEN label = '' THEN 1 ELSE 0 END AS b
          |  FROM srw_members
          |) AS g""".stripMargin
    )
    views.foreach { case (view, body) =>
      sql(
        s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
          s"REFRESH POLICY INCREMENTAL STRICT AS $body"
      )
      DeltaLog.forTable(spark, mvDataLocation(view)).update().sizeInBytes should be > 16L * 1024 * 1024
    }
    sql("UPDATE srw_facts SET s1 = 'changed' WHERE id BETWEEN 100 AND 40000")
    sql("UPDATE srw_names SET name = 'renamed' WHERE id < 50")
    sql("INSERT INTO srw_members VALUES (-1, 'new')")
    views.foreach { case (view, body) =>
      val path      = DeltaLog.forTable(spark, mvDataLocation(view)).dataPath
      val known     = RefreshProfileCatalog.scanAll(spark).map(_.refreshId).toSet
      var optimized = false
      // Otherwise the cost of its repair would end it, and the view be computed.
      if (view == "srw_keyed") spark.conf.set(FeatureGate.RepairLimitMinMsKey, Long.MaxValue.toString)
      DeltaWriteTransactions.preparing { txn =>
        if (!optimized && txn.deltaLog.dataPath == path) {
          optimized = true
          DeltaWriteTransactions.asAnotherWriter(spark.sql(s"OPTIMIZE delta.`$path` ZORDER BY (id)").collect())
        }
        txn
      }(sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").collect())
      assertMvCorrect(view, body)
      val steps = RefreshProfileCatalog.scanAll(spark).filterNot(s => known(s.refreshId))
      withClue(steps.map(s => s.stepName -> s.detail)) {
        optimized shouldBe true
        steps.count(_.stepName == "located_mixed_write") shouldBe 2
        steps.exists(_.stepName == "window_slice_merge") shouldBe view == "srw_keyed"
      }
      spark.conf.set(FeatureGate.RepairLimitMinMsKey, "1")
    }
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
