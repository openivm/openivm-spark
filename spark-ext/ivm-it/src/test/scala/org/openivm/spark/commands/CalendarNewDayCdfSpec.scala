package org.openivm.spark.commands

import java.time.Instant
import java.util.concurrent.atomic.AtomicLong

import org.apache.hadoop.fs.Path
import org.apache.spark.OpenIvmCostCountBus
import org.apache.spark.scheduler.{SparkListener, SparkListenerTaskEnd}
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.actions.AddFile
import org.openivm.spark.common.{FeatureGate, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class CalendarNewDayCdfSpec extends IvmParitySpecBase("calendar-new-day") with CdfMode {
  override protected def extraSparkConf: Map[String, String] =
    Map(
      "spark.sql.session.timeZone"                                  -> "UTC",
      FeatureGate.ProfileRefreshKey                                 -> "true",
      "spark.databricks.delta.replaceWhere.constraintCheck.enabled" -> "true"
    )

  it("expires whole ranking partitions, keeps skipped rows and repairs existing days by key") {
    val src    = "cnd_events"
    val ledger = "cnd_ledger"
    val mv     = "cnd_latest"
    val log    = "WITH ('changeFeedMode'='log','skipChangeCommits'='true')"
    def at[A](day: Int)(f: => A): A =
      EvaluationClock.withFixedClock(Instant.parse(f"2026-03-$day%02dT00:00:00Z"))(f)
    def query(from: String, day: String): String =
      s"""SELECT d AS batch, k, id, rank() OVER (PARTITION BY d, k ORDER BY id) AS r
         |FROM $from WHERE d >= date_sub($day,1)""".stripMargin
    Seq(src, ledger).foreach { t =>
      sql(s"CREATE TABLE $t(d DATE,k INT,id INT) USING DELTA")
      sql(s"INSERT INTO $t VALUES (DATE '2026-03-01',1,1),(DATE '2026-03-02',NULL,2)")
    }
    at(2)(
      sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS ${query(s"$src $log", "current_date()")}")
        .collect()
    )
    val start = mvDataVersion(mv)
    Seq(src, ledger).foreach(t => sql(s"INSERT INTO $t VALUES (DATE '2026-03-03',NULL,3),(DATE '2026-03-03',NULL,3)"))
    at(3)(refreshMv(mv))
    assertMvCorrect(mv, query(ledger, "DATE '2026-03-03'"))
    val steps = RefreshProfileCatalog.scanAll(spark).filter(_.viewName.endsWith(mv)).map(_.stepName)
    steps should contain("calendar_window_new_day")
    val feed = spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", start + 1)
      .load(mvDataLocation(mv))
      .selectExpr("id", "_change_type")
    val expected = sql("SELECT * FROM VALUES (1,'delete'),(3,'insert'),(3,'insert') AS d(id,op)")
    feed.exceptAll(expected).count() shouldBe 0L
    expected.exceptAll(feed).count() shouldBe 0L
    sql(s"DELETE FROM $src WHERE id=3")
    Seq(src, ledger).foreach(t => sql(s"INSERT INTO $t VALUES (DATE '2026-03-03',NULL,1)"))
    at(4)(refreshMv(mv))
    assertMvCorrect(mv, query(ledger, "DATE '2026-03-04'"))
    RefreshProfileCatalog
      .scanAll(spark)
      .count(r => r.viewName.endsWith(mv) && r.stepName == "calendar_window_new_day") shouldBe 1
  }

  it("bins an unestimated new day without fanning out small output files") {
    val src = "cnd_fanout_source"
    val mv  = "cnd_fanout_rank"
    val log = "WITH ('changeFeedMode'='log','skipChangeCommits'='true')"
    def at[A](day: Int)(f: => A): A =
      EvaluationClock.withFixedClock(Instant.parse(f"2026-03-$day%02dT00:00:00Z"))(f)
    def query(input: String, day: String): String =
      s"SELECT d, k, payload, rank() OVER (PARTITION BY d, k ORDER BY payload) AS r " +
        s"FROM $input WHERE d >= date_sub($day, 1)"
    val options = Map(
      RefreshCostGuard.RatioKey                        -> "0.001",
      "spark.sql.shuffle.partitions"                   -> "12",
      "spark.sql.adaptive.coalescePartitions.enabled"  -> "false",
      "spark.databricks.delta.autoCompact.maxFileSize" -> "1048576",
      "spark.databricks.delta.autoCompact.enabled"     -> "false"
    )
    MvCommandHelper.withSessionConf(spark, options) {
      sql(s"CREATE TABLE $src(d DATE, k BIGINT, payload STRING) USING DELTA")
      sql(
        s"INSERT INTO $src SELECT date_add(DATE '2026-03-01', CAST(id % 2 AS INT)), id % 1000, " +
          "sha2(CAST(id AS STRING), 256) FROM range(160000)"
      )
      at(2) {
        sql(
          s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS ${query(s"$src $log", "current_date()")}"
        )
      }
      val location = mvDataLocation(mv)
      val before   = mvDataVersion(mv)
      sql(s"INSERT INTO $src SELECT DATE '2026-03-03', IF(id=0,NULL,id % 200), CAST(id AS STRING) FROM range(1200)")
      val tasks = new AtomicLong()
      val listener = new SparkListener {
        override def onTaskEnd(end: SparkListenerTaskEnd): Unit = { tasks.incrementAndGet(); () }
      }
      val sc = spark.sparkContext
      OpenIvmCostCountBus.drain(sc)
      sc.addSparkListener(listener)
      try {
        at(3)(refreshMv(mv))
        OpenIvmCostCountBus.drain(sc)
      } finally sc.removeSparkListener(listener)
      // The DISTINCT day probe alone used all 12 shuffle partitions (92-93 tasks overall).
      tasks.get() should be < 90L
      val after = mvDataVersion(mv)
      after shouldBe before + 1L
      def visible(rows: DataFrame) = rows.select("d", "k", "payload", "r")
      def same(left: DataFrame, right: DataFrame): Unit = {
        left.exceptAll(right).count() shouldBe 0L
        right.exceptAll(left).count() shouldBe 0L
      }
      sql(s"CREATE TABLE cnd_fanout_full USING DELTA AS ${query(src, "DATE '2026-03-03'")}")
      val expected = visible(spark.table("cnd_fanout_full"))
      val current  = spark.read.format("delta").load(location)
      val previous = spark.read.format("delta").option("versionAsOf", before).load(location)
      val feed =
        spark.read.format("delta").option("readChangeFeed", "true").option("startingVersion", after).load(location)
      same(visible(current), expected)
      same(visible(feed.where("_change_type = 'delete'")), visible(previous).exceptAll(expected))
      same(visible(feed.where("_change_type = 'insert'")), expected.exceptAll(visible(previous)))
      RefreshProfileCatalog.scanAll(spark).filter(_.viewName.endsWith(mv)).map(_.stepName) should contain(
        "calendar_window_new_day"
      )
      val actions = DeltaLog.forTable(spark, new Path(location)).getChanges(after, failOnDataLoss = true).next()._2
      val files   = actions.collect { case file: AddFile if file.deletionVector == null => file }
      files.size shouldBe 1
      actions.collect {
        case f: AddFile if f.deletionVector != null => f.deletionVector.cardinality
      }.sum shouldBe 80000L
    }
  }

  private def textQuery(input: String, day: String) =
    s"""SELECT k,v,CAST(d AS INT) AS day_key FROM (
         | SELECT *,ROW_NUMBER() OVER (PARTITION BY k,d ORDER BY v DESC,STRUCT(*)) AS rn
         | FROM $input WHERE d >= DATE_FORMAT(DATE_SUB($day,1),'yyyyMMdd')) q WHERE rn=1""".stripMargin

  it("expires string days through an integer key only on a lossless accepted domain") {
    def at[A](day: Int)(f: => A): A =
      EvaluationClock.withFixedClock(Instant.parse(f"2026-03-$day%02dT00:00:00Z"))(f)
    MvCommandHelper.withSessionConf(
      spark,
      Map("spark.sql.shuffle.partitions" -> "12", "spark.sql.adaptive.coalescePartitions.enabled" -> "false")
    ) {
      val src = "cnd_text_source"
      val mv  = "cnd_text_winners"
      sql(s"CREATE TABLE $src(d STRING,k BIGINT,v BIGINT) USING DELTA PARTITIONED BY (d)")
      sql(s"INSERT INTO $src SELECT IF(id%2=0,'20260301','20260302'),id%101,id FROM range(4000)")
      val input = s"$src WITH ('changeFeedMode'='log','skipChangeCommits'='true')"
      at(2) {
        sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS ${textQuery(input, "current_date()")}")
      }
      val location = mvDataLocation(mv)
      val before   = mvDataVersion(mv)
      sql(s"INSERT INTO $src VALUES ('20260303',1,4001),('20260303',1,4002)")
      val tasks = new AtomicLong()
      val listener = new SparkListener {
        override def onTaskEnd(end: SparkListenerTaskEnd): Unit = { tasks.incrementAndGet(); () }
      }
      val sc = spark.sparkContext
      OpenIvmCostCountBus.drain(sc)
      sc.addSparkListener(listener)
      try {
        at(3)(refreshMv(mv))
        OpenIvmCostCountBus.drain(sc)
      } finally sc.removeSparkListener(listener)
      RefreshProfileCatalog.scanAll(spark).filter(_.viewName.endsWith(mv)).map(_.stepName) should contain(
        "calendar_partition_proof"
      )
      tasks.get() should be < 80L
      assertMvCorrect(mv, textQuery(src, "DATE '2026-03-03'"))
      val feed = spark.read
        .format("delta")
        .option("readChangeFeed", "true")
        .option("startingVersion", before + 1)
        .load(location)
        .select("k", "v", "day_key", "_change_type")
      val expected = sql(
        s"SELECT k,v,day_key,'delete' FROM delta.`$location` VERSION AS OF $before WHERE day_key=20260301 UNION ALL SELECT 1L,4002L,20260303,'insert'"
      )
      feed.exceptAll(expected).count() shouldBe 0L
      expected.exceptAll(feed).count() shouldBe 0L
      def fast = RefreshProfileCatalog
        .scanAll(spark)
        .count(r => r.viewName.endsWith(mv) && r.stepName == "calendar_window_new_day")
      fast shouldBe 1
      // Distinct source partitions can share an integer key. They must keep separate winners.
      sql(s"INSERT INTO $src VALUES ('20260304',1,4003),('20260304 ',1,4004)")
      at(4)(refreshMv(mv))
      fast shouldBe 1
      RefreshProfileCatalog
        .scanAll(spark)
        .exists(r => r.viewName.endsWith(mv) && r.stepName == CalendarRanking.Reason) shouldBe true
      assertMvCorrect(mv, textQuery(src, "DATE '2026-03-04'"))
    }
  }

  it("keeps an earlier winner when its day has another file or a skipped deletion") {
    val src   = "cnd_prior_input"
    val mv    = "cnd_prior_winner"
    val input = s"$src WITH ('changeFeedMode'='log','skipChangeCommits'='true')"
    def at[A](day: Int)(f: => A): A =
      EvaluationClock.withFixedClock(Instant.parse(f"2026-03-$day%02dT00:00:00Z"))(f)
    sql(s"CREATE TABLE $src(d STRING,k BIGINT,v BIGINT) USING DELTA PARTITIONED BY (d)")
    sql(s"INSERT INTO $src VALUES ('20260301',0,1),('20260303',1,20),('20260304',2,30)")
    at(2) {
      sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS ${textQuery(input, "current_date()")}")
    }
    sql(s"INSERT INTO $src VALUES ('20260303',1,10)")
    at(3)(refreshMv(mv))
    val expected = "SELECT * FROM VALUES (1L,20L,20260303),(2L,30L,20260304) AS t(k,v,day_key)"
    assertMvCorrect(mv, expected)
    sql(s"DELETE FROM $src WHERE d='20260304'")
    sql(s"INSERT INTO $src VALUES ('20260304',2,5)")
    at(4)(refreshMv(mv))
    assertMvCorrect(mv, expected)
    val steps = RefreshProfileCatalog.scanAll(spark).filter(_.viewName.endsWith(mv)).map(_.stepName)
    steps should not contain "calendar_partition_proof"
    steps should not contain "calendar_window_new_day"
  }

  Seq("nondigit" -> "'2026030x'", "length" -> "'202603012'", "null" -> "NULL").foreach { case (label, invalid) =>
    it(s"repairs by key when the accepted string day domain contains $label") {
      MvCommandHelper.withSessionConf(spark, Map("spark.sql.ansi.enabled" -> "false")) {
        val src = s"cnd_${label}_input"
        val mv  = s"cnd_${label}_view"
        sql(s"CREATE TABLE $src(d STRING,k BIGINT,v BIGINT) USING DELTA PARTITIONED BY (d)")
        sql(s"INSERT INTO $src VALUES ('20260301',1,1),('20260302',2,2),($invalid,3,3)")
        val input = s"$src WITH ('changeFeedMode'='log','skipChangeCommits'='true')"
        EvaluationClock.withFixedClock(Instant.parse("2026-03-02T00:00:00Z")) {
          sql(
            s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS ${textQuery(input, "current_date()")}"
          )
        }
        sql(s"INSERT INTO $src VALUES ('20260303',1,4)")
        EvaluationClock.withFixedClock(Instant.parse("2026-03-03T00:00:00Z")) { refreshMv(mv) }
        val steps = RefreshProfileCatalog.scanAll(spark).filter(_.viewName.endsWith(mv)).map(_.stepName)
        steps should contain(CalendarRanking.Reason)
        steps should not contain "calendar_window_new_day"
        assertMvCorrect(mv, textQuery(src, "DATE '2026-03-03'"))
      }
    }
  }

  it("bounds small non-vector expiry shuffles and retires date files without copying survivors") {
    def at[A](day: Int)(f: => A): A =
      EvaluationClock.withFixedClock(Instant.parse(f"2026-03-$day%02dT00:00:00Z"))(f)
    val options = Map(
      "spark.openivm.delta.enableDeletionVectors"     -> "false",
      "spark.databricks.delta.stats.collect"          -> "true",
      "spark.sql.shuffle.partitions"                  -> "48",
      "spark.sql.adaptive.coalescePartitions.enabled" -> "false"
    )
    restartSpark(extraSparkConf ++ options ++ Map(FeatureGate.StateSyncAsyncEnabledKey -> "false"))
    try {
      Seq("mixed", "dated").foreach { layout =>
        val src = s"cnd_${layout}_source"
        val mv  = s"cnd_${layout}_rank"
        def query(from: String, day: String) =
          s"SELECT d,id,rank() OVER (PARTITION BY d ORDER BY id) AS r FROM $from WHERE d >= date_sub($day,1)"
        val clause = if (layout == "dated") "USING DELTA PARTITIONED BY (d)" else ""
        val input  = s"$src WITH ('changeFeedMode'='log','skipChangeCommits'='true')"
        val create =
          s"CREATE MATERIALIZED VIEW IF NOT EXISTS $mv $clause REFRESH POLICY INCREMENTAL STRICT AS ${query(input, "current_date()")}"
        sql(
          s"CREATE TABLE $src USING DELTA AS SELECT date_add(DATE '2026-03-01', CAST(id % 2 AS INT)) AS d,id FROM range(4000)"
        )
        at(2) { spark.sql(create).collect() }
        val location = mvDataLocation(mv)
        val log      = DeltaLog.forTable(spark, new Path(location))
        val before   = log.update()
        org.apache.spark.sql.delta.commands.DeletionVectorUtils.deletionVectorsWritable(before) shouldBe false
        sql(s"INSERT INTO $src VALUES (DATE '2026-03-03',4001)")
        val tasks = new AtomicLong()
        val listener = new SparkListener {
          override def onTaskEnd(end: SparkListenerTaskEnd): Unit = { tasks.incrementAndGet(); () }
        }
        val sc = spark.sparkContext
        OpenIvmCostCountBus.drain(sc)
        sc.addSparkListener(listener)
        try
          at(3) {
            spark.sql(create).collect()
            OpenIvmCostCountBus.drain(sc)
            tasks.get() shouldBe 0L
            refreshMv(mv)
            OpenIvmCostCountBus.drain(sc)
            tasks.get() should be < 48L
          }
        finally sc.removeSparkListener(listener)
        val after = log.update()
        after.version shouldBe before.version + 1
        if (layout == "dated") {
          val files = log.getChanges(after.version).next()._2.collect { case file: AddFile => file }
          files.map(_.numPhysicalRecords) shouldBe Seq(Some(1L))
        }
        assertMvCorrect(mv, query(src, "DATE '2026-03-03'"))
        val feed = spark.read
          .format("delta")
          .option("readChangeFeed", "true")
          .option("startingVersion", after.version)
          .load(location)
          .select("id", "_change_type")
        val expected = sql("SELECT id,'delete' FROM range(0,4000,2) UNION ALL SELECT 4001L,'insert'")
        feed.exceptAll(expected).count() shouldBe 0L
        expected.exceptAll(feed).count() shouldBe 0L
      }
    } finally restartSpark(extraSparkConf)
  }
}
