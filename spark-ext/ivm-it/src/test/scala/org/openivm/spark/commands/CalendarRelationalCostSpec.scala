package org.openivm.spark.commands

import java.time.Instant
import java.util.concurrent.atomic.AtomicLong

import org.apache.hadoop.fs.Path
import org.apache.spark.OpenIvmCostCountBus
import org.apache.spark.scheduler.{SparkListener, SparkListenerTaskEnd}
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.delta.actions.AddFile
import org.openivm.spark.common.{
  CdfChangeBatch,
  ChangeWatermark,
  DeltaTableVersion,
  FeatureGate,
  MvCatalog,
  RefreshProfileCatalog
}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class CalendarRelationalCostSpec extends IvmParitySpecBase("calendar-relational-cost") with CdfMode {
  override protected def sparkMaster: String = "local[4]"
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.sql.session.timeZone"           -> "UTC",
    "spark.sql.shuffle.partitions"         -> "48",
    "spark.sql.autoBroadcastJoinThreshold" -> "25MB",
    FeatureGate.StateSyncAsyncEnabledKey   -> "false",
    FeatureGate.ProfileRefreshKey          -> "true"
  )

  private def shuffledRows(run: => Unit): Long = {
    val shuffle = new AtomicLong()
    val listener = new SparkListener {
      override def onTaskEnd(end: SparkListenerTaskEnd): Unit =
        Option(end.taskMetrics).foreach(m => shuffle.addAndGet(m.shuffleWriteMetrics.recordsWritten))
    }
    val sc = spark.sparkContext
    OpenIvmCostCountBus.drain(sc)
    sc.addSparkListener(listener)
    try {
      run
      OpenIvmCostCountBus.drain(sc)
      shuffle.get()
    } finally sc.removeSparkListener(listener)
  }

  it("repairs an existing day with exact relational keys and exact CDF") {
    val src               = "crcs_source"
    val mv                = "crcs_mv"
    val instant           = Instant.parse("2026-03-03T00:00:00Z")
    def at[A](f: => A): A = EvaluationClock.withFixedClock(instant)(f)
    def query(from: String, day: String): String =
      s"SELECT d, k, id, rank() OVER (PARTITION BY d,k ORDER BY id) AS r FROM $from WHERE d >= date_sub($day,1)"
    sql(s"CREATE TABLE $src(d DATE,k BIGINT,id BIGINT) USING DELTA")
    sql(s"INSERT INTO $src SELECT DATE '2026-03-03', IF(id=0,NULL,id % 200000), id FROM range(400000)")
    val log = "WITH ('changeFeedMode'='log','skipChangeCommits'='true')"
    at(
      sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS ${query(s"$src $log", "current_date()")}")
        .collect()
    )
    val before = mvDataVersion(mv)
    sql(s"INSERT INTO $src SELECT DATE '2026-03-03', IF(id=0,NULL,id), id-100000 FROM range(100000)")
    val refreshed = shuffledRows(at(refreshMv(mv)))
    val ctas = shuffledRows {
      sql(s"CREATE TABLE crcs_full USING DELTA AS ${query(src, "DATE '2026-03-03'")}").collect(); ()
    }
    val steps = RefreshProfileCatalog.scanAll(spark).filter(_.viewName.endsWith(mv)).map(_.stepName).toSet
    steps should contain("calendar_window_partitions")
    val after = mvDataVersion(mv)
    after shouldBe before + 1L
    val path                                 = mvDataLocation(mv)
    def visible(frame: DataFrame): DataFrame = frame.selectExpr("d", "k", "id", "r")
    val prior = visible(spark.read.format("delta").option("versionAsOf", before).load(path))
    val full  = visible(spark.table("crcs_full"))
    val cdf   = spark.read.format("delta").option("readChangeFeed", "true").option("startingVersion", after).load(path)
    val inserts = visible(cdf.where("_change_type IN ('insert','update_postimage')"))
    val deletes = visible(cdf.where("_change_type IN ('delete','update_preimage')"))
    def same(a: DataFrame, b: DataFrame): Unit = {
      a.exceptAll(b).count() shouldBe 0L
      b.exceptAll(a).count() shouldBe 0L
    }
    same(visible(spark.table(mv)), full)
    same(inserts, full.exceptAll(prior))
    same(deletes, prior.exceptAll(full))
    refreshed should be < ctas * 4L
  }

  for (change <- Seq("insert", "move", "delete")) {
    it(s"probes and writes only affected calendar days for an interval $change") {
      val fact    = s"crcs_fact_$change"
      val history = s"crcs_history_$change"
      val mv      = s"crcs_interval_$change"
      val insert  = change == "insert"
      val move    = change == "move"
      val grouped = change == "delete"
      def at[A](day: Int)(f: => A): A =
        EvaluationClock.withFixedClock(Instant.parse(f"2026-03-$day%02dT00:00:00Z"))(f)
      val value = if (grouped) "MAX(h.label)" else "h.label"
      val group = if (grouped) "GROUP BY f.k,CAST(f.ts AS DATE)" else ""
      val q = s"""SELECT f.k,CAST(f.ts AS DATE) AS d,COALESCE($value,0) AS label
         |FROM $fact f LEFT JOIN $history h
         |ON f.k=h.k AND h.lo < f.ts + INTERVAL 1 DAY AND (h.hi >= f.ts + INTERVAL 1 DAY OR h.hi IS NULL)
         |WHERE f.ts < CAST(current_date() AS TIMESTAMP) OR f.ts IS NULL
         |$group""".stripMargin
      sql(s"CREATE TABLE $fact(k INT,ts TIMESTAMP) USING DELTA")
      sql(s"CREATE TABLE $history(k INT,lo TIMESTAMP,hi TIMESTAMP,label INT) USING DELTA")
      sql(s"""INSERT INTO $fact SELECT 1,CAST(date_add(DATE '2026-02-01',CAST(id AS INT)) AS TIMESTAMP)
         |FROM range(48)""".stripMargin)
      sql(s"INSERT INTO $fact VALUES (1,NULL),(2,TIMESTAMP '2026-03-10 00:00:00')")
      val short = "(1,TIMESTAMP '2026-03-10 00:00:00',TIMESTAMP '2026-03-11 00:00:00',9)"
      if (!insert) {
        sql(s"INSERT INTO $history VALUES (1,TIMESTAMP '2026-01-01 00:00:00',NULL,1)")
        if (move) sql(s"INSERT INTO $fact VALUES (1,TIMESTAMP '2026-03-10 00:00:00')")
        sql(s"INSERT INTO $history VALUES $short")
      }
      val layout = if (insert) "USING DELTA PARTITIONED BY (k,d)" else ""
      at(20)(spark.sql(s"CREATE MATERIALIZED VIEW $mv $layout REFRESH POLICY INCREMENTAL STRICT AS $q").collect())
      val target = DeltaTableVersion.deltaLogOption(spark, mvDataLocation(mv)).get
      val before = mvDataVersion(mv)
      if (move)
        sql(s"UPDATE $history SET lo=TIMESTAMP '2026-03-19 00:00:00', hi=NULL WHERE label=9")
      else if (grouped) sql(s"DELETE FROM $history WHERE label=9")
      else sql(s"INSERT INTO $history VALUES $short")
      if (!insert) at(20) {
        val id      = spark.sessionState.sqlParser.parseTableIdentifier(mv)
        val meta    = MvCatalog.lookup(spark, id).get
        val source  = meta.sourceTables.find(_.endsWith(s".$history")).get
        val start   = meta.changeWatermarks(source).asInstanceOf[ChangeWatermark.DeltaVersion].version
        val log     = DeltaTableVersion.registeredDeltaLogOption(spark, source).get
        val sources = meta.sourceTables.map(name => name -> spark.table(name).schema).toMap
        var visited = false
        val program =
          ClockedCdf.prepare(spark, meta.querySql, sql(meta.querySql).queryExecution.analyzed, meta.sourceTables).get
        program.plan.reason shouldBe "calendar_keyed_repair"
        val update = program
          .refresh(
            spark,
            meta,
            sources,
            Seq(CdfChangeBatch(source, start, log.update().version)),
            Map.empty,
            insertOnly = false,
            writeSlice = (_, slice) => {
              val keys =
                slice.alternatives.flatMap(_.select("k", "d").collect()).map(r => r.getInt(0) -> r.getDate(1).toString)
              keys.toSet shouldBe (if (move) Set(1 -> "2026-03-10", 1 -> "2026-03-19", 1 -> "2026-03-20")
                                   else Set(1      -> "2026-03-10"))
              visited = true
              true
            }
          )
          .collect { case u: ClockedCdf.Update => u }
          .get
        update.write()
        visited shouldBe true
      }
      at(20)(refreshMv(mv))
      mvDataVersion(mv) shouldBe (before + 1)
      if (insert) {
        val files = target.getChanges(before + 1).next()._2.collect { case f: AddFile => f }
        files.nonEmpty shouldBe true
        spark.read.parquet(files.map(f => new Path(target.dataPath, f.path).toString): _*).count() shouldBe 1L
      }
      val path = mvDataLocation(mv)
      def same(a: DataFrame, b: DataFrame): Unit = {
        a.exceptAll(b).count() shouldBe 0L
        b.exceptAll(a).count() shouldBe 0L
      }
      def checkSince(version: Long, day: Int): Unit = {
        val expected = sql(q.replace("current_date()", f"DATE '2026-03-$day%02d'"))
        val prior    = spark.read.format("delta").option("versionAsOf", version).load(path).select("k", "d", "label")
        val cdf =
          spark.read.format("delta").option("readChangeFeed", "true").option("startingVersion", version + 1).load(path)
        same(spark.table(mv).select("k", "d", "label"), expected)
        same(cdf.where("_change_type = 'insert'").select("k", "d", "label"), expected.exceptAll(prior))
        same(cdf.where("_change_type = 'delete'").select("k", "d", "label"), prior.exceptAll(expected))
      }
      checkSince(before, 20)
      if (move) {
        val previous = mvDataVersion(mv)
        sql(s"DELETE FROM $history WHERE label=9")
        at(21)(refreshMv(mv))
        checkSince(previous, 21)
      }
    }
  }
}
