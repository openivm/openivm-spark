package org.openivm.spark.commands

import java.io.{OutputStream, PrintStream}
import java.time.Instant
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Paths}
import java.util.concurrent.atomic.AtomicLong

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.execution.{FileSourceScanExec, QueryExecution, SparkPlan}
import org.apache.spark.sql.execution.adaptive.{AdaptiveSparkPlanExec, QueryStageExec}
import org.apache.spark.sql.execution.columnar.InMemoryTableScanExec
import org.apache.spark.sql.util.QueryExecutionListener
import org.apache.spark.sql.functions.lit
import org.openivm.spark.common.{DeltaSourcePolicy, FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

abstract class RetainedProjectionHistoryBase(slug: String) extends IvmParitySpecBase(slug) with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.sql.session.timeZone"                            -> "UTC",
    "spark.databricks.delta.snapshotPartitions"             -> "2",
    "spark.databricks.delta.retentionDurationCheck.enabled" -> "false",
    FeatureGate.DeltaAutoCompactKey                         -> "false",
    FeatureGate.StateSyncAsyncEnabledKey                    -> "false"
  )

  protected val hash    = "0123456789abcdef0123456789abcdef"
  protected val options = "WITH ('changeFeedMode'='log','skipChangeCommits'='true')"
  protected val json    = new ObjectMapper()

  protected def at[A](date: String)(body: => A): A =
    EvaluationClock.withFixedClock(Instant.parse(s"${date}T12:00:00Z"))(body)

  protected def metadata(mv: String) =
    MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(mv)).get

  protected def state(mv: String) = metadata(mv) -> mvDataVersion(mv)

  protected def create(mv: String, query: String): Unit =
    at("2026-01-10") {
      sql(
        s"CREATE MATERIALIZED VIEW $mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
          s"REFRESH POLICY INCREMENTAL STRICT AS $query"
      )
      ()
    }

  protected def refresh(mv: String, date: String) = {
    spark.conf.set("spark.openivm.lookupCache.enabled", "true")
    spark.conf.set("spark.openivm.changeFeed.mode", "cdf")
    spark.conf.set("spark.openivm.stateSync.async.enabled", "false")
    spark.conf.set("spark.openivm.stateSync.incremental.enabled", "false")
    at(date) { sql(s"REFRESH MATERIALIZED VIEW $mv EXPECT QUERY HASH '$hash' IF EXISTS").head() }
  }

  protected def rows(mv: String): DataFrame =
    spark.table(mv).select("id", "payload", "ymd").localCheckpoint(eager = true)

  protected def checkCdf(mv: String, prior: DataFrame, start: Long): Unit = {
    val current = rows(mv)
    val expected = current
      .exceptAll(prior)
      .withColumn("_change_type", lit("insert"))
      .unionByName(prior.exceptAll(current).withColumn("_change_type", lit("delete")))
    val actual = spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", start + 1)
      .option("endingVersion", mvDataVersion(mv))
      .load(metadata(mv).location)
      .select("id", "payload", "ymd", "_change_type")
    actual.exceptAll(expected).count() shouldBe 0L
    expected.exceptAll(actual).count() shouldBe 0L
  }

  protected def measuredRefresh(mv: String, names: Seq[String], date: String) = {
    val scans      = scala.collection.concurrent.TrieMap.empty[Int, (Long, Long, Long)]
    val proofBytes = new AtomicLong(0L)
    val inputPaths = names
      .map(n =>
        io.delta.tables.DeltaTable
          .forName(spark, n)
          .detail()
          .select("location")
          .head()
          .getString(0)
      )
      .toSet
    def capture(plan: SparkPlan): Unit = plan match {
      case a: AdaptiveSparkPlanExec      => capture(a.executedPlan)
      case stage: QueryStageExec         => capture(stage.plan)
      case cached: InMemoryTableScanExec => capture(cached.relation.cachedPlan)
      case scan: FileSourceScanExec if scan.relation.location.rootPaths.exists(p => inputPaths(p.toString)) =>
        def metric(name: String): Long = scan.metrics.get(name).fold(0L)(_.value)
        scans.put(scan.id, (metric("numFiles"), metric("filesSize"), metric("numOutputRows")))
      case other => other.children.foreach(capture)
    }
    def seal(): Unit = this.synchronized {
      val evidence = json.createObjectNode()
      evidence.put("runtime", spark.version)
      evidence.put("date", date)
      evidence.put("snapshot_files_read", scans.values.map(_._1).sum)
      evidence.put("snapshot_bytes_read", scans.values.map(_._2).sum)
      evidence.put("snapshot_rows_read", scans.values.map(_._3).sum)
      evidence.put("input_cut_bytes", proofBytes.get())
      val path = Paths.get("..", ".logs", "841-evidence", s"reads-${spark.version}-$date.json")
      Files.createDirectories(path.getParent)
      Files.write(path, json.writeValueAsString(evidence).getBytes(UTF_8))
      ()
    }
    val listener = new QueryExecutionListener {
      override def onSuccess(name: String, qe: QueryExecution, duration: Long): Unit = {
        capture(qe.executedPlan)
        seal()
      }
      override def onFailure(name: String, qe: QueryExecution, error: Exception): Unit = ()
    }
    spark.listenerManager.register(listener)
    try {
      val result = refresh(mv, date)
      proofBytes.set(metadata(mv).properties(DeltaSourcePolicy.Property).getBytes(UTF_8).length)
      seal()
      result
    } finally spark.listenerManager.unregister(listener)
  }

  protected def source(name: String, future: Boolean = false): Unit = {
    sql(
      s"CREATE TABLE $name (id INT, payload STRING, ymd STRING) USING DELTA PARTITIONED BY (ymd) " +
        "TBLPROPERTIES ('delta.enableChangeDataFeed'='false')"
    )
    sql(s"INSERT INTO $name VALUES (1,NULL,'20260101'),(1,NULL,'20260101'),(2,'kept','20260108')")
    sql(s"INSERT INTO $name VALUES (3,'also kept','20260108')")
    if (future) sql(s"INSERT INTO $name VALUES (99,'not yet visible','20260112')")
    sql(s"CREATE TABLE ${name}_ledger USING DELTA AS SELECT * FROM $name")
  }

  protected def append(name: String, rows: String): Unit =
    Seq(name, s"${name}_ledger").foreach(n => sql(s"INSERT INTO $n (id,payload,ymd) VALUES $rows"))

  protected def vacuum(name: String): Unit =
    Console.withOut(new PrintStream(OutputStream.nullOutputStream())) {
      sql(s"VACUUM $name RETAIN 0 HOURS")
      ()
    }

  protected def retire(name: String, day: String = "20260101"): Unit = {
    val old = spark.table(name).inputFiles.filter(_.contains(s"ymd=$day"))
    old should not be empty
    sql(s"DELETE FROM $name WHERE ymd='$day'")
    sql(s"OPTIMIZE $name")
    vacuum(name)
    old.foreach { file =>
      val path = new Path(file)
      path.getFileSystem(spark.sparkContext.hadoopConfiguration).exists(path) shouldBe false
    }
  }

  protected def projection(names: Seq[String], subscribed: Boolean = true, calendar: Boolean = true): String =
    names
      .map { name =>
        val input = if (subscribed) s"$name $options" else s"${name}_ledger"
        val filter =
          if (calendar)
            " WHERE ymd >= date_format(date_sub(current_date(),179),'yyyyMMdd') " +
              "AND ymd <= date_format(current_date(),'yyyyMMdd')"
          else ""
        s"SELECT id,payload,ymd FROM $input$filter"
      }
      .mkString(" UNION ALL ")

  protected def check(mv: String, names: Seq[String], date: String, calendar: Boolean = true): Unit =
    assertMvCorrect(
      mv,
      projection(names, subscribed = false, calendar = calendar).replace("current_date()", s"DATE '$date'")
    )

}

class RetainedProjectionHistorySpec extends RetainedProjectionHistoryBase("retainedprojectionhistoryspec") {
  it("recovers ordinary strict CDF inputs from missing change files with exact downstream differences") {
    val name  = "rph_ordinary_cdf_src"
    val mv    = "rph_ordinary_cdf_mv"
    val child = "rph_ordinary_cdf_child"
    source(name)
    sql(s"ALTER TABLE $name SET TBLPROPERTIES ('delta.enableChangeDataFeed'='true')")
    create(mv, s"SELECT id,payload,ymd FROM $name")
    metadata(mv).properties should not contain DeltaSourcePolicy.Property
    create(child, s"SELECT id,payload,ymd FROM $mv")
    val prior = rows(mv)
    val start = mvDataVersion(mv)
    append(name, "(4,NULL,'20260108'),(4,NULL,'20260108')")
    sql(s"OPTIMIZE $name")
    vacuum(name)
    refresh(mv, "2026-01-11").getAs[String]("reason") shouldBe "cdf_rebaseline"
    assertMvCorrect(mv, s"SELECT id,payload,ymd FROM $name")
    checkCdf(mv, prior, start)
    refresh(child, "2026-01-11").getAs[String]("outcome") shouldBe "incremental_executed"
    assertMvCorrect(child, s"SELECT id,payload,ymd FROM $name")
    append(name, "(5,NULL,'20260111')")
    refresh(mv, "2026-01-11").getAs[String]("outcome") shouldBe "incremental_executed"
    refresh(child, "2026-01-11").getAs[String]("outcome") shouldBe "incremental_executed"
    assertMvCorrect(child, s"SELECT id,payload,ymd FROM $name")
  }

  it("recovers strict ordinary inputs from compacted unread appends once") {
    val name = "rph_ordinary_src"
    val mv   = "rph_ordinary_mv"
    source(name)
    create(mv, s"SELECT id,payload,ymd FROM $name")
    append(name, "(4,NULL,'20260108'),(4,NULL,'20260108')")
    sql(s"OPTIMIZE $name")
    vacuum(name)
    val prior = rows(mv)
    val start = mvDataVersion(mv)
    refresh(mv, "2026-01-11").getAs[String]("reason") shouldBe "delta_input_history_rebuilt"
    assertMvCorrect(mv, s"SELECT * FROM $name")
    checkCdf(mv, prior, start)
    append(name, "(5,NULL,'20260111')")
    refresh(mv, "2026-01-11").getAs[String]("outcome") shouldBe "incremental_executed"
    assertMvCorrect(mv, s"SELECT * FROM $name")
  }

  it("recovers compacted unread accepted appends over repeated nightly retention cycles") {
    val names = Seq("rph_unread_a", "rph_unread_b")
    val mv    = "rph_unread_mv"
    val child = "rph_unread_child"
    names.foreach(source(_))
    create(mv, projection(names))
    create(child, s"SELECT id,payload,ymd FROM $mv")
    val initial = json.readTree(metadata(mv).properties(DeltaSourcePolicy.Property))
    (0 until initial.path("sources").size()).foreach { n =>
      initial.path("sources").get(n).has(RetainedProjectionDays.Property) shouldBe true
    }
    (11 to 13).foreach { night =>
      val date    = s"2026-01-$night"
      val day     = s"202601$night"
      val retired = if (night == 11) "20260101" else if (night == 12) "20260108" else "20260111"
      val prior   = rows(mv)
      val start   = mvDataVersion(mv)
      names.foreach { name =>
        append(name, s"($night,NULL,'$day'),($night,NULL,'$day')")
        append(name, s"(${night + 20},'compacted','$day')")
        retire(name, retired)
      }
      measuredRefresh(mv, names, date).getAs[String]("outcome") shouldBe "incremental_executed"
      check(mv, names, date)
      checkCdf(mv, prior, start)
      refresh(child, date).getAs[String]("outcome") shouldBe "incremental_executed"
      check(child, names, date)
      if (night == 11) sql(s"ALTER TABLE ${names.head} ADD COLUMNS (unread STRING)")
    }
    append(names.last, "(99,NULL,'20260113')")
    refresh(mv, "2026-01-13").getAs[String]("outcome") shouldBe "incremental_executed"
    check(mv, names, "2026-01-13")
  }

  it("keeps a static union from its target and readable appends without the skipped files") {
    val names = Seq("rph_static_a", "rph_static_b")
    val mv    = "rph_static_mv"
    names.foreach(source(_))
    names.foreach(name => append(name, "(77,NULL,NULL),(77,NULL,NULL)"))
    create(mv, projection(names, calendar = false))
    names.foreach(retire(_))
    val before = mvDataVersion(mv)
    refresh(mv, "2026-01-10").getAs[String]("reason") shouldBe "retained_projection_history"
    mvDataVersion(mv) shouldBe before
    refresh(mv, "2026-01-10").getAs[String]("outcome") shouldBe "no_pending_deltas"
    check(mv, names, "2026-01-10", calendar = false)
    append(names.head, "(7,NULL,'20260111')")
    refresh(mv, "2026-01-11").getAs[String]("outcome") shouldBe "incremental_executed"
    check(mv, names, "2026-01-11", calendar = false)
    append(names.last, "(8,'next','20260112')")
    refresh(mv, "2026-01-12").getAs[String]("outcome") shouldBe "incremental_executed"
    check(mv, names, "2026-01-12", calendar = false)
  }

}

class RetainedProjectionRefusalSpec extends RetainedProjectionHistoryBase("retainedprojectionrefusalspec") {
  it("refuses a join without a surviving accepted-input copy and leaves its published bag untouched") {
    val left  = "rph_join_left"
    val right = "rph_join_right"
    val mv    = "rph_join_mv"
    Seq(left, right).foreach(source(_))
    create(mv, s"SELECT l.id,l.payload,r.ymd FROM $left $options l JOIN $right $options r ON l.id=r.id")
    retire(left)
    val before = state(mv)
    intercept[Exception](refresh(mv, "2026-01-11"))
    state(mv) shouldBe before
    assertMvCorrect(mv, s"SELECT l.id,l.payload,r.ymd FROM ${left}_ledger l JOIN ${right}_ledger r ON l.id=r.id")
  }

  it("refuses missing accepted append files instead of inferring their multiplicities from the current snapshot") {
    val name = "rph_append_gap"
    val mv   = "rph_append_gap_mv"
    source(name)
    create(mv, projection(Seq(name)))
    val before = state(mv)
    append(name, "(4,'unread append','20260108')")
    sql(s"DELETE FROM $name WHERE ymd='20260108'")
    retire(name)
    intercept[Exception](refresh(mv, "2026-01-11"))
    state(mv) shouldBe before
    assertMvCorrect(
      mv,
      "SELECT * FROM VALUES (1,CAST(NULL AS STRING),'20260101'),(1,CAST(NULL AS STRING),'20260101')," +
        "(2,'kept','20260108'),(3,'also kept','20260108') AS t(id,payload,ymd)"
    )
  }

  it("refuses missing prepublication proof without publishing an inferred baseline") {
    val name = "rph_unmarked_src"
    val mv   = "rph_unmarked_mv"
    source(name)
    create(mv, projection(Seq(name)))
    val original = metadata(mv)
    val cut      = json.readTree(original.properties(DeltaSourcePolicy.Property))
    cut
      .path("sources")
      .get(0)
      .asInstanceOf[com.fasterxml.jackson.databind.node.ObjectNode]
      .remove(RetainedProjectionDays.Property)
    MvCatalog.updateProperties(
      spark,
      original.name,
      original.properties.updated(DeltaSourcePolicy.Property, json.writeValueAsString(cut))
    )
    append(name, "(4,'missing proof','20260109')")
    retire(name)
    val before = state(mv)
    intercept[Exception](refresh(mv, "2026-01-11"))
    state(mv) shouldBe before
    check(mv, Seq(name), "2026-01-10")
  }

  it("refuses overlapping skipped mixed changes, restore and overwrite after unread appends") {
    Seq("mixed", "restore", "overwrite").foreach { shape =>
      val name = s"rph_overlap_$shape"
      val mv   = s"${name}_mv"
      source(name)
      create(mv, projection(Seq(name)))
      val before  = state(mv)
      val version = io.delta.tables.DeltaTable.forName(spark, name).history(1).head().getAs[Long]("version")
      append(name, "(4,'unread append','20260108')")
      shape match {
        case "mixed" =>
          sql(
            s"MERGE INTO $name t USING (SELECT * FROM VALUES " +
              "(2,'changed','20260108'),(44,'skipped insert','20260108') AS s(id,payload,ymd)) s " +
              "ON t.id=s.id WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *"
          )
        case "restore" => sql(s"RESTORE TABLE $name TO VERSION AS OF $version")
        case _         => sql(s"INSERT OVERWRITE $name SELECT 44,'replacement','20260108'")
      }
      sql(s"OPTIMIZE $name")
      vacuum(name)
      intercept[Exception](refresh(mv, "2026-01-11"))
      state(mv) shouldBe before
      assertMvCorrect(
        mv,
        "SELECT * FROM VALUES (1,CAST(NULL AS STRING),'20260101')," +
          "(1,CAST(NULL AS STRING),'20260101'),(2,'kept','20260108')," +
          "(3,'also kept','20260108') AS t(id,payload,ymd)"
      )
    }
  }

}

class RetainedProjectionCalendarSpec extends RetainedProjectionHistoryBase("retainedprojectioncalendarspec") {
  it("keeps a calendar union exact after skipped delete files are vacuumed and expires stored duplicates") {
    val names  = (1 to 4).map(n => s"rph_calendar_$n")
    val mv     = "rph_calendar_mv"
    val reader = "rph_calendar_reader"
    names.foreach(source(_))
    create(mv, projection(names))
    create(reader, s"SELECT id,payload,ymd FROM $mv")
    names.foreach { name =>
      append(name, "(4,'first append','20260109')")
      retire(name)
      append(name, "(5,'second append','20260111'),(5,'second append','20260111')")
    }
    val recovered = refresh(mv, "2026-01-11")
    recovered.getAs[String]("outcome") shouldBe "incremental_executed"
    recovered.getAs[String]("reason") shouldBe "retained_calendar_projection"
    check(mv, names, "2026-01-11")
    refresh(reader, "2026-01-11")
    check(reader, names, "2026-01-11")
    val cut = json.readTree(metadata(mv).properties(DeltaSourcePolicy.Property))
    (0 until cut.path("sources").size()).foreach { n =>
      cut.path("sources").get(n).path("accepted_source").asText() shouldBe "view_rows"
    }
    append(names.head, "(6,NULL,'20260701')")
    refresh(mv, "2026-07-01").getAs[String]("outcome") shouldBe "incremental_executed"
    check(mv, names, "2026-07-01")
    refresh(reader, "2026-07-01")
    check(reader, names, "2026-07-01")
  }

  it("refuses a missing calendar basis with unretained future rows before changing the view") {
    val name = "rph_future_src"
    val mv   = "rph_future_mv"
    source(name, future = true)
    create(mv, projection(Seq(name)))
    retire(name)
    retire(name, "20260112")
    val before = state(mv)
    intercept[Exception](refresh(mv, "2026-01-13")).getMessage should include("OPENIVM_INPUT_REBASELINE_REQUIRED")
    state(mv) shouldBe before
    check(mv, Seq(name), "2026-01-10")
  }

  it("refuses a future append to target-held history until the calendar can accept it exactly") {
    val name = "rph_held_future"
    val mv   = "rph_held_future_mv"
    source(name)
    create(mv, projection(Seq(name)))
    retire(name)
    append(name, "(7,'visible','20260111')")
    refresh(mv, "2026-01-11")
    check(mv, Seq(name), "2026-01-11")
    append(name, "(8,'future','20260113'),(8,'future','20260113')")
    val before = state(mv)
    intercept[Exception](refresh(mv, "2026-01-12")).getMessage should include("OPENIVM_INPUT_REBASELINE_REQUIRED")
    state(mv) shouldBe before
    check(mv, Seq(name), "2026-01-11")
    refresh(mv, "2026-01-13").getAs[String]("outcome") shouldBe "incremental_executed"
    check(mv, Seq(name), "2026-01-13")
  }

  it("keeps the same calendar bag through catalog projection views") {
    val names = Seq("rph_catalog_a", "rph_catalog_b")
    val mv    = "rph_catalog_mv"
    names.foreach { name =>
      source(name)
      sql(s"CREATE VIEW ${name}_view AS SELECT *, 'region' AS region FROM $name")
    }
    create(mv, projection(names.map(_ + "_view")))
    names.foreach(retire(_))
    append(names.head, "(7,NULL,'20260111')")
    refresh(mv, "2026-01-11").getAs[String]("reason") shouldBe "retained_calendar_projection"
    check(mv, names, "2026-01-11")
  }
}

class RetainedProjectionCopySpec extends RetainedProjectionHistoryBase("retainedprojectioncopyspec") {
  it("reads an existing accepted-input copy after a skipped deletion is vacuumed") {
    val name = "rph_copy_src"
    val mv   = "rph_copy_mv"
    spark.conf.set(FeatureGate.RetainedCopyEnabledKey, "true")
    try {
      source(name, future = true)
      create(mv, projection(Seq(name)))
      retire(name)
      retire(name, "20260112")
      append(name, "(9,'new','20260113')")
      refresh(mv, "2026-01-13").getAs[String]("outcome") shouldBe "incremental_executed"
      check(mv, Seq(name), "2026-01-13")
    } finally spark.conf.unset(FeatureGate.RetainedCopyEnabledKey)
  }

  it("still retracts deleted rows from an exact input instead of retaining them") {
    val name = "rph_exact"
    val mv   = "rph_exact_mv"
    source(name)
    val input = s"SELECT id,payload,ymd FROM $name WITH ('changeFeedMode'='log','skipChangeCommits'='false')"
    create(mv, input)
    sql(s"DELETE FROM $name WHERE ymd='20260101'")
    refresh(mv, "2026-01-11").getAs[String]("outcome") shouldBe "incremental_executed"
    assertMvCorrect(mv, s"SELECT id,payload,ymd FROM $name")
  }

}
