package org.openivm.spark.commands

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.hadoop.fs.{FileStatus, FSDataInputStream, LocalFileSystem, Path}
import org.apache.spark.sql.catalyst.util.DateTimeUtils
import org.apache.spark.sql.delta.{DeltaLog, DeltaOperations}
import org.apache.spark.sql.delta.actions.{AddCDCFile, AddFile}
import org.openivm.spark.common.{
  CdfWatermarkCatalog,
  ChangeWatermark,
  DeltaSourcePolicy,
  DeltaTableVersion,
  FeatureGate,
  MvCatalog,
  MvMetadata,
  RefreshProfileCatalog,
  RefreshTypeCode,
  RetainedDeltaRows
}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.io.FileNotFoundException
import java.time.{Instant, LocalDate, ZoneOffset}
import scala.jdk.CollectionConverters._

class InventoryLookupFileSystem extends LocalFileSystem {
  private def check(path: Path): Unit =
    if (path.getName == getConf.get("inventory.retired.file")) throw new FileNotFoundException(path.toString)

  override def getFileStatus(path: Path): FileStatus          = { check(path); super.getFileStatus(path) }
  override def open(path: Path, size: Int): FSDataInputStream = { check(path); super.open(path, size) }
}

class InventorySnapshotCdfSpec extends IvmParitySpecBase("inventory-snapshot") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.sql.session.timeZone"              -> "UTC",
    FeatureGate.ProfileRefreshKey             -> "true",
    FeatureGate.StrictRepairEnabledKey        -> "false",
    "spark.hadoop.fs.file.impl"               -> classOf[InventoryLookupFileSystem].getName,
    "spark.hadoop.fs.file.impl.disable.cache" -> "true"
  )

  private def withoutFile(path: String)(body: => Unit): Unit = {
    val conf = spark.sparkContext.hadoopConfiguration
    conf.set("inventory.retired.file", new Path(path).getName)
    try body
    finally conf.unset("inventory.retired.file")
  }

  private val query = """
    |WITH cutoff AS (SELECT current_timestamp() AS ts),
    |events AS (
    |  SELECT e.*, lower(trim(e.id)) AS resource FROM inventory_events e
    |  CROSS JOIN cutoff WHERE e.occurred <= cutoff.ts
    |),
    |bounds AS (
    |  SELECT min(to_date(occurred)) AS lo, max(ts) AS hi FROM events CROSS JOIN cutoff
    |),
    |days AS (
    |  SELECT explode(sequence(lo,to_date(hi),interval 1 day)) AS day FROM bounds
    |),
    |states AS (
    |  SELECT *, lead(occurred) OVER (PARTITION BY resource ORDER BY occurred, n, struct(*)) AS following FROM events
    |),
    |periods AS (
    |  SELECT s.*, to_date(occurred) AS first_day,
    |    least(coalesce(date_sub(to_date(following),1),to_date(hi)),to_date(occurred + INTERVAL 60 HOURS)) AS last_day
    |  FROM states s CROSS JOIN bounds WHERE s.occurred IS NOT NULL
    |),
    |expanded AS (
    |  SELECT *, explode(sequence(first_day,last_day,interval 1 day)) AS d FROM periods WHERE last_day>=first_day
    |)
    |SELECT coalesce(sha2(lower(trim(x.id)),256),'-') AS k, days.day, x.n, o.tag
    |FROM expanded x JOIN days ON x.d=days.day LEFT JOIN inventory_owners o ON x.owner=o.id
    |WHERE NOT x.deleted""".stripMargin

  private def inventory(prefix: String, layout: String = ""): String = {
    val body = query.replace("inventory_", prefix)
    sql(s"CREATE TABLE ${prefix}events(id STRING,n INT,occurred TIMESTAMP,deleted BOOLEAN,owner STRING) USING DELTA")
    sql(s"CREATE TABLE ${prefix}owners(id STRING,tag STRING) USING DELTA")
    sql(s"INSERT INTO ${prefix}events VALUES ('a',1,TIMESTAMP '2024-02-01',false,'one')")
    sql(s"INSERT INTO ${prefix}owners VALUES ('one','first')")
    sql(s"INSERT INTO ${prefix}owners VALUES ('two','stable')")
    sql(s"CREATE MATERIALIZED VIEW ${prefix}days $layout REFRESH POLICY INCREMENTAL STRICT AS $body")
    body
  }

  private def refreshWithLateCommit(prefix: String, late: String): Unit = {
    val body = inventory(prefix)
    val mv   = s"${prefix}days"
    def cut = {
      val meta = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(mv)).get
      meta.sourceTables.map(source => source.split('.').last -> meta.changeWatermarks(source)).toMap
    }
    def latest = Seq(s"${prefix}events", s"${prefix}owners").map { table =>
      table -> ChangeWatermark.DeltaVersion(DeltaTableVersion.requireLatest(spark, table))
    }.toMap
    sql(s"INSERT INTO ${prefix}events VALUES ('b',2,TIMESTAMP '2024-02-02',false,'two')")
    val collected = latest
    var fired     = false
    CommandConcurrencyInjection.withAfterRefreshCollect {
      if (!fired) {
        fired = true
        sql(late)
      }
    }(refreshMv(mv))
    fired shouldBe true
    cut shouldBe collected
    assertMvCorrect(
      mv,
      collected.foldLeft(body) { case (query, (table, version)) =>
        query.replace(s"$table ", s"$table VERSION AS OF ${version.version} ")
      }
    )
    refreshMv(mv)
    cut shouldBe latest
    assertMvCorrect(mv, body)
  }

  it("leaves a driving-input commit after change collection to the next refresh") {
    refreshWithLateCommit("invlated_", "INSERT INTO invlated_events VALUES ('c',3,TIMESTAMP '2024-02-03',false,'one')")
  }

  it("leaves a quiet lookup commit after change collection to the next refresh") {
    refreshWithLateCommit("invlatel_", "INSERT INTO invlatel_owners VALUES ('one','late')")
  }

  it("classifies only the collected interval before a late driving overwrite") {
    val body   = inventory("invlatew_")
    val mv     = "invlatew_days"
    val id     = spark.sessionState.sqlParser.parseTableIdentifier(mv)
    val source = "default.invlatew_events"
    sql("INSERT INTO invlatew_events VALUES ('b',2,TIMESTAMP '2024-02-02',false,'two')")
    val end = DeltaTableVersion.requireLatest(spark, "invlatew_events")
    CommandConcurrencyInjection.withAfterRefreshCollect {
      sql("INSERT OVERWRITE TABLE invlatew_events VALUES ('c',3,TIMESTAMP '2024-02-03',false,'one')")
    }(refreshMv(mv))
    DeltaTableVersion.requireLatest(spark, "invlatew_events") shouldBe end + 1L
    val accepted = MvCatalog.lookup(spark, id).get
    accepted.changeWatermarks(source) shouldBe ChangeWatermark.DeltaVersion(end)
    CdfWatermarkCatalog.get(spark, mv, source) shouldBe Some(end)
    assertMvCorrect(mv, body.replace("invlatew_events ", s"invlatew_events VERSION AS OF $end "))

    refreshMv(mv)
    val advanced = MvCatalog.lookup(spark, id).get
    advanced.changeWatermarks(source) shouldBe ChangeWatermark.DeltaVersion(end + 1L)
    CdfWatermarkCatalog.get(spark, mv, source) shouldBe Some(end + 1L)
    mvDataVersion(mv) shouldBe advanced.lastVersion
    assertMvCorrect(mv, body)
  }

  it("refuses a change-feed gap that lands after change collection") {
    inventory("invlates_")
    val mv       = "invlates_days"
    val previous = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(mv)).get
    sql("INSERT INTO invlates_events VALUES ('b',2,TIMESTAMP '2024-02-02',false,'two')")
    var fired = false
    val error = intercept[Exception] {
      CommandConcurrencyInjection.withAfterRefreshCollect {
        if (!fired) {
          fired = true
          sql("ALTER TABLE invlates_owners SET TBLPROPERTIES ('delta.enableChangeDataFeed'='false')")
          sql("ALTER TABLE invlates_owners SET TBLPROPERTIES ('delta.enableChangeDataFeed'='true')")
        }
      }(refreshMv(mv))
    }
    fired shouldBe true
    error.getMessage should include("Delta metadata or protocol change")
    val rejected = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(mv)).get
    rejected.changeWatermarks shouldBe previous.changeWatermarks
    mvDataVersion(mv) shouldBe previous.lastVersion
  }

  Seq(
    ("partition", "STRING", "''", "PARTITIONED BY (tag)"),
    ("padded", "CHAR(5)", "'a'", ""),
    ("signed_zero", "DOUBLE", "-0.0D", ""),
    ("integral_double", "BIGINT", "9007199254740993L", ""),
    ("millis", "TIMESTAMP", "TIMESTAMP '2024-02-01 00:00:00.123456'", ""),
    ("nested", "ARRAY<DOUBLE>", "array(-0.0D)", "")
  ).foreach { case (kind, dataType, value, layout) =>
    it(s"checks CREATE proof and stored rows with $kind output") {
      val prefix = s"inv_${kind}_"
      val mv     = prefix + "days"
      val start  = Instant.parse("2024-02-05T12:00:00Z")
      val tag =
        if (kind == "integral_double") "CAST(CASE WHEN x.n > 0 THEN COALESCE(o.tag, 0L) END AS DOUBLE) AS tag"
        else "o.tag"
      val body = query.replace("o.tag", tag).replace("inventory_", prefix)
      sql(s"CREATE TABLE ${prefix}events(id STRING,n INT,occurred TIMESTAMP,deleted BOOLEAN,owner STRING) USING DELTA")
      sql(s"CREATE TABLE ${prefix}owners(id STRING,tag $dataType) USING DELTA")
      sql(s"INSERT INTO ${prefix}events VALUES ('a',1,TIMESTAMP '2024-02-01',false,'one')")
      sql(s"INSERT INTO ${prefix}owners VALUES ('one',$value)")
      val conf =
        if (kind == "millis") Map("spark.sql.parquet.outputTimestampType" -> "TIMESTAMP_MILLIS")
        else Map.empty[String, String]
      MvCommandHelper.withSessionConf(spark, conf) {
        EvaluationClock.withFixedClock(start) {
          sql(s"CREATE MATERIALIZED VIEW $mv $layout REFRESH POLICY INCREMENTAL STRICT AS $body")
        }
        val meta          = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(mv)).get
        val preciseWriter = kind == "millis"
        val createProof   = preciseWriter || kind == "integral_double"
        if (preciseWriter)
          sql(s"SELECT unix_micros(tag) % 1000000L FROM $mv LIMIT 1").head().getLong(0) shouldBe 123456L
        if (createProof)
          meta.properties(ExactTextCdf.ClockedGroupRowsProperty) should startWith("create:")
        else meta.properties.contains(ExactTextCdf.ClockedGroupRowsProperty) shouldBe false
        ExactTextCdf.forgetProofsForTesting()
        val at      = start.plusSeconds(3600)
        val refresh = scala.util.Try(EvaluationClock.withFixedClock(at) { refreshMv(mv) })
        val steps   = RefreshProfileCatalog.scanAll(spark).filter(_.viewName.endsWith(mv)).map(_.stepName)
        steps.count(_ == "stored_rows_proof") shouldBe (if (createProof) 0 else 1)
        if (createProof) {
          refresh.get
          steps.count(_ == "stored_rows_create_proof") shouldBe 1
          assertMvCorrect(mv, body.replace("current_timestamp()", s"timestamp_seconds(${at.getEpochSecond})"))
        } else if (kind == "partition") {
          refresh.isFailure shouldBe true
          MvCatalog.lookup(spark, meta.name).get.changeWatermarks shouldBe meta.changeWatermarks
        } else refresh.get
      }
    }
  }

  it("reuses the pinned CREATE rows after target compaction") {
    val start = Instant.parse("2024-02-05T12:00:00Z")
    val mv    = "invcreate_opt_days"
    val body = MvCommandHelper.withSessionConf(
      spark,
      Map("spark.sql.files.maxRecordsPerFile" -> "1", FeatureGate.DeltaAutoCompactKey -> "false")
    ) {
      EvaluationClock.withFixedClock(start) { inventory("invcreate_opt_", "PARTITIONED BY (n)") }
    }
    val created = mvDataVersion(mv)
    val meta    = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(mv)).get
    meta.properties(ExactTextCdf.ClockedGroupRowsProperty) should startWith("create:")
    sql(s"OPTIMIZE delta.`${mvDataLocation(mv)}`").collect()
    val compacted = mvDataVersion(mv)
    compacted should be > created
    val next = start.plusSeconds(3600)
    ExactTextCdf.forgetProofsForTesting()
    EvaluationClock.withFixedClock(next) { refreshMv(mv) }
    mvDataVersion(mv) shouldBe compacted
    val steps = RefreshProfileCatalog.scanAll(spark).filter(_.viewName.endsWith(mv)).map(_.stepName)
    steps should contain("stored_rows_create_proof")
    steps should not contain "stored_rows_proof"
    assertMvCorrect(mv, body.replace("current_timestamp()", s"timestamp_seconds(${next.getEpochSecond})"))
  }

  it("keeps the clock and the next event incremental across property and target maintenance") {
    val start    = Instant.parse("2024-02-05T12:00:00Z")
    val body     = EvaluationClock.withFixedClock(start) { inventory("invmaint_") }
    val mv       = "invmaint_days"
    val initial  = mvDataVersion(mv)
    def metadata = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(mv)).get
    def proofs = RefreshProfileCatalog
      .scanAll(spark)
      .count(r => r.viewName.endsWith(mv) && r.stepName == "stored_rows_proof")
    val createdProof = metadata.properties(ExactTextCdf.ClockedGroupRowsProperty)
    createdProof should startWith("create:")
    val before = proofs
    val next   = start.plusSeconds(3600)
    ExactTextCdf.forgetProofsForTesting()
    EvaluationClock.withFixedClock(next) { refreshMv(mv) }
    mvDataVersion(mv) shouldBe initial
    ClockedCdf.recordedInstant(metadata) shouldBe Some(next)
    metadata.properties(ExactTextCdf.ClockedGroupRowsProperty) should not startWith "create:"
    proofs shouldBe before
    ExactTextCdf.forgetProofsForTesting()
    val later = next.plusSeconds(3600)
    EvaluationClock.withFixedClock(later) { refreshMv(mv) }
    mvDataVersion(mv) shouldBe initial
    ClockedCdf.recordedInstant(metadata) shouldBe Some(later)
    proofs shouldBe before
    assertMvCorrect(mv, body.replace("current_timestamp()", s"timestamp_seconds(${later.getEpochSecond})"))
    sql("ALTER TABLE invmaint_events SET TBLPROPERTIES ('owner.note'='checked')")
    EvaluationClock.withFixedClock(later) { refreshMv(mv) }
    mvDataVersion(mv) shouldBe initial
    sql("INSERT INTO invmaint_events VALUES ('b',2,TIMESTAMP '2024-02-02',false,'two')")
    refreshMv(mv)
    compactAndVacuum(s"delta.`${mvDataLocation(mv)}`")
    val compacted = mvDataVersion(mv)
    refreshMv(mv)
    mvDataVersion(mv) shouldBe compacted
    sql("INSERT INTO invmaint_events VALUES ('a',3,TIMESTAMP '2024-02-02',true,'one')")
    refreshMv(mv)
    assertMvCorrect(mv, body)
    val changes = spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", compacted + 1)
      .load(mvDataLocation(mv))
    changes.where("n=2").count() shouldBe 0L
    MvCommandHelper.withSessionConf(spark, Map(MaintenanceBuild.TestBuildKey -> "inventory-next")) {
      val count = proofs
      (1 to 2).foreach { _ =>
        ExactTextCdf.forgetProofsForTesting()
        refreshMv(mv)
        proofs shouldBe count + 1
      }
    }
  }

  it("uses the maintenance prefix, not the latest lookup, as the before image after vacuum") {
    val body = inventory("invcuts_")
    val mv   = "invcuts_days"
    compactAndVacuum("invcuts_owners")
    sql("INSERT INTO invcuts_owners VALUES ('one','second')")
    sql("ALTER TABLE invcuts_owners SET TBLPROPERTIES ('owner.note'='checked')")
    refreshMv(mv)
    assertMvCorrect(mv, body)
    val id       = spark.sessionState.sqlParser.parseTableIdentifier(mv)
    val previous = MvCatalog.lookup(spark, id).get
    val log      = DeltaTableVersion.deltaLogOption(spark, "invcuts_owners").get
    val start    = log.update()
    sql("ALTER TABLE invcuts_owners SET TBLPROPERTIES ('delta.enableChangeDataFeed'='false')")
    sql("ALTER TABLE invcuts_owners SET TBLPROPERTIES ('delta.enableChangeDataFeed'='true')")
    val end = log.update().version
    val error = intercept[IllegalArgumentException] {
      CdfCreateSnapshots.verifyChanges(log, start.metadata.id, start.version, end, allowMaintenance = true)
    }
    error.getMessage should include(s"Unverified Delta metadata or protocol change at version ${start.version + 1}")
    intercept[IllegalStateException](refreshMv(mv)).getMessage should include("INCREMENTAL STRICT")
    val rejected = MvCatalog.lookup(spark, id).get
    rejected.changeWatermarks shouldBe previous.changeWatermarks
    ClockedCdf.recordedInstant(rejected) shouldBe ClockedCdf.recordedInstant(previous)
    mvDataVersion(mv) shouldBe previous.lastVersion
  }

  it("reads the compacted lookup before a correction without moving the subscription cut or losing skipped rows") {
    val body    = inventory("invsub_")
    val mv      = "invsub_kept"
    val grouped = body.replace("invsub_owners", "(SELECT id, min(tag) tag FROM invsub_owners GROUP BY id)")
    val views   = Seq(mv -> body, "invsub_min" -> grouped)
    views.foreach { case (name, text) =>
      val policy = text
        .replace("invsub_events", "invsub_events WITH ('changeFeedMode'='log','skipChangeCommits'='true')")
        .replace("invsub_owners", "invsub_owners WITH ('changeFeedMode'='cdf','skipChangeCommits'='false')")
      sql(s"CREATE MATERIALIZED VIEW $name REFRESH POLICY INCREMENTAL STRICT AS $policy")
    }
    def files    = spark.table("invsub_owners").inputFiles.toSet
    val original = files
    sql("OPTIMIZE invsub_owners").collect()
    val maintenance = spark.newSession()
    maintenance.conf.set("spark.sql.sources.parallelPartitionDiscovery.parallelism", "1")
    val lite = if (spark.version.startsWith("4.")) " LITE" else ""
    maintenance.sql(s"VACUUM invsub_owners$lite RETAIN 168 HOURS").collect()
    val obsolete = original -- files
    obsolete should not be empty
    sql("DELETE FROM invsub_events")
    sql("UPDATE invsub_owners SET tag='revised' WHERE id='one'")
    sql("ALTER TABLE invsub_owners SET TBLPROPERTIES ('owner.note'='after correction')")
    views.foreach { case (name, text) =>
      withoutFile(obsolete.head)(refreshMv(name))
      assertMvCorrect(name, text.replace("invsub_events", "invsub_events VERSION AS OF 1"))
    }
    val meta   = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(mv)).get
    val cut    = new ObjectMapper().readTree(meta.properties(DeltaSourcePolicy.Property))
    val lookup = cut.get("sources").elements().asScala.find(_.get("name").asText().endsWith("invsub_owners")).get
    lookup.get("start_version").asLong() shouldBe 2L
    lookup.get("maintenance_ranges").toString shouldBe "[[3,5],[7,7]]"
    lookup.get("accepted_ranges").toString shouldBe "[[6,6]]"
    lookup.get("version").asLong() shouldBe 7L
  }

  private val orderedEvents = """WITH cutoff AS (SELECT current_timestamp() ts),
    |events AS (SELECT e.* FROM drivers e CROSS JOIN cutoff WHERE e.occurred <= cutoff.ts),
    |states AS (SELECT *, lead(n) OVER (PARTITION BY resource ORDER BY n) AS following FROM events)
    |""".stripMargin

  private def reorder(
      mv: String,
      mode: String,
      values: String,
      deleted: String,
      body: String,
      split: Boolean = false,
      refreshPolicy: String = "INCREMENTAL STRICT"
  ): Unit = {
    val drivers = s"${mv}_events"
    val owners  = s"${mv}_owners"
    sql(s"CREATE TABLE $drivers(resource STRING,n INT,occurred TIMESTAMP,owner STRING) USING DELTA")
    sql(s"INSERT INTO $drivers VALUES ('r',1,TIMESTAMP '2024-01-01','x'),('r',2,TIMESTAMP '2024-01-02','x')")
    sql(s"CREATE TABLE $owners(id STRING,tag STRING,pos INT) USING DELTA")
    sql(s"INSERT INTO $owners VALUES $values")
    val text   = body.replace("drivers", drivers).replace("owners", owners)
    val policy = text.replace(owners, s"$owners WITH ('changeFeedMode'='$mode','skipChangeCommits'='false')")
    sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY $refreshPolicy AS $policy")
    val table   = spark.sessionState.sqlParser.parseTableIdentifier(mv)
    def meta    = MvCatalog.lookup(spark, table).get
    val name    = MvCommandHelper.metaName(meta.name)
    def cursors = CdfWatermarkCatalog.getAll(spark, name, meta.sourceTables)
    def progress =
      (mvDataVersion(mv), meta.lastVersion, meta.properties, cursors, RetainedDeltaRows.pending(spark, name))
    def check(version: Long): Unit = {
      val micros   = DateTimeUtils.instantToMicros(ClockedCdf.recordedInstant(meta).get)
      val expected = text.replace("current_timestamp()", s"timestamp_micros($micros)")
      cursors(s"default.$owners") shouldBe version
      spark.table(mv).schema.map(f => f.name -> f.dataType) shouldBe sql(expected).schema.map(f => f.name -> f.dataType)
      assertMvCorrect(mv, expected)
    }
    check(1)

    // A single file on each side gives the same bag in two known scan orders.
    val log = DeltaTableVersion.deltaLogOption(spark, owners).get
    val old = log.update().allFiles.collect().toList
    val txn = log.startTransaction(None, None)
    val added = txn.writeFiles(spark.table(owners).coalesce(1).sortWithinPartitions("pos")).collect { case f: AddFile =>
      f.copy(dataChange = false)
    }
    old.size shouldBe 1
    added.size shouldBe 1
    txn.commit(old.map(_.removeWithTimestamp(dataChange = false)) ++ added, DeltaOperations.Optimize(Nil))
    if (split) {
      withoutFile(old.head.path)(refreshMv(mv))
      check(2)
      val cut    = new ObjectMapper().readTree(meta.properties(DeltaSourcePolicy.Property))
      val source = cut.get("sources").elements().asScala.find(_.get("name").asText().endsWith(owners)).get
      source.get("maintenance_ranges").toString shouldBe "[[2,2]]"
      source.get("accepted_ranges").size() shouldBe 0
    }
    sql(s"DELETE FROM $owners WHERE tag='$deleted'")
    if (!split) {
      // The signed deletion still needs its CDC file or compacted log preimage.
      val cdc      = log.getChanges(3L, failOnDataLoss = true).next()._2.collectFirst { case f: AddCDCFile => f.path }
      val required = cdc.filter(_ => mode == "cdf").getOrElse(added.head.path)
      val before   = progress
      withoutFile(required) {
        intercept[FileNotFoundException](refreshMv(mv)).getMessage should include(new Path(required).getName)
      }
      progress shouldBe before
    }
    withoutFile(old.head.path)(refreshMv(mv))
    check(3)
  }

  private val firstLookup = orderedEvents +
    """SELECT coalesce(resource,'-') k, n, following, o.tag FROM states s
      |LEFT JOIN (SELECT id, first(tag) tag FROM owners GROUP BY id) o ON s.owner=o.id""".stripMargin

  it("keeps the recorded FIRST lookup across a reordered compaction and log deletion") {
    reorder("invfirst", "log", "('x','A',2),('x','B',1)", "A", firstLookup, refreshPolicy = "INCREMENTAL")
  }

  it("compares the reordered FIRST lookup before advancing a maintenance-only cut") {
    reorder("invsplit", "cdf", "('x','A',2),('x','B',1)", "A", firstLookup, split = true, refreshPolicy = "INCREMENTAL")
  }

  it("keeps a shared scalar sum across a reordered compaction and CDF deletion") {
    reorder(
      "invscalar",
      "cdf",
      "('x','1e16',3),('x','-1e16',1),('x','1',2)",
      "1",
      orderedEvents.replace("ORDER BY n)", "ORDER BY n, struct(*))") +
        """, amounts AS (SELECT * FROM owners)
        |SELECT coalesce(resource,'-') k, n, following, o.tag, b.total FROM states s
        |LEFT JOIN amounts o ON s.resource=o.id
        |CROSS JOIN (SELECT CAST(SUM(CAST(tag AS DOUBLE)) AS BIGINT) total FROM amounts) b""".stripMargin
    )
  }

  it("keeps the tied clocked lookup winner across a reordered compaction and CDF deletion") {
    reorder(
      "invtied",
      "cdf",
      "('x','A',2),('x','B',1)",
      "A",
      """WITH ranked AS (SELECT *, row_number() OVER (PARTITION BY resource ORDER BY n) AS pos FROM drivers),
        |names AS (SELECT *, row_number() OVER (PARTITION BY length(tag) ORDER BY id) AS rn FROM owners)
        |SELECT d.resource, d.pos, o.tag, current_timestamp() AS checked FROM ranked d
        |LEFT JOIN (SELECT id,tag FROM names WHERE rn=1) o ON d.owner=o.id""".stripMargin,
      refreshPolicy = "INCREMENTAL"
    )
  }

  it("skips a clocked lookup only when both the driving input and the stored result are empty") {
    sql("CREATE TABLE events0(id STRING, n INT, occurred TIMESTAMP, deleted BOOLEAN, owner STRING) USING DELTA")
    sql("CREATE TABLE owners0(id STRING, tag STRING) USING DELTA")
    val text = query.replace("inventory_events", "events0").replace("inventory_owners", "owners0")
    sql(
      s"CREATE MATERIALIZED VIEW days0 USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true') PARTITIONED BY (k) REFRESH POLICY INCREMENTAL STRICT AS $text"
    )
    def check(): Unit = {
      refreshMv("days0")
      assertMvCorrect("days0", text)
    }
    def skips = RefreshProfileCatalog
      .scanAll(spark)
      .count(r => r.viewName.endsWith("days0") && r.stepName == "clocked_empty_driver")
    sql("INSERT INTO owners0 VALUES ('alpha','a')")
    val start = mvDataVersion("days0")
    check()
    mvDataVersion("days0") shouldBe start
    if (spark.version.startsWith("4.")) skips shouldBe 1
    val before = skips
    sql("INSERT INTO events0 VALUES ('A',1,TIMESTAMP '2024-01-01 09:00:00',false,'alpha')")
    check()
    sql("DELETE FROM events0")
    check()
    skips shouldBe before
    check()
    if (spark.version.startsWith("4.")) skips shouldBe before + 1
  }

  it("keeps a future clock contribution when a skipped delete empties the physical driver") {
    val day = LocalDate.now(ZoneOffset.UTC).plusDays(3)
    val mv  = "inventory_kept_days"
    spark.sql(
      "CREATE TABLE inventory_kept_events(id STRING, n INT, occurred TIMESTAMP, deleted BOOLEAN, owner STRING) USING DELTA"
    )
    sql("CREATE TABLE inventory_kept_owners(id STRING, tag STRING) USING DELTA")
    sql(s"INSERT INTO inventory_kept_events VALUES ('A',1,TIMESTAMP '$day 09:00:00',false,'alpha')")
    sql("INSERT INTO inventory_kept_owners VALUES ('alpha','kept')")
    val text = query
      .replace("inventory_events", "inventory_kept_events WITH ('changeFeedMode'='log','skipChangeCommits'='true')")
      .replace("inventory_owners", "inventory_kept_owners")
    sql(s"CREATE MATERIALIZED VIEW $mv PARTITIONED BY (k) REFRESH POLICY INCREMENTAL STRICT AS $text")
    sql("DELETE FROM inventory_kept_events")
    refreshMv(mv)

    // Move only the evaluation clock. The accepted event should enter the window without another commit.
    val meta     = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(mv)).get
    val analyzed = sql(meta.querySql).queryExecution.analyzed
    val at       = day.atTime(10, 0).toInstant(ZoneOffset.UTC)
    val program  = ClockedCdf.prepare(spark, meta.querySql, analyzed, meta.sourceTables, at, sourceLocal = true).get
    val previous = program.previous(meta.properties)
    val schemas  = MvCommandHelper.collectSourceSchemas(analyzed)._2
    val physical = CdfCreateSnapshots.capture(spark, meta.sourceTables, schemas, Nil, program.plan.frozen)
    val target   = DeltaLog.forTable(spark, meta.location).update()
    val cut =
      DeltaInputs.collect(
        spark,
        meta,
        analyzed,
        physical,
        Some(DateTimeUtils.instantToMicros(previous)),
        program,
        target
      )
    cut.intervals shouldBe empty
    target.numOfFiles shouldBe 0L
    val inputs = ClockedCdf.Inputs(
      spark,
      meta,
      previous,
      cut.pinned,
      cut.active,
      b => cut.feeds(b.baseTable),
      cut.insertOnly,
      _ => false
    )
    def update(input: ClockedCdf.Inputs) =
      program.changes(input, target).collect { case change: ClockedCdf.Update => change }.get
    if (spark.version.startsWith("4.")) update(inputs.copy(pinned = physical)).step shouldBe "clocked_empty_driver"
    val change = update(inputs)
    CommandLocalState.withDmlBypass(change.write())
    assertMvCorrect(mv, s"SELECT sha2('a',256) AS k, DATE '$day' AS day, 1 AS n, 'kept' AS tag")
    change.step should not be "clocked_empty_driver"
  }

  it("replaces only affected event partitions across inserts, retractions, lookup duplicates and clock boundaries") {
    sql(
      "CREATE TABLE inventory_events(id STRING, n INT, occurred TIMESTAMP, deleted BOOLEAN, owner STRING) USING DELTA"
    )
    sql("CREATE TABLE inventory_owners(id STRING, tag STRING) USING DELTA")
    val future = LocalDate.now(ZoneOffset.UTC).plusDays(3)
    sql(s"""INSERT INTO inventory_events VALUES
           | ('A',1,TIMESTAMP '2024-01-01 09:00:00',false,'alpha'),
           | (' a ',2,TIMESTAMP '2024-01-03 11:00:00',false,'alpha'),
           | ('b',3,TIMESTAMP '2024-01-01 00:00:00',false,'beta'),
           | (NULL,4,TIMESTAMP '2024-01-04 00:00:00',false,NULL),
           | ('still',5,TIMESTAMP '2024-01-06 13:00:00',false,'gamma'),
           | ('later',6,TIMESTAMP '$future 12:00:00',false,'gamma')""".stripMargin)
    sql("INSERT INTO inventory_owners VALUES ('alpha','a'),('gamma','unchanged')")
    val policy = "REFRESH POLICY INCREMENTAL STRICT"
    // The inventory repair refuses these shapes, and with clock windows off STRICT refuses them as before.
    spark.conf.set(FeatureGate.ClockWindowEnabledKey, "false")
    try
      for (
        unsupported <- Seq(
          query.replace("sha2(lower(trim(x.id)),256)", "sha2(x.id,256)"),
          query.replace("LEFT JOIN inventory_owners", "FULL JOIN inventory_owners"),
          query.replace("AS k, days.day", "AS k, current_timestamp() AS rendered, days.day")
        )
      ) {
        sql(unsupported).schema.nonEmpty shouldBe true
        intercept[Exception](sql(s"CREATE MATERIALIZED VIEW unsupported_inventory $policy AS $unsupported"))
        spark.catalog.tableExists("unsupported_inventory") shouldBe false
      }
    finally spark.conf.unset(FeatureGate.ClockWindowEnabledKey)
    sql(s"CREATE MATERIALIZED VIEW inventory_days $policy AS $query")
    val table    = spark.sessionState.sqlParser.parseTableIdentifier("inventory_days")
    def metadata = MvCatalog.lookup(spark, table).get
    metadata.refreshType shouldBe RefreshTypeCode.WindowPartition
    val counts = "SELECT n, count(*) cnt FROM inventory_days GROUP BY n"
    sql(s"CREATE MATERIALIZED VIEW inventory_counts $policy AS $counts")
    def check(): Unit = {
      val start = mvDataVersion("inventory_days")
      refreshMv("inventory_days")
      assertMvCorrect("inventory_days", query)
      mvDataVersion("inventory_days") shouldBe start + 1
      val feed = spark.read
        .format("delta")
        .option("readChangeFeed", "true")
        .option("startingVersion", start + 1)
        .load(mvDataLocation("inventory_days"))
      feed.where("n = 5").count() shouldBe 0L
      refreshMv("inventory_counts")
      assertMvCorrect("inventory_counts", counts)
    }
    sql("INSERT INTO inventory_events VALUES ('a',7,TIMESTAMP '2024-01-02 00:00:00',true,'alpha')")
    check()
    sql("UPDATE inventory_events SET id='B' WHERE n=2")
    sql("DELETE FROM inventory_events WHERE n IN (4,7)")
    sql("INSERT INTO inventory_owners VALUES ('beta','b'), ('beta','b')")
    check()
    sql("DELETE FROM inventory_owners WHERE id='beta'")
    check()
    val start = mvDataVersion("inventory_days")
    refreshMv("inventory_days")
    mvDataVersion("inventory_days") shouldBe start

    // Drive the same typed update across explicit instants without sleeping or
    // changing the session clock. No source commits occur during this sequence.
    val schemas = metadata.sourceTables.map(t => t -> spark.table(t).schema).toMap
    def move(meta: MvMetadata, to: Instant, local: Boolean = false): MvMetadata = {
      val name     = MvCommandHelper.metaName(meta.name)
      val analyzed = sql(meta.querySql).queryExecution.analyzed
      val program  = ClockedCdf.prepare(spark, meta.querySql, analyzed, meta.sourceTables, to).get
      val update = program
        .refresh(spark, meta, schemas, Nil, Map.empty, insertOnly = false)
        .collect { case u: ClockedCdf.Update => u }
        .get
      update.step shouldBe (if (local) "clocked_window_local_calendar" else "clocked_window_partition")
      CommandLocalState.withDmlBypass(update.write())
      val reference = meta.querySql.replace("current_timestamp()", s"timestamp_seconds(${to.getEpochSecond})")
      assertMvCorrect(name, reference)
      meta.copy(lastVersion = mvDataVersion(name), properties = meta.properties ++ program.state)
    }
    val morning  = move(metadata, future.atTime(11, 0).toInstant(ZoneOffset.UTC))
    val noon     = move(morning, future.atTime(12, 0).toInstant(ZoneOffset.UTC), local = true)
    val midnight = move(noon, future.plusDays(1).atStartOfDay().toInstant(ZoneOffset.UTC))
    move(midnight, future.atTime(11, 59).toInstant(ZoneOffset.UTC))

    // Neither a sparse calendar nor one starting after the first event
    // permits removal of the calendar join, even within the same day.
    for (
      (name, other) <- Seq(
        "inventory_sparse_days"  -> query.replace("lo,to_date(hi),interval 1 day", "lo,to_date(hi),interval 2 days"),
        "inventory_shifted_days" -> query.replace("min(to_date(occurred))", "min(date_add(to_date(occurred),1))")
      )
    ) {
      sql(s"CREATE MATERIALIZED VIEW $name $policy AS $other")
      val baseline = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(name)).get
      val atNoon   = move(baseline, future.atTime(12, 0).toInstant(ZoneOffset.UTC))
      move(atNoon, future.atTime(12, 1).toInstant(ZoneOffset.UTC))
    }
  }
}
