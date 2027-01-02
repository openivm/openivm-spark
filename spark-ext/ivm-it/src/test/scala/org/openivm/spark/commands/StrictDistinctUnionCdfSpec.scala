package org.openivm.spark.commands

import java.io.File
import java.net.URI

import org.apache.spark.OpenIvmCostCountBus
import org.apache.spark.scheduler.{SparkListener, SparkListenerEvent, SparkListenerTaskEnd}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.execution.SparkPlanInfo
import org.apache.spark.sql.execution.ui.{SparkListenerSQLAdaptiveExecutionUpdate, SparkListenerSQLExecutionStart}
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.functions.{collect_set, expr}
import org.openivm.spark.common.{CdfWatermarkCatalog, DeltaTableVersion, FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import scala.collection.mutable

class StrictDistinctUnionCdfSpec extends IvmParitySpecBase("strict-distinct-union") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")

  private val hash   = "0123456789abcdef0123456789abcdef"
  private val props  = s"TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash')"
  private val strict = s"$props REFRESH POLICY INCREMENTAL STRICT"
  private def guarded(view: String) =
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()

  // Correlate task updates with the outer DISTINCT and the joins feeding its partial aggregates.
  // A filter above DISTINCT or a sparse MERGE alone does not bound the defining calculation.
  private def check(view: String, query: String, keys: Long, owners: Long, deletes: Long, inserts: Long): Unit = {
    val version = mvDataVersion(view)
    val groups  = mutable.Set.empty[Long]
    val inputs  = mutable.Set.empty[Long]
    val rows    = mutable.Map.empty[Long, Long].withDefaultValue(0L)
    val listener = new SparkListener {
      def output(p: SparkPlanInfo): Option[Long] =
        p.metrics.find(_.name == "number of output rows").map(_.accumulatorId)
      def beforeDistinct(p: SparkPlanInfo): Unit = {
        if (p.nodeName.endsWith("Join")) inputs ++= output(p)
        else if (!p.nodeName.endsWith("Aggregate") && (p.children.size == 1 || p.nodeName == "Union"))
          p.children.foreach(beforeDistinct)
      }
      def visit(p: SparkPlanInfo, nested: Boolean = false): Unit = {
        val aggregate = p.nodeName.endsWith("Aggregate")
        if (aggregate && p.simpleString.contains("functions=[]")) {
          if (!nested) groups ++= output(p)
          p.children.foreach(beforeDistinct)
        }
        p.children.foreach(visit(_, nested || aggregate))
      }
      override def onOtherEvent(event: SparkListenerEvent): Unit = event match {
        case s: SparkListenerSQLExecutionStart          => visit(s.sparkPlanInfo)
        case s: SparkListenerSQLAdaptiveExecutionUpdate => visit(s.sparkPlanInfo)
        case _                                          => ()
      }
      override def onTaskEnd(e: SparkListenerTaskEnd): Unit =
        if (e.taskInfo.successful)
          e.taskInfo.accumulables.foreach { a =>
            if (a.name.contains("number of output rows")) a.update.foreach(n => rows(a.id) += n.toString.toLong)
          }
    }
    val sc = spark.sparkContext
    OpenIvmCostCountBus.drain(sc)
    sc.addSparkListener(listener)
    val receipt =
      try {
        val row = guarded(view)
        OpenIvmCostCountBus.drain(sc)
        row
      } finally sc.removeSparkListener(listener)
    assertMvCorrect(view, query)
    val after = mvDataVersion(view)
    val changes =
      if (after == version) Map.empty[String, Long]
      else
        spark.read
          .format("delta")
          .option("readChangeFeed", "true")
          .option("startingVersion", version + 1)
          .load(mvDataLocation(view))
          .groupBy("_change_type")
          .count()
          .collect()
          .map(r => r.getString(0) -> r.getLong(1))
          .toMap
    val output  = groups.toVector.flatMap(rows.get)
    val reached = inputs.toVector.map(rows)
    withClue(s"DISTINCT output=$output, input=$reached, CDF=$changes: ") {
      receipt.getAs[String]("outcome") shouldBe "incremental_executed"
      if (keys == 0L) (output ++ reached).sum shouldBe 0L
      else {
        output should not be empty
        output.max shouldBe keys
        reached should not be empty
        reached.sum shouldBe owners
      }
      changes shouldBe Map("delete" -> deletes, "insert" -> inserts).filter(_._2 != 0)
      after shouldBe version + (if (deletes + inserts == 0) 0 else 1)
    }
  }

  it("scopes derived DISTINCT tuples to changes in the independent arm, the reused input or both") {
    Seq("sdu_parcels", "sdu_crates").foreach { t =>
      sql(s"CREATE TABLE ${t}_raw (i INT,code STRING,alt STRING,units BIGINT,title STRING,shade STRING) USING DELTA")
      sql(s"""INSERT INTO ${t}_raw SELECT i,CONCAT('p',i),CONCAT('q',i),i*10,CONCAT('t',i),
        | IF(i=3,NULL,'red') FROM (SELECT id % 7 AS i FROM range(8))""".stripMargin)
      sql(s"CREATE MATERIALIZED VIEW $t $strict AS SELECT * FROM ${t}_raw")
    }
    val view = "sdu_labels"
    val query = """WITH lanes AS (
      | SELECT 'front' AS lane,code AS item,title,'box' AS kind,shade,
      | CAST(units AS INT) AS qty,CAST(units / 10 AS INT) AS packs,'none' AS note
      | FROM sdu_parcels WHERE code IS NOT NULL
      | UNION ALL
      | SELECT 'back','-','fixed','bin','-',CAST(units AS INT),CAST(NULL AS INT),alt FROM sdu_parcels WHERE alt IS NOT NULL
      | UNION ALL
      | SELECT 'side',code,title,'box',shade,CAST(units AS INT),CAST(units / 10 AS INT),'none'
      | FROM sdu_crates WHERE code IS NOT NULL
      |), labels AS (
      |SELECT DISTINCT lane,item,title,kind,shade,qty,packs,note,
      | CASE WHEN lane='back' THEN CONCAT_WS(':',note,COALESCE(CAST(qty AS STRING),'?'))
      | ELSE CONCAT_WS(':',COALESCE(title,'?'),COALESCE(shade,'?'),CAST(qty AS STRING)) END AS caption
      |FROM lanes)
      |SELECT * FROM labels""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW $view $strict AS $query")
    val meta = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get
    meta.refreshTypeName shouldBe "GROUP_RECOMPUTE"
    assertMvCorrect(view, query)
    val copy = """SELECT lane,item,title,qty,caption FROM sdu_labels WHERE lane='side'
                 |UNION ALL SELECT lane,item,title,qty,caption FROM sdu_labels WHERE lane<>'side'""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW sdu_copy $strict AS $copy")

    sql("UPDATE sdu_crates_raw SET title='edited' WHERE i=3")
    refreshMv("sdu_crates")
    check(view, query, keys = 2, owners = 1, deletes = 1, inserts = 1)
    refreshMv("sdu_copy")
    assertMvCorrect("sdu_copy", copy)

    sql("UPDATE sdu_parcels_raw SET units=units+1 WHERE i=2")
    refreshMv("sdu_parcels")
    check(view, query, keys = 4, owners = 2, deletes = 2, inserts = 2)

    sql("UPDATE sdu_parcels_raw SET units=units+10,code=NULL WHERE i=1")
    sql("UPDATE sdu_crates_raw SET title=NULL WHERE i=4")
    refreshMv("sdu_parcels")
    refreshMv("sdu_crates")
    check(view, query, keys = 5, owners = 2, deletes = 3, inserts = 2)
    refreshMv("sdu_copy")
    assertMvCorrect("sdu_copy", copy)

    sql("UPDATE sdu_crates_raw SET i=33 WHERE i=3")
    refreshMv("sdu_crates")
    // The view reads no `i`, so the crate's two images cancel and no tuple is derived (#544).
    check(view, query, keys = 0, owners = 0, deletes = 0, inserts = 0)
    guarded(view).getAs[String]("outcome") shouldBe "no_pending_deltas"
  }

  it("keeps a nullable tuple owned by an unchanged arm until its last copy disappears") {
    sql("CREATE TABLE sdu_first (code STRING,qty INT) USING DELTA")
    sql("CREATE TABLE sdu_second (code STRING,qty BIGINT) USING DELTA")
    sql("INSERT INTO sdu_first VALUES ('blue',1)")
    sql("INSERT INTO sdu_second VALUES ('BLUE',NULL),('red',2)")
    val query = """WITH u AS (SELECT * FROM sdu_first UNION ALL SELECT * FROM sdu_second),
                  |d AS (SELECT DISTINCT LOWER(code) AS item,qty FROM u) SELECT * FROM d""".stripMargin
    val view = "sdu_shared"
    sql(s"CREATE MATERIALIZED VIEW $view $strict AS $query")
    sql("INSERT INTO sdu_first VALUES ('blue',NULL)")
    check(view, query, keys = 1, owners = 2, deletes = 0, inserts = 0)
    sql("DELETE FROM sdu_first WHERE qty IS NULL")
    check(view, query, keys = 1, owners = 1, deletes = 0, inserts = 0)
    guarded(view).getAs[String]("outcome") shouldBe "no_pending_deltas"
    sql("DELETE FROM sdu_second WHERE qty IS NULL")
    check(view, query, keys = 1, owners = 0, deletes = 1, inserts = 0)
  }

  it("uses public snapshot changes across both policy boundaries of a plain UNION input") {
    Seq("sdu_left", "sdu_right").foreach { t =>
      sql(s"CREATE TABLE ${t}_raw (code STRING, qty INT) USING DELTA")
      sql(s"INSERT INTO ${t}_raw VALUES ('shared',1),('$t',2),('stable',3)")
      sql(s"CREATE MATERIALIZED VIEW $t $strict AS SELECT * FROM ${t}_raw")
    }
    val view = "sdu_boundary"
    val body = """WITH u AS (SELECT * FROM sdu_left UNION ALL SELECT * FROM sdu_right),
                 |d AS (SELECT DISTINCT LOWER(code) AS item,qty FROM u) SELECT * FROM d""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW $view $strict AS $body")
    sql("UPDATE sdu_right_raw SET code='new' WHERE code='sdu_right'")
    sql("ALTER MATERIALIZED VIEW sdu_right SET REFRESH POLICY FULL")
    check(view, body, keys = 2, owners = 1, deletes = 1, inserts = 1)

    sql("DELETE FROM sdu_right_raw WHERE code='shared'")
    sql("ALTER MATERIALIZED VIEW sdu_right SET REFRESH POLICY INCREMENTAL STRICT")
    sql("UPDATE sdu_left_raw SET qty=4 WHERE code='sdu_left'")
    refreshMv("sdu_left")
    def meta = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get
    def cut  = (mvDataVersion(view), meta.changeWatermarks, CdfWatermarkCatalog.getAll(spark, view, meta.sourceTables))
    val before = cut
    val zone   = "spark.sql.session.timeZone"
    val other  = if (spark.conf.get(zone) == "UTC") "Asia/Tokyo" else "UTC"
    MvCommandHelper.withSessionConf(spark, Map(zone -> other)) {
      intercept[WindowPartitionKeys.Unproven](guarded(view)).getMessage should include("Restore the baseline")
      cut shouldBe before
    }
    check(view, body, keys = 3, owners = 2, deletes = 1, inserts = 1)
    guarded(view).getAs[String]("outcome") shouldBe "no_pending_deltas"
  }

  /** Refreshes `view`, which must equal `query` and differ from its earlier version by exactly its change feed, while
    * the files `unread` are gone.
    */
  private def changesOf(view: String, query: String, unread: Seq[File] = Nil): Map[String, Long] = {
    def gone(file: File) = new File(file.getPath + ".gone")
    def stored(version: Long) =
      spark.read.format("delta").option("versionAsOf", version).load(mvDataLocation(view))
    val version = mvDataVersion(view)
    val before  = stored(version)
    unread.foreach(f => f.renameTo(gone(f)) shouldBe true)
    val receipt =
      try guarded(view)
      finally unread.foreach(f => gone(f).renameTo(f) shouldBe true)
    assertMvCorrect(view, query)
    if (mvDataVersion(view) == version) Map.empty
    else {
      receipt.getAs[String]("reason") shouldBe "group_recompute_keys"
      mvDataVersion(view) shouldBe version + 1
      val feed = spark.read
        .format("delta")
        .option("readChangeFeed", "true")
        .option("startingVersion", version + 1)
        .load(mvDataLocation(view))
      def rows(kind: String) = feed.where(feed("_change_type") === kind).select(before.columns.map(feed(_)).toSeq: _*)
      val after              = before.exceptAll(rows("delete")).unionAll(rows("insert"))
      after.exceptAll(stored(version + 1)).count() shouldBe 0L
      stored(version + 1).exceptAll(after).count() shouldBe 0L
      feed.groupBy("_change_type").count().collect().map(r => r.getString(0) -> r.getLong(1)).toMap
    }
  }

  it("replaces only the rows that differ below a projection of a UNION of partitioned history") {
    val meters = Seq("sdu_meter_a", "sdu_meter_b", "sdu_meter_c")
    // Each code has twenty readings in every meter, which a repair by code alone would all write again.
    meters.zipWithIndex.foreach { case (t, n) =>
      sql(s"CREATE TABLE $t (code STRING, units INT, zone STRING, seen TIMESTAMP) USING DELTA")
      sql(s"""INSERT INTO $t SELECT concat('c', id % 50), CAST(id AS INT), IF(id % 5 = 0, NULL, concat('a b/', id % 3, '%')),
             |timestamp_seconds(1700000000 + (id % 10) * 86400 + $n) FROM range(1000)""".stripMargin)
    }
    val query =
      s"""WITH readings AS (${meters.map(t => s"SELECT * FROM $t").mkString(" UNION ")})
         |SELECT CAST(code AS STRING) AS code, CAST(units AS INT) AS units, zone, CAST(seen AS TIMESTAMP) AS seen,
         |  DATE_FORMAT(CAST(seen AS TIMESTAMP), 'yyyyMMdd') AS day FROM readings""".stripMargin
    sql(
      s"CREATE MATERIALIZED VIEW sdu_readings $props PARTITIONED BY (day, zone) REFRESH POLICY INCREMENTAL STRICT AS $query"
    )
    def files = DeltaLog.forTable(spark, mvDataLocation("sdu_readings")).update().allFiles.collect().toSeq

    sql("UPDATE sdu_meter_a SET units = -units WHERE units IN (3, 4, 5)")
    sql("UPDATE sdu_meter_b SET code = 'moved' WHERE units = 8")
    sql("DELETE FROM sdu_meter_b WHERE units = 6")
    sql("INSERT INTO sdu_meter_c VALUES (NULL, NULL, NULL, NULL), (NULL, NULL, NULL, NULL)")
    // A second copy of a row in its own meter and one in another, which the view shows once.
    sql("INSERT INTO sdu_meter_a SELECT * FROM sdu_meter_a WHERE units = 7")
    sql("INSERT INTO sdu_meter_b SELECT DISTINCT * FROM sdu_meter_a WHERE units = 7")
    changesOf("sdu_readings", query) shouldBe Map("delete" -> 5L, "insert" -> 5L)
    files.exists(_.deletionVector != null) shouldBe true
    sql("DELETE FROM sdu_meter_a WHERE units = 7")
    changesOf("sdu_readings", query) shouldBe Map.empty

    // Maintenance moves the rows of the partitions that have several files by now.
    val before = files.map(_.path).toSet
    sql(s"OPTIMIZE delta.`${mvDataLocation("sdu_readings")}`")
    files.map(_.path).toSet should not be before
    sql("DELETE FROM sdu_meter_b WHERE units IN (7, 8)")
    sql("DELETE FROM sdu_meter_c WHERE code IS NULL")
    changesOf("sdu_readings", query) shouldBe Map("delete" -> 4L)
  }

  it("reads only the days that a change to a UNION partitioned by day touches and divides a large one") {
    val meters = Seq("sdu_daily_a", "sdu_daily_b")
    val query =
      s"""SELECT CAST(code AS STRING) AS code, CAST(units AS INT) AS units, CAST(seen AS TIMESTAMP) AS seen,
         |  DATE_FORMAT(CAST(seen AS TIMESTAMP), 'yyyyMMdd') AS day
         |FROM (${meters.map(t => s"SELECT * FROM $t").mkString(" UNION ")}) readings""".stripMargin
    // The files of the view and its inputs that hold no row of `days`, counted from the first.
    def without(days: Long*): Seq[File] =
      (mvDataLocation("sdu_daily") +: meters.map(t => DeltaLog.forTable(spark, TableIdentifier(t)).dataPath.toString))
        .flatMap { path =>
          val rows = spark.read.format("delta").load(path)
          rows
            .groupBy(rows.col("_metadata.file_path"))
            .agg(collect_set(expr("coalesce((unix_seconds(seen) - 1700000000) div 86400, -1)")))
            .collect()
            .filter(_.getSeq[Long](1).forall(d => d >= 0L && !days.contains(d)))
            .map(r => new File(new URI(r.getString(0))))
        }
    // A table of more than one split is read by the files that its statistics leave.
    val skipping = Map("spark.databricks.delta.stats.collect" -> "true", "spark.sql.files.maxPartitionBytes" -> "4KB")
    MvCommandHelper.withSessionConf(spark, skipping) {
      meters.zipWithIndex.foreach { case (t, n) =>
        sql(s"CREATE TABLE $t (code STRING, units INT, seen TIMESTAMP) USING DELTA")
        sql(s"""INSERT INTO $t SELECT /*+ REPARTITION_BY_RANGE(8, seen) */ concat('c', id % 5), CAST(id AS INT),
               |timestamp_seconds(1700000000 + (id % 8) * 86400 + $n) AS seen FROM range(160)""".stripMargin)
      }
      sql(
        s"CREATE MATERIALIZED VIEW sdu_daily $props PARTITIONED BY (day) REFRESH POLICY INCREMENTAL STRICT AS $query"
      )
      sql("UPDATE sdu_daily_a SET units = -1 WHERE units = 9")
      sql("UPDATE sdu_daily_b SET seen = seen + INTERVAL 4 DAYS WHERE units = 2")
      sql("INSERT INTO sdu_daily_b VALUES ('late', 1, NULL)")
      val others = without(1, 2, 6)
      others.size should be >= 15
      changesOf("sdu_daily", query, others) shouldBe Map("delete" -> 2L, "insert" -> 3L)
      sql("DELETE FROM sdu_daily_b WHERE seen IS NULL")
      changesOf("sdu_daily", query, without()) shouldBe Map("delete" -> 1L)
    }

    sql(
      "INSERT INTO sdu_daily_a SELECT concat('n', id), CAST(id AS INT), timestamp_seconds(1700691200 + id) FROM range(20000)"
    )
    val shuffles = Map(
      "spark.sql.shuffle.partitions"                    -> "4",
      "spark.sql.adaptive.enabled"                      -> "true",
      "spark.sql.adaptive.coalescePartitions.enabled"   -> "false",
      "spark.sql.adaptive.advisoryPartitionSizeInBytes" -> "32KB"
    )
    MvCommandHelper.withSessionConf(spark, shuffles)(changesOf("sdu_daily", query)) shouldBe Map("insert" -> 20000L)
    val files = DeltaLog.forTable(spark, mvDataLocation("sdu_daily")).update().allFiles.collect()
    files.groupBy(_.partitionValues("day")).values.map(_.length).max should be > 1
  }

  Seq("INT" -> Seq("0", "1", "3", "6", "NULL"), "DOUBLE" -> Seq("0.0D", "-0.0D", "double('NaN')", "3.0D", "NULL"))
    .foreach { case (kind, amounts) =>
      it(s"equals a recompute where a projection shows different rows of a UNION as equal ones, each with one $kind") {
        val mixed = s"sdu_mixed_$kind"
        val arms  = Seq("a", "b", "c").map(arm => s"${mixed}_$arm")
        arms.foreach(t => sql(s"CREATE TABLE $t (code STRING, n STRING, amount $kind) USING DELTA"))
        val query =
          s"""WITH mixed AS (
             |  SELECT * FROM ${arms(0)} UNION SELECT * FROM ${arms(1)} UNION SELECT code, n, amount % 2 FROM ${arms(2)}
             |)
             |SELECT lower(code) AS code, trim(n) AS n, amount FROM mixed WHERE n <> 'x' OR n IS NULL""".stripMargin
        val random                = new scala.util.Random(20270102L)
        def pick(values: String*) = values(random.nextInt(values.size))
        def row =
          s"(${pick("'a'", "'A'", "'a '", "'b'", "NULL")}, ${pick("'1'", "'01'", "' 1'", "'2'", "'x'", "NULL")}, " +
            s"${pick(amounts: _*)})"
        arms.foreach(t => sql(s"INSERT INTO $t VALUES ${Seq.fill(12)(row).mkString(", ")}"))
        sql(s"CREATE MATERIALIZED VIEW $mixed $strict AS $query")
        var changed = 0
        (1 to 8).foreach { _ =>
          (0 to random.nextInt(3)).foreach { _ =>
            val arm = arms(random.nextInt(3))
            sql(random.nextInt(4) match {
              case 0 => s"DELETE FROM $arm WHERE n <=> ${pick("'1'", "'01'", "'2'", "NULL")}"
              case 1 =>
                s"UPDATE $arm SET code = ${pick("'a'", "'A'", "NULL")} WHERE amount <=> ${pick("0", "3", "NULL")}"
              case _ => s"INSERT INTO $arm VALUES $row, $row"
            })
          }
          // A view that shows a DOUBLE keeps the earlier repair, which writes every row of a changed first column.
          if (kind == "INT") changed += changesOf(mixed, query).size.min(1)
          else {
            guarded(mixed)
            assertMvCorrect(mixed, query)
          }
        }
        if (kind == "INT") changed should be > 3
      }
    }

  it("does not mistake an advanced secondary cursor for an unchanged arm") {
    sql("CREATE TABLE sdu_offset (k STRING) USING DELTA")
    sql("INSERT INTO sdu_offset VALUES ('red')")
    val query = """WITH u AS (SELECT k FROM sdu_offset UNION ALL SELECT UPPER(k) AS k FROM sdu_offset),
                  |d AS (SELECT DISTINCT TRIM(k) AS item FROM u) SELECT * FROM d""".stripMargin
    val view = "sdu_guard"
    sql(s"CREATE MATERIALIZED VIEW $view $strict AS $query")
    val id     = spark.sessionState.sqlParser.parseTableIdentifier(view)
    val meta   = MvCatalog.lookup(spark, id).get
    val source = meta.sourceTables.head
    sql("INSERT INTO sdu_offset VALUES ('green')")
    CdfWatermarkCatalog.put(spark, view, source, DeltaTableVersion.requireLatest(spark, source))
    val version = mvDataVersion(view)
    intercept[IllegalStateException](guarded(view)).getMessage should include("watermark")
    mvDataVersion(view) shouldBe version
    MvCatalog.lookup(spark, id).get.changeWatermarks shouldBe meta.changeWatermarks
  }

  it("applies a covered overwrite incrementally but rejects a gap in a UNION feed") {
    sql("CREATE TABLE sdu_changes (k STRING) USING DELTA")
    sql("INSERT INTO sdu_changes VALUES ('blue')")
    val query = """WITH u AS (SELECT k FROM sdu_changes UNION ALL SELECT UPPER(k) AS k FROM sdu_changes),
                  |d AS (SELECT DISTINCT TRIM(k) AS item FROM u) SELECT * FROM d""".stripMargin
    val view = "sdu_repair"
    sql(s"CREATE MATERIALIZED VIEW $view $strict AS $query")
    spark.conf.set(FeatureGate.StrictRepairEnabledKey, "true")
    try {
      sql("INSERT OVERWRITE TABLE sdu_changes VALUES ('yellow')")
      guarded(view).getAs[String]("outcome") shouldBe "incremental_executed"
      assertMvCorrect(view, query)
      val version = mvDataVersion(view)
      sql("ALTER TABLE sdu_changes SET TBLPROPERTIES ('delta.enableChangeDataFeed'='false')")
      sql("UPDATE sdu_changes SET k='red'")
      sql("ALTER TABLE sdu_changes SET TBLPROPERTIES ('delta.enableChangeDataFeed'='true')")
      intercept[IllegalStateException](guarded(view)).getMessage should include("INCREMENTAL STRICT")
      mvDataVersion(view) shouldBe version
    } finally spark.conf.unset(FeatureGate.StrictRepairEnabledKey)
  }

  it("checks the projected UNION baseline before a direct append after AUTO promotion") {
    restartSpark(extraSparkConf + (DistinctPresence.SignedProjectionEnabledKey -> "true"))
    val zone = "spark.sql.session.timeZone"
    MvCommandHelper.withSessionConf(spark, Map(zone -> "UTC")) {
      val view   = "sdu_promoted"
      val tables = Seq("sdu_promo_a", "sdu_promo_b")
      tables.foreach { t =>
        sql(s"CREATE TABLE $t (id INT, stamp TIMESTAMP, label STRING) USING DELTA")
        sql(s"INSERT INTO $t VALUES (1,TIMESTAMP '2026-01-01 12:00:00Z','fixed')")
      }
      val body = """WITH arms AS (
                   | SELECT 'front' AS lane,id,stamp,label FROM sdu_promo_a WHERE id IS NOT NULL
                   | UNION ALL SELECT 'back',id,stamp,label FROM sdu_promo_a WHERE label IS NOT NULL
                   | UNION ALL SELECT 'side',id,stamp,label FROM sdu_promo_b WHERE id IS NOT NULL
                   |), labels AS (
                   | SELECT DISTINCT lane,id,CAST(stamp AS DATE) AS d,LOWER(label) AS item FROM arms
                   |) SELECT * FROM labels""".stripMargin
      sql(s"CREATE MATERIALIZED VIEW $view $props AS $body")
      val id   = spark.sessionState.sqlParser.parseTableIdentifier(view)
      def meta = MvCatalog.lookup(spark, id).get
      def cut = (mvDataVersion(view), meta.changeWatermarks, CdfWatermarkCatalog.getAll(spark, view, meta.sourceTables))
      meta.refreshTypeName shouldBe "GROUP_RECOMPUTE"
      meta.properties should contain key (WindowPartitionKeys.SettingsKey)
      sql("INSERT INTO sdu_promo_b VALUES (2,TIMESTAMP '2026-01-03 00:30:00Z','late')")
      MvCommandHelper.withSessionConf(spark, Map(zone -> "America/Los_Angeles")) {
        val receipt = guarded(view)
        (receipt.getAs[String]("outcome"), receipt.getAs[String]("reason")) shouldBe
          (("full_refresh_executed", "sql_settings_changed"))
        assertMvCorrect(view, body)
      }
      meta.properties should contain key (WindowPartitionKeys.SettingsKey)
      sql(s"ALTER MATERIALIZED VIEW $view SET REFRESH POLICY INCREMENTAL STRICT")
      def append(i: Int): Unit =
        tables.foreach(t => sql(s"INSERT INTO $t VALUES ($i,TIMESTAMP '2026-01-05 12:00:00Z','other')"))
      append(3)
      val before = cut
      intercept[WindowPartitionKeys.Unproven](guarded(view)).getMessage should include("spark.sql.session.timeZone")
      cut shouldBe before

      sql(s"ALTER MATERIALIZED VIEW $view SET REFRESH POLICY FULL")
      sql(s"ALTER MATERIALIZED VIEW $view SET REFRESH POLICY INCREMENTAL STRICT")
      append(4)
      guarded(view).getAs[String]("reason") shouldBe "cdf_distinct_union_append"
      assertMvCorrect(view, body)
    }
  }

  it("repairs FLOAT and DOUBLE payloads under a shared nullable UNION key") {
    restartSpark(extraSparkConf + ("spark.openivm.refresh.groupProjectionAffectedKeys.enabled" -> "true"))
    Seq("sdu_first_mv", "sdu_second_mv").foreach { t =>
      sql(s"CREATE TABLE ${t}_raw (code STRING, n INT) USING DELTA")
      sql(s"INSERT INTO ${t}_raw VALUES (NULL,1),('$t',9)")
      sql(s"CREATE MATERIALIZED VIEW $t $strict AS SELECT * FROM ${t}_raw")
    }
    val view = "sdu_amounts"
    // A rowid alias keeps the public initial load rather than hidden floating-point sign counts.
    val body = """WITH u AS (SELECT * FROM sdu_first_mv UNION ALL SELECT * FROM sdu_second_mv),
                 |d AS (SELECT DISTINCT code AS rowid,CAST(n AS FLOAT) AS f,CAST(n AS DOUBLE) AS amount FROM u)
                 |SELECT rowid AS code, f, amount FROM d""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW $view $strict AS $body")
    def change(dml: String): Unit = {
      sql(dml)
      refreshMv("sdu_second_mv")
      guarded(view).getAs[String]("reason") shouldBe "group_recompute_keys"
      assertMvCorrect(view, body)
    }
    change("UPDATE sdu_second_mv_raw SET n=2 WHERE n=1")
    val version = mvDataVersion(view)
    change("INSERT INTO sdu_second_mv_raw VALUES (NULL,1)")
    change("DELETE FROM sdu_second_mv_raw WHERE n=1")
    mvDataVersion(view) shouldBe version
    change("DELETE FROM sdu_second_mv_raw WHERE n=2")
    guarded(view).getAs[String]("outcome") shouldBe "no_pending_deltas"
  }

  it("maintains FLOAT and DOUBLE DISTINCT UNION counts behind a public rowid alias") {
    restartSpark(extraSparkConf + ("spark.openivm.refresh.groupProjectionAffectedKeys.enabled" -> "true"))
    Seq("sdu_rowid_left", "sdu_rowid_right").foreach { t =>
      sql(s"CREATE TABLE ${t}_raw (code STRING, n DOUBLE) USING DELTA")
      sql(s"INSERT INTO ${t}_raw VALUES (NULL,CAST('-0.0' AS DOUBLE)),(NULL,CAST('NaN' AS DOUBLE)),('$t',9)")
      sql(s"CREATE MATERIALIZED VIEW $t $strict AS SELECT * FROM ${t}_raw")
    }
    val view = "sdu_rowid_amounts"
    val body =
      """WITH u AS (SELECT * FROM sdu_rowid_left UNION ALL SELECT * FROM sdu_rowid_right)
        |, d AS (SELECT DISTINCT code AS rowid, CAST(n AS FLOAT) AS f, CAST(n AS DOUBLE) AS amount FROM u)
        |SELECT * FROM d""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW $view $strict AS $body")
    assertMvCorrect(view, body)
    def change(dml: String): String = {
      sql(dml)
      refreshMv("sdu_rowid_right")
      val reason = guarded(view).getAs[String]("reason")
      assertMvCorrect(view, body)
      reason
    }
    change("UPDATE sdu_rowid_right_raw SET n=2 WHERE n=0") shouldBe "union_group_keys"
    change("INSERT INTO sdu_rowid_right_raw VALUES (NULL,CAST('-0.0' AS DOUBLE))")
    change("DELETE FROM sdu_rowid_right_raw WHERE isnan(n)")
    change("DELETE FROM sdu_rowid_right_raw WHERE n=2")
  }

  for (position <- Seq("projection", "filter")) {
    it(s"cancels corrected source images before the DISTINCT UNION $position") {
      restartSpark(
        extraSparkConf ++ Map(
          "spark.openivm.refresh.groupProjectionAffectedKeys.enabled" -> "true",
          "spark.sql.ansi.enabled"                                    -> "true"
        )
      )
      val view  = s"sdu_cast_$position"
      val left  = s"${view}_left"
      val right = s"${view}_right"
      Seq(left, right).foreach { t =>
        sql(s"CREATE TABLE ${t}_raw (code STRING, n INT) USING DELTA")
        sql(s"INSERT INTO ${t}_raw VALUES (NULL,1),('$t',9)")
        sql(s"CREATE MATERIALIZED VIEW $t $strict AS SELECT * FROM ${t}_raw")
      }
      val qty   = if (position == "projection") ", CAST(n AS SMALLINT) AS qty" else ""
      val where = if (position == "filter") "WHERE CAST(n AS SMALLINT) > 0" else ""
      val body = s"""WITH u AS (SELECT * FROM $left UNION ALL SELECT * FROM $right),
                    |d AS (SELECT DISTINCT code AS rowid, CAST(n AS FLOAT) AS f, CAST(n AS DOUBLE) AS amount$qty
                    |      FROM u $where) SELECT * FROM d""".stripMargin
      sql(s"CREATE MATERIALIZED VIEW $view $strict AS $body")
      def publish(n: Int): Unit = {
        sql(s"UPDATE ${right}_raw SET n=$n WHERE code IS NULL")
        refreshMv(right)
      }
      publish(40000)
      publish(2)
      guarded(view).getAs[String]("outcome") shouldBe "incremental_executed"
      assertMvCorrect(view, body)

      val id   = spark.sessionState.sqlParser.parseTableIdentifier(view)
      def meta = MvCatalog.lookup(spark, id).get
      def cut = (mvDataVersion(view), meta.changeWatermarks, CdfWatermarkCatalog.getAll(spark, view, meta.sourceTables))
      val before = cut
      publish(40000)
      sql(s"INSERT INTO ${right}_raw VALUES (NULL,40000)")
      refreshMv(right)
      val failure = intercept[Exception](guarded(view))
      Iterator.iterate[Throwable](failure)(_.getCause).takeWhile(_ != null).exists { e =>
        Option(e.getMessage).exists(_.contains("CAST_OVERFLOW"))
      } shouldBe true
      cut shouldBe before

      sql(s"UPDATE ${right}_raw SET n=3 WHERE code IS NULL")
      sql(s"ALTER MATERIALIZED VIEW $right SET REFRESH POLICY FULL")
      guarded(view).getAs[String]("outcome") shouldBe "incremental_executed"
      assertMvCorrect(view, body)
      guarded(view).getAs[String]("outcome") shouldBe "no_pending_deltas"
    }
  }
}
