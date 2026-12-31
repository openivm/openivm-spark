package org.openivm.spark.commands

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.apache.hadoop.fs.Path
import org.apache.spark.OpenIvmCostCountBus
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.scheduler.{SparkListener, SparkListenerTaskEnd}
import org.apache.spark.sql.Row
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{AppendStateTargetIndexStore, FeatureGate}
import org.openivm.spark.common.rocksdb.OpenIvmRocksDBRegistry
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.time.LocalDate
import java.util.concurrent.atomic.AtomicLong

object AppendStateTargetIndexSpec {
  final case class ReadMetrics(rows: Long, tasks: Long)
}

class AppendStateTargetIndexSpec extends IvmParitySpecBase("append-state-target-index") with CdfMode {
  import AppendStateTargetIndexSpec.ReadMetrics
  override protected def sparkMaster: String = "local[2]"
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey                             -> "true",
    FeatureGate.StateSyncAsyncEnabledKey                      -> "false",
    FeatureGate.DeltaAutoCompactKey                           -> "false",
    FeatureGate.AppendStateEnabledKey                         -> "true",
    "spark.databricks.delta.stats.collect"                    -> "true",
    "spark.databricks.delta.merge.deletionVectors.persistent" -> "true",
    "spark.openivm.delta.enableDeletionVectors"               -> "true",
    "spark.sql.session.timeZone"                              -> "UTC"
  )

  private val json    = new ObjectMapper()
  private val hash    = "6b1d3f5a7c9e0b2d4f6a8c0e1d3f5b7a"
  private val options = "WITH ('changeFeedMode'='log','skipChangeCommits'='true')"

  private def create(view: String, query: String): Unit =
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
        s"REFRESH POLICY INCREMENTAL STRICT AS $query"
    ).collect()

  private def refresh(view: String): JsonNode = {
    val receipt = sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()
    json.readTree(RefreshEvidence.evidence(spark, view, receipt.getString(4)))
  }

  private def shape(evidence: JsonNode): String = {
    val node = evidence.path("append_state")
    if (node.path("applied").asBoolean(false)) node.path("shape").asText()
    else s"kept:${node.path("reason").asText()}"
  }

  private def withGate[A](enabled: Boolean)(body: => A): A = {
    spark.conf.set(FeatureGate.AppendStateEnabledKey, enabled.toString)
    try body
    finally spark.conf.unset(FeatureGate.AppendStateEnabledKey)
  }

  private def readMetrics(body: => Unit): ReadMetrics = {
    val sc    = spark.sparkContext
    val rows  = new AtomicLong()
    val tasks = new AtomicLong()
    val listener = new SparkListener {
      override def onTaskEnd(event: SparkListenerTaskEnd): Unit = {
        tasks.incrementAndGet()
        Option(event.taskMetrics).foreach(metrics => rows.addAndGet(metrics.inputMetrics.recordsRead))
      }
    }
    OpenIvmCostCountBus.drain(sc)
    sc.addSparkListener(listener)
    try {
      body
      OpenIvmCostCountBus.drain(sc)
      ReadMetrics(rows.get(), tasks.get())
    } finally sc.removeSparkListener(listener)
  }

  private def query(source: String, ranked: Boolean): String =
    if (ranked)
      s"SELECT k,v FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY k ORDER BY v DESC, struct(*)) AS rn " +
        s"FROM $source $options) WHERE rn=1"
    else s"SELECT k,COUNT(*) AS n,MAX(v) AS v FROM $source $options GROUP BY k"

  it("declines cold 1.2M-row seeds and keeps warm 40K appends exact") {
    Seq(false, true).foreach { ranked =>
      val kind       = if (ranked) "ranked" else "grouped"
      val source     = s"apti_large_${kind}_src"
      val mainView   = s"apti_large_${kind}_main"
      val fastView   = s"apti_large_${kind}_index"
      val definition = query(source, ranked)
      sql(
        s"CREATE TABLE $source USING DELTA AS SELECT CAST(id AS BIGINT) AS k, CAST(id AS BIGINT) AS v " +
          "FROM range(1200000)"
      ).collect()
      create(mainView, definition)
      create(fastView, definition)

      sql(
        s"INSERT INTO $source SELECT CASE WHEN id < 20000 THEN CAST(id AS BIGINT) " +
          "ELSE CAST(1200000 + id - 20000 AS BIGINT) END, CAST(2000000 + id AS BIGINT) FROM range(40000)"
      ).collect()
      val coldBaseline = withGate(false) {
        readMetrics { shape(refresh(mainView)) shouldBe "kept:disabled" }
      }
      val coldIndexed = withGate(true) {
        readMetrics { shape(refresh(fastView)) shouldBe kind }
      }
      val viewKey = MvCommandHelper.metaName(TableIdentifier(fastView, None))
      AppendStateTargetIndexStore.manifest(spark, viewKey) shouldBe None
      withClue(s"$kind cold baseline=$coldBaseline indexed=$coldIndexed; ") {
        coldIndexed.rows should be <= coldBaseline.rows
        coldIndexed.tasks should be <= coldBaseline.tasks
      }

      val expected       = definition.replace(options, "")
      val maintenanceSql = s"ALTER MATERIALIZED VIEW $fastView REBUILD APPEND STATE INDEX FOR KEYS (k)"
      sql(maintenanceSql).collect()
      val manifest = AppendStateTargetIndexStore.manifest(spark, viewKey).map(_.toVector)
      manifest shouldBe defined
      sql(maintenanceSql).collect()
      AppendStateTargetIndexStore.manifest(spark, viewKey).map(_.toVector) shouldBe manifest
      assertMvCorrect(mainView, expected)
      assertMvCorrect(fastView, expected)

      sql(
        s"INSERT INTO $source SELECT CASE WHEN id < 20000 THEN CAST(id AS BIGINT) " +
          "ELSE CAST(1240000 + id - 20000 AS BIGINT) END, CAST(3000000 + id AS BIGINT) FROM range(40000)"
      ).collect()
      val warmBaseline = withGate(false) {
        readMetrics { shape(refresh(mainView)) shouldBe "kept:disabled" }
      }
      val warmIndexed = withGate(true) {
        readMetrics { shape(refresh(fastView)) shouldBe kind }
      }
      withClue(s"$kind warm baseline=$warmBaseline indexed=$warmIndexed; ") {
        warmBaseline.rows should be > 2000000L
        warmIndexed.rows should be < warmBaseline.rows * 4L / 5L
        warmIndexed.tasks should be < warmBaseline.tasks
      }
      assertMvCorrect(mainView, expected)
      assertMvCorrect(fastView, expected)
    }
  }

  it("refuses to publish an index manifest past the located write commit") {
    val source = "apti_version_fence_src"
    val view   = "apti_version_fence_mv"
    val definition =
      s"SELECT k,COUNT(*) AS n,MAX(v) AS v FROM $source $options GROUP BY k"
    sql(
      s"CREATE TABLE $source USING DELTA AS SELECT CAST(id AS BIGINT) AS k, CAST(id AS BIGINT) AS v " +
        "FROM range(4)"
    ).collect()
    create(view, definition)
    val location = mvDataLocation(view)
    val schema   = spark.sql(definition.replace(options, "")).schema
    val log      = DeltaLog.forTable(spark, new Path(location))
    val head     = log.update()
    val viewKey  = MvCommandHelper.metaName(TableIdentifier(view, None))
    AppendStateTargetIndex.seedForMaintenance(spark, viewKey, location, head, schema, Seq("k")) shouldBe true

    def row(k: Long, v: Long) =
      spark.createDataFrame(spark.sparkContext.parallelize(Seq(Row(k, 1L, v)), 1), schema)
    val changed = AppendStateTargetIndex.changedKeys(row(99L, 999L), Seq("k")).get
    val token   = AppendStateTargetIndex.lookupTokenAt(spark, viewKey, location, head, schema, Seq("k"), changed).get
    val originalPaths = head.allFiles.collect().map(_.path).toSet

    row(99L, 999L).write.format("delta").mode("append").save(location)
    val indexedCommit = log.update()
    val indexedFiles  = indexedCommit.allFiles.collect().filterNot(file => originalPaths.contains(file.path)).toSeq
    indexedFiles should not be empty
    val receipt = IndexedLocatedReplace.IndexedCommitReceipt(
      head.metadata.id,
      indexedCommit.version,
      Set.empty,
      indexedFiles
    )
    row(1000L, 1000L).write.format("delta").mode("append").save(location)
    val latest = log.update()
    latest.version shouldBe head.version + 2L

    AppendStateTargetIndex.update(
      spark,
      viewKey,
      location,
      head,
      latest,
      schema,
      Seq("k"),
      changed,
      token,
      receipt
    ) shouldBe false
    AppendStateTargetIndex.isReadyAt(spark, viewKey, head, schema, Seq("k")) shouldBe true
    AppendStateTargetIndex.isReadyAt(spark, viewKey, latest, schema, Seq("k")) shouldBe false
  }

  it("falls back to the unchanged merge for dense touches without extra target work") {
    Seq(false, true).foreach { ranked =>
      val kind       = if (ranked) "ranked" else "grouped"
      val source     = s"apti_dense_${kind}_src"
      val mainView   = s"apti_dense_${kind}_main"
      val fastView   = s"apti_dense_${kind}_index"
      val definition = query(source, ranked)
      sql(
        s"CREATE TABLE $source USING DELTA AS SELECT CAST(id AS BIGINT) AS k, CAST(id AS BIGINT) AS v " +
          "FROM range(128)"
      ).collect()
      create(mainView, definition)
      create(fastView, definition)
      sql(s"INSERT INTO $source VALUES (0, 1000)").collect()
      withGate(false) { shape(refresh(mainView)) shouldBe "kept:disabled" }
      withGate(true) { shape(refresh(fastView)) shouldBe kind }
      val targetHead = DeltaLog.forTable(spark, new Path(mvDataLocation(fastView))).update()
      AppendStateTargetIndex.belowTouchLimit(targetHead, 128L) shouldBe false
      sql("INSERT INTO " + source + " SELECT id, 2000 + id FROM range(128)").collect()

      val baseline = withGate(false) {
        readMetrics { shape(refresh(mainView)) shouldBe "kept:disabled" }
      }
      val indexed = withGate(true) {
        readMetrics { shape(refresh(fastView)) shouldBe kind }
      }
      withClue(s"$kind baseline=$baseline indexed=$indexed; ") {
        indexed.rows should be <= baseline.rows
        indexed.tasks should be <= baseline.tasks
      }
      val expected = definition.replace(options, "")
      assertMvCorrect(mainView, expected)
      assertMvCorrect(fastView, expected)
    }
  }

  it("reopens the persisted secondary index and fences ordered ranges by target version") {
    val source = "apti_ordered_src"
    val view   = "apti_ordered_mv"
    sql(s"CREATE TABLE $source (k BIGINT, d DATE, ts TIMESTAMP) USING DELTA")
    sql(
      s"INSERT INTO $source " +
        "SELECT CAST(id + 1 AS BIGINT), date_add(DATE '2026-01-01', CAST(id AS INT)), " +
        "CAST(date_add(DATE '2026-01-01', CAST(id AS INT)) AS TIMESTAMP) FROM range(128)"
    ).collect()
    val definition =
      s"SELECT k,MAX(d) AS d,MAX(ts) AS ts,COUNT(*) AS n FROM $source $options GROUP BY k"
    create(view, definition)
    val location = mvDataLocation(view)
    val head     = DeltaLog.forTable(spark, new Path(location)).update()
    val schema   = spark.sql(definition.replace(options, "")).schema
    val viewKey  = MvCommandHelper.metaName(TableIdentifier(view, None))
    val startDay = LocalDate.parse("2026-01-01").toEpochDay.toInt
    val expected = Set(2L, 3L, 4L)
    val lookupKeys = AppendStateTargetIndex
      .changedKeys(spark.read.format("delta").load(location).where("k IN (1, 2)").select("k"), Seq("k"))
      .get
    val absentKey = AppendStateTargetIndex.changedKeys(spark.sql("SELECT CAST(9999 AS BIGINT) AS k"), Seq("k")).get

    AppendStateTargetIndexStore.seedPage(spark, viewKey, Vector[Byte](99), Seq(Array[Byte](99) -> Array[Byte](1)))
    AppendStateTargetIndexStore.manifest(spark, viewKey) shouldBe None
    AppendStateTargetIndex.seedForMaintenance(spark, viewKey, location, head, schema, Seq("k"), Some("d")) shouldBe true
    val located =
      AppendStateTargetIndex.lookupAt(spark, viewKey, location, head, schema, Seq("k"), lookupKeys, Some("d")).get
    located should have size 2
    AppendStateTargetIndex
      .lookupAt(spark, viewKey, location, head, schema, Seq("k"), lookupKeys ++ absentKey, Some("d"))
      .map(_.size) shouldBe Some(2)
    located.foreach { entry =>
      entry.row should not be empty
      entry.file should not be empty
      entry.position should be >= 0L
    }
    def indexedKeys(entries: Vector[AppendStateTargetIndex.Entry]): Set[Long] =
      AppendStateTargetIndex.frame(spark, schema, entries).select("k").collect().map(_.getLong(0)).toSet
    val dates = AppendStateTargetIndex
      .range(
        spark,
        viewKey,
        location,
        head,
        schema,
        Seq("k"),
        "d",
        Some(AppendStateTargetIndex.DateBound(startDay + 1)),
        Some(AppendStateTargetIndex.DateBound(startDay + 4))
      )
      .get
    indexedKeys(dates) shouldBe expected

    val timestampViewKey = s"${viewKey}_timestamp"
    AppendStateTargetIndex.seedForMaintenance(
      spark,
      timestampViewKey,
      location,
      head,
      schema,
      Seq("k"),
      Some("ts")
    ) shouldBe true
    AppendStateTargetIndex.seedForMaintenance(spark, viewKey, location, head, schema, Seq("k")) shouldBe true
    val dayMicros = 86400000000L
    def timestamps = AppendStateTargetIndex
      .range(
        spark,
        timestampViewKey,
        location,
        head,
        schema,
        Seq("k"),
        "ts",
        Some(AppendStateTargetIndex.TimestampBound((startDay + 1L) * dayMicros)),
        Some(AppendStateTargetIndex.TimestampBound((startDay + 4L) * dayMicros))
      )
      .get
    indexedKeys(timestamps) shouldBe expected
    OpenIvmRocksDBRegistry.closeAll()
    indexedKeys(timestamps) shouldBe expected

    sql(s"INSERT INTO $source VALUES (6, DATE '2026-01-06', TIMESTAMP '2026-01-06 00:00:00')").collect()
    withGate(true) { shape(refresh(view)) shouldBe "grouped" }
    assertMvCorrect(view, definition.replace(options, ""))
    val next = DeltaLog.forTable(spark, new Path(location)).update()
    AppendStateTargetIndex.seedForMaintenance(spark, viewKey, location, next, schema, Seq("k"), Some("d")) shouldBe true
    AppendStateTargetIndex
      .lookupAt(spark, viewKey, location, next, schema, Seq("k"), lookupKeys, Some("d"))
      .map(_.size) shouldBe Some(2)
    AppendStateTargetIndex.range(
      spark,
      viewKey,
      location,
      head,
      schema,
      Seq("k"),
      "d",
      None,
      Some(AppendStateTargetIndex.DateBound(startDay + 4))
    ) shouldBe None
    indexedKeys(
      AppendStateTargetIndex
        .range(
          spark,
          viewKey,
          location,
          next,
          schema,
          Seq("k"),
          "d",
          None,
          Some(AppendStateTargetIndex.DateBound(startDay + 7))
        )
        .get
    ) shouldBe Set(1L, 2L, 3L, 4L, 5L, 6L, 7L)
  }

  it("rebuilds the sole DATE index after equality-only append updates") {
    val source = "apti_single_date_src"
    val view   = "apti_single_date_mv"
    sql(s"CREATE TABLE $source (k BIGINT, d DATE) USING DELTA")
    sql(s"INSERT INTO $source SELECT CAST(id AS BIGINT), DATE '2026-01-01' FROM range(100)").collect()
    val definition = s"SELECT k,MAX(d) AS d FROM $source $options GROUP BY k"
    create(view, definition)
    val initialLocation = mvDataLocation(view)
    val initialHead     = DeltaLog.forTable(spark, new Path(initialLocation)).update()
    val initialSchema   = spark.sql(definition.replace(options, "")).schema
    val indexView       = MvCommandHelper.metaName(TableIdentifier(view, None))
    AppendStateTargetIndex.seedForMaintenance(
      spark,
      indexView,
      initialLocation,
      initialHead,
      initialSchema,
      Seq("k")
    ) shouldBe true
    sql(s"INSERT INTO $source VALUES (1, DATE '2026-01-03'), (2, DATE '2026-01-04')").collect()
    withGate(true) { shape(refresh(view)) shouldBe "grouped" }

    val location = mvDataLocation(view)
    val head     = DeltaLog.forTable(spark, new Path(location)).update()
    val schema   = spark.sql(definition.replace(options, "")).schema
    val fromDay  = LocalDate.parse("2026-01-03").toEpochDay.toInt
    AppendStateTargetIndex.seedForMaintenance(spark, indexView, location, head, schema, Seq("k")) shouldBe true
    val entries = AppendStateTargetIndex
      .range(
        spark,
        MvCommandHelper.metaName(TableIdentifier(view, None)),
        location,
        head,
        schema,
        Seq("k"),
        "d",
        Some(AppendStateTargetIndex.DateBound(fromDay)),
        None
      )
      .get
    entries should have size 2
    assertMvCorrect(view, definition.replace(options, ""))
  }

  it("reopens the persisted target index after RocksDB handles close") {
    val source = "apti_restart_src"
    val view   = "apti_restart_mv"
    sql(s"CREATE TABLE $source USING DELTA AS SELECT CAST(id AS BIGINT) AS k, CAST(id AS BIGINT) AS v FROM range(128)")
      .collect()
    val definition = s"SELECT k,COUNT(*) AS n,MAX(v) AS v FROM $source $options GROUP BY k"
    create(view, definition)
    sql(s"INSERT INTO $source VALUES (128, 128), (129, 129)").collect()
    withGate(true) { shape(refresh(view)) shouldBe "grouped" }
    OpenIvmRocksDBRegistry.closeAll()
    sql(s"INSERT INTO $source VALUES (130, 130), (131, 131)").collect()
    withGate(true) { shape(refresh(view)) shouldBe "grouped" }
    assertMvCorrect(view, definition.replace(options, ""))
  }
}
