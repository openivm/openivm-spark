package org.openivm.spark.commands

import org.apache.spark.sql.{DataFrame, SparkSessionExtensions}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.expressions.Alias
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, Project}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.delta.commands.cdc.CDCReader
import org.apache.spark.sql.execution.datasources.{HadoopFsRelation, LogicalRelation}
import org.openivm.spark.common.{
  CdfChangeBatch,
  CollectedChangeFeed,
  DeltaSourceChanges,
  DeltaTableVersion,
  FeatureGate,
  MvCatalog,
  MvProjectionSource,
  RefreshTypeCode
}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.net.URI
import java.nio.file.{Files, Paths}

/** Models Microsoft Fabric's Delta reader, which expands a batch `readChangeFeed` read during analysis instead of
  * planning a `DeltaCDFRelation`. As measured in Fabric, a range without change files leaves only an empty schema
  * anchor (`LogicalRDD`); otherwise the anchor is unioned with the change-file scans (`CdcAddFileIndex`, ...).
  */
class NativeCdfReaderTestExtensions extends (SparkSessionExtensions => Unit) {
  override def apply(extensions: SparkSessionExtensions): Unit =
    extensions.injectPostHocResolutionRule { session =>
      new Rule[LogicalPlan] {
        override def apply(plan: LogicalPlan): LogicalPlan =
          plan.transformUp { case scan: LogicalRelation =>
            scan.relation match {
              case feed: CDCReader.DeltaCDFRelation if feed.startingVersion.nonEmpty && feed.endingVersion.nonEmpty =>
                val snapshot = feed.snapshotWithSchemaMode.snapshot
                val changes = CDCReader
                  .changesToBatchDF(
                    snapshot.deltaLog,
                    feed.startingVersion.get,
                    feed.endingVersion.get,
                    session,
                    readSchemaSnapshot = Some(snapshot)
                  )
                  .queryExecution
                  .analyzed
                Project(
                  scan.output.map(a => Alias(changes.output.find(_.name == a.name).get, a.name)(exprId = a.exprId)),
                  changes
                )
              case _ => scan
            }
          }
      }
    }
}

/** A guarded refresh reads the CDF range it collected from that snapshot, whatever relation the engine plans for a
  * bounded `readChangeFeed` read. Fabric run 4 failed here after maintenance left VACUUM-only ranges.
  */
class NativeCdfReaderSpec extends IvmParitySpecBase("native-cdf-reader") with CdfMode {
  private val Hash = "0123456789abcdef0123456789abcdef"

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    AppendOnlyProjection.EnabledKey      -> "true"
  )

  private def session(native: Boolean): Unit = {
    val engine = if (native) Seq(classOf[NativeCdfReaderTestExtensions].getName) else Nil
    val extensions =
      Seq("io.delta.sql.DeltaSparkSessionExtension", "org.openivm.spark.OpenIvmSparkExtensions") ++ engine
    restartSpark(extraSparkConf + ("spark.sql.extensions" -> extensions.mkString(",")))
  }

  private def create(mv: String, query: String): Unit =
    sql(
      s"CREATE MATERIALIZED VIEW $mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$Hash') " +
        s"REFRESH POLICY INCREMENTAL STRICT AS $query"
    )

  private def guardedRefresh(mv: String): String =
    sql(s"REFRESH MATERIALIZED VIEW $mv EXPECT QUERY HASH '$Hash' IF EXISTS").head().getAs[String]("outcome")

  // Maintenance commits VACUUM START and VACUUM END only. Returns the version before them.
  private def vacuum(location: String): Long = {
    val before = DeltaTableVersion.latest(spark, location)
    val lite   = if (spark.version.startsWith("4.")) " LITE" else ""
    spark.newSession().sql(s"VACUUM delta.`$location`$lite RETAIN 168 HOURS").collect()
    DeltaTableVersion.latest(spark, location) shouldBe before + 2L
    before
  }

  private def location(table: String): String =
    DeltaTableVersion.requireSnapshot(spark, table).deltaLog.dataPath.toString

  // The leaves the session's reader plans for a bounded change-feed read.
  private def readerLeaves(location: String, start: Long): Seq[String] =
    spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", start)
      .option("endingVersion", DeltaTableVersion.latest(spark, location))
      .load(location)
      .queryExecution
      .analyzed
      .collectLeaves()
      .map {
        case scan: LogicalRelation =>
          scan.relation match {
            case files: HadoopFsRelation => files.location.getClass.getSimpleName
            case other                   => other.getClass.getSimpleName
          }
        case leaf => leaf.getClass.getSimpleName
      }

  for (native <- Seq(false, true)) {
    it(s"refreshes a filtered projection of a view after VACUUM-only and data ranges (native reader: $native)") {
      session(native)
      val prefix                     = if (native) "ncr_pn" else "ncr_po"
      val (events, observations, mv) = (s"${prefix}_events", s"${prefix}_obs", s"${prefix}_arc")
      sql(s"CREATE TABLE $events (event_name STRING, operation STRING, tracking STRING, failures BIGINT) USING DELTA")
      sql(
        s"INSERT INTO $events VALUES ('MiLinkOperation', ' create ', 't1', 0), ('MiLinkOperation', 'failover', '', 1)," +
          " ('Other', 'create', 't3', 2), ('MiLinkOperation', 'delete', 't4', 3)"
      )
      sql(s"CREATE MATERIALIZED VIEW $observations AS SELECT event_name, operation, tracking, failures FROM $events")
      val query =
        s"""WITH normalized AS (
           |  SELECT event_name, NULLIF(TRIM(operation), '') AS operation, NULLIF(TRIM(tracking), '') AS tracking,
           |         CAST(failures AS INT) AS failures
           |  FROM $observations
           |)
           |SELECT * FROM normalized
           |WHERE event_name = 'MiLinkOperation' AND tracking IS NOT NULL AND operation IN ('create', 'failover')""".stripMargin
      create(mv, query)
      MvCatalog.lookup(spark, TableIdentifier(mv)).get.refreshType shouldBe RefreshTypeCode.SimpleProjection

      val source = location(observations)
      val cut    = vacuum(source)
      vacuum(mvDataLocation(mv))
      if (native) readerLeaves(source, cut + 1L) shouldBe Seq("LogicalRDD")
      guardedRefresh(mv) should not be "no_pending_deltas"
      assertMvCorrect(mv, query)

      sql(s"INSERT INTO $events VALUES ('MiLinkOperation', 'failover', 't5', 4), ('MiLinkOperation', 'create', '', 5)")
      refreshMv(observations)
      if (native) readerLeaves(source, cut + 3L) should contain("CdcAddFileIndex")
      guardedRefresh(mv) shouldBe "incremental_executed"
      assertMvCorrect(mv, query)

      sql(s"UPDATE $events SET tracking = 't2' WHERE tracking = ''")
      sql(s"DELETE FROM $events WHERE tracking = 't1'")
      refreshMv(observations)
      guardedRefresh(mv) shouldBe "incremental_executed"
      assertMvCorrect(mv, query)
    }

    it(s"refreshes a ranked join after VACUUM-only and data ranges (native reader: $native)") {
      session(native)
      val prefix              = if (native) "ncr_wn" else "ncr_wo"
      val (changes, seed, mv) = (s"${prefix}_changes", s"${prefix}_seed", s"${prefix}_current")
      sql(
        s"CREATE TABLE $changes (event_id STRING, event_time TIMESTAMP, natural_key STRING, tpid STRING, " +
          "customer_name STRING) USING DELTA"
      )
      sql(s"CREATE TABLE $seed (tp_id STRING, classifications STRING) USING DELTA")
      sql(s"INSERT INTO $seed VALUES ('100', 'SQL600'), ('200', 'other')")
      sql(
        s"INSERT INTO $changes VALUES ('e1', TIMESTAMP '2026-12-01 00:00:00', 'k1', '100', 'one')," +
          " ('e2', TIMESTAMP '2026-12-02 00:00:00', 'k1', '100', 'one renamed')," +
          " ('e3', TIMESTAMP '2026-12-01 00:00:00', 'k2', '200', 'two')"
      )
      val query =
        s"""WITH ranked AS (
           |  SELECT event_id, event_time, natural_key, tpid, customer_name,
           |         ROW_NUMBER() OVER (PARTITION BY natural_key ORDER BY event_time DESC NULLS LAST,
           |                            event_id ASC NULLS LAST, struct(*)) AS selection_rank
           |  FROM $changes
           |),
           |priority AS (
           |  SELECT DISTINCT NULLIF(TRIM(CAST(tp_id AS STRING)), '') AS tpid
           |  FROM $seed
           |  WHERE UPPER(TRIM(classifications)) = 'SQL600'
           |)
           |SELECT c.natural_key, c.event_time AS selected_event_time, c.tpid, c.customer_name,
           |       (p.tpid IS NOT NULL) AS is_top_customer
           |FROM ranked AS c
           |LEFT JOIN priority AS p ON c.tpid = p.tpid
           |WHERE c.selection_rank = 1""".stripMargin
      create(mv, query)

      val source = location(changes)
      val cut    = vacuum(source)
      if (native) readerLeaves(source, cut + 1L) shouldBe Seq("LogicalRDD")
      guardedRefresh(mv) should not be "no_pending_deltas"
      assertMvCorrect(mv, query)

      sql(
        s"INSERT INTO $changes VALUES ('e4', TIMESTAMP '2026-12-03 00:00:00', 'k2', '100', 'two moved')," +
          " ('e5', TIMESTAMP '2026-12-01 00:00:00', 'k3', '300', 'three')"
      )
      if (native) readerLeaves(source, cut + 3L) should contain("CdcAddFileIndex")
      guardedRefresh(mv) shouldBe "incremental_executed"
      assertMvCorrect(mv, query)

      sql(s"DELETE FROM $changes WHERE event_id = 'e2'")
      guardedRefresh(mv) shouldBe "incremental_executed"
      assertMvCorrect(mv, query)
    }
  }

  it("reads a collected range like Delta's change-feed reader and refuses a replaced or altered table") {
    session(native = false)
    val (table, path) = ("ncr_feed", s"$warehouseDir/ncr_feed_shared")
    sql(s"CREATE TABLE $table (id INT, label STRING) USING DELTA LOCATION '$path'")
    sql(s"INSERT INTO $table VALUES (1, 'one'), (2, 'two')")
    sql(s"UPDATE $table SET label = 'TWO' WHERE id = 2")
    sql(s"DELETE FROM $table WHERE id = 1")
    val end  = DeltaTableVersion.requireSnapshot(spark, table)
    val feed = CollectedChangeFeed.read(spark, table, 1L, end)
    val delta = spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", 1L)
      .option("endingVersion", end.version)
      .table(table)
    feed.schema.fieldNames shouldBe delta.schema.fieldNames
    feed.exceptAll(delta).count() shouldBe 0L
    delta.exceptAll(feed).count() shouldBe 0L
    feed.count() should be > 0L

    sql(s"ALTER TABLE $table ADD COLUMNS (note STRING)")
    intercept[IllegalArgumentException](CollectedChangeFeed.read(spark, table, 1L, end)).getMessage should
      include(s"schema changed after version ${end.version}")

    spark.sql(s"DROP TABLE $table")
    deleteDir(new java.io.File(path))
    sql(s"CREATE TABLE $table (id INT, label STRING) USING DELTA LOCATION '$path'")
    (1 to 4).foreach(i => sql(s"INSERT INTO $table VALUES ($i, 'replaced')"))
    intercept[DeltaSourceChanges.RecreatedTable](feed.select("label").collect()).recorded shouldBe end.metadata.id
    intercept[IllegalArgumentException](CollectedChangeFeed.read(spark, table, 1L, end)).getMessage should
      include(s"collected ${end.metadata.id}")
  }

  it("keeps the original text of both images through a projected collected cut") {
    session(native = false)
    val table = "ncr_bytes"
    sql(s"CREATE TABLE $table (id INT, label STRING, tag STRING) USING DELTA")
    sql(s"INSERT INTO $table VALUES (1, CAST(X'80' AS STRING), NULL),(2, 'keep', 'a')")
    sql(s"UPDATE $table SET label = CAST(X'EFBFBD' AS STRING) WHERE id = 1")
    val end = DeltaTableVersion.requireSnapshot(spark, table)
    sql(s"INSERT INTO $table VALUES (3,'late','b')")
    def images = CollectedChangeFeed.read(spark, table, 1L, end, byteExact = true)
    images
      .selectExpr("_change_type", "hex(label)")
      .collect()
      .map(row => row.getString(0) -> row.getString(1))
      .toSeq should contain theSameElementsAs Seq(
      "insert"           -> "80",
      "insert"           -> "6B656570",
      "update_preimage"  -> "80",
      "update_postimage" -> "EFBFBD"
    )
    sql(s"ALTER TABLE $table ADD COLUMNS (note STRING)")
    intercept[IllegalArgumentException](images).getMessage should include(
      s"schema changed after version ${end.version}"
    )
  }

  private def refusesLenientReads(read: => Any): Unit = {
    val failure = intercept[Exception](read)
    Iterator.iterate[Throwable](failure)(_.getCause).takeWhile(_ != null).map(_.getMessage).mkString("\n") should
      include("Collected CDF requires strict file reads")
  }

  it("refuses lenient file reads in every collected change-feed reader, when read and when scanned") {
    session(native = false)
    val table = "ncr_strict"
    sql(s"CREATE TABLE $table (id INT, label STRING) USING DELTA")
    sql(s"INSERT INTO $table VALUES (1, 'one'), (2, 'two')")
    val existing = spark.table(table).inputFiles.toSet
    sql(s"INSERT INTO $table VALUES (3, 'three'), (4, 'four')")
    val written = spark.table(table).inputFiles.filterNot(existing).map(file => Paths.get(new URI(file))).toSeq
    written should not be empty
    val end   = DeltaTableVersion.requireSnapshot(spark, table)
    val range = Map("readChangeFeed" -> "true", "startingVersion" -> "1", "endingVersion" -> end.version.toString)
    val input = CdfCreateSnapshots.Source(
      table,
      end.deltaLog.dataPath.toString,
      end.metadata.id,
      end.version,
      spark.table(table).schema,
      tracked = true
    )
    val batch = CdfChangeBatch(table, 0L, end.version)
    val readers = Seq[(String, () => DataFrame)](
      "collected feed"    -> (() => CollectedChangeFeed.read(spark, table, 1L, end)),
      "projection source" -> (() => MvProjectionSource.read(spark, table, range, spark.table(table), Some(end))),
      "clocked changes" -> (() =>
        ClockedCdf.readChanges(spark, input, input.schema, batch, Map.empty, byteExact = false, collected = Some(end))
      ),
      "byte-exact clocked changes" -> (() =>
        ClockedCdf.readChanges(spark, input, input.schema, batch, Map.empty, byteExact = true, collected = Some(end))
      )
    )
    readers.foreach { case (name, reader) => withClue(s"$name: ")(reader().count() shouldBe 4L) }

    // Corrupt the second insert's files, then delete them: a lenient scan would skip them.
    Seq("spark.sql.files.ignoreCorruptFiles", "spark.sql.files.ignoreMissingFiles").foreach { setting =>
      val built = readers.map { case (name, reader) => name -> reader() }
      val saved = written.map(path => path -> Files.readAllBytes(path))
      saved.foreach { case (path, bytes) =>
        if (setting.endsWith("CorruptFiles")) Files.write(path, Array.fill[Byte](bytes.length)('*'.toByte))
        else Files.delete(path)
      }
      try
        MvCommandHelper.withSessionConf(spark, Map(setting -> "true")) {
          readers.foreach { case (name, reader) =>
            withClue(s"$name read with $setting: ")(refusesLenientReads(reader()))
          }
          built.foreach { case (name, frame) =>
            withClue(s"$name scanned with $setting: ")(refusesLenientReads(frame.collect()))
          }
        }
      finally saved.foreach { case (path, bytes) => Files.write(path, bytes) }
    }
    readers.foreach { case (name, reader) => withClue(s"$name: ")(reader().count() shouldBe 4L) }
  }
}
