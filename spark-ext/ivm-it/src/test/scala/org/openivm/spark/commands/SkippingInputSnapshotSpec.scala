package org.openivm.spark.commands

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.{Row, SparkSession}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.catalyst.rules.Rule
import org.openivm.spark.common.{
  DeltaSourcePolicy,
  FeatureGate,
  MvCatalog,
  OpenIvmInputRebaselineRequiredException,
  RetainedDeltaRows
}
import org.openivm.spark.common.rocksdb.{OpenIvmRocksDBRegistry, RocksDBCodec}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import scala.jdk.CollectionConverters._

/** Views over skip-listed inputs keep no copy of those inputs in their synchronized state (#510, #515): each input is
  * read from its snapshot at the view's cut, corrected by the net of the change commits it skipped. Every refresh must
  * equal the query over the accepted rows: every row appended since the last reset, including rows a skipped DELETE
  * or UPDATE removed, and none a skipped commit wrote. Each input's ledger receives only those accepted rows.
  */
class SkippingInputSnapshotSpec extends IvmParitySpecBase("skipping-input-snapshot") with CdfMode {
  override protected def sparkMaster: String = "local[4]"
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.DeltaAutoCompactKey                      -> "false",
    FeatureGate.ProfileRefreshKey                        -> "true",
    FeatureGate.StateSyncAsyncEnabledKey                 -> "false",
    FeatureGate.DeltaInputsSkipChangeCommitsDatabasesKey -> "sis_landing",
    "spark.sql.session.timeZone"                         -> "UTC"
  )

  private val json = new ObjectMapper()
  private val hash = "0b7e5a1c9d3f4e6a8b2c7d1e5f9a3b6c"

  override def beforeAll(): Unit = {
    super.beforeAll()
    spark.sql("CREATE DATABASE IF NOT EXISTS sis_landing")
    ()
  }

  private def messages(failure: Throwable): String =
    Iterator.iterate(failure)(_.getCause).takeWhile(_ != null).map(_.getMessage).mkString("\n")

  /** A skip-listed input and its ledger of accepted rows. */
  private final class Feed(name: String, columns: String) {
    val input  = s"sis_landing.$name"
    val ledger = s"${name}_ledger"
    Seq(input, ledger).foreach(table => sql(s"CREATE TABLE $table ($columns) USING DELTA"))

    def append(rows: Seq[String]): Unit =
      Seq(input, ledger).foreach(table => sql(s"INSERT INTO $table VALUES ${rows.mkString(", ")}"))

    /** A change commit the view skips: its readers keep what it removed and never see what it wrote. */
    def skip(statement: String): Unit = sql(statement.replace("$input", input)).collect()
  }

  private def create(view: String, query: String): Unit =
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
        s"REFRESH POLICY INCREMENTAL STRICT AS $query"
    ).collect()

  private def refresh(view: String): Row =
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()

  private def cut(view: String): JsonNode =
    json.readTree(MvCatalog.lookup(spark, TableIdentifier(view)).get.properties(DeltaSourcePolicy.Property))

  private def entries(view: String): Vector[JsonNode] =
    cut(view).get("sources").elements().asScala.filter(_.get("skip_change_commits").asBoolean()).toVector

  private def compensated(view: String): Long =
    entries(view).map(e => Option(e.get("compensation")).fold(0L)(_.get("rows").asLong())).sum

  /** Keys of copied input rows the view's synchronized state holds. */
  private def copies(view: String): Int = {
    val name = MvCommandHelper.metaName(MvCatalog.lookup(spark, TableIdentifier(view)).get.name)
    val db   = OpenIvmRocksDBRegistry.getOrOpen(spark, RetainedDeltaRows.statePath(spark, name), Seq.empty)
    db.prefixScan("default", RocksDBCodec.utf8("accepted_input:v1:")).size
  }

  private def readsSnapshots(view: String): Unit = {
    entries(view) should not be empty
    entries(view).foreach { entry =>
      entry.get("accepted_source").asText() shouldBe "snapshot_feed"
      entry.has("history_id") shouldBe false
    }
    copies(view) shouldBe 0
  }

  private def checked(view: String, query: String, ledgers: Map[String, String]): Unit =
    assertMvCorrect(view, ledgers.foldLeft(query) { case (sql, (input, ledger)) => sql.replace(input, ledger) })

  private def at(hour: Int): String = f"TIMESTAMP '2026-02-01 ${hour / 24 + 10}%02d:${hour % 24}%02d:00'"

  it("writes only newly skipped rows for disjoint updates as accepted history grows") {
    val feed = new Feed("sis_curve", "id BIGINT, v STRING")
    feed.append((1 to 4).map(i => s"($i, 'original')"))
    val view  = "sis_curve_mv"
    val query = s"SELECT id, v FROM ${feed.input}"
    create(view, query)
    var previous = Set.empty[String]
    val written = (1 to 4).map { i =>
      feed.skip(s"UPDATE $$input SET v = 'ignored' WHERE id = $i")
      feed.append(Seq(s"(${10 + i}, 'accepted')"))
      refresh(view)
      checked(view, query, Map(feed.input -> feed.ledger))
      val saved  = entries(view).head.get("compensation")
      val layers = Option(saved.get("generations")).fold(Vector(saved))(_.elements().asScala.toVector)
      val fresh  = layers.filterNot(g => previous(g.get("path").asText()))
      previous = layers.map(_.get("path").asText()).toSet
      fresh.map(_.get("rows").asLong()).sum
    }
    written shouldBe Seq(2L, 2L, 2L, 2L)
    def verify(): Unit = {
      checked(view, query, Map(feed.input -> feed.ledger))
      val replay = sql(s"VERIFY MATERIALIZED VIEW $view").head()
      withClue(replay.getAs[String]("message")) { replay.getAs[String]("status") shouldBe "PASS" }
    }
    verify()
    // Undo one update: opposite signs at the same key must cancel without rewriting the other three.
    feed.skip("UPDATE $input SET v = 'original' WHERE id = 2")
    refresh(view)
    compensated(view) shouldBe 6L
    verify()
    spark.conf.set(FeatureGate.CompensationGenerationsKey, "2")
    try {
      feed.skip("UPDATE $input SET v = 'next' WHERE id = 11")
      refresh(view)
      entries(view).head.path("compensation").path("generations").size() shouldBe 2
      verify()
      // A NULL destroys the range proof. The new image must still cancel its earlier negative image.
      feed.skip("UPDATE $input SET id = NULL WHERE id = 11")
      refresh(view)
      compensated(view) shouldBe 8L
      verify()
    } finally spark.conf.unset(FeatureGate.CompensationGenerationsKey)
  }

  it("keeps no input copy for a projection and a latest-per-key view over a skipping input") {
    val feed = new Feed("sis_obs", "id BIGINT, k STRING, ts TIMESTAMP, v STRING")
    feed.append((1 to 12).map(i => s"($i, 'k${i % 4}', ${at(i)}, 'v$i')"))
    val projection = s"SELECT id, k, v FROM ${feed.input} WHERE v <> 'hidden'"
    val latest =
      s"SELECT k, id, ts, v FROM (SELECT k, id, ts, v, ROW_NUMBER() OVER (PARTITION BY k ORDER BY ts DESC, id DESC, v) " +
        s"AS rn FROM ${feed.input}) t WHERE rn = 1"
    val explained = json.readTree(
      sql(s"EXPLAIN CREATE MATERIALIZED VIEW sis_obs_plan REFRESH POLICY INCREMENTAL STRICT AS $latest")
        .head()
        .getString(0)
    )
    val declared = explained.get("delta_inputs").get("inputs").get(0)
    declared.get("accepted_source").asText() shouldBe "snapshot_feed"
    declared.get("on_replace").asText() shouldBe "snapshot_diff"

    val views = Map("sis_obs_proj" -> projection, "sis_obs_latest" -> latest)
    views.foreach { case (view, query) => create(view, query) }
    views.foreach { case (view, query) =>
      readsSnapshots(view)
      checked(view, query, Map(feed.input -> feed.ledger))
    }

    feed.skip("DELETE FROM $input WHERE id IN (3, 7, 12)")
    feed.skip("UPDATE $input SET v = 'hidden', ts = ts + INTERVAL 1 DAY WHERE id = 5")
    feed.append((13 to 15).map(i => s"($i, 'k${i % 5}', ${at(i)}, 'v$i')"))
    // The four rows the skipped commits removed stay visible, and the one they wrote stays hidden, unless the
    // projection's own filter already drops it.
    val compensation = Map("sis_obs_proj" -> 4L, "sis_obs_latest" -> 5L)
    views.foreach { case (view, query) =>
      val row = refresh(view)
      row.getString(5) shouldBe "incremental_executed"
      readsSnapshots(view)
      checked(view, query, Map(feed.input -> feed.ledger))
      compensated(view) shouldBe compensation(view)
      val kept = cut(view).get("skipped_compensation")
      kept.get("generations").asInt() should be >= 1
      kept.get("bytes").asLong() should be > 0L
      json.readTree(RefreshEvidence.evidence(spark, view, row.getString(4))).get("skipped_compensation") shouldBe kept
    }

    feed.append(Seq(s"(16, 'k1', ${at(30)}, 'v16')"))
    views.foreach { case (view, query) =>
      refresh(view)
      readsSnapshots(view)
      checked(view, query, Map(feed.input -> feed.ledger))
    }
  }

  it("keeps a rank-1 dedupe over a UNION ALL of two skipping inputs exact") {
    val events  = new Feed("sis_ev", "arm STRING, attr STRING, seq BIGINT, id STRING")
    val deletes = new Feed("sis_del", "arm STRING, seq BIGINT, id STRING")
    events.append(
      Seq("('m1', 'a', 1, 'n1')", "('m1', 'a', 2, 'n2')", "('m2', 'b', 3, 'n3')", "('m3', 'c', 4, 'n4')") ++
        (5 to 40).map(i => s"('m${i % 7}', 'x${i % 3}', $i, 'n$i')")
    )
    deletes.append(Seq("('m3', 9, 'd1')", "('m9', 10, 'd2')"))
    val query =
      s"""WITH observations AS (
         |  SELECT CAST(e.arm AS STRING) AS arm_id, CAST(e.attr AS STRING) AS attr, FALSE AS is_deleted,
         |    e.seq AS sequence_number, CAST(e.id AS STRING) AS notification_id
         |  FROM ${events.input} AS e
         |  UNION ALL
         |  SELECT CAST(d.arm AS STRING) AS arm_id, CAST(NULL AS STRING) AS attr, TRUE AS is_deleted,
         |    d.seq AS sequence_number, CAST(d.id AS STRING) AS notification_id
         |  FROM ${deletes.input} AS d
         |), identified AS (
         |  SELECT *, SHA2(TO_JSON(STRUCT(arm_id, attr, is_deleted)), 256) AS observation_id FROM observations
         |), ranked AS (
         |  SELECT *, ROW_NUMBER() OVER (
         |    PARTITION BY observation_id ORDER BY sequence_number DESC NULLS LAST, notification_id DESC NULLS LAST,
         |      STRUCT(*)
         |  ) AS replay_rank
         |  FROM identified
         |)
         |SELECT observation_id, arm_id, attr, is_deleted, sequence_number, notification_id
         |FROM ranked WHERE replay_rank = 1""".stripMargin
    val ledgers = Map(events.input -> events.ledger, deletes.input -> deletes.ledger)
    create("sis_obs_dedupe", query)
    readsSnapshots("sis_obs_dedupe")
    checked("sis_obs_dedupe", query, ledgers)

    events.skip("DELETE FROM $input WHERE seq IN (2, 11, 12)")
    events.skip("UPDATE $input SET attr = 'rewritten' WHERE seq = 4")
    deletes.skip("DELETE FROM $input WHERE id = 'd1'")
    events.append(Seq("('m1', 'a', 41, 'n41')", "('m8', 'y', 42, 'n42')"))
    deletes.append(Seq("('m1', 43, 'd3')"))
    refresh("sis_obs_dedupe").getString(5) shouldBe "incremental_executed"
    readsSnapshots("sis_obs_dedupe")
    checked("sis_obs_dedupe", query, ledgers)
    compensated("sis_obs_dedupe") should be > 0L

    events.append(Seq("('m3', 'c', 44, 'n44')"))
    refresh("sis_obs_dedupe")
    checked("sis_obs_dedupe", query, ledgers)
  }

  it("keeps latest values per key, chosen apart and joined by LEFT JOINs, exact") {
    val machines = new Feed("sis_mach", "arm STRING, os STRING, cores BIGINT, logical BIGINT, seq BIGINT, id STRING")
    machines.append((1 to 30).map { i =>
      val cores = if (i % 4 == 0) "NULL" else (i % 3).toString
      s"('arm${i % 6}', 'os$i', $cores, ${i % 5}, $i, 'n$i')"
    })
    val query =
      s"""WITH candidates AS (
         |  SELECT CAST(s.arm AS STRING) AS arm_id, CAST(s.os AS STRING) AS os_name,
         |    CAST(s.cores AS BIGINT) AS physical_cores, CAST(s.logical AS BIGINT) AS logical_cores,
         |    s.seq AS sequence_number, CAST(s.id AS STRING) AS notification_id,
         |    NAMED_STRUCT('seq', s.seq, 'id', CAST(s.id AS STRING)) AS selection_rank
         |  FROM ${machines.input} AS s
         |), base_rows AS (
         |  SELECT arm_id, MAX_BY(NAMED_STRUCT('os_name', os_name, 'sequence_number', sequence_number,
         |    'notification_id', notification_id), STRUCT(selection_rank, *)) AS winner
         |  FROM candidates GROUP BY arm_id
         |), physical_rows AS (
         |  SELECT arm_id, MAX_BY(NAMED_STRUCT('physical_cores', physical_cores, 'sequence_number', sequence_number),
         |    STRUCT(selection_rank, *)) AS winner
         |  FROM candidates WHERE COALESCE(physical_cores, 0) > 0 GROUP BY arm_id
         |), logical_rows AS (
         |  SELECT arm_id, MAX_BY(NAMED_STRUCT('logical_cores', logical_cores, 'sequence_number', sequence_number),
         |    STRUCT(selection_rank, *)) AS winner
         |  FROM candidates WHERE COALESCE(logical_cores, 0) > 0 GROUP BY arm_id
         |)
         |SELECT b.arm_id, b.winner.os_name AS os_name, b.winner.sequence_number AS selected_sequence_number,
         |  b.winner.notification_id AS selected_notification_id, p.winner.physical_cores AS physical_cores,
         |  p.winner.sequence_number AS physical_cores_sequence_number, l.winner.logical_cores AS logical_cores,
         |  l.winner.sequence_number AS logical_cores_sequence_number
         |FROM base_rows AS b
         |LEFT JOIN physical_rows AS p ON b.arm_id = p.arm_id
         |LEFT JOIN logical_rows AS l ON b.arm_id = l.arm_id""".stripMargin
    val ledgers = Map(machines.input -> machines.ledger)
    create("sis_mach_current", query)
    readsSnapshots("sis_mach_current")
    checked("sis_mach_current", query, ledgers)

    // The winners a skipped DELETE or UPDATE removed or rewrote keep winning.
    machines.skip("DELETE FROM $input WHERE seq IN (25, 26, 29)")
    machines.skip("UPDATE $input SET cores = 0, os = 'rewritten' WHERE seq IN (27, 28)")
    machines.append(Seq("('arm1', 'os31', 7, 0, 31, 'n31')", "('arm9', 'os32', NULL, 3, 32, 'n32')"))
    refresh("sis_mach_current").getString(5) shouldBe "incremental_executed"
    readsSnapshots("sis_mach_current")
    checked("sis_mach_current", query, ledgers)

    machines.append(Seq("('arm2', 'os33', 4, 4, 33, 'n33')"))
    refresh("sis_mach_current")
    checked("sis_mach_current", query, ledgers)
  }

  it("reads a whole-table replacement of a skipping input as the exact difference from its snapshot") {
    val feed  = new Feed("sis_rep", "k INT, v INT")
    val query = s"SELECT k, v FROM ${feed.input}"
    feed.append(Seq("(1, 10)", "(2, 20)", "(3, 30)"))
    create("sis_rep_mv", query)
    feed.skip("DELETE FROM $input WHERE k = 1")
    refresh("sis_rep_mv")
    checked("sis_rep_mv", query, Map(feed.input -> feed.ledger))
    // A replacement restarts the accepted rows at its snapshot: the row the skipped DELETE removed goes with it.
    Seq(feed.input, feed.ledger).foreach { table =>
      spark.sql(s"CREATE OR REPLACE TABLE $table USING DELTA AS SELECT * FROM VALUES (2, 20), (4, 40) AS t(k, v)")
    }
    val row = refresh("sis_rep_mv")
    row.getString(5) shouldBe "incremental_executed"
    val input = json.readTree(RefreshEvidence.evidence(spark, "sis_rep_mv", row.getString(4))).get("sources").get(0)
    input.get("change_capture").asText() shouldBe "snapshot_diff"
    val diff = input.get("snapshot_diff")
    (diff.get("prior").asText(), diff.get("deleted_rows").asLong(), diff.get("inserted_rows").asLong()) shouldBe
      (("snapshot", 2L, 1L))
    checked("sis_rep_mv", query, Map(feed.input -> feed.ledger))
    compensated("sis_rep_mv") shouldBe 0L
  }

  it("cancels skipped rows exactly among duplicates, NULLs and signed zeros") {
    val feed = new Feed("sis_bits", "k INT, x DOUBLE, s STRING")
    feed.append(
      Seq("(1, 0.0, 'a')", "(1, 0.0, 'a')", "(2, -0.0, NULL)", "(3, CAST('NaN' AS DOUBLE), 'b')", "(4, NULL, NULL)") ++
        (5 to 20).map(i => s"($i, ${i % 3}.5, 's${i % 2}')")
    )
    val query = s"SELECT k, x, s FROM ${feed.input} WHERE k < 100"
    create("sis_bits_mv", query)
    // The UPDATE writes rows equal to rows the view still accepts, which only the rows it rewrote may cancel.
    feed.skip("UPDATE $input SET x = 0.0, s = 'a', k = 1 WHERE k IN (2, 7)")
    feed.skip("UPDATE $input SET k = 1 WHERE k = 1")
    feed.append(Seq("(1, 0.0, 'a')", "(21, -0.0, 'c')"))
    refresh("sis_bits_mv")
    // Signed zeros and NaN render apart as text, where set operations on doubles would compare them equal.
    def text(table: String) = spark.table(table).selectExpr("k", "CAST(x AS STRING) AS x", "s")
    val expected = spark.sql(query.replace(feed.input, feed.ledger)).selectExpr("k", "CAST(x AS STRING) AS x", "s")
    text("sis_bits_mv").exceptAll(expected).count() shouldBe 0L
    expected.exceptAll(text("sis_bits_mv")).count() shouldBe 0L
    compensated("sis_bits_mv") should be > 0L
  }

  it("accepts a rewrite of a compensation table that keeps its rows, and refuses any other write, typed") {
    val feed  = new Feed("sis_foreign", "k INT, v STRING")
    val query = s"SELECT k, v FROM ${feed.input}"
    feed.append((1 to 6).map(i => s"($i, 'v$i')"))
    create("sis_foreign_mv", query)
    feed.skip("DELETE FROM $input WHERE k IN (1, 2)")
    feed.skip("DELETE FROM $input WHERE k = 3")
    refresh("sis_foreign_mv")
    val table = entries("sis_foreign_mv").head.get("compensation").get("path").asText()
    spark.sql(s"OPTIMIZE delta.`$table`").collect()
    feed.append(Seq("(7, 'v7')"))
    refresh("sis_foreign_mv")
    checked("sis_foreign_mv", query, Map(feed.input -> feed.ledger))

    val current = entries("sis_foreign_mv").head.get("compensation").get("path").asText()
    spark.sql(s"INSERT INTO delta.`$current` SELECT 8, 'forged', 1").collect()
    feed.append(Seq("(9, 'v9')"))
    val before  = (cut("sis_foreign_mv").toString, mvDataVersion("sis_foreign_mv"))
    val failure = intercept[Exception](refresh("sis_foreign_mv"))
    messages(failure) should include(OpenIvmInputRebaselineRequiredException.Condition)
    messages(failure) should include(OpenIvmInputRebaselineRequiredException.remedy("sis_foreign_mv"))
    (cut("sis_foreign_mv").toString, mvDataVersion("sis_foreign_mv")) shouldBe before
  }

  it("removes a view's compensation with the view") {
    val feed = new Feed("sis_drop", "k INT")
    feed.append((1 to 4).map(i => s"($i)"))
    create("sis_drop_mv", s"SELECT k FROM ${feed.input}")
    feed.skip("DELETE FROM $input WHERE k = 1")
    refresh("sis_drop_mv")
    val generation = new Path(entries("sis_drop_mv").head.get("compensation").get("path").asText())
    val fs         = generation.getFileSystem(spark.sessionState.newHadoopConf())
    fs.exists(generation) shouldBe true
    sql("DROP MATERIALIZED VIEW sis_drop_mv").collect()
    fs.exists(generation.getParent) shouldBe false
  }

  it("retries a refresh interrupted before its write without reading the compensation it left") {
    val feed  = new Feed("sis_crash", "k INT, v STRING")
    val query = s"SELECT k, v FROM ${feed.input}"
    feed.append((1 to 6).map(i => s"($i, 'v$i')"))
    create("sis_crash_mv", query)
    val name    = MvCommandHelper.metaName(MvCatalog.lookup(spark, TableIdentifier("sis_crash_mv")).get.name)
    val version = mvDataVersion("sis_crash_mv")
    feed.skip("DELETE FROM $input WHERE k IN (1, 2)")
    feed.append(Seq("(7, 'v7')"))
    val saved = spark.experimental.extraOptimizations
    spark.experimental.extraOptimizations = saved :+ new Rule[LogicalPlan] {
      override def apply(plan: LogicalPlan): LogicalPlan = {
        if (SparkSession.active.conf.getOption("spark.databricks.delta.write.txnAppId").nonEmpty)
          throw new IllegalStateException("interrupted before Delta commit")
        plan
      }
    }
    try messages(intercept[Exception](refresh("sis_crash_mv"))) should include("interrupted before Delta commit")
    finally spark.experimental.extraOptimizations = saved
    mvDataVersion("sis_crash_mv") shouldBe version
    val intent = RetainedDeltaRows.pending(spark, name).get
    val staged = json.readTree(json.readTree(intent).get("cut").asText()).get("sources").get(0)
    val orphan = new Path(staged.get("compensation").get("path").asText())
    val fs     = orphan.getFileSystem(spark.sessionState.newHadoopConf())
    fs.exists(orphan) shouldBe true

    feed.append(Seq("(8, 'v8')"))
    refresh("sis_crash_mv").getString(5) shouldBe "incremental_executed"
    RetainedDeltaRows.pending(spark, name) shouldBe None
    new Path(entries("sis_crash_mv").head.get("compensation").get("path").asText()).getName should not be
      orphan.getName
    checked("sis_crash_mv", query, Map(feed.input -> feed.ledger))
    compensated("sis_crash_mv") shouldBe 2L
    // The cut no longer names the orphan. It stays for the retention, and goes once a publication has covered it.
    fs.exists(orphan) shouldBe true
    spark.conf.set(FeatureGate.CompensationRetentionKey, "0")
    try {
      feed.append(Seq("(9, 'v9')"))
      refresh("sis_crash_mv")
      fs.exists(orphan) shouldBe false
    } finally spark.conf.unset(FeatureGate.CompensationRetentionKey)
    checked("sis_crash_mv", query, Map(feed.input -> feed.ledger))
  }

  it("keeps a superseded generation through a publication requested before it was superseded") {
    val location = s"$warehouseDir/sis_requested_mv"
    def generation(rows: Int) =
      SkippedCompensation.write(spark, location, spark.range(rows.toLong).toDF("k"))
    val (old, current) = (generation(2), generation(3))
    val fs             = new Path(old.path).getFileSystem(spark.sessionState.newHadoopConf())
    // An asynchronous publication requested while the cut still named the old generation completes after a refresh
    // superseded it.
    val early = SkippedCompensation.requesting(spark, location).get
    SkippedCompensation.reclaim(spark, location, Set(current), 0L)
    SkippedCompensation.published(spark, location, early)
    SkippedCompensation.reclaim(spark, location, Set(current), 0L)
    fs.exists(new Path(old.path)) shouldBe true
    Thread.sleep(10L) // Storage times have millisecond resolution.
    SkippedCompensation.published(spark, location, SkippedCompensation.requesting(spark, location).get)
    SkippedCompensation.reclaim(spark, location, Set(current), 0L)
    fs.exists(new Path(old.path)) shouldBe false
    fs.exists(new Path(current.path)) shouldBe true
  }
}
