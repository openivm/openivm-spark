package org.openivm.spark.commands

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.apache.spark.OpenIvmCostCountBus
import org.apache.spark.scheduler.{SparkListener, SparkListenerTaskEnd}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.actions.RemoveFile
import org.openivm.spark.common.{DeltaSourcePolicy, FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.util.concurrent.atomic.AtomicLong

/** A view whose every input skips change commits takes its new rows from its stored rows and the rows its inputs
  * appended, never from the inputs' history (#522).
  */
class AppendStateSpec extends IvmParitySpecBase("append-state") with CdfMode {
  override protected def sparkMaster: String = "local[2]"
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey        -> "true",
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    FeatureGate.DeltaAutoCompactKey      -> "false",
    "spark.sql.session.timeZone"         -> "UTC"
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

  /** The shape a refresh kept its view's rows as, or why it kept its usual maintenance. */
  private def appendState(evidence: JsonNode): String = {
    val node = evidence.path("append_state")
    if (node.isMissingNode) "absent"
    else if (node.path("applied").asBoolean(false)) node.path("shape").asText()
    else s"kept:${node.path("reason").asText()}"
  }

  /** The rows the tasks of `body` read from files. */
  private def rowsRead(body: => Unit): Long = {
    val sc   = spark.sparkContext
    val rows = new AtomicLong()
    val listener = new SparkListener {
      override def onTaskEnd(event: SparkListenerTaskEnd): Unit =
        Option(event.taskMetrics).foreach(metrics => rows.addAndGet(metrics.inputMetrics.recordsRead))
    }
    OpenIvmCostCountBus.drain(sc)
    sc.addSparkListener(listener)
    try {
      body
      OpenIvmCostCountBus.drain(sc)
      rows.get()
    } finally sc.removeSparkListener(listener)
  }

  /** The change rows the view's table committed after `version`. */
  private def changesSince(view: String, version: Long): Long =
    if (mvDataVersion(view) == version) 0L
    else
      spark.read
        .format("delta")
        .option("readChangeFeed", "true")
        .option("startingVersion", version + 1)
        .load(mvDataLocation(view))
        .count()

  private def withGate[A](enabled: Boolean)(body: => A): A = {
    spark.conf.set(FeatureGate.AppendStateEnabledKey, enabled.toString)
    try body
    finally spark.conf.unset(FeatureGate.AppendStateEnabledKey)
  }

  it("keeps a rank-one winner including its tombstone on ordinary append cuts") {
    val src       = "apst_ordinary_src"
    val view      = "apst_ordinary_mv"
    val published = "apst_ordinary_public"
    sql(
      s"CREATE TABLE $src (id STRING, seq BIGINT, event BIGINT, deleted BOOLEAN, payload DOUBLE, transport BIGINT) USING DELTA"
    )
    sql(
      s"INSERT INTO $src SELECT ' A ', id, id, false, CAST(id AS DOUBLE), 0L FROM range(4096)"
    )
    def query(table: String): String =
      s"""SELECT k,seq,event,deleted,payload,payload_bits FROM (
         |  SELECT *, ROW_NUMBER() OVER (
         |    PARTITION BY k ORDER BY seq DESC NULLS LAST, deleted DESC, event DESC, payload_bits ASC) AS rn
         |  FROM (SELECT regexp_replace(lower(trim(id)), '/+$$', '') AS k, seq, event, deleted, payload,
         |    openivm_raw_float_bits(payload) AS payload_bits FROM $table) input
         |) ranked WHERE rn = 1""".stripMargin
    create(view, query(s"$src WITH ('changeFeedMode'='log')"))
    val expected = query(src)
    create(published, s"SELECT k,payload FROM $view WHERE NOT deleted")
    def assertPublished(): Unit = {
      refresh(published)
      assertMvCorrect(published, s"SELECT k,payload FROM ($expected) winners WHERE NOT deleted")
    }
    assertMvCorrect(view, expected)

    sql(
      s"INSERT INTO $src VALUES ('a', 4097, 7, true, NULL, 0), ('b', NULL, 8, false, -0.0D, 0), ('d', NULL, 1, NULL, 2D, 0)"
    )
    val initial  = mvDataVersion(view)
    val measured = rowsRead { appendState(refresh(view)) shouldBe "ranked" }
    measured should be < 1024L
    assertMvCorrect(view, expected)
    sql(s"SELECT openivm_raw_float_bits(payload) FROM $view WHERE k = 'b'").head().getLong(0) shouldBe Long.MinValue
    changesSince(view, initial) shouldBe 4L
    assertPublished()

    val before = mvDataVersion(view)
    sql(s"INSERT INTO $src VALUES ('a', 4096, 9, false, 1D, 0), ('b', NULL, 8, false, -0.0D, 0)")
    appendState(refresh(view)) shouldBe "ranked"
    assertMvCorrect(view, expected)
    changesSince(view, before) shouldBe 0L

    val priorPublic = mvDataVersion(published)
    sql(s"INSERT INTO $src VALUES ('b', NULL, 10, false, -0.0D, 0)")
    appendState(refresh(view)) shouldBe "ranked"
    assertMvCorrect(view, expected)
    assertPublished()
    mvDataVersion(published) shouldBe priorPublic

    val beforeReplay = mvDataVersion(view)
    sql(s"UPDATE $src SET transport = 1 WHERE id = 'b' AND event = 10")
    def mixedReads: Long = rowsRead {
      val step = refresh(view).path("append_state")
      withClue(s"Replay append_state: $step: ") { step.path("mixed").asBoolean() shouldBe true }
    }
    mixedReads should be < 1024L
    mvDataVersion(view) shouldBe beforeReplay
    assertPublished()
    mvDataVersion(published) shouldBe priorPublic

    sql(s"UPDATE $src SET transport = 2 WHERE id = 'b' AND event = 10")
    sql(s"INSERT INTO $src VALUES ('c', 1, 11, false, 2D, 0), ('d', NULL, 1, false, 2D, 0)")
    mixedReads should be < 1024L
    mvDataVersion(view) shouldBe beforeReplay + 1
    changesSince(view, beforeReplay) shouldBe 3L
    assertMvCorrect(view, expected)
    assertPublished()
    mvDataVersion(published) shouldBe priorPublic + 1
    changesSince(published, priorPublic) shouldBe 2L

    val beforeMixed = mvDataVersion(view)
    sql(
      s"""MERGE INTO $src t USING (SELECT 'a' AS id, 7L AS event UNION ALL SELECT 'a', 9L
         | UNION ALL SELECT 'f', 12L) s ON t.id = s.id AND t.event = s.event
         | WHEN MATCHED AND t.deleted THEN DELETE
         | WHEN MATCHED THEN UPDATE SET id = 'e'
         | WHEN NOT MATCHED THEN INSERT (id, seq, event, deleted, payload, transport)
         | VALUES (s.id, 1L, s.event, false, 2D, 0L)""".stripMargin
    )
    appendState(refresh(view)) shouldBe "kept:winner_retracted"
    mvDataVersion(view) shouldBe beforeMixed + 1
    changesSince(view, beforeMixed) shouldBe 4L
    assertMvCorrect(view, expected)
    assertPublished()

    sql(s"INSERT INTO $src VALUES ('d', 1, 1, NULL, 2D, 0)")
    appendState(refresh(view)) shouldBe "ranked"
    assertPublished()
    val hidden = mvDataVersion(published)
    sql(s"INSERT INTO $src VALUES ('d', 2, 1, NULL, 2D, 0)")
    appendState(refresh(view)) shouldBe "ranked"
    assertPublished()
    mvDataVersion(published) shouldBe hidden
    sql(s"DELETE FROM $src WHERE id = 'd' AND deleted IS NULL")
    appendState(refresh(view)) shouldBe "kept:winner_retracted"
    assertMvCorrect(view, expected)
    assertPublished()
  }

  it("processes both ordinary rank changes across source OPTIMIZE") {
    val src  = "apst_opt_ev"
    val view = "apst_opt_mv"
    sql(s"CREATE TABLE $src (k STRING, seq BIGINT, payload BIGINT) USING DELTA")
    sql(s"INSERT INTO $src SELECT 'a', id, id FROM range(4096)")
    def ranked(src: String): String =
      "SELECT k,seq,payload FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY k ORDER BY seq DESC,payload DESC) AS rn " +
        s"FROM $src) ranked WHERE rn = 1"
    create(view, ranked(s"$src WITH ('changeFeedMode'='log')"))
    val before = mvDataVersion(view)

    sql(s"INSERT INTO $src VALUES ('a', 4097, 7), ('b', 1, 7)")
    sql(s"OPTIMIZE $src")
    val optimize = sql(s"DESCRIBE HISTORY $src LIMIT 1").head()
    optimize.getAs[String]("operation") shouldBe "OPTIMIZE"
    val where   = spark.sessionState.catalog.getTableMetadata(TableIdentifier(src)).location.toString
    val actions = DeltaLog.forTable(spark, where).getChanges(optimize.getAs[Long]("version"), failOnDataLoss = true)
    actions.next()._2.collect { case r: RemoveFile if !r.dataChange => r } should not be empty
    sql(s"INSERT INTO $src VALUES ('a', 4096, 9), ('c', 1, 9)")
    refresh(view)

    mvDataVersion(view) shouldBe before + 1
    changesSince(view, before) shouldBe 4L
    assertMvCorrect(view, ranked(src))
    refresh(view)
    mvDataVersion(view) shouldBe before + 1
  }

  for (ranked <- Seq(false, true)) {
    val kind = if (ranked) "ranked" else "grouped"
    it(s"keeps unpartitioned $kind reads flat across dense appends") {
      val src  = s"apst_dense_${kind}_src"
      val view = s"apst_dense_${kind}_mv"
      sql(s"CREATE TABLE $src USING DELTA AS SELECT id AS k, id AS v FROM range(1024)").collect()
      val query =
        if (ranked)
          s"SELECT k,v FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY k ORDER BY v DESC,struct(*)) AS rn FROM $src $options) WHERE rn=1"
        else s"SELECT k,COUNT(*) AS n,MAX(v) AS v FROM $src $options GROUP BY k"
      create(view, query)
      val reads = (1 to 3).map { day =>
        sql(s"INSERT INTO $src SELECT id AS k, id + ${day * 1024} AS v FROM range(1024)").collect()
        val before = mvDataVersion(view)
        val read   = rowsRead { appendState(refresh(view)) shouldBe kind }
        assertMvCorrect(view, query.replace(options, ""))
        changesSince(view, before) shouldBe 2048L
        read
      }
      withClue(s"$kind refresh input rows: $reads") {
        reads.max - reads.min should be < 512L
      }
    }

    it(s"bounds $kind target reads by touched partitions, independently of retained history") {
      val reads = Seq(4, 16).map { partitions =>
        val src     = s"apst_${kind}_${partitions}_src"
        val view    = s"apst_${kind}_${partitions}_mv"
        val history = s"SELECT CAST(id DIV 256 AS INT) AS p, id AS k, id AS v FROM range(${partitions * 256})"
        sql(s"CREATE TABLE $src USING DELTA AS $history")
        val body = if (ranked)
          s"SELECT p,k,v FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY p,k ORDER BY v DESC,struct(*)) AS rn FROM $src $options) WHERE rn=1"
        else s"SELECT p,k,COUNT(*) AS n,MAX(v) AS v FROM $src $options GROUP BY p,k"
        sql(
          s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
            s"PARTITIONED BY (p) REFRESH POLICY INCREMENTAL STRICT AS $body"
        ).collect()
        sql(s"DELETE FROM $src WHERE k=3")
        refresh(view)
        val added = "SELECT * FROM VALUES (0,3L,10000L),(0,9001L,12L),(NULL,2L,22L) AS a(p,k,v)"
        sql(s"INSERT INTO $src $added")
        val measured = rowsRead { appendState(refresh(view)) shouldBe kind }
        val ledger   = s"($history UNION ALL $added) accepted"
        assertMvCorrect(view, body.replace(s"$src $options", ledger))
        measured
      }
      withClue(s"$kind reads for 4 and 16 partitions: $reads") {
        reads.max should be < 1000L
      }
    }
  }

  it("bounds the merge by an integer inside the SHA-2 key, independently of retained history") {
    MvCommandHelper.withSessionConf(
      spark,
      Map("spark.databricks.delta.stats.collect" -> "true", "spark.sql.retainGroupColumns" -> "false")
    ) {
      for ((field, bounded) <- Seq("at" -> true, "CAST(at AS STRING) AS at" -> false)) {
        val src     = s"apst_hashed_${bounded}_src"
        val view    = s"apst_hashed_${bounded}_mv"
        val columns = "at BIGINT, arm STRING, seq BIGINT"
        for (table <- Seq(src, s"${src}_ledger")) {
          sql(s"CREATE TABLE $table ($columns) USING DELTA")
          sql(s"INSERT INTO $table SELECT (id DIV 20) * 1000 + id % 20, 'a', 5 FROM range(4000)").collect()
        }
        def body(table: String): String =
          s"""SELECT id, at, arm, seq, day FROM (
             |  SELECT *, ROW_NUMBER() OVER (PARTITION BY id ORDER BY seq DESC, struct(*)) AS rn FROM (
             |    SELECT *, sha2(to_json(struct(arm, $field)), 256) AS id FROM (
             |      SELECT *, CAST(at DIV 1000 AS STRING) AS day FROM $table))) WHERE rn = 1""".stripMargin
        def append(rows: String): Unit =
          Seq(src, s"${src}_ledger").foreach(table => sql(s"INSERT INTO $table $rows").collect())
        def refreshed(): Long = {
          val read = rowsRead { appendState(refresh(view)) shouldBe "ranked" }
          assertMvCorrect(view, body(s"${src}_ledger"))
          read
        }
        sql(
          s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
            s"PARTITIONED BY (day) REFRESH POLICY INCREMENTAL STRICT AS ${body(s"$src $options")}"
        ).collect()

        // A new day, a later and an earlier delivery of stored rows, one far older than the rest, and no time at all.
        append("VALUES (200001, 'a', 1), (199003, 'a', 9), (199004, 'a', 1), (7005, 'a', 9), (NULL, 'a', 1)")
        val read = refreshed()
        withClue(s"$field read $read rows: ") { (read < 2000L) shouldBe bounded }
        append("VALUES (NULL, 'a', 2), (-9223372036854775808, 'a', 1), (9223372036854775807, 'a', 1)")
        refreshed()
        // More separate days than ranges.
        append("SELECT id * 2000 + 1, 'a', 20 FROM range(100)")
        refreshed()
      }
    }
  }

  // The latest delivery of each observation, by content hash, over two feeds.
  private def observations(obs: String, del: String, opts: String): String =
    s"""WITH observations AS (
       |  SELECT arm, FALSE AS is_deleted, CAST(id AS STRING) AS notification_id, part AS partition_id,
       |    seq AS sequence_number, attr
       |  FROM $obs $opts
       |  UNION ALL
       |  SELECT arm, TRUE AS is_deleted, CAST(id AS STRING) AS notification_id, part AS partition_id,
       |    seq AS sequence_number, CAST(NULL AS STRING) AS attr
       |  FROM $del $opts
       |), identified AS (
       |  SELECT *, sha2(to_json(struct(arm, is_deleted, attr)), 256) AS observation_id FROM observations
       |), ranked AS (
       |  SELECT *, ROW_NUMBER() OVER (PARTITION BY observation_id ORDER BY partition_id DESC NULLS LAST,
       |    sequence_number DESC NULLS LAST, notification_id DESC NULLS LAST, struct(*)) AS replay_rank
       |  FROM identified
       |)
       |SELECT observation_id, arm, is_deleted, notification_id, partition_id, sequence_number, attr
       |FROM ranked WHERE replay_rank = 1""".stripMargin

  private def observe(table: String, from: Long, until: Long, part: String, attr: String): Unit =
    sql(
      s"INSERT INTO $table SELECT id, concat('arm', CAST(id % 7 AS STRING)), $part, (id * 37) % 101, $attr " +
        s"FROM range($from, $until)"
    ).collect()

  private def deliver(table: String, from: Long, until: Long, part: String): Unit =
    sql(
      s"INSERT INTO $table SELECT id, concat('arm', CAST(id % 7 AS STRING)), $part, (id * 37) % 89 " +
        s"FROM range($from, $until)"
    ).collect()

  it("keeps the latest delivery of each observation over two append-only feeds from its own rows") {
    sql("CREATE TABLE apst_obs (id BIGINT, arm STRING, part STRING, seq BIGINT, attr STRING) USING DELTA")
    sql("CREATE TABLE apst_del (id BIGINT, arm STRING, part STRING, seq BIGINT) USING DELTA")
    observe("apst_obs", 0L, 400L, "CAST(id % 3 AS STRING)", "concat('v', CAST(id % 11 AS STRING))")
    deliver("apst_del", 400L, 440L, "CAST(id % 3 AS STRING)")
    val expected = observations("apst_obs", "apst_del", "")
    create("apst_dedupe", observations("apst_obs", "apst_del", options))
    assertMvCorrect("apst_dedupe", expected)

    // New observations, and later deliveries that replace stored winners.
    observe("apst_obs", 400L, 460L, "'3'", "concat('v', CAST(id % 13 AS STRING))")
    appendState(refresh("apst_dedupe")) shouldBe "ranked"
    assertMvCorrect("apst_dedupe", expected)

    // Earlier deliveries of stored observations change no row.
    val before = mvDataVersion("apst_dedupe")
    observe("apst_obs", 460L, 520L, "'0'", "concat('v', CAST(id % 11 AS STRING))")
    appendState(refresh("apst_dedupe")) shouldBe "ranked"
    assertMvCorrect("apst_dedupe", expected)
    changesSince("apst_dedupe", before) shouldBe 0L

    // Only the second feed appends.
    deliver("apst_del", 520L, 560L, "'9'")
    appendState(refresh("apst_dedupe")) shouldBe "ranked"
    assertMvCorrect("apst_dedupe", expected)
  }

  it("reads the appended rows, not the input's history, to keep the latest row per key") {
    sql("CREATE TABLE apst_hist (k STRING, ts BIGINT, v STRING) USING DELTA")
    sql(
      "INSERT INTO apst_hist SELECT CASE WHEN id % 41 = 0 THEN NULL ELSE concat('k', CAST(id % 20 AS STRING)) END, " +
        "id, concat('v', CAST(id AS STRING)) FROM range(0, 6000)"
    ).collect()
    val query =
      "SELECT k, ts, v FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY k ORDER BY ts DESC, struct(*)) AS rn " +
        s"FROM apst_hist $options) WHERE rn = 1"
    create("apst_latest", query)
    sql(
      "INSERT INTO apst_hist SELECT concat('k', CAST(id % 25 AS STRING)), id, concat('w', CAST(id AS STRING)) " +
        "FROM range(6000, 6040)"
    ).collect()
    var evidence: JsonNode = null
    val read               = rowsRead { evidence = refresh("apst_latest") }
    appendState(evidence) shouldBe "ranked"
    assertMvCorrect("apst_latest", query.replace(options, ""))
    withClue(s"rows read: $read; ")(read should be < 600L)
  }

  it("keeps the full ordering when a struct tiebreak depends on an unstored column") {
    sql("CREATE TABLE apst_tie (k INT, ts INT, priority INT, v STRING) USING DELTA")
    sql("INSERT INTO apst_tie VALUES (1, 10, 2, 'a'), (2, 10, 1, 'z')").collect()
    val query =
      "SELECT k, ts, v FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY k ORDER BY ts DESC, struct(*)) AS rn " +
        s"FROM apst_tie $options) WHERE rn = 1"
    create("apst_tied", query)
    sql("INSERT INTO apst_tie VALUES (1, 10, 1, 'z'), (2, 10, 2, 'a')").collect()
    appendState(refresh("apst_tied")) shouldBe "kept:order_not_reconstructible"
    assertMvCorrect("apst_tied", query.replace(options, ""))
  }

  it("holds skipped rows only in stored groups until a reset and refuses to rebaseline them") {
    val view  = "apst_hold_mv"
    def cut   = MvCatalog.lookup(spark, TableIdentifier(view)).get.properties(DeltaSourcePolicy.Property)
    def entry = json.readTree(cut).get("sources").get(0)
    def check(expected: String): Unit =
      assertMvCorrect(view, s"SELECT k, SUM(v) AS total FROM VALUES $expected AS t(k, v) GROUP BY k")
    def refused(run: => Unit): Unit = {
      val before  = cut
      val version = mvDataVersion(view)
      val failure = intercept[Exception](run)
      Iterator
        .iterate[Throwable](failure)(_.getCause)
        .takeWhile(_ != null)
        .exists(_.isInstanceOf[DeltaInputs.HistoryInView]) shouldBe true
      cut shouldBe before
      mvDataVersion(view) shouldBe version
    }
    spark.conf.set(FeatureGate.HistoryInViewKey, "true")
    try {
      sql("CREATE TABLE apst_hold (k INT, v INT) USING DELTA")
      sql("INSERT INTO apst_hold VALUES (1, 5), (2, 9)").collect()
      create(view, s"SELECT k, SUM(v) AS total FROM apst_hold $options GROUP BY k")
      sql("INSERT INTO apst_hold VALUES (1, 4)").collect()
      appendState(refresh(view)) shouldBe "grouped"
      val since = entry.get("version").asLong()
      entry.path("history_in_view").path("since").asLong(-1L) shouldBe since
      sql("DELETE FROM apst_hold WHERE k = 2").collect()
      refresh(view)
      entry.path("accepted_source").asText() shouldBe "view_rows"
      entry.has("compensation") shouldBe false
      check("(1, 5), (2, 9), (1, 4)")
      spark.conf.unset(FeatureGate.HistoryInViewKey)
      sql("INSERT INTO apst_hold VALUES (2, 7)").collect()
      withGate(false) { refused { refresh(view); () } }
      refused { sql(s"ALTER MATERIALIZED VIEW $view RESUME INPUTS FROM CURRENT SNAPSHOT").collect(); () }
      appendState(refresh(view)) shouldBe "grouped"
      entry.path("history_in_view").path("since").asLong(-1L) shouldBe since
      check("(1, 5), (2, 9), (1, 4), (2, 7)")
      sql("INSERT OVERWRITE apst_hold VALUES (3, 11)").collect()
      refresh(view)
      entry.has("history_in_view") shouldBe false
      check("(3, 11)")
    } finally spark.conf.unset(FeatureGate.HistoryInViewKey)
  }

  it("refuses a reset of just one feed while the other feed's winners hold skipped history") {
    val view = "apst_pair_mv"
    def cut  = MvCatalog.lookup(spark, TableIdentifier(view)).get.properties(DeltaSourcePolicy.Property)
    spark.conf.set(FeatureGate.HistoryInViewKey, "true")
    try {
      sql("CREATE TABLE apst_left (id BIGINT, arm STRING, part STRING, seq BIGINT, attr STRING) USING DELTA")
      sql("CREATE TABLE apst_right (id BIGINT, arm STRING, part STRING, seq BIGINT) USING DELTA")
      observe("apst_left", 0L, 3L, "'0'", "'v'")
      deliver("apst_right", 3L, 6L, "'0'")
      create(view, observations("apst_left", "apst_right", options))
      deliver("apst_right", 6L, 8L, "'1'")
      appendState(refresh(view)) shouldBe "ranked"
      sql("DELETE FROM apst_right WHERE id = 6").collect()
      refresh(view)
      val before  = cut
      val version = mvDataVersion(view)
      sql("INSERT OVERWRITE apst_left VALUES (9, 'new', '2', 9, 'v')").collect()
      val failure = intercept[Exception](refresh(view))
      Iterator
        .iterate[Throwable](failure)(_.getCause)
        .takeWhile(_ != null)
        .exists(_.isInstanceOf[DeltaInputs.HistoryInView]) shouldBe true
      cut shouldBe before
      mvDataVersion(view) shouldBe version
      assertMvCorrect(view, observations("apst_left VERSION AS OF 1", "apst_right VERSION AS OF 2", ""))
      sql("INSERT OVERWRITE apst_right VALUES (10, 'new', '2', 10)").collect()
      refresh(view)
      assertMvCorrect(view, observations("apst_left", "apst_right", ""))
    } finally spark.conf.unset(FeatureGate.HistoryInViewKey)
  }

  it("adds appended counts, sums and extremes to its stored groups, and skips change commits") {
    val columns = "(k STRING, v INT, ts TIMESTAMP, flag BOOLEAN)"
    sql(s"CREATE TABLE apst_ev $columns USING DELTA")
    sql(s"CREATE TABLE apst_ev_ledger $columns USING DELTA")
    def append(rows: String): Unit = Seq("apst_ev", "apst_ev_ledger").foreach { table =>
      sql(s"INSERT INTO $table VALUES $rows").collect()
    }
    def query(source: String): String =
      "SELECT k, COUNT(*) AS n, COUNT(v) AS nv, SUM(v) AS total, MIN(v) AS lo, MAX(ts) AS latest, " +
        s"COUNT_IF(v > 5) AS big, BOOL_OR(flag) AS flagged FROM $source GROUP BY k"
    append(
      "('a', 1, TIMESTAMP '2026-01-01 00:00:00', false), ('a', 7, TIMESTAMP '2026-01-02 00:00:00', NULL), " +
        "('b', NULL, TIMESTAMP '2026-01-01 00:00:00', true), (NULL, 3, NULL, false)"
    )
    create("apst_groups", query(s"apst_ev $options"))
    assertMvCorrect("apst_groups", query("apst_ev_ledger"))

    append(
      "('a', 2, TIMESTAMP '2025-12-31 00:00:00', false), ('b', 9, TIMESTAMP '2026-01-05 00:00:00', NULL), " +
        "('c', NULL, NULL, NULL), (NULL, NULL, TIMESTAMP '2026-02-01 00:00:00', true)"
    )
    appendState(refresh("apst_groups")) shouldBe "grouped"
    assertMvCorrect("apst_groups", query("apst_ev_ledger"))

    // The view never sees a DELETE or an UPDATE, so its groups keep those rows.
    sql("DELETE FROM apst_ev WHERE k = 'a'").collect()
    sql("UPDATE apst_ev SET v = 100 WHERE k = 'b'").collect()
    append("('a', 8, TIMESTAMP '2026-03-01 00:00:00', true), ('d', -4, TIMESTAMP '2026-03-02 00:00:00', false)")
    appendState(refresh("apst_groups")) shouldBe "grouped"
    assertMvCorrect("apst_groups", query("apst_ev_ledger"))
  }

  it("inserts only the groups of keys it has not stored") {
    sql("CREATE TABLE apst_pairs (k STRING, d DATE, note STRING) USING DELTA")
    sql("INSERT INTO apst_pairs VALUES ('a', DATE '2026-01-01', 'x'), ('a', DATE '2026-01-01', 'y'), (NULL, NULL, 'z')")
    val query = s"SELECT k, d FROM apst_pairs $options GROUP BY k, d"
    create("apst_keys", query)
    val before = mvDataVersion("apst_keys")
    sql("INSERT INTO apst_pairs VALUES ('a', DATE '2026-01-01', 'w'), ('b', DATE '2026-01-02', 'w'), (NULL, NULL, 'q')")
      .collect()
    appendState(refresh("apst_keys")) shouldBe "grouped"
    assertMvCorrect("apst_keys", query.replace(options, ""))
    changesSince("apst_keys", before) shouldBe 1L
  }

  it("recomputes at a whole-table overwrite, then keeps its rows again") {
    sql("CREATE TABLE apst_reset (k STRING, v BIGINT) USING DELTA")
    sql("INSERT INTO apst_reset SELECT concat('k', CAST(id % 5 AS STRING)), id FROM range(0, 50)").collect()
    val query = s"SELECT k, MAX(v) AS top, COUNT(*) AS n FROM apst_reset $options GROUP BY k"
    create("apst_reset_mv", query)
    sql("INSERT OVERWRITE TABLE apst_reset SELECT concat('k', CAST(id % 3 AS STRING)), id FROM range(100, 110)")
      .collect()
    appendState(refresh("apst_reset_mv")) shouldBe "absent"
    assertMvCorrect("apst_reset_mv", query.replace(options, ""))
    sql("INSERT INTO apst_reset SELECT concat('k', CAST(id % 4 AS STRING)), id FROM range(110, 120)").collect()
    appendState(refresh("apst_reset_mv")) shouldBe "grouped"
    assertMvCorrect("apst_reset_mv", query.replace(options, ""))
  }

  it("keeps its usual maintenance, and says why, for an aggregate it cannot add to") {
    sql("CREATE TABLE apst_avg (k STRING, v INT) USING DELTA")
    sql("INSERT INTO apst_avg VALUES ('a', 1), ('a', 2), ('b', 3)").collect()
    val query = s"SELECT k, AVG(v) AS mean FROM apst_avg $options GROUP BY k"
    create("apst_avg_mv", query)
    sql("INSERT INTO apst_avg VALUES ('a', 6), ('c', 4)").collect()
    appendState(refresh("apst_avg_mv")) shouldBe "kept:aggregate"
    assertMvCorrect("apst_avg_mv", query.replace(options, ""))
  }

  it("keeps its usual maintenance when the setting is off") {
    sql("CREATE TABLE apst_off (k STRING, v BIGINT) USING DELTA")
    sql("INSERT INTO apst_off VALUES ('a', 1), ('b', 2)").collect()
    val query = s"SELECT k, MAX(v) AS top FROM apst_off $options GROUP BY k"
    create("apst_off_mv", query)
    sql("INSERT INTO apst_off VALUES ('a', 5), ('c', 3)").collect()
    withGate(enabled = false)(appendState(refresh("apst_off_mv"))) shouldBe "kept:disabled"
    assertMvCorrect("apst_off_mv", query.replace(options, ""))
  }
}
