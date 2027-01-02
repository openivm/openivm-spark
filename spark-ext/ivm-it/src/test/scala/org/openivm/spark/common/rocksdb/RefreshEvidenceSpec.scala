package org.openivm.spark.common.rocksdb

import java.io.File
import java.sql.Timestamp

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import com.fasterxml.jackson.databind.node.ObjectNode
import org.apache.spark.sql.catalyst.util.DateTimeUtils
import org.openivm.spark.commands.{CommandConcurrencyInjection, EvaluationClock, RefreshEvidence}
import org.openivm.spark.common.{FeatureGate, RefreshProfileCatalog, RefreshProfileRow}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class RefreshEvidenceSpec extends IvmParitySpecBase("refresh-evidence") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncUriKey          -> new File(warehouseDir, "state-sync-remote").toURI.toString,
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    FeatureGate.ProfileRefreshKey        -> "true"
  )

  private val json = new ObjectMapper()

  private def evidence(view: String): Seq[JsonNode] =
    RefreshProfileCatalog
      .scanAll(spark)
      .filter(_.stepName == RefreshEvidence.StepName)
      .sortBy(_.profileTimestamp.getTime)
      .map(row => json.readTree(row.detail))
      .filter(_.get("view").asText().split('.').last == view)

  private def latest(view: String): JsonNode = evidence(view).last

  private def sourceNames(row: JsonNode): Seq[String] = {
    val sources = row.get("sources")
    (0 until sources.size()).map(i => sources.get(i).get("name").asText().split('.').last)
  }

  private def clockMicros(row: JsonNode): Long = row.get("evaluation_clock").get("micros").asLong()

  private def assertReplays(view: String, row: JsonNode): Unit = {
    val refreshId = row.get("refresh_id").asText()
    val actual    = RefreshEvidence.actual(spark, view, refreshId)
    val columns   = actual.columns.toSeq
    val expected  = RefreshEvidence.expected(spark, view, refreshId).select(columns.head, columns.tail: _*)
    actual.count() should be > 0L
    expected.exceptAll(actual).count() shouldBe 0L
    actual.exceptAll(expected).count() shouldBe 0L
  }

  it("replays CREATE, incremental and no-op refreshes at the snapshots they committed") {
    val src = "rev_agg_src"
    val mv  = "rev_agg_mv"
    sql(s"CREATE TABLE $src (k INT, v BIGINT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1, 10), (2, 20)")
    sql(
      s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS " +
        s"SELECT k, SUM(v) AS total, COUNT(*) AS n FROM $src GROUP BY k"
    )
    val created = latest(mv)
    created.get("operation").asText() shouldBe "create"
    created.get("basis").asText() shouldBe RefreshEvidence.SnapshotBound

    sql(s"INSERT INTO $src VALUES (1, 1), (3, 30)")
    var fired = false
    CommandConcurrencyInjection.withAfterRefreshCollect {
      if (!fired) {
        fired = true
        sql(s"INSERT INTO $src VALUES (2, 5)")
      }
    }(refreshMv(mv))
    fired shouldBe true
    val incremental = latest(mv)
    incremental.get("outcome").asText() shouldBe "incremental_executed"
    incremental.get("basis").asText() shouldBe RefreshEvidence.ConsumedWatermark
    sourceNames(incremental) shouldBe Seq(src)

    refreshMv(mv)
    val caughtUp = latest(mv)
    refreshMv(mv)
    val noop = latest(mv)
    noop.get("refresh_id").asText() should not be caughtUp.get("refresh_id").asText()
    noop.get("mv_version").asLong() shouldBe caughtUp.get("mv_version").asLong()
    Seq(created, incremental, caughtUp, noop).foreach(assertReplays(mv, _))
    RefreshEvidence.createRefreshId(spark, mv) shouldBe created.get("refresh_id").asText()
  }

  it("replays a qualified projection after its locked upstream has advanced") {
    val parent = "rev_locked_parent"
    val child  = "rev_locked_child"
    val policy = "REFRESH POLICY INCREMENTAL STRICT"
    sql("CREATE TABLE rev_locked_input USING DELTA AS SELECT 1 AS k, 10 AS v")
    sql(s"CREATE MATERIALIZED VIEW $parent $policy AS SELECT k, v FROM rev_locked_input")
    sql(s"CREATE MATERIALIZED VIEW $child $policy AS SELECT p.k, p.v + 1 AS x FROM default.$parent p")
    sql("INSERT INTO rev_locked_input VALUES (2, 20)")
    refreshMv(parent)
    refreshMv(child)
    val row = latest(child)
    row.get("outcome").asText() shouldBe "incremental_executed"
    RefreshProfileCatalog
      .scanAll(spark)
      .exists(r =>
        r.refreshId == row.get("refresh_id").asText() && r.stepName == "locked_definition_analysis"
      ) shouldBe true
    sql("INSERT INTO rev_locked_input VALUES (3, 30)")
    refreshMv(parent)
    assertReplays(child, row)
  }

  it("replays the exact statement clock of strictly incremental ranked views") {
    val src = "rev_rank_src"
    val mv  = "rev_rank_mv"
    sql(s"CREATE TABLE $src (k INT, v BIGINT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1, 10), (2, 20)")
    sql(
      s"""CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS
         |WITH ranked AS (
         |  SELECT k,v,row_number() OVER (PARTITION BY k ORDER BY v DESC) AS r FROM $src
         |)
         |SELECT k,v,current_timestamp() AS checked FROM ranked WHERE r=1""".stripMargin
    )
    val created = latest(mv)
    sql(s"INSERT INTO $src VALUES (1, 30)")
    refreshMv(mv)
    val updated = latest(mv)
    updated.get("outcome").asText() shouldBe "incremental_executed"
    Seq(created, updated).foreach { row =>
      row.get("clock_binding").asText() shouldBe EvaluationClock.Bound
      assertReplays(mv, row)
    }
    clockMicros(updated) should be > clockMicros(created)
  }

  it("records and replays the statement clock of declared FULL refreshes") {
    val src = "rev_clock_src"
    val mv  = "rev_clock_mv"
    val body =
      s"SELECT k, v, CURRENT_TIMESTAMP() AS observed_at, CURRENT_DATE() AS observed_on FROM $src " +
        "WHERE CURRENT_TIMESTAMP() >= TIMESTAMP '2000-01-01 00:00:00'"
    sql(s"CREATE TABLE $src (k INT, v BIGINT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1, 10), (2, 20)")
    sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY FULL AS $body")
    val created = latest(mv)
    sql(s"INSERT INTO $src VALUES (3, 30)")
    refreshMv(mv)
    val first = latest(mv)
    Thread.sleep(5)
    refreshMv(mv)
    val second = latest(mv)

    first.get("outcome").asText() shouldBe "full_refresh_executed"
    second.get("outcome").asText() shouldBe "full_refresh_executed"
    Seq(created, first, second).foreach { row =>
      row.get("clock_dependent").asBoolean() shouldBe true
      row.get("clock_binding").asText() shouldBe EvaluationClock.Bound
      row.get("basis").asText() shouldBe RefreshEvidence.SnapshotBound
    }
    clockMicros(created) should be < clockMicros(first)
    clockMicros(first) should be < clockMicros(second)
    val observed = spark.table(mv).selectExpr("MIN(observed_at)", "MAX(observed_at)").head()
    DateTimeUtils.fromJavaTimestamp(observed.getTimestamp(0)) shouldBe clockMicros(second)
    DateTimeUtils.fromJavaTimestamp(observed.getTimestamp(1)) shouldBe clockMicros(second)
    Seq(created, first, second).foreach(assertReplays(mv, _))
  }

  it("names the base tables behind a catalog view") {
    val src = "rev_view_src"
    val mv  = "rev_view_mv"
    sql(s"CREATE TABLE $src (k INT, v BIGINT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1, 10), (2, -1)")
    sql(s"CREATE VIEW rev_view_positive AS SELECT k, v FROM $src WHERE v > 0")
    sql(
      s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY FULL AS " +
        "SELECT k, SUM(v) AS total FROM rev_view_positive GROUP BY k"
    )
    sql(s"INSERT INTO $src VALUES (2, 7), (3, -4)")
    refreshMv(mv)
    val rows = evidence(mv)
    rows.map(_.get("outcome").asText()).last shouldBe "full_refresh_executed"
    rows.foreach { row =>
      sourceNames(row) shouldBe Seq(src)
      assertReplays(mv, row)
    }
    sql(s"CREATE OR REPLACE VIEW rev_view_positive AS SELECT k, v FROM $src WHERE v < 0")
    intercept[IllegalArgumentException](
      RefreshEvidence.expected(spark, mv, rows.last.get("refresh_id").asText())
    ).getMessage should include("rev_view_mv reads changed")
  }

  it("records the views an operation read, not the views present when it finished") {
    val src  = "rev_race_src"
    val view = "rev_race_positive"
    sql(s"CREATE TABLE $src (k INT, v BIGINT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1, 10), (2, -1)")
    sql(s"CREATE VIEW $view AS SELECT k, v FROM $src WHERE v > 0")
    def swap(predicate: String): Unit = sql(s"CREATE OR REPLACE VIEW $view AS SELECT k, v FROM $src WHERE $predicate")
    def create(mv: String): Unit =
      sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY FULL AS SELECT k, SUM(v) AS total FROM $view GROUP BY k")
    def failure(mv: String): String =
      intercept[IllegalArgumentException](
        RefreshEvidence.expected(spark, mv, latest(mv).get("refresh_id").asText())
      ).getMessage

    CommandConcurrencyInjection.withAfterCreateDataWrite(swap("v < 0"))(create("rev_race_create_mv"))
    failure("rev_race_create_mv") should include("reads changed")

    swap("v > 0")
    create("rev_race_refresh_mv")
    sql(s"INSERT INTO $src VALUES (3, 4)")
    CommandConcurrencyInjection.withBeforeRefreshFinalize(swap("v < 0"))(refreshMv("rev_race_refresh_mv"))
    failure("rev_race_refresh_mv") should include("reads changed")

    swap("v > 0")
    create("rev_race_writer_mv")
    sql(s"INSERT INTO $src VALUES (4, 6)")
    val catalog  = spark.sessionState.catalog
    val recorded = catalog.getTableMetadata(spark.sessionState.sqlParser.parseTableIdentifier(view))
    CommandConcurrencyInjection.withBeforeRefreshCapture(swap("v < 0"))(refreshMv("rev_race_writer_mv"))
    catalog.alterTable(recorded)
    try assertReplays("rev_race_writer_mv", latest("rev_race_writer_mv"))
    catch {
      case e: IllegalArgumentException => e.getMessage should include("reads changed")
    }
    refreshMv("rev_race_writer_mv")
    val actual   = spark.table("rev_race_writer_mv").select("k", "total")
    val expected = sql(s"SELECT k, SUM(v) AS total FROM $src WHERE v > 0 GROUP BY k")
    actual.exceptAll(expected).count() shouldBe 0L
    expected.exceptAll(actual).count() shouldBe 0L
    assertReplays("rev_race_writer_mv", latest("rev_race_writer_mv"))
  }

  it("replays the public names of a view whose reserved output alias is stored under a physical name") {
    val src = "rev_alias_src"
    val mv  = "rev_alias_mv"
    sql(s"CREATE TABLE $src (k INT, v BIGINT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1, 10), (2, 20)")
    sql(
      s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS " +
        s"SELECT k, SUM(v) AS openivm_total FROM $src GROUP BY k"
    )
    sql(s"INSERT INTO $src VALUES (1, 5)")
    refreshMv(mv)
    evidence(mv).foreach(assertReplays(mv, _))
  }

  it("refuses to replay committed rows through a changed public filter or limit") {
    val src = "rev_topk_src"
    val mv  = "rev_topk_mv"
    sql(s"CREATE TABLE $src (id INT, amount INT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1, 10), (2, 40), (3, 20), (4, 50), (5, 30)")
    sql(
      s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL AS " +
        s"SELECT id, amount FROM $src ORDER BY amount DESC, id LIMIT 3"
    )
    sql(s"INSERT INTO $src VALUES (6, 45)")
    refreshMv(mv)
    val limited = latest(mv)
    assertReplays(mv, limited)
    sql(s"ALTER MATERIALIZED VIEW $mv SET REFRESH POLICY FULL").collect()
    intercept[IllegalArgumentException](
      RefreshEvidence.actual(spark, mv, limited.get("refresh_id").asText())
    ).getMessage should include("public filter or limit")
  }

  it("binds consumed versions to the source the view recorded, not the table now under its name") {
    val src = "rev_bind_src"
    val mv  = "rev_bind_mv"
    sql(s"CREATE TABLE $src (k INT, v BIGINT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1, 10)")
    sql(
      s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS " +
        s"SELECT k, SUM(v) AS total FROM $src GROUP BY k"
    )
    val tableId = latest(mv).get("sources").get(0).get("table_id").asText()
    sql(s"INSERT INTO $src VALUES (1, 5), (2, 20)")
    var fired = false
    CommandConcurrencyInjection.withBeforeRefreshFinalize {
      if (!fired) {
        fired = true
        sql(s"DROP TABLE $src")
        sql(s"CREATE TABLE $src (k INT, v BIGINT) USING DELTA")
        sql(s"INSERT INTO $src VALUES (1, 1)")
        sql(s"INSERT INTO $src VALUES (2, 2)")
      }
    }(refreshMv(mv))
    fired shouldBe true
    val consumed = latest(mv)
    consumed.get("outcome").asText() shouldBe "incremental_executed"
    consumed.get("sources").get(0).get("table_id").asText() shouldBe tableId
    intercept[IllegalArgumentException](
      RefreshEvidence.expected(spark, mv, consumed.get("refresh_id").asText())
    ).getMessage should include("was replaced")
  }

  it("keeps the evidence replayable after local state is lost") {
    val src = "rev_restore_src"
    val mv  = "rev_restore_mv"
    sql(s"CREATE TABLE $src (k INT, v BIGINT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1, 10)")
    sql(
      s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS " +
        s"SELECT k, SUM(v) AS total FROM $src GROUP BY k"
    )
    sql(s"INSERT INTO $src VALUES (1, 5), (2, 20)")
    refreshMv(mv)
    val before = evidence(mv)

    OpenIvmRocksDBRegistry.closeAll()
    deleteDir(new File(warehouseDir, "_openivm"))
    OpenIvmStateSync.resetForTesting()

    val after = evidence(mv)
    after.map(_.toString) shouldBe before.map(_.toString)
    after.foreach(assertReplays(mv, _))
    RefreshEvidence.createRefreshId(spark, mv) shouldBe after.head.get("refresh_id").asText()
  }

  it("refuses to replay under changed SQL settings, session values or unknown query flags") {
    val src  = "rev_guard_src"
    val mv   = "rev_guard_mv"
    val body = s"SELECT k, SUM(v) AS total FROM $src GROUP BY k"
    sql(s"CREATE TABLE $src (k INT, v BIGINT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1, 10), (2, 20)")
    sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY FULL AS $body")
    val replaced = RefreshEvidence.createRefreshId(spark, mv)
    sql(s"DROP MATERIALIZED VIEW $mv")
    sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY FULL AS $body")
    val created   = latest(mv)
    val refreshId = RefreshEvidence.createRefreshId(spark, mv)
    refreshId should not be replaced
    refreshId shouldBe created.get("refresh_id").asText()

    val ansi     = "spark.sql.ansi.enabled"
    val original = spark.conf.getAll.get(ansi)
    spark.conf.set(ansi, (!spark.conf.get(ansi).toBoolean).toString)
    try {
      intercept[IllegalArgumentException](RefreshEvidence.expected(spark, mv, refreshId)).getMessage should
        include("SQL settings")
      intercept[IllegalArgumentException](RefreshEvidence.actual(spark, mv, refreshId)).getMessage should
        include("SQL settings")
    } finally original.fold(spark.conf.unset(ansi))(spark.conf.set(ansi, _))
    assertReplays(mv, created)

    Seq("nondeterministic", "clock_dependent").foreach { field =>
      val unknownId = s"${refreshId}_$field"
      val unknown   = created.deepCopy[ObjectNode]()
      unknown.put("refresh_id", unknownId).putNull(field)
      RefreshProfileCatalog.record(
        spark,
        Seq(
          RefreshProfileRow(
            unknownId,
            created.get("view").asText(),
            new Timestamp(System.currentTimeMillis()),
            Int.MaxValue,
            RefreshEvidence.StepName,
            0L,
            json.writeValueAsString(unknown)
          )
        )
      )
      intercept[IllegalArgumentException](RefreshEvidence.expected(spark, mv, unknownId)).getMessage should
        include(s"did not record whether its query is $field")
    }

    val session = "rev_guard_db"
    sql(s"CREATE MATERIALIZED VIEW $session REFRESH POLICY FULL AS SELECT k, CURRENT_DATABASE() AS db FROM $src")
    intercept[IllegalArgumentException](
      RefreshEvidence.expected(spark, session, RefreshEvidence.createRefreshId(spark, session))
    ).getMessage should include("session value")

    val sampled = "rev_guard_sample"
    sql(s"CREATE MATERIALIZED VIEW $sampled REFRESH POLICY FULL AS SELECT k, v FROM $src TABLESAMPLE (50 PERCENT)")
    latest(sampled).get("nondeterministic").asBoolean() shouldBe true
    intercept[IllegalArgumentException](
      RefreshEvidence.expected(spark, sampled, RefreshEvidence.createRefreshId(spark, sampled))
    ).getMessage should include("nondeterministic")
  }
}
