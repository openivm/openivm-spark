package org.openivm.spark.common.rocksdb

import java.io.File

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.openivm.spark.commands.{CommandConcurrencyInjection, RefreshEvidence}
import org.openivm.spark.common.{FeatureGate, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{InterceptMode, IvmParitySpecBase}

/** Refresh evidence in intercept mode (#358). CREATE and a FULL refresh read every source at the version its ledger
  * records under the source's lock, and an incremental refresh records the version its consumed staged changes reach,
  * so each one replays exactly. Every refresh runs its compiled program.
  */
class InterceptRefreshEvidenceSpec extends IvmParitySpecBase("intercept-refresh-evidence") with InterceptMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncUriKey          -> new File(warehouseDir, "state-sync-remote").toURI.toString,
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    FeatureGate.ProfileRefreshKey        -> "true"
  )
  override protected def compiledProgramOnly: Boolean = true

  private val json = new ObjectMapper()

  private def latest(view: String): JsonNode =
    RefreshProfileCatalog
      .scanAll(spark)
      .filter(_.stepName == RefreshEvidence.StepName)
      .sortBy(_.profileTimestamp.getTime)
      .map(row => json.readTree(row.detail))
      .filter(_.get("view").asText().split('.').last == view)
      .last

  private def version(table: String): Long =
    sql(s"DESCRIBE HISTORY $table").selectExpr("max(version)").head().getLong(0)

  /** The evidence names `bindings` with a version for every source, and replays the view's committed rows. */
  private def assertReplays(view: String, row: JsonNode, basis: String, versions: Map[String, Long]): Unit = {
    row.get("basis").asText() shouldBe basis
    val sources = row.get("sources")
    val recorded = (0 until sources.size()).map { i =>
      val source = sources.get(i)
      source.get("binding").asText() should (be("exact") or be("consumed"))
      source.get("name").asText().split('.').last -> source.get("version").asLong()
    }.toMap
    recorded shouldBe versions
    val refreshId = row.get("refresh_id").asText()
    val actual    = RefreshEvidence.actual(spark, view, refreshId)
    val columns   = actual.columns.toSeq
    val expected  = RefreshEvidence.expected(spark, view, refreshId).select(columns.head, columns.tail: _*)
    expected.exceptAll(actual).count() shouldBe 0L
    actual.exceptAll(expected).count() shouldBe 0L
  }

  it("replays intercept CREATE, incremental and no-op refreshes at the versions they read") {
    val src = "iev_src"
    sql(s"CREATE TABLE $src (k INT, v BIGINT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1, 10), (2, 20), (2, 5)")
    val views = Seq(
      "iev_auto"   -> ("AUTO", s"SELECT k, SUM(v) AS total, COUNT(*) AS n FROM $src GROUP BY k"),
      "iev_strict" -> ("INCREMENTAL STRICT", s"SELECT k, SUM(v) AS total, COUNT(*) AS n FROM $src GROUP BY k"),
      "iev_ranked" -> (
        "INCREMENTAL STRICT",
        s"SELECT k, v FROM (SELECT k, v, ROW_NUMBER() OVER (PARTITION BY k ORDER BY v DESC) AS rn FROM $src) " +
          "WHERE rn = 1"
      )
    )
    views.foreach { case (view, (policy, query)) =>
      sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY $policy AS $query")
      assertReplays(view, latest(view), RefreshEvidence.SnapshotBound, Map(src -> version(src)))
    }
    sql(s"INSERT INTO $src VALUES (1, 1), (3, 30)")
    views.foreach { case (view, (_, query)) =>
      val collected = version(src)
      // A write that commits after the refresh collected its changes stays pending for the next refresh.
      var fired = false
      CommandConcurrencyInjection.withAfterRefreshCollect {
        if (!fired) { fired = true; sql(s"INSERT INTO $src VALUES (2, 7)") }
      }(refreshMv(view))
      fired shouldBe true
      val incremental = latest(view)
      incremental.get("outcome").asText() shouldBe "incremental_executed"
      assertReplays(view, incremental, RefreshEvidence.ConsumedWatermark, Map(src -> collected))
      refreshMv(view)
      assertMvCorrect(view, query)
      assertReplays(view, latest(view), RefreshEvidence.ConsumedWatermark, Map(src -> version(src)))
      refreshMv(view)
      assertReplays(view, latest(view), RefreshEvidence.ConsumedWatermark, Map(src -> version(src)))
    }
  }

  it("replays an intercept join at the versions its staged changes reach") {
    sql("CREATE TABLE iev_fact (id INT, k INT) USING DELTA")
    sql("CREATE TABLE iev_dim (k INT, label STRING) USING DELTA")
    sql("INSERT INTO iev_fact VALUES (1, 1), (2, 2), (3, 9)")
    sql("INSERT INTO iev_dim VALUES (1, 'one'), (2, 'two')")
    val query = "SELECT f.id, d.label FROM iev_fact f LEFT JOIN iev_dim d ON f.k = d.k"
    sql(s"CREATE MATERIALIZED VIEW iev_join REFRESH POLICY AUTO AS $query")
    def versions = Map("iev_fact" -> version("iev_fact"), "iev_dim" -> version("iev_dim"))
    assertReplays("iev_join", latest("iev_join"), RefreshEvidence.SnapshotBound, versions)
    Seq("INSERT INTO iev_dim VALUES (9, 'nine')", "UPDATE iev_fact SET k = 2 WHERE id = 1").foreach { change =>
      sql(change)
      refreshMv("iev_join")
      latest("iev_join").get("outcome").asText() shouldBe "incremental_executed"
      assertMvCorrect("iev_join", query)
      assertReplays("iev_join", latest("iev_join"), RefreshEvidence.ConsumedWatermark, versions)
    }
  }

  it("replays intercept FULL refreshes at the versions they read") {
    val src  = "iev_full_src"
    val view = "iev_full"
    val body = s"SELECT k, v, CURRENT_TIMESTAMP() AS observed_at FROM $src"
    sql(s"CREATE TABLE $src (k INT, v BIGINT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1, 10), (2, 20)")
    sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY FULL AS $body")
    assertReplays(view, latest(view), RefreshEvidence.SnapshotBound, Map(src -> version(src)))
    sql(s"INSERT INTO $src VALUES (3, 30)")
    refreshMv(view)
    val full = latest(view)
    full.get("outcome").asText() shouldBe "full_refresh_executed"
    assertReplays(view, full, RefreshEvidence.SnapshotBound, Map(src -> version(src)))
  }
}
