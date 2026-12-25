package org.openivm.spark.commands

import java.util.UUID

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{FeatureGate, MvCatalog, RefreshTypeCode}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A source-free (STATIC) view's rows depend only on its definition and the session's SQL settings. Each run of a
  * pipeline opens a new session, which can give an unread catalog another option, set a flag after its first
  * statement or bring other ids and partitioning. None of these changes the view's rows, so its refresh keeps it,
  * as it keeps one whose settings an earlier version recorded with every catalog option. Only settings that change
  * its rows, or make them fail, rebuild an AUTO view and make STRICT refuse. Every name uses the `svs_` prefix.
  */
class StaticViewSessionCdfSpec extends IvmParitySpecBase("static-view-session") with CdfMode {
  private val Warehouse = "spark.sql.catalog.svs_lake.warehouse"

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    "spark.sql.ansi.enabled"             -> "false",
    "spark.sql.session.timeZone"         -> "UTC",
    "spark.sql.catalog.svs_lake"         -> classOf[DeltaInputAliasCatalog].getName,
    Warehouse                            -> "/lake/create"
  )

  private def metadata(view: String) = MvCatalog.lookup(spark, TableIdentifier(view)).get

  private def create(view: String, policy: String, body: String, in: SparkSession = spark): Unit = {
    in.sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY $policy AS $body").collect()
    metadata(view).refreshType shouldBe RefreshTypeCode.Static
  }

  // A new session of the same cluster, as each run opens, with `settings` set before its first statement.
  private def session(settings: (String, String)*): SparkSession = {
    val next = spark.newSession()
    (settings :+ (Warehouse -> s"/lake/${UUID.randomUUID()}")).foreach { case (key, value) =>
      next.conf.set(key, value)
    }
    next
  }

  private def recordedIn(next: SparkSession, view: String): Boolean = {
    val meta  = metadata(view)
    val plans = Seq(next.sql(meta.querySql).queryExecution.analyzed)
    FullSourceSnapshot
      .settingsCandidates(
        next,
        ignoreBinaryOutputStyle = meta.properties.get(FullSourceSnapshot.StaticIgnoresBinaryStyleKey).contains("true"),
        plans = plans
      )
      .contains(meta.properties(FullSourceSnapshot.StaticSettingsKey))
  }

  private def refreshIn(next: SparkSession, view: String): Unit =
    next.sql(s"REFRESH MATERIALIZED VIEW $view").collect()

  // Two refreshes leave the view's table at its version, holding the rows its definition gives.
  private def assertKept(next: SparkSession, view: String, body: String): Unit = {
    val version = mvDataVersion(view)
    refreshIn(next, view)
    refreshIn(next, view)
    mvDataVersion(view) shouldBe version
    assertMvCorrect(view, body)
  }

  private def assertRefused(next: SparkSession, view: String, body: String): Unit = {
    val version = mvDataVersion(view)
    val message = intercept[IllegalStateException](refreshIn(next, view)).getMessage
    message should include("INCREMENTAL STRICT refuses a full refresh of")
    message should include("static_settings_changed")
    mvDataVersion(view) shouldBe version
    assertMvCorrect(view, body)
  }

  it("keeps STRICT source-free views, by their settings, in a session whose unread catalog has another option") {
    val views = Seq(
      "svs_dim" -> ("SELECT * FROM VALUES " +
        "(1, 'a', CAST(1.50 AS DECIMAL(5, 2)), DATE '2024-01-31', TIMESTAMP '2024-01-31 10:00:00'), " +
        "(2, 'b', CAST(2.25 AS DECIMAL(5, 2)), DATE '2024-02-29', TIMESTAMP '2024-02-29 23:30:00') " +
        "AS t(id, label, amount, day, ts)"),
      "svs_ranked" -> "SELECT ROW_NUMBER() OVER (ORDER BY id) AS rn, label FROM VALUES (2, 'b'), (1, 'a') AS t(id, label)"
    )
    val creating = session()
    views.foreach { case (view, body) => create(view, "INCREMENTAL STRICT", body, creating) }
    val next = session()
    views.foreach { case (view, body) =>
      withClue(view) {
        assertKept(next, view, body)
        recordedIn(next, view) shouldBe true
      }
    }
  }

  it("keeps a STRICT source-free view when REFRESH is the first statement of a session that sets a flag later") {
    val view = "svs_first"
    val body = "SELECT * FROM VALUES (1, 'x'), (2, 'y') AS t(code, name)"
    val flag = "spark.sql.svsRuntimeFlag"
    spark.conf.set(flag, "true")
    try create(view, "INCREMENTAL STRICT", body)
    finally spark.conf.unset(flag)
    assertKept(session(), view, body)
    recordedIn(session(), view) shouldBe false
  }

  it("keeps a STRICT source-free view whose settings an earlier version recorded with every catalog option") {
    val view = "svs_upgraded"
    val body = "SELECT * FROM VALUES (1, 'x'), (2, 'y') AS t(code, name)"
    create(view, "INCREMENTAL STRICT", body)
    val meta    = metadata(view)
    val earlier = session()
    val broad   = FullSourceSnapshot.settings(earlier, ignoreBinaryOutputStyle = true)
    broad should not be meta.properties(FullSourceSnapshot.StaticSettingsKey)
    MvCatalog.upsert(
      spark,
      meta.copy(properties = meta.properties.updated(FullSourceSnapshot.StaticSettingsKey, broad))
    )
    val next = session()
    recordedIn(next, view) shouldBe false
    assertKept(next, view, body)
  }

  it("keeps a STRICT source-free view whose rows read no time zone when a new session's zone differs") {
    val view = "svs_codes"
    val body = "SELECT * FROM VALUES (1, 'x'), (2, 'y') AS t(code, name)"
    create(view, "INCREMENTAL STRICT", body)
    val next = session("spark.sql.session.timeZone" -> "America/Los_Angeles", "spark.sql.shuffle.partitions" -> "7")
    recordedIn(next, view) shouldBe false
    assertKept(next, view, body)
  }

  it("refuses, typed, a STRICT source-free view whose rows a new session's time zone changes") {
    val view = "svs_instants"
    val body = "SELECT 1 AS id, TIMESTAMP '2024-01-01 00:00:00' AS ts"
    create(view, "INCREMENTAL STRICT", body)
    assertRefused(session("spark.sql.session.timeZone" -> "America/Los_Angeles"), view, body)
  }

  it("refuses, typed, STRICT source-free views whose rows a new session's ANSI mode changes or fails") {
    val views = Seq(
      "svs_sizes"   -> "SELECT id, size(CAST(NULL AS ARRAY<INT>)) AS n FROM VALUES (1) AS t(id)",
      "svs_wrapped" -> "SELECT a + b AS total FROM VALUES (2147483647, 1) AS t(a, b)",
      "svs_casts"   -> "SELECT CAST(v AS INT) AS n FROM VALUES ('12'), ('x') AS t(v)"
    )
    views.foreach { case (view, body) => create(view, "INCREMENTAL STRICT", body) }
    val next = session("spark.sql.ansi.enabled" -> "true")
    views.foreach { case (view, body) => withClue(view)(assertRefused(next, view, body)) }
  }

  it("rewrites an AUTO source-free view only when a new session changes its rows") {
    val same     = "svs_auto_codes"
    val sameSql  = "SELECT * FROM VALUES (1, 'a'), (2, 'b') AS t(id, label)"
    val zoned    = "svs_auto_instants"
    val zonedSql = "SELECT 1 AS id, TIMESTAMP '2024-01-01 00:00:00' AS ts"
    create(same, "AUTO", sameSql)
    create(zoned, "AUTO", zonedSql)
    val next = session("spark.sql.session.timeZone" -> "America/Los_Angeles")
    assertKept(next, same, sameSql)
    val version = mvDataVersion(zoned)
    refreshIn(next, zoned)
    mvDataVersion(zoned) should be > version
    val expected = next.sql(zonedSql)
    val columns  = expected.columns.toSeq
    val held     = next.table(zoned).select(columns.head, columns.tail: _*)
    held.exceptAll(expected).isEmpty shouldBe true
    expected.exceptAll(held).isEmpty shouldBe true
  }
}
