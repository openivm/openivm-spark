package org.openivm.spark.commands

import java.io.File

import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{CdfWatermarkCatalog, DeltaTableVersion, FeatureGate, MvCatalog, RetainedDeltaRows}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A view with a relation-local Delta input goes longer than an input's `delta.logRetentionDuration` (30 days)
  * without a refresh while the input keeps changing. At the input's next checkpoint, Delta's log cleanup deletes
  * commits the view has not read (#313).
  */
class InputLogCleanupSpec extends IvmParitySpecBase("input-log-cleanup") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.sql.session.timeZone"         -> "UTC",
    FeatureGate.StateSyncAsyncEnabledKey -> "false"
  )

  private val hash = "0123456789abcdef0123456789abcdef"

  private def meta(mv: String) = MvCatalog.lookup(spark, TableIdentifier(mv)).get

  private def refresh(mv: String): (String, String) = {
    val row = sql(s"REFRESH MATERIALIZED VIEW $mv EXPECT QUERY HASH '$hash' IF EXISTS").head()
    row.getAs[String]("outcome") -> row.getAs[String]("reason")
  }

  private def create(mv: String, query: String, strict: Boolean): Unit =
    sql(
      s"CREATE MATERIALIZED VIEW $mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
        (if (strict) "REFRESH POLICY INCREMENTAL STRICT " else "") + s"AS $query"
    )

  private def cursors(mv: String): Map[String, Long] =
    CdfWatermarkCatalog.getAll(spark, MvCommandHelper.metaName(meta(mv).name), meta(mv).sourceTables)

  private def progress(mv: String) =
    (
      mvDataVersion(mv),
      meta(mv),
      cursors(mv),
      RetainedDeltaRows.pending(spark, MvCommandHelper.metaName(meta(mv).name)),
      spark.table(mv).collect().map(_.toString).sorted.toSeq
    )

  private def logDir(table: String) = new File(DeltaTableVersion.requireSnapshot(spark, table).deltaLog.logPath.toUri)

  private def commits(table: String): Seq[Long] =
    logDir(table)
      .listFiles()
      .map(_.getName)
      .collect {
        case n if n.matches("\\d{20}\\.json") => n.take(20).toLong
      }
      .toSeq
      .sorted

  // With in-commit timestamps off, Delta dates a commit by its log files. Date all of them a month back.
  private def age(table: String): Unit = {
    val month = System.currentTimeMillis() - 31L * 24 * 3600 * 1000
    logDir(table)
      .listFiles()
      .filter(f => f.isFile && !f.getName.startsWith("."))
      .foreach(f => f.setLastModified(month) shouldBe true)
    DeltaLog.clearCache()
  }

  /** A month without a refresh while `table` receives three commits before and three after it. Every commit writes a
    * checkpoint, and at the first one after the month Delta's log cleanup deletes the expired commit files below it,
    * including the first commit the views have not read.
    */
  private def month(table: String, commit: Int => Unit): Unit = {
    val consumed = DeltaTableVersion.latest(spark, table)
    (1 to 3).foreach(commit)
    age(table)
    (4 to 6).foreach(commit)
    commits(table).head shouldBe consumed + 4
  }

  private def tables(prefix: String): (String, String) = {
    val (src, lkp) = (s"${prefix}_src", s"${prefix}_lkp")
    sql(
      s"CREATE TABLE $src (id INT, g STRING, v INT, owner STRING, ts TIMESTAMP) USING DELTA " +
        "TBLPROPERTIES ('delta.checkpointInterval'='1')"
    )
    sql(
      s"INSERT INTO $src VALUES (1,'a',10,'x',TIMESTAMP '2024-01-01'), (2,'b',20,'y',TIMESTAMP '2024-01-02'), " +
        "(3,'a',30,'x',TIMESTAMP '2024-01-03'), (4,'b',40,'y',TIMESTAMP '2024-01-04')"
    )
    sql(s"CREATE TABLE $lkp (id STRING, tag STRING) USING DELTA TBLPROPERTIES ('delta.checkpointInterval'='1')")
    sql(s"INSERT INTO $lkp VALUES ('x','X')")
    sql(s"INSERT INTO $lkp VALUES ('y','Y')")
    (src, lkp)
  }

  private def lookupCommit(lkp: String)(i: Int): Unit =
    if (i == 2) sql(s"UPDATE $lkp SET tag = 'Y$i' WHERE id = 'y'")
    else sql(s"INSERT INTO $lkp VALUES ('k$i','K$i')")

  private def sourceCommit(src: String)(i: Int): Unit =
    if (i == 2) sql(s"UPDATE $src SET v = v + $i WHERE id = 2")
    else sql(s"INSERT INTO $src VALUES (${100 + i},'b',$i,'x',TIMESTAMP '2024-02-01')")

  private def body(src: String, lookup: String, clocked: Boolean): String =
    if (!clocked) s"SELECT d.id, d.v, o.tag FROM $src d LEFT JOIN $lookup o ON d.owner = o.id"
    else
      s"""WITH cutoff AS (SELECT current_timestamp() AS ts),
         |events AS (SELECT e.* FROM $src e CROSS JOIN cutoff WHERE e.ts <= cutoff.ts),
         |states AS (SELECT *, lead(v) OVER (PARTITION BY g ORDER BY id, struct(*)) AS following FROM events)
         |SELECT coalesce(s.g, '-') AS k, s.id, s.following, o.tag FROM states s
         |LEFT JOIN $lookup o ON s.owner = o.id""".stripMargin

  private def incremental(views: Seq[String], oracle: String, tables: Seq[String]): Unit =
    views.foreach { mv =>
      refresh(mv)._1 shouldBe "incremental_executed"
      assertMvCorrect(mv, oracle)
      meta(mv).lastVersion shouldBe mvDataVersion(mv)
      cursors(mv) shouldBe tables.map(t => s"default.$t" -> DeltaTableVersion.latest(spark, t)).toMap
    }

  /** An AUTO view and its STRICT twin over the same inputs, refreshed after a month in which log cleanup removed
    * unread commits of `aged`, or of no input. AUTO rebuilds from the current snapshots; STRICT refuses without
    * changes, naming the view, the input and the recovery, which then rebuilds it.
    */
  private def scenario(prefix: String, mode: String, aged: String, clocked: Boolean = false): Unit = {
    val (src, lkp)     = tables(prefix)
    val lookup         = (opts: String) => s"(SELECT id, max(tag) AS tag FROM $lkp$opts GROUP BY id)"
    val oracle         = body(src, lookup(""), clocked)
    val local          = body(src, lookup(s" WITH ('changeFeedMode'='$mode','skipChangeCommits'='false')"), clocked)
    val (auto, strict) = (s"${prefix}_auto", s"${prefix}_strict")
    create(auto, local, strict = false)
    create(strict, local, strict = true)
    val views = Seq(auto, strict)
    sql(s"INSERT INTO $src VALUES (5,'a',50,'y',TIMESTAMP '2024-01-05')")
    sql(s"UPDATE $lkp SET tag = 'X1' WHERE id = 'x'")
    incremental(views, oracle, Seq(src, lkp))
    aged match {
      case "lookup" => month(lkp, lookupCommit(lkp))
      case "source" => month(src, sourceCommit(src))
      case _ =>
        (1 to 6).foreach(lookupCommit(lkp))
        commits(lkp).head shouldBe 0L
    }
    sql(s"INSERT INTO $src VALUES (6,'b',60,'x',TIMESTAMP '2024-01-06')")
    if (aged == "none") incremental(views, oracle, Seq(src, lkp))
    else {
      val table = if (aged == "lookup") lkp else src
      refresh(auto) shouldBe ("correctness_repair_executed" -> "delta_input_history_rebuilt")
      assertMvCorrect(auto, oracle)
      val before = progress(strict)
      val error  = intercept[DeltaInputs.MissingDeltaInputHistoryException](refresh(strict))
      SparkCommandCompat.errorCondition(error) shouldBe Some("OPENIVM_INPUT_REBASELINE_REQUIRED")
      error.getSqlState shouldBe "55000"
      val remedy = s"ALTER MATERIALIZED VIEW $strict RESUME INPUTS FROM CURRENT SNAPSHOT"
      error.getMessage should (include("Delta input history is unavailable") and include(table) and include(remedy))
      error.getMessage should not include "DELTA_MISSING_FILES_UNEXPECTED_VERSION"
      progress(strict) shouldBe before
      sql(remedy)
      meta(strict).refreshPolicy shouldBe org.openivm.spark.common.RefreshPolicy.IncrementalStrict
      assertMvCorrect(strict, oracle)
    }
    sql(s"INSERT INTO $src VALUES (7,'a',70,'y',TIMESTAMP '2024-01-07')")
    sql(s"UPDATE $lkp SET tag = 'Y9' WHERE id = 'y'")
    incremental(views, oracle, Seq(src, lkp))
  }

  it("rebuilds an AUTO cdf lookup and refuses its STRICT twin after log cleanup removed unread lookup commits") {
    scenario("ilc_cdf", "cdf", "lookup")
  }

  it("rebuilds an AUTO log-mode lookup and refuses its STRICT twin after log cleanup on the lookup") {
    scenario("ilc_log", "log", "lookup")
  }

  it("rebuilds an AUTO cdf lookup and refuses its STRICT twin after log cleanup on the driving table") {
    scenario("ilc_src", "cdf", "source")
  }

  it("rebuilds an AUTO clocked lookup and refuses its STRICT twin after log cleanup on the lookup") {
    scenario("ilc_clock", "cdf", "lookup", clocked = true)
  }

  it("keeps both twins incremental across the same lookup commits without log cleanup") {
    scenario("ilc_none", "cdf", "none")
  }

  it("starts a fresh skip baseline after transaction-log cleanup only with explicit consent") {
    val src = "ilc_skip_source"
    val mv  = "ilc_skip_mv"
    sql(s"CREATE TABLE $src (k INT, v INT) USING DELTA TBLPROPERTIES ('delta.checkpointInterval'='1')")
    sql(s"INSERT INTO $src VALUES (1,10)")
    val query = s"SELECT k, v FROM $src WITH ('changeFeedMode'='log','skipChangeCommits'='true')"
    create(mv, query, strict = true)
    month(src, i => if (i == 2) sql(s"UPDATE $src SET v=20 WHERE k=1") else sql(s"INSERT INTO $src VALUES ($i,30)"))
    val before = progress(mv)
    intercept[Exception](refresh(mv))
    progress(mv) shouldBe before
    MvCommandHelper.withSessionConf(
      spark,
      Map("spark.openivm.deltaInputs.freshSnapshotOnExpiredSkip.enabled" -> "true")
    ) {
      refresh(mv)
    }
    assertMvCorrect(mv, s"SELECT k, v FROM $src")
    sql(s"DELETE FROM $src WHERE k=1")
    sql(s"INSERT INTO $src VALUES (7,40)")
    refresh(mv)
    assertMvCorrect(mv, "SELECT * FROM VALUES (1,20),(1,20),(3,30),(4,30),(5,30),(6,30),(7,40) AS t(k,v)")
  }

  it("preserves recovery for legacy CTE readers when log cleanup removes unread commits") {
    val src = "ilc_legacy_gap"
    sql(s"CREATE TABLE $src (k INT) USING DELTA TBLPROPERTIES ('delta.checkpointInterval'='1')")
    sql(s"INSERT INTO $src VALUES (0)")
    def query(options: String) = s"WITH q AS (SELECT k FROM $src$options) SELECT k FROM q"
    val ordinary               = "ilc_gap_ordinary"
    val local                  = "ilc_gap_local"
    val strict                 = "ilc_gap_strict"
    val inputs                 = query(" WITH ('changeFeedMode'='log','skipChangeCommits'='false')")
    create(ordinary, query(""), strict = false)
    create(local, inputs, strict = false)
    create(strict, inputs, strict = true)
    Seq(ordinary, local, strict).foreach { mv =>
      val saved = meta(mv)
      val key   = SourceReadColumns.Property
      MvCatalog.updateProperties(
        spark,
        saved.name,
        saved.properties.updated(key, saved.properties(key).replace("\"ordered\":true,", ""))
      )
      SourceReadColumns.recorded(meta(mv)).get.order shouldBe empty
    }
    month(src, i => sql(s"INSERT INTO $src VALUES ($i)"))
    refresh(ordinary) shouldBe ("full_refresh_executed" -> "cdf_rebaseline")
    assertMvCorrect(ordinary, query(""))
    refresh(local) shouldBe ("correctness_repair_executed" -> "delta_input_history_rebuilt")
    assertMvCorrect(local, query(""))
    val before = progress(strict)
    val error  = intercept[DeltaInputs.MissingDeltaInputHistoryException](refresh(strict))
    SparkCommandCompat.errorCondition(error) shouldBe Some("OPENIVM_INPUT_REBASELINE_REQUIRED")
    error.getMessage should include("RESUME INPUTS FROM CURRENT SNAPSHOT")
    progress(strict) shouldBe before
  }

  it("keeps a named STRICT CTE incremental when only the consumed snapshot expired") {
    val src = "ilc_named_src"
    val mv  = "ilc_named_mv"
    sql(s"CREATE TABLE $src (k INT) USING DELTA TBLPROPERTIES ('delta.checkpointInterval'='1')")
    sql(s"INSERT INTO $src VALUES (1)")
    val query = s"WITH q AS (SELECT k FROM $src) SELECT k FROM q"
    create(mv, query, strict = true)
    val consumed = DeltaTableVersion.latest(spark, src)
    age(src)
    sql(s"INSERT INTO $src VALUES (2)")
    commits(src).head shouldBe consumed + 1
    incremental(Seq(mv), query, Seq(src))
  }

  // Delta 3.2 deletes expired files up to the first newer one, so the oldest remaining commits can precede every
  // remaining checkpoint and no longer rebuild a snapshot. Delta 4.2 only deletes below a checkpoint.
  it("keeps ordinary CDF views incremental once log cleanup removed the source version they consumed") {
    val src = "ilc_ord_src"
    sql(s"CREATE TABLE $src (id INT, g STRING, v INT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1,'a',10), (2,'b',20)")
    val views = Seq(
      "ilc_ord_agg"  -> s"SELECT g, COUNT(*) AS n, SUM(v) AS s FROM $src GROUP BY g",
      "ilc_ord_proj" -> s"SELECT id, g, v FROM $src WHERE v > 15"
    )
    views.foreach { case (mv, query) => create(mv, query, strict = mv.endsWith("_proj")) }
    def refreshed(): Unit = views.foreach { case (mv, query) => incremental(Seq(mv), query, Seq(src)) }
    sql(s"INSERT INTO $src VALUES (3,'a',30)")
    refreshed()
    val consumed = DeltaTableVersion.latest(spark, src)
    age(src)
    (consumed + 1 to (consumed / 10 + 1) * 10).foreach(i => sql(s"INSERT INTO $src VALUES ($i,'b',$i)"))
    if (!spark.version.startsWith("4.")) commits(src).head shouldBe consumed + 1
    sql(s"UPDATE $src SET v = v + 1 WHERE id = 1")
    refreshed()
    sql(s"DELETE FROM $src WHERE id = 2")
    refreshed()
  }
}
