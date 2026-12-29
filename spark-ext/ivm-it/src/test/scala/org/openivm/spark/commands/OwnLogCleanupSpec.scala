package org.openivm.spark.commands

import java.io.File
import java.net.URI

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.actions.AddCDCFile
import org.openivm.spark.common.{CdfWatermarkCatalog, DeltaTableVersion, FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A view goes longer than its table's `delta.logRetentionDuration` (30 days) without a refresh while maintenance
  * commits to that table. At the next checkpoint, Delta's log cleanup deletes the commit of the view's last refresh,
  * and possibly maintenance commits after it (#315).
  */
abstract class OwnLogCleanupScenarios(slug: String) extends IvmParitySpecBase(slug) with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.sql.session.timeZone"         -> "UTC",
    FeatureGate.StateSyncAsyncEnabledKey -> "false"
  )

  private val hash = "0123456789abcdef0123456789abcdef"

  protected def meta(mv: String) = MvCatalog.lookup(spark, TableIdentifier(mv)).get

  protected def refresh(mv: String): (String, String) = {
    val row = sql(s"REFRESH MATERIALIZED VIEW $mv EXPECT QUERY HASH '$hash' IF EXISTS").head()
    row.getAs[String]("outcome") -> row.getAs[String]("reason")
  }

  // Every commit to a view's table writes a checkpoint, so log cleanup can follow any commit.
  protected def create(mv: String, query: String, strict: Boolean = false): Unit = {
    val interval = "spark.databricks.delta.properties.defaults.checkpointInterval"
    spark.conf.set(interval, "1")
    try
      sql(
        s"CREATE MATERIALIZED VIEW $mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
          (if (strict) "REFRESH POLICY INCREMENTAL STRICT " else "") + s"AS $query"
      )
    finally spark.conf.unset(interval)
  }

  private def logDir(mv: String) = new File(new URI(meta(mv).location + "/_delta_log"))

  protected def commits(mv: String): Seq[Long] =
    logDir(mv)
      .listFiles()
      .map(_.getName)
      .collect {
        case n if n.matches("\\d{20}\\.json") => n.take(20).toLong
      }
      .toSeq
      .sorted

  // With in-commit timestamps off, Delta dates a commit by its log files. Date those through `version` a month back.
  protected def age(mv: String, version: Long): Unit = {
    val month = System.currentTimeMillis() - 31L * 24 * 3600 * 1000
    logDir(mv)
      .listFiles()
      .filter(f => f.isFile && f.getName.matches("\\d{20}\\..*") && f.getName.take(20).toLong <= version)
      .foreach(f => f.setLastModified(month) shouldBe true)
    DeltaLog.clearCache()
  }

  protected def vacuum(mv: String): Unit = {
    val path   = meta(mv).location
    val before = DeltaTableVersion.latest(spark, path)
    spark.sql(s"VACUUM delta.`$path` RETAIN 168 HOURS").collect()
    DeltaTableVersion.latest(spark, path) shouldBe before + 2
  }

  /** A month without a refresh while `first` and then VACUUM commit to the view's table. At the next checkpoint,
    * Delta's log cleanup deletes the expired commit files below it: the last refresh's, and with `gone` those of
    * `first` too.
    */
  protected def month(mv: String, gone: Boolean, first: String => Unit = vacuum): Unit = {
    val last = meta(mv).lastVersion
    mvDataVersion(mv) shouldBe last
    first(mv)
    age(mv, if (gone) mvDataVersion(mv) else last)
    vacuum(mv)
    if (gone) commits(mv).head should be > last + 1 else commits(mv).head shouldBe last + 1
  }

  protected def progress(mv: String) =
    (
      mvDataVersion(mv),
      meta(mv),
      CdfWatermarkCatalog.getAll(spark, MvCommandHelper.metaName(meta(mv).name), meta(mv).sourceTables),
      spark.table(mv).collect().map(_.toString).sorted.toSeq
    )

  protected def source(prefix: String): String = {
    val src = s"${prefix}_src"
    sql(s"CREATE TABLE $src (id INT, g STRING, v INT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1,'a',10),(2,'b',20),(3,'a',30),(4,'b',40)")
    src
  }

  protected def refreshed(views: Seq[(String, String)], outcome: String = "incremental_executed"): Unit =
    views.foreach { case (mv, query) =>
      refresh(mv)._1 shouldBe outcome
      assertMvCorrect(mv, query)
      meta(mv).lastVersion shouldBe mvDataVersion(mv)
    }

  protected val aggregate = (src: String) => s"SELECT g, COUNT(*) AS n, SUM(v) AS s FROM $src GROUP BY g"

  // The next refresh, a month later, runs in a new process that has verified no exact-text cut yet.
  protected def newProcess(): Unit = {
    val verified = ExactTextCdf.getClass.getDeclaredFields.filter(_.getName.endsWith("verified")).head
    verified.setAccessible(true)
    verified.get(ExactTextCdf).asInstanceOf[java.util.Set[_]].clear()
  }
}

/** Every commit after the last refresh remains. They prove the table still holds its rows, so refresh stays
  * incremental and exact.
  */
class OwnLogCleanupSpec extends OwnLogCleanupScenarios("own-log-cleanup") {

  /** The views' last refresh, a month of maintenance, then an insert-only batch and an INSERT with an UPDATE. */
  private def survive(src: String, views: Seq[(String, String)]): Unit = {
    sql(s"INSERT INTO $src VALUES (5,'a',50)")
    refreshed(views)
    views.foreach { case (mv, _) => month(mv, gone = false) }
    newProcess()
    sql(s"INSERT INTO $src VALUES (6,'b',60)")
    refreshed(views)
    sql(s"INSERT INTO $src VALUES (7,'a',70)")
    sql(s"UPDATE $src SET v = v + 1 WHERE id = 2")
    refreshed(views)
  }

  it("keeps aggregate and window views incremental after log cleanup removed their last refresh's commit") {
    val src = source("olc_win")
    val views = Seq(
      "olc_win_agg" -> aggregate(src),
      "olc_win_rn"  -> s"SELECT id, g, v, ROW_NUMBER() OVER (PARTITION BY g ORDER BY id, v) AS rn FROM $src",
      "olc_win_top" -> (s"SELECT id, g, v FROM (SELECT id, g, v, ROW_NUMBER() OVER (PARTITION BY g ORDER BY v DESC, id) " +
        s"AS rn FROM $src) t WHERE rn = 1"),
      "olc_win_run" -> (s"SELECT id, g, SUM(v) OVER (PARTITION BY g ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND " +
        s"CURRENT ROW) AS rs FROM $src")
    )
    views.foreach { case (mv, query) => create(mv, query, strict = mv.endsWith("_rn")) }
    survive(src, views)
  }

  it("keeps projection, join and LAG views incremental, and acknowledges the maintenance of a quiet refresh") {
    val src = source("olc_join")
    sql("CREATE TABLE olc_join_dim (g STRING, label STRING) USING DELTA")
    sql("INSERT INTO olc_join_dim VALUES ('a','A')")
    val views = Seq(
      "olc_join_proj" -> s"SELECT id, g, v FROM $src WHERE v > 15",
      "olc_join_lj"   -> s"SELECT s.id, s.v, d.label FROM $src s LEFT JOIN olc_join_dim d ON s.g = d.g",
      "olc_join_lag"  -> s"SELECT id, g, v, LAG(v) OVER (PARTITION BY g ORDER BY id) AS pv FROM $src"
    )
    views.foreach { case (mv, query) => create(mv, query, strict = mv.endsWith("_lj")) }
    sql(s"INSERT INTO $src VALUES (5,'a',50)")
    refreshed(views)
    views.foreach { case (mv, _) => month(mv, gone = false) }
    newProcess()
    refreshed(views, "no_pending_deltas")
    sql(s"INSERT INTO $src VALUES (6,'b',60)")
    sql("INSERT INTO olc_join_dim VALUES ('b','B')")
    refreshed(views)
    sql(s"DELETE FROM $src WHERE id = 1")
    refreshed(views)
  }

  it("acknowledges quiet CHECK changes and target maintenance without another write") {
    val src   = source("olc_check")
    val mv    = "olc_check_agg"
    val query = aggregate(src)
    create(mv, query)
    Seq("ADD CONSTRAINT positive CHECK (v > 0)", "DROP CONSTRAINT positive").zipWithIndex.foreach { case (ddl, index) =>
      sql(s"ALTER TABLE $src $ddl")
      refresh(mv)._1 shouldBe "noop_fast_exit"
      sql(s"ALTER TABLE delta.`${meta(mv).location}` SET TBLPROPERTIES ('delta.checkpointInterval'='${5 + index}')")
      val head = mvDataVersion(mv)
      head should be > meta(mv).lastVersion
      refresh(mv)._1 shouldBe "no_pending_deltas"
      meta(mv).lastVersion shouldBe head
      mvDataVersion(mv) shouldBe head
      assertMvCorrect(mv, query)
    }
  }

  it("acknowledges target maintenance on a quiet STRICT refresh without writing another version") {
    val src   = source("olc_quiet")
    val mv    = "olc_quiet_agg"
    val query = aggregate(src)
    create(mv, query, strict = true)
    Seq("noop_fast_exit", "cdf_net_zero_skip").foreach { outcome =>
      if (outcome == "noop_fast_exit") sql(s"ALTER TABLE $src SET TBLPROPERTIES ('delta.checkpointInterval'='8')")
      else {
        sql(s"INSERT INTO $src VALUES (9,'c',90)")
        sql(s"DELETE FROM $src WHERE id = 9")
      }
      sql(s"ALTER TABLE delta.`${meta(mv).location}` SET TBLPROPERTIES ('delta.checkpointInterval'='8')")
      val head = mvDataVersion(mv)
      head should be > meta(mv).lastVersion
      refresh(mv)._1 shouldBe outcome
      meta(mv).lastVersion shouldBe head
      mvDataVersion(mv) shouldBe head
      assertMvCorrect(mv, query)
    }
  }

  it("keeps a chained parent and child incremental after log cleanup on both of their tables") {
    val src    = source("olc_chain")
    val parent = "olc_chain_p"
    val child  = "olc_chain_c"
    create(parent, aggregate(src))
    create(child, s"SELECT g, s FROM $parent WHERE s > 30", strict = true)
    survive(src, Seq(parent -> aggregate(src), child -> s"SELECT g, s FROM (${aggregate(src)}) p WHERE s > 30"))
  }

  it("keeps exact-text relation-local views incremental after log cleanup removed their last refresh's commit") {
    val src   = source("olc_local")
    val local = s"FROM $src WITH ('changeFeedMode'='cdf','skipChangeCommits'='false')"
    val views = Seq(
      "olc_local_proj" -> s"SELECT id, g, v FROM $src",
      "olc_local_rn"   -> s"SELECT id, g, v, ROW_NUMBER() OVER (PARTITION BY g ORDER BY id, v) AS rn FROM $src"
    )
    views.foreach { case (mv, query) => create(mv, query.replace(s"FROM $src", local), strict = mv.endsWith("_rn")) }
    survive(src, views)
  }

  it("keeps a clocked text-window view incremental after log cleanup removed its last refresh's commit") {
    sql("CREATE TABLE olc_clock_events (resource STRING, n INT, occurred TIMESTAMP, owner STRING) USING DELTA")
    sql("INSERT INTO olc_clock_events VALUES ('r',1,TIMESTAMP '2024-01-01','x'), ('r',2,TIMESTAMP '2024-01-02','y')")
    sql("CREATE TABLE olc_clock_tags (id STRING, tag STRING) USING DELTA")
    sql("INSERT INTO olc_clock_tags VALUES ('x','A'), ('y','B')")
    val mv = "olc_clock_mv"
    val query =
      """WITH cutoff AS (SELECT current_timestamp() ts),
        |events AS (SELECT e.* FROM olc_clock_events e CROSS JOIN cutoff WHERE e.occurred <= cutoff.ts),
        |states AS (SELECT *, lead(n) OVER (PARTITION BY resource ORDER BY n, struct(*)) AS following FROM events)
        |SELECT coalesce(resource,'-') k, n, following, t.tag FROM states s
        |LEFT JOIN (SELECT id, max(tag) tag FROM olc_clock_tags GROUP BY id) t ON s.owner=t.id""".stripMargin
    create(mv, query, strict = true)
    def clocked(): Unit = {
      refresh(mv) shouldBe ("incremental_executed" -> "clocked_window_partition")
      assertMvCorrect(mv, query)
      meta(mv).lastVersion shouldBe mvDataVersion(mv)
    }
    sql("INSERT INTO olc_clock_events VALUES ('r',3,TIMESTAMP '2024-01-03','y')")
    clocked()
    month(mv, gone = false)
    newProcess()
    sql("INSERT INTO olc_clock_events VALUES ('s',4,TIMESTAMP '2024-01-04','x')")
    clocked()
    sql("UPDATE olc_clock_events SET n = 5 WHERE n = 1")
    clocked()
  }
}

/** Log cleanup also removed commits after the last refresh, or a remaining commit changed the table's rows. Nothing
  * proves the table still holds the last refresh's rows: AUTO recomputes the view, STRICT refuses.
  */
class OwnLogCleanupRecoverySpec extends OwnLogCleanupScenarios("own-log-cleanup-recovery") {

  private final class ChildCase(
      val parent: String,
      val auto: String,
      val strict: String,
      val oracle: String,
      val changeVersion: Long,
      val latestVersion: Long
  )

  private def childCase(prefix: String): ChildCase = {
    val src            = source(prefix)
    val parent         = s"${prefix}_parent"
    val (auto, strict) = (s"${prefix}_auto", s"${prefix}_strict")
    val child          = (p: String) => s"SELECT g, s FROM $p WHERE s > 30"
    val oracle         = child(s"(${aggregate(src)}) p")
    create(parent, aggregate(src))
    create(auto, child(parent))
    create(strict, child(parent), strict = true)
    sql(s"INSERT INTO $src VALUES (5,'a',50)")
    refreshed(Seq(parent -> aggregate(src), auto -> oracle, strict -> oracle))
    val consumed = meta(parent).lastVersion
    sql(s"INSERT INTO $src VALUES (6,'b',60)")
    refreshed(Seq(parent -> aggregate(src)))
    age(parent, consumed)
    vacuum(parent)
    val changeVersion = consumed + 1L
    commits(parent).head shouldBe changeVersion
    new ChildCase(parent, auto, strict, oracle, changeVersion, DeltaTableVersion.latest(spark, meta(parent).location))
  }

  private def changeDataFile(parent: String, version: Long): File = {
    val log = DeltaLog.forTable(spark, new Path(meta(parent).location))
    log.update()
    val path = log
      .getChanges(version, failOnDataLoss = true)
      .next()
      ._2
      .collectFirst { case file: AddCDCFile => file.path }
      .get
    new File(new Path(log.dataPath, path).toUri)
  }

  it("recomputes an AUTO view once log cleanup also removed maintenance after its last refresh") {
    val src   = source("olcr_auto")
    val views = Seq("olcr_auto_agg" -> aggregate(src), "olcr_auto_proj" -> s"SELECT id, g, v FROM $src WHERE v > 15")
    views.foreach { case (mv, query) => create(mv, query) }
    sql(s"INSERT INTO $src VALUES (5,'a',50)")
    refreshed(views)
    views.foreach { case (mv, _) => month(mv, gone = true) }
    sql(s"INSERT INTO $src VALUES (6,'b',60)")
    views.foreach { case (mv, query) =>
      refresh(mv) shouldBe ("full_refresh_executed" -> "target_history_unavailable")
      assertMvCorrect(mv, query)
      meta(mv).lastVersion shouldBe mvDataVersion(mv)
    }
    sql(s"UPDATE $src SET v = v + 1 WHERE id = 2")
    refreshed(views)
  }

  it("refuses a STRICT view once log cleanup removed maintenance after its last refresh, then recovers in place") {
    val src   = source("olcr_strict")
    val mv    = "olcr_strict_rn"
    val query = s"SELECT id, g, v, ROW_NUMBER() OVER (PARTITION BY g ORDER BY id, v) AS rn FROM $src"
    create(mv, query, strict = true)
    sql(s"INSERT INTO $src VALUES (5,'a',50)")
    refreshed(Seq(mv -> query))
    month(mv, gone = true)
    sql(s"INSERT INTO $src VALUES (6,'b',60)")
    val before  = progress(mv)
    val refused = intercept[Exception](refresh(mv)).getMessage
    refused should (include("INCREMENTAL STRICT refuses a full refresh") and include(mv) and
      include("target_history_unavailable") and include("log cleanup") and
      include(s"$mv` SET REFRESH POLICY FULL") and include(s"$mv` SET REFRESH POLICY INCREMENTAL STRICT"))
    intercept[Exception](refresh(mv)).getMessage should include("target_history_unavailable")
    progress(mv) shouldBe before
    sql(s"ALTER MATERIALIZED VIEW $mv SET REFRESH POLICY FULL")
    sql(s"ALTER MATERIALIZED VIEW $mv SET REFRESH POLICY INCREMENTAL STRICT")
    assertMvCorrect(mv, query)
    meta(mv).lastVersion shouldBe mvDataVersion(mv)
    sql(s"UPDATE $src SET v = v + 1 WHERE id = 2")
    refreshed(Seq(mv -> query))
  }

  it("uses the complete parent CDF after log cleanup for AUTO and STRICT children") {
    val input   = childCase("olcr_child_cdf")
    val cdfFile = changeDataFile(input.parent, input.changeVersion)
    cdfFile.exists() shouldBe true
    val cdfRows = spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", input.changeVersion)
      .option("endingVersion", input.changeVersion)
      .load(meta(input.parent).location)
      .select("g", "s", "_change_type")
      .collect()
      .map(row => (row.getString(0), row.getLong(1), row.getString(2)))
      .toSet
    cdfRows should contain(("b", 60L, "update_preimage"))
    cdfRows should contain(("b", 120L, "update_postimage"))

    Seq(input.auto, input.strict).foreach { child =>
      refresh(child) shouldBe ("incremental_executed" -> "projection_cdf_net")
      assertMvCorrect(child, input.oracle)
      progress(child)._3 shouldBe Map(meta(child).sourceTables.head -> input.latestVersion)
    }
  }

  it("rebaselines AUTO and refuses STRICT when the parent CDF is missing after log cleanup") {
    val input   = childCase("olcr_child_missing_cdf")
    val cdfFile = changeDataFile(input.parent, input.changeVersion)
    cdfFile.delete() shouldBe true
    val before = progress(input.strict)

    refresh(input.auto) shouldBe ("full_refresh_executed" -> "cdf_rebaseline")
    assertMvCorrect(input.auto, input.oracle)
    progress(input.auto)._3 shouldBe Map(meta(input.auto).sourceTables.head -> input.latestVersion)

    val refusal = intercept[Exception](refresh(input.strict)).getMessage
    refusal should include("INCREMENTAL STRICT refuses a full refresh")
    refusal should include("cdf_change_data_unavailable")
    progress(input.strict) shouldBe before
  }

  it("still treats a foreign write as state lag once log cleanup removed the last refresh's commit") {
    val src   = source("olcr_foreign")
    val views = Seq("olcr_foreign_a" -> aggregate(src), "olcr_foreign_s" -> aggregate(src))
    views.foreach { case (mv, query) => create(mv, query, strict = mv.endsWith("_s")) }
    sql(s"INSERT INTO $src VALUES (5,'a',50)")
    refreshed(views)
    val foreign = (mv: String) => {
      val path = meta(mv).location
      spark.sql(s"INSERT INTO delta.`$path` SELECT * FROM delta.`$path` LIMIT 1").collect()
      ()
    }
    views.foreach { case (mv, _) => month(mv, gone = false, foreign) }
    sql(s"INSERT INTO $src VALUES (6,'b',60)")
    val before = progress("olcr_foreign_s")
    intercept[Exception](refresh("olcr_foreign_s")).getMessage should include("state_lag")
    progress("olcr_foreign_s") shouldBe before
    refresh("olcr_foreign_a") shouldBe ("full_refresh_executed" -> "state_lag")
    assertMvCorrect("olcr_foreign_a", aggregate(src))
  }
}
