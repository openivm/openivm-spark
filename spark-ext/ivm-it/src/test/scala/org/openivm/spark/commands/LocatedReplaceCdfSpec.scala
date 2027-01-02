package org.openivm.spark.commands

import org.apache.spark.OpenIvmCostCountBus
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.actions.{AddFile, CommitInfo, RemoveFile}
import org.apache.spark.sql.execution.{FileSourceScanExec, QueryExecution}
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.util.QueryExecutionListener
import org.openivm.spark.common.{FeatureGate, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import scala.util.Random

/** Refreshes that remove the stored rows of changed keys at the positions they were compared at, without a MERGE. */
class LocatedReplaceCdfSpec extends IvmParitySpecBase("located-replace") with CdfMode with AdaptiveSparkPlanHelper {
  override protected def extraSparkConf: Map[String, String] =
    Map(
      FeatureGate.StateSyncAsyncEnabledKey -> "false",
      FeatureGate.ProfileRefreshKey        -> "true",
      // Delta records the row count of a file, which a deletion vector needs, with its statistics.
      "spark.databricks.delta.stats.collect"                      -> "true",
      "spark.databricks.delta.history.metricsEnabled"             -> "true",
      "spark.sql.shuffle.partitions"                              -> "3",
      "spark.sql.adaptive.enabled"                                -> "true",
      "spark.openivm.refresh.groupProjectionAffectedKeys.enabled" -> "true",
      "spark.openivm.delta.enableDeletionVectors"                 -> "true"
    )

  private val hash = "0123456789abcdef0123456789abcdef"
  private val strict =
    s"TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') REFRESH POLICY INCREMENTAL STRICT"

  private final class Refreshed(val steps: Seq[String], val storedRead: Long, val before: Long, val after: Long) {
    def ran(suffix: String): Boolean = steps.exists(_.endsWith(suffix))
  }

  private def same(a: DataFrame, b: DataFrame): Unit = {
    a.exceptAll(b).count() shouldBe 0L
    b.exceptAll(a).count() shouldBe 0L
  }

  private def log(view: String) = DeltaLog.forTable(spark, mvDataLocation(view))

  /** Refreshes `view`, and checks its rows against a recompute and its feed against its rows before and after. */
  private def refresh(view: String, body: String): Refreshed = {
    val location = mvDataLocation(view)
    val read     = new java.util.concurrent.atomic.AtomicLong()
    val listener = new QueryExecutionListener {
      override def onSuccess(name: String, qe: QueryExecution, durationNs: Long): Unit =
        collectWithSubqueries(qe.executedPlan) {
          case scan: FileSourceScanExec
              if scan.relation.location.rootPaths.exists(p => location.endsWith("/" + p.getName)) =>
            scan.metrics("numOutputRows").value
        }.foreach(n => read.addAndGet(n))
      override def onFailure(name: String, qe: QueryExecution, error: Exception): Unit = ()
    }
    val before = mvDataVersion(view)
    OpenIvmCostCountBus.drain(spark.sparkContext)
    spark.listenerManager.register(listener)
    val row =
      try {
        val receipt = sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()
        OpenIvmCostCountBus.drain(spark.sparkContext)
        receipt
      } finally spark.listenerManager.unregister(listener)
    Set("incremental_executed", "no_pending_deltas") should contain(row.getAs[String]("outcome"))
    assertMvCorrect(view, body)

    val after = mvDataVersion(view)
    after should be <= before + 1
    if (after > before) {
      def rows(version: Long) = spark.read.format("delta").option("versionAsOf", version).load(location)
      val columns             = rows(after).columns.map(c => s"`$c`").toSeq
      val feed = spark.read
        .format("delta")
        .option("readChangeFeed", "true")
        .option("startingVersion", after)
        .load(location)
      def side(kinds: String*) = feed.where(feed("_change_type").isin(kinds: _*)).selectExpr(columns: _*)
      same(
        rows(before).selectExpr(columns: _*).unionAll(side("insert", "update_postimage")),
        rows(after).selectExpr(columns: _*).unionAll(side("delete", "update_preimage"))
      )
    }
    val steps = RefreshProfileCatalog
      .scanAll(spark)
      .filter(_.refreshId == row.getAs[String]("refresh_id"))
      .map(_.stepName)
    new Refreshed(steps, read.get(), before, after)
  }

  it("repairs just two late ranking dates when four lookups only change unread timestamps") {
    import org.apache.spark.sql.catalyst.expressions.{Attribute, In, Literal, XxHash64}
    import org.apache.spark.sql.catalyst.plans.logical.Filter
    import scala.jdk.CollectionConverters._

    sql("""CREATE TABLE rd_fact USING DELTA AS SELECT 1 sub,2 reg,CAST(id%3 AS INT) sku,4 family,
      |DATE'2026-01-01'+CAST(id DIV 3 AS INT) dt,1 zone,CAST(id AS INT) rec,TIMESTAMP'2026-01-01' seen
      |FROM range(540)""".stripMargin)
    sql(
      """CREATE TABLE rd_quota USING DELTA AS SELECT 1 sub,2 reg,4 family,
      |DATE'2026-01-01'+CAST(id AS INT) dt,CAST(id AS INT) rec,TIMESTAMP'2026-01-01' seen FROM range(180)""".stripMargin
    )
    val lookups = Seq("sub" -> "1", "reg" -> "2", "sku" -> "explode(array(0,1,2))", "family" -> "4")
    lookups.foreach { case (key, value) =>
      sql(s"CREATE TABLE rd_$key USING DELTA AS SELECT $value $key,'label' name,TIMESTAMP'2026-01-01' observed")
    }
    def ranking(extra: String): String =
      s"""WITH q AS (SELECT *,ROW_NUMBER() OVER (PARTITION BY sub,reg,family,dt ORDER BY seen DESC,rec,STRUCT(*)) rn FROM rd_quota),
         |f AS (SELECT v.sub,v.reg,v.sku,v.dt,v.zone,v.rec,v.seen,q.seen qseen,a.name an,b.name bn,c.name cn,d.name dn,
         |ROW_NUMBER() OVER (PARTITION BY v.sub,v.reg,v.sku,v.dt,v.zone ORDER BY v.seen DESC,v.rec ASC$extra) rn
         |FROM rd_fact v JOIN rd_sub a ON a.sub=v.sub JOIN rd_reg b ON b.reg=v.reg JOIN rd_sku c ON c.sku=v.sku
         |LEFT JOIN rd_family d ON d.family=v.family LEFT JOIN q ON v.sub=q.sub AND v.reg=q.reg AND
         |v.family=q.family AND v.dt=q.dt AND q.rn=1),
         |g AS (SELECT sub,reg,sku,dt,an,bn,cn,dn,MAX(seen) stamp,MAX(qseen) qstamp,MAX(rec) val,
         |CONCAT_WS(',',SORT_ARRAY(COLLECT_SET(zone))) zones FROM f WHERE rn=1 GROUP BY sub,reg,sku,dt,an,bn,cn,dn),
         |h AS (SELECT *,COALESCE(DATEDIFF(CURRENT_DATE(),TO_DATE(stamp))>7,TRUE) OR
         |COALESCE(DATEDIFF(CURRENT_DATE(),TO_DATE(qstamp))>7,TRUE) stale FROM g)
         |SELECT *,ROW_NUMBER() OVER (PARTITION BY sub,reg,dt ORDER BY stale,val DESC,STRUCT(*)) pos,
         |DENSE_RANK() OVER (PARTITION BY sub,reg,dt ORDER BY stale,val DESC) ties FROM h SORT BY dt,pos""".stripMargin
    val cases = Seq(("rd_auto", "", 2L), ("rd_author", ",STRUCT(*)", 180L))
    val now   = java.time.Instant.parse("2026-07-01T12:00:00Z")
    cases.foreach { case (view, extra, _) =>
      EvaluationClock.withFixedClock(now)(sql(s"CREATE MATERIALIZED VIEW $view $strict AS ${ranking(extra)}"))
      val stored = org.openivm.spark.common.MvCatalog
        .lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view))
        .get
        .querySql
      stored.toLowerCase(java.util.Locale.ROOT) should not include "observed"
      if (extra.nonEmpty) stored should include("ORDER BY v.seen DESC,v.rec ASC,STRUCT(*)")
    }
    lookups.foreach { case (key, _) => sql(s"UPDATE rd_$key SET observed=TIMESTAMP'2026-06-30'") }
    sql("""INSERT INTO rd_fact SELECT 1,2,1,4,DATE'2026-01-01'+CAST(id AS INT),1,900,TIMESTAMP'2026-06-30'
      |FROM range(2)""".stripMargin)
    sql("INSERT INTO rd_quota SELECT 1,2,4,DATE'2026-01-01'+CAST(id AS INT),901,TIMESTAMP'2026-06-30' FROM range(2)")
    cases.foreach { case (view, extra, expectedDates) =>
      // Read the literal key predicate applied by the clocked slice, not the smaller set of rows its CDF writes.
      val filters = java.util.concurrent.ConcurrentHashMap.newKeySet[String]()
      val listener = new QueryExecutionListener {
        override def onFailure(name: String, qe: QueryExecution, error: Exception): Unit = ()
        override def onSuccess(name: String, qe: QueryExecution, nanos: Long): Unit =
          qe.analyzed
            .collectWithSubqueries { case f: Filter => f.condition }
            .foreach(_.foreach {
              case In(h: XxHash64, vs)
                  if h.children.forall(_.isInstanceOf[Attribute]) && vs.forall(_.isInstanceOf[Literal]) =>
                val fields = h.children.collect { case a: Attribute => a.name }
                if (fields.nonEmpty && fields.forall(Set("sub", "reg", "dt"))) {
                  filters.add(s"xxhash64(${fields.mkString(",")}) IN (${vs.map(_.sql).mkString(",")})")
                }
              case _ => ()
            })
      }
      OpenIvmCostCountBus.drain(spark.sparkContext)
      spark.listenerManager.register(listener)
      val result =
        try
          EvaluationClock.withFixedClock(now)(
            refresh(view, ranking(extra).replace("CURRENT_DATE()", "DATE'2026-07-01'"))
          )
        finally spark.listenerManager.unregister(listener)
      result.ran("calendar_flag_repair") shouldBe true
      def at(version: Long) = spark.read.format("delta").option("versionAsOf", version).load(mvDataLocation(view))
      val before            = at(result.before)
      val after             = at(result.after)
      val feed = spark.read
        .format("delta")
        .option("readChangeFeed", "true")
        .option("startingVersion", result.after)
        .option("endingVersion", result.after)
        .load(mvDataLocation(view))
      def images(kind: String, update: String) =
        feed.where(feed("_change_type").isin(kind, update)).selectExpr(before.columns.map(c => s"`$c`").toSeq: _*)
      same(images("delete", "update_preimage"), before.exceptAll(after))
      same(images("insert", "update_postimage"), after.exceptAll(before))
      val scopes = filters.asScala.toSet.map { (filter: String) =>
        before.where(filter).select("dt").distinct().collect().map(_.getDate(0).toLocalDate).toSet
      }
      val start = java.time.LocalDate.parse("2026-01-01")
      withClue(s"$view: $filters") { scopes shouldBe Set((0L until expectedDates).map(start.plusDays).toSet) }
    }
  }

  private def joined(p: String): String =
    s"""WITH base AS (
       |  SELECT f.ts, r.path AS owner, r.account FROM ${p}_events f
       |  JOIN (SELECT reg, path, account FROM ${p}_registry WHERE live) r ON f.reg = r.reg
       |)
       |SELECT b.ts, b.owner, COALESCE(h.hkey, 1) AS hkey, h.name FROM base b
       |LEFT JOIN ${p}_matches m ON b.account = m.account
       |LEFT JOIN ${p}_households h ON COALESCE(m.household, -1) = h.household""".stripMargin

  private def totals(p: String): String =
    s"""WITH items AS (
       |  SELECT 'note' AS kind, reg AS member, ts AS units FROM ${p}_notes
       |  UNION ALL SELECT 'event' AS kind, CAST(reg AS STRING) AS member, ts AS units FROM ${p}_events
       |)
       |SELECT DISTINCT kind, member, total, n FROM (
       |  SELECT kind, member, COUNT(*) OVER (PARTITION BY kind, member) AS n,
       |    SUM(units) OVER (PARTITION BY kind, member ORDER BY units
       |      ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS total
       |  FROM items)""".stripMargin

  private def tables(p: String): Unit = {
    sql(s"CREATE TABLE ${p}_events (ts INT, reg INT) USING DELTA")
    sql(s"CREATE TABLE ${p}_registry (reg INT, path STRING, account INT, live BOOLEAN) USING DELTA")
    sql(s"CREATE TABLE ${p}_matches (account INT, household INT) USING DELTA")
    sql(s"CREATE TABLE ${p}_households (household INT, hkey INT, name STRING) USING DELTA")
    // Twenty facts for each of 100 owners, each of them twice for owner 9. Owner 5 has no account, 6 is filtered out,
    // and 7 has no path.
    sql(s"INSERT INTO ${p}_events SELECT CAST(id AS INT), CAST(id % 100 AS INT) FROM range(2000)")
    sql(s"INSERT INTO ${p}_events SELECT ts, reg FROM ${p}_events WHERE reg = 9")
    sql(
      s"INSERT INTO ${p}_registry SELECT CAST(id AS INT), IF(id = 7, NULL, concat('p', id)), " +
        "IF(id = 5, NULL, CAST(id AS INT)), id <> 6 FROM range(100)"
    )
    sql(s"INSERT INTO ${p}_matches SELECT CAST(id AS INT), CAST(id % 10 AS INT) FROM range(50)")
    sql(s"INSERT INTO ${p}_households SELECT CAST(id AS INT), CAST(100 + id AS INT), NULL FROM range(10)")
    // Household -1 is the member an owner without a match defaults to.
    sql(s"INSERT INTO ${p}_households VALUES (-1, 7, 'none')")
  }

  it("computes the whole view once where the owners to repair hold most of its rows") {
    val (view, body) = ("lrw_status", joined("lrw"))
    tables("lrw")
    // Twelve facts for each of 10,000 more owners, whose accounts spread evenly over ten households.
    sql("INSERT INTO lrw_events SELECT CAST(id AS INT), CAST(1000 + id % 10000 AS INT) FROM range(120000)")
    sql(
      "INSERT INTO lrw_registry SELECT CAST(1000 + id AS INT), concat('w', id), CAST(1000 + id AS INT), true " +
        "FROM range(10000)"
    )
    sql("INSERT INTO lrw_matches SELECT CAST(1000 + id AS INT), CAST(id % 10 AS INT) FROM range(10000)")
    sql(s"CREATE MATERIALIZED VIEW $view $strict AS $body")
    assertMvCorrect(view, body)

    // Three households hold less than half of the rows.
    sql("UPDATE lrw_households SET hkey = hkey + 1000 WHERE household IN (1, 2, 3)")
    val few = refresh(view, body)
    few.ran("_whole_view_stage") shouldBe false
    few.after shouldBe few.before + 1

    // Seven hold most of them, while an owner leaves and one arrives.
    sql("UPDATE lrw_households SET hkey = hkey + 1000 WHERE household IN (1, 2, 3, 4, 5, 6, 7)")
    sql("UPDATE lrw_registry SET live = false WHERE reg = 1000")
    sql("INSERT INTO lrw_events VALUES (900000, 1009)")
    val most = refresh(view, body)
    most.ran("_whole_view_stage") shouldBe true
    most.ran("_selected_rows_stage") shouldBe false
    most.after shouldBe most.before + 1

    // Most accounts move to another household, which decides before any owner is traced.
    sql(
      "INSERT INTO lrw_matches SELECT CAST(100000 + id AS INT), CAST(id % 10 AS INT) FROM range(100000)"
    )
    refresh(view, body).ran("_whole_view_stage") shouldBe false
    sql("UPDATE lrw_matches SET household = (household + 1) % 10 WHERE account % 10 < 8")
    val input = refresh(view, body)
    input.ran("_whole_view_stage") shouldBe true
    input.ran("_domain_stage") shouldBe false
    input.after shouldBe input.before + 1

    // Most accounts move to a household with the same values, so no row of the view changes and nothing is written.
    sql(
      "INSERT INTO lrw_households SELECT household + 10, hkey, name FROM lrw_households WHERE household BETWEEN 0 AND 9"
    )
    refresh(view, body)
    sql("UPDATE lrw_matches SET household = household + 10 WHERE account % 10 < 8")
    val same = refresh(view, body)
    same.ran("_whole_view_stage") shouldBe true
    same.after shouldBe same.before

    // The next refresh reads the rewritten view as usual.
    sql("UPDATE lrw_matches SET household = 9 WHERE account = 1001")
    refresh(view, body).ran("_whole_view_stage") shouldBe false
  }

  it("reads the stored rows once and commits one MERGE's worth of file actions and changes") {
    val (view, body) = ("lrr_status", joined("lrr"))
    tables("lrr")
    sql(s"CREATE MATERIALIZED VIEW $view $strict AS $body")
    assertMvCorrect(view, body)
    val stored = spark.table(view).count()

    // A match moves: the rows of one owner change, among them one stored twice, and one arrives.
    sql("UPDATE lrr_matches SET household = 3 WHERE account = 9")
    sql("INSERT INTO lrr_events VALUES (9000, 1)")
    val moved = refresh(view, body)
    moved.ran("_located_replace") shouldBe true
    moved.storedRead should be <= stored
    val actions = log(view).getChanges(moved.after).next()._2
    val info    = actions.collectFirst { case i: CommitInfo => i }.get
    info.operation shouldBe "MERGE"
    info.operationMetrics.get("numTargetRowsDeleted") shouldBe "40"
    info.operationMetrics.get("numTargetRowsInserted") shouldBe "41"
    actions.exists { case f: AddFile => f.deletionVector != null; case _ => false } shouldBe true

    // The same owner again, whose rows now fill a file, and an owner in a file that already has a deletion vector.
    sql("UPDATE lrr_households SET name = 'three' WHERE household = 3")
    val again = refresh(view, body)
    again.ran("_located_replace") shouldBe true
    val vectors = log(view).update().allFiles.collect().filter(_.deletionVector != null)
    vectors should not be empty
    vectors.foreach(f => f.stats should include("\"tightBounds\":false"))

    // An owner without a path moves, and all its rows leave with the next batch, which moves no other owner.
    sql("UPDATE lrr_matches SET household = 1 WHERE account = 7")
    refresh(view, body).ran("_located_replace") shouldBe true
    sql("UPDATE lrr_registry SET live = false WHERE reg = 7")
    sql("UPDATE lrr_matches SET household = 2 WHERE account = 7")
    refresh(view, body).ran("_located_replace") shouldBe true

    // Every row changes, so every file goes.
    val held = log(view).update().allFiles.collect().map(_.path).toSet
    sql("UPDATE lrr_households SET hkey = hkey + 1000")
    val all = refresh(view, body)
    all.ran("_located_replace") shouldBe true
    val gone = log(view).getChanges(all.after).next()._2.collect { case r: RemoveFile => r.path }.toSet
    gone shouldBe held
    log(view).update().allFiles.collect().map(_.path).toSet.intersect(held) shouldBe empty
  }

  it("uses stored row positions even when the target was written without statistics") {
    val (view, body) = ("lrn_status", joined("lrn"))
    tables("lrn")
    val stats = "spark.databricks.delta.stats.collect"
    spark.conf.set(stats, "false")
    try {
      sql(s"CREATE MATERIALIZED VIEW $view $strict AS $body")
      val files = log(view).update().allFiles.collect()
      files should not be empty
      files.forall(_.numPhysicalRecords.isEmpty) shouldBe true
      for (household <- Seq(3, 4)) {
        sql(s"UPDATE lrn_matches SET household = $household WHERE account = 9")
        val moved = refresh(view, body)
        moved.ran("_located_replace") shouldBe true
        val info = log(view).getChanges(moved.after).next()._2.collectFirst { case i: CommitInfo => i }.get
        info.operationMetrics.get("numTargetRowsDeleted") shouldBe "40"
        info.operationMetrics.get("numTargetRowsInserted") shouldBe "40"
      }
    } finally spark.conf.set(stats, "true")
  }

  it("reads the stored rows of a few changed text keys once") {
    val view = "lrk_totals"
    val body =
      "SELECT LOWER(TRIM(owner)) AS owner, ts, SUM(ts) OVER (PARTITION BY LOWER(TRIM(owner))) AS total FROM lrk_events"
    sql("CREATE TABLE lrk_events (owner STRING, ts INT) USING DELTA")
    sql(
      "INSERT INTO lrk_events SELECT IF(id % 50 = 7, NULL, concat(IF(id % 2 = 0, 'P', ' p'), id % 50)), CAST(id AS INT) FROM range(1000)"
    )
    sql(s"CREATE MATERIALIZED VIEW $view $strict AS $body")
    Seq(
      "INSERT INTO lrk_events VALUES ('p3', 5000), ('new', 1)",
      "UPDATE lrk_events SET ts = ts + 1 WHERE owner IS NULL",
      "DELETE FROM lrk_events WHERE owner = 'P4'"
    ).foreach { change =>
      withClue(s"$change: ") {
        val stored = spark.table(view).count()
        sql(change)
        val written = refresh(view, body)
        written.ran("window_located_replace") shouldBe true
        written.ran("window_slice_replace") shouldBe false
        // One scan, which also counts the rows that a deletion vector hides.
        written.storedRead should be < 2 * stored
      }
    }
  }

  it("leaves a view that writes no deletion vectors to the MERGE") {
    val (view, body) = ("lrp_status", joined("lrp"))
    tables("lrp")
    sql(s"CREATE MATERIALIZED VIEW $view $strict AS $body")
    sql("UPDATE lrp_matches SET household = 3 WHERE account = 9")
    val vectors = "spark.databricks.delta.merge.deletionVectors.persistent"
    spark.conf.set(vectors, "false")
    val moved =
      try refresh(view, body)
      finally spark.conf.unset(vectors)
    moved.ran("_slice_merge") shouldBe true
    moved.ran("_located_replace") shouldBe false
  }

  it("matches a recompute over random batches of several commits, and so does a view that reads the feed") {
    val random = new Random(20261227)
    tables("lrx")
    sql("CREATE TABLE lrx_notes (ts INT, reg STRING, note STRING) USING DELTA")
    sql(
      "INSERT INTO lrx_notes SELECT IF(id % 17 = 0, NULL, CAST(id % 40 AS INT)), " +
        "IF(id % 13 = 0, NULL, concat(IF(id % 2 = 0, 'R', ' r'), id % 7)), IF(id % 11 = 0, NULL, concat('n', id % 90)) FROM range(1500)"
    )
    val views = Seq("lrx_status" -> joined("lrx"), "lrx_totals" -> totals("lrx"))
    views.foreach { case (view, body) => sql(s"CREATE MATERIALIZED VIEW $view $strict AS $body") }
    val counts = "SELECT owner, hkey, COUNT(*) AS n, SUM(ts) AS total FROM lrx_status GROUP BY owner, hkey"
    sql(s"CREATE MATERIALIZED VIEW lrx_counts AS $counts")

    def n(bound: Int)            = random.nextInt(bound)
    def orNull(value: => String) = if (n(6) == 0) "NULL" else value
    def commits: Seq[() => String] = Seq(
      () => s"INSERT INTO lrx_events VALUES (${n(2500)}, ${n(110)}), (${orNull(n(50).toString)}, ${n(110)})",
      () => s"INSERT INTO lrx_events SELECT ts, reg FROM lrx_events WHERE ts % 97 = ${n(97)}",
      () => s"DELETE FROM lrx_events WHERE ts % 89 = ${n(89)}",
      () => s"UPDATE lrx_events SET reg = ${orNull(n(110).toString)} WHERE ts % 101 = ${n(101)}",
      () => s"UPDATE lrx_registry SET account = ${orNull(n(60).toString)} WHERE reg = ${n(100)}",
      () => s"UPDATE lrx_registry SET path = ${orNull(s"'p${n(100)}'")}, live = ${n(4) > 0} WHERE reg = ${n(100)}",
      () => s"UPDATE lrx_matches SET household = ${orNull(n(12).toString)} WHERE account % 25 = ${n(25)}",
      () => s"DELETE FROM lrx_matches WHERE account = ${n(60)}",
      () => s"INSERT INTO lrx_matches VALUES (${50 + n(50)}, ${n(12)})",
      () =>
        s"UPDATE lrx_households SET hkey = ${orNull(n(50).toString)}, name = 'h${n(5)}' WHERE household = ${n(11) - 1}",
      () => s"INSERT INTO lrx_notes VALUES (${orNull(n(40).toString)}, ${orNull(s"'r${n(7)}'")}, 'n${n(90)}')",
      () => s"DELETE FROM lrx_notes WHERE ts = ${n(40)} AND note = 'n${n(90)}'",
      () =>
        s"UPDATE lrx_notes SET note = ${orNull(s"'n${n(90)}'")} WHERE ts <=> ${orNull(n(40).toString)} AND LOWER(TRIM(reg)) = 'r${n(7)}'"
    )
    val located = views.map(_._1 -> new java.util.concurrent.atomic.AtomicInteger()).toMap
    (1 to 14).foreach { batch =>
      val applied = Seq.fill(1 + n(5))(commits(n(commits.size))())
      withClue(s"batch $batch: ${applied.mkString("; ")}: ") {
        applied.foreach(sql(_))
        views.foreach { case (view, body) =>
          if (refresh(view, body).ran("_located_replace")) located(view).incrementAndGet()
        }
        sql("REFRESH MATERIALIZED VIEW lrx_counts")
        assertMvCorrect("lrx_counts", counts)
      }
    }
    located.foreach { case (view, times) => withClue(view)(times.get should be > 3) }
  }
}
