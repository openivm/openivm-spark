package org.openivm.spark.commands

import org.apache.spark.OpenIvmCostCountBus
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.actions.{AddFile, CommitInfo, RemoveFile}
import org.apache.spark.sql.execution.{FileSourceScanExec, QueryExecution}
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.util.QueryExecutionListener
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{FeatureGate, MvCatalog, RefreshProfileCatalog}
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

  private final class Refreshed(
      steps: Seq[(String, String)],
      val storedRead: Long,
      val before: Long,
      val after: Long
  ) {
    def ran(suffix: String): Boolean     = steps.exists(_._1.endsWith(suffix))
    def all(suffix: String): Seq[String] = steps.collect { case (name, detail) if name.endsWith(suffix) => detail }
    def step(suffix: String): String =
      steps
        .collectFirst { case (name, detail) if name.endsWith(suffix) => detail }
        .getOrElse(fail(s"No $suffix in ${steps.map(_._1)}"))
  }

  private def same(a: DataFrame, b: DataFrame): Unit = {
    a.exceptAll(b).count() shouldBe 0L
    b.exceptAll(a).count() shouldBe 0L
  }

  private def took(ms: Long): String = RepairLimit.recorded(ms, RepairLimit.cluster(spark))

  /** The suites disable the limit, whose decisions depend on how long a load took. */
  private def withRepairLimit(minMs: String)(body: => Unit): Unit = {
    val suites = spark.conf.get(FeatureGate.RepairLimitMinMsKey)
    spark.conf.set(FeatureGate.RepairLimitMinMsKey, minMs)
    try body
    finally spark.conf.set(FeatureGate.RepairLimitMinMsKey, suites)
  }

  private def log(view: String) = DeltaLog.forTable(spark, mvDataLocation(view))

  /** Refreshes `view`, and checks its rows against a recompute and its feed against its rows before and after. */
  private def refresh(view: String, body: String, exact: Boolean = true): Refreshed = {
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
    if (exact) assertMvCorrect(view, body)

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
      .map(s => s.stepName -> s.detail)
    new Refreshed(steps, read.get(), before, after)
  }

  it("repairs just two late ranking dates when four lookups only change unread timestamps") {
    import org.apache.spark.sql.catalyst.expressions.{And, Attribute, Expression, In, Literal, XxHash64}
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
      // Read the literal key predicate applied by the clocked slice, not the smaller set of rows its CDF writes. It
      // tests the whole key and, alongside, each column alone: the rows it selects pass every test it joins by AND.
      val filters = java.util.concurrent.ConcurrentHashMap.newKeySet[String]()
      val listener = new QueryExecutionListener {
        override def onFailure(name: String, qe: QueryExecution, error: Exception): Unit = ()
        override def onSuccess(name: String, qe: QueryExecution, nanos: Long): Unit = {
          def conjuncts(e: Expression): Seq[Expression] = e match {
            case And(left, right) => conjuncts(left) ++ conjuncts(right)
            case other            => Seq(other)
          }
          def keyTest(e: Expression): Option[String] = e match {
            case In(h: XxHash64, vs)
                if h.children.forall(_.isInstanceOf[Attribute]) && vs.forall(_.isInstanceOf[Literal]) =>
              val fields = h.children.collect { case a: Attribute => a.name }
              if (fields.nonEmpty && fields.forall(Set("sub", "reg", "dt")))
                Some(s"xxhash64(${fields.mkString(",")}) IN (${vs.map(_.sql).mkString(",")})")
              else None
            case _ => None
          }
          def record(e: Expression): Unit = {
            val (tests, others) = conjuncts(e).partition(keyTest(_).isDefined)
            if (tests.nonEmpty) filters.add(tests.flatMap(keyTest).mkString(" AND "))
            others.foreach(_.children.foreach(record))
          }
          qe.analyzed.collectWithSubqueries { case f: Filter => f.condition }.foreach(record)
        }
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

  it("writes the same rows and changes when a repair passes its limit and computes the view once") {
    tables("lrl")
    sql("CREATE TABLE lrl_notes (ts INT, reg STRING) USING DELTA")
    sql("INSERT INTO lrl_notes SELECT CAST(id AS INT), IF(id % 13 = 0, NULL, concat('r', id % 7)) FROM range(300)")
    val shapes = Seq("lrl_status" -> joined("lrl"), "lrl_totals" -> totals("lrl"))
    def record(view: String, cost: (String, String)): Unit = {
      val meta = MvCatalog.lookup(spark, TableIdentifier(view)).get
      MvCatalog.upsert(spark, meta.copy(properties = meta.properties + cost))
    }
    shapes.foreach { case (view, body) =>
      Seq(view, s"${view}_free", s"${view}_moved").foreach { name =>
        sql(s"CREATE MATERIALIZED VIEW $name $strict AS $body")
        record(name, RecomputeDiff.LoadMsProperty -> "0")
      }
      record(s"${view}_free", RecomputeDiff.LoadMsProperty -> "3600000")
      record(s"${view}_moved", RepairLimit.ClusterProperty -> "another cluster")
    }
    def images(view: String, version: Long, kinds: String*) = {
      val feed = spark.read
        .format("delta")
        .option("readChangeFeed", "true")
        .option("startingVersion", version)
        .load(mvDataLocation(view))
      val columns = feed.columns.filterNot(_.startsWith("_c")).map(c => s"`$c`").toSeq
      feed.where(feed("_change_type").isin(kinds: _*)).selectExpr(columns: _*)
    }
    val before = Seq("insert", "update_postimage")
    val after  = Seq("delete", "update_preimage")
    withRepairLimit("0") {
      Seq(
        // A duplicated row, an owner without a path, one that loses its match and one that arrives.
        Seq(
          "INSERT INTO lrl_events VALUES (5, 5), (5, 5), (70000, 7), (9000, NULL)",
          "UPDATE lrl_matches SET household = 3 WHERE account IN (9, 11)",
          "DELETE FROM lrl_matches WHERE account = 12"
        ),
        Seq(
          "DELETE FROM lrl_events WHERE reg = 9",
          "DELETE FROM lrl_matches WHERE account = 9",
          "DELETE FROM lrl_notes WHERE reg IS NULL AND ts < 100"
        ),
        // Cancelling changes leave nothing to write.
        Seq(
          "UPDATE lrl_households SET hkey = hkey + 1 WHERE household = 3",
          "UPDATE lrl_households SET hkey = hkey - 1 WHERE household = 3"
        )
      ).zipWithIndex.foreach { case (changes, batch) =>
        changes.foreach(sql(_))
        shapes.foreach { case (view, body) =>
          withClue(s"$view, batch $batch: ") {
            // A repair as fast as computing the view, so each refresh starts one. Nothing is known on the other cluster.
            record(view, RepairLimit.RepairMsProperty             -> took(1))
            record(view, RepairLimit.ComputeMsProperty            -> took(1))
            record(s"${view}_free", RepairLimit.RepairMsProperty  -> took(1))
            record(s"${view}_moved", RepairLimit.RepairMsProperty -> "1;another cluster")
            val limited = refresh(view, body)
            val free    = refresh(s"${view}_free", body)
            val moved   = refresh(s"${view}_moved", body)
            if (batch < 2) {
              limited.step("_repair_limit") should startWith("decision=recompute;limit_ms=1;")
              limited.ran("_located_replace") shouldBe false
              free.step("_repair_limit") should startWith("decision=repair;limit_ms=3600000;")
              moved.step("_repair_limit") shouldBe "decision=repair;limit=none"
              same(
                images(view, limited.after, before: _*).unionAll(images(s"${view}_free", free.after, after: _*)),
                images(s"${view}_free", free.after, before: _*).unionAll(images(view, limited.after, after: _*))
              )
              images(view, limited.after, before: _*).count() should be < spark.table(view).count() / 2
            } else limited.after shouldBe limited.before
          }
        }
      }
    }
  }

  it("computes a small view first and writes only the rows that differ, whichever writer a repair would use") {
    withRepairLimit("10000") {
      sql("CREATE TABLE lrf_offers (sku STRING, zone STRING, region STRING, seen INT, cores INT) USING DELTA")
      sql("CREATE TABLE lrf_regions (region STRING, label STRING) USING DELTA")
      // 4,000 rows name 70 zones, one of them NULL, and every row occurs twice.
      sql(
        "INSERT INTO lrf_offers SELECT concat('s', id % 50), IF(id % 70 = 9, NULL, concat('z', id % 70)), " +
          "concat('r', id % 7), CAST(id % 10000 AS INT), CAST(id % 8 AS INT) FROM range(4000)"
      )
      sql("INSERT INTO lrf_offers SELECT * FROM lrf_offers WHERE seen < 100")
      sql("INSERT INTO lrf_regions SELECT concat('r', id), concat('R', id) FROM range(6)")
      val ranked =
        "SELECT zone, region, seen, cores, ROW_NUMBER() OVER (PARTITION BY zone ORDER BY seen DESC, region, " +
          "cores, sku) AS rn FROM lrf_offers"
      val shapes = Seq(
        "lrf_zones" -> s"SELECT zone, region, seen, cores FROM ($ranked) WHERE rn = 1",
        "lrf_labels" -> (s"SELECT r.zone, r.region, r.cores, l.label FROM ($ranked) r LEFT JOIN lrf_regions l " +
          "ON r.region = l.region WHERE r.rn = 1"),
        "lrf_kinds" -> (s"SELECT region, label, cores FROM (SELECT o.region, l.label, o.cores, ROW_NUMBER() OVER (" +
          "PARTITION BY o.region ORDER BY o.seen DESC, o.zone, o.cores, o.sku, l.label) AS rn FROM lrf_offers o " +
          "LEFT JOIN lrf_regions l ON o.region = l.region) WHERE rn = 1"),
        "lrf_latest" -> ("SELECT zone, seen, region, sku, CAST(cores AS DOUBLE) AS cores, LAST_VALUE(IF(cores = 3, NULL, " +
          "region), TRUE) OVER (PARTITION BY zone ORDER BY seen, region, sku, cores ROWS BETWEEN UNBOUNDED PRECEDING " +
          "AND CURRENT ROW) AS latest FROM (SELECT DISTINCT * FROM lrf_offers)")
      )
      shapes.foreach { case (view, body) =>
        Seq(view -> "20000", s"${view}_free" -> "3600000").foreach { case (name, load) =>
          sql(s"CREATE MATERIALIZED VIEW $name $strict AS $body")
          val meta = MvCatalog.lookup(spark, TableIdentifier(name)).get
          MvCatalog.upsert(spark, meta.copy(properties = meta.properties + (RecomputeDiff.LoadMsProperty -> load)))
        }
      }
      Seq(
        Seq(
          "INSERT INTO lrf_offers VALUES ('s1', 'z1', 'r6', 20000, 4), ('s1', 'z1', 'r6', 20000, 4), ('s2', NULL, 'r2', 1, 1)",
          "DELETE FROM lrf_offers WHERE zone = 'z3'",
          "INSERT INTO lrf_regions VALUES ('r6', 'R6')"
        ),
        Seq("UPDATE lrf_offers SET cores = 9 WHERE zone IS NULL", "DELETE FROM lrf_regions WHERE region = 'r1'")
      ).zipWithIndex.foreach { case (changes, batch) =>
        changes.foreach(sql(_))
        shapes.foreach { case (view, body) =>
          withClue(s"$view, batch $batch: ") {
            val first = refresh(view, body)
            val free  = refresh(s"${view}_free", body)
            free.ran("recompute_diff") shouldBe false
            if (batch == 0) {
              first.step("window_repair_limit") shouldBe
                "decision=compute_first;load_ms=20000;compute_ms=20000;repair_ms=none"
              // The last repair of one view took much less than computing it.
              if (view == "lrf_zones") {
                val meta = MvCatalog.lookup(spark, TableIdentifier(view)).get
                meta.properties(RepairLimit.ComputeMsProperty) should endWith(";" + RepairLimit.cluster(spark))
                val costs = Map(RepairLimit.ComputeMsProperty -> took(20000), RepairLimit.RepairMsProperty -> took(100))
                MvCatalog.upsert(spark, meta.copy(properties = meta.properties ++ costs))
              }
            } else if (first.after > first.before) {
              first.ran("recompute_diff") shouldBe false
              MvCatalog
                .lookup(spark, TableIdentifier(view))
                .get
                .properties should contain key RepairLimit.RepairMsProperty
            }
            if (first.after > first.before)
              spark.read
                .format("delta")
                .option("readChangeFeed", "true")
                .option("startingVersion", first.after)
                .load(mvDataLocation(view))
                .count() should be < spark.table(view).count()
          }
        }
      }
    }
  }

  it(
    "computes a calendar view first where a proof is due or its last repair took longer, with the changes of a repair"
  ) {
    withRepairLimit("10000") {
      sql("CREATE TABLE lrd_offers (area STRING, day DATE, sku STRING, cores INT, seen DATE) USING DELTA")
      sql("CREATE TABLE lrd_areas (area STRING, label STRING) USING DELTA")
      sql(
        "INSERT INTO lrd_offers SELECT IF(id % 9 = 4, NULL, concat('a', id % 9)), DATE'2026-02-01' + CAST(id % 5 AS INT), " +
          "concat('s', id % 20), CAST(id % 8 AS INT), IF(id % 11 = 3, NULL, DATE'2026-02-01' + CAST(id % 5 AS INT)) " +
          "FROM range(900)"
      )
      sql("INSERT INTO lrd_areas SELECT concat('a', id), concat('A', id) FROM range(8)")
      val body =
        """WITH grouped AS (
        |SELECT o.area, o.day, o.sku, MAX(o.cores) AS cores, MAX(o.seen) AS seen,
        |CONCAT_WS(',', SORT_ARRAY(COLLECT_SET(r.label))) AS labels
        |FROM lrd_offers o LEFT JOIN lrd_areas r ON o.area = r.area GROUP BY o.area, o.day, o.sku
        |), flagged AS (SELECT *, COALESCE(DATEDIFF(CURRENT_DATE(), seen) > 2, TRUE) AS stale FROM grouped)
        |SELECT *, ROW_NUMBER() OVER (PARTITION BY area, day ORDER BY stale, cores DESC, sku) AS pos
        |FROM flagged""".stripMargin
      def at(day: Int)       = java.time.Instant.parse(s"2026-02-0${day}T12:00:00Z")
      def meta(view: String) = MvCatalog.lookup(spark, TableIdentifier(view)).get
      def record(view: String, costs: (String, String)*): Unit =
        MvCatalog.upsert(spark, meta(view).copy(properties = meta(view).properties ++ costs))
      def measured(key: String) = meta("lrd_first").properties.get(key).map(_.takeWhile(_ != ';').toLong)
      Seq("lrd_first" -> "20000", "lrd_repair" -> "0").foreach { case (name, load) =>
        EvaluationClock.withFixedClock(at(5))(sql(s"CREATE MATERIALIZED VIEW $name $strict AS $body"))
        // As after a change of the engine, no proof of the stored rows is left.
        val created = meta(name)
        MvCatalog.upsert(
          spark,
          created.copy(properties =
            created.properties - ExactTextCdf.ClockedGroupRowsProperty + (RecomputeDiff.LoadMsProperty -> load)
          )
        )
      }
      ExactTextCdf.forgetProofsForTesting()
      Seq(
        // Late rows, a new group, a NULL key and a removed group on the same day, then a clock that moves by two days
        // together with a lookup change, by one day alone, and by one more with a new row.
        5 -> Seq(
          "INSERT INTO lrd_offers VALUES ('a1', DATE'2026-02-01', 's1', 50, NULL), (NULL, DATE'2026-02-05', 'new', 9, " +
            "DATE'2026-02-05')",
          "DELETE FROM lrd_offers WHERE area = 'a2' AND sku = 's2'"
        ),
        7 -> Seq("UPDATE lrd_areas SET label = 'renamed' WHERE area = 'a3'"),
        8 -> Nil,
        9 -> Seq("INSERT INTO lrd_offers VALUES ('a5', DATE'2026-02-03', 's5', 60, DATE'2026-02-09')")
      ).foreach { case (day, changes) =>
        withClue(s"day $day: ") {
          changes.foreach(sql(_))
          val today = body.replace("CURRENT_DATE()", s"DATE'2026-02-0$day'")
          record("lrd_repair", RepairLimit.RepairMsProperty -> took(1))
          val Seq((first, a), (repair, b)) = Seq("lrd_first", "lrd_repair").map { view =>
            val done = EvaluationClock.withFixedClock(at(day))(refresh(view, today))
            done -> spark.read
              .format("delta")
              .option("readChangeFeed", "true")
              .option("startingVersion", done.after)
              .load(mvDataLocation(view))
              .selectExpr(
                "area",
                "day",
                "sku",
                "cores",
                "seen",
                "labels",
                "stale",
                "pos",
                "left(_change_type, 6) AS kind"
              )
          }
          day match {
            case 5 =>
              first.step("window_repair_limit") shouldBe
                "decision=compute_first;load_ms=20000;compute_ms=20000;repair_ms=none;proof_due=true"
              measured(RepairLimit.ComputeMsProperty).get should be > 0L
              measured(RepairLimit.RepairMsProperty) shouldBe None
              record("lrd_first", RepairLimit.ComputeMsProperty -> took(39000))
            case 7 =>
              // The view was computed once, so this refresh tries the repair.
              first.step("window_repair_limit") shouldBe
                "decision=repair;load_ms=20000;compute_ms=39000;repair_ms=none;proof_due=false"
              first.ran("calendar_flag_repair") shouldBe true
              first.all("window_repair_limit").last should startWith("decision=trial;repair_ms=")
              measured(RepairLimit.RepairMsProperty).get should be > 0L
              record(
                "lrd_first",
                RepairLimit.RepairMsProperty  -> took(50000),
                RepairLimit.ComputeMsProperty -> took(39000)
              )
            case 8 =>
              first.step("window_repair_limit") shouldBe
                "decision=compute_first;load_ms=20000;compute_ms=39000;repair_ms=50000;proof_due=false"
              // Each computation brings the next try of the repair closer.
              measured(RepairLimit.RepairMsProperty) shouldBe Some(47500L)
              record(
                "lrd_first",
                RepairLimit.RepairMsProperty  -> took(50000),
                RepairLimit.ComputeMsProperty -> took(41000)
              )
            case 9 =>
              first.step("window_repair_limit") shouldBe
                "decision=repair;load_ms=20000;compute_ms=41000;repair_ms=50000;proof_due=false"
              first.ran("calendar_flag_repair") shouldBe true
              measured(RepairLimit.RepairMsProperty).get should be < 50000L
          }
          first.ran("stored_rows_proof") shouldBe false
          repair.ran("calendar_flag_repair") shouldBe true
          first.after shouldBe first.before + 1
          same(a, b)
          a.count() should (be > 0L and be < 2 * spark.table("lrd_first").count())
        }
      }
      // A search for keys that runs longer than computing the view is cancelled, and the view computed.
      withRepairLimit("0") {
        record("lrd_first", RepairLimit.RepairMsProperty -> took(1), RepairLimit.ComputeMsProperty -> took(1))
        sql("DELETE FROM lrd_offers WHERE area = 'a6' AND sku IN ('s6', 's15')")
        val stopped =
          EvaluationClock.withFixedClock(at(9))(
            refresh("lrd_first", body.replace("CURRENT_DATE()", "DATE'2026-02-09'"))
          )
        stopped.all("window_repair_limit") should contain("decision=recompute;limit_ms=1")
        stopped.ran("calendar_exact_publication") shouldBe true
        stopped.after shouldBe stopped.before + 1
      }
      Seq("SUM(CAST(cores AS DOUBLE))" -> true, "SUM(CAST(cores AS DOUBLE)) > 1" -> false, "SUM(cores)" -> false)
        .foreach { case (total, kept) =>
          val query = sql(s"SELECT area, $total AS total FROM lrd_offers GROUP BY area").queryExecution.analyzed
          RepairLimit.returnsFloatSums(query) shouldBe kept
        }
    }
  }

  it("refreshes a calendar view exactly in a session that writes timestamps as milliseconds") {
    val stored = "spark.sql.parquet.outputTimestampType"
    sql("CREATE TABLE lrm_offers (area TIMESTAMP, sku STRING, seen DATE) USING DELTA")
    sql("CREATE TABLE lrm_names (sku STRING, label STRING) USING DELTA")
    sql(
      "INSERT INTO lrm_offers VALUES (TIMESTAMP'2026-02-01 01:00:00.123456', 'a', DATE'2026-02-01'), " +
        "(TIMESTAMP'2026-02-01 01:00:00.123789', 'b', DATE'2026-02-01')"
    )
    sql("INSERT INTO lrm_names VALUES ('a', 'A'), ('b', 'B')")
    val body =
      """WITH grouped AS (SELECT o.area, o.sku, MAX(o.seen) AS seen, MAX(n.label) AS label
        |FROM lrm_offers o LEFT JOIN lrm_names n ON o.sku = n.sku GROUP BY o.area, o.sku),
        |flagged AS (SELECT *, COALESCE(DATEDIFF(CURRENT_DATE(), seen) > 2, TRUE) AS stale FROM grouped)
        |SELECT *, ROW_NUMBER() OVER (PARTITION BY area ORDER BY stale, sku) AS pos FROM flagged""".stripMargin
    withRepairLimit("0") {
      val noon = java.time.Instant.parse("2026-02-01T12:00:00Z")
      // Only the view's own statements: such a session would also truncate the rows it writes to the sources.
      def asMillis(statement: String): Unit =
        MvCommandHelper.withSessionConf(spark, Map(stored -> "TIMESTAMP_MILLIS")) {
          EvaluationClock.withFixedClock(noon)(sql(statement))
        }
      asMillis(s"CREATE MATERIALIZED VIEW lrm_ranks $strict AS $body")
      Seq("UPDATE lrm_names SET label = 'renamed' WHERE sku = 'a'", "DELETE FROM lrm_offers WHERE sku = 'b'").foreach {
        change =>
          ExactTextCdf.forgetProofsForTesting()
          sql(change)
          asMillis("REFRESH MATERIALIZED VIEW lrm_ranks")
          assertMvCorrect("lrm_ranks", body.replace("CURRENT_DATE()", "DATE'2026-02-01'"))
      }
    }
  }

  it("computes lookups, calendar rankings and older views first once their repair took longer") {
    withRepairLimit("10000") {
      sql("CREATE TABLE lro_facts (k STRING, d DATE, id INT, n INT) USING DELTA")
      sql("CREATE TABLE lro_names (k STRING, name STRING) USING DELTA")
      sql(
        "INSERT INTO lro_facts SELECT IF(id % 9 = 4, NULL, concat('k', id % 9)), DATE'2026-02-01' + CAST(id % 9 AS INT), " +
          "CAST(id % 200 AS INT), CAST(id % 7 AS INT) FROM range(600)"
      )
      sql("INSERT INTO lro_names SELECT concat('k', id), concat('N', id) FROM range(8)")
      def at(day: Int) = java.time.Instant.parse(s"2026-02-0${day}T12:00:00Z")
      val shapes = Seq(
        "lro_lookup" -> "SELECT f.k, f.d, f.id, f.n, n.name FROM lro_facts f LEFT JOIN lro_names n ON f.k = n.k",
        "lro_latest" -> ("SELECT k, d, id FROM (SELECT k, d, id, ROW_NUMBER() OVER (PARTITION BY k ORDER BY d DESC, id DESC, " +
          "STRUCT(*)) AS rn FROM lro_facts WHERE d >= DATE_SUB(CURRENT_DATE(), 7)) WHERE rn = 1")
      )
      for ((view, body) <- shapes; name <- Seq(view, s"${view}_old")) {
        EvaluationClock.withFixedClock(at(5))(sql(s"CREATE MATERIALIZED VIEW $name $strict AS $body"))
        val meta = MvCatalog.lookup(spark, TableIdentifier(name)).get
        // An older engine recorded neither the load nor its cluster.
        val kept =
          if (name == view) meta.properties + (RecomputeDiff.LoadMsProperty -> "20000")
          else meta.properties - RecomputeDiff.LoadMsProperty - RepairLimit.ClusterProperty
        MvCatalog.upsert(spark, meta.copy(properties = kept + (RepairLimit.RepairMsProperty -> took(50000))))
      }
      sql("INSERT INTO lro_facts VALUES ('k1', DATE'2026-02-09', 900, 50), (NULL, DATE'2026-02-08', 901, 51)")
      sql("DELETE FROM lro_facts WHERE k = 'k2' AND id < 60")
      sql("UPDATE lro_names SET name = 'renamed' WHERE k = 'k3'")
      for ((view, body) <- shapes; name <- Seq(view, s"${view}_old"))
        withClue(s"$name: ") {
          val done = EvaluationClock.withFixedClock(at(7)) {
            refresh(name, body.replace("CURRENT_DATE()", "DATE'2026-02-07'"))
          }
          done.step("_repair_limit") should startWith("decision=compute_first;")
          done.step("_repair_limit") should include(
            if (name == view) "load_ms=20000;" else "load_ms=none;compute_ms=0;"
          )
          done.ran("_recompute_diff") shouldBe true
          done.after shouldBe done.before + 1
          MvCatalog.lookup(spark, TableIdentifier(name)).get.properties should contain key RepairLimit.ComputeMsProperty
        }
    }
  }

  it("computes a large history or window view first on its first refresh, when only its load is known") {
    withRepairLimit("10000") {
      sql("CREATE TABLE lrh_events (k STRING, d DATE, id INT) USING DELTA")
      sql("CREATE TABLE lrh_names (k STRING, name STRING) USING DELTA")
      sql(
        "INSERT INTO lrh_events SELECT IF(id % 9 = 4, NULL, concat('k', id % 9)), DATE'2026-02-01' + CAST(id % 9 AS INT), " +
          "CAST(id AS INT) FROM range(300)"
      )
      sql("INSERT INTO lrh_names SELECT concat('k', id), concat('N', id) FROM range(8)")
      val history =
        "SELECT e.k, e.d, e.id, e.until, n.name FROM (SELECT k, d, id, LEAD(d) OVER (PARTITION BY k ORDER BY d, " +
          "id) AS until FROM lrh_events) e LEFT JOIN lrh_names n ON e.k = n.k"
      val latest =
        "SELECT k, d, id FROM (SELECT k, d, id, ROW_NUMBER() OVER (PARTITION BY k ORDER BY d DESC, id DESC) AS rn " +
          "FROM lrh_events) WHERE rn = 1"
      // Each view once below and once above the longest load that lets its first refresh compute it.
      val views = Seq(
        ("lrh_history", history, "500000", true),
        ("lrh_history_slow", history, "700000", false),
        ("lrh_latest", latest, "200000", true),
        ("lrh_latest_slow", latest, "400000", false)
      )
      views.foreach { case (name, body, load, _) =>
        sql(s"CREATE MATERIALIZED VIEW $name $strict AS $body")
        val meta = MvCatalog.lookup(spark, TableIdentifier(name)).get
        MvCatalog.upsert(spark, meta.copy(properties = meta.properties + (RecomputeDiff.LoadMsProperty -> load)))
      }
      // A late row, a NULL key, a removed row and a lookup change.
      sql("INSERT INTO lrh_events VALUES ('k1', DATE'2026-01-20', 900), (NULL, DATE'2026-02-20', 901)")
      sql("DELETE FROM lrh_events WHERE k = 'k2' AND id < 100")
      sql("UPDATE lrh_names SET name = 'renamed' WHERE k = 'k3'")
      views.foreach { case (name, body, _, computed) =>
        withClue(s"$name: ") {
          val done = refresh(name, body)
          done.ran("_recompute_diff") shouldBe computed
          if (name.startsWith("lrh_history")) done.ran("ordered_partition_repair") shouldBe !computed
          val key = if (computed) RepairLimit.ComputeMsProperty else RepairLimit.RepairMsProperty
          MvCatalog.lookup(spark, TableIdentifier(name)).get.properties should contain key key
        }
      }
    }
  }

  it("computes the view once where the limit ends a search that names its keys last") {
    Seq("lre_left", "lre_right").foreach { t =>
      sql(s"CREATE TABLE $t (i INT, label STRING, units DOUBLE) USING DELTA")
      sql(
        s"INSERT INTO $t SELECT CAST(id % 60 AS INT), IF(id % 7 = 0, NULL, concat('l', id % 7)), id % 3 FROM range(300)"
      )
    }
    val views = Seq(
      "lre_union" ->
        """WITH lanes AS (
          |  SELECT 'left' AS lane, label, CAST(i AS INT) AS qty FROM lre_left WHERE i IS NOT NULL
          |  UNION ALL SELECT 'right', label, CAST(i AS INT) FROM lre_right WHERE i IS NOT NULL
          |), labels AS (
          |  SELECT DISTINCT lane, label, qty, CASE WHEN lane = 'left' THEN CONCAT_WS(':', lane, label)
          |    ELSE CONCAT_WS(':', COALESCE(label, '?'), CAST(qty AS STRING)) END AS caption FROM lanes
          |) SELECT * FROM labels""".stripMargin,
      "lre_numbered" ->
        """WITH tuples AS (
          |  SELECT i, label, ROW_NUMBER() OVER (ORDER BY i, label) AS id FROM (SELECT DISTINCT i, label FROM lre_left)
          |), matches AS (
          |  SELECT t.id, r.units, ROW_NUMBER() OVER (PARTITION BY t.id ORDER BY r.units) AS place
          |  FROM tuples t JOIN lre_right r ON t.i = r.i AND r.units > 0
          |) SELECT t.i, t.label, m.units FROM tuples t LEFT JOIN matches m ON t.id = m.id AND m.place = 1""".stripMargin
    )
    views.foreach { case (view, body) => sql(s"CREATE MATERIALIZED VIEW $view $strict AS $body") }
    MvCatalog.lookup(spark, TableIdentifier("lre_union")).get.refreshTypeName shouldBe "GROUP_RECOMPUTE"
    withRepairLimit("0") {
      Seq(
        Seq("INSERT INTO lre_left VALUES (3, 'new', 0.5), (3, 'new', 0.5), (NULL, NULL, -0.0)"),
        Seq("DELETE FROM lre_left WHERE i < 3", "UPDATE lre_right SET label = NULL WHERE label = 'l2'")
      ).foreach { changes =>
        changes.foreach(sql(_))
        views.foreach { case (view, body) =>
          withClue(s"$view: ") {
            val meta = MvCatalog.lookup(spark, TableIdentifier(view)).get
            val cost = Seq(RepairLimit.RepairMsProperty, RepairLimit.ComputeMsProperty).map(_ -> took(1))
            MvCatalog.upsert(spark, meta.copy(properties = meta.properties ++ cost))
            refresh(view, body).step("_repair_limit") should startWith("decision=recompute;limit_ms=1;")
          }
        }
      }
    }
  }

  it("computes a view of DOUBLE sums first, unless they round") {
    withRepairLimit("10000") {
      def setLoad(view: String): Unit = {
        val meta = MvCatalog.lookup(spark, TableIdentifier(view)).get
        MvCatalog.upsert(spark, meta.copy(properties = meta.properties + (RecomputeDiff.LoadMsProperty -> "20000")))
      }
      sql("CREATE TABLE lrf_cores (k STRING, o INT, cores DOUBLE) USING DELTA")
      sql("INSERT INTO lrf_cores SELECT concat('k', id % 20), CAST(-id AS INT), CAST(id % 7 AS DOUBLE) FROM range(400)")
      sql("CREATE TABLE lrf_others (k STRING, o INT, cores DOUBLE) USING DELTA")
      sql("INSERT INTO lrf_others VALUES ('a', 1, 4.0), ('k3', 1, 2.0)")
      def body(source: String) =
        s"""WITH items AS (
           |  SELECT 'main' AS kind, k, cores FROM $source UNION ALL SELECT 'other' AS kind, k, cores FROM lrf_others
           |)
           |SELECT kind, k, n, total FROM (
           |  SELECT kind, k, COUNT(*) OVER (PARTITION BY kind, k) AS n, SUM(cores) OVER (PARTITION BY kind, k) AS total
           |  FROM items)""".stripMargin
      // The DISTINCT view counts its copies in a hidden column of its data table.
      val wholes = Seq(
        "lrf_rows"   -> body("lrf_cores"),
        "lrf_tuples" -> body("lrf_cores").replace("SELECT kind, k, n", "SELECT DISTINCT kind, k, n")
      )
      wholes.foreach { case (view, query) =>
        sql(s"CREATE MATERIALIZED VIEW $view $strict AS $query")
        setLoad(view)
      }
      MvCatalog.lookup(spark, TableIdentifier("lrf_tuples")).get.usesBackingDataTable shouldBe true
      sql("INSERT INTO lrf_cores VALUES ('k3', 1, 5.0), ('k30', 1, 2.0), (NULL, 1, NULL)")
      sql("DELETE FROM lrf_cores WHERE k = 'k7'")
      wholes.foreach { case (view, query) =>
        withClue(s"$view: ")(refresh(view, query).ran("window_recompute_diff") shouldBe true)
      }

      // Adding a's values in the opposite order rounds to another sum. The same rows arrive again in that order.
      def append(rows: String*): Unit =
        sql(s"SELECT * FROM VALUES ${rows.mkString(", ")} AS t(k, o, cores)")
          .coalesce(1)
          .write
          .format("delta")
          .mode("append")
          .saveAsTable("lrf_tenths")
      sql("CREATE TABLE lrf_tenths (k STRING, o INT, cores DOUBLE) USING DELTA")
      append("('a', 1, 0.1D)", "('a', 2, 0.2D)", "('a', 3, 0.3D)", "('b', 0, 1.5D)")
      sql(s"CREATE MATERIALIZED VIEW lrf_rounded $strict AS ${body("lrf_tenths")}")
      def sumOf(k: String, relation: String): Double =
        sql(s"SELECT total FROM $relation WHERE kind = 'main' AND k = '$k'").head().getDouble(0)
      val stored = sumOf("a", "lrf_rounded")
      sql("DELETE FROM lrf_tenths WHERE k = 'a'")
      append("('a', 3, 0.3D)", "('a', 2, 0.2D)", "('a', 1, 0.1D)")
      sumOf("a", s"(${body("lrf_tenths")})") should not be stored
      setLoad("lrf_rounded")
      Seq(true, false).foreach { first =>
        sql("INSERT INTO lrf_tenths VALUES ('b', 1, 1.0)")
        val done = refresh("lrf_rounded", body("lrf_tenths"), exact = false)
        done.all("_repair_limit").contains("decision=repair;limit=sums_round") shouldBe first
        done.ran("_recompute_diff") shouldBe first
        sumOf("a", "lrf_rounded") shouldBe stored
        sumOf("b", "lrf_rounded") shouldBe (if (first) 2.5 else 3.5)
      }
    }
  }

  it("computes a joined view first once its refresh SQL took longer") {
    withRepairLimit("10000") {
      sql("CREATE TABLE lrj_rows (k INT, v STRING) USING DELTA")
      sql("CREATE TABLE lrj_names (k INT, name STRING) USING DELTA")
      sql("INSERT INTO lrj_rows SELECT CAST(id % 50 AS INT), concat('v', id % 100) FROM range(400)")
      sql("INSERT INTO lrj_names SELECT CAST(id AS INT), concat('n', id) FROM range(40)")
      val views = Seq(
        "lrj_wide" -> "SELECT r.k, r.v, n.name FROM lrj_rows r JOIN lrj_names n ON r.k = n.k",
        "lrj_grouped" -> "SELECT n.name, COUNT(*) AS n, MAX(r.v) AS v FROM lrj_rows r JOIN lrj_names n ON r.k = n.k GROUP BY n.name"
      )
      views.foreach { case (view, body) =>
        sql(s"CREATE MATERIALIZED VIEW $view $strict AS $body")
        val meta = MvCatalog.lookup(spark, TableIdentifier(view)).get
        MvCatalog.upsert(spark, meta.copy(properties = meta.properties + (RecomputeDiff.LoadMsProperty -> "20000")))
      }
      Seq(false, true).foreach { slow =>
        sql(s"INSERT INTO lrj_rows VALUES (1, 'v1'), (2, 'new-$slow'), (NULL, 'x')")
        sql(s"DELETE FROM lrj_rows WHERE k = ${if (slow) 4 else 3}")
        sql(s"UPDATE lrj_names SET name = 'renamed-$slow' WHERE k = 5")
        views.foreach { case (view, body) =>
          withClue(s"$view after a ${if (slow) "slow" else "quick"} repair: ") {
            val meta = MvCatalog.lookup(spark, TableIdentifier(view)).get
            if (slow) {
              meta.properties should contain key RepairLimit.RepairMsProperty
              val slower = meta.properties + (RepairLimit.RepairMsProperty -> took(60000L))
              MvCatalog.upsert(spark, meta.copy(properties = slower))
            }
            if (slow) {
              val done = refresh(view, body)
              done.ran("_recompute_diff") shouldBe true
            } else sql(s"REFRESH MATERIALIZED VIEW $view")
            assertMvCorrect(view, body)
          }
        }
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
