package org.openivm.spark.commands

import java.util.concurrent.{Callable, Executors, TimeUnit}

import scala.util.Try

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.{DeltaLog, OptimisticTransaction, TransactionExecutionObserver}
import org.openivm.spark.common.{
  CdfWatermarkCatalog,
  ChangeWatermark,
  DeltaTableVersion,
  FeatureGate,
  MvCatalog,
  RefreshPolicy,
  RefreshProfileCatalog
}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** An independent writer commits to the view target, or to an unrelated table, while a recompute diff applies. */
class RecomputeDiffTargetRaceSpec extends IvmParitySpecBase("recompute-diff-target-race") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.ProfileRefreshKey -> "true")

  private val pool                   = Executors.newSingleThreadExecutor()
  private var external: SparkSession = _

  override def beforeAll(): Unit = {
    super.beforeAll()
    external = spark.newSession()
    pool.submit(new Runnable { def run(): Unit = SparkSession.setActiveSession(external) }).get(30, TimeUnit.SECONDS)
  }

  override def afterAll(): Unit =
    try pool.shutdownNow()
    finally super.afterAll()

  // Lands one blind append from another session, either before the view's MERGE takes
  // its snapshot or after that MERGE has read but before it commits.
  private final class Writer(target: String, into: String, phase: String, rows: () => DataFrame)
      extends TransactionExecutionObserver {
    var landed        = false
    private def merge = Thread.currentThread.getStackTrace.exists(_.getClassName.contains("MergeIntoCommand"))
    private def ours(tx: OptimisticTransaction) =
      tx.deltaLog.dataPath.toUri.getPath.stripSuffix("/") == new Path(target).toUri.getPath.stripSuffix("/")
    private def land(point: String): Unit = if (!landed && point == phase) {
      landed = true
      pool
        .submit(new Callable[Unit] {
          def call(): Unit = {
            require(OptimisticTransaction.getActive().isEmpty)
            rows().write.format("delta").mode("append").save(into)
          }
        })
        .get(120, TimeUnit.SECONDS)
    }
    def startingTransaction(f: => OptimisticTransaction): OptimisticTransaction = {
      if (merge) land("snapshot")
      f
    }
    def preparingCommit[T](f: => T): T = f
    def beginDoCommit(): Unit =
      if (merge && OptimisticTransaction.getActive().exists(ours)) land("commit")
    def transactionCommitted(): Unit                = ()
    def transactionAborted(): Unit                  = ()
    def beginBackfill(): Unit                       = ()
    def beginPostCommit(): Unit                     = ()
    def createChild(): TransactionExecutionObserver = this
  }

  // `change` "update" shrinks and grows tuples (MERGE), "append" only adds tuples (plain
  // append), "same" rewrites a source row to its own value (no view change).
  private def runCase(p: String, route: String, phase: String, change: String = "update"): Unit = {
    val view    = p + "_mv"
    val fact    = p + "_fact"
    val grouped = route == "group"
    val body =
      if (grouped) {
        sql(s"CREATE TABLE $fact(k INT, v INT, label STRING, member INT) USING DELTA")
        sql(s"INSERT INTO $fact VALUES (1,10,'one',1),(1,10,'one',1),(2,20,'two',2)")
        s"""SELECT a.k, a.v, a.label, TRY_CAST(a.members AS INT) AS members, a.units,
           | TRY_CAST(COALESCE(m.capacity,0) AS INT) AS capacity
           |FROM (SELECT k,v,label,COUNT(DISTINCT member) AS members,SUM(v) AS units FROM $fact GROUP BY k,v,label) a
           |LEFT JOIN (SELECT k,v,label,SUM(member) AS capacity FROM
           | (SELECT DISTINCT k,v,label,member FROM $fact WHERE NOT member IS NULL) d GROUP BY k,v,label) m
           | ON a.k=m.k AND a.v IS NOT DISTINCT FROM m.v AND COALESCE(a.label,'')=COALESCE(m.label,'')""".stripMargin
      } else {
        sql(s"CREATE TABLE $fact(k INT, v INT) USING DELTA")
        sql(s"CREATE TABLE ${p}_labels(k INT, label STRING) USING DELTA")
        sql(s"INSERT INTO $fact VALUES (1,10),(1,10),(2,20)")
        sql(s"INSERT INTO ${p}_labels VALUES (1,'one'),(2,'two')")
        s"SELECT f.k, f.v, d.label FROM $fact f JOIN ${p}_labels d ON f.k=d.k"
      }
    sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY AUTO AS $body")
    def meta = MvCatalog.lookup(spark, TableIdentifier(view, Some("default"))).get
    assert(meta.refreshPolicy == RefreshPolicy.Auto)
    val costs = route match {
      case "measured" => Map(RecomputeDiff.ProgramMsProperty -> "50000@1", RecomputeDiff.LoadMsProperty -> "1")
      case "planning" => Map(RecomputeDiff.LoadMsProperty -> "0")
      case _          => Map.empty[String, String]
    }
    MvCatalog.upsert(spark, meta.copy(properties = meta.properties ++ costs))

    val path                    = meta.location
    val log                     = DeltaLog.forTable(spark, new Path(path))
    val base                    = log.update().version
    val prior                   = spark.read.format("delta").option("versionAsOf", base).load(path)
    val sources                 = meta.sourceTables
    def saved                   = meta.changeWatermarks.collect { case (s, ChangeWatermark.DeltaVersion(v)) => s -> v }
    def cursors                 = CdfWatermarkCatalog.getAll(spark, view, sources)
    def profile                 = RefreshProfileCatalog.scanAll(spark).filter(_.viewName.endsWith(view))
    def ids                     = profile.map(_.refreshId).toSet
    def steps(old: Set[String]) = profile.filterNot(s => old(s.refreshId))
    def bag(a: DataFrame, b: DataFrame) = a.exceptAll(b).count() -> b.exceptAll(a).count()
    val savedBefore                     = saved
    val cursorsBefore                   = cursors

    change match {
      case "append" if grouped => sql(s"INSERT INTO $fact VALUES (3,30,'three',3)")
      case "append"            => sql(s"INSERT INTO $fact VALUES (1,10)")
      case "same"              => sql(s"UPDATE $fact SET v=v WHERE k=1")
      case _                   => sql(s"UPDATE $fact SET v=11 WHERE k=1")
    }
    val direct = sources.map(s => s -> DeltaTableVersion.requireLatest(spark, s)).toMap
    // An unrelated row, or a natural copy of a row the view already holds.
    val copy = prior.where("k=2").collect().toSeq
    assert(copy.size == 1)
    val side = s"${p}_side"
    sql(s"CREATE TABLE $side(k INT) USING DELTA")
    val sidePath = spark.sessionState.catalog.getTableMetadata(TableIdentifier(side, Some("default"))).location.toString
    val (into, rows): (String, () => DataFrame) = phase match {
      case "sibling" => sidePath -> (() => external.sql("SELECT 7 AS k"))
      case "commit"  => path     -> (() => external.createDataFrame(java.util.Arrays.asList(copy: _*), prior.schema))
      case _ =>
        val extra = if (grouped) ", 1 AS members, 99L AS units, 1 AS capacity" else ""
        path -> (() => external.sql(s"SELECT -999 AS k, 99 AS v, 'unrelated' AS label$extra"))
    }
    val writer = new Writer(path, into, if (phase == "sibling") "snapshot" else phase, rows)
    val old    = ids
    val result = Try(TransactionExecutionObserver.withObserver(writer)(refreshMv(view)))
    val chosen = steps(old).map(_.stepName)
    val routeStep = route match {
      case "measured" => "recompute_diff_measured"
      case "planning" => "recompute_diff_write"
      case _          => "group_recompute_diff"
    }
    assert(writer.landed == (phase != "clean"))
    assert(direct == sources.map(s => s -> DeltaTableVersion.requireLatest(spark, s)).toMap)

    if (phase == "clean" || phase == "sibling") {
      result.get
      assertMvCorrect(view, body)
      if (change == "same") assert(log.update().version == base, "an unchanged view wrote its target")
      else {
        assert(chosen.contains(routeStep), chosen)
        assert(steps(old).exists(_.detail.contains("outcome=incremental_executed")))
      }
      if (change == "append")
        assert(steps(old).exists(s => s.detail.startsWith("shrunk_rows=0;") && !s.detail.endsWith("appended_rows=0")))
      assert(meta.lastVersion == log.update().version && saved == direct)
      if (change != "same") {
        val cdf =
          spark.read.format("delta").option("readChangeFeed", "true").option("startingVersion", base + 1L).load(path)
        def signed(kinds: String) = cdf.where(s"_change_type IN ($kinds)").selectExpr(prior.columns.toIndexedSeq: _*)
        val replay = bag(
          prior.unionByName(signed("'insert','update_postimage'")),
          sql(body).unionByName(signed("'delete','update_preimage'"))
        )
        assert(replay == (0L -> 0L))
      }
    } else {
      // The racing commit is not the view's own output: never adopt it or consume the source.
      assert(result.isFailure, s"adopted an independent target commit; steps=$chosen")
      assert(meta.lastVersion == base && saved == savedBefore && cursors == cursorsBefore)
      assert(log.update().version == base + 1L, "the refused refresh committed a stale target write")
      assert(bag(spark.read.format("delta").load(path), prior.unionByName(rows())) == (0L -> 0L))
    }

    val next = ids
    refreshMv(view)
    assertMvCorrect(view, body)
    assert(meta.lastVersion == log.update().version && saved == direct)
    if (phase == "clean" || phase == "sibling")
      assert(steps(next).exists(_.detail.contains("outcome=no_pending_deltas")))

    sql(s"UPDATE $fact SET v=12 WHERE k=2")
    refreshMv(view)
    assertMvCorrect(view, body)
  }

  it("measured join diff applies cleanly") { runCase("rdtr_mc", "measured", "clean") }
  it("measured join diff appends new tuples") { runCase("rdtr_ma", "measured", "clean", "append") }
  it("grouped diff appends a new group") { runCase("rdtr_ga", "group", "clean", "append") }
  it("measured join diff consumes a source change that leaves the view unchanged") {
    runCase("rdtr_mn", "measured", "clean", "same")
  }
  it("measured join diff ignores a write to an unrelated table") { runCase("rdtr_ms", "measured", "sibling") }
  it("measured join diff refuses a target append before its MERGE snapshot") {
    runCase("rdtr_mp", "measured", "snapshot")
  }
  it("measured join diff refuses an identical target row committed before its MERGE") {
    runCase("rdtr_mt", "measured", "commit")
  }
  it("planning join diff ignores a write to an unrelated table") { runCase("rdtr_ps", "planning", "sibling") }
  it("planning join diff refuses a target append before its MERGE snapshot") {
    runCase("rdtr_pp", "planning", "snapshot")
  }
  it("planning join diff refuses an identical target row committed before its MERGE") {
    runCase("rdtr_pt", "planning", "commit")
  }
  it("grouped diff ignores a write to an unrelated table") { runCase("rdtr_gs", "group", "sibling") }
  it("grouped diff refuses a target append before its MERGE snapshot") { runCase("rdtr_gp", "group", "snapshot") }
  it("grouped diff refuses an identical target row committed before its MERGE") {
    runCase("rdtr_gt", "group", "commit")
  }
}
