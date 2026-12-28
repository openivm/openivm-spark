package org.openivm.spark.commands

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.spark.SparkContext
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{DeltaTableVersion, FeatureGate, LakehouseRoots, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}
import org.openivm.spark.streaming.StreamingDependencyWitness

import scala.jdk.CollectionConverters._

/** #588. The databases `spark.openivm.deltaInputs.skipChangeCommits.databases` lists decide whether a new view's inputs
  * skip change commits. A lakehouse catalog can miss one for a moment at the application's first CREATE, before the
  * application ever found it: CREATE must look again and, still missing, refuse rather than record the inputs as exact.
  * The evidence CREATE records names the listed databases as the statement that decided the view's options found them.
  */
abstract class ListedDatabaseMissBase(slug: String) extends IvmParitySpecBase(slug) with CdfMode {

  override protected def extraSparkConf: Map[String, String] =
    Map(FeatureGate.ProfileRefreshKey -> "true", FeatureGate.StateSyncAsyncEnabledKey -> "false")

  protected val Listed = FeatureGate.DeltaInputsSkipChangeCommitsDatabasesKey

  protected def house = s"$warehouseDir/lmc_house"

  protected def lakehouseTable(db: String, table: String): Unit = {
    FabricLakehouseCatalog.schema(spark, db, Some(s"$house/Tables"))
    sql(s"CREATE TABLE $db.$table (id INT, v INT) USING DELTA")
    sql(s"INSERT INTO $db.$table VALUES (1, 10), (2, 20)")
    ()
  }

}

class ListedDatabaseMissCdfSpec extends ListedDatabaseMissBase("listed-database-miss") {

  /** Runs `body` as an application on OneLake runs it. */
  private def onOneLake[A](body: => A): A = {
    val field = LakehouseRoots.getClass.getDeclaredFields.find(_.getName.endsWith("oneLake")).get
    field.setAccessible(true)
    val cache = field.get(LakehouseRoots).asInstanceOf[java.util.WeakHashMap[SparkContext, java.lang.Boolean]]
    cache.synchronized(cache.put(spark.sparkContext, java.lang.Boolean.TRUE))
    try body
    finally cache.synchronized(cache.remove(spark.sparkContext))
  }

  private def skips(view: String): Seq[Boolean] =
    DeltaInputs
      .recordedPolicies(MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get)
      .values
      .map(_.skip)
      .toSeq

  private def unresolved(view: String): Seq[String] = {
    val created = RefreshEvidence.evidence(spark, view, RefreshEvidence.createRefreshId(spark, view))
    Option(new ObjectMapper().readTree(created).get("unresolved_listed_databases")).toSeq
      .flatMap(_.elements().asScala.map(_.asText()))
  }

  it("refuses a new view whose listed database the catalog misses at the first CREATE, and records skip once found") {
    lakehouseTable("lmc_feed", "lmc_events")
    FabricLakehouseCatalog.schema(spark, "lmc_marts", Some(s"$house/Tables"))
    val create = "CREATE MATERIALIZED VIEW lmc_marts.lmc_view AS SELECT id, v FROM lmc_feed.lmc_events"
    spark.conf.set(Listed, "lmc_feed")
    try {
      FabricLakehouseCatalog.miss(spark, "lmc_feed", Long.MaxValue)
      val error =
        try onOneLake(intercept[ListedDatabaseUnresolvedException](sql(create)))
        finally FabricLakehouseCatalog.miss(spark, "lmc_feed", 0)
      Seq("lmc_marts.lmc_view", "lmc_events", "lmc_feed", Listed).foreach(text => error.getMessage should include(text))
      error.retryable shouldBe true
      LakehouseRoots.missingDatabase(error.getCause) shouldBe true
      FabricLakehouseCatalog.missed(spark, "lmc_feed") should be >= 4L
      spark.catalog.tableExists("lmc_marts.lmc_view") shouldBe false
      MvCatalog.lookup(spark, TableIdentifier("lmc_view", Some("lmc_marts"))) shouldBe None
      onOneLake(sql(create))
    } finally spark.conf.unset(Listed)
    skips("lmc_marts.lmc_view") shouldBe Seq(true)
    unresolved("lmc_marts.lmc_view") shouldBe Nil
  }

  it("refuses to replace a synced leftover before removal when an unannotated input's listed database is missing") {
    lakehouseTable("lmc_srfeed", "lmc_srevents")
    lakehouseTable("lmc_srother", "lmc_srlookup")
    FabricLakehouseCatalog.schema(spark, "lmc_srmarts", Some(s"$house/Tables"))
    val view = "lmc_srmarts.lmc_srview"
    val base = "SELECT id, v FROM lmc_srfeed.lmc_srevents"
    val name = TableIdentifier("lmc_srview", Some("lmc_srmarts"))
    onOneLake(sql(s"CREATE MATERIALIZED VIEW $view AS $base"))
    sql("INSERT INTO lmc_srfeed.lmc_srevents VALUES (3, 30)")
    onOneLake(refreshMv(view))
    val location = mvDataLocation(view)
    val before   = DeltaTableVersion.requireSnapshot(spark, location)
    MvCatalog.remove(spark, name)
    onOneLake {
      StreamingDependencyWitness.configured(spark) shouldBe true
      LostViewState.leftover(spark, name).map(left => (left.tableId, left.refreshed)) shouldBe
        Some((before.metadata.id, true))
    }
    spark.conf.set(Listed, "lmc_srfeed")
    FabricLakehouseCatalog.miss(spark, "lmc_srfeed", Long.MaxValue)
    try {
      val replacement = s"$base UNION ALL SELECT id, v FROM lmc_srother.lmc_srlookup " +
        "WITH ('changeFeedMode'='cdf','skipChangeCommits'='false')"
      onOneLake {
        intercept[ListedDatabaseUnresolvedException](sql(s"CREATE OR REPLACE MATERIALIZED VIEW $view AS $replacement"))
      }
    } finally {
      FabricLakehouseCatalog.miss(spark, "lmc_srfeed", 0)
      spark.conf.unset(Listed)
    }
    val after = DeltaTableVersion.requireSnapshot(spark, location)
    (after.metadata.id, after.version) shouldBe ((before.metadata.id, before.version))
    assertMvCorrect(view, base)
  }

  it("looks a listed database up again after one miss at the first CREATE, and records skip") {
    lakehouseTable("lmc_once", "lmc_oevents")
    FabricLakehouseCatalog.schema(spark, "lmc_omarts", Some(s"$house/Tables"))
    spark.conf.set(Listed, "lmc_once")
    try {
      FabricLakehouseCatalog.miss(spark, "lmc_once", 1)
      onOneLake(sql("CREATE MATERIALIZED VIEW lmc_omarts.lmc_oview AS SELECT id, v FROM lmc_once.lmc_oevents"))
    } finally spark.conf.unset(Listed)
    FabricLakehouseCatalog.missed(spark, "lmc_once") shouldBe 1L
    skips("lmc_omarts.lmc_oview") shouldBe Seq(true)
    unresolved("lmc_omarts.lmc_oview") shouldBe Nil
  }

  it("looks a listed database no input can lie in up once, and names in the evidence each one the statement missed") {
    lakehouseTable("lmc_src", "lmc_clicks")
    Seq("lmc_quiet", "lmc_qmarts").foreach(FabricLakehouseCatalog.schema(spark, _, Some(s"$house/Tables")))
    spark.conf.set(Listed, "lmc_quiet, lmc_absent")
    try {
      FabricLakehouseCatalog.miss(spark, "lmc_quiet", 1)
      FabricLakehouseCatalog.miss(spark, "lmc_absent", Long.MaxValue)
      onOneLake(sql("CREATE MATERIALIZED VIEW lmc_qmarts.lmc_qview AS SELECT id, v FROM lmc_src.lmc_clicks"))
    } finally {
      FabricLakehouseCatalog.miss(spark, "lmc_absent", 0)
      spark.conf.unset(Listed)
    }
    Seq("lmc_quiet", "lmc_absent").map(FabricLakehouseCatalog.missed(spark, _)) shouldBe Seq(1L, 1L)
    unresolved("lmc_qmarts.lmc_qview") shouldBe Seq("lmc_quiet", "lmc_absent")
  }

  it("reads the definition again when the catalog misses an input as CREATE first reads it, and records skip") {
    lakehouseTable("lmc_blink", "lmc_bevents")
    FabricLakehouseCatalog.schema(spark, "lmc_bmarts", Some(s"$house/Tables"))
    // The moment spans the lookups CREATE makes as it first reads its definition, and ends with the first lookup
    // OpenIVM makes as it looks again.
    val over = new java.util.concurrent.atomic.AtomicBoolean()
    def at(stack: Seq[StackTraceElement], owner: String, method: String) =
      stack.exists(frame => frame.getClassName == owner && frame.getMethodName == method)
    def moment(stack: Seq[StackTraceElement]): Boolean =
      !over.get && {
        if (at(stack, "org.openivm.spark.common.LakehouseRoots$", "lookAgain")) !over.compareAndSet(false, true)
        else
          at(stack, "org.openivm.spark.common.PublicOutputNames$", "requireNoChangeFeedOutputs") ||
          at(stack, "org.openivm.spark.commands.DeltaInputs$", "implicitDeclarations")
      }
    spark.conf.set(Listed, "lmc_blink")
    try {
      FabricLakehouseCatalog.missWhile(spark, "lmc_blink", Some(moment))
      onOneLake(sql("CREATE MATERIALIZED VIEW lmc_bmarts.lmc_bview AS SELECT id, v FROM lmc_blink.lmc_bevents"))
    } finally {
      FabricLakehouseCatalog.missWhile(spark, "lmc_blink", None)
      spark.conf.unset(Listed)
    }
    FabricLakehouseCatalog.missed(spark, "lmc_blink") should be > 0L
    skips("lmc_bmarts.lmc_bview") shouldBe Seq(true)
  }

  it("refuses an unsupported definition both before and after resolving its listed database") {
    FabricLakehouseCatalog.schema(spark, "lmc_wide", Some(s"$house/Tables"))
    FabricLakehouseCatalog.schema(spark, "lmc_wmarts", Some(s"$house/Tables"))
    sql("CREATE TABLE lmc_wide.lmc_wevents (k STRING, ts INT, p INT) USING DELTA")
    sql("INSERT INTO lmc_wide.lmc_wevents VALUES ('a', 1, 1), ('b', 2, 1), ('c', 3, 2), ('d', 3, 2)")
    val query =
      """WITH ranked AS (SELECT k, ts, MAX(ts) OVER () AS latest FROM lmc_wide.lmc_wevents
        |  WHERE p = (SELECT MAX(p) FROM lmc_wide.lmc_wevents))
        |SELECT k, ts FROM ranked WHERE ts = latest""".stripMargin
    spark.conf.set(Listed, "lmc_wide")
    try {
      FabricLakehouseCatalog.miss(spark, "lmc_wide", Long.MaxValue)
      val create = s"CREATE MATERIALIZED VIEW lmc_wmarts.lmc_wview AS $query"
      try onOneLake(intercept[ListedDatabaseUnresolvedException](sql(create)))
      finally FabricLakehouseCatalog.miss(spark, "lmc_wide", 0)
      val refused = onOneLake(intercept[DeltaInputs.SkipPlanRequired](sql(create)))
      refused.getMessage should include("lmc_wevents")
    } finally spark.conf.unset(Listed)
    spark.catalog.tableExists("lmc_wmarts.lmc_wview") shouldBe false
    MvCatalog.lookupReadOnly(spark, TableIdentifier("lmc_wview", Some("lmc_wmarts"))) shouldBe None
  }
}

// A lakehouse target binds state sync for the whole application; driver-local release needs its own session.
class ListedDatabaseLeftoverCdfSpec extends ListedDatabaseMissBase("listed-database-leftover") {
  it("refuses to replace a leftover before release when an unannotated input's listed database is missing") {
    lakehouseTable("lmc_rfeed", "lmc_revents")
    lakehouseTable("lmc_rother", "lmc_rlookup")
    sql("CREATE DATABASE lmc_rmarts")
    val view = "lmc_rmarts.lmc_rview"
    val base = "SELECT id, v FROM lmc_rfeed.lmc_revents"
    val name = TableIdentifier("lmc_rview", Some("lmc_rmarts"))
    sql(s"CREATE MATERIALIZED VIEW $view AS $base")
    sql("INSERT INTO lmc_rfeed.lmc_revents VALUES (3, 30)")
    refreshMv(view)
    val location = mvDataLocation(view)
    val before   = DeltaTableVersion.requireSnapshot(spark, location)
    MvCatalog.remove(spark, name)
    LostViewState.leftover(spark, name).map(left => (left.tableId, left.refreshed)) shouldBe
      Some((before.metadata.id, true))
    spark.conf.set(Listed, "lmc_rfeed")
    FabricLakehouseCatalog.miss(spark, "lmc_rfeed", Long.MaxValue)
    try {
      val replacement = s"$base UNION ALL SELECT id, v FROM lmc_rother.lmc_rlookup " +
        "WITH ('changeFeedMode'='cdf','skipChangeCommits'='false')"
      intercept[ListedDatabaseUnresolvedException](sql(s"CREATE OR REPLACE MATERIALIZED VIEW $view AS $replacement"))
    } finally {
      FabricLakehouseCatalog.miss(spark, "lmc_rfeed", 0)
      spark.conf.unset(Listed)
    }
    val after = DeltaTableVersion.requireSnapshot(spark, location)
    (after.metadata.id, after.version) shouldBe ((before.metadata.id, before.version))
    assertMvCorrect(view, base)
  }
}
