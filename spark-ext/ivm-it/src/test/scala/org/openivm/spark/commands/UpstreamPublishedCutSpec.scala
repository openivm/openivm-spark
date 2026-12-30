package org.openivm.spark.commands

import scala.util.Try

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{CdfWatermarkCatalog, ChangeWatermark, MvCatalog, MvMetadata, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A dependent may read its upstream view only at the upstream's published cut. */
class UpstreamPublishedCutSpec extends IvmParitySpecBase("upstream-published-cut") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map("spark.openivm.profile.refresh" -> "true")
  private var external: SparkSession                         = _

  override def beforeAll(): Unit = {
    super.beforeAll()
    external = spark.newSession()
  }

  private def meta(view: String): MvMetadata = MvCatalog.lookup(spark, TableIdentifier(view, Some("default"))).get

  private def chain(p: String): (String, String, String) = {
    sql(s"CREATE TABLE ${p}_src(k INT, v INT) USING DELTA")
    sql(s"INSERT INTO ${p}_src VALUES (1,10),(1,11),(2,20)")
    sql(s"CREATE MATERIALIZED VIEW ${p}_up AS SELECT k, v FROM ${p}_src WHERE v > 0")
    sql(s"CREATE MATERIALIZED VIEW ${p}_dep AS SELECT k, COUNT(*) AS n, SUM(v) AS s FROM ${p}_up GROUP BY k")
    sql(s"INSERT INTO ${p}_src VALUES (3,30)")
    refreshMv(s"${p}_up")
    refreshMv(s"${p}_dep")
    (s"${p}_up", s"${p}_dep", s"SELECT k, COUNT(*) AS n, SUM(v) AS s FROM ${p}_src WHERE v > 0 GROUP BY k")
  }

  private def foreignAppend(location: String): Unit =
    external.sql("SELECT -1 AS k, 99 AS v").write.format("delta").mode("append").save(location)

  it("refuses a dependent while its upstream table holds an unpublished append, then follows the upstream") {
    val (up, dep, expected) = chain("upc_f")
    val published           = meta(up).lastVersion
    foreignAppend(meta(up).location)
    sql("INSERT INTO upc_f_src VALUES (4,40)")
    val before  = meta(dep)
    val cursors = CdfWatermarkCatalog.getAll(spark, dep, before.sourceTables)
    val refused = Try(refreshMv(dep))
    assert(refused.failed.toOption.exists(_.getMessage.contains("does not acknowledge")), refused)
    assert(meta(dep).lastVersion == before.lastVersion && meta(dep).changeWatermarks == before.changeWatermarks)
    assert(CdfWatermarkCatalog.getAll(spark, dep, before.sourceTables) == cursors)
    assertMvCorrect(
      dep,
      s"SELECT k, COUNT(*) AS n, SUM(v) AS s FROM delta.`${meta(up).location}` VERSION AS OF $published GROUP BY k"
    )
    refreshMv(up)
    assertMvCorrect(up, "SELECT k, v FROM upc_f_src WHERE v > 0")
    refreshMv(dep)
    assertMvCorrect(dep, expected)
  }

  private def raceAfterGate(p: String, restoreAfterCollect: Boolean): Unit = {
    val (up, dep, expected) = chain(p)
    val published           = meta(up).lastVersion
    sql(s"INSERT INTO ${p}_src VALUES (4,40)")
    refreshMv(up)
    val cut     = meta(up).lastVersion
    val before  = meta(dep)
    val cursors = CdfWatermarkCatalog.getAll(spark, dep, before.sourceTables)
    var fired   = false
    var rolled  = false
    def restore(): Unit = if (restoreAfterCollect && !rolled) {
      rolled = true
      external.sql(s"RESTORE TABLE delta.`${meta(up).location}` TO VERSION AS OF $cut")
    }
    val refused = Try(CommandConcurrencyInjection.withBeforeRefreshApply {
      if (!fired) { fired = true; foreignAppend(meta(up).location) }
    } {
      CommandConcurrencyInjection.withAfterRefreshCollect(restore())(refreshMv(dep))
    })
    assert(fired)
    // A refusal at collection precedes the hook; the upstream still ends restored to its cut.
    restore()
    assert(refused.failed.toOption.exists(_.getMessage.contains("unpublished changes")), refused)
    assert(meta(dep).lastVersion == before.lastVersion && meta(dep).changeWatermarks == before.changeWatermarks)
    assert(CdfWatermarkCatalog.getAll(spark, dep, before.sourceTables) == cursors)
    assertMvCorrect(
      dep,
      s"SELECT k, COUNT(*) AS n, SUM(v) AS s FROM delta.`${meta(up).location}` VERSION AS OF $published GROUP BY k"
    )
    if (restoreAfterCollect) {
      refreshMv(dep)
      assertMvCorrect(dep, expected)
    } else {
      refreshMv(up)
      refreshMv(dep)
      assertMvCorrect(dep, expected)
    }
  }

  it("refuses an upstream append made after admission and before collection") {
    raceAfterGate("upc_g", restoreAfterCollect = false)
  }

  it("refuses the collected foreign cut even when the upstream is restored after collection") {
    raceAfterGate("upc_r", restoreAfterCollect = true)
  }

  it("joins a quiet upstream lookup at its collected cut when it changes after collection") {
    sql("CREATE TABLE upc_j_fact_raw(k INT, v INT) USING DELTA")
    sql("CREATE TABLE upc_j_lookup_raw(k INT, label STRING) USING DELTA")
    sql("INSERT INTO upc_j_fact_raw VALUES (1,10)")
    sql("INSERT INTO upc_j_lookup_raw VALUES (1,'one')")
    sql("CREATE MATERIALIZED VIEW upc_j_fact REFRESH POLICY AUTO AS SELECT k, v FROM upc_j_fact_raw")
    sql("CREATE MATERIALIZED VIEW upc_j_lookup REFRESH POLICY AUTO AS SELECT k, label FROM upc_j_lookup_raw")
    val body = "SELECT f.k, f.v, d.label FROM upc_j_fact f JOIN upc_j_lookup d ON f.k=d.k"
    sql(s"CREATE MATERIALIZED VIEW upc_j_mv REFRESH POLICY AUTO AS $body")
    val costs = Map(RecomputeDiff.ProgramMsProperty -> "50000@1", RecomputeDiff.LoadMsProperty -> "1")
    MvCatalog.upsert(spark, meta("upc_j_mv").copy(properties = meta("upc_j_mv").properties ++ costs))
    val lookup    = meta("upc_j_lookup")
    val source    = meta("upc_j_mv").sourceTables.find(_.endsWith("upc_j_lookup")).get
    def lookupCut = meta("upc_j_mv").changeWatermarks.get(source)
    assert(lookupCut.contains(ChangeWatermark.DeltaVersion(lookup.lastVersion)))
    sql("UPDATE upc_j_fact_raw SET v=20 WHERE k=1")
    refreshMv("upc_j_fact")
    val fact = meta("upc_j_fact")

    def steps    = RefreshProfileCatalog.scanAll(spark).filter(_.viewName.endsWith("upc_j_mv")).map(_.stepName)
    val measured = steps.count(_ == "recompute_diff_measured")
    CommandConcurrencyInjection.withAfterRefreshCollect(
      external.sql("SELECT 1 AS k, 'late' AS label").write.format("delta").mode("append").save(lookup.location)
    )(refreshMv("upc_j_mv"))
    assert(steps.count(_ == "recompute_diff_measured") == measured + 1)
    assertMvCorrect(
      "upc_j_mv",
      s"SELECT f.k, f.v, d.label FROM delta.`${fact.location}` VERSION AS OF ${fact.lastVersion} f " +
        s"JOIN delta.`${lookup.location}` VERSION AS OF ${lookup.lastVersion} d ON f.k=d.k"
    )
    assert(lookupCut.contains(ChangeWatermark.DeltaVersion(lookup.lastVersion)))

    val before  = meta("upc_j_mv")
    val refused = Try(refreshMv("upc_j_mv"))
    assert(refused.failed.toOption.exists(_.getMessage.contains("does not acknowledge")), refused)
    assert(
      meta("upc_j_mv").lastVersion == before.lastVersion && meta("upc_j_mv").changeWatermarks == before.changeWatermarks
    )
    // The lookup removes the foreign row it never published: a net-zero repair for the view.
    val settled = DeltaLog.forTable(spark, before.location).update().version
    refreshMv("upc_j_lookup")
    assert(spark.table("upc_j_lookup").where("label='late'").count() == 0L)
    refreshMv("upc_j_mv")
    assertMvCorrect("upc_j_mv", body)
    assert(lookupCut.contains(ChangeWatermark.DeltaVersion(meta("upc_j_lookup").lastVersion)))
    val end = DeltaLog.forTable(spark, before.location).update().version
    assert(
      end == settled || spark.read
        .format("delta")
        .option("readChangeFeed", "true")
        .option("startingVersion", settled + 1L)
        .load(before.location)
        .count() == 0L,
      "a net-zero upstream repair changed the view"
    )
  }

  it("reads an upstream compacted after its published cut") {
    val (up, dep, expected) = chain("upc_o")
    sql("INSERT INTO upc_o_src VALUES (1,12),(5,50)")
    refreshMv(up)
    spark.conf.set("spark.databricks.delta.vacuum.logging.enabled", "true")
    sql(s"VACUUM delta.`${meta(up).location}` RETAIN 168 HOURS")
    val vacuumed = DeltaLog.forTable(spark, meta(up).location).update().version
    assert(vacuumed >= meta(up).lastVersion + 2L)
    refreshMv(dep)
    assertMvCorrect(dep, expected)
    sql(s"OPTIMIZE delta.`${meta(up).location}`")
    assert(
      DeltaLog.forTable(spark, meta(up).location).update().version > vacuumed
    )
    refreshMv(dep)
    assertMvCorrect(dep, expected)
  }
}
