package org.openivm.spark.commands

import scala.util.Try

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{CdfWatermarkCatalog, MvCatalog, MvMetadata}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A dependent may read its upstream view only at the upstream's published cut. */
class UpstreamPublishedCutSpec extends IvmParitySpecBase("upstream-published-cut") with CdfMode {
  private var external: SparkSession = _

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
    assert(refused.failed.toOption.exists(_.getMessage.contains("unpublished changes")), refused)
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

  it("reads an upstream compacted after its published cut") {
    val (up, dep, expected) = chain("upc_o")
    sql("INSERT INTO upc_o_src VALUES (1,12),(5,50)")
    refreshMv(up)
    sql(s"OPTIMIZE delta.`${meta(up).location}`")
    assert(
      org.apache.spark.sql.delta.DeltaLog.forTable(spark, meta(up).location).update().version > meta(up).lastVersion
    )
    refreshMv(dep)
    assertMvCorrect(dep, expected)
  }
}
