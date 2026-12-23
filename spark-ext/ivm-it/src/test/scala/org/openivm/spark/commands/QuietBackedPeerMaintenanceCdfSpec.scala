package org.openivm.spark.commands

import java.io.File

import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{FeatureGate, MvCatalog, MvMetadata}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** Fabric run 8: a physical view reads backed views (a Spark view over `<view>__ivm_data`) through their change feed,
  * and VACUUM logs two commits on the downstream's own table. Its next refresh has no pending change, so it
  * acknowledges the VACUUM only after proving each quiet peer's backing unchanged and its public view the generated
  * projection. The view must then keep refreshing incrementally and exactly.
  */
class QuietBackedPeerMaintenanceCdfSpec extends IvmParitySpecBase("quiet-backed-peer-maintenance") with CdfMode {

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncUriKey          -> new File(warehouseDir, "remote").toURI.toString,
    FeatureGate.StateSyncAsyncEnabledKey -> "false"
  )

  private val hash  = "0123456789abcdef0123456789abcdef"
  private val props = s"TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash')"

  private def guarded(mv: String): String =
    sql(s"REFRESH MATERIALIZED VIEW $mv EXPECT QUERY HASH '$hash' IF EXISTS").head().getAs[String]("outcome")

  private def meta(mv: String): MvMetadata = MvCatalog.lookupStored(spark, TableIdentifier(mv)).get

  /** VACUUM commits VACUUM START and VACUUM END only. Returns the version after them. */
  private def vacuum(mv: String): Long = {
    val before = mvDataVersion(mv)
    val lite   = if (spark.version.startsWith("4.")) " LITE" else ""
    spark.newSession().sql(s"VACUUM delta.`${meta(mv).location}`$lite RETAIN 168 HOURS").collect()
    mvDataVersion(mv) shouldBe before + 2L
    before + 2L
  }

  /** Creates `src` and a backed peer for each query over it, then `down` over the peers, VACUUMs the downstream and
    * refreshes it with no pending change. Then a source change must flow through incrementally.
    */
  private def acknowledges(p: String, peers: Seq[String])(down: Seq[String] => String): Unit = {
    val src = s"${p}_src"
    sql(s"CREATE TABLE $src (id INT, g STRING, k STRING, v INT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1,'a','x',10),(2,'b','y',20),(3,'a','y',30),(4,'c','x',5)")
    val bodies = peers.zipWithIndex.map { case (query, i) =>
      val name = s"${p}_peer$i"
      val body = query.replace("{src}", src)
      sql(s"CREATE MATERIALIZED VIEW $name $props AS $body")
      withClue(s"$name: ")(meta(name).usesBackingDataTable shouldBe true)
      name -> body
    }
    val mv    = s"${p}_down"
    val query = down(bodies.map(_._1))
    sql(s"CREATE MATERIALIZED VIEW $mv $props AS $query")
    meta(mv).usesBackingDataTable shouldBe false
    val expected = bodies.foldLeft(query) { case (text, (name, body)) => text.replace(name, s"($body)") }
    val end      = vacuum(mv)
    guarded(mv) shouldBe "no_pending_deltas"
    meta(mv).lastVersion shouldBe end
    assertMvCorrect(mv, expected)
    sql(s"INSERT INTO $src VALUES (5,'b','x',40),(6,'d','y',8)")
    sql(s"DELETE FROM $src WHERE id = 3")
    bodies.foreach { case (peer, _) => guarded(peer) shouldBe "incremental_executed" }
    guarded(mv) shouldBe "incremental_executed"
    assertMvCorrect(mv, expected)
  }

  it("acknowledges VACUUM on a filter over a quiet backed aggregate") {
    acknowledges("qbp_agg", Seq("SELECT g, SUM(v) AS amount, COUNT(*) AS n FROM {src} WHERE v > 0 GROUP BY g")) {
      peers => s"SELECT g, amount FROM ${peers.head} q WHERE amount > 5"
    }
  }

  it("acknowledges VACUUM on a filter over a quiet backed mixed-case projection") {
    acknowledges("qbp_proj", Seq("SELECT id, g, v AS Amount FROM {src} WHERE v > 0")) { peers =>
      s"SELECT id, g, Amount AS amount FROM ${peers.head} q WHERE Amount > 5"
    }
  }

  it("acknowledges VACUUM on a window over three quiet backed DISTINCT peers") {
    val distinct = Seq("a", "b", "c").map(g => s"SELECT DISTINCT g, k FROM {src} WHERE g <> '$g'")
    acknowledges("qbp_win", distinct) { peers =>
      s"SELECT s.g, s.k, ROW_NUMBER() OVER (PARTITION BY s.g ORDER BY s.k, f.k, u.k) AS rn " +
        s"FROM ${peers(0)} s JOIN ${peers(1)} f ON s.g = f.g JOIN ${peers(2)} u ON s.g = u.g"
    }
  }
}
