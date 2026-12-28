package org.openivm.spark.commands

import java.io.File
import java.util.Locale

import org.apache.commons.codec.binary.Base32
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{FeatureGate, MvCatalog, MvMetadata, MvProjectionSource, RefreshTypeCode}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** Fabric run 8 (#321). A lakehouse reports every entry under an internal database that the schema a view was
  * published in (`dbo`) does not spell, so a simple projection records its backed peers under one name while their
  * catalog rows keep the other. Each refresh must still bind the peer, read its change feed through its public view
  * and stay exact; a view that only resembles the peer is still refused.
  */
class FabricAliasedPeerProjectionCdfSpec extends IvmParitySpecBase("fabric-aliased-peer-projection") with CdfMode {

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncUriKey          -> new File(warehouseDir, "remote").toURI.toString,
    FeatureGate.StateSyncAsyncEnabledKey -> "false"
  )

  private val hash  = "0123456789abcdef0123456789abcdef"
  private val props = s"TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash')"

  private def meta(mv: String): MvMetadata =
    MvCatalog.lookupStored(spark, spark.sessionState.sqlParser.parseTableIdentifier(mv)).get

  private def guarded(mv: String): String =
    sql(s"REFRESH MATERIALIZED VIEW $mv EXPECT QUERY HASH '$hash' IF EXISTS").head().getAs[String]("outcome")

  /** VACUUM commits VACUUM START and VACUUM END only. Returns the version after them. */
  private def vacuum(mv: String): Long = {
    val before = mvDataVersion(mv)
    val lite   = if (spark.version.startsWith("4.")) " LITE" else ""
    spark.newSession().sql(s"VACUUM delta.`${meta(mv).location}`$lite RETAIN 168 HOURS").collect()
    mvDataVersion(mv) shouldBe before + 2L
    before + 2L
  }

  /** Creates lakehouse schema `db`, whose entries the catalog keeps under the internal database it returns: the
    * schema's path in lowercase base32hex, as a lakehouse names it.
    */
  private def lakehouse(db: String): String = {
    val internal = new Base32(true)
      .encodeAsString(s"default%contoso%lakehouse%$db".getBytes("UTF-8"))
      .toLowerCase(Locale.ROOT)
      .replace("=", "")
    FabricLakehouseCatalog.alias(spark, db, internal)
    sql(s"CREATE DATABASE $db")
    internal
  }

  private val changes = Seq(
    "INSERT INTO {db}.src VALUES (6,'a',40),(7,'d',8)",
    "DELETE FROM {db}.src WHERE id = 3",
    "UPDATE {db}.src SET v = v + 1 WHERE k = 'b'"
  )

  /** Lakehouse schema `db` with `src`, the backed `peers` over it and the simple projection `down` over them. Returns
    * the internal database and the rows `down` must hold, read from `src`.
    */
  private def published(
      db: String,
      peers: Seq[(String, String, Option[Int])],
      query: String,
      backed: Boolean
  ): (String, String) = {
    val internal = lakehouse(db)
    sql(s"CREATE TABLE $db.src (id INT, k STRING, v INT) USING DELTA")
    sql(s"INSERT INTO $db.src VALUES (1,'a',10),(2,'b',20),(3,'a',30),(4,'c',5),(5,'b',7)")
    val bodies = peers.map { case (peer, body, refreshType) =>
      val text = body.replace("{src}", s"$db.src")
      sql(s"CREATE MATERIALIZED VIEW $db.$peer $props AS $text")
      withClue(s"$peer: ") {
        meta(s"$db.$peer").usesBackingDataTable shouldBe true
        refreshType.foreach(meta(s"$db.$peer").refreshType shouldBe _)
      }
      s"$db.$peer" -> text
    }
    val text = query.replace("{db}", db)
    sql(s"CREATE MATERIALIZED VIEW $db.down $props AS $text")
    val created = meta(s"$db.down")
    created.refreshType shouldBe RefreshTypeCode.SimpleProjection
    created.usesBackingDataTable shouldBe backed
    // The split Fabric run 8 recorded: the view names its peers under the internal database, their rows under `db`.
    created.sourceTables.toSet shouldBe peers.map { case (peer, _, _) => s"$internal.$peer" }.toSet
    peers.foreach { case (peer, _, _) => meta(s"$db.$peer").name.database shouldBe Some(db) }
    (internal, bodies.foldLeft(text) { case (sqlText, (name, body)) => sqlText.replace(name, s"($body)") })
  }

  /** `down` follows every change and keeps its refresh type, is exact after each, refreshes incrementally at least
    * once, and then refreshes with nothing pending.
    */
  private def maintains(db: String, peers: Seq[String], expected: String): Unit = {
    val down        = s"$db.down"
    val refreshType = meta(down).refreshType
    assertMvCorrect(down, expected)
    val outcomes = changes.map { change =>
      withClue(s"after ${change.replace("{db}", db)}: ") {
        sql(change.replace("{db}", db))
        peers.foreach(peer => guarded(s"$db.$peer"))
        val outcome = guarded(down)
        assertMvCorrect(down, expected)
        outcome
      }
    }
    outcomes should contain("incremental_executed")
    guarded(down) shouldBe "no_pending_deltas"
    meta(down).refreshType shouldBe refreshType
    assertMvCorrect(down, expected)
  }

  private val aggregate = ("p_agg", "SELECT k, SUM(v) AS total, COUNT(*) AS n FROM {src} GROUP BY k", None)

  it("maintains a projection over a backed window peer that the lakehouse reports internally") {
    val window = (
      "p_win",
      "SELECT id, k, v AS Amount, ROW_NUMBER() OVER (PARTITION BY k ORDER BY v DESC, id) AS rn FROM {src}",
      Some(RefreshTypeCode.WindowPartition)
    )
    val (_, expected) =
      published("fap_win", Seq(window), "SELECT k, Amount AS amount, rn FROM {db}.p_win WHERE rn <= 2", backed = false)
    maintains("fap_win", Seq("p_win"), expected)
  }

  it("maintains a projection over a backed aggregate peer that the lakehouse reports internally") {
    val (_, expected) =
      published("fap_agg", Seq(aggregate), "SELECT k, total FROM {db}.p_agg WHERE total > 5", backed = false)
    maintains("fap_agg", Seq("p_agg"), expected)
  }

  it("acknowledges VACUUM on a projection whose backed peer the lakehouse reports internally") {
    val (_, expected) =
      published("fap_vac", Seq(aggregate), "SELECT k, total FROM {db}.p_agg WHERE total > 5", backed = false)
    val end = vacuum("fap_vac.down")
    guarded("fap_vac.down") shouldBe "no_pending_deltas"
    meta("fap_vac.down").lastVersion shouldBe end
    maintains("fap_vac", Seq("p_agg"), expected)
  }

  it("maintains a backed projection over four backed aggregate and group-recompute peers") {
    val peers = Seq(
      ("p_sum", "SELECT k, SUM(v) AS Total FROM {src} GROUP BY k", Some(RefreshTypeCode.AggregateGroup)),
      ("p_cnt", "SELECT k, COUNT(*) AS Seen FROM {src} GROUP BY k", Some(RefreshTypeCode.AggregateGroup)),
      ("p_avg", "SELECT k, AVG(v) AS Mean FROM {src} GROUP BY k", Some(RefreshTypeCode.AggregateGroup)),
      (
        "p_max",
        "SELECT k, MAX(v) AS Top, COUNT(DISTINCT v) AS Kinds FROM {src} GROUP BY k",
        Some(RefreshTypeCode.GroupRecompute)
      )
    )
    val query = "SELECT s.k, s.Total, c.Seen, a.Mean, m.Top FROM {db}.p_sum s JOIN {db}.p_cnt c ON s.k = c.k " +
      "JOIN {db}.p_avg a ON s.k = a.k JOIN {db}.p_max m ON s.k = m.k"
    val (_, expected) = published("fap_join", peers, query, backed = true)
    maintains("fap_join", peers.map(_._1), expected)
  }

  it("maintains a projection over a backed peer with upper-case columns") {
    val upper = ("p_upper", "SELECT id AS ID, k AS K, v AS V FROM {src} WHERE v > 6", None)
    val (_, expected) =
      published("fap_upper", Seq(upper), "SELECT ID AS id, V AS v FROM {db}.p_upper WHERE V > 7", backed = false)
    maintains("fap_upper", Seq("p_upper"), expected)
  }

  // A HAVING or Top-K public view filters or limits its backing table. A projection reads it incrementally once a
  // FULL peer it was created over turns incremental and publishes that wrapper.
  Seq(
    ("HAVING", "SELECT k, COUNT(*) AS n FROM {src} GROUP BY k HAVING COUNT(*) > 1", "k, n"),
    ("Top-K", "SELECT id, k, v FROM {src} ORDER BY v DESC, id LIMIT 3", "id, k, v")
  ).zipWithIndex.foreach { case ((shape, body, columns), i) =>
    it(s"maintains a projection over a peer whose public view applies $shape once its policy turns incremental") {
      val db       = s"fap_wrap$i"
      val internal = lakehouse(db)
      sql(s"CREATE TABLE $db.src (id INT, k STRING, v INT) USING DELTA")
      sql(s"INSERT INTO $db.src VALUES (1,'a',10),(2,'b',20),(3,'a',30),(4,'c',5),(5,'b',7)")
      val text = body.replace("{src}", s"$db.src")
      sql(s"CREATE MATERIALIZED VIEW $db.p_wrap $props REFRESH POLICY FULL AS $text")
      sql(s"CREATE MATERIALIZED VIEW $db.down $props REFRESH POLICY INCREMENTAL AS SELECT $columns FROM $db.p_wrap")
      meta(s"$db.down").refreshType shouldBe RefreshTypeCode.SimpleProjection
      meta(s"$db.down").sourceTables shouldBe Seq(s"$internal.p_wrap")
      sql(s"ALTER MATERIALIZED VIEW $db.p_wrap SET REFRESH POLICY INCREMENTAL").collect()
      meta(s"$db.p_wrap").usesBackingDataTable shouldBe true
      MvProjectionSource.isProjection(spark, s"$db.p_wrap") shouldBe false
      maintains(db, Seq("p_wrap"), s"SELECT $columns FROM ($text)")
    }
  }

  it("binds the peer of its own schema when another schema publishes a peer of the same name") {
    val (_, other) = published("fap_twin_a", Seq(aggregate), "SELECT k, total FROM {db}.p_agg", backed = false)
    sql("INSERT INTO fap_twin_a.src VALUES (8,'a',100)")
    guarded("fap_twin_a.p_agg")
    val (_, expected) =
      published("fap_twin_b", Seq(aggregate), "SELECT k, total FROM {db}.p_agg WHERE total > 5", backed = false)
    maintains("fap_twin_b", Seq("p_agg"), expected)
    guarded("fap_twin_a.down") should not be "refresh_failed"
    assertMvCorrect("fap_twin_a.down", other)
  }

  it("refuses a filtered view or a table put at the peer's name before any write") {
    val db            = "fap_sub"
    val (internal, _) = published(db, Seq(aggregate), "SELECT k, total FROM {db}.p_agg WHERE total > 5", backed = false)
    sql(changes.head.replace("{db}", db))
    guarded(s"$db.p_agg")
    val down   = s"$db.down"
    val before = meta(down)
    // A direct lookup names the schema's internal database, as in a lakehouse (#430).
    val text = spark.sessionState.catalog.getTableMetadata(TableIdentifier("p_agg", Some(internal))).viewText.get
    sql(s"ALTER VIEW $db.p_agg AS SELECT * FROM ($text) WHERE k <> 'a'")
    val filtered = intercept[IllegalArgumentException](guarded(down))
    filtered.getMessage should (include("must be a whole Delta relation or a verified public MV projection") or
      include("Cannot verify the committed CDF source"))
    meta(down) shouldBe before
    val dataDir = mvDataLocation(s"$db.p_agg")
    sql(s"DROP VIEW $db.p_agg")
    spark.sql(s"CREATE TABLE $db.p_agg USING DELTA LOCATION '$dataDir'").collect()
    intercept[RuntimeException](guarded(down))
    meta(down) shouldBe before
  }
}
