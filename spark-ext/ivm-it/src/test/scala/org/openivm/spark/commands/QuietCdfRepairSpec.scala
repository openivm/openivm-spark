package org.openivm.spark.commands

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.spark.sql.{AnalysisException, Row}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{CdfWatermarkCatalog, FeatureGate, MvCatalog, MvProjectionSource, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class QuietCdfRepairSpec extends IvmParitySpecBase("quiet-cdf-repair") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey               -> "true",
    FeatureGate.StateSyncAsyncEnabledKey        -> "false",
    FeatureGate.NoopFastExitEnabledKey          -> "true",
    FeatureGate.RuntimeEmptyDeltaSkipEnabledKey -> "true"
  )

  private val hash                = "0123456789abcdef0123456789abcdef"
  private def meta(mv: String)    = MvCatalog.lookup(spark, TableIdentifier(mv)).get
  private def cursors(mv: String) = CdfWatermarkCatalog.getAll(spark, mv, meta(mv).sourceTables)
  private def guarded(mv: String) =
    sql(s"REFRESH MATERIALIZED VIEW $mv EXPECT QUERY HASH '$hash' IF EXISTS").head()

  private def peerPath(mv: String) = new java.io.File(warehouseDir, s"${mv}_external").toURI.toString

  private def create(mv: String, nested: Boolean = false, externalPeer: Boolean = false): String = {
    Seq("a", "b").foreach { suffix =>
      val location = if (externalPeer && suffix == "b") s" LOCATION '${peerPath(mv)}'" else ""
      sql(s"CREATE TABLE ${mv}_$suffix (id INT) USING DELTA$location")
      sql(s"INSERT INTO ${mv}_$suffix VALUES (1),(2),(3)")
    }
    if (nested) {
      // An array prevents the early scalar net-zero probe, leaving the registered feed to check for rows.
      sql(s"CREATE TABLE ${mv}_c (id INT, xs ARRAY<INT>) USING DELTA")
      sql(s"INSERT INTO ${mv}_c VALUES (1,array(1)),(3,array(3))")
    } else {
      sql(s"CREATE TABLE ${mv}_c (id INT) USING DELTA")
      sql(s"INSERT INTO ${mv}_c VALUES (1),(3)")
    }
    val query = s"SELECT c.id FROM ${mv}_c c JOIN ${mv}_a a ON c.id=a.id JOIN ${mv}_b b ON c.id=b.id"
    sql(
      s"CREATE MATERIALIZED VIEW $mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
        s"REFRESH POLICY AUTO AS $query"
    )
    query
  }

  private def prepare(mv: String, nested: Boolean = false, verified: Boolean = false): String = {
    val query = create(mv, nested)
    // Retention is read-neutral, so the unverified peer sets another Delta property.
    val property = if (verified) "'test.note'='ok'" else "'delta.randomizeFilePrefixes'='false'"
    sql(s"ALTER TABLE ${mv}_b SET TBLPROPERTIES ($property)")
    CdfWatermarkCatalog.putAll(spark, mv, Map(s"default.${mv}_a" -> 0L, s"default.${mv}_b" -> 2L))
    query
  }

  private def cancellingPeer(mv: String): String = {
    val query = create(mv, externalPeer = true)
    sql(s"INSERT INTO ${mv}_b VALUES (9)")
    sql(s"DELETE FROM ${mv}_b WHERE id=9")
    CdfWatermarkCatalog.putAll(spark, mv, Map(s"default.${mv}_a" -> 0L, s"default.${mv}_b" -> 3L))
    query
  }

  private def assertReceipt(mv: String, outcome: String, before: Long, result: Row): Unit = {
    result.getAs[String]("outcome") shouldBe outcome
    val receipt = new ObjectMapper().readTree(RefreshEvidence.evidence(spark, mv, result.getAs[String]("refresh_id")))
    receipt.get("outcome").asText() shouldBe outcome
    val end = mvDataVersion(mv)
    receipt.get("mv_version").asLong() shouldBe end
    if (outcome.endsWith("_executed")) end should be > before else end shouldBe before
  }

  private def checkReceipt(outcome: String): Unit = {
    val mv     = s"qcr_$outcome"
    val query  = prepare(mv, nested = outcome == "runtime_empty_delta_skip")
    val before = mvDataVersion(mv)
    outcome match {
      case "noop_fast_exit" | "runtime_empty_delta_skip" =>
        sql(s"ALTER TABLE ${mv}_c SET TBLPROPERTIES ('test.note'='ok')")
      case "cdf_net_zero_skip" =>
        sql(s"INSERT INTO ${mv}_c VALUES (2)")
        sql(s"DELETE FROM ${mv}_c WHERE id=2")
      case "incremental_executed"  => sql(s"INSERT INTO ${mv}_c VALUES (2)")
      case "full_refresh_executed" => sql(s"INSERT OVERWRITE TABLE ${mv}_c VALUES (2)")
    }
    assertReceipt(mv, outcome, before, guarded(mv))
    val active = if (outcome == "cdf_net_zero_skip") 3L else 2L
    cursors(mv) shouldBe Map(s"default.${mv}_a" -> 0L, s"default.${mv}_b" -> 2L, s"default.${mv}_c" -> active)
    assertMvCorrect(mv, query)
  }

  Seq("noop_fast_exit", "cdf_net_zero_skip", "incremental_executed", "full_refresh_executed").foreach { outcome =>
    it(s"keeps the $outcome receipt without repairing a lagging cursor across an unverified peer change") {
      checkReceipt(outcome)
    }
  }

  it("keeps the runtime_empty_delta_skip receipt when the registered feed is empty") {
    restartSpark(extraSparkConf.updated(FeatureGate.NoopFastExitEnabledKey, "false"))
    try checkReceipt("runtime_empty_delta_skip")
    finally restartSpark(extraSparkConf)
  }

  it("still repairs the lagging cursor when the peer change is proven harmless") {
    val mv    = "qcr_proven"
    val query = prepare(mv, verified = true)
    sql(s"INSERT INTO ${mv}_c VALUES (2)")
    guarded(mv).getAs[String]("outcome") shouldBe "incremental_executed"
    cursors(mv)(s"default.${mv}_a") shouldBe 1L
    assertMvCorrect(mv, query)
  }

  Seq("column", "view").foreach { change =>
    it(s"keeps the append receipt if a $change change invalidates a quiet peer's bounded feed") {
      val mv     = s"qcr_binding_$change"
      val query  = cancellingPeer(mv)
      val before = mvDataVersion(mv)
      sql(s"INSERT INTO ${mv}_c VALUES (2)")
      val result = CommandConcurrencyInjection.withBeforeRefreshFinalize {
        if (change == "column") sql(s"ALTER TABLE ${mv}_b ADD COLUMNS (extra INT)")
        else {
          sql(s"DROP TABLE ${mv}_b")
          sql(s"CREATE VIEW ${mv}_b AS SELECT id, 1 AS extra FROM delta.`${peerPath(mv)}`")
        }
      }(guarded(mv))
      assertReceipt(mv, "incremental_executed", before, result)
      cursors(mv) shouldBe Map(s"default.${mv}_a" -> 0L, s"default.${mv}_b" -> 3L, s"default.${mv}_c" -> 2L)
      assertMvCorrect(mv, query)
    }
  }

  private def maintain(mv: String): Unit = {
    val maintenance = spark.newSession()
    maintenance.conf.set("spark.sql.sources.parallelPartitionDiscovery.parallelism", "1")
    val lite = if (spark.version.startsWith("4.")) " LITE" else ""
    val cmd  = s"VACUUM delta.`${mvDataLocation(mv)}`$lite RETAIN 168 HOURS"
    maintenance.sql(s"$cmd DRY RUN").collect() shouldBe empty
    maintenance.sql(cmd).collect()
    mvDataVersion(mv) should be > meta(mv).lastVersion
  }

  // The captured-input binding refuses a substituted source before the quiet-peer proof runs.
  private def unbound(peer: String): String =
    s"CDF source 'default.$peer' must be a whole Delta relation or a verified public MV projection"

  private def state(mv: String) = (
    meta(mv),
    mvDataVersion(mv),
    cursors(mv),
    RefreshProfileCatalog.scanAll(spark).filter(_.stepName == RefreshEvidence.StepName)
  )

  private def ambiguousPeer(mv: String): Unit = {
    val path = s"delta.`${peerPath(mv)}`"
    sql(s"DROP TABLE ${mv}_b")
    sql(s"CREATE VIEW ${mv}_b AS SELECT id, extra FROM $path CROSS JOIN (SELECT 1 AS extra) x")
    sql(s"ALTER TABLE $path ADD COLUMNS (extra INT)")
    val failure = intercept[AnalysisException](spark.table(s"${mv}_b").queryExecution.analyzed)
    SparkCommandCompat.errorCondition(failure) shouldBe Some("AMBIGUOUS_REFERENCE")
  }

  private def uncastablePeer(mv: String): Unit = {
    sql(s"DROP TABLE ${mv}_b")
    sql(s"CREATE TABLE ${mv}_h (xs ARRAY<INT>) USING DELTA")
    sql(s"CREATE VIEW ${mv}_b AS SELECT xs[0] AS id FROM ${mv}_h")
    sql(s"DROP TABLE ${mv}_h")
    sql(s"CREATE TABLE ${mv}_h (xs INT) USING DELTA")
    intercept[AnalysisException](spark.table(s"${mv}_b").queryExecution.analyzed)
  }

  Seq[(String, String => Unit)]("ambiguous" -> ambiguousPeer, "uncastable" -> uncastablePeer).foreach {
    case (shape, replace) =>
      it(s"refuses a skip receipt before any write when a replacement view is $shape") {
        val mv = s"qcr_$shape"
        cancellingPeer(mv)
        sql(s"ALTER TABLE ${mv}_c SET TBLPROPERTIES ('note'='ok')")
        val before = state(mv)
        val failure = intercept[IllegalArgumentException] {
          CommandConcurrencyInjection.withBeforeRefreshFinalize(replace(mv))(guarded(mv))
        }
        failure.getMessage should include(unbound(s"${mv}_b"))
        state(mv) shouldBe before
        assertMvCorrect(mv, "SELECT 1 AS id UNION ALL SELECT 3 AS id")
      }

      it(s"refuses to promote maintenance across a $shape replacement view") {
        val mv = s"qcr_${shape}_maintenance"
        cancellingPeer(mv)
        maintain(mv)
        val before = state(mv)
        val failure = intercept[IllegalArgumentException] {
          CommandConcurrencyInjection.withBeforeRefreshFinalize(replace(mv))(guarded(mv))
        }
        failure.getMessage should (include(s"Cannot verify the committed CDF source default.${mv}_b") or
          include(unbound(s"${mv}_b")))
        state(mv) shouldBe before
      }
  }

  private def peerOverMv(mv: String, generated: Boolean): String = {
    val dim = s"${mv}_dim"
    sql(s"CREATE TABLE $dim (id INT) USING DELTA")
    sql(s"INSERT INTO $dim VALUES (1),(2),(3)")
    sql(s"CREATE TABLE ${mv}_facts (id INT, amount DECIMAL(10,2)) USING DELTA")
    sql(s"INSERT INTO ${mv}_facts VALUES (1,2.50),(2,5.00)")
    val body = if (generated) "SELECT id, SUM(amount) AS total FROM" else "SELECT id, amount FROM"
    val tail = if (generated) " GROUP BY id" else ""
    sql(s"CREATE MATERIALIZED VIEW ${mv}_p AS $body ${mv}_facts$tail")
    MvProjectionSource.isProjection(spark, s"${mv}_p") shouldBe generated
    val query = s"SELECT d.id FROM $dim d JOIN ${mv}_p p ON d.id=p.id"
    sql(
      s"CREATE MATERIALIZED VIEW $mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
        s"REFRESH POLICY AUTO AS $query"
    )
    query
  }

  private def unanalyzablePeerView(mv: String, generated: Boolean): Unit = {
    val peer = s"${mv}_p"
    sql(s"CREATE TABLE ${mv}_h (xs ARRAY<INT>) USING DELTA")
    if (generated) sql(s"ALTER VIEW $peer AS SELECT xs[0] AS id, 1 AS total FROM ${mv}_h")
    else {
      sql(s"DROP TABLE $peer")
      sql(s"CREATE VIEW $peer AS SELECT xs[0] AS id, 1 AS amount FROM ${mv}_h")
    }
    sql(s"DROP TABLE ${mv}_h")
    sql(s"CREATE TABLE ${mv}_h (xs INT) USING DELTA")
    intercept[AnalysisException](spark.table(peer).queryExecution.analyzed)
  }

  // The bare registration key is the one a name lookup expands the peer's view for.
  Seq(true, false).foreach { generated =>
    val shape = if (generated) "generated" else "direct"

    it(s"refuses a skip receipt before any write when a locked $shape peer view stops analyzing") {
      val mv   = s"qcr_lookup_$shape"
      val peer = s"${mv}_p"
      peerOverMv(mv, generated)
      val cut = mvDataVersion(peer)
      CdfWatermarkCatalog.put(spark, mv, s"default.$peer", cut - 1L)
      sql(s"ALTER TABLE ${mv}_dim SET TBLPROPERTIES ('note'='ok')")
      val before = state(mv)
      val failure = intercept[IllegalArgumentException] {
        CommandConcurrencyInjection.withBeforeRefreshFinalize(unanalyzablePeerView(mv, generated))(guarded(mv))
      }
      failure.getMessage should include(unbound(peer))
      state(mv) shouldBe before
      cursors(mv) shouldBe Map(s"default.$peer" -> (cut - 1L))
    }

    it(s"refuses to promote maintenance when a locked $shape peer view stops analyzing") {
      val mv   = s"qcr_lookup_${shape}_maintenance"
      val peer = s"${mv}_p"
      peerOverMv(mv, generated)
      maintain(mv)
      val before = state(mv)
      val failure = intercept[IllegalArgumentException] {
        CommandConcurrencyInjection.withBeforeRefreshFinalize(unanalyzablePeerView(mv, generated))(guarded(mv))
      }
      failure.getMessage should (include(s"Cannot verify the committed CDF source default.$peer") or
        include(unbound(peer)))
      state(mv) shouldBe before
    }
  }

  it("rejects the same unverified peer before promoting a maintained target or repairing any cursor") {
    val mv = "qcr_maintenance"
    prepare(mv)
    maintain(mv)
    val before = state(mv)
    intercept[IllegalArgumentException](guarded(mv)).getMessage should include("Unverified Delta metadata")
    state(mv) shouldBe before
  }

  it("rejects a same-schema view over the original log but leaves a compatible later append pending") {
    val mv    = "qcr_rebound"
    val query = cancellingPeer(mv)
    maintain(mv)
    val before = state(mv)
    val failure = intercept[IllegalArgumentException] {
      CommandConcurrencyInjection.withBeforeRefreshFinalize {
        sql(s"DROP TABLE ${mv}_b")
        sql(s"CREATE VIEW ${mv}_b AS SELECT id FROM delta.`${peerPath(mv)}` WHERE id > 0")
      }(guarded(mv))
    }
    failure.getMessage should (include("Cannot verify the committed CDF source") or include(unbound(s"${mv}_b")))
    state(mv) shouldBe before

    sql(s"DROP VIEW ${mv}_b")
    spark.sql(s"CREATE TABLE ${mv}_b USING DELTA LOCATION '${peerPath(mv)}'").collect()
    val result = CommandConcurrencyInjection.withBeforeRefreshFinalize {
      sql(s"INSERT INTO ${mv}_b VALUES (1)")
    }(guarded(mv))
    assertReceipt(mv, "no_pending_deltas", before._2, result)
    cursors(mv) shouldBe Map(s"default.${mv}_a" -> 1L, s"default.${mv}_b" -> 3L)
    assertMvCorrect(mv, "SELECT 1 AS id UNION ALL SELECT 3 AS id")
    guarded(mv).getAs[String]("outcome") shouldBe "incremental_executed"
    cursors(mv)(s"default.${mv}_b") shouldBe 4L
    assertMvCorrect(mv, query)
  }
}
