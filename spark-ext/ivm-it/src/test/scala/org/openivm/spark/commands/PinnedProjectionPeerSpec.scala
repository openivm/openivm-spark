package org.openivm.spark.commands

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{
  CdfWatermarkCatalog,
  ChangeWatermark,
  FeatureGate,
  MvCatalog,
  MvProjectionSource,
  RefreshProfileCatalog,
  RefreshTypeCode
}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A body that pins one input never binds the others before collection, so a quiet public projection can only be
  * proven from the stored catalog row of its locked upstream.
  */
class PinnedProjectionPeerSpec extends IvmParitySpecBase("pinned-projection-peer") with CdfMode {
  override protected def extraSparkConf: Map[String, String] =
    Map(FeatureGate.ProfileRefreshKey -> "true", FeatureGate.StateSyncAsyncEnabledKey -> "false")

  private val hash                = "0123456789abcdef0123456789abcdef"
  private def meta(mv: String)    = MvCatalog.lookup(spark, TableIdentifier(mv)).get
  private def cursors(mv: String) = CdfWatermarkCatalog.getAll(spark, mv, meta(mv).sourceTables)
  private def receipts            = RefreshProfileCatalog.scanAll(spark).filter(_.stepName == RefreshEvidence.StepName)
  private def state(mv: String)   = (meta(mv), mvDataVersion(mv), cursors(mv), receipts)
  private def lag(mv: String, peer: String, cut: Long) = CdfWatermarkCatalog.put(spark, mv, s"default.$peer", cut - 1L)

  private def create(
      mv: String,
      pinned: Boolean = true,
      alias: String = "total",
      aggregate: String = "SUM(amount)"
  ): String = {
    val peer = s"${mv}_totals"
    val dim  = s"${mv}_dim"
    sql(s"CREATE TABLE $dim (id INT, label STRING) USING DELTA")
    sql(s"INSERT INTO $dim VALUES (1,'first'),(2,'second'),(3,'third')")
    sql(s"CREATE TABLE ${mv}_facts (id INT, amount DECIMAL(10,2)) USING DELTA")
    sql(s"INSERT INTO ${mv}_facts VALUES (1,2.50)")
    sql(s"CREATE MATERIALIZED VIEW $peer AS SELECT id, $aggregate AS $alias FROM ${mv}_facts GROUP BY id")
    sql(s"INSERT INTO ${mv}_facts VALUES (2,5.00)")
    refreshMv(peer)
    MvProjectionSource.isProjection(spark, peer) shouldBe true
    val frozen = if (pinned) "VERSION AS OF 1 " else ""
    val query  = s"SELECT u.id,u.$alias AS total,d.label FROM $peer u JOIN $dim ${frozen}d ON u.id=d.id"
    sql(
      s"CREATE MATERIALIZED VIEW $mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
        s"REFRESH POLICY AUTO AS $query"
    )
    meta(mv).refreshType shouldBe RefreshTypeCode.SimpleProjection
    meta(mv).changeWatermarks shouldBe Map(
      s"default.$dim"  -> ChangeWatermark.DeltaVersion(1L),
      s"default.$peer" -> ChangeWatermark.DeltaVersion(mvDataVersion(peer))
    )
    if (pinned) sql(s"INSERT INTO $dim VALUES (1,'not pinned'),(4,'later')")
    query
  }

  private def maintain(mv: String): Long = {
    val session = spark.newSession()
    session.conf.set("spark.sql.sources.parallelPartitionDiscovery.parallelism", "1")
    val lite = if (spark.version.startsWith("4.")) " LITE" else ""
    val cmd  = s"VACUUM delta.`${mvDataLocation(mv)}`$lite RETAIN 168 HOURS"
    session.sql(s"$cmd DRY RUN").collect() shouldBe empty
    session.sql(cmd).collect()
    val end = mvDataVersion(mv)
    end should be > meta(mv).lastVersion
    end
  }

  private def refresh(mv: String, guarded: Boolean, pinned: Boolean = true): String = {
    val prior  = receipts.map(_.refreshId).toSet
    val suffix = if (guarded) s" EXPECT QUERY HASH '$hash' IF EXISTS" else ""
    val rows   = sql(s"REFRESH MATERIALIZED VIEW $mv$suffix").collect()
    val fresh  = receipts.filterNot(r => prior(r.refreshId))
    fresh should have size 1
    if (guarded) {
      rows.head.getAs[String]("outcome") shouldBe "no_pending_deltas"
      rows.head.getAs[String]("refresh_id") shouldBe fresh.head.refreshId
    }
    val receipt = new ObjectMapper().readTree(fresh.head.detail)
    receipt.get("outcome").asText() shouldBe "no_pending_deltas"
    receipt.get("mv_version").asLong() shouldBe meta(mv).lastVersion
    val steps = RefreshProfileCatalog.scanAll(spark).filter(_.refreshId == fresh.head.refreshId)
    if (pinned) steps.map(_.stepName) should not contain "cdf_resolved_inputs"
    fresh.head.refreshId
  }

  Seq(false, true).foreach { guarded =>
    Seq(false, true).foreach { maintenance =>
      it(s"accepts a generated public peer with a frozen input (guarded=$guarded, maintenance=$maintenance)") {
        val mv       = s"mpp_${guarded}_$maintenance"
        val query    = create(mv)
        val peer     = s"${mv}_totals"
        val cut      = mvDataVersion(peer)
        val before   = meta(mv)
        val expected = cursors(mv)
        val end =
          if (maintenance) maintain(mv)
          else {
            lag(mv, peer, cut)
            before.lastVersion
          }
        val id = refresh(mv, guarded)
        mvDataVersion(mv) shouldBe end
        meta(mv) shouldBe before.copy(lastVersion = end)
        cursors(mv) shouldBe (if (maintenance) expected else expected.updated(s"default.$peer", cut))
        assertMvCorrect(mv, query)
        if (maintenance && guarded) {
          sql(s"INSERT INTO ${mv}_facts VALUES (3,7.50),(4,11.00)")
          refreshMv(peer)
          sql(s"REFRESH MATERIALIZED VIEW $mv EXPECT QUERY HASH '$hash' IF EXISTS")
            .head()
            .getAs[String]("outcome") shouldBe "incremental_executed"
          cursors(mv) shouldBe expected.updated(s"default.$peer", mvDataVersion(peer))
          assertMvCorrect(mv, query)
          val actual   = RefreshEvidence.actual(spark, mv, id)
          val replayed = RefreshEvidence.expected(spark, mv, id)
          actual.exceptAll(replayed).count() shouldBe 0L
          replayed.exceptAll(actual).count() shouldBe 0L
        }
      }
    }
  }

  it("accepts a generated public peer in an unpinned body after maintenance") {
    val mv     = "mpp_unpinned"
    val query  = create(mv, pinned = false)
    val before = meta(mv)
    val end    = maintain(mv)
    refresh(mv, guarded = true, pinned = false)
    mvDataVersion(mv) shouldBe end
    meta(mv) shouldBe before.copy(lastVersion = end)
    assertMvCorrect(mv, query)
  }

  it("accepts a generated public peer whose public column name is reserved") {
    val mv     = "mpp_reserved"
    val query  = create(mv, alias = "openivm_total")
    val before = meta(mv)
    val end    = maintain(mv)
    refresh(mv, guarded = true)
    mvDataVersion(mv) shouldBe end
    meta(mv) shouldBe before.copy(lastVersion = end)
    assertMvCorrect(mv, query)
  }

  it("accepts a generated public peer that casts its backing column") {
    val mv    = "mpp_cast"
    val peer  = s"${mv}_totals"
    val query = create(mv, aggregate = "AVG(amount)")
    spark.table(s"${peer}__ivm_data").schema("total").dataType should not be spark.table(peer).schema("total").dataType
    val before = meta(mv)
    val end    = maintain(mv)
    refresh(mv, guarded = true)
    mvDataVersion(mv) shouldBe end
    meta(mv) shouldBe before.copy(lastVersion = end)
    assertMvCorrect(mv, query)
  }

  it("rejects a filtered substitute that exists before an unpinned refresh") {
    val mv   = "mpp_unpinned_filter"
    val peer = s"${mv}_totals"
    create(mv, pinned = false)
    sql(s"ALTER VIEW $peer AS SELECT id, total FROM ${peer}__ivm_data WHERE id = 1")
    maintain(mv)
    val before  = state(mv)
    val failure = intercept[IllegalArgumentException](refresh(mv, guarded = true, pinned = false))
    failure.getMessage should include(s"Cannot verify the committed CDF source default.$peer")
    state(mv) shouldBe before
  }

  // The substitute exists before the first refresh and still marks itself as a projection.
  Seq("filter", "expression", "mapping", "dropped", "nested", "layered", "unmarked", "table").foreach { change =>
    it(s"rejects a $change substitute over the backing log before and after a retry") {
      val mv      = s"mpp_$change"
      val peer    = s"${mv}_totals"
      val backing = s"${peer}__ivm_data"
      create(mv)
      val cut     = mvDataVersion(peer)
      val total   = spark.table(peer).schema("total").dataType.sql
      val dataDir = mvDataLocation(peer)
      change match {
        case "filter"     => sql(s"ALTER VIEW $peer AS SELECT id, total FROM $backing WHERE id = 1")
        case "expression" => sql(s"ALTER VIEW $peer AS SELECT id, CAST(total + 1 AS $total) AS total FROM $backing")
        case "mapping"    => sql(s"ALTER VIEW $peer AS SELECT id, CAST(id AS $total) AS total FROM $backing")
        case "dropped"    => sql(s"ALTER VIEW $peer AS SELECT id FROM $backing")
        case "nested" =>
          sql(s"ALTER VIEW $peer AS SELECT id, CAST(CAST(total AS INT) AS $total) AS total FROM $backing")
        case "layered" =>
          sql(
            s"ALTER VIEW $peer AS SELECT id, CAST(narrowed AS $total) AS total " +
              s"FROM (SELECT id, CAST(total AS INT) AS narrowed FROM $backing)"
          )
        case "unmarked" =>
          sql(s"ALTER VIEW $peer UNSET TBLPROPERTIES ('${MvProjectionSource.CatalogProperty}')")
        case "table" =>
          sql(s"DROP VIEW $peer")
          spark.sql(s"CREATE TABLE $peer USING DELTA LOCATION '$dataDir'").collect()
      }
      def rejected(guarded: Boolean): Unit = {
        val before = state(mv)
        Seq(1, 2).foreach { _ =>
          val failure = intercept[IllegalArgumentException](refresh(mv, guarded))
          failure.getMessage should include(s"Cannot verify the committed CDF source default.$peer")
          state(mv) shouldBe before
        }
      }
      lag(mv, peer, cut)
      rejected(guarded = false)
      maintain(mv)
      rejected(guarded = true)
    }
  }
}
