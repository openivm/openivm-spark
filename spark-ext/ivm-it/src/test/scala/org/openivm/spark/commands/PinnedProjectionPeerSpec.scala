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
  * proven from the stored catalog row of its locked upstream. A peer that the proof cannot cover leaves the
  * ordinary no-op.
  */
class PinnedProjectionPeerSpec extends IvmParitySpecBase("pinned-projection-peer") with CdfMode {
  override protected def extraSparkConf: Map[String, String] =
    Map(FeatureGate.ProfileRefreshKey -> "true", FeatureGate.StateSyncAsyncEnabledKey -> "false")

  private val hash                = "0123456789abcdef0123456789abcdef"
  private def meta(mv: String)    = MvCatalog.lookup(spark, TableIdentifier(mv)).get
  private def cursors(mv: String) = CdfWatermarkCatalog.getAll(spark, mv, meta(mv).sourceTables)
  private def receipts            = RefreshProfileCatalog.scanAll(spark).filter(_.stepName == RefreshEvidence.StepName)
  private def state(mv: String)   = (meta(mv), mvDataVersion(mv), cursors(mv), receipts)
  private def lag(mv: String, peer: String, cut: Long, db: String = "default") =
    CdfWatermarkCatalog.put(spark, mv, s"$db.$peer", cut - 1L)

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
        meta(mv) shouldBe before.copy(
          lastVersion = end,
          properties = before.properties ++ SourceHistory.recordTarget(spark, before, end)
        )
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
    meta(mv) shouldBe before.copy(
      lastVersion = end,
      properties = before.properties ++ SourceHistory.recordTarget(spark, before, end)
    )
    assertMvCorrect(mv, query)
  }

  it("accepts a generated public peer whose public column name is reserved") {
    val mv     = "mpp_reserved"
    val query  = create(mv, alias = "openivm_total")
    val before = meta(mv)
    val end    = maintain(mv)
    refresh(mv, guarded = true)
    mvDataVersion(mv) shouldBe end
    meta(mv) shouldBe before.copy(
      lastVersion = end,
      properties = before.properties ++ SourceHistory.recordTarget(spark, before, end)
    )
    assertMvCorrect(mv, query)
  }

  it("accepts a generated public peer that casts its backing column") {
    val mv   = "mpp_cast"
    val peer = s"${mv}_totals"
    // A FILTERed AVG of a DECIMAL keeps OpenIVM's DOUBLE derivation, so the public peer casts its stored DOUBLE.
    val query = create(mv, aggregate = "AVG(amount) FILTER (WHERE amount > 0)")
    spark.table(s"${peer}__ivm_data").schema("total").dataType should not be spark.table(peer).schema("total").dataType
    val before = meta(mv)
    val end    = maintain(mv)
    refresh(mv, guarded = true)
    mvDataVersion(mv) shouldBe end
    meta(mv) shouldBe before.copy(
      lastVersion = end,
      properties = before.properties ++ SourceHistory.recordTarget(spark, before, end)
    )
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
    failure.getMessage should (include(s"Cannot verify the committed CDF source default.$peer") or include(
      unbound(peer)
    ))
    state(mv) shouldBe before
  }

  // The captured-input binding refuses a substituted source before the quiet-peer proof runs.
  private def unbound(peer: String, db: String = "default"): String =
    s"CDF source '$db.$peer' must be a whole Delta relation or a verified public MV projection"

  private def refuses(mv: String, peer: String, guarded: Boolean, db: String = "default"): Unit = {
    val before = state(mv)
    Seq(1, 2).foreach { _ =>
      val failure = intercept[IllegalArgumentException](refresh(mv, guarded))
      failure.getMessage should (include(s"Cannot verify the committed CDF source $db.$peer") or include(
        unbound(peer, db)
      ))
      state(mv) shouldBe before
    }
  }

  private def refusesAfterLagAndMaintenance(mv: String, peer: String, cut: Long, db: String = "default"): Unit = {
    lag(mv, peer, cut, db)
    refuses(mv, peer, guarded = false, db)
    maintain(mv)
    refuses(mv, peer, guarded = true, db)
  }

  // A peer the proof cannot cover completes the ordinary no-op: no promotion and no cursor repair.
  private def staysOrdinary(mv: String, peer: String, cut: Long, db: String = "default"): Unit = {
    val before = state(mv)
    maintain(mv)
    lag(mv, peer, cut, db)
    Seq(false, true).foreach { guarded =>
      refresh(mv, guarded, pinned = false)
      meta(mv) shouldBe before._1
      cursors(mv) shouldBe before._3 + (s"$db.$peer" -> (cut - 1L))
    }
  }

  // The substitute exists before the first refresh and still marks itself as a projection.
  Seq("filter", "expression", "mapping", "dropped", "nested", "layered", "unmarked", "table", "pinned")
    .foreach { change =>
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
          case "pinned" =>
            sql(s"ALTER VIEW $peer AS SELECT id, total FROM $backing VERSION AS OF 0")
        }
        refusesAfterLagAndMaintenance(mv, peer, cut)
      }
    }

  it("rejects a public alias that differs in case under case-sensitive resolution") {
    val mv   = "mpp_alias_case"
    val peer = s"${mv}_totals"
    create(mv)
    val cut = mvDataVersion(peer)
    sql(s"ALTER VIEW $peer AS SELECT id, total AS TOTAL FROM ${peer}__ivm_data")
    spark.conf.set("spark.sql.caseSensitive", "true")
    try refusesAfterLagAndMaintenance(mv, peer, cut)
    finally spark.conf.set("spark.sql.caseSensitive", "false")
  }

  private def inDatabase[A](db: String)(body: => A): A = {
    spark.catalog.setCurrentDatabase(db)
    try body
    finally spark.catalog.setCurrentDatabase("default")
  }

  private def consumer(mv: String, source: String, columns: String = "id"): String = {
    val query = s"SELECT $columns FROM $source"
    sql(
      s"CREATE MATERIALIZED VIEW $mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
        s"REFRESH POLICY AUTO AS $query"
    )
    query
  }

  // CREATE read `facts` in `src` while the view it published lives in `pub`.
  private def createAcrossDatabases(mv: String): (String, String) = {
    val (src, pub) = (s"${mv}_src", s"${mv}_pub")
    Seq(src, pub).foreach(db => sql(s"CREATE DATABASE IF NOT EXISTS $db"))
    sql(s"CREATE TABLE $src.facts (id BIGINT) USING DELTA")
    sql(s"INSERT INTO $src.facts VALUES (16777217)")
    inDatabase(src)(sql(s"CREATE MATERIALIZED VIEW $pub.u REFRESH POLICY FULL AS SELECT id FROM facts"))
    sql(s"INSERT INTO $src.facts VALUES (16777219)")
    inDatabase(src)(refreshMv(s"$pub.u"))
    MvProjectionSource.isProjection(spark, s"$pub.u") shouldBe true
    (src, pub)
  }

  it("accepts a generated public peer whose query CREATE resolved in another database") {
    val mv       = "mpp_across"
    val (_, pub) = createAcrossDatabases(mv)
    val query    = consumer(mv, s"$pub.u")
    val before   = meta(mv)
    val end      = maintain(mv)
    refresh(mv, guarded = true, pinned = false)
    meta(mv) shouldBe before.copy(
      lastVersion = end,
      properties = before.properties ++ SourceHistory.recordTarget(spark, before, end)
    )
    assertMvCorrect(mv, query)
  }

  // `pub.facts` is a persistent view that CREATE did not read, over the table it did read.
  private def redirected(mv: String): (String, Long) = {
    val (src, pub) = createAcrossDatabases(mv)
    consumer(mv, s"$pub.u")
    sql(s"CREATE VIEW $pub.facts AS SELECT CAST(id AS FLOAT) AS id FROM $src.facts")
    (pub, mvDataVersion(s"$pub.u"))
  }

  it("keeps the ordinary no-op when a persistent view could stand in for the source CREATE read") {
    val (pub, cut) = redirected("mpp_redirect")
    staysOrdinary("mpp_redirect", "u", cut, pub)
  }

  it("does not certify a lossy cast that a persistent view of the source's name would justify") {
    val (pub, cut) = redirected("mpp_redirect_cast")
    sql(s"ALTER VIEW $pub.u AS SELECT CAST(id AS FLOAT) AS id FROM $pub.u__ivm_data")
    staysOrdinary("mpp_redirect_cast", "u", cut, pub)
  }

  it("does not certify a lossy cast after a source was recreated with other types") {
    val mv         = "mpp_recreated"
    val (src, pub) = createAcrossDatabases(mv)
    consumer(mv, s"$pub.u")
    val cut = mvDataVersion(s"$pub.u")
    sql(s"DROP TABLE $src.facts")
    sql(s"CREATE TABLE $src.facts (id FLOAT) USING DELTA")
    sql(s"ALTER VIEW $pub.u AS SELECT CAST(id AS FLOAT) AS id FROM $pub.u__ivm_data")
    staysOrdinary(mv, "u", cut, pub)
  }

  // CREATE stored the key without a database, so only the recorded backing identity ties `prod.<peer>` to it.
  private def bareUpstream(mv: String): (String, String) = {
    val (prod, peer) = (s"${mv}_prod", s"${mv}_u")
    sql(s"CREATE DATABASE IF NOT EXISTS $prod")
    sql(s"CREATE TABLE $prod.facts (id INT) USING DELTA")
    sql(s"INSERT INTO $prod.facts VALUES (1),(2)")
    inDatabase(prod)(sql(s"CREATE MATERIALIZED VIEW $peer REFRESH POLICY FULL AS SELECT id FROM facts"))
    sql(s"INSERT INTO $prod.facts VALUES (3)")
    inDatabase(prod)(refreshMv(peer))
    MvProjectionSource.isProjection(spark, s"$prod.$peer") shouldBe true
    (prod, peer)
  }

  private def bareConsumer(mv: String): (String, String, Long) = {
    val (prod, peer) = bareUpstream(mv)
    consumer(mv, s"$prod.$peer")
    (prod, peer, mvDataVersion(s"$prod.$peer"))
  }

  it("keeps the ordinary no-op for a peer whose stored key carries no database") {
    val mv                = "mpp_bare"
    val (prod, peer, cut) = bareConsumer(mv)
    staysOrdinary(mv, peer, cut, prod)
  }

  it("rejects a table over the backing log of a peer whose stored key carries no database") {
    val mv                = "mpp_bare_table"
    val (prod, peer, cut) = bareConsumer(mv)
    val dataDir           = mvDataLocation(s"$prod.$peer")
    sql(s"DROP VIEW $prod.$peer")
    spark.sql(s"CREATE TABLE $prod.$peer USING DELTA LOCATION '$dataDir'").collect()
    refusesAfterLagAndMaintenance(mv, peer, cut, prod)
  }

  Seq("table", "view").foreach { decoy =>
    it(s"rejects a lossy cast when a $decoy of the same name could stand in for the source CREATE read") {
      val mv       = s"mpp_decoy_$decoy"
      val (_, pub) = createAcrossDatabases(mv)
      consumer(mv, s"$pub.u")
      val cut = mvDataVersion(s"$pub.u")
      decoy match {
        case "table" => sql(s"CREATE TABLE $pub.facts (id FLOAT) USING DELTA")
        case _       => sql(s"CREATE TEMPORARY VIEW facts AS SELECT CAST(1 AS FLOAT) AS id")
      }
      try {
        // Under the decoy's FLOAT the cast looks like the one CREATE generates.
        sql(s"ALTER VIEW $pub.u AS SELECT CAST(id AS FLOAT) AS id FROM $pub.u__ivm_data")
        refusesAfterLagAndMaintenance(mv, "u", cut, pub)
      } finally sql("DROP VIEW IF EXISTS facts")
    }

    it(s"keeps a STRICT view at CREATE IF NOT EXISTS when a $decoy of the same name justifies a lossy cast") {
      val mv       = s"mpp_cine_$decoy"
      val (_, pub) = createAcrossDatabases(mv)
      val restate =
        s"CREATE MATERIALIZED VIEW IF NOT EXISTS $mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'=" +
          s"'$hash') REFRESH POLICY INCREMENTAL STRICT AS SELECT id FROM $pub.u"
      sql(restate)
      def committed = (mvDataVersion(mv), spark.table(mv).schema, spark.table(mv).collect().toSet)
      val before    = committed
      decoy match {
        case "table" => sql(s"CREATE TABLE $pub.facts (id FLOAT) USING DELTA")
        case _       => sql(s"CREATE TEMPORARY VIEW facts AS SELECT CAST(1 AS FLOAT) AS id")
      }
      try {
        sql(s"ALTER VIEW $pub.u AS SELECT CAST(id AS FLOAT) AS id FROM $pub.u__ivm_data")
        // dbt restates the view on every run; a rebuild would read the lossy cast instead of the view's source.
        sql(restate)
        committed shouldBe before
      } finally sql("DROP VIEW IF EXISTS facts")
    }
  }

  it("accepts a generated public peer whose nested nullability Delta does not keep") {
    val mv    = "mpp_nullable"
    val peer  = s"${mv}_peer"
    val query = s"SELECT id FROM $peer"
    sql(s"CREATE TABLE ${mv}_facts (id INT) USING DELTA")
    sql(s"INSERT INTO ${mv}_facts VALUES (1),(2)")
    sql(s"CREATE MATERIALIZED VIEW $peer REFRESH POLICY FULL AS SELECT id, array(1) AS xs FROM ${mv}_facts")
    sql(
      s"CREATE MATERIALIZED VIEW $mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
        s"REFRESH POLICY AUTO AS $query"
    )
    MvProjectionSource.isProjection(spark, peer) shouldBe true
    val before = meta(mv)
    val end    = maintain(mv)
    refresh(mv, guarded = true, pinned = false)
    meta(mv) shouldBe before.copy(
      lastVersion = end,
      properties = before.properties ++ SourceHistory.recordTarget(spark, before, end)
    )
    assertMvCorrect(mv, query)
  }

  it("accepts a generated public peer whose query resolves its sources in the peer's own database") {
    val mv       = "mpp_database"
    val peer     = s"${mv}_totals"
    val producer = "mpp_producer"
    val query    = s"SELECT u.id, u.total, d.label FROM $producer.$peer u JOIN ${mv}_dim d ON u.id=d.id"
    sql(s"CREATE DATABASE IF NOT EXISTS $producer")
    sql(s"CREATE TABLE $producer.${mv}_facts (id INT, amount DECIMAL(10,2)) USING DELTA")
    sql(s"INSERT INTO $producer.${mv}_facts VALUES (1,2.50),(2,5.00)")
    spark.catalog.setCurrentDatabase(producer)
    try
      sql(s"CREATE MATERIALIZED VIEW $producer.$peer AS SELECT id, SUM(amount) AS total FROM ${mv}_facts GROUP BY id")
    finally spark.catalog.setCurrentDatabase("default")
    sql(s"CREATE TABLE ${mv}_dim (id INT, label STRING) USING DELTA")
    sql(s"INSERT INTO ${mv}_dim VALUES (1,'first'),(2,'second')")
    sql(
      s"CREATE MATERIALIZED VIEW $mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
        s"REFRESH POLICY AUTO AS $query"
    )
    MvProjectionSource.isProjection(spark, s"$producer.$peer") shouldBe true
    val before = meta(mv)
    val end    = maintain(mv)
    refresh(mv, guarded = true, pinned = false)
    meta(mv) shouldBe before.copy(
      lastVersion = end,
      properties = before.properties ++ SourceHistory.recordTarget(spark, before, end)
    )
    assertMvCorrect(mv, query)
  }

  it("completes the ordinary no-op when a peer's public view applies HAVING") {
    val mv    = "mpp_having"
    val peer  = s"${mv}_totals"
    val query = s"SELECT k, n FROM $peer"
    sql(s"CREATE TABLE ${mv}_facts (k INT, v INT) USING DELTA")
    sql(s"INSERT INTO ${mv}_facts VALUES (1,4),(1,9),(2,3),(3,20),(3,1)")
    sql(
      s"CREATE MATERIALIZED VIEW $peer REFRESH POLICY FULL AS " +
        s"SELECT k, COUNT(*) AS n FROM ${mv}_facts GROUP BY k HAVING COUNT(*) > 1"
    )
    sql(
      s"CREATE MATERIALIZED VIEW $mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
        s"REFRESH POLICY AUTO AS $query"
    )
    sql(s"ALTER MATERIALIZED VIEW $peer SET REFRESH POLICY INCREMENTAL")
    sql(s"REFRESH MATERIALIZED VIEW $mv").collect()
    MvProjectionSource.isProjection(spark, peer) shouldBe false
    assertMvCorrect(mv, query)
    val cut = meta(mv).changeWatermarks(s"default.$peer") match {
      case ChangeWatermark.DeltaVersion(version) => version
      case other                                 => fail(s"Unexpected cursor $other")
    }
    val before = state(mv)
    maintain(mv)
    lag(mv, peer, cut)
    Seq(false, true).foreach { guarded =>
      refresh(mv, guarded, pinned = false)
      meta(mv) shouldBe before._1
      cursors(mv) shouldBe before._3 + (s"default.$peer" -> (cut - 1L))
    }
    assertMvCorrect(mv, query)
  }
}
