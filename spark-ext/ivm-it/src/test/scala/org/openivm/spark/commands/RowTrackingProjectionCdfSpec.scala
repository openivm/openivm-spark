package org.openivm.spark.commands

import org.apache.spark.sql.delta.{DeltaLog, RowId}
import org.apache.spark.sql.delta.actions.{CommitInfo, DomainMetadata, SetTransaction}
import org.openivm.spark.common.{CdfWatermarkCatalog, FeatureGate, MvCatalog, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

abstract class RowTrackingProjectionCdfSpec(net: Boolean)
    extends IvmParitySpecBase(s"row-tracking-projection-$net")
    with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    AppendOnlyProjection.EnabledKey        -> net.toString,
    "spark.databricks.delta.stats.collect" -> "true",
    FeatureGate.ProfileRefreshKey          -> "true",
    FeatureGate.StrictRepairEnabledKey     -> "false"
  )

  protected def compact(view: String): Unit = {
    val log   = DeltaLog.forTable(spark, mvDataLocation(view))
    val start = log.update()
    spark.newSession().sql(s"OPTIMIZE delta.`${mvDataLocation(view)}` ZORDER BY (id)").collect()
    val end = log.update()
    end.version shouldBe start.version + 1
    RowId.RowTrackingMetadataDomain.fromSnapshot(end).get.rowIdHighWaterMark should be >
      RowId.RowTrackingMetadataDomain.fromSnapshot(start).get.rowIdHighWaterMark
    DeltaInputRefresh.provesTargetInterval(log, start.version, end.version, None) shouldBe false
  }

  protected def check(
      view: String,
      source: String,
      query: String,
      update: String,
      operation: String,
      maintenance: String = "none"
  ): Unit = {
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('delta.enableRowTracking'='true') REFRESH POLICY INCREMENTAL STRICT AS $query"
    )
    val id       = spark.sessionState.sqlParser.parseTableIdentifier(view)
    val log      = DeltaLog.forTable(spark, mvDataLocation(view))
    val recorded = MvCatalog.lookup(spark, id).get
    if (maintenance == "rollback") {
      val table = s"delta.`${recorded.location}`"
      sql(s"INSERT INTO $table VALUES (9,'foreign')")
      sql(s"RESTORE TABLE $table TO VERSION AS OF ${recorded.lastVersion}").collect()
    }
    if (maintenance == "before" || maintenance == "rollback") {
      compact(view)
      val target = new MvStateLag.ProjectionTarget(spark, id, recorded)
      target.readVersion shouldBe (if (maintenance == "rollback") recorded.lastVersion else log.update().version)
    }
    val before = log.update()
    sql(update)
    if (maintenance == "after")
      CommandConcurrencyInjection.withBeforeRefreshFinalize {
        log.update().version shouldBe before.version + 1
        compact(view)
        MvCatalog.lookup(spark, id).get shouldBe recorded
      }(refreshMv(view))
    else refreshMv(view)
    assertMvCorrect(view, query)
    val after      = log.update()
    val actions    = log.getChanges(before.version + 1, failOnDataLoss = true).toList.flatMap(_._2)
    val operations = if (maintenance == "after") Seq(operation, "OPTIMIZE") else Seq(operation)
    actions.collect { case info: CommitInfo => info.operation } shouldBe operations
    val markers = actions.collect {
      case txn: SetTransaction if txn.appId.startsWith("openivm.projection.") => txn.appId
    }
    markers.size shouldBe 1
    actions.exists {
      case domain: DomainMetadata => RowId.RowTrackingMetadataDomain.isSameDomain(domain)
      case _                      => false
    } shouldBe true
    RefreshProfileCatalog
      .scanAll(spark)
      .exists(r => r.viewName.endsWith(view) && r.stepName == "projection_cdf_net") shouldBe net
    val published = MvCatalog.lookup(spark, id).get
    published.lastVersion shouldBe after.version
    val input = published.sourceTables.find(_.endsWith(source)).get
    CdfWatermarkCatalog.get(spark, view, input) shouldBe Some(2L)
    refreshMv(view)
    log.update().version shouldBe after.version
    assertMvCorrect(view, query)
  }

  Seq("none", "before", "after", "rollback").foreach { maintenance =>
    it(s"publishes a row-tracked duplicate replacement exactly once (compaction: $maintenance)") {
      val src = s"rtp_${net}_${maintenance}_src"
      sql(s"CREATE TABLE $src (id INT, tag STRING, seq INT) USING DELTA")
      sql(s"INSERT INTO $src VALUES (1,'a',1),(2,'b',2),(2,'b',3)")
      check(
        s"rtp_${net}_${maintenance}_mv",
        src,
        s"SELECT id,tag FROM $src",
        s"UPDATE $src SET tag='b2' WHERE seq=2",
        if (net) "WRITE" else "MERGE",
        maintenance
      )
    }
  }
}

class RowTrackingNativeProjectionSpec extends RowTrackingProjectionCdfSpec(false) {
  it("rejects gaps, forged high watermarks and unrelated projection domains") {
    import org.apache.spark.sql.delta.actions.AddFile
    val file =
      AddFile("part", Map.empty, 100L, 0L, dataChange = true, stats = """{"numRecords":2}""", baseRowId = Some(4L))
    val mark = RowId.RowTrackingMetadataDomain(5L).toDomainMetadata
    def valid(add: AddFile, domains: DomainMetadata*) =
      DeltaInputRefresh.verifiedRowHighWaterMark(add +: domains.toVector, 3L).isDefined
    valid(file, mark) shouldBe true
    valid(file.copy(baseRowId = Some(5L)), mark) shouldBe false
    valid(file, RowId.RowTrackingMetadataDomain(6L).toDomainMetadata) shouldBe false
    valid(file, mark.copy(removed = true)) shouldBe false
    valid(file, mark.copy(domain = "other")) shouldBe false
    valid(file, mark, mark) shouldBe false
    valid(file) shouldBe false
  }

  it("checks the second row allocation against the first in a split projection apply") {
    sql("CREATE TABLE rtp_split (id INT, tag STRING) USING DELTA")
    sql("INSERT INTO rtp_split VALUES (1,'a'),(2,'b')")
    sql(
      "CREATE MATERIALIZED VIEW rtp_split_mv TBLPROPERTIES ('delta.enableRowTracking'='true') REFRESH POLICY INCREMENTAL STRICT AS SELECT id,tag FROM rtp_split"
    )
    val id     = spark.sessionState.sqlParser.parseTableIdentifier("rtp_split_mv")
    val meta   = MvCatalog.lookup(spark, id).get
    val target = new MvStateLag.ProjectionTarget(spark, id, meta)
    val table  = s"delta.`${meta.location}`"
    target.write {
      sql(s"MERGE INTO $table t USING (SELECT 2 AS id) s ON t.id=s.id WHEN MATCHED THEN DELETE").collect(); ()
    }
    compact("rtp_split_mv")
    target.write {
      sql(s"INSERT INTO $table VALUES (2,'c')").collect()
      compact("rtp_split_mv")
    }
    target.publication().version shouldBe meta.lastVersion + 4
    assertMvCorrect("rtp_split_mv", "SELECT * FROM VALUES (1,'a'),(2,'c') AS expected(id,tag)")
  }

  it("refuses a foreign write between split projection statements after compaction") {
    sql("CREATE TABLE rtp_split_foreign (id INT, tag STRING) USING DELTA")
    sql("INSERT INTO rtp_split_foreign VALUES (1,'a'),(2,'b')")
    sql(
      "CREATE MATERIALIZED VIEW rtp_split_foreign_mv TBLPROPERTIES ('delta.enableRowTracking'='true') REFRESH POLICY INCREMENTAL STRICT AS SELECT id,tag FROM rtp_split_foreign"
    )
    val id     = spark.sessionState.sqlParser.parseTableIdentifier("rtp_split_foreign_mv")
    val meta   = MvCatalog.lookup(spark, id).get
    val target = new MvStateLag.ProjectionTarget(spark, id, meta)
    val table  = s"delta.`${meta.location}`"
    target.write {
      sql(s"MERGE INTO $table t USING (SELECT 2 AS id) s ON t.id=s.id WHEN MATCHED THEN DELETE").collect(); ()
    }
    compact("rtp_split_foreign_mv")
    spark.newSession().sql(s"INSERT INTO $table VALUES (9,'foreign')").collect()
    val before = mvDataVersion("rtp_split_foreign_mv")
    intercept[IllegalStateException] {
      target.write {
        sql(s"INSERT INTO $table VALUES (2,'c')").collect(); ()
      }
    }
    mvDataVersion("rtp_split_foreign_mv") shouldBe before
    assertMvCorrect("rtp_split_foreign_mv", "SELECT * FROM VALUES (1,'a'),(9,'foreign') AS expected(id,tag)")
  }

  it("publishes a new match from a row-tracked joined projection") {
    sql("CREATE TABLE rtp_fact (id INT, k INT) USING DELTA")
    sql("CREATE TABLE rtp_dim (k INT, tag STRING) USING DELTA")
    sql("INSERT INTO rtp_fact VALUES (1,1),(2,2)")
    sql("INSERT INTO rtp_dim VALUES (1,'a')")
    check(
      "rtp_join_mv",
      "rtp_dim",
      "SELECT f.id,d.tag FROM rtp_fact f JOIN rtp_dim d ON f.k=d.k",
      "UPDATE rtp_dim SET k=2 WHERE k=1",
      "MERGE"
    )
  }
}

class RowTrackingNetProjectionSpec extends RowTrackingProjectionCdfSpec(true) {
  it("publishes a row-tracked append from a filtered update") {
    sql("CREATE TABLE rtp_filter (id INT, active INT) USING DELTA")
    sql("INSERT INTO rtp_filter VALUES (1,1),(2,0)")
    check(
      "rtp_filter_mv",
      "rtp_filter",
      "SELECT id FROM rtp_filter WHERE active=1",
      "UPDATE rtp_filter SET active=1 WHERE id=2",
      "WRITE"
    )
  }

  Seq("BIGINT", "DOUBLE").foreach { kind =>
    it(s"publishes a wide row-tracked $kind key replacement") {
      val src = s"rtp_wide_${kind.toLowerCase(java.util.Locale.ROOT)}"
      sql(s"CREATE TABLE $src (k $kind) USING DELTA")
      sql(s"INSERT INTO $src SELECT CAST(id AS $kind) FROM range(65537)")
      check(s"${src}_mv", src, s"SELECT k FROM $src", s"UPDATE $src SET k=k+100000", "MERGE")
    }
  }
}
