package org.openivm.spark.commands

import java.io.File
import java.time.Instant

import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{FeatureGate, MvCatalog, RefreshTypeCode, RewriteLineage}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class HiddenMvFabricAdmissionSpec extends IvmParitySpecBase("hidden-mv-fabric-admission") with CdfMode {
  private def tables = new File(warehouseDir, "Tables").toURI.toString.stripSuffix("/")

  override protected def extraSparkConf: Map[String, String] =
    super.extraSparkConf ++ Map(
      FeatureGate.ProfileRefreshKey               -> "true",
      FeatureGate.HiddenMvAutoAdmissionEnabledKey -> "true",
      FeatureGate.StateSyncUriKey                 -> new File(warehouseDir, "remote").toURI.toString,
      FeatureGate.StateSyncAsyncEnabledKey        -> "false",
      "spark.openivm.managedTablesRoot"           -> tables,
      "spark.hadoop.fs.file.impl"                 -> classOf[ManagedCreateDiscoveryDisk].getName,
      "spark.hadoop.fs.file.impl.disable.cache"   -> "true"
    )

  it("automatically maintains a clock-free core through Fabric dbo source aliases") {
    FabricLakehouseCatalog.schema(spark, "dbo", Some(tables))
    FabricLakehouseCatalog.rejectDeltaPathLookups(spark)
    val left   = "dbo.hmfa_left"
    val right  = "dbo.hmfa_right"
    val parent = TableIdentifier("hmfa_parent", Some("dbo"))
    val body = s"WITH core AS (SELECT l.id, l.amount + r.adjustment AS total " +
      s"FROM $left l JOIN $right r ON l.id = r.id) SELECT total, current_timestamp() AS tick FROM core"
    sql(s"CREATE TABLE $left (id INT, amount BIGINT) USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true')")
    sql(
      s"CREATE TABLE $right (id INT, adjustment BIGINT) USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true')"
    )
    sql(s"INSERT INTO $left VALUES (1,10),(2,20)")
    sql(s"INSERT INTO $right VALUES (1,1),(2,2)")
    val analyzed = spark.sql(body).queryExecution.analyzed
    assert(HiddenMvDefinition.admit(spark, TableIdentifier("hmfa_probe", Some("dbo")), body, analyzed, Nil).nonEmpty)
    val (names, schemas, _, _) = MvCommandHelper.collectSourceSchemas(analyzed)
    val cut                    = CdfCreateSnapshots.capture(spark, names, schemas, Nil, analyzed)
    val pinned                 = cut.sources.map(s => s.name -> CdfCreateSnapshots.readSnapshot(spark, s)).toMap
    assert(
      AppendOnlyProjection.analyzeWithResolvedSources(spark, body, pinned, exact = true).nonEmpty,
      "Exact snapshot rebinding lost the Fabric schema aliases"
    )
    FabricLakehouseCatalog.schema(spark, "hmfa_other", Some(tables))
    sql("CREATE TABLE hmfa_other.hmfa_left (id INT, amount BIGINT) USING DELTA")
    assert(
      AppendOnlyProjection
        .analyzeWithResolvedSources(spark, body.replace(left, "hmfa_other.hmfa_left"), pinned, exact = true)
        .isEmpty,
      "Exact rebinding accepted an unrelated schema with the same short table name"
    )
    val first  = Instant.parse("2025-01-01T00:00:00Z")
    val second = Instant.parse("2025-01-02T00:00:00Z")
    val hash   = RewriteLineage.sha256Utf8(body).take(32)
    EvaluationClock.withFixedClock(first) {
      sql(
        s"CREATE MATERIALIZED VIEW ${parent.unquotedString} " +
          s"TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') REFRESH POLICY INCREMENTAL STRICT AS $body"
      )
    }
    val created = MvCatalog.lookup(spark, parent).get
    assert(created.refreshType == RefreshTypeCode.ClockWindowRecompute)
    assert(HiddenMvAdmission.automatic(created), "Fabric CREATE bypassed automatic hidden-pair admission")
    assertMvCorrect(parent.unquotedString, body.replace("current_timestamp()", s"TIMESTAMP '${first.toString}'"))
    assert(spark.sql(s"VERIFY MATERIALIZED VIEW ${parent.unquotedString}").head().getAs[String]("status") == "PASS")
    sql(s"UPDATE $left SET amount=42 WHERE id=1")
    EvaluationClock.withFixedClock(second) {
      sql(s"REFRESH MATERIALIZED VIEW ${parent.unquotedString} EXPECT QUERY HASH '$hash' IF EXISTS")
    }
    assertMvCorrect(parent.unquotedString, body.replace("current_timestamp()", s"TIMESTAMP '${second.toString}'"))
    assert(HiddenMvAdmission.automatic(MvCatalog.lookup(spark, parent).get))
    assert(spark.sql(s"VERIFY MATERIALIZED VIEW ${parent.unquotedString}").head().getAs[String]("status") == "PASS")
    val pair = HiddenMvRetirement.target(spark, MvCatalog.lookup(spark, parent).get).pair
    sql(s"DROP MATERIALIZED VIEW ${parent.unquotedString}")
    HiddenMvRetirement.requireRetired(spark, pair)
  }
}
