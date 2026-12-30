package org.openivm.spark.commands

import java.io.File

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{
  DeltaSourcePolicy,
  DriverHeavyOperationAdmission,
  FeatureGate,
  MvCatalog,
  RefreshPolicy,
  RewriteLineage
}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class HiddenMvApprovalSpec extends IvmParitySpecBase("hidden-mv-approval") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    DeltaInputPlan.RequireScope                 -> "true",
    FeatureGate.DriverAdmissionEnabledKey       -> "true",
    FeatureGate.DriverAdmissionMaxConcurrentKey -> "1"
  )

  it("derives one private dispatch from the exact parent scope without widening policies or retaining authority") {
    sql("CREATE TABLE hma_source (id INT, amount BIGINT) USING DELTA")
    sql("INSERT INTO hma_source VALUES (1, 10), (2, 20)")
    val body = "WITH core AS (SELECT id, amount FROM hma_source) " +
      "SELECT id, amount, current_timestamp() AS tick FROM core"
    val statement = "CREATE MATERIALIZED VIEW default.hma_parent REFRESH POLICY INCREMENTAL STRICT AS " + body
    val parent    = TableIdentifier("hma_parent", Some("default"))
    val child     = TableIdentifier("hma_child", Some("default"))
    val plan      = spark.sql(body).queryExecution.analyzed
    val split     = ClockFreeCore.split(spark, body, plan).get
    val (names, schemas, _, _) = MvCommandHelper.collectSourceSchemas(plan)
    val cut                    = CdfCreateSnapshots.capture(spark, names, schemas, Nil, plan)
    val parentScope            = DeltaInputPlan.inspect(spark, spark.sessionState.sqlParser.parsePlan(statement)).get
    val proposed               = new ObjectMapper().readTree(DeltaInputPlan.explain(spark, statement))
    val handle                 = DeltaInputPlan.approve(spark, statement, proposed.get("approval_sha256").asText())
    val pair = ReservedCreate.reservePair(
      spark,
      body,
      new File(warehouseDir, "approved-parent").toURI.toString,
      new File(warehouseDir, "approved-child").toURI.toString
    )
    val target = HiddenMvTarget.Target(parent, child, pair, inputCut = Some(cut))
    val create = CreateMaterializedViewCommand(
      child,
      spark.sessionState.sqlParser.parseQuery(split.coreSql),
      target.properties,
      ifNotExists = true,
      Some("delta"),
      split.coreSql,
      refreshPolicy = RefreshPolicy.IncrementalStrict
    )
    try {
      DeltaInputPlan.withApproval(spark, RewriteLineage.sha256Utf8(statement), DeltaInputPlan.mvKey(spark, parent)) {
        approval =>
          HiddenMvTarget(spark, target) {
            val childScope = DeltaInputPlan.inspect(spark, create).get
            val skipped = DeltaInputPlan
              .inspect(
                spark,
                create.copy(
                  sourceOptions =
                    Seq(DeltaSourcePolicy.Declaration(Seq("hma_source"), DeltaSourcePolicy("cdf", skip = true)))
                )
              )
              .get
            intercept[IllegalArgumentException] {
              DeltaInputPlan.withHiddenCore(spark, approval, parentScope, skipped, child)(_ =>
                fail("changed policy ran")
              )
            }
            DeltaInputPlan.within(DeltaInputPlan.mvKey(spark, parent)) {
              intercept[DeltaInputScopeRequiredException] {
                DeltaInputPlan.withHiddenCore(spark, None, parentScope, childScope, child)(_ =>
                  fail("ambient approval ran")
                )
              }
            }
            DeltaInputPlan.withHiddenCore(spark, approval, parentScope, childScope, child) { hash =>
              DriverHeavyOperationAdmission.withPermit(spark, "parent") {
                create.copy(statementHash = hash).run(spark)
              }
            }
            val meta     = MvCatalog.lookupStored(spark, child).get
            val actual   = HiddenMvTarget.rows(spark, child, meta.lastVersion)
            val expected = spark.sql(split.coreSql)
            assert(actual.exceptAll(expected).count() == 0L)
            assert(expected.exceptAll(actual).count() == 0L)
            intercept[DeltaInputScopeRequiredException](RefreshMaterializedViewCommand(child).run(spark))
            assert(MvCatalog.lookupStored(spark, child).get == meta)
            DropMaterializedViewCommand(child, ifExists = true).run(spark)
          }
      }
    } finally DeltaInputPlan.release(spark, handle)
  }
}
