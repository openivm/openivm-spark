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
  RefreshTypeCode,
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
    val split     = HiddenMvDefinition.admit(spark, child, body, plan, Nil).get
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
          val micros        = 1700000000000000L
          val previousClock = EvaluationClock.pinned
          HiddenMvTarget.withOwner(spark, target, micros) {
            assert(EvaluationClock.now() == micros)
            intercept[IllegalArgumentException] {
              HiddenMvTarget.withOwner(spark, target, micros)(fail("nested owner ran"))
            }
            intercept[IllegalArgumentException] {
              HiddenMvTarget(spark, target.copy(clockMicros = Some(micros + 1L)))(fail("changed clock ran"))
            }
            sql("INSERT INTO hma_source VALUES (3, 30)")
            val ownerCut = CdfCreateSnapshots.capture(spark, names, schemas, Nil, plan)
            val ownerRows = EvaluationClock.scoped(spark) {
              ownerCut.initialRows(spark, ClockWindow.freeze(spark, plan, EvaluationClock.now()).get)
            }
            val expectedOwner = cut.initialRows(spark, ClockWindow.freeze(spark, plan, micros).get)
            assert(ownerRows.exceptAll(expectedOwner).count() == 0L)
            assert(expectedOwner.exceptAll(ownerRows).count() == 0L)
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
              val expected = cut.initialRows(spark, split.core)
              assert(actual.exceptAll(expected).count() == 0L)
              assert(expected.exceptAll(actual).count() == 0L)
              intercept[DeltaInputScopeRequiredException](RefreshMaterializedViewCommand(child).run(spark))
              assert(MvCatalog.lookupStored(spark, child).get == meta)
            }
            assert(EvaluationClock.now() == micros)
            intercept[IllegalArgumentException](RefreshMaterializedViewCommand(child).run(spark))
            HiddenMvTarget(spark, target) {
              DropMaterializedViewCommand(child, ifExists = true).run(spark)
            }
          }
          assert(EvaluationClock.pinned == previousClock)
          intercept[IllegalArgumentException] {
            HiddenMvTarget.withOwner(
              spark,
              target.copy(name = TableIdentifier("hma_other_child", Some("default"))),
              micros
            ) {
              fail("A different child reused the pair's reserved generations")
            }
          }
      }
    } finally DeltaInputPlan.release(spark, handle)
  }

  it("refuses a clock-free core whose incremental refresh type still fails STRICT eligibility") {
    sql("CREATE TABLE hma_tied_source (id INT, grp INT, amount BIGINT) USING DELTA")
    sql("INSERT INTO hma_tied_source VALUES (1, 1, 10), (2, 1, 10)")
    val child = TableIdentifier("hma_tied_child", Some("default"))
    val core  = "SELECT id, ROW_NUMBER() OVER (PARTITION BY grp ORDER BY amount) AS rn FROM hma_tied_source"
    val body  = s"WITH core AS ($core) SELECT id, rn, current_timestamp() AS tick FROM core"
    val plan  = spark.sql(body).queryExecution.analyzed
    assert(ClockFreeCore.split(spark, body, plan).nonEmpty)
    val compiled = MvDryCompile.dryCompile(spark, child, core, policy = RefreshPolicy.IncrementalStrict)
    assert(compiled.classification.refreshType != RefreshTypeCode.FullRefresh)
    assert(HiddenMvDefinition.admit(spark, child, body, plan, Nil).isEmpty)
    assert(MvCatalog.lookupStored(spark, child).isEmpty)
    assert(!spark.catalog.tableExists("default.hma_tied_child"))
  }
}
