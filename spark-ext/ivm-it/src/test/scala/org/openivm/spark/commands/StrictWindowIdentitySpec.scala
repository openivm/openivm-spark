package org.openivm.spark.commands

import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{
  DeltaTableVersion,
  FeatureGate,
  MvCatalog,
  OpenIvmCreateNotAdoptedException,
  RefreshPolicy
}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class StrictWindowIdentitySpec extends IvmParitySpecBase("strict-window-identity") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")

  private val policy = RefreshPolicy.IncrementalStrict
  private def command(view: String, body: String) = CreateMaterializedViewCommand(
    TableIdentifier(view),
    spark.sessionState.sqlParser.parsePlan(body),
    Map.empty,
    ifNotExists = true,
    provider = None,
    originalQueryText = body,
    refreshPolicy = policy
  )

  it("restates the first window order after the upstream starts proving its authored ordering unique") {
    sql("CREATE TABLE swi_input (k INT, t INT, v STRING) USING DELTA")
    sql("INSERT INTO swi_input VALUES (1, 1, 'a'), (2, 1, 'b')")
    val upstream = "SELECT k, t, v FROM swi_input"
    sql(s"CREATE MATERIALIZED VIEW swi_up REFRESH POLICY INCREMENTAL STRICT AS $upstream")
    val body = "WITH ranked AS (SELECT *, ROW_NUMBER() OVER (PARTITION BY k ORDER BY t) AS rn FROM swi_up) " +
      "SELECT k, t, v FROM ranked WHERE rn = 1"
    val name = "swi_latest"
    val tail = s"$name REFRESH POLICY INCREMENTAL STRICT AS "
    sql(s"CREATE MATERIALIZED VIEW IF NOT EXISTS $tail$body").collect()
    def meta    = MvCatalog.lookupReadOnly(spark, TableIdentifier(name)).get
    val initial = meta
    initial.querySql shouldBe StrictWindowOrder.complete(spark, body, policy)
    initial.querySql should not be body
    val data = DeltaTableVersion.requireSnapshot(spark, initial.location)
    initial.properties(MaterializedViewReplacement.AuthoredQueryKey) shouldBe body
    data.metadata.configuration(StrictWindowBinding.Property) should startWith(
      initial.properties(StrictWindowBinding.Property) + ":"
    )
    val key = s"""TBLPROPERTIES ('${MvColumnContract.UniqueKeyProperty}'='["k"]')"""
    sql(s"CREATE MATERIALIZED VIEW IF NOT EXISTS swi_up $key REFRESH POLICY INCREMENTAL STRICT AS $upstream").collect()
    StrictWindowOrder.complete(spark, body, policy) shouldBe body
    val spaced = body.replace("ROW_NUMBER()", "/* the chosen call moved */ ROW_NUMBER()")
    command(name, spaced).withCompletedWindowOrder(spark).originalQueryText shouldBe initial.querySql
    val restatement = s"CREATE MATERIALIZED VIEW IF NOT EXISTS $tail$spaced"
    MvCommandHelper.withSessionConf(spark, Map(DeltaInputPlan.RequireScope -> "true")) {
      val inspection =
        new com.fasterxml.jackson.databind.ObjectMapper().readTree(DeltaInputPlan.explain(spark, restatement))
      val ticket = DeltaInputPlan.approve(spark, restatement, inspection.get("approval_sha256").asText())
      try sql(restatement).collect()
      finally DeltaInputPlan.release(spark, ticket)
    }
    sql(s"CREATE OR REPLACE MATERIALIZED VIEW $tail$spaced").collect()
    meta.querySql shouldBe initial.querySql
    DeltaTableVersion.requireSnapshot(spark, meta.location).metadata.id shouldBe data.metadata.id
    assertMvCorrect(name, initial.querySql)
  }

  it("refuses a client-supplied binding before inspecting or executing the declaration") {
    val cmd = command("swi_forged", "SELECT 1 AS k").copy(properties =
      Map(StrictWindowBinding.Property.toUpperCase(java.util.Locale.ROOT) -> "not authored by CREATE")
    )
    intercept[IllegalArgumentException](DeltaInputPlan.inspect(spark, cmd)).getMessage should include(
      "Reserved CREATE property"
    )
    intercept[IllegalArgumentException](cmd.run(spark)).getMessage should include("Reserved CREATE property")
    MvCatalog.lookupReadOnly(spark, cmd.name) shouldBe None
  }

  it("does not adopt a stamped Delta load from a matching client hash alone") {
    val key  = MaterializedViewLifecycle.QueryHashKey
    val hash = "0123456789abcdef0123456789abcdef"
    val cmd  = command("swi_missing_proof", "SELECT 1 AS k").copy(properties = Map(key -> hash))
    val path = MvCommandHelper.mvLocation(spark, cmd.name)
    sql(
      s"CREATE TABLE delta.`$path` USING DELTA TBLPROPERTIES ('$key'='$hash', '${StrictWindowBinding.Property}'='unverified') AS SELECT 1 AS k"
    )
    val target = DeltaTableVersion.requireSnapshot(spark, path)
    val plan   = spark.sql(cmd.originalQueryText).queryExecution.analyzed
    val proof  = new CreateRecoveryProof(spark, cmd, plan, "", path, backed = false)
    intercept[OpenIvmCreateNotAdoptedException](proof.verify(target, registered = false)).getMessage should include(
      "Missing the original CREATE proof"
    )
  }
}
