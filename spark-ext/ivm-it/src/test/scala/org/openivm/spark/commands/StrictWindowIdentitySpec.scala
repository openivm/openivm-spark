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

  it("replays frozen window columns after source evolution for an approved CREATE IF NOT EXISTS") {
    sql("CREATE TABLE swi_alias_input (k INT, t INT, v STRING) USING DELTA")
    sql("INSERT INTO swi_alias_input VALUES (1, 1, 'b'), (1, 1, 'a'), (2, 2, 'c')")
    val body = "WITH ranked AS (SELECT *, ROW_NUMBER() OVER (PARTITION BY k ORDER BY t) AS rn FROM swi_alias_input) " +
      "SELECT k, v AS `value-label` FROM ranked WHERE rn = 1"
    val completed = StrictWindowOrder.complete(spark, body, policy)
    completed should not be body
    val name   = "swi_public_alias"
    val prefix = s"CREATE MATERIALIZED VIEW IF NOT EXISTS $name REFRESH POLICY INCREMENTAL STRICT AS "
    def approved(q: String): String = {
      val plan   = new com.fasterxml.jackson.databind.ObjectMapper().readTree(DeltaInputPlan.explain(spark, q))
      val ticket = DeltaInputPlan.approve(spark, q, plan.get("approval_sha256").asText())
      try sql(q).head().getAs[String]("outcome")
      finally DeltaInputPlan.release(spark, ticket)
    }
    MvCommandHelper.withSessionConf(spark, Map(DeltaInputPlan.RequireScope -> "true")) {
      approved(prefix + body) shouldBe "create_executed"
      val meta     = MvCatalog.lookupReadOnly(spark, TableIdentifier(name)).get
      val physical = org.openivm.spark.common.PublicOutputNames.plan(spark, completed).get.physicalSql
      meta.properties(MaterializedViewReplacement.AuthoredQueryKey) shouldBe body
      meta.querySql shouldBe physical
      meta.querySql should not be completed
      val target = DeltaTableVersion.requireSnapshot(spark, meta.location)
      sql("ALTER TABLE swi_alias_input ADD COLUMNS (extra INT FIRST)")
      approved(prefix + body.replace("ROW_NUMBER()", "/* restate */ ROW_NUMBER()")) shouldBe "create_already_exists"
      val restated = MvCatalog.lookupReadOnly(spark, TableIdentifier(name)).get
      restated.querySql shouldBe physical
      val after = DeltaTableVersion.requireSnapshot(spark, meta.location)
      (after.metadata.id, after.version) shouldBe ((target.metadata.id, target.version))
      assertMvCorrect(name, completed)
      sql("ALTER TABLE swi_alias_input ALTER COLUMN v FIRST")
      command(name, body).withCompletedWindowOrder(spark).originalQueryText shouldBe completed
      val sourcePath = spark.sessionState.catalog.getTableMetadata(TableIdentifier("swi_alias_input")).location.toString
      val source     = DeltaTableVersion.requireSnapshot(spark, sourcePath)
      val legacy = restated.properties.updated(
        StrictWindowBinding.Property,
        restated.properties(StrictWindowBinding.Property).split(":", -1).take(3).mkString(":")
      )
      MvCatalog.upsert(spark, restated.copy(properties = legacy))
      try {
        command(name, body).withCompletedWindowOrder(spark).originalQueryText shouldBe completed
        val different = StrictWindowOrder.complete(spark, body, policy)
        different should not be completed
        val hints = org.openivm.spark.common.PublicOutputNames.plan(spark, different).get.physicalSql
        MvCatalog.upsert(spark, restated.copy(querySql = hints, properties = legacy))
        intercept[IllegalArgumentException](
          command(name, body).withCompletedWindowOrder(spark)
        ).getMessage should include(
          "Cannot reproduce the original STRICT window order"
        )
        MvCatalog.lookupReadOnly(spark, TableIdentifier(name)).get.querySql shouldBe hints
        val refused = DeltaTableVersion.requireSnapshot(spark, meta.location)
        (refused.metadata.id, refused.version) shouldBe ((target.metadata.id, target.version))
        val sourceAfter = DeltaTableVersion.requireSnapshot(spark, sourcePath)
        (sourceAfter.metadata.id, sourceAfter.version) shouldBe ((source.metadata.id, source.version))
      } finally MvCatalog.upsert(spark, restated)
      approved(prefix + body)
      MvCatalog.lookupReadOnly(spark, TableIdentifier(name)).get.querySql shouldBe physical
      val reconciled = DeltaTableVersion.requireSnapshot(spark, meta.location)
      reconciled.metadata.id shouldBe target.metadata.id
      reconciled.version should be > target.version
      assertMvCorrect(name, completed)
    }
  }

  it("explains the saved empty mask after an ordinary Spark view stops preserving its input key") {
    sql("CREATE TABLE swi_explain_input (k INT, t INT, v STRING) USING DELTA")
    sql("INSERT INTO swi_explain_input VALUES (1, 1, 'a'), (2, 2, 'b')")
    val key = s"""TBLPROPERTIES ('${MvColumnContract.UniqueKeyProperty}'='["k"]')"""
    sql(s"CREATE MATERIALIZED VIEW swi_explain_keyed $key AS SELECT k, t, v FROM swi_explain_input")
    sql("CREATE TABLE swi_explain_weights (w INT) USING DELTA")
    sql("INSERT INTO swi_explain_weights VALUES (1), (1)")
    sql("CREATE VIEW swi_explain_one AS SELECT max(w) AS w FROM swi_explain_weights")
    sql(
      "CREATE MATERIALIZED VIEW swi_explain_up REFRESH POLICY FULL AS " +
        "SELECT a.k, a.t, a.v, b.w FROM swi_explain_keyed a CROSS JOIN swi_explain_one b"
    )
    val body = "WITH ranked AS (SELECT *, ROW_NUMBER() OVER (PARTITION BY k ORDER BY t) AS rn FROM swi_explain_up) " +
      "SELECT k, t, v FROM ranked WHERE rn = 1"
    val target = "swi_explain_pinned"
    sql(s"CREATE MATERIALIZED VIEW $target REFRESH POLICY INCREMENTAL STRICT AS $body").collect()
    MvCatalog.lookupReadOnly(spark, TableIdentifier(target)).get.querySql shouldBe body
    sql("CREATE OR REPLACE VIEW swi_explain_one AS SELECT w FROM swi_explain_weights")
    sql("REFRESH MATERIALIZED VIEW swi_explain_up").collect()
    StrictWindowOrder.complete(spark, body, policy) should not be body
    def verdict(name: String) = {
      val row = sql(s"EXPLAIN CREATE MATERIALIZED VIEW $name REFRESH POLICY INCREMENTAL STRICT AS $body").head()
      new com.fasterxml.jackson.databind.ObjectMapper().readTree(row.getAs[String]("explain"))
    }
    verdict("swi_explain_fresh").get("eligible").asBoolean() shouldBe true
    val pinned = verdict(target)
    pinned.get("eligible").asBoolean() shouldBe false
    pinned.get("blockers").toString should include(TieOrder.WindowCode)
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
