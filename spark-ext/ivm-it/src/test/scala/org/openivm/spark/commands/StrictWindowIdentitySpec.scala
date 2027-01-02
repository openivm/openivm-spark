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

  it("reuses the frozen order after an unread Delta column is added ahead of the ordering fields") {
    sql("CREATE TABLE swi_evolve (k INT, t INT, v INT) USING DELTA")
    sql("INSERT INTO swi_evolve VALUES (1,1,4),(1,1,2)")
    val body =
      "SELECT k,t,v FROM (SELECT *,ROW_NUMBER() OVER(PARTITION BY k ORDER BY t) rn FROM swi_evolve) r WHERE rn=1"
    val tail = s"swi_evolve_mv REFRESH POLICY INCREMENTAL STRICT AS $body"
    sql("CREATE MATERIALIZED VIEW IF NOT EXISTS " + tail)
    def meta    = MvCatalog.lookupReadOnly(spark, TableIdentifier("swi_evolve_mv")).get
    val frozen  = meta.querySql
    val initial = DeltaTableVersion.requireSnapshot(spark, meta.location)
    sql("ALTER TABLE swi_evolve ADD COLUMNS (extra INT FIRST)")
    sql("EXPLAIN CREATE MATERIALIZED VIEW " + tail).head().getString(0) should include("\"eligible\":true")
    sql("CREATE MATERIALIZED VIEW IF NOT EXISTS " + tail)
      .head()
      .getAs[String]("outcome") shouldBe "create_already_exists"
    sql("CREATE OR REPLACE MATERIALIZED VIEW " + tail)
    meta.querySql shouldBe frozen
    DeltaTableVersion.requireSnapshot(spark, meta.location).metadata.id shouldBe initial.metadata.id
    sql("ALTER TABLE swi_evolve ALTER COLUMN v FIRST")
    command("swi_evolve_mv", body).withCompletedWindowOrder(spark).originalQueryText shouldBe frozen
    sql("CREATE OR REPLACE MATERIALIZED VIEW " + tail)
    meta.querySql shouldBe frozen
    assertMvCorrect("swi_evolve_mv", "SELECT * FROM VALUES (1,1,2) v(k,t,v)")
  }

  it("preserves an earlier four-field binding whose tie-breaker reads an otherwise unused column") {
    val name = "swi_prior_fields_mv"
    val body = "SELECT k,t,v FROM (SELECT k,t,v,ROW_NUMBER() OVER(PARTITION BY k ORDER BY t) rn " +
      "FROM swi_prior_fields) q WHERE rn=1"
    sql("CREATE TABLE swi_prior_fields (k INT,t INT,unused INT,v INT) USING DELTA")
    sql("INSERT INTO swi_prior_fields VALUES (1,1,1,9),(1,1,2,0)")
    val cmd       = command(name, body)
    val at        = body.indexOf("ROW_NUMBER()")
    val fields    = Seq("`k`", "`t`", "`unused`", "`v`")
    val completed = body.replace("ORDER BY t)", s"ORDER BY t, STRUCT(${fields.mkString(", ")}))")
    val hash      = org.openivm.spark.common.RewriteLineage.sha256Utf8 _
    val binding = StrictWindowBinding(
      hash(DeltaInputPlan.mvKey(spark, cmd.name)),
      body,
      Set(at),
      hash(completed),
      columns = Map(at -> fields)
    )
    cmd
      .copy(
        originalQueryText = completed,
        query = spark.sessionState.sqlParser.parsePlan(completed),
        authoredQueryText = Some(body),
        windowOrder = Some(binding)
      )
      .run(spark)
    def meta   = MvCatalog.lookupReadOnly(spark, cmd.name).get
    val before = DeltaTableVersion.requireSnapshot(spark, meta.location)
    sql(StrictWindowOrder.complete(spark, body, policy)).head().getInt(2) shouldBe 0
    cmd.run(spark)
    meta.querySql shouldBe completed
    meta.properties(StrictWindowBinding.Property) shouldBe binding.value
    val after = DeltaTableVersion.requireSnapshot(spark, meta.location)
    (after.metadata.id, after.version) shouldBe ((before.metadata.id, before.version))
    assertMvCorrect(name, "SELECT 1 AS k, 1 AS t, 9 AS v")
  }

  it("does not choose another winner after a saved ordering field is dropped or renamed") {
    val mapped = "'delta.columnMapping.mode'='name', 'delta.minReaderVersion'='2', 'delta.minWriterVersion'='5'"
    for ((edit, i) <- Seq("DROP COLUMN v", "RENAME COLUMN v TO other").zipWithIndex) {
      val source = s"swi_removed_$i"
      val name   = s"swi_removed_mv_$i"
      val body   = s"SELECT * FROM (SELECT *,ROW_NUMBER() OVER(PARTITION BY k ORDER BY t) rn FROM $source) r WHERE rn=1"
      val declaration = s"CREATE MATERIALIZED VIEW IF NOT EXISTS $name REFRESH POLICY INCREMENTAL STRICT AS $body"
      sql(s"CREATE TABLE $source (k INT, t INT, v INT, label STRING) USING DELTA TBLPROPERTIES ($mapped)")
      sql(s"INSERT INTO $source VALUES (1,1,1,'z'),(1,1,2,'a')")
      sql(declaration)
      def meta    = MvCatalog.lookupReadOnly(spark, TableIdentifier(name)).get
      val before  = meta
      val version = DeltaTableVersion.requireSnapshot(spark, before.location).version
      assertMvCorrect(name, "SELECT 1 AS k, 1 AS t, 1 AS v, 'z' AS label, 1 AS rn")
      sql(s"ALTER TABLE $source $edit")
      sql(body).queryExecution.analyzed.resolved shouldBe true
      intercept[IllegalArgumentException](sql(declaration).collect()).getMessage should include(
        "Cannot reproduce the original STRICT window order"
      )
      val failed = intercept[Exception](sql(s"REFRESH MATERIALIZED VIEW $name").collect())
      val reason = Iterator.iterate[Throwable](failed)(_.getCause).takeWhile(_ != null).map(_.getMessage).mkString(" ")
      reason.toLowerCase(
        java.util.Locale.ROOT
      ) should fullyMatch regex "(?s).*(unresolved_column|schema|input_signature).*"
      meta.querySql shouldBe before.querySql
      meta.changeWatermarks shouldBe before.changeWatermarks
      DeltaTableVersion.requireSnapshot(spark, before.location).version shouldBe version
      assertMvCorrect(name, "SELECT 1 AS k, 1 AS t, 1 AS v, 'z' AS label, 1 AS rn")
    }
  }

  it("preserves the stored MAP entry order through FULL policy and back to STRICT") {
    val source = "swi_map_roundtrip"
    val name   = "swi_map_roundtrip_mv"
    sql(s"CREATE TABLE $source (k INT, t INT, m MAP<STRING,INT>) USING DELTA")
    sql(s"INSERT INTO $source VALUES (1,1,map('b',2,'a',1)),(1,1,map('a',1,'b',2))")
    def body(order: String) =
      s"SELECT k,t,m FROM (SELECT *,ROW_NUMBER() OVER(PARTITION BY k ORDER BY $order) rn FROM $source) r WHERE rn=1"
    val expected = body("t,sort_array(map_entries(m)),map_entries(m)")
    sql(s"CREATE MATERIALIZED VIEW $name REFRESH POLICY INCREMENTAL STRICT AS " + body("t"))
    def meta   = MvCatalog.lookupReadOnly(spark, TableIdentifier(name)).get
    val chosen = meta.querySql
    assertMvCorrect(name, expected, arrayCols = Set("m"))
    sql(s"ALTER MATERIALIZED VIEW $name SET REFRESH POLICY FULL")
    sql(s"ALTER MATERIALIZED VIEW $name SET REFRESH POLICY INCREMENTAL STRICT")
    meta.querySql shouldBe chosen
    meta.refreshPolicy shouldBe RefreshPolicy.IncrementalStrict
    sql(s"INSERT INTO $source VALUES (1,0,map('c',3)),(2,1,map('z',0))")
    sql(s"REFRESH MATERIALIZED VIEW $name")
    assertMvCorrect(name, expected, arrayCols = Set("m"))
  }

  it("does not evaluate a pruned ANSI cast just to choose among peers") {
    sql("CREATE TABLE swi_dead (k INT, t INT, v INT) USING DELTA")
    sql("INSERT INTO swi_dead VALUES (1,1,4),(1,1,2)")
    MvCommandHelper.withSessionConf(spark, Map("spark.sql.ansi.enabled" -> "true")) {
      val body = "SELECT k,t,v FROM (SELECT *,row_number() OVER(PARTITION BY k ORDER BY t) rn FROM " +
        "(SELECT k,t,v,cast(concat('X',v) AS INT) unused FROM swi_dead) z) r WHERE rn=1"
      sql(s"CREATE MATERIALIZED VIEW swi_dead_mv REFRESH POLICY INCREMENTAL STRICT AS $body")
      assertMvCorrect("swi_dead_mv", "SELECT * FROM VALUES (1,1,2) v(k,t,v)")
    }
  }

  it("does not complete an order using lossy array or collated-string comparisons") {
    sql("CREATE TABLE swi_lossy (k INT, t INT, v STRING) USING DELTA")
    def body(value: String) = "SELECT k,t,x FROM (SELECT *,ROW_NUMBER() OVER(PARTITION BY k ORDER BY t) rn FROM " +
      s"(SELECT k,t,$value AS x FROM swi_lossy) z) r WHERE rn=1"
    val collations =
      if (spark.version.startsWith("4.")) Seq("v COLLATE UTF8_LCASE", "v COLLATE UTF8_BINARY_RTRIM") else Nil
    (Seq("array(cast(v AS DOUBLE))", "named_struct('a',array(cast(v AS FLOAT)))") ++ collations).foreach { value =>
      val query = body(value)
      withClue(value) {
        StrictWindowOrder.complete(spark, query, policy) shouldBe query
        TieOrder.findings(spark, sql(query).queryExecution.analyzed).map(_.code) should contain(TieOrder.WindowCode)
      }
    }
  }

  it("keeps the same observable zero signs through an incremental and a full refresh on reversed input") {
    sql("CREATE TABLE swi_zero (k INT, t INT, v STRING, s STRUCT<value:FLOAT>) USING DELTA")
    def write(rows: String): Unit = {
      sql(
        "INSERT OVERWRITE swi_zero SELECT /*+ COALESCE(1) */ k,t,v,named_struct('value',cast(v AS FLOAT)) FROM VALUES " +
          rows + " z(k,t,v)"
      )
      ()
    }
    write("(1,1,'-0.0'),(1,1,'0.0'),(2,1,'-0.0'),(2,1,'0.0')")
    val body = "SELECT k,t,x,s FROM (SELECT *,row_number() OVER(PARTITION BY k ORDER BY t) rn FROM " +
      "(SELECT k,t,IF(k=2,cast(0 AS DOUBLE),cast(v AS DOUBLE)) x,s FROM swi_zero) z) r WHERE rn=1"
    sql("CREATE MATERIALIZED VIEW swi_zero_mv REFRESH POLICY INCREMENTAL STRICT AS " + body)
    def signs() =
      sql("SELECT k, CAST(x AS STRING), CAST(s.value AS STRING) FROM swi_zero_mv ORDER BY k").collect().toSeq
    val expected = Seq(org.apache.spark.sql.Row(1, "-0.0", "-0.0"), org.apache.spark.sql.Row(2, "0.0", "-0.0"))
    signs() shouldBe expected
    write("(1,1,'0.0'),(1,1,'-0.0'),(2,1,'0.0'),(2,1,'-0.0')")
    sql("REFRESH MATERIALIZED VIEW swi_zero_mv")
    signs() shouldBe expected
    sql("REFRESH MATERIALIZED VIEW swi_zero_mv FULL")
    signs() shouldBe expected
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
