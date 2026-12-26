package org.openivm.spark.commands

import java.nio.file.{Files, Paths}
import java.util.concurrent.{Callable, Executors, TimeUnit}

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.delta.catalog.DeltaCatalog
import org.apache.spark.sql.execution.LogicalRDD
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.openivm.spark.common.{CdfWatermarkCatalog, DeltaSourcePolicy, FeatureGate, MvCatalog, RewriteLineage}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import scala.jdk.CollectionConverters._

class DeltaInputAliasCatalog extends DeltaCatalog {
  setDelegateCatalog(SparkSession.active.sessionState.catalogManager.catalog("spark_catalog"))
  override def name(): String = "dip_catalog"
}

class DeltaInputPlanSpec extends IvmParitySpecBase("delta-scope") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    DeltaInputPlan.RequireScope          -> "true",
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    FeatureGate.ProfileRefreshKey        -> "true",
    "spark.sql.catalog.dip_catalog"      -> classOf[DeltaInputAliasCatalog].getName
  )

  private val json    = new ObjectMapper()
  private val options = "WITH ('changeFeedMode'='log','skipChangeCommits'='true')"
  private val hash    = "0123456789abcdef0123456789abcdef"

  private def inspect(statement: String): JsonNode = json.readTree(DeltaInputPlan.explain(spark, statement))

  // Inputs that keep a copy, whose replayed rows a refresh's evidence reads back.
  private def copied[A](body: => A): A =
    MvCommandHelper.withSessionConf(spark, Map(FeatureGate.RetainedCopyEnabledKey -> "true"))(body)

  private def bind(statement: String, plan: JsonNode): String =
    DeltaInputPlan.approve(spark, statement, plan.get("approval_sha256").asText())

  private def authorized[A](statement: String)(run: => A): A = {
    val id = bind(statement, inspect(statement))
    try run
    finally DeltaInputPlan.release(spark, id)
  }

  Seq("rocksdb", "delta").foreach { backend =>
    it(s"preserves a non-current target catalog across $backend approval, replay and refresh") {
      val saved = spark.conf.getOption(FeatureGate.CatalogBackendKey)
      spark.conf.set(FeatureGate.CatalogBackendKey, backend)
      try {
        val table  = s"dip_catalog_$backend"
        val target = s"`dip_catalog`.`default`.`$table`"
        val owner  = s"`default`.`$table`"
        val raw    = s"dip_catalog_${backend}_src"
        val view   = s"dip_catalog_${backend}_view"
        spark.sql(s"CREATE TABLE $raw (id INT) USING DELTA")
        sql(s"INSERT INTO $raw VALUES (1)")
        sql(s"CREATE VIEW $view AS SELECT 'east' AS region, id FROM $raw UNION ALL SELECT 'west', id FROM $raw")
        val create = s"CREATE MATERIALIZED VIEW IF NOT EXISTS $target TBLPROPERTIES " +
          s"('${MaterializedViewLifecycle.QueryHashKey}'='$hash') REFRESH POLICY INCREMENTAL STRICT AS " +
          s"SELECT region, id FROM $view $options"
        val refresh  = s"REFRESH MATERIALIZED VIEW $target EXPECT QUERY HASH '$hash' IF EXISTS"
        val approved = inspect(create)
        approved.get("owner").asText() shouldBe s"default.$table"
        approved.get("target").asText() shouldBe target
        authorized(create)(spark.sql(create).collect())
        def replay(id: String): Unit = {
          val expected = RefreshEvidence.expected(spark, owner, id)
          val actual   = RefreshEvidence.actual(spark, owner, id)
          actual.exceptAll(expected).count() shouldBe 0L
          expected.exceptAll(actual).count() shouldBe 0L
          json.readTree(RefreshEvidence.evidence(spark, owner, id)).get("source_policy_sha256") shouldBe
            approved.get("scope_sha256")
        }
        val createId = RefreshEvidence.createRefreshId(spark, owner)
        replay(createId)
        RefreshEvidence.createRefreshId(spark, target) shouldBe createId
        MvCatalog
          .lookupReadOnly(spark, spark.sessionState.sqlParser.parseTableIdentifier(owner))
          .get
          .name
          .catalog shouldBe
          Some("dip_catalog")
        authorized(create)(spark.sql(create).collect())
        sql(s"INSERT INTO $raw VALUES (2)")
        inspect(refresh).get("scope_sha256") shouldBe approved.get("scope_sha256")
        val receipt = authorized(refresh)(spark.sql(refresh).head())
        receipt.getString(5) shouldBe "incremental_executed"
        replay(receipt.getString(4))
        assertMvCorrect(owner, s"SELECT region, id FROM $view")
        intercept[IllegalArgumentException](
          inspect(refresh.replace("`dip_catalog`", "`spark_catalog`"))
        ).getMessage should include("catalog")
        spark.catalog.currentCatalog() shouldBe "spark_catalog"
      } finally
        saved.fold(spark.conf.unset(FeatureGate.CatalogBackendKey))(spark.conf.set(FeatureGate.CatalogBackendKey, _))
    }
  }

  it("approves and refreshes a view without input options in a non-current catalog under the target it claims") {
    Seq("rocksdb", "delta").foreach { backend =>
      val saved = spark.conf.getOption(FeatureGate.CatalogBackendKey)
      spark.conf.set(FeatureGate.CatalogBackendKey, backend)
      try {
        val table  = s"dip_plain_$backend"
        val target = s"`dip_catalog`.`default`.`$table`"
        val owner  = s"`default`.`$table`"
        val raw    = s"dip_plain_${backend}_src"
        sql(s"CREATE TABLE $raw (region STRING, id INT) USING DELTA")
        sql(s"INSERT INTO $raw VALUES ('east', 1)")
        val create = s"CREATE MATERIALIZED VIEW IF NOT EXISTS $target TBLPROPERTIES " +
          s"('${MaterializedViewLifecycle.QueryHashKey}'='$hash') REFRESH POLICY INCREMENTAL STRICT AS " +
          s"SELECT region, id FROM $raw"
        val refresh = s"REFRESH MATERIALIZED VIEW $target EXPECT QUERY HASH '$hash' IF EXISTS"
        inspect(create).get("target").asText() shouldBe target
        authorized(create)(spark.sql(create).collect())
        MvCatalog
          .lookupReadOnly(spark, spark.sessionState.sqlParser.parseTableIdentifier(owner))
          .get
          .properties
          .contains(DeltaSourcePolicy.Property) shouldBe false
        // Each run restates CREATE before its refresh.
        authorized(create)(spark.sql(create).collect())
        sql(s"INSERT INTO $raw VALUES ('west', 2)")
        val plan   = inspect(refresh)
        val ticket = bind(refresh, plan)
        val receipt =
          try spark.sql(refresh).head()
          finally DeltaInputPlan.release(spark, ticket)
        receipt.getString(5) shouldBe "incremental_executed"
        plan.get("target").asText() shouldBe target
        plan.get("owner").asText() shouldBe s"default.$table"
        assertMvCorrect(owner, s"SELECT region, id FROM $raw")
        spark.catalog.currentCatalog() shouldBe "spark_catalog"
      } finally
        saved.fold(spark.conf.unset(FeatureGate.CatalogBackendKey))(spark.conf.set(FeatureGate.CatalogBackendKey, _))
    }
  }

  it("rejects a time-travel scan hidden by nested stored views before approving or publishing a subscription") {
    val src    = "dip_frozen_src"
    val inner  = "dip_frozen_inner"
    val outer  = "dip_frozen_outer"
    val target = "dip_frozen_result"
    sql(s"CREATE TABLE $src USING DELTA AS SELECT 1 AS id")
    sql(s"CREATE VIEW $inner AS SELECT id FROM $src")
    sql(s"CREATE VIEW $outer AS SELECT id FROM $inner")
    val ddl    = s"CREATE MATERIALIZED VIEW $target REFRESH POLICY INCREMENTAL STRICT AS SELECT id FROM $outer"
    val create = s"$ddl $options"
    val plan   = inspect(create)
    val ticket = bind(create, plan)
    try {
      sql(s"CREATE OR REPLACE VIEW $inner AS SELECT id FROM $src VERSION AS OF 0")
      intercept[IllegalArgumentException](inspect(s"$ddl WITH ('changeFeedMode'='log')")).getMessage should include(
        "time-travel"
      )
      sql(s"INSERT INTO $src VALUES (2)")
      assertMvCorrect(outer, "SELECT 1 AS id")
      intercept[IllegalArgumentException](inspect(create)).getMessage should include("time-travel")
      intercept[IllegalArgumentException](spark.sql(create).collect()).getMessage should include("time-travel")
    } finally DeltaInputPlan.release(spark, ticket)
    spark.catalog.tableExists(target) shouldBe false
    MvCatalog.lookupReadOnly(spark, spark.sessionState.sqlParser.parseTableIdentifier(target)) shouldBe None
    Files.exists(Paths.get(plan.get("catalog_state_path").asText())) shouldBe false
  }

  it("rejects time-travel in the unannotated arm of a mixed subscription without advancing its refresh") {
    val src    = "dip_asof_src"
    val side   = "dip_asof_side"
    val view   = "dip_asof_view"
    val target = "dip_asof_result"
    sql(s"CREATE TABLE $src USING DELTA AS SELECT 1 AS id")
    sql(s"CREATE TABLE $side USING DELTA AS SELECT 8 AS id")
    val at   = spark.sql(s"DESCRIBE HISTORY $src").selectExpr("CAST(timestamp AS STRING)").head().getString(0)
    val live = s"CREATE OR REPLACE VIEW $view AS SELECT id FROM $src"
    sql(live)
    val catalog  = spark.sessionState.catalog
    val recorded = catalog.getTableMetadata(spark.sessionState.sqlParser.parseTableIdentifier(view))
    val create = s"CREATE MATERIALIZED VIEW IF NOT EXISTS $target " +
      s"TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') REFRESH POLICY INCREMENTAL STRICT AS " +
      s"SELECT id FROM $side $options UNION ALL SELECT id FROM $view"
    val refresh = s"REFRESH MATERIALIZED VIEW $target EXPECT QUERY HASH '$hash' IF EXISTS"
    authorized(create)(spark.sql(create).collect())
    val name    = spark.sessionState.sqlParser.parseTableIdentifier(target)
    def current = MvCatalog.lookupReadOnly(spark, name).get
    val before  = current
    sql(s"INSERT INTO $src VALUES (2)")
    sql(s"INSERT INTO $side VALUES (9)")
    Seq(create, refresh).foreach { statement =>
      authorized(statement) {
        sql(s"$live TIMESTAMP AS OF '$at'")
        assertMvCorrect(view, "SELECT 1 AS id")
        intercept[IllegalArgumentException](inspect(statement)).getMessage should include("time-travel")
        intercept[IllegalArgumentException](spark.sql(statement).collect()).getMessage should include("time-travel")
      }
      catalog.alterTable(recorded)
    }
    mvDataVersion(target) shouldBe before.lastVersion
    current.changeWatermarks shouldBe before.changeWatermarks
    current.properties(DeltaSourcePolicy.Property) shouldBe before.properties(DeltaSourcePolicy.Property)
    assertMvCorrect(target, "SELECT * FROM VALUES (1),(8) AS t(id)")
    authorized(refresh)(spark.sql(refresh).head()).getString(5) shouldBe "incremental_executed"
    assertMvCorrect(target, "SELECT * FROM VALUES (1),(2),(8),(9) AS t(id)")
  }

  it("checks decorated SQL and session at execution, pruning through a star view to a rolling filter's floor")(copied {
    val src  = "dip_raw"
    val view = "dip_visible"
    val mv   = "dip_projection"
    spark.sql(s"CREATE TABLE $src (id INT, region STRING, observed DATE, ignored STRING) USING DELTA")
    sql(
      s"INSERT INTO $src VALUES (1,'east',current_date(),'x'),(2,'west',current_date(),'y')," +
        "(3,'east',DATE'1999-01-01','z')"
    )
    sql(s"CREATE VIEW $view AS SELECT * FROM $src WHERE region='east'")
    val create = s"/* batch:1 */ CREATE MATERIALIZED VIEW IF NOT EXISTS $mv " +
      s"TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') REFRESH POLICY INCREMENTAL STRICT AS " +
      s"SELECT v.id FROM $view $options v WHERE v.observed >= date_sub(current_date(),2)"
    val inspected = inspect(create)
    val input     = inspected.get("sources").get(0)
    inspected.get("statement_sha256").asText() shouldBe RewriteLineage.sha256Utf8(create)
    input.get("retained_columns").elements().asScala.map(_.asText()).toSet shouldBe Set("id", "region", "observed")
    val filter = input.get("static_filter_sql").asText()
    filter should include("region")
    filter should not include "current_date"
    input.get("static_filter_sha256").asText() shouldBe RewriteLineage.sha256Utf8(filter)
    val state = Paths.get(input.get("state_path").asText())
    Files.exists(state) shouldBe false
    intercept[IllegalArgumentException](spark.sql(create))
    Files.exists(state) shouldBe false
    val ticket = bind(create, inspected)
    val pool   = Executors.newSingleThreadExecutor()
    try {
      intercept[IllegalArgumentException](spark.sql(create.replace("batch:1", "batch:2")))
      intercept[IllegalArgumentException](spark.newSession().sql(create))
      intercept[IllegalArgumentException](bind(create, inspect(create)))
      sql(s"INSERT INTO $src VALUES (4,'east',current_date(),'new')")
      pool
        .submit(new Callable[Unit] {
          override def call(): Unit = { spark.sql(create).collect(); () }
        })
        .get(60, TimeUnit.SECONDS)
      intercept[IllegalArgumentException](spark.sql(create))
    } finally {
      pool.shutdownNow()
      DeltaInputPlan.release(spark, ticket) shouldBe true
    }
    Files.exists(state) shouldBe true
    val refresh = s"REFRESH MATERIALIZED VIEW $mv EXPECT QUERY HASH '$hash' IF EXISTS"
    sql(s"INSERT INTO $src VALUES (5,'west',current_date(),'never'),(6,'east',current_date(),'yes')")
    val approved = inspect(refresh)
    approved.get("scope_sha256") shouldBe inspected.get("scope_sha256")
    intercept[IllegalArgumentException](spark.sql(refresh))
    val id = authorized(refresh)(spark.sql(refresh).head().getString(4))
    assertMvCorrect(mv, "SELECT * FROM VALUES (1),(4),(6) AS t(id)")
    val reference = RefreshEvidence.expected(spark, mv, id)
    val leaf      = reference.queryExecution.analyzed.collect { case r: LogicalRDD => r }.head
    val stored    = StreamingDatasetAccess.ofRows(spark, leaf)
    stored.columns.toSet shouldBe Set("id", "region", "observed")
    // The rolling filter is frozen only as the input's floor, which EXPLAIN reports, never in its static filter.
    val floor    = approved.get("sources").get(0).get("retained_floor").get("bound").asText()
    val expected = spark.sql(s"SELECT id,region,observed FROM $src WHERE region='east' AND $floor")
    stored.exceptAll(expected).count() shouldBe 0L
    expected.exceptAll(stored).count() shouldBe 0L
  })

  it("rejects a changed view, non-append race and stale approval before any retained state is written") {
    val table = "dip_guard_table"
    val view  = "dip_guard_view"
    val mv    = "dip_guard_output"
    spark.sql(s"CREATE TABLE $table (id INT, kind STRING) USING DELTA")
    sql(s"INSERT INTO $table VALUES (1,'A')")
    def source(label: String): Unit = {
      sql(s"CREATE OR REPLACE VIEW $view AS SELECT * FROM $table WHERE kind='$label'").collect()
    }
    source("A")
    val create = s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS SELECT id FROM $view $options"
    val plan   = inspect(create)
    val first  = bind(create, plan)
    source("B")
    try intercept[IllegalArgumentException](spark.sql(create)).getMessage should include("scope changed")
    finally DeltaInputPlan.release(spark, first)
    intercept[IllegalStateException](bind(create, plan))
    source("A")
    val second = bind(create, inspect(create))
    sql(s"UPDATE $table SET id = 2")
    try intercept[IllegalArgumentException](spark.sql(create)).getMessage should include("proved appends")
    finally DeltaInputPlan.release(spark, second)
    Files.exists(Paths.get(plan.get("sources").get(0).get("state_path").asText())) shouldBe false
    MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(mv)) shouldBe None
    authorized(create)(spark.sql(create))
    assertMvCorrect(mv, "SELECT 2 AS id")
  }

  it("substitutes branch literals and NULLIF parameters before clipping a union view to the allowed region")(copied {
    Seq("dip_east", "dip_west").foreach { table =>
      spark.sql(s"CREATE TABLE $table (id INT, code STRING, unused STRING) USING DELTA")
    }
    sql("INSERT INTO dip_east VALUES (1,'first','private'), (2,'  ','private')")
    sql("INSERT INTO dip_west VALUES (3,'third','private')")
    sql(
      "CREATE VIEW dip_union AS SELECT 'east' AS region, * FROM dip_east UNION ALL " +
        "SELECT 'west' AS region, * FROM dip_west"
    )
    val statement = s"CREATE MATERIALIZED VIEW dip_regions REFRESH POLICY INCREMENTAL STRICT AS " +
      s"SELECT x.id FROM dip_union $options AS x WHERE TRUE AND x.region='east' AND NULLIF(TRIM(x.code),'') IS NOT NULL"
    val branches = inspect(statement).get("sources").elements().asScala.toVector
    branches.size shouldBe 2
    branches.foreach { branch =>
      val region    = branch.get("name").asText().split("_").last
      val predicate = branch.get("static_filter_sql").asText()
      predicate should include(s"'$region'")
      predicate should not include "x."
      branch.get("retained_columns").elements().asScala.map(_.asText()).toSet shouldBe Set("id", "code")
    }
    authorized(statement)(spark.sql(statement))
    val id   = RefreshEvidence.createRefreshId(spark, "dip_regions")
    val plan = RefreshEvidence.expected(spark, "dip_regions", id).queryExecution.analyzed
    val retained =
      plan.collect { case leaf: LogicalRDD => StreamingDatasetAccess.ofRows(spark, leaf) }.reduce(_ union _)
    val expected = spark.sql("SELECT 1 AS id, 'first' AS code")
    retained.exceptAll(expected).count() shouldBe 0L
    expected.exceptAll(retained).count() shouldBe 0L
    assertMvCorrect("dip_regions", "SELECT 1 AS id")
  })

  it("approves a direct view beside an unrelated view named like its backing table") {
    val src = "dip_twin_src"
    spark.sql(s"CREATE TABLE $src (id INT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1)")
    def create(name: String, columns: String) =
      s"CREATE MATERIALIZED VIEW $name REFRESH POLICY INCREMENTAL STRICT AS SELECT $columns FROM $src $options"
    val sibling = create("dip_twin__ivm_data", "id")
    authorized(sibling)(spark.sql(sibling).collect())
    inspect(create("dip_twin", "id + 1 AS id")).get("owner").asText() shouldBe "dip_twin"
    val twin = create("dip_twin", "id")
    authorized(twin)(spark.sql(twin).collect())
    sql(s"INSERT INTO $src VALUES (2)")
    Seq("dip_twin", "dip_twin__ivm_data").foreach { name =>
      val refresh = s"REFRESH MATERIALIZED VIEW $name"
      authorized(refresh)(spark.sql(refresh).collect())
      assertMvCorrect(name, s"SELECT id FROM $src")
    }
  }

  it("refuses a stale subscription approval before recovering a replacement's unpublished refresh") {
    val src     = "dip_replaced_source"
    val view    = "dip_replaced_view"
    val refresh = s"REFRESH MATERIALIZED VIEW $view"
    val create  = s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS SELECT id FROM $src $options"
    sql(s"CREATE TABLE $src (id INT, v INT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1, 10)")
    authorized(create)(spark.sql(create).collect())
    val proposal = inspect(refresh)
    sql(s"DROP MATERIALIZED VIEW $view")

    val body        = s"SELECT id, SUM(v) AS total FROM $src GROUP BY id"
    val replacement = s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $body"
    authorized(replacement)(spark.sql(replacement).collect())
    val name   = spark.sessionState.sqlParser.parseTableIdentifier(view)
    def meta   = MvCatalog.lookupReadOnly(spark, name).get
    val before = meta
    sql(s"INSERT INTO $src VALUES (1, 5)")
    authorized(refresh)(spark.sql(refresh).collect())
    val written = mvDataVersion(view)
    written should be > before.lastVersion
    // Restore the catalog cut preceding the replacement's target commit, not the Delta rows.
    MvCatalog.upsert(spark, before)
    CdfWatermarkCatalog.removeForView(spark, MvCommandHelper.metaName(before.name))
    val ticket = bind(refresh, proposal)
    try
      intercept[IllegalArgumentException](spark.sql(refresh).collect()).getMessage should include(
        "target changed since approval"
      )
    finally DeltaInputPlan.release(spark, ticket)
    mvDataVersion(view) shouldBe written
    meta shouldBe before
    assertMvCorrect(view, body)
    // That refresh marked its final commit, so the next one publishes it instead of restoring (#389).
    authorized(refresh)(spark.sql(refresh).collect())
    mvDataVersion(view) shouldBe written
    meta.lastVersion shouldBe written
    assertMvCorrect(view, body)
  }

  it("rejects an approval after either live file-read flag changes, then recovers under a strict approval") {
    val src = "dip_reads_src"
    spark.sql(s"CREATE TABLE $src (id INT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1)")
    def reads(missing: Boolean, corrupt: Boolean) = Map(
      "spark.sql.files.ignoreMissingFiles" -> missing.toString,
      "spark.sql.files.ignoreCorruptFiles" -> corrupt.toString
    )
    val strict  = reads(missing = false, corrupt = false)
    val lenient = Seq(reads(missing = true, corrupt = false), reads(missing = false, corrupt = true), reads(true, true))
    lenient.zipWithIndex.foreach { case (registered, i) =>
      val view    = s"dip_reads_$i"
      val refresh = s"REFRESH MATERIALIZED VIEW $view"
      val create = s"CREATE MATERIALIZED VIEW IF NOT EXISTS $view REFRESH POLICY INCREMENTAL STRICT AS " +
        s"SELECT id FROM $src $options"
      MvCommandHelper.withSessionConf(spark, registered)(authorized(create)(spark.sql(create).collect()))
      sql(s"INSERT INTO $src VALUES (${i + 2})")
      val name   = spark.sessionState.sqlParser.parseTableIdentifier(view)
      def state  = (MvCatalog.lookupReadOnly(spark, name).get, mvDataVersion(view))
      val before = state
      Seq((refresh, registered, strict), (create, strict, registered)).foreach { case (statement, approved, sent) =>
        val ticket = MvCommandHelper.withSessionConf(spark, approved)(bind(statement, inspect(statement)))
        try
          MvCommandHelper.withSessionConf(spark, sent) {
            intercept[IllegalArgumentException](spark.sql(statement).collect()).getMessage should include(
              "file-read settings"
            )
          }
        finally DeltaInputPlan.release(spark, ticket)
        state shouldBe before
      }
      authorized(create)(spark.sql(create).collect())
      authorized(refresh)(spark.sql(refresh).collect())
      assertMvCorrect(view, s"SELECT id FROM $src")
    }
  }
}
