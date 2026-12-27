package org.openivm.spark.commands

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.types.StructType
import org.openivm.spark.common.{FeatureGate, MvCatalog, MvMetadata, RefreshPolicy, RewriteLineage}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import scala.collection.mutable.ArrayBuffer

/** With spark.openivm.retention.requireScope=true, REFRESH ... FULL runs only under an approval of its own SQL:
  * DeltaInputPlan.explain proposes, for that exact statement, the scope of the refresh it runs, an approved REFRESH of
  * the same view doesn't authorize it, and an approved one recomputes the view once under the policy the view
  * registers, which it keeps. A view in a catalog other than the current one is approved under the target its
  * statements name.
  */
class DeltaInputScopeFullSpec extends IvmParitySpecBase("delta-scope-full") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    DeltaInputPlan.RequireScope          -> "true",
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    "spark.sql.catalog.dip_catalog"      -> classOf[DeltaInputAliasCatalog].getName
  )

  private val json = new ObjectMapper()
  private val hash = "0123456789abcdef0123456789abcdef"

  private def explain(statement: String): JsonNode = json.readTree(DeltaInputPlan.explain(spark, statement))

  /** Reserves a dispatch of `statement` under the scope DeltaInputPlan.explain proposes for its exact SQL. */
  private def approve(statement: String): String = {
    val plan = explain(statement)
    plan.get("requires_scope").asBoolean() shouldBe true
    DeltaInputPlan.approve(spark, statement, plan.get("approval_sha256").asText())
  }

  private def approved[A](statement: String)(run: => A): A = {
    val ticket = approve(statement)
    try run
    finally DeltaInputPlan.release(spark, ticket)
  }

  private def meta(view: String): MvMetadata =
    MvCatalog.lookupReadOnly(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get

  private def backing(view: String) = DeltaLog.forTable(spark, new Path(meta(view).location)).update()

  /** Runs `statement`, and returns the policy `view` registers and the schema of its table at each recompute. */
  private def recomputes(view: String, statement: String): List[(RefreshPolicy, StructType)] = {
    val seen = ArrayBuffer.empty[(RefreshPolicy, StructType)]
    CommandConcurrencyInjection.withBeforeRefreshCapture {
      seen.synchronized(seen += meta(view).refreshPolicy -> backing(view).schema)
    }(spark.sql(statement).collect())
    seen.synchronized(seen.toList)
  }

  /** Creates the INCREMENTAL STRICT view `target`, registered as `view`, defined as `query` over the new table `src`.
    * Only an approval of REFRESH ... FULL's own SQL runs it, once: it recomputes the view, keeps STRICT, and the next
    * refresh is incremental. Returns the scope DeltaInputPlan.explain proposed for the FULL.
    */
  private def approvesOwnFull(target: String, view: String, src: String, query: String): JsonNode = {
    sql(s"CREATE TABLE $src (region STRING, id INT) USING DELTA")
    sql(s"INSERT INTO $src VALUES ('east', 1), ('west', 2)")
    val create =
      s"CREATE MATERIALIZED VIEW $target TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
        s"REFRESH POLICY INCREMENTAL STRICT AS $query"
    approved(create)(spark.sql(create).collect())
    sql(s"INSERT INTO $src VALUES ('east', 3)")

    val refresh  = s"REFRESH MATERIALIZED VIEW $target"
    val full     = s"$refresh FULL"
    val plain    = explain(refresh)
    val proposed = explain(full)
    proposed.get("requires_scope").asBoolean() shouldBe true
    proposed.get("statement_sha256").asText() shouldBe RewriteLineage.sha256Utf8(full)
    Seq("target", "owner", "scope_sha256").foreach(field => proposed.get(field) shouldBe plain.get(field))

    def state  = (meta(view).refreshPolicy, backing(view).version, spark.table(view).collect().toSet)
    val before = state
    val ticket = approve(refresh)
    try intercept[IllegalArgumentException](spark.sql(full).collect()).getMessage should include("substituted")
    finally DeltaInputPlan.release(spark, ticket)
    intercept[IllegalArgumentException](spark.sql(full).collect()).getMessage should include(
      "Missing Delta input scope approval"
    )
    state shouldBe before

    val layout = backing(view).schema
    val once   = approve(full)
    try {
      recomputes(view, full) shouldBe List(RefreshPolicy.IncrementalStrict -> layout)
      val written = backing(view).version
      written should be > before._2
      intercept[IllegalArgumentException](spark.sql(full).collect()).getMessage should include("completed")
      backing(view).version shouldBe written
    } finally DeltaInputPlan.release(spark, once)
    meta(view).refreshPolicy shouldBe RefreshPolicy.IncrementalStrict
    assertMvCorrect(view, query)

    sql(s"INSERT INTO $src VALUES ('west', 4)")
    val guarded = s"REFRESH MATERIALIZED VIEW $target EXPECT QUERY HASH '$hash' IF EXISTS"
    approved(guarded)(spark.sql(guarded).head().getAs[String]("outcome")) shouldBe "incremental_executed"
    assertMvCorrect(view, query)
    proposed
  }

  it("proposes REFRESH ... FULL for its own SQL, which an approved REFRESH doesn't authorize, and runs it once") {
    approvesOwnFull(
      "disf_mv",
      "disf_mv",
      "disf_src",
      "SELECT region, COUNT(*) AS n, SUM(id) AS total FROM disf_src GROUP BY region"
    )
  }

  it("approves REFRESH ... FULL of a STRICT view in a non-current catalog under the target the statement names") {
    val target = "`dip_catalog`.`default`.`disf_cat_mv`"
    // dip_catalog holds no views, so this view projects and keeps no public view over a backing table.
    val proposed =
      approvesOwnFull(target, "`default`.`disf_cat_mv`", "disf_cat_src", "SELECT region, id FROM disf_cat_src")
    proposed.get("target").asText() shouldBe target
    proposed.get("owner").asText() shouldBe "default.disf_cat_mv"
    spark.catalog.currentCatalog() shouldBe "spark_catalog"
  }
}
