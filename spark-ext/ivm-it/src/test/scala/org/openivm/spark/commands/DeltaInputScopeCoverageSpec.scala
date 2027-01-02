package org.openivm.spark.commands

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{FeatureGate, MvCatalog, MvMetadata, RefreshPolicy}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** With `spark.openivm.retention.requireScope`, every Delta input a view reads needs an approved scope, whether its
  * definition declares the input or not, and however it names the input. A view whose reads no scope describes is
  * refused, naming the input, why and the remedy.
  */
class DeltaInputScopeCoverageSpec extends IvmParitySpecBase("delta-input-scope-coverage") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey                 -> "false",
    FeatureGate.DeltaInputsSkipChangeCommitsDatabasesKey -> "dscv_listed"
  )

  private val json    = new ObjectMapper()
  private val require = "spark.openivm.retention.requireScope"

  private def explained(statement: String): JsonNode = json.readTree(DeltaInputPlan.explain(spark, statement))

  private def scoped[A](body: => A): A = {
    spark.conf.set(require, "true")
    try body
    finally spark.conf.unset(require)
  }

  /** Runs `statement` under an approval of the scope that `DeltaInputPlan.explain` reports for it. */
  private def approved(statement: String): Unit = {
    val plan = explained(statement)
    plan.get("requires_scope").asBoolean() shouldBe true
    val ticket = DeltaInputPlan.approve(spark, statement, plan.get("approval_sha256").asText())
    try spark.sql(statement).collect()
    finally DeltaInputPlan.release(spark, ticket)
  }

  private def exists(view: String): Boolean =
    MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).isDefined

  private def unapproved(statement: String): String =
    intercept[IllegalArgumentException](spark.sql(statement).collect()).getMessage

  private def tables(): String = {
    spark.sql("CREATE DATABASE IF NOT EXISTS dscv_listed")
    spark.sql("CREATE DATABASE IF NOT EXISTS dscv_other")
    sql("CREATE TABLE IF NOT EXISTS dscv_listed.feed (k INT, v INT) USING DELTA")
    sql("CREATE TABLE IF NOT EXISTS dscv_other.feed (k INT, v INT) USING DELTA")
    spark.sql("CREATE TABLE IF NOT EXISTS dscv_other.seed (k INT, v INT) USING DELTA")
    Seq("dscv_listed.feed", "dscv_other.feed", "dscv_other.seed").foreach(t =>
      spark.sql(s"INSERT INTO $t VALUES (1, 1)")
    )
    spark.sessionState.catalog.getTableMetadata(TableIdentifier("feed", Some("dscv_other"))).location.toString
  }

  it("scopes and approves every Delta input a view reads, however it names the input and whether it declares it") {
    val path = tables()
    val reads = Seq(
      "dscv_v_listed" -> "spark_catalog.dscv_listed.feed",
      "dscv_v_two"    -> "dscv_other.feed",
      "dscv_v_three"  -> "spark_catalog.dscv_other.feed",
      "dscv_v_path"   -> s"delta.`$path`",
      "dscv_v_seed"   -> "dscv_other.seed",
      "dscv_v_view"   -> "dscv_v_two_src",
      "dscv_v_exact"  -> "dscv_other.feed WITH ('skipChangeCommits'='false')"
    )
    spark.sql("CREATE VIEW IF NOT EXISTS dscv_v_two_src AS SELECT k, v FROM dscv_other.feed")
    scoped {
      reads.foreach { case (view, input) =>
        // AUTO: a definition that reads a Spark view compiles only to a full recompute.
        val statement = s"CREATE MATERIALIZED VIEW $view REFRESH POLICY AUTO AS SELECT k, v FROM $input"
        withClue(s"$input: ") {
          explained(statement).get("requires_scope").asBoolean() shouldBe true
          unapproved(statement) should include("Missing Delta input scope approval")
          exists(view) shouldBe false
          approved(statement)
          exists(view) shouldBe true
        }
      }
    }
  }

  it("keeps an approved CREATE and REFRESH on the submitting session when the MV needs a different writer") {
    sql("CREATE TABLE dscv_flow (k INT, v INT) USING DELTA")
    spark.sql("INSERT INTO dscv_flow VALUES (1, 10), (2, 20)")
    val create =
      "CREATE MATERIALIZED VIEW dscv_flow_v REFRESH POLICY INCREMENTAL AS SELECT k, v FROM dscv_flow WHERE v > 5"
    MvCommandHelper.withSessionConf(
      spark,
      Map(require -> "true", "spark.sql.parquet.outputTimestampType" -> "TIMESTAMP_MILLIS")
    ) {
      val plan   = explained(create)
      val source = plan.get("sources").get(0)
      source.get("name").asText() should endWith("dscv_flow")
      source.get("change_feed_mode").asText() shouldBe "cdf"
      source.get("skip_change_commits").asBoolean() shouldBe false
      approved(create)
      assertMvCorrect("dscv_flow_v", "SELECT k, v FROM dscv_flow WHERE v > 5")
      spark.sql("INSERT INTO dscv_flow VALUES (3, 30)")
      val refresh = "REFRESH MATERIALIZED VIEW dscv_flow_v"
      unapproved(refresh) should include("Missing Delta input scope approval")
      approved(refresh)
      assertMvCorrect("dscv_flow_v", "SELECT k, v FROM dscv_flow WHERE v > 5")
    }
    // Without the setting, the same view refreshes as before.
    spark.sql("INSERT INTO dscv_flow VALUES (4, 40)")
    refreshMv("dscv_flow_v")
    assertMvCorrect("dscv_flow_v", "SELECT k, v FROM dscv_flow WHERE v > 5")
  }

  it("refuses, naming the input, the reason and the remedy, a read no scope describes") {
    sql("CREATE TABLE dscv_full (k INT, v INT) USING DELTA")
    spark.sql("INSERT INTO dscv_full VALUES (1, 1)")
    spark.sql("INSERT INTO dscv_full VALUES (2, 2)")
    val full = "CREATE MATERIALIZED VIEW dscv_full_v REFRESH POLICY FULL AS SELECT k, v FROM dscv_full"
    val pinned =
      "CREATE MATERIALIZED VIEW dscv_pin_v REFRESH POLICY INCREMENTAL AS SELECT k, v FROM dscv_full VERSION AS OF 1"
    scoped {
      Seq(full -> "REFRESH POLICY FULL", pinned -> "at a pinned version").foreach { case (statement, why) =>
        withClue(s"$why: ") {
          Seq(
            intercept[IllegalArgumentException](DeltaInputPlan.explain(spark, statement)).getMessage,
            unapproved(statement)
          ).foreach { message =>
            message should include("Delta input scope unavailable")
            message should include("dscv_full")
            message should include(why)
            message should include(s"unset $require")
          }
        }
      }
      exists("dscv_full_v") shouldBe false
    }
    // An existing FULL view keeps refreshing without the setting, and is refused with it.
    spark.sql(full).collect()
    scoped(unapproved("REFRESH MATERIALIZED VIEW dscv_full_v") should include("REFRESH POLICY FULL"))
    // A pinned view's source advance is the refresh it runs: explain and the statement refuse it alike.
    spark.sql(pinned).collect()
    val advance = "ALTER MATERIALIZED VIEW dscv_pin_v ADVANCE SOURCE VERSIONS (dscv_full = 2)"
    scoped {
      Seq(intercept[IllegalArgumentException](DeltaInputPlan.explain(spark, advance)).getMessage, unapproved(advance))
        .foreach(_ should include("at a pinned version"))
    }
  }

  it("approves a changed CREATE OR REPLACE and an IF NOT EXISTS that declares a key before either writes") {
    sql("CREATE TABLE dscv_redef (k INT, v INT) USING DELTA")
    spark.sql("INSERT INTO dscv_redef VALUES (1, 1), (2, 2)")
    def body(floor: Int): String = s"SELECT k, v FROM dscv_redef WHERE v > $floor"
    def view(verb: String, floor: Int, properties: String = ""): String =
      s"$verb dscv_redef_v ${properties}REFRESH POLICY INCREMENTAL AS ${body(floor)}"
    def key: Option[String] =
      MvCatalog.lookup(spark, TableIdentifier("dscv_redef_v")).get.properties.get("openivm.contract.uniqueKey")
    scoped {
      approved(view("CREATE MATERIALIZED VIEW", 0))
      val changed = view("CREATE OR REPLACE MATERIALIZED VIEW", 1)
      unapproved(changed) should include("Missing Delta input scope approval")
      assertMvCorrect("dscv_redef_v", body(0))
      approved(changed)
      assertMvCorrect("dscv_redef_v", body(1))
      val keyed =
        view("CREATE MATERIALIZED VIEW IF NOT EXISTS", 1, """TBLPROPERTIES ('openivm.contract.uniqueKey'='["k"]') """)
      unapproved(keyed) should include("Missing Delta input scope approval")
      key shouldBe None
      approved(keyed)
      key shouldBe Some("""["k"]""")
    }
  }

  it("approves an unchanged CREATE OR REPLACE and a policy switch before either writes") {
    sql("CREATE TABLE dscv_switch (k INT, v INT) USING DELTA")
    spark.sql("INSERT INTO dscv_switch VALUES (1, 1)")
    val body = "SELECT k, v FROM dscv_switch"
    def meta = MvCatalog.lookup(spark, TableIdentifier("dscv_switch_v")).get
    scoped {
      approved(s"CREATE MATERIALIZED VIEW dscv_switch_v REFRESH POLICY INCREMENTAL AS $body")
      val table = meta.properties(MvMetadata.TargetDeltaTableIdKey)
      spark.sql("INSERT INTO dscv_switch VALUES (2, 2)")
      Seq(
        s"CREATE OR REPLACE MATERIALIZED VIEW dscv_switch_v REFRESH POLICY INCREMENTAL STRICT AS $body" ->
          RefreshPolicy.IncrementalStrict,
        "ALTER MATERIALIZED VIEW dscv_switch_v SET REFRESH POLICY INCREMENTAL" -> RefreshPolicy.Incremental
      ).foreach { case (statement, switched) =>
        val before = meta.refreshPolicy
        unapproved(statement) should include("Missing Delta input scope approval")
        meta.refreshPolicy shouldBe before
        approved(statement)
        meta.refreshPolicy shouldBe switched
        meta.properties(MvMetadata.TargetDeltaTableIdKey) shouldBe table
      }
      // A switch changes only the policy; the next refresh applies the rows written before it.
      approved("REFRESH MATERIALIZED VIEW dscv_switch_v")
      assertMvCorrect("dscv_switch_v", body)
    }
  }

  it("reads a blank setting as unset and refuses any other value but true or false") {
    sql("CREATE TABLE dscv_flag (k INT) USING DELTA")
    spark.sql("INSERT INTO dscv_flag VALUES (1)")
    val create = "CREATE MATERIALIZED VIEW dscv_flag_v REFRESH POLICY INCREMENTAL AS SELECT k FROM dscv_flag"
    spark.conf.set(require, "")
    try {
      explained(create).get("requires_scope").asBoolean() shouldBe false
      spark.sql(create).collect()
      exists("dscv_flag_v") shouldBe true
      spark.conf.set(require, "maybe")
      intercept[IllegalArgumentException](
        spark.sql("REFRESH MATERIALIZED VIEW dscv_flag_v").collect()
      ).getMessage should
        include(s"$require must be true or false")
    } finally spark.conf.unset(require)
  }
}
