package org.openivm.spark.parity

import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{
  FeatureGate,
  MvCatalog,
  RefreshProfileCatalog,
  RefreshTypeCode,
  StagingCatalog,
  StagingDelta
}
import org.openivm.spark.parity.base.InterceptMode

/** Intercept-mode entry point for [[ChainedGroupRecomputeCascadeScenarios]]. */
class ChainedGroupRecomputeCascadeSpec extends ChainedGroupRecomputeCascadeScenarios with InterceptMode {
  override protected def extraSparkConf: Map[String, String] =
    super.extraSparkConf ++ Map(
      FeatureGate.ProfileRefreshKey                             -> "true",
      "spark.openivm.refresh.signedGroupApply.enabled"          -> "true",
      "spark.openivm.refresh.reuseSignedGroupCascade.enabled"   -> "true",
      "spark.openivm.refresh.appendDistinctUnion.enabled"       -> "true",
      "spark.openivm.refresh.appendSignedDistinctUnion.enabled" -> "true"
    )

  it("reuses the signed group cascade for one target write across successive strict refreshes") {
    sql("CREATE TABLE cgrc_signed_src (region STRING, amount INT) USING DELTA")
    sql("INSERT INTO cgrc_signed_src VALUES (NULL, 10), ('removed', 20), ('untouched', 40), ('unchanged', 50)")
    val query = "SELECT region, SUM(DISTINCT amount) AS amount FROM cgrc_signed_src GROUP BY region"
    val hash  = "0123456789abcdef0123456789abcdef"
    val props = s"TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash')"
    sql(s"CREATE MATERIALIZED VIEW cgrc_signed $props REFRESH POLICY INCREMENTAL STRICT AS $query")
    sql(
      s"CREATE MATERIALIZED VIEW cgrc_signed_leaf $props REFRESH POLICY INCREMENTAL STRICT AS " +
        "SELECT region, amount FROM cgrc_signed"
    )
    mvRefreshType("cgrc_signed") shouldBe RefreshTypeCode.GroupRecompute

    def refreshAndCheck(): Unit = {
      val receipt = sql(s"REFRESH MATERIALIZED VIEW cgrc_signed EXPECT QUERY HASH '$hash' IF EXISTS").head()
      receipt.getAs[String]("outcome") shouldBe "incremental_executed"
      val id         = receipt.getAs[String]("refresh_id")
      val statements = sql("SHOW OPENIVM QUERY LOG").collect().filter(_.getString(0) == id).map(_.getString(9))
      withClue(statements.mkString("\n")) {
        statements.count(s => s.startsWith("MERGE INTO") && s.contains("d.added IS NULL")) shouldBe 1
        statements.count(s => s.startsWith("INSERT INTO") && s.contains("FROM openivm_new_cgrc_signed")) shouldBe 0
      }
      refreshChain("cgrc_signed_leaf")
      assertMvCorrect("cgrc_signed", query)
      assertMvCorrect("cgrc_signed_leaf", query)
    }

    sql("DELETE FROM cgrc_signed_src WHERE region = 'removed'")
    sql("INSERT INTO cgrc_signed_src VALUES (NULL, 30), ('created', 60), ('unchanged', 50)")
    refreshAndCheck()

    sql("DELETE FROM cgrc_signed_src WHERE amount = 30")
    sql("INSERT INTO cgrc_signed_src VALUES ('removed', 25)")
    refreshAndCheck()
  }

  it("fuses signed group replacement after a native current snapshot") {
    sql("CREATE TABLE cgrc_aggregate_events (id INT, code STRING, severity STRING) USING DELTA")
    sql("CREATE TABLE cgrc_aggregate_lookup (id INT, region STRING) USING DELTA")
    sql("INSERT INTO cgrc_aggregate_events VALUES (1, ' Code ', 'Warning'), (2, 'Gone', 'Blocker'), (3, 'New', 'Info')")
    sql("INSERT INTO cgrc_aggregate_lookup VALUES (1, NULL), (2, 'old')")
    val query =
      """WITH latest_issues AS (
        |  SELECT l.region, LOWER(TRIM(e.code)) AS code, e.severity
        |  FROM cgrc_aggregate_events e JOIN cgrc_aggregate_lookup l ON e.id = l.id
        |  WHERE e.code IS NOT NULL
        |)
        |SELECT region, code, MAX(CASE WHEN severity = 'Issue' THEN 'Blocker' ELSE severity END) AS severity,
        |       CAST(COUNT(*) AS INT) AS issue_count
        |FROM latest_issues GROUP BY region, code""".stripMargin
    val hash  = "0123456789abcdef0123456789abcdef"
    val props = s"TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash')"
    sql(s"CREATE MATERIALIZED VIEW cgrc_aggregate $props REFRESH POLICY INCREMENTAL STRICT AS $query")
    sql(
      "CREATE MATERIALIZED VIEW cgrc_aggregate_leaf REFRESH POLICY INCREMENTAL STRICT AS SELECT * FROM cgrc_aggregate"
    )
    mvRefreshType("cgrc_aggregate") shouldBe RefreshTypeCode.AggregateGroup

    sql("DELETE FROM cgrc_aggregate_lookup WHERE id = 2")
    sql("INSERT INTO cgrc_aggregate_lookup VALUES (3, 'new')")
    sql("INSERT INTO cgrc_aggregate_events VALUES (1, 'CODE', 'Blocker')")
    val receipt = sql(s"REFRESH MATERIALIZED VIEW cgrc_aggregate EXPECT QUERY HASH '$hash' IF EXISTS").head()
    receipt.getAs[String]("outcome") shouldBe "incremental_executed"
    val id         = receipt.getAs[String]("refresh_id")
    val statements = sql("SHOW OPENIVM QUERY LOG").collect().filter(_.getString(0) == id).map(_.getString(9))
    withClue(statements.mkString("\n")) {
      statements.count(s => s.startsWith("MERGE INTO") && s.contains("d.added IS NULL")) shouldBe 1
      statements.exists(s =>
        s.startsWith("INSERT INTO") && s.contains("FROM openivm_new_cgrc_aggregate")
      ) shouldBe false
    }
    val steps = RefreshProfileCatalog.scanAll(spark).filter(_.refreshId == id)
    withClue(statements.mkString("\n")) {
      steps.exists(_.stepName == "signed_group_apply_native_snapshot") shouldBe true
    }
    steps.exists(_.stepName == "public_signed_stage_reused") shouldBe true
    steps.exists(_.stepName == "public_projection_cascade") shouldBe false
    refreshMv("cgrc_aggregate_leaf")
    assertMvCorrect("cgrc_aggregate", query)
    assertMvCorrect("cgrc_aggregate_leaf", query)
  }

  it("maintains DISTINCT over UNION ALL from append rows and repairs later retractions") {
    sql("CREATE TABLE cgrc_union_left (region STRING, amount INT) USING DELTA")
    sql("CREATE TABLE cgrc_union_right (region STRING, amount INT) USING DELTA")
    sql("INSERT INTO cgrc_union_left VALUES ('persist', 10), (NULL, 20)")
    sql("INSERT INTO cgrc_union_right VALUES ('persist', 10), ('removed', 40)")
    val query = "WITH candidates AS (SELECT region, amount FROM cgrc_union_left UNION ALL " +
      "SELECT region, amount FROM cgrc_union_right), unique_rows AS " +
      "(SELECT DISTINCT upper(region) AS region, amount FROM candidates) SELECT * FROM unique_rows"
    val hash  = "0123456789abcdef0123456789abcdef"
    val props = s"TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash')"
    sql(s"CREATE MATERIALIZED VIEW cgrc_union $props REFRESH POLICY INCREMENTAL STRICT AS $query")
    sql(
      s"CREATE MATERIALIZED VIEW cgrc_union_leaf $props REFRESH POLICY INCREMENTAL STRICT AS " +
        "SELECT region, amount FROM cgrc_union"
    )
    mvRefreshType("cgrc_union") shouldBe RefreshTypeCode.GroupRecompute

    def refreshAndCheck(append: Boolean): Unit = {
      val receipt = sql(s"REFRESH MATERIALIZED VIEW cgrc_union EXPECT QUERY HASH '$hash' IF EXISTS").head()
      receipt.getAs[String]("outcome") shouldBe "incremental_executed"
      val id         = receipt.getAs[String]("refresh_id")
      val statements = sql("SHOW OPENIVM QUERY LOG").collect().filter(_.getString(0) == id).map(_.getString(9))
      withClue(statements.mkString("\n")) {
        statements.exists(_.contains("openivm_append_union_")) shouldBe append
        if (append) statements.count(_.startsWith("MERGE INTO")) shouldBe 0
      }
      refreshChain("cgrc_union_leaf")
      assertMvCorrect("cgrc_union", query)
      assertMvCorrect("cgrc_union_leaf", query)
    }

    sql("INSERT INTO cgrc_union_left VALUES ('new', 30), (NULL, 20)")
    sql("INSERT INTO cgrc_union_right VALUES ('NEW', 30), ('persist', 10)")
    refreshAndCheck(append = true)

    sql("DELETE FROM cgrc_union_right WHERE region IN ('persist', 'removed')")
    refreshAndCheck(append = false)
  }

  it("appends from a positive signed UNION input and repairs the same input after a retraction") {
    sql("CREATE TABLE cgrc_signed_union_events (region STRING, amount INT) USING DELTA")
    sql("CREATE TABLE cgrc_signed_union_reference (region STRING, amount INT) USING DELTA")
    sql("INSERT INTO cgrc_signed_union_events VALUES ('persist', 10), (NULL, 20)")
    sql("INSERT INTO cgrc_signed_union_reference VALUES ('PERSIST', 10)")
    val sourceQuery = "SELECT DISTINCT region, amount FROM cgrc_signed_union_events"
    sql(s"CREATE MATERIALIZED VIEW cgrc_signed_union_input REFRESH POLICY INCREMENTAL STRICT AS $sourceQuery")
    val view     = "cgrc_signed_union"
    val consumer = "cgrc_signed_union_consumer"
    val query = "WITH candidates AS (SELECT region, amount FROM cgrc_signed_union_input UNION ALL " +
      "SELECT region, amount FROM cgrc_signed_union_reference), unique_rows AS " +
      "(SELECT DISTINCT upper(region) AS region, amount FROM candidates) SELECT * FROM unique_rows"
    val hash  = "0123456789abcdef0123456789abcdef"
    val props = s"TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash')"
    sql(s"CREATE MATERIALIZED VIEW $view $props REFRESH POLICY INCREMENTAL STRICT AS $query")
    sql(s"CREATE MATERIALIZED VIEW $consumer REFRESH POLICY INCREMENTAL STRICT AS SELECT * FROM $view")
    val sources = MvCatalog.lookup(spark, TableIdentifier(view)).getOrElse(fail(s"missing $view")).sourceTables

    def refreshAndCheck(append: Boolean): Unit = {
      refreshMv("cgrc_signed_union_input")
      val staged = StagingCatalog.collectFor(spark, view, sources)
      val signed = staged.filter(_.opType == StagingDelta.OpTypes.MvViewDelta)
      signed should have size 1
      val retractions = spark.read
        .format("delta")
        .load(signed.head.stagingPath)
        .where("openivm_multiplicity < 0")
        .take(1)
      retractions.isEmpty shouldBe append
      val receipt = sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()
      receipt.getAs[String]("outcome") shouldBe "incremental_executed"
      val id         = receipt.getAs[String]("refresh_id")
      val statements = sql("SHOW OPENIVM QUERY LOG").collect().filter(_.getString(0) == id).map(_.getString(9))
      withClue(statements.mkString("\n")) {
        statements.exists(_.contains("openivm_append_union_")) shouldBe append
      }
      refreshMv(consumer)
      assertMvCorrect(view, query)
      assertMvCorrect(consumer, query)
    }

    sql("INSERT INTO cgrc_signed_union_events VALUES ('new', 30), ('NEW', 30), (NULL, 30)")
    sql("INSERT INTO cgrc_signed_union_reference VALUES ('extra', 40)")
    refreshAndCheck(append = true)
    sql("DELETE FROM cgrc_signed_union_events WHERE amount = 30")
    refreshAndCheck(append = false)
  }
}
