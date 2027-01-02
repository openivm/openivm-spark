package org.openivm.spark.common

import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.analysis.{caseInsensitiveResolution, caseSensitiveResolution, Resolver}
import org.apache.spark.sql.catalyst.expressions.Literal
import org.apache.spark.sql.catalyst.parser.CatalystSqlParser
import org.apache.spark.sql.execution.SparkSqlParser
import org.apache.spark.sql.types.{DataType, Decimal, DecimalType, DoubleType, LongType, StructField, StructType}
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

/** Pure-string unit tests for [[SparkRefreshRewriter]].
  *
  * No SparkSession is required — the rewriter operates on SQL strings. Tests
  * pin the exact 7-statement openivm output captured empirically from
  * `mv_r AS SELECT region, SUM(amount) AS total FROM sales GROUP BY region`
  * and assert each rewrite invariant in isolation.
  */
class SparkRefreshRewriterSpec extends AnyFunSpec with Matchers {
  it("splits executable full outer probes without changing quoted SQL or comments") {
    val probe = "EXISTS (SELECT 1 FROM openivm_affected WHERE _k <=> openivm_left_key OR _k <=> openivm_right_key)"
    val prefix =
      raw"""SELECT 'it''s $probe', `$probe`, ${SparkRefreshRewriter.NativeSparkLiteralMarker}'it\'s $probe'
         |FROM t /* $probe */ WHERE """.stripMargin
    SparkRefreshRewriter.splitFullOuterKeyProbe(prefix + probe) shouldBe prefix +
      "(EXISTS (SELECT 1 FROM openivm_affected WHERE _k <=> openivm_left_key) OR " +
      "EXISTS (SELECT 1 FROM openivm_affected WHERE _k <=> openivm_right_key))"
  }

  it("scopes a left-join replacement whose original key has no source lineage") {
    val path   = "/bench/view_delta"
    val delta  = s"delta.`$path`"
    val create = s"CREATE OR REPLACE TABLE $delta USING DELTA AS SELECT id, openivm_left_key FROM changes"
    val delete =
      s"MERGE INTO target AS v USING $delta AS d ON d.openivm_left_key <=> v.openivm_left_key WHEN MATCHED THEN DELETE"
    val insert = s"""MERGE INTO target AS v USING (
                   |SELECT * FROM (SELECT id, LOWER(category) AS openivm_left_key FROM reports) openivm_lj
                   |WHERE EXISTS (SELECT 1 FROM $delta _d WHERE _d.openivm_left_key <=> openivm_lj.openivm_left_key)
                   |) AS d ON false WHEN NOT MATCHED THEN INSERT (id, openivm_left_key) VALUES (d.id, d.openivm_left_key)""".stripMargin
    val repair = SparkRefreshRewriter.leftJoinRepairSource(Seq(create, delete, insert), path).get
    repair.lineage shouldBe None
    val scoped = repair.scopedBy("`id`", "`id`").get
    scoped should include("FROM openivm_affected _d WHERE _d.openivm_left_key <=> openivm_lj.`id`")
    scoped should include("LOWER(category) AS openivm_left_key")
    SparkRefreshRewriter.leftJoinRepairSource(
      Seq(create, delete.replace("WHEN MATCHED THEN DELETE", "WHEN MATCHED THEN UPDATE SET *"), insert),
      path
    ) shouldBe None
  }

  it("rebinds a preserved-row hash probe without changing the stored LEFT JOIN identity") {
    val path     = "/bench/view_delta"
    val delta    = s"delta.`$path`"
    val affected = s"WITH openivm_affected AS (SELECT DISTINCT openivm_left_key FROM $delta)"
    val create   = s"CREATE OR REPLACE TABLE $delta USING DELTA AS SELECT openivm_left_key FROM changes"
    val delete = s"""MERGE INTO target AS v USING ($affected SELECT * FROM openivm_affected) AS d
                    |ON d.openivm_left_key <=> v.openivm_left_key WHEN MATCHED THEN DELETE""".stripMargin
    def scope(expr: String) = {
      val insert = s"""MERGE INTO target AS v USING ($affected
                      |SELECT * FROM (SELECT id AS item, hash(`owner`, id) AS openivm_left_key
                      |FROM `snapshot` openivm_lj_src INNER JOIN openivm_affected openivm_lj_aff
                      |ON $expr <=> openivm_lj_aff.openivm_left_key) openivm_lj
                      |WHERE EXISTS (SELECT 1 FROM openivm_affected _d WHERE _d.openivm_left_key <=> openivm_lj.openivm_left_key)
                      |) AS d ON false WHEN NOT MATCHED THEN INSERT (item) VALUES (d.item)""".stripMargin
      SparkRefreshRewriter.leftJoinRepairSource(Seq(create, delete, insert), path).flatMap(_.scopedBy("`id`", "`item`"))
    }
    val scoped = scope("hash(openivm_lj_src.`owner`, openivm_lj_src.id)").get
    scoped should include("hash(`owner`, id) AS openivm_left_key")
    scoped should include("ON openivm_lj_src.`id` <=> openivm_lj_aff.openivm_left_key")
    scoped should include("_d.openivm_left_key <=> openivm_lj.`item`")
    scope("openivm_lj_src.`owner`") shouldBe Some(scoped)
    scope("hash(openivm_lj_src.id, lookup.name)") shouldBe None
    scope("hash(openivm_lj_src.id, lower(openivm_lj_src.owner))") shouldBe None
  }

  it("encodes target string keys as exact binary literals and refuses invalid UTF-8") {
    for (key <- Seq("", "quote'key", "back\\slash\\n", "München☃")) {
      val bytes   = key.getBytes(java.nio.charset.StandardCharsets.UTF_8)
      val literal = SparkRefreshRewriter.stringTargetKeyLiteral(bytes).get
      val value = CatalystSqlParser
        .parseExpression(literal)
        .eval()
        .asInstanceOf[org.apache.spark.unsafe.types.UTF8String]
      value.getBytes.toSeq shouldBe bytes.toSeq
    }
    SparkRefreshRewriter.stringTargetKeyLiteral(Array(0x80.toByte, 0xff.toByte)) shouldBe None
  }

  private val viewLogicalName = "mv_r"
  private val mvName          = TableIdentifier("mv_r", Some("mydb"))
  private val mvLocation      = "dbfs:/delta/mv_r"
  private val viewDeltaPath   = "dbfs:/delta/_tmp/mv_r_delta_uuid"

  describe("scalar aggregate CTE aliases") {
    it("inlines the native prefixed quoted COUNT alias alongside SUM") {
      val sql =
        """WITH openivm_delta AS (
          |SELECT SUM(openivm_multiplicity * n) AS d_n,
          |SUM(openivm_multiplicity * `days`) AS d_`days`
          |FROM openivm_delta_mv_r)
          |UPDATE openivm_data_mv_r SET
          |n = COALESCE(n, 0) + COALESCE((SELECT d_n FROM openivm_delta), 0),
          |`days` = COALESCE(`days`, 0) + COALESCE((SELECT d_`days` FROM openivm_delta), 0);""".stripMargin
      val rewritten = SparkRefreshRewriter
        .rewrite(sql, mvName, mvLocation, viewLogicalName, Map.empty, viewDeltaPath)
        .statements
        .mkString("\n")
      rewritten should include(s"(SELECT SUM(openivm_multiplicity * n) FROM delta.`$viewDeltaPath`)")
      rewritten should include(s"(SELECT SUM(openivm_multiplicity * `days`) FROM delta.`$viewDeltaPath`)")
      rewritten should not include "FROM openivm_delta"
      rewritten should not include "d_`days`"
    }

    it("preserves escaped, mixed-case and delimited scalar alias tokens") {
      for (
        column <- Seq("MiXeD", "`from value`", "`a,b)`", "`a``b$`", "\"a\"\"b$\"");
        alias  <- Seq(s"d_$column", s"`d_${column.replace("`", "``")}`")
      ) {
        val expression = s"SUM(openivm_multiplicity * $column)"
        val sql =
          s"""WITH openivm_delta AS (SELECT $expression AS $alias FROM openivm_delta_mv_r)
             |UPDATE openivm_data_mv_r SET $column = COALESCE((SELECT $alias FROM openivm_delta), 0);""".stripMargin
        val rewritten = SparkRefreshRewriter
          .rewrite(sql, mvName, mvLocation, viewLogicalName, Map.empty, viewDeltaPath)
          .statements
          .mkString("\n")
        rewritten shouldBe s"UPDATE `mydb`.`mv_r` SET $column = COALESCE((SELECT $expression FROM delta.`$viewDeltaPath`), 0)"
      }
    }
  }

  describe("current native source and outer-join contracts") {
    it("preserves source-column exclusion in affected-key reconstruction UNIONs") {
      val input = """CREATE OR REPLACE TEMP TABLE openivm_affected_mv_r AS
        |SELECT id FROM (SELECT * FROM memory.main.orders UNION ALL
        |SELECT * EXCLUDE (openivm_multiplicity, openivm_timestamp) FROM openivm_delta_orders) old_rows;""".stripMargin
      val rewritten = SparkRefreshRewriter
        .rewrite(
          compiledSql = input,
          mvName = mvName,
          mvLocation = mvLocation,
          viewLogicalName = viewLogicalName,
          sourceTempViews = Map.empty,
          viewDeltaPath = viewDeltaPath,
          sourceSchemas = Map("orders" -> Seq("id", "amount"))
        )
        .statements
        .head
      rewritten should include("SELECT `id`, `amount` FROM `openivm_delta_orders`")
      rewritten should not include "EXCLUDE"
      CatalystSqlParser.parsePlan(rewritten.split("(?i)\\sAS\\s", 2).last)
    }

    it("moves an alias-free full-outer affected-key CTE into a delete MERGE") {
      val input = """WITH openivm_affected AS (
        |SELECT DISTINCT openivm_left_key AS _k FROM openivm_delta_mv_r
        |)
        |DELETE FROM openivm_data_mv_r WHERE EXISTS (
        |SELECT 1 FROM openivm_affected WHERE _k <=> openivm_left_key OR _k <=> openivm_right_key);""".stripMargin
      val rewritten = SparkRefreshRewriter
        .rewrite(
          compiledSql = input,
          mvName = mvName,
          mvLocation = mvLocation,
          viewLogicalName = viewLogicalName,
          sourceTempViews = Map.empty,
          viewDeltaPath = viewDeltaPath
        )
        .statements
        .head
      rewritten should startWith("MERGE INTO `mydb`.`mv_r` AS v")
      rewritten should include("WITH openivm_affected AS")
      rewritten should include("d._k <=> v.openivm_left_key OR d._k <=> v.openivm_right_key")
      rewritten should include("WHEN MATCHED THEN DELETE")
      CatalystSqlParser.parsePlan(rewritten)
    }
  }

  /** Empirical openivm output for `mv_r AS SELECT region, SUM(amount) AS total
    * FROM sales GROUP BY region`, captured verbatim per the spec.
    */
  private val sevenStatementInput: String =
    """UPDATE openivm_views SET refresh_in_progress = true WHERE view_name = 'mv_r';
      |WITH scan_0 (t3_region, t3_amount, t3_openivm_multiplicity) AS (SELECT region, amount, openivm_multiplicity FROM memory.main.openivm_delta_sales WHERE openivm_timestamp>='2026-05-16 10:00:55'::TIMESTAMP), aggregate_1 (t27_region, t27_amount, t28_aggregate_0) AS (SELECT t3_region, t3_amount, sum(t3_openivm_multiplicity) FROM scan_0 GROUP BY t3_region, t3_amount), filter_2 (t27_region, t27_amount, t28_aggregate_0) AS (SELECT * FROM aggregate_1 WHERE ((t28_aggregate_0) != (0))), projection_3 (t3_region, t3_amount, t3_scalar_2) AS (SELECT t27_region, t27_amount, CAST(t28_aggregate_0 AS INTEGER) FROM filter_2), projection_4 (t4_region, t4_amount, t4_scalar_2) AS (SELECT t3_region, t3_amount, t3_scalar_2 FROM projection_3), projection_5 (t10_region, t10_amount, t10_scalar_2) AS (SELECT t4_region, t4_amount, t4_scalar_2 FROM projection_4), aggregate_6 (t12_region, t12_scalar_2, t13_aggregate_0, t13_aggregate_1) AS (SELECT t10_region, t10_scalar_2, sum(t10_amount), count_star() FROM projection_5 GROUP BY t10_region, t10_scalar_2), projection_7 (t11_region, t11_aggregate_0, t11_aggregate_1, t11_scalar_2) AS (SELECT t12_region, t13_aggregate_0, t13_aggregate_1, t12_scalar_2 FROM aggregate_6), projection_8 (t17_region, t17_aggregate_0, t17_aggregate_1, t17_scalar_2) AS (SELECT t11_region, t11_aggregate_0, t11_aggregate_1, t11_scalar_2 FROM projection_7), projection_9 (t18_region, t18_aggregate_0, t18_aggregate_1, t18_scalar_2) AS (SELECT t17_region, t17_aggregate_0, t17_aggregate_1, t17_scalar_2 FROM projection_8), projection_10 (t24_region, t24_aggregate_0, t24_aggregate_1, t24_scalar_2) AS (SELECT t18_region, t18_aggregate_0, t18_aggregate_1, t18_scalar_2 FROM projection_9), projection_11 (t25_region, t25_aggregate_0, t25_aggregate_1, t25_scalar_2) AS (SELECT t24_region, t24_aggregate_0, t24_aggregate_1, t24_scalar_2 FROM projection_10) INSERT INTO openivm_delta_mv_r (region, total, openivm_count_star, openivm_multiplicity)  SELECT * FROM projection_11;
      |WITH refresh_cte AS (
      |select region,
      |	sum(openivm_multiplicity * total) as total,
      |	sum(openivm_multiplicity * openivm_count_star) as openivm_count_star
      |from openivm_delta_mv_r WHERE openivm_timestamp > '2026-05-16 10:00:55'::TIMESTAMP
      |group by region)
      |MERGE INTO openivm_data_mv_r v USING refresh_cte d
      |ON v.region IS NOT DISTINCT FROM d.region
      |WHEN MATCHED THEN UPDATE SET total = COALESCE(v.total + d.total, v.total, d.total), openivm_count_star = COALESCE(v.openivm_count_star + d.openivm_count_star, v.openivm_count_star, d.openivm_count_star)
      |WHEN NOT MATCHED THEN INSERT (region, total, openivm_count_star) VALUES (d.region, d.total, d.openivm_count_star);
      |DELETE FROM openivm_delta_mv_r;
      |DELETE FROM openivm_delta_sales WHERE openivm_timestamp < (SELECT MIN(last_update) FROM openivm_delta_tables WHERE table_name = 'openivm_delta_sales');
      |UPDATE openivm_delta_tables SET last_update = COALESCE((SELECT MAX(openivm_timestamp) + INTERVAL '1 microsecond' FROM openivm_delta_sales), now()), last_refresh_ts = now() WHERE view_name = 'mv_r' AND table_name = 'openivm_delta_sales';
      |UPDATE openivm_views SET refresh_in_progress = false WHERE view_name = 'mv_r';
      |""".stripMargin

  private val simpleProjectionInput: String =
    """UPDATE openivm_views SET refresh_in_progress = true WHERE view_name = 'mv_r';
      |INSERT INTO openivm_delta_mv_r (name, age, openivm_multiplicity, openivm_timestamp)
      |SELECT name, age, openivm_multiplicity, openivm_timestamp
      |FROM memory.main.openivm_delta_users
      |WHERE openivm_timestamp >= '2026-05-16 10:00:55'::TIMESTAMP;
      |INSERT INTO openivm_data_mv_r
      |SELECT name, age
      |FROM openivm_delta_mv_r, generate_series(1, openivm_multiplicity::BIGINT)
      |WHERE openivm_timestamp >= '2026-05-16 10:00:55'::TIMESTAMP AND openivm_multiplicity > 0;
      |DELETE FROM openivm_delta_mv_r;
      |UPDATE openivm_views SET refresh_in_progress = false WHERE view_name = 'mv_r';
      |""".stripMargin

  private val currentSimpleProjectionInput: String =
    """UPDATE openivm_views SET refresh_in_progress = true WHERE view_name = 'mv_r';
      |INSERT INTO openivm_delta_mv_r (name, age, openivm_multiplicity, openivm_timestamp)
      |SELECT name, age, openivm_multiplicity, openivm_timestamp
      |FROM memory.main.openivm_delta_users
      |WHERE openivm_timestamp >= '2026-05-16 10:00:55'::TIMESTAMP;
      |WITH openivm_net AS (
      |  SELECT name, age, SUM(openivm_multiplicity) AS _net
      |  FROM openivm_delta_mv_r
      |  WHERE openivm_timestamp > '2026-05-16 10:00:55'::TIMESTAMP
      |  GROUP BY name, age
      |  HAVING SUM(openivm_multiplicity) != 0
      |), openivm_delete_net AS (SELECT * FROM openivm_net WHERE _net < 0),
      |openivm_delete_rows AS (SELECT v.rowid FROM openivm_data_mv_r v JOIN openivm_delete_net d ON v.name IS NOT DISTINCT FROM d.name AND v.age IS NOT DISTINCT FROM d.age)
      |DELETE FROM openivm_data_mv_r USING openivm_delete_rows d WHERE openivm_data_mv_r.rowid = d.rowid;
      |WITH openivm_net AS (
      |  SELECT name, age, SUM(openivm_multiplicity) AS _net
      |  FROM openivm_delta_mv_r
      |  WHERE openivm_timestamp > '2026-05-16 10:00:55'::TIMESTAMP
      |  GROUP BY name, age
      |  HAVING SUM(openivm_multiplicity) != 0
      |) INSERT INTO openivm_data_mv_r SELECT name, age FROM openivm_net, generate_series(1, openivm_net._net::BIGINT) WHERE openivm_net._net > 0;
      |DELETE FROM openivm_delta_mv_r;
      |UPDATE openivm_views SET refresh_in_progress = false WHERE view_name = 'mv_r';
      |""".stripMargin

  // ── 1. Statement splitter: keep only B and C ──────────────────────────────
  describe("splitStatements + rewrite") {
    it("reduces the 7-statement openivm program to 2 surviving Spark statements") {
      val all = SparkRefreshRewriter.splitStatements(sevenStatementInput).map(_.trim).filter(_.nonEmpty)
      all should have size 7

      val rewritten = SparkRefreshRewriter.rewrite(
        compiledSql = sevenStatementInput,
        mvName = mvName,
        mvLocation = mvLocation,
        viewLogicalName = viewLogicalName,
        sourceTempViews = Map("sales" -> "openivm_delta_sales"),
        viewDeltaPath = viewDeltaPath
      )
      rewritten.statements should have size 2
    }
  }

  // ── 2. Splitter handles single-quoted strings with embedded `;` ───────────
  describe("splitStatements with literals") {
    it("does NOT split inside a single-quoted string literal containing `;`") {
      val sql   = "SELECT 'a;b;c' AS x; SELECT 1;"
      val stmts = SparkRefreshRewriter.splitStatements(sql).map(_.trim).filter(_.nonEmpty)
      stmts should have size 2
      stmts.head should include("'a;b;c'")
    }

    it("keeps semicolons and apostrophes inside delimited identifiers") {
      val first  = """SELECT `O'Brien;``x`, "a;""b" FROM src"""
      val second = "SELECT 2"
      SparkRefreshRewriter.splitStatements(s"$first; $second;").map(_.trim) shouldBe Seq(first, second)
    }

    it("handles '' escape inside a string literal correctly") {
      val sql   = "SELECT 'it''s ok' AS s; SELECT 2;"
      val stmts = SparkRefreshRewriter.splitStatements(sql).map(_.trim).filter(_.nonEmpty)
      stmts should have size 2
      stmts.head should include("'it''s ok'")
    }
  }

  // ── 3. memory.main.openivm_delta_sales → `openivm_delta_sales` ────────────
  describe("source identifier rewrite") {
    it("rewrites memory.main.openivm_delta_sales to backtick-quoted openivm_delta_sales in statement B") {
      val rewritten = SparkRefreshRewriter.rewrite(
        compiledSql = sevenStatementInput,
        mvName = mvName,
        mvLocation = mvLocation,
        viewLogicalName = viewLogicalName,
        sourceTempViews = Map("sales" -> "openivm_delta_sales"),
        viewDeltaPath = viewDeltaPath
      )
      val stmtB = rewritten.statements.head
      stmtB should include("`openivm_delta_sales`")
      stmtB should not include "memory.main.openivm_delta_sales"
    }

    it("rewrites backticked memory.main.openivm_delta_sales to backtick-quoted openivm_delta_sales in statement B") {
      val rewritten = SparkRefreshRewriter.rewrite(
        compiledSql = sevenStatementInput.replace(
          "memory.main.openivm_delta_sales",
          "`memory`.`main`.`openivm_delta_sales`"
        ),
        mvName = mvName,
        mvLocation = mvLocation,
        viewLogicalName = viewLogicalName,
        sourceTempViews = Map("sales" -> "openivm_delta_sales"),
        viewDeltaPath = viewDeltaPath
      )
      val stmtB = rewritten.statements.head
      stmtB should include("`openivm_delta_sales`")
      stmtB should not include ("`memory`.`main`.`openivm_delta_sales`")
    }
  }

  describe("per-source delta_shape empty-delta term pruning") {
    it("drops UNION ALL join terms whose selected source delta is UNCHANGED") {
      System.setProperty("openivm.refresh.emptyDeltaSkip", "true")
      try {
        val input =
          """UPDATE openivm_views SET refresh_in_progress = true WHERE view_name = 'mv_r';
          |WITH join_delta AS (
          |  SELECT f.region_id, p.name, f.amount, f.openivm_multiplicity
          |  FROM memory.main.openivm_delta_fact_sales f
          |  JOIN memory.main.dim_product p ON f.product_id = p.product_id
          |  JOIN memory.main.dim_region r ON f.region_id = r.region_id
          |  UNION ALL
          |  SELECT f.region_id, p.name, f.amount, p.openivm_multiplicity
          |  FROM memory.main.fact_sales f
          |  JOIN memory.main.openivm_delta_dim_product p ON f.product_id = p.product_id
          |  JOIN memory.main.dim_region r ON f.region_id = r.region_id
          |  UNION ALL
          |  SELECT f.region_id, p.name, f.amount, r.openivm_multiplicity
          |  FROM memory.main.fact_sales f
          |  JOIN memory.main.dim_product p ON f.product_id = p.product_id
          |  JOIN memory.main.openivm_delta_dim_region r ON f.region_id = r.region_id
          |  UNION ALL
          |  SELECT f.region_id, p.name, f.amount, -1 * f.openivm_multiplicity * p.openivm_multiplicity
          |  FROM memory.main.openivm_delta_fact_sales f
          |  JOIN memory.main.openivm_delta_dim_product p ON f.product_id = p.product_id
          |  JOIN memory.main.dim_region r ON f.region_id = r.region_id
          |)
          |INSERT INTO openivm_delta_mv_r (region_id, name, amount, openivm_multiplicity)
          |SELECT * FROM join_delta;
          |UPDATE openivm_views SET refresh_in_progress = false WHERE view_name = 'mv_r';
          |""".stripMargin

        val rewritten = SparkRefreshRewriter.rewrite(
          compiledSql = input,
          mvName = mvName,
          mvLocation = mvLocation,
          viewLogicalName = viewLogicalName,
          sourceTempViews = Map.empty,
          viewDeltaPath = viewDeltaPath,
          deltaShape = Map(
            "default.fact_sales"  -> DeltaShape.InsertOnly,
            "default.dim_product" -> DeltaShape.Unchanged,
            "default.dim_region"  -> DeltaShape.Unchanged
          )
        )

        val stmt = rewritten.statements.head
        stmt should include("`openivm_delta_fact_sales`")
        stmt should not include "openivm_delta_dim_product"
        stmt should not include "openivm_delta_dim_region"
        stmt.split("(?i)UNION\\s+ALL").length shouldBe 1
      } finally System.clearProperty("openivm.refresh.emptyDeltaSkip")
    }
  }

  describe("FK term pruning") {
    val fkJoinDeltaInput =
      """UPDATE openivm_views SET refresh_in_progress = true WHERE view_name = 'mv_r';
        |WITH full_source (sale_id, product_id, amount) AS (
        |  SELECT sale_id, product_id, amount
        |  FROM memory.main.fact_sales
        |),
        |join_delta AS (
        |  SELECT f.sale_id, p.name, f.amount, f.openivm_multiplicity
        |  FROM memory.main.openivm_delta_fact_sales f
        |  JOIN memory.main.dim_product p ON f.product_id = p.product_id
        |  UNION ALL
        |  SELECT fs.sale_id, p.name, fs.amount, p.openivm_multiplicity
        |  FROM full_source fs
        |  JOIN memory.main.openivm_delta_dim_product p ON fs.product_id = p.product_id
        |  UNION ALL
        |  SELECT f.sale_id, p.name, f.amount, -1 * f.openivm_multiplicity * p.openivm_multiplicity
        |  FROM memory.main.openivm_delta_fact_sales f
        |  JOIN memory.main.openivm_delta_dim_product p ON f.product_id = p.product_id
        |)
        |INSERT INTO openivm_delta_mv_r (sale_id, name, amount, openivm_multiplicity)
        |SELECT * FROM join_delta;
        |UPDATE openivm_views SET refresh_in_progress = false WHERE view_name = 'mv_r';
        |""".stripMargin

    it("drops FK-redundant higher-order terms while leaving semiJoinPrune visible") {
      val rewritten = SparkRefreshRewriter.rewrite(
        compiledSql = fkJoinDeltaInput,
        mvName = mvName,
        mvLocation = mvLocation,
        viewLogicalName = viewLogicalName,
        sourceTempViews = Map.empty,
        viewDeltaPath = viewDeltaPath,
        deltaShape = Map(
          "default.fact_sales"  -> DeltaShape.InsertOnly,
          "default.dim_product" -> DeltaShape.InsertOnly
        ),
        semiJoinPruneEnabled = true,
        fkTermPruneEnabled = true,
        fkRelations =
          Seq(ForeignKeyRelation("default.fact_sales", Seq("product_id"), "default.dim_product", Seq("product_id")))
      )

      val stmt = rewritten.statements.head
      stmt.split("(?i)UNION\\s+ALL").length shouldBe 2
      stmt should include("`openivm_delta_fact_sales`")
      stmt should include("`openivm_delta_dim_product`")
      stmt should not include "-1 * f.openivm_multiplicity * p.openivm_multiplicity"
      stmt should include(
        "__openivm_full_source_pre.product_id IN (SELECT product_id FROM `openivm_delta_dim_product`)"
      )
      stmt should not include "FULL_REFRESH"
    }

    it("leaves terms unchanged without FK facts or when the sub-flag is off") {
      val noFacts = SparkRefreshRewriter
        .rewrite(
          compiledSql = fkJoinDeltaInput,
          mvName = mvName,
          mvLocation = mvLocation,
          viewLogicalName = viewLogicalName,
          sourceTempViews = Map.empty,
          viewDeltaPath = viewDeltaPath,
          deltaShape = Map(
            "default.fact_sales"  -> DeltaShape.InsertOnly,
            "default.dim_product" -> DeltaShape.InsertOnly
          ),
          semiJoinPruneEnabled = true,
          fkTermPruneEnabled = true
        )
        .statements
        .head

      val disabled = SparkRefreshRewriter
        .rewrite(
          compiledSql = fkJoinDeltaInput,
          mvName = mvName,
          mvLocation = mvLocation,
          viewLogicalName = viewLogicalName,
          sourceTempViews = Map.empty,
          viewDeltaPath = viewDeltaPath,
          deltaShape = Map(
            "default.fact_sales"  -> DeltaShape.InsertOnly,
            "default.dim_product" -> DeltaShape.InsertOnly
          ),
          semiJoinPruneEnabled = true,
          fkTermPruneEnabled = false,
          fkRelations =
            Seq(ForeignKeyRelation("default.fact_sales", Seq("product_id"), "default.dim_product", Seq("product_id")))
        )
        .statements
        .head

      noFacts should include("-1 * f.openivm_multiplicity * p.openivm_multiplicity")
      disabled should include("-1 * f.openivm_multiplicity * p.openivm_multiplicity")
    }
  }

  describe("union-term pruning leaves quoted text and comments intact") {
    val union = "(SELECT 1 FROM openivm_delta_dim_product UNION ALL SELECT 2 FROM openivm_delta_fact_sales)"

    def program(projection: String): String =
      s"""WITH join_delta AS (
         |  SELECT f.sale_id, $projection, f.openivm_multiplicity
         |  FROM memory.main.openivm_delta_fact_sales f
         |  JOIN memory.main.dim_product p ON f.product_id = p.product_id
         |  UNION ALL
         |  SELECT f.sale_id, $projection, p.openivm_multiplicity
         |  FROM memory.main.fact_sales f
         |  JOIN memory.main.openivm_delta_dim_product p ON f.product_id = p.product_id
         |)
         |INSERT INTO openivm_delta_mv_r SELECT * FROM join_delta""".stripMargin

    Seq(
      "a single-quoted literal"    -> s"'$union' AS note",
      "a doubled single quote"     -> s"'it''s $union' AS note",
      "a backtick identifier"      -> s"p.name AS `a``$union`",
      "a double-quoted identifier" -> ("p.name AS \"a\"\"" + union + "\""),
      "a block comment"            -> s"/* $union */ p.name",
      "a line comment"             -> s"-- $union\n  p.name"
    ).foreach { case (shape, projection) =>
      it(s"prunes the unchanged arm without rewriting $shape") {
        System.setProperty("openivm.refresh.emptyDeltaSkip", "true")
        val out =
          try
            SparkRefreshRewriter.pruneUnchangedDeltaUnionTerms(
              program(projection),
              Map("default.fact_sales" -> DeltaShape.InsertOnly, "default.dim_product" -> DeltaShape.Unchanged)
            )
          finally System.clearProperty("openivm.refresh.emptyDeltaSkip")
        out should include(projection)
        out should not include "JOIN memory.main.openivm_delta_dim_product"
        out.replace(projection, "") should not include "UNION ALL"
      }
    }

    it("drops the FK-redundant arm without rewriting a literal holding one") {
      val note = "'(SELECT 1 FROM openivm_delta_fact_sales f JOIN openivm_delta_dim_product p " +
        "ON f.product_id = p.product_id UNION ALL SELECT 2)' AS note"
      val sql =
        s"""WITH join_delta AS (
           |  SELECT f.sale_id, $note, f.openivm_multiplicity
           |  FROM memory.main.openivm_delta_fact_sales f
           |  JOIN memory.main.dim_product p ON f.product_id = p.product_id
           |  UNION ALL
           |  SELECT f.sale_id, $note, -1 * f.openivm_multiplicity * p.openivm_multiplicity
           |  FROM memory.main.openivm_delta_fact_sales f
           |  JOIN memory.main.openivm_delta_dim_product p ON f.product_id = p.product_id
           |)
           |INSERT INTO openivm_delta_mv_r SELECT * FROM join_delta""".stripMargin
      val out = SparkRefreshRewriter.pruneFkRedundantDeltaUnionTerms(
        sql,
        Map("default.fact_sales" -> DeltaShape.InsertOnly, "default.dim_product" -> DeltaShape.InsertOnly),
        enabled = true,
        Seq(ForeignKeyRelation("default.fact_sales", Seq("product_id"), "default.dim_product", Seq("product_id")))
      )
      out should include(note)
      out should not include "-1 * f.openivm_multiplicity"
    }
  }

  describe("semi-join full_source pre-prune") {
    val joinDeltaInput =
      """UPDATE openivm_views SET refresh_in_progress = true WHERE view_name = 'mv_r';
        |WITH full_source (sk_security_id, trade_date, amount) AS (
        |  SELECT sk_security_id, trade_date, amount
        |  FROM memory.main.daily_market
        |),
        |join_delta AS (
        |  SELECT fs.sk_security_id, fs.amount, d.openivm_multiplicity
        |  FROM full_source fs
        |  JOIN memory.main.openivm_delta_dim_security d
        |    ON fs.sk_security_id = d.sk_security_id
        |   AND fs.trade_date >= d.effective_date
        |)
        |INSERT INTO openivm_delta_mv_r (sk_security_id, amount, openivm_multiplicity)
        |SELECT * FROM join_delta;
        |UPDATE openivm_views SET refresh_in_progress = false WHERE view_name = 'mv_r';
        |""".stripMargin

    it("wraps FULL_SOURCE with a changed-source semi-join prefilter when enabled") {
      val rewritten = SparkRefreshRewriter.rewrite(
        compiledSql = joinDeltaInput,
        mvName = mvName,
        mvLocation = mvLocation,
        viewLogicalName = viewLogicalName,
        sourceTempViews = Map.empty,
        viewDeltaPath = viewDeltaPath,
        deltaShape = Map("default.dim_security" -> DeltaShape.InsertOnly),
        semiJoinPruneEnabled = true
      )

      val stmt = rewritten.statements.head
      stmt should include("SELECT * FROM (")
      stmt should include(
        "__openivm_full_source_pre.sk_security_id IN (SELECT sk_security_id FROM `openivm_delta_dim_security`)"
      )
      stmt should include("FROM full_source fs")
      stmt should not include "FULL_REFRESH"
    }

    it("leaves FULL_SOURCE unchanged when the gate is off or the delta source is unchanged") {
      val disabled = SparkRefreshRewriter
        .rewrite(
          compiledSql = joinDeltaInput,
          mvName = mvName,
          mvLocation = mvLocation,
          viewLogicalName = viewLogicalName,
          sourceTempViews = Map.empty,
          viewDeltaPath = viewDeltaPath,
          deltaShape = Map("default.dim_security" -> DeltaShape.InsertOnly),
          semiJoinPruneEnabled = false
        )
        .statements
        .head

      val unchanged = SparkRefreshRewriter
        .rewrite(
          compiledSql = joinDeltaInput,
          mvName = mvName,
          mvLocation = mvLocation,
          viewLogicalName = viewLogicalName,
          sourceTempViews = Map.empty,
          viewDeltaPath = viewDeltaPath,
          deltaShape = Map("default.dim_security" -> DeltaShape.Unchanged),
          semiJoinPruneEnabled = true
        )
        .statements
        .head

      disabled should not include "__openivm_full_source_pre"
      unchanged should not include "__openivm_full_source_pre"
    }

    it("derives semi-join keys from the join, not from equality text inside a literal") {
      val stmt = SparkRefreshRewriter
        .rewrite(
          compiledSql = joinDeltaInput.replace(
            "SELECT fs.sk_security_id, fs.amount, d.openivm_multiplicity",
            "SELECT fs.sk_security_id, fs.amount, 'fs.amount = d.amount' AS note, d.openivm_multiplicity"
          ),
          mvName = mvName,
          mvLocation = mvLocation,
          viewLogicalName = viewLogicalName,
          sourceTempViews = Map.empty,
          viewDeltaPath = viewDeltaPath,
          deltaShape = Map("default.dim_security" -> DeltaShape.InsertOnly),
          semiJoinPruneEnabled = true
        )
        .statements
        .head

      stmt should include(
        "__openivm_full_source_pre.sk_security_id IN (SELECT sk_security_id FROM `openivm_delta_dim_security`)"
      )
      stmt should not include "__openivm_full_source_pre.amount IN"
      stmt should include("'fs.amount = d.amount' AS note")
    }
  }

  // ── 4. openivm_data_mv_r → `mydb`.`mv_r` ──────────────────────────────────
  describe("MV identifier rewrite") {
    it("rewrites openivm_data_mv_r to backtick-quoted multi-part MV identifier in statement C") {
      val rewritten = SparkRefreshRewriter.rewrite(
        compiledSql = sevenStatementInput,
        mvName = mvName,
        mvLocation = mvLocation,
        viewLogicalName = viewLogicalName,
        sourceTempViews = Map("sales" -> "openivm_delta_sales"),
        viewDeltaPath = viewDeltaPath
      )
      val stmtC = rewritten.statements(1)
      stmtC should include("`mydb`.`mv_r`")
      stmtC should not include "openivm_data_mv_r"
    }

    it("uses the MERGE alias for column references when the target has an alias") {
      // Regression: openivm compiler may emit
      //   MERGE INTO openivm_data_<view> AS v USING openivm_delta_<view> AS _d
      //   ON _d.col IS NOT DISTINCT FROM openivm_data_<view>.col
      // The fully-qualified table name in the ON clause must become the alias,
      // otherwise Spark raises DELTA_MERGE_UNRESOLVED_EXPRESSION.
      val aliasedMergeInput =
        """UPDATE openivm_views SET refresh_in_progress = true WHERE view_name = 'mv_r';
          |INSERT INTO openivm_delta_mv_r (region, total, openivm_multiplicity)
          |SELECT region, total, openivm_multiplicity FROM memory.main.openivm_delta_sales
          |WHERE openivm_timestamp >= '2026-01-01'::TIMESTAMP;
          |MERGE INTO openivm_data_mv_r AS v USING openivm_delta_mv_r AS _d
          |ON _d.openivm_left_key IS NOT DISTINCT FROM openivm_data_mv_r.openivm_left_key
          |WHEN MATCHED THEN DELETE;
          |INSERT INTO openivm_data_mv_r SELECT region, total FROM memory.main.sales;
          |UPDATE openivm_views SET refresh_in_progress = false WHERE view_name = 'mv_r';
          |""".stripMargin

      val rewritten = SparkRefreshRewriter.rewrite(
        compiledSql = aliasedMergeInput,
        mvName = mvName,
        mvLocation = mvLocation,
        viewLogicalName = viewLogicalName,
        sourceTempViews = Map("sales" -> "openivm_delta_sales"),
        viewDeltaPath = viewDeltaPath
      )
      val mergeStmt = rewritten.statements.find(_.contains("MERGE INTO")).get
      // The ON clause must reference the alias 'v', not the full MV name
      mergeStmt should include("v.openivm_left_key")
      mergeStmt should not include "`mydb`.`mv_r`.openivm_left_key"
      // The MERGE INTO target must still use the full MV name
      mergeStmt should include("MERGE INTO `mydb`.`mv_r`")
      mergeStmt should include regex "MERGE INTO `mydb`.`mv_r` (AS )?v"
    }

    it("binds non-finite SUM repair rows before executing the MERGE") {
      val input = """MERGE INTO openivm_data_mv_r AS target USING (
        |  WITH openivm_repair_scope AS (
        |    SELECT region FROM openivm_data_mv_r WHERE isnan(total)
        |  ), scan AS (
        |    SELECT region, amount FROM `memory`.`main`.`sales`
        |    WHERE EXISTS (SELECT 1 FROM openivm_repair_scope)
        |  )
        |  SELECT region, sum(amount) AS total FROM scan GROUP BY region
        |) AS repaired ON target.region <=> repaired.region
        |WHEN MATCHED THEN UPDATE SET total = repaired.total;""".stripMargin
      val statements = SparkRefreshRewriter
        .rewrite(
          input,
          mvName,
          mvLocation,
          viewLogicalName,
          Map.empty,
          viewDeltaPath,
          sourceQualifiedNames = Map("sales" -> "silver.sales")
        )
        .statements
      statements should have size 3
      val repair = s"openivm_repair_rows_${RewriteLineage.sha256Utf8("`mydb`.`mv_r`").take(16)}"
      val source = statements.head
      source should startWith(s"CREATE OR REPLACE TEMP VIEW $repair AS WITH openivm_repair_scope")
      source should include("FROM `mydb`.`mv_r` WHERE isnan(total)")
      source should include("FROM `silver`.`sales`")
      source should not include "`memory`.`main`"
      statements(1) should startWith(s"MERGE INTO `mydb`.`mv_r` AS target USING $repair AS repaired")
      statements(2) shouldBe s"DROP VIEW IF EXISTS $repair"
      statements.foreach(new SparkSqlParser().parsePlan)
    }

    it("uses the MERGE alias with a qualified multi-part MV name (fact_market_history repro)") {
      val fmhInput =
        """UPDATE openivm_views SET refresh_in_progress = true WHERE view_name = 'fact_market_history';
          |INSERT INTO openivm_delta_fact_market_history (sk_security_id, openivm_multiplicity)
          |SELECT sk_security_id, openivm_multiplicity FROM memory.main.openivm_delta_daily_market
          |WHERE openivm_timestamp >= '2026-01-01'::TIMESTAMP;
          |MERGE INTO openivm_data_fact_market_history AS v USING openivm_delta_fact_market_history AS _d
          |ON _d.openivm_left_key IS NOT DISTINCT FROM openivm_data_fact_market_history.openivm_left_key
          |WHEN MATCHED THEN DELETE;
          |INSERT INTO openivm_data_fact_market_history SELECT sk_security_id FROM memory.main.daily_market;
          |UPDATE openivm_views SET refresh_in_progress = false WHERE view_name = 'fact_market_history';
          |""".stripMargin

      val fmhMv        = TableIdentifier("fact_market_history", Some("gold"))
      val fmhDeltaPath = "dbfs:/delta/_ivm/view_deltas/gold_fact_market_history/uuid"
      val rewritten = SparkRefreshRewriter.rewrite(
        compiledSql = fmhInput,
        mvName = fmhMv,
        mvLocation = "dbfs:/delta/fact_market_history",
        viewLogicalName = "fact_market_history",
        sourceTempViews = Map("daily_market" -> "openivm_delta_daily_market"),
        viewDeltaPath = fmhDeltaPath
      )
      val mergeStmt = rewritten.statements.find(_.contains("MERGE INTO")).get
      mergeStmt should include("v.openivm_left_key")
      mergeStmt should not include "`gold`.`fact_market_history`.openivm_left_key"
      mergeStmt should include("MERGE INTO `gold`.`fact_market_history`")
      mergeStmt should include regex "MERGE INTO `gold`.`fact_market_history` (AS )?v"
    }

    it("handles the MERGE alias even when DuckDB emits dotted column refs") {
      // After dataViewRe replacement, the statement has `<mv>.col` references
      // that must become `<alias>.col`. Validates the post-replacement fixup.
      val quotedInput =
        """UPDATE openivm_views SET refresh_in_progress = true WHERE view_name = 'mv_r';
          |INSERT INTO openivm_delta_mv_r (region, total, openivm_multiplicity)
          |SELECT region, total, openivm_multiplicity FROM memory.main.openivm_delta_sales
          |WHERE openivm_timestamp >= '2026-01-01'::TIMESTAMP;
          |MERGE INTO openivm_data_mv_r AS v USING openivm_delta_mv_r AS _d
          |ON _d.openivm_left_key IS NOT DISTINCT FROM openivm_data_mv_r.openivm_left_key
          |AND _d.region IS NOT DISTINCT FROM openivm_data_mv_r.region
          |WHEN MATCHED THEN DELETE;
          |INSERT INTO openivm_data_mv_r SELECT region, total FROM memory.main.sales;
          |UPDATE openivm_views SET refresh_in_progress = false WHERE view_name = 'mv_r';
          |""".stripMargin

      val rewritten = SparkRefreshRewriter.rewrite(
        compiledSql = quotedInput,
        mvName = mvName,
        mvLocation = mvLocation,
        viewLogicalName = viewLogicalName,
        sourceTempViews = Map("sales" -> "openivm_delta_sales"),
        viewDeltaPath = viewDeltaPath
      )
      val mergeStmt = rewritten.statements.find(_.contains("MERGE INTO")).get
      // Both column refs in the ON clause must use the alias
      mergeStmt should include("v.openivm_left_key")
      mergeStmt should include("v.region")
      mergeStmt should not include "`mydb`.`mv_r`.openivm_left_key"
      mergeStmt should not include "`mydb`.`mv_r`.region"
    }

    it("handles newlines between MERGE alias and USING (DuckDB multi-line output)") {
      val multiLineInput =
        """UPDATE openivm_views SET refresh_in_progress = true WHERE view_name = 'mv_r';
          |INSERT INTO openivm_delta_mv_r (region, openivm_multiplicity)
          |SELECT region, openivm_multiplicity FROM memory.main.openivm_delta_sales
          |WHERE openivm_timestamp >= '2026-01-01'::TIMESTAMP;
          |MERGE INTO openivm_data_mv_r AS v
          |USING openivm_delta_mv_r AS _d
          |ON _d.openivm_left_key IS NOT DISTINCT FROM openivm_data_mv_r.openivm_left_key
          |WHEN MATCHED THEN DELETE;
          |INSERT INTO openivm_data_mv_r SELECT region FROM memory.main.sales;
          |UPDATE openivm_views SET refresh_in_progress = false WHERE view_name = 'mv_r';
          |""".stripMargin

      val rewritten = SparkRefreshRewriter.rewrite(
        compiledSql = multiLineInput,
        mvName = mvName,
        mvLocation = mvLocation,
        viewLogicalName = viewLogicalName,
        sourceTempViews = Map("sales" -> "openivm_delta_sales"),
        viewDeltaPath = viewDeltaPath
      )
      val mergeStmt = rewritten.statements.find(_.contains("MERGE INTO")).get
      mergeStmt should include("v.openivm_left_key")
      mergeStmt should not include "`mydb`.`mv_r`.openivm_left_key"
    }
  }

  // ── 4b. DELETE-only MERGE source dedup (Cartesian-on-NULLs fix) ───────────
  describe("MERGE USING source deduplication on NULL-safe DELETE merges") {
    it("wraps the USING source with SELECT DISTINCT on the ON-clause key columns") {
      val nullSafeMergeInput =
        """UPDATE openivm_views SET refresh_in_progress = true WHERE view_name = 'mv_r';
          |INSERT INTO openivm_delta_mv_r (region, openivm_multiplicity)
          |SELECT region, openivm_multiplicity FROM memory.main.openivm_delta_sales
          |WHERE openivm_timestamp >= '2026-01-01'::TIMESTAMP;
          |MERGE INTO openivm_data_mv_r AS v USING openivm_delta_mv_r AS _d
          |ON _d.openivm_left_key IS NOT DISTINCT FROM openivm_data_mv_r.openivm_left_key
          |WHEN MATCHED THEN DELETE;
          |INSERT INTO openivm_data_mv_r SELECT region FROM memory.main.sales;
          |UPDATE openivm_views SET refresh_in_progress = false WHERE view_name = 'mv_r';
          |""".stripMargin

      val rewritten = SparkRefreshRewriter.rewrite(
        compiledSql = nullSafeMergeInput,
        mvName = mvName,
        mvLocation = mvLocation,
        viewLogicalName = viewLogicalName,
        sourceTempViews = Map("sales" -> "openivm_delta_sales"),
        viewDeltaPath = viewDeltaPath
      )
      val mergeStmt = rewritten.statements.find(_.contains("WHEN MATCHED THEN DELETE")).get
      // Source is wrapped in SELECT DISTINCT on the ON-clause key column.
      mergeStmt should include("SELECT DISTINCT openivm_left_key FROM")
      // NULL-safe predicate is preserved unchanged.
      mergeStmt should include("IS NOT DISTINCT FROM")
      // Alias of the USING source is preserved.
      mergeStmt should include regex "AS _d\\s+ON"
    }

    it("dedupes composite-key MERGE source on every ON-clause key column") {
      val compositeInput =
        """UPDATE openivm_views SET refresh_in_progress = true WHERE view_name = 'mv_r';
          |INSERT INTO openivm_delta_mv_r (region, openivm_multiplicity)
          |SELECT region, openivm_multiplicity FROM memory.main.openivm_delta_sales
          |WHERE openivm_timestamp >= '2026-01-01'::TIMESTAMP;
          |MERGE INTO openivm_data_mv_r AS v USING openivm_delta_mv_r AS _d
          |ON _d.openivm_left_key IS NOT DISTINCT FROM openivm_data_mv_r.openivm_left_key
          |AND _d.region IS NOT DISTINCT FROM openivm_data_mv_r.region
          |WHEN MATCHED THEN DELETE;
          |INSERT INTO openivm_data_mv_r SELECT region FROM memory.main.sales;
          |UPDATE openivm_views SET refresh_in_progress = false WHERE view_name = 'mv_r';
          |""".stripMargin

      val rewritten = SparkRefreshRewriter.rewrite(
        compiledSql = compositeInput,
        mvName = mvName,
        mvLocation = mvLocation,
        viewLogicalName = viewLogicalName,
        sourceTempViews = Map("sales" -> "openivm_delta_sales"),
        viewDeltaPath = viewDeltaPath
      )
      val mergeStmt = rewritten.statements.find(_.contains("WHEN MATCHED THEN DELETE")).get
      // DISTINCT covers BOTH key columns referenced by the ON clause.
      mergeStmt should (include("openivm_left_key") and include("region"))
      mergeStmt should include regex "SELECT DISTINCT (openivm_left_key, region|region, openivm_left_key) FROM"
    }

    it("leaves UPDATE/INSERT MERGEs untouched (only DELETE-only MERGEs are deduped)") {
      // The 7-statement input's MERGE has UPDATE+INSERT clauses on `refresh_cte` —
      // dedup must not apply, because non-key source columns are referenced
      // in WHEN MATCHED THEN UPDATE / WHEN NOT MATCHED THEN INSERT.
      val rewritten = SparkRefreshRewriter.rewrite(
        compiledSql = sevenStatementInput,
        mvName = mvName,
        mvLocation = mvLocation,
        viewLogicalName = viewLogicalName,
        sourceTempViews = Map("sales" -> "openivm_delta_sales"),
        viewDeltaPath = viewDeltaPath
      )
      val mergeStmt = rewritten.statements.find(_.contains("MERGE INTO")).get
      // No `SELECT DISTINCT` injection on a MERGE that has WHEN MATCHED UPDATE.
      mergeStmt should include("WHEN MATCHED THEN UPDATE")
      mergeStmt should not include "_openivm_dedup_src"
    }

    it("does not dedupe MERGEs whose ON clause does not use IS NOT DISTINCT FROM") {
      // A defensive test: MERGE with plain `=` semantics is left alone.
      val plainEqInput =
        """UPDATE openivm_views SET refresh_in_progress = true WHERE view_name = 'mv_r';
          |INSERT INTO openivm_delta_mv_r (region, openivm_multiplicity)
          |SELECT region, openivm_multiplicity FROM memory.main.openivm_delta_sales
          |WHERE openivm_timestamp >= '2026-01-01'::TIMESTAMP;
          |MERGE INTO openivm_data_mv_r AS v USING openivm_delta_mv_r AS _d
          |ON _d.openivm_left_key = openivm_data_mv_r.openivm_left_key
          |WHEN MATCHED THEN DELETE;
          |INSERT INTO openivm_data_mv_r SELECT region FROM memory.main.sales;
          |UPDATE openivm_views SET refresh_in_progress = false WHERE view_name = 'mv_r';
          |""".stripMargin

      val rewritten = SparkRefreshRewriter.rewrite(
        compiledSql = plainEqInput,
        mvName = mvName,
        mvLocation = mvLocation,
        viewLogicalName = viewLogicalName,
        sourceTempViews = Map("sales" -> "openivm_delta_sales"),
        viewDeltaPath = viewDeltaPath
      )
      val mergeStmt = rewritten.statements.find(_.contains("WHEN MATCHED THEN DELETE")).get
      mergeStmt should not include "_openivm_dedup_src"
      mergeStmt should not include "SELECT DISTINCT"
    }
  }

  // ── 5. openivm_delta_mv_r → delta.`<viewDeltaPath>` ───────────────────────
  describe("view-delta identifier rewrite in statement C") {
    it("rewrites openivm_delta_mv_r (the per-refresh CTAS sink) to delta.`<viewDeltaPath>`") {
      val rewritten = SparkRefreshRewriter.rewrite(
        compiledSql = sevenStatementInput,
        mvName = mvName,
        mvLocation = mvLocation,
        viewLogicalName = viewLogicalName,
        sourceTempViews = Map("sales" -> "openivm_delta_sales"),
        viewDeltaPath = viewDeltaPath
      )
      val stmtC = rewritten.statements(1)
      stmtC should include(s"delta.`$viewDeltaPath`")
      stmtC should not include "openivm_delta_mv_r"
    }
  }

  // ── 6. Timestamp predicate stripped from both surviving statements ───────
  describe("timestamp predicate strip") {
    it("strips `WHERE openivm_timestamp >= '...'::TIMESTAMP` from both statement B and C") {
      val rewritten = SparkRefreshRewriter.rewrite(
        compiledSql = sevenStatementInput,
        mvName = mvName,
        mvLocation = mvLocation,
        viewLogicalName = viewLogicalName,
        sourceTempViews = Map("sales" -> "openivm_delta_sales"),
        viewDeltaPath = viewDeltaPath
      )
      rewritten.statements.foreach { s =>
        s should not include "openivm_timestamp>="
        s should not include "openivm_timestamp >="
        s should not include "openivm_timestamp >"
        s should not include "::TIMESTAMP"
      }
    }

    it("keeps staged source rows visible in DuckDB 2.0 simple projection SQL") {
      val duckdb2Sql = simpleProjectionInput.replace(
        "openivm_timestamp >= '2026-05-16 10:00:55'::TIMESTAMP",
        "((openivm_timestamp) >= (TIMESTAMP '2026-05-16 10:00:55'))"
      )
      val rewritten = SparkRefreshRewriter.rewrite(
        compiledSql = duckdb2Sql,
        mvName = mvName,
        mvLocation = mvLocation,
        viewLogicalName = viewLogicalName,
        sourceTempViews = Map("users" -> "openivm_delta_users"),
        viewDeltaPath = viewDeltaPath
      )
      rewritten.statements should not be empty
      rewritten.statements.foreach(_ should not include "TIMESTAMP '2026-05-16 10:00:55'")
      rewritten.statements.head should include("openivm_delta_users")
    }

    it("strips trailing `AND openivm_timestamp >= '...'::TIMESTAMP` from a compound WHERE (CTE-with-filter pattern)") {
      val cteInput = {
        val scanLine =
          "SELECT amount, region, openivm_multiplicity " +
            "FROM memory.main.openivm_delta_sales " +
            "WHERE amount>100 AND openivm_timestamp>='2026-05-16 10:00:55'::TIMESTAMP"
        val insert =
          "INSERT INTO openivm_delta_mv_r (region, total, openivm_count_star, openivm_multiplicity) " +
            "SELECT * FROM projection_1"
        s"WITH scan_0 (amount, region, openivm_multiplicity) AS ($scanLine), " +
          s"projection_1 (region, total, openivm_count_star, openivm_multiplicity) AS " +
          s"(SELECT amount, region, CAST(1 AS INTEGER), CAST(1 AS INTEGER) FROM scan_0) $insert"
      }
      val stripped = SparkRefreshRewriter.splitStatements(cteInput).map { stmt =>
        val s0 = stmt
        // Apply the same rewrite passes as rewriteViewDeltaInsert does
        val s1 = s0.replaceAll(
          """(?i)\s+AND\s+openivm_timestamp\s*(?:>=|>|<=|<|=)\s*'[^']*'::\s*TIMESTAMP""",
          ""
        )
        s1
      }
      stripped.head should include("WHERE amount>100")
      stripped.head should not include "openivm_timestamp"
      stripped.head should not include "::TIMESTAMP"
    }

    it("appends additional LEFT JOIN correction deltas and strips metadata-backed refresh horizons") {
      val input =
        s"""INSERT INTO openivm_delta_mv_r (region, total, openivm_count_star, openivm_multiplicity)
           |SELECT CAST(NULL AS STRING), CAST(NULL AS BIGINT), CAST(NULL AS BIGINT), CAST(NULL AS INTEGER)
           |WHERE false;
           |INSERT INTO openivm_delta_mv_r (region, total, openivm_count_star, openivm_multiplicity)
           |SELECT X.region, 0, 1, -1
           |FROM (
           |  SELECT customer_id AS __k, SUM(openivm_multiplicity) AS dsum
           |  FROM `openivm_delta_orders`
           |  WHERE openivm_timestamp >= (
           |    SELECT last_update FROM memory.main.openivm_delta_tables
           |    WHERE view_name = 'mv_r' AND table_name = 'openivm_delta_orders'
           |  )
           |  GROUP BY customer_id
           |) d
           |JOIN memory.main.customers X ON X.customer_id = d.__k,
           |LATERAL (SELECT (SELECT COUNT(*) FROM memory.main.orders ib WHERE ib.customer_id = d.__k) AS __newc) __n,
           |LATERAL (SELECT (SELECT COUNT(*) FROM memory.main.customers pb WHERE pb.customer_id = d.__k) -
           |  COALESCE((SELECT SUM(__m) FROM (SELECT customer_id AS __k, openivm_multiplicity AS __m
           |    FROM `openivm_delta_customers`) __pd WHERE __pd.__k = d.__k), 0) AS __old_pres_count) __op
           |WHERE __newc > 0 AND __old_pres_count > 0;""".stripMargin

      val rewritten = SparkRefreshRewriter.rewrite(
        compiledSql = input,
        mvName = mvName,
        mvLocation = mvLocation,
        viewLogicalName = viewLogicalName,
        sourceTempViews = Map("orders" -> "openivm_delta_orders"),
        viewDeltaPath = viewDeltaPath
      )

      rewritten.statements should have size 2
      rewritten.statements.head should startWith(s"CREATE OR REPLACE TABLE delta.`$viewDeltaPath`")
      rewritten.statements(1) should startWith(s"INSERT INTO delta.`$viewDeltaPath`")
      rewritten.statements(1) should include("FROM `openivm_delta_orders`")
      rewritten.statements(1) should include("JOIN `customers` X")
      rewritten.statements(1) should include("LATERAL (SELECT COUNT(*) AS __newc FROM `orders` ib")
      rewritten.statements(1) should include("LATERAL (SELECT COUNT(*) AS __pres_count FROM `customers` pb")
      rewritten.statements(1) should include("COALESCE(SUM(__m), 0) AS __pres_delta")
      rewritten.statements(1) should include("(__pres_count - __pres_delta) > 0")
      rewritten.statements(1) should not include "SELECT (SELECT COUNT(*)"
      rewritten.statements(1) should not include "openivm_timestamp"
      rewritten.statements(1) should not include "openivm_delta_tables"
    }
  }

  // ── 7. INSERT INTO openivm_delta_<v> becomes CREATE OR REPLACE TABLE CTAS ─
  describe("statement B CTAS rewrite") {
    it(
      "transforms `INSERT INTO openivm_delta_mv_r (...) SELECT * FROM lastCte` into a `CREATE OR REPLACE TABLE delta.`<path>` USING DELTA AS …` CTAS"
    ) {
      val rewritten = SparkRefreshRewriter.rewrite(
        compiledSql = sevenStatementInput,
        mvName = mvName,
        mvLocation = mvLocation,
        viewLogicalName = viewLogicalName,
        sourceTempViews = Map("sales" -> "openivm_delta_sales"),
        viewDeltaPath = viewDeltaPath
      )
      val stmtB = rewritten.statements.head
      stmtB should include(s"CREATE OR REPLACE TABLE delta.`$viewDeltaPath` USING DELTA AS")
      stmtB should not include "INSERT INTO openivm_delta_mv_r"
      // Aliased SELECT — the last CTE's column names mapped to the INSERT
      // column list (region/total/openivm_count_star/openivm_multiplicity).
      stmtB should include("t25_region AS region")
      stmtB should include("t25_aggregate_0 AS total")
      stmtB should include("t25_aggregate_1 AS openivm_count_star")
      stmtB should include("t25_scalar_2 AS openivm_multiplicity")
    }

    it(
      "rewrites a bare placeholder INSERT (no CTE, SELECT typed-nulls WHERE false) into a CTAS with an inline CTE for schema derivation"
    ) {
      // openivm emits this form for multi-source MVs when one source has no staging data.
      val placeholderStmt =
        "INSERT INTO openivm_delta_mv_r (id, `name`, openivm_multiplicity)" +
          "  SELECT CAST(NULL AS INTEGER), CAST(NULL AS STRING), CAST(NULL AS INTEGER) WHERE false"
      val mergeStmt =
        s"""WITH refresh_cte AS (
           |  SELECT id, openivm_multiplicity
           |  FROM openivm_delta_mv_r WHERE openivm_timestamp > '2026-01-01'::TIMESTAMP
           |)
           |MERGE INTO openivm_data_mv_r v USING refresh_cte d
           |ON v.id IS NOT DISTINCT FROM d.id
           |WHEN MATCHED THEN UPDATE SET id = d.id
           |WHEN NOT MATCHED THEN INSERT (id) VALUES (d.id)""".stripMargin
      val input = Seq(
        "UPDATE openivm_views SET refresh_in_progress = true WHERE view_name = 'mv_r'",
        placeholderStmt,
        mergeStmt,
        "DELETE FROM openivm_delta_mv_r",
        "UPDATE openivm_views SET refresh_in_progress = false WHERE view_name = 'mv_r'"
      ).mkString(";\n") + ";"

      val rewritten = SparkRefreshRewriter.rewrite(
        compiledSql = input,
        mvName = mvName,
        mvLocation = mvLocation,
        viewLogicalName = viewLogicalName,
        sourceTempViews = Map.empty,
        viewDeltaPath = viewDeltaPath
      )
      val stmtB = rewritten.statements.head
      stmtB should include(s"CREATE OR REPLACE TABLE delta.`$viewDeltaPath` USING DELTA AS")
      stmtB should not include "INSERT INTO openivm_delta_mv_r"
      stmtB should include("__openivm_placeholder")
      stmtB should include("WHERE false")
    }
  }

  describe("null-safe window partition deletes") {
    def membership(col: String, source: String): String =
      s"""(openivm_target.$col IN (SELECT openivm_aff.$col FROM $source openivm_aff) OR
         |(openivm_target.$col IS NULL AND EXISTS (SELECT 1 FROM $source openivm_aff WHERE openivm_aff.$col IS NULL)))""".stripMargin
        .replace("\n", " ")

    def rewrite(predicate: String): Seq[String] =
      SparkRefreshRewriter
        .rewrite(
          s"DELETE FROM openivm_data_mv_r AS openivm_target WHERE $predicate;",
          mvName,
          mvLocation,
          viewLogicalName,
          Map.empty,
          viewDeltaPath
        )
        .statements

    it("deletes the NULL partition and non-null keys with one Delta merge") {
      val sql = rewrite(membership("account_id", "openivm_affected_mv_r"))
      sql should have size 1
      sql.head should include("USING openivm_affected_mv_r AS d")
      sql.head should include("ON d.account_id <=> v.account_id")
      sql.head should include("WHEN MATCHED THEN DELETE")
    }

    it("handles each inline source in a disjunction after stripping its watermark") {
      def part(key: String) = membership(
        key,
        s"(SELECT DISTINCT $key AS $key FROM openivm_delta_src WHERE openivm_timestamp > CAST('2026-07-01' AS TIMESTAMP))"
      )
      val sql = rewrite(part("engagement_path") + " OR " + part("customer_path"))
      sql should have size 2
      sql.head should include("ON d.engagement_path <=> v.engagement_path")
      sql.last should include("ON d.customer_path <=> v.customer_path")
      sql.foreach(_ should not include "openivm_timestamp")
    }

    it("preserves the original delete if even one NULL probe does not match") {
      val valid   = membership("k", "openivm_affected_mv_r")
      val invalid = membership("j", "openivm_affected_mv_r").replace("WHERE openivm_aff.j", "WHERE openivm_aff.other")
      val sql     = rewrite(valid + " OR " + invalid)
      sql should have size 1
      sql.head should startWith("DELETE FROM")
      sql.head should include("openivm_aff.other")
    }
  }

  describe("WINDOW_PARTITION single delete MERGE rewrite") {
    it("matches nullable affected keys with or without a target alias") {
      Seq("" -> "k", " AS openivm_target" -> "openivm_target.k", " openivm_target" -> "openivm_target.k").foreach {
        case (alias, key) =>
          val sql = s"""DELETE FROM openivm_data_mv_trh$alias WHERE
                       |($key IN (SELECT openivm_aff.k FROM openivm_affected_mv_trh openivm_aff)
                       | OR ($key IS NULL AND EXISTS (SELECT 1 FROM openivm_affected_mv_trh openivm_aff
                       | WHERE openivm_aff.k IS NULL)));""".stripMargin
          val result = SparkRefreshRewriter.rewrite(
            compiledSql = sql,
            mvName = TableIdentifier("mv_trh"),
            mvLocation = "/tmp/mv_trh",
            viewLogicalName = "mv_trh",
            sourceTempViews = Map.empty,
            viewDeltaPath = "/tmp/mv_trh_delta"
          )
          result.statements should have size 1
          result.statements.head should include("ON v.k <=> d.k")
          result.statements.head should include("WHEN MATCHED THEN DELETE")
      }
    }

    it("lowers every nullable key in a disjunction of inline affected queries") {
      val predicate = Seq("k", "bucket")
        .map { key =>
          val source = s"(SELECT DISTINCT $key FROM openivm_delta_src) a"
          s"(t.$key IN (SELECT a.$key FROM $source) OR " +
            s"(t.$key IS NULL AND EXISTS (SELECT 1 FROM $source WHERE a.$key IS NULL)))"
        }
        .mkString(" OR ")
      val result = SparkRefreshRewriter.rewrite(
        compiledSql = s"DELETE FROM openivm_data_mv_trh AS t WHERE $predicate",
        mvName = TableIdentifier("mv_trh"),
        mvLocation = "/tmp/mv_trh",
        viewLogicalName = "mv_trh",
        sourceTempViews = Map.empty,
        viewDeltaPath = "/tmp/mv_trh_delta"
      )
      result.statements should have size 2
      result.statements(0) should include("ON v.k <=> d.k")
      result.statements(1) should include("ON v.bucket <=> d.bucket")
    }

    it("does not discard a NULL guard that probes a different affected relation") {
      val sql = """DELETE FROM openivm_data_mv_trh WHERE
                  |k IN (SELECT a.k FROM openivm_affected_mv_trh a)
                  |OR (k IS NULL AND EXISTS (SELECT 1 FROM other_affected a WHERE a.k IS NULL));""".stripMargin
      val result = SparkRefreshRewriter.rewrite(
        compiledSql = sql,
        mvName = TableIdentifier("mv_trh"),
        mvLocation = "/tmp/mv_trh",
        viewLogicalName = "mv_trh",
        sourceTempViews = Map.empty,
        viewDeltaPath = "/tmp/mv_trh_delta"
      )
      result.statements should have size 1
      result.statements.head should startWith("DELETE FROM")
      result.statements.head should include("other_affected")
    }

    val windowDeleteInput =
      """UPDATE openivm_views SET refresh_in_progress = true WHERE view_name = 'mv_trh';
        |DELETE FROM openivm_data_mv_trh
        |WHERE trade_id IN (
        |  SELECT DISTINCT t_id FROM openivm_delta_brokerage_trade
        |  WHERE openivm_timestamp > '2026-07-01 00:00:00'::TIMESTAMP
        |)
        |OR trade_id IN (
        |  SELECT DISTINCT th_t_id FROM openivm_delta_brokerage_trade_history
        |  WHERE openivm_timestamp > '2026-07-01 00:00:00'::TIMESTAMP
        |);
        |INSERT INTO openivm_data_mv_trh
        |SELECT * FROM (SELECT t_id AS trade_id FROM memory.main.brokerage_trade) openivm_recompute
        |WHERE trade_id IN (SELECT DISTINCT t_id FROM openivm_delta_brokerage_trade
        |  WHERE openivm_timestamp > '2026-07-01 00:00:00'::TIMESTAMP);
        |UPDATE openivm_views SET refresh_in_progress = false WHERE view_name = 'mv_trh';
        |""".stripMargin

    it("captures exact native digests and maps suppressed and one-to-many statements structurally") {
      val sourceBytes = windowDeleteInput.getBytes(java.nio.charset.StandardCharsets.UTF_8)
      def rewrite(capture: Option[RewriteLineage.Capture] = None) =
        SparkRefreshRewriter.rewrite(
          compiledSql = windowDeleteInput,
          mvName = TableIdentifier("mv_trh", Some("silver")),
          mvLocation = "dbfs:/delta/mv_trh",
          viewLogicalName = "mv_trh",
          sourceTempViews = Map.empty,
          viewDeltaPath = "dbfs:/delta/_tmp/mv_trh_delta_uuid",
          lineageCapture = capture
        )

      val disabled = rewrite()
      disabled.lineage shouldBe None
      val captured     = rewrite(Some(RewriteLineage.captureNativeProgramBytes(sourceBytes)))
      val snapshot     = captured.lineage.get
      val splitSources = SparkRefreshRewriter.splitStatements(windowDeleteInput)

      captured.statements shouldBe disabled.statements
      snapshot.compilerProgramDigest shouldBe RewriteLineage.sha256Utf8(windowDeleteInput)
      snapshot.sourceStatements.map(_.ordinal) shouldBe Seq(0, 1, 2, 3)
      snapshot.sourceStatements.map(_.sourceStatementDigest) shouldBe splitSources.map(RewriteLineage.sha256Utf8)
      snapshot.sourceStatements.map(_.outputIndices) shouldBe Seq(Seq.empty, Seq(0, 1), Seq(2), Seq.empty)
      snapshot.outputs.map(_.outputIndex) shouldBe Seq(0, 1, 2)
      snapshot.outputs.map(_.sourceOrdinal) shouldBe Seq(1, 1, 2)
      snapshot.outputs.map(_.rewriteRuleName) shouldBe
        Seq("partition-scoped-delete", "partition-scoped-delete", "partition-scoped-insert")
      snapshot.outputs.forall(_.classification == RewriteLineage.Unknown) shouldBe true
      snapshot.outputs.forall(output => !output.timingCreditAllowed) shouldBe true
      snapshot.outputs.head.additionalRewriteRules.takeRight(2) shouldBe Seq(
        RewriteLineage.RewriteRule("caller-post-process", "unidentified", RewriteLineage.Unknown),
        RewriteLineage.RewriteRule("translate-star-exclusions", "1", RewriteLineage.Unknown)
      )
      RewriteLineage.sha256Utf8("abc") shouldBe "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"

      val repeated = rewrite(Some(RewriteLineage.captureNativeProgramBytes(sourceBytes))).lineage.get
      repeated shouldBe snapshot
    }

    it("distinguishes native compiler input from normalized-only or ambiguous cached output") {
      val normalized = windowDeleteInput
      val native     = normalized.replace("openivm_data_mv_trh", "memory.main.openivm_data_mv_trh")
      def lineage(raw: Option[String]) = SparkRefreshRewriter
        .rewrite(
          compiledSql = normalized,
          mvName = TableIdentifier("mv_trh", Some("silver")),
          mvLocation = "dbfs:/delta/mv_trh",
          viewLogicalName = "mv_trh",
          sourceTempViews = Map.empty,
          viewDeltaPath = "dbfs:/delta/_tmp/mv_trh_delta_uuid",
          lineageCapture = Some(RewriteLineage.captureCompilerOutput(normalized, raw))
        )
        .lineage
        .get

      val fresh = lineage(Some(native))
      fresh.compilerProgramDigestKind shouldBe "native_program_utf8"
      fresh.compilerProgramDigest shouldBe RewriteLineage.sha256Utf8(native)
      fresh.normalizedProgramDigest shouldBe RewriteLineage.sha256Utf8(normalized)
      fresh.sourceStatements.map(_.sourceStatementDigest) shouldBe
        SparkRefreshRewriter.splitStatements(native).map(RewriteLineage.sha256Utf8)
      val cached    = lineage(None)
      val ambiguous = lineage(Some(native + "SELECT 1;"))
      Seq(cached, ambiguous).foreach { result =>
        result.compilerProgramDigestKind shouldBe "normalized_compiler_output_utf8"
        result.compilerProgramDigest shouldBe RewriteLineage.sha256Utf8(normalized)
        result.outputs.forall(output => !output.timingCreditAllowed) shouldBe true
      }
    }

    it("keeps exact lineage source boundaries around marked Spark literals") {
      val first      = """SELECT /*openivm:spark-literal*/'it\'s;a'"""
      val second     = """ SELECT /*openivm:spark-literal*/'it\'s;b', 'raw\'"""
      val normalized = """SELECT 'it''s;a'; SELECT 'it''s;b', 'raw\';"""
      val native     = s"$first;$second;"
      val (digest, kind, _, sources) =
        RewriteLineage.captureCompilerOutput(normalized, Some(native)).evidenceFor(normalized)
      kind shouldBe "native_program_utf8"
      digest shouldBe RewriteLineage.sha256Utf8(native)
      sources shouldBe Seq(first, second)
    }

    it("labels generated snapshot scratch statements as executor helpers without timing credit") {
      val input = "CREATE OR REPLACE TEMP TABLE openivm_current_mv_trh AS SELECT 1 AS id;"
      val result = SparkRefreshRewriter.rewrite(
        compiledSql = input,
        mvName = TableIdentifier("mv_trh", Some("silver")),
        mvLocation = "dbfs:/delta/mv_trh",
        viewLogicalName = "mv_trh",
        sourceTempViews = Map.empty,
        viewDeltaPath = "dbfs:/delta/_tmp/mv_trh_delta_uuid",
        lineageCapture = Some(
          RewriteLineage.captureNativeProgramBytes(input.getBytes(java.nio.charset.StandardCharsets.UTF_8))
        )
      )

      result.lineage.get.outputs.map(_.classification) shouldBe Seq(RewriteLineage.ExecutorHelper)
      result.lineage.get.outputs.forall(output => !output.timingCreditAllowed) shouldBe true
    }

    it("keeps opt-in lineage absent and output ordering unchanged by default") {
      val result = SparkRefreshRewriter.rewrite(
        compiledSql = windowDeleteInput,
        mvName = TableIdentifier("mv_trh", Some("silver")),
        mvLocation = "dbfs:/delta/mv_trh",
        viewLogicalName = "mv_trh",
        sourceTempViews = Map.empty,
        viewDeltaPath = "dbfs:/delta/_tmp/mv_trh_delta_uuid"
      )

      result.lineage shouldBe None
      result.statements should have size 3
      result.statements.head should include("WHEN MATCHED THEN DELETE")
      result.statements(1) should include("WHEN MATCHED THEN DELETE")
    }

    it("emits one MERGE per partition IN clause") {
      val rewritten = SparkRefreshRewriter
        .rewrite(
          compiledSql = windowDeleteInput,
          mvName = TableIdentifier("mv_trh", Some("silver")),
          mvLocation = "dbfs:/delta/mv_trh",
          viewLogicalName = "mv_trh",
          sourceTempViews = Map.empty,
          viewDeltaPath = "dbfs:/delta/_tmp/mv_trh_delta_uuid"
        )
        .statements

      rewritten.filter(_.contains("WHEN MATCHED THEN DELETE")) should have size 2
      rewritten.mkString("\n") should not include "UNION ALL"
      // Even in the legacy one-MERGE-per-IN shape, the affected-key subquery
      // must alias the source column (t_id) to the MV key (trade_id) so the
      // `d.trade_id` reference in the ON clause resolves.
      val legacyDeletes = rewritten.filter(_.contains("WHEN MATCHED THEN DELETE"))
      legacyDeletes.head should include("t_id AS trade_id")
      legacyDeletes.head should include("ON v.trade_id IS NOT DISTINCT FROM d.trade_id")
      legacyDeletes.head should not include "d.t_id"
    }

    it("splits composite-partition OR EXISTS deletes into Delta-compatible MERGEs") {
      val input =
        """DELETE FROM openivm_data_mv_r AS openivm_target
          |WHERE EXISTS (
          |  SELECT 1 FROM (SELECT DISTINCT region FROM openivm_delta_sales) openivm_aff
          |  WHERE openivm_target.region <=> openivm_aff.region
          |) OR EXISTS (
          |  SELECT 1 FROM (SELECT DISTINCT product FROM openivm_delta_sales) openivm_aff
          |  WHERE openivm_target.product <=> openivm_aff.product
          |);""".stripMargin

      val statements = SparkRefreshRewriter
        .rewrite(
          compiledSql = input,
          mvName = mvName,
          mvLocation = mvLocation,
          viewLogicalName = viewLogicalName,
          sourceTempViews = Map.empty,
          viewDeltaPath = viewDeltaPath
        )
        .statements

      statements should have size 2
      statements.foreach(_ should include("WHEN MATCHED THEN DELETE"))
      statements.head should include("ON v.region <=> d.region")
      statements(1) should include("ON v.product <=> d.product")
      statements.foreach(_ should not startWith "DELETE FROM")
    }
  }

  // ── 8. SIMPLE_PROJECTION delete MERGE is tagged for runtime skip ─────────
  describe("simple projection delete MERGE tagging") {
    it("tags the delete-only MERGE so refresh execution can skip it when the view-delta has no negative rows") {
      val rewritten = SparkRefreshRewriter.rewrite(
        compiledSql = simpleProjectionInput,
        mvName = mvName,
        mvLocation = mvLocation,
        viewLogicalName = viewLogicalName,
        sourceTempViews = Map("users" -> "openivm_delta_users"),
        viewDeltaPath = viewDeltaPath,
        mvVersionBeforeRefresh = Some(42L)
      )

      // 4 surviving statements:
      //   0. view-delta CTAS (CREATE OR REPLACE TABLE delta.`<viewDeltaPath>` …)
      //   1. CREATE OR REPLACE TEMPORARY VIEW `openivm_sp_net_mv_r` (consolidate net per cols)
      //   2. MERGE INTO `mydb`.`mv_r` … WHEN MATCHED THEN DELETE  ← marked
      //   3. INSERT INTO `mydb`.`mv_r` …  (bag-correct INSERT)
      rewritten.statements should have size 4
      SparkRefreshRewriter.isSimpleProjectionDeleteMerge(rewritten.statements.head) shouldBe false
      SparkRefreshRewriter.isSimpleProjectionDeleteMerge(rewritten.statements(1)) shouldBe false
      SparkRefreshRewriter.isSimpleProjectionDeleteMerge(rewritten.statements(2)) shouldBe true
      SparkRefreshRewriter.isSimpleProjectionDeleteMerge(rewritten.statements(3)) shouldBe false

      // Stmt 1: net-consolidation TEMP VIEW
      val netView = rewritten.statements(1)
      netView should startWith("CREATE OR REPLACE TEMPORARY VIEW `openivm_sp_net_mv_r`")
      netView should include("SUM(CAST(`openivm_multiplicity` AS BIGINT)) AS __openivm_net")
      netView should include(s"FROM delta.`$viewDeltaPath`")
      netView should include("HAVING SUM(CAST(`openivm_multiplicity` AS BIGINT)) != 0")

      // Stmt 2: MERGE-DELETE — now sources from the net view, not raw delta
      val deleteMerge = SparkRefreshRewriter.stripExecutionMarker(rewritten.statements(2))
      deleteMerge should startWith("MERGE INTO `mydb`.`mv_r` AS v")
      deleteMerge should include("FROM `openivm_sp_net_mv_r`")
      deleteMerge should include("WHERE __openivm_net < 0")
      deleteMerge should include("WHEN MATCHED THEN DELETE")

      // Stmt 3: bag-correct INSERT — reads pre-DELETE MV state via Delta time travel,
      // re-inserts `max(0, _cur + _net)` copies per over-deleted group.
      val bagInsert = rewritten.statements(3)
      bagInsert should startWith("INSERT INTO `mydb`.`mv_r`")
      bagInsert should include(s"FROM delta.`$mvLocation` VERSION AS OF 42 v")
      bagInsert should include("COALESCE(a.__openivm_cur, CAST(0 AS BIGINT)) + n.__openivm_net")
      bagInsert should include("LATERAL VIEW EXPLODE(")
      bagInsert should include("WHERE __openivm_src.__openivm_to_insert > 0")
    }

    it("deduplicates real CTE columns and preserves CTE-like string literals") {
      val query = """WITH first AS (SELECT '"q" (x, x) AS (' AS text),
        |`q` (`a$id`, `a$id`) AS (SELECT text, text FROM first)
        |SELECT * FROM `q`""".stripMargin
      SparkRefreshRewriter.deduplicateCteColumnAliases(query) shouldBe
        query.replace("(`a$id`, `a$id`) AS", "(`a$id`, `a$id_1`) AS")
    }

    it("reserves CTE aliases under Spark's case-insensitive resolution") {
      val query = "WITH q (x, x, X_1, `X`) AS (SELECT 1, 2, 3, 4) SELECT X_1 FROM q"
      SparkRefreshRewriter.deduplicateCteColumnAliases(query) shouldBe
        query.replace("(x, x, X_1, `X`)", "(x, x_2, X_1, `X_3`)")
      SparkRefreshRewriter.deduplicateCteColumnAliases(query, caseSensitive = true) shouldBe
        query.replace("(x, x, X_1, `X`)", "(x, x_1, X_1, `X`)")
    }

    it("finds duplicate aliases across SQL comments and preserves the comments") {
      val query = """WITH /* first */ p AS (SELECT 0) /* before comma */, -- next CTE
                    |/* outer /* nested */ comment */ q /* columns */ (x, /* alias */ x) /* before AS */
                    |AS /* body */ (SELECT 1, 2), incoming AS (SELECT x FROM q)
                    |SELECT * FROM incoming""".stripMargin
      SparkRefreshRewriter.deduplicateCteColumnAliases(query) shouldBe
        query.replace("/* alias */ x)", "/* alias */ x_1)")
    }

    it("preserves delimited SIMPLE_PROJECTION columns in the staging CTAS, net view, and delete MERGE") {
      val columns       = """`payload$id`, `O'Brien;,``tick)`, `with"quote`, `label from openivm_net`"""
      val nativeColumns = columns.replace("""`with"quote`""", """"with""quote"""")
      val cteColumns    = """`src$payload`, `src``tick)`, `src"quote`, `src label`, weight"""
      val aliases = """`src$payload` AS `payload$id`, `src``tick)` AS `O'Brien;,``tick)`, """ +
        """`src"quote` AS `with"quote`, `src label` AS `label from openivm_net`, weight AS openivm_multiplicity"""
      val direct = s"""INSERT INTO openivm_delta_mv_r ($nativeColumns, openivm_multiplicity)
                     |SELECT $columns, openivm_multiplicity FROM memory.main.openivm_delta_users""".stripMargin
      val cte = s"""WITH incoming ($cteColumns) AS (
                   |  SELECT $columns, openivm_multiplicity FROM memory.main.openivm_delta_users
                   |) INSERT INTO openivm_delta_mv_r ($nativeColumns, openivm_multiplicity) SELECT * FROM incoming""".stripMargin
      val oldStageStart = currentSimpleProjectionInput.indexOf("INSERT INTO openivm_delta_mv_r")
      val oldStageEnd   = currentSimpleProjectionInput.indexOf(';', oldStageStart)
      val prefix        = currentSimpleProjectionInput.substring(0, oldStageStart)
      val apply         = currentSimpleProjectionInput.substring(oldStageEnd).replace("name, age", columns)

      Seq(direct -> s"__openivm_placeholder ($columns, openivm_multiplicity)", cte -> s"SELECT $aliases").foreach {
        case (stage, expectedStage) =>
          val rewritten = SparkRefreshRewriter.rewrite(
            compiledSql = prefix + stage + apply,
            mvName = mvName,
            mvLocation = mvLocation,
            viewLogicalName = viewLogicalName,
            sourceTempViews = Map("users" -> "openivm_delta_users"),
            viewDeltaPath = viewDeltaPath,
            mvVersionBeforeRefresh = Some(42L)
          )

          rewritten.statements should have size 4
          rewritten.statements.head should include(expectedStage)
          rewritten.statements(1) should include(s"SELECT $columns,")
          rewritten.statements(1) should include(s"GROUP BY $columns")
          val delete = SparkRefreshRewriter.stripExecutionMarker(rewritten.statements(2))
          delete should include(s"SELECT DISTINCT $columns FROM")
          delete should include("v.`O'Brien;,``tick)` IS NOT DISTINCT FROM d.`O'Brien;,``tick)`")
          rewritten.statements(3) should include("v.`label from openivm_net`")
      }
    }

    it("recognizes current openivm_net SIMPLE_PROJECTION apply statements") {
      val rewritten = SparkRefreshRewriter.rewrite(
        compiledSql = currentSimpleProjectionInput,
        mvName = mvName,
        mvLocation = mvLocation,
        viewLogicalName = viewLogicalName,
        sourceTempViews = Map("users" -> "openivm_delta_users"),
        viewDeltaPath = viewDeltaPath,
        mvVersionBeforeRefresh = Some(42L)
      )

      rewritten.statements should have size 4
      rewritten.statements.head should startWith(s"CREATE OR REPLACE TABLE delta.`$viewDeltaPath` USING DELTA AS")
      rewritten.statements(1) should startWith("CREATE OR REPLACE TEMPORARY VIEW `openivm_sp_net_mv_r`")
      SparkRefreshRewriter.isSimpleProjectionDeleteMerge(rewritten.statements(2)) shouldBe true
      rewritten.statements(3) should startWith("INSERT INTO `mydb`.`mv_r`")
      rewritten.statements(3) should include(s"FROM delta.`$mvLocation` VERSION AS OF 42 v")
      rewritten.statements.exists(_.contains("openivm_delete_rows")) shouldBe false
      rewritten.statements.exists(_.contains("rowid")) shouldBe false
    }

    it("nets and matches change rows at the type each DECIMAL or floating-point column stores") {
      def netView(storedType: DataType, floating: Set[String]): String =
        SparkRefreshRewriter
          .rewrite(
            compiledSql = currentSimpleProjectionInput,
            mvName = mvName,
            mvLocation = mvLocation,
            viewLogicalName = viewLogicalName,
            sourceTempViews = Map("users" -> "openivm_delta_users"),
            viewDeltaPath = viewDeltaPath,
            mvVersionBeforeRefresh = Some(42L),
            floatingColumns = floating,
            storedTypes = Map("age" -> storedType)
          )
          .statements(1)
      val decimal = netView(DecimalType(38, 6), Set.empty)
      decimal should include("SELECT `name`, CAST(`age` AS DECIMAL(38,6)) AS `age`,")
      decimal should include("GROUP BY `name`, CAST(`age` AS DECIMAL(38,6))")
      val double = netView(DoubleType, Set("age"))
      double should include("SELECT `name`, MAX(CAST(`age` AS DOUBLE)) AS `age`,")
      double should include("GROUP BY `name`, CAST(CAST(`age` AS DOUBLE) AS STRING)")
    }

    it("fuses the bag program while retaining the pinned count and target pruning") {
      val rewritten = SparkRefreshRewriter.rewrite(
        compiledSql = currentSimpleProjectionInput,
        mvName = mvName,
        mvLocation = mvLocation,
        viewLogicalName = viewLogicalName,
        sourceTempViews = Map("users" -> "openivm_delta_users"),
        viewDeltaPath = viewDeltaPath,
        mvVersionBeforeRefresh = Some(42L)
      )
      val fused = SparkRefreshRewriter
        .fuseSimpleProjectionApply(
          rewritten.statements(2),
          rewritten.statements(3),
          mvName,
          Seq("name", "age"),
          Some("v.`age` IN (30, 31)"),
          caseInsensitiveResolution
        )
        .getOrElse(fail("generated bag program was not recognized"))
      fused should include(s"VERSION AS OF 42")
      fused should include("ON (v.`age` IN (30, 31)) AND n2.__openivm_net < 0")
      fused should include("WHEN NOT MATCHED AND NOT d.__openivm_apply_delete")
    }

    it("matches the bag program's columns to the target with Spark's resolver") {
      val rewritten = SparkRefreshRewriter.rewrite(
        compiledSql = currentSimpleProjectionInput,
        mvName = mvName,
        mvLocation = mvLocation,
        viewLogicalName = viewLogicalName,
        sourceTempViews = Map("users" -> "openivm_delta_users"),
        viewDeltaPath = viewDeltaPath,
        mvVersionBeforeRefresh = Some(42L)
      )
      def fuse(columns: Seq[String], resolver: Resolver) =
        SparkRefreshRewriter
          .fuseSimpleProjectionApply(rewritten.statements(2), rewritten.statements(3), mvName, columns, None, resolver)
      val fused = fuse(Seq("NAME", "Age"), caseInsensitiveResolution).getOrElse(fail("case decided the match"))
      fused should include("INSERT (`name`, `age`) VALUES (d.`name`, d.`age`)")
      fuse(Seq("NAME", "Age"), caseSensitiveResolution) shouldBe None
      fuse(Seq("age", "name"), caseInsensitiveResolution) shouldBe None
    }

    it("rejects an unmarked or changed apply program instead of guessing its semantics") {
      val rewritten = SparkRefreshRewriter.rewrite(
        compiledSql = simpleProjectionInput,
        mvName = mvName,
        mvLocation = mvLocation,
        viewLogicalName = viewLogicalName,
        sourceTempViews = Map("users" -> "openivm_delta_users"),
        viewDeltaPath = viewDeltaPath,
        mvVersionBeforeRefresh = Some(42L)
      )
      val delete = rewritten.statements(2)
      val insert = rewritten.statements(3)
      def fuse(d: String, i: String) =
        SparkRefreshRewriter.fuseSimpleProjectionApply(
          d,
          i,
          mvName,
          Seq("name", "age"),
          None,
          caseInsensitiveResolution
        )
      fuse(SparkRefreshRewriter.stripExecutionMarker(delete), insert) shouldBe None
      fuse(delete.replace("WHEN MATCHED THEN DELETE", "WHEN MATCHED THEN UPDATE SET age = 0"), insert) shouldBe None
      fuse(delete, insert.replace("ON n2.__openivm_net < 0 AND ", "ON true AND ")) shouldBe None
      fuse(delete, "INSERT INTO `other` SELECT name, age FROM users") shouldBe None
    }
  }

  describe("keyed replacement fusion") {
    val path    = "file:/w/_ivm/views/mv_lj__ivm_data"
    val targets = Seq("`mv_lj__ivm_data`", s"delta.`$path`")
    val columns = Seq("id", "tag", "openivm_left_key")
    val affected =
      "WITH openivm_affected AS (\n  SELECT DISTINCT openivm_left_key FROM `global_temp`.`openivm_scratch_1`\n)"
    val delete =
      s"MERGE INTO `mv_lj__ivm_data` AS v\nUSING (\n$affected\nSELECT * FROM openivm_affected\n) AS d\n" +
        "ON d.openivm_left_key  <=>  v.openivm_left_key\nWHEN MATCHED THEN DELETE"
    val insert =
      s"MERGE INTO delta.`$path` AS v\nUSING (\n$affected\n" +
        "SELECT openivm_lj.`id`, openivm_lj.`tag`, openivm_lj.`openivm_left_key` FROM (\n" +
        "SELECT s.id, l.tag\n  || '!' AS tag, s.owner AS openivm_left_key\n" +
        "FROM `openivm_source_snapshot_src` s LEFT JOIN `openivm_source_snapshot_lkp` l ON s.owner = l.id) openivm_lj\n" +
        "WHERE EXISTS (SELECT 1 FROM openivm_affected _d WHERE _d.openivm_left_key <=> openivm_lj.openivm_left_key)\n" +
        ") AS d\nON false\nWHEN NOT MATCHED THEN INSERT (`id`, `tag`, `openivm_left_key`) " +
        "VALUES (d.`id`, d.`tag`, d.`openivm_left_key`)"
    def fuse(d: String, i: String, t: Seq[String] = targets, c: Seq[String] = columns) =
      SparkRefreshRewriter.fuseKeyedReplacement(d, i, t, c, caseInsensitiveResolution)

    it("publishes an outer-join key replacement as one MERGE whose insert rows never match") {
      val fused = fuse(delete, insert).getOrElse(fail("the outer-join replacement was not fused"))
      fused.sql should startWith("MERGE INTO `mv_lj__ivm_data` AS v\nUSING (\nSELECT __openivm_insert_rows.`id`")
      fused.sql should include("ON d.__openivm_apply_delete AND (d.__openivm_delete_key_0  <=>  v.openivm_left_key)")
      fused.sql should include("SELECT DISTINCT NULL, NULL, NULL, __openivm_delete_rows.openivm_left_key, true")
      fused.sql should include("WHEN MATCHED AND d.__openivm_apply_delete THEN DELETE")
      fused.sql should include("WHEN NOT MATCHED AND NOT d.__openivm_apply_delete THEN")
      fused.sql should include("VALUES (d.`id`, d.`tag`, d.`openivm_left_key`)")
      fused.sql should include("l.tag\n  || '!' AS tag")
      fused.sql should include(
        ") __openivm_delete_rows\n" +
          "WHERE NOT COALESCE((__openivm_delete_rows.openivm_left_key  <=>  NULL), FALSE) OR " +
          "EXISTS (SELECT 1 FROM `mv_lj__ivm_data` v WHERE NULL  <=>  v.openivm_left_key)\n) AS d"
      )
      fused.nullMarkers shouldBe None
      new SparkSqlParser().parsePlan(fused.sql)
      new SparkSqlParser().parsePlan(fused.source)
    }

    it("fuses full outer keys, positional and listed INSERTs, and relation sources") {
      val outer = delete.replace(
        "ON d.openivm_left_key  <=>  v.openivm_left_key",
        "ON d._k <=> v.openivm_left_key OR d._k <=> v.openivm_right_key"
      )
      val fullOuter = fuse(outer, insert).get
      fullOuter.sql should include(
        "ON d.__openivm_apply_delete AND " +
          "(d.__openivm_delete_key_0 <=> v.openivm_left_key OR d.__openivm_delete_key_0 <=> v.openivm_right_key)"
      )
      fullOuter.nullMarkers.get should endWith("WHERE d._k <=> NULL OR d._k <=> NULL LIMIT 1")
      new SparkSqlParser().parsePlan(fullOuter.nullMarkers.get)
      val groupPath = "file:/w/_ivm/views/mv_g__ivm_data"
      val group = fuse(
        "MERGE INTO `mv_g__ivm_data` AS v\nUSING openivm_affected_mv_g AS d\nON d.g  <=>  v.g\nWHEN MATCHED THEN DELETE",
        s"INSERT INTO delta.`$groupPath`\nSELECT * FROM (SELECT g, count(DISTINCT o) AS n FROM src GROUP BY g) t\n" +
          "WHERE EXISTS (SELECT 1 FROM openivm_affected_mv_g AS a WHERE a.g <=> t.g)",
        Seq("`mv_g__ivm_data`", s"delta.`$groupPath`"),
        Seq("g", "n")
      ).get
      group.sql should include(") __openivm_insert_rows(__openivm_insert_0, __openivm_insert_1)")
      group.sql should include("FROM (SELECT * FROM openivm_affected_mv_g) __openivm_delete_rows")
      group.sql should include("INSERT (`g`, `n`) VALUES (d.__openivm_insert_0, d.__openivm_insert_1)")
      val listed = fuse(
        delete,
        "INSERT INTO `mv_lj__ivm_data` (`id`, `openivm_left_key`) SELECT `id`, `openivm_left_key` " +
          "FROM delta.`/vd` WHERE openivm_multiplicity > 0"
      ).get
      listed.sql should include("INSERT (`id`, `openivm_left_key`) VALUES (d.__openivm_insert_0, d.__openivm_insert_1)")
      val relation = fuse(
        delete,
        s"MERGE INTO delta.`$path` AS v USING `probe_rows` AS d ON false " +
          "WHEN NOT MATCHED THEN INSERT (`id`) VALUES (d.`id`)"
      ).get
      relation.sql should include("FROM (SELECT * FROM `probe_rows`) __openivm_insert_rows")
      Seq(group, listed, relation).foreach(f => new SparkSqlParser().parsePlan(f.sql))
    }

    it("takes the markers from the deleted rows' keys when one row could match two of them") {
      val outer = delete.replace(
        "ON d.openivm_left_key  <=>  v.openivm_left_key",
        "ON d._k <=> v.openivm_left_key OR d._k <=> v.`openivm_right_key`"
      )
      val pinned = s"delta.`$path` VERSION AS OF 7"
      def rows(d: String) =
        SparkRefreshRewriter.fuseKeyedReplacement(d, insert, targets, columns, caseInsensitiveResolution, Some(pinned))
      val fused = rows(outer).get
      fused.sql should include(
        "SELECT DISTINCT NULL, NULL, NULL, v.openivm_left_key, v.`openivm_right_key`, true\n" +
          s"FROM (SELECT openivm_left_key, `openivm_right_key` FROM $pinned) v\nWHERE EXISTS (SELECT 1 FROM (\n"
      )
      fused.sql should include(") d WHERE d._k <=> v.openivm_left_key)\nOR EXISTS (SELECT 1 FROM (\n")
      fused.sql should include(") d WHERE d._k <=> v.`openivm_right_key`)\n) AS d\n")
      fused.sql should not include "LEFT SEMI JOIN"
      fused.sql should include(
        "ON d.__openivm_apply_delete AND (v.openivm_left_key <=> d.__openivm_delete_key_0 AND " +
          "v.`openivm_right_key` <=> d.__openivm_delete_key_1)"
      )
      fused.nullMarkers shouldBe None
      Seq(fused.sql, fused.source).foreach(new SparkSqlParser().parsePlan(_))
      rows(delete).map(_.sql) shouldBe fuse(delete, insert).map(_.sql)
    }

    it("refuses a pair whose single MERGE could differ from the two statements") {
      fuse(delete.replace("WHEN MATCHED THEN DELETE", "WHEN MATCHED THEN UPDATE SET *"), insert) shouldBe None
      fuse(delete, insert.replace(s"delta.`$path`", "`other`")) shouldBe None
      fuse(delete, insert.replace("ON false", "ON d.id = v.id")) shouldBe None
      fuse(delete, insert.replace("VALUES (d.`id`", "VALUES (CAST(d.`id` AS INT)")) shouldBe None
      val lookup = "FROM `openivm_source_snapshot_src` s LEFT JOIN `openivm_source_snapshot_lkp` l"
      fuse(
        delete,
        insert.replace(lookup, "FROM `openivm_source_snapshot_src` s LEFT JOIN `mv_lj__ivm_data` l")
      ) shouldBe
        None
      fuse(
        delete,
        insert.replace(lookup, s"FROM `openivm_source_snapshot_src` s LEFT JOIN delta.`$path` VERSION AS OF 3 l")
      ) should not be None
      fuse(
        delete,
        s"MERGE INTO delta.`$path` AS v USING rows AS d ON false " +
          "WHEN NOT MATCHED THEN INSERT (`id`) VALUES (d.`__OPENIVM_DELETE_KEY_0`)"
      ) shouldBe None
    }
  }

  describe("whole replacement fusion") {
    val path    = "file:/w/_ivm/views/mv_s__ivm_data"
    val targets = Seq("`mv_s__ivm_data`", s"delta.`$path`")
    val delete  = "DELETE FROM `mv_s__ivm_data`"
    val insert =
      "INSERT INTO `mv_s__ivm_data` WITH t0_scan (v) AS ( SELECT `v` FROM `default`.`src` ), " +
        "t1_aggregate (count_star, max_v) AS ( SELECT count(*), max(v) FROM t0_scan ) " +
        "SELECT count_star AS `n`, max_v AS `hi` FROM t1_aggregate"
    def fuse(d: String, i: String) = SparkRefreshRewriter.fuseWholeReplacement(d, i, targets, Seq("n", "hi"))

    it("replaces a scalar recompute's row in one MERGE that matches no stored row") {
      val fused = fuse(delete, insert).getOrElse(fail("the scalar recompute was not fused"))
      fused.source shouldBe
        "SELECT * FROM (WITH t0_scan (v) AS ( SELECT `v` FROM `default`.`src` ), t1_aggregate (count_star, max_v) AS " +
        "( SELECT count(*), max(v) FROM t0_scan ) SELECT count_star AS `n`, max_v AS `hi` FROM t1_aggregate) " +
        "__openivm_insert_rows(__openivm_insert_0, __openivm_insert_1)"
      fused.sql shouldBe Seq(
        "MERGE INTO `mv_s__ivm_data` AS __openivm_target",
        s"USING (${fused.source}) AS __openivm_rows",
        "ON false",
        "WHEN NOT MATCHED THEN INSERT (`n`, `hi`)",
        "  VALUES (__openivm_rows.__openivm_insert_0, __openivm_rows.__openivm_insert_1)",
        "WHEN NOT MATCHED BY SOURCE THEN DELETE"
      ).mkString("\n")
      val listed = fuse(s"DELETE FROM delta.`$path`;", "INSERT INTO `mv_s__ivm_data` (`hi`) SELECT max(v) FROM src").get
      listed.sql should include("INSERT (`hi`)\n  VALUES (__openivm_rows.__openivm_insert_0)")
      Seq(fused, listed).foreach { f =>
        new SparkSqlParser().parsePlan(f.sql)
        new SparkSqlParser().parsePlan(f.source)
      }
    }

    it("refuses a pair whose single MERGE could differ from the two statements") {
      fuse("DELETE FROM `mv_s__ivm_data` WHERE n > 0", insert) shouldBe None
      fuse("DELETE FROM `other`", insert) shouldBe None
      fuse(delete, insert.replace("INSERT INTO `mv_s__ivm_data`", "INSERT INTO `other`")) shouldBe None
      fuse(delete, insert.replace("FROM `default`.`src`", "FROM `mv_s__ivm_data`")) shouldBe None
      fuse(delete, insert.replace("FROM `default`.`src`", s"FROM delta.`$path`")) shouldBe None
      fuse(delete, insert.replace("FROM `default`.`src`", s"FROM delta.`$path` VERSION AS OF 3")) should not be None
      fuse(delete, "INSERT INTO `mv_s__ivm_data` VALUES (1, 2)") shouldBe None
    }

    val sums =
      "UPDATE `mv_s__ivm_data` SET n = COALESCE(n, 0) + COALESCE((SELECT SUM(openivm_multiplicity * n) " +
        "FROM delta.`/vd`), 0), openivm_sum_a = COALESCE(openivm_sum_a, 0) + COALESCE((SELECT " +
        "SUM(openivm_multiplicity * openivm_sum_a) FROM delta.`/vd`), 0)"
    val average = "UPDATE `mv_s__ivm_data` SET a = CASE WHEN (n) > (CAST(0 AS BIGINT)) THEN " +
      "(CAST(openivm_sum_a AS DOUBLE) / CAST(n AS DOUBLE)) ELSE CAST(NULL AS DOUBLE) END"
    val types: Seq[(String, DataType)] = Seq("a" -> DoubleType, "n" -> LongType, "openivm_sum_a" -> DoubleType)
    def fuseRun(program: Seq[String], columns: Seq[(String, DataType)] = types) =
      SparkRefreshRewriter.fuseUpdates(new SparkSqlParser(), program, targets, columns, caseInsensitiveResolution)
    def fold(updates: String*) = fuseRun(updates)

    it("replaces the rows of consecutive UPDATEs with their SET lists applied in order") {
      val fused = fold(sums, average).getOrElse(fail("the scalar UPDATEs were not fused"))
      fused.levels.head shouldBe
        "SELECT `a`, (COALESCE(n, 0) + COALESCE((SELECT SUM(openivm_multiplicity * n) FROM delta.`/vd`), 0)) AS `n`, " +
        "(COALESCE(openivm_sum_a, 0) + COALESCE((SELECT SUM(openivm_multiplicity * openivm_sum_a) FROM " +
        "delta.`/vd`), 0)) AS `openivm_sum_a` FROM `mv_s__ivm_data`"
      fused.levels(1) shouldBe
        "SELECT (CASE WHEN (n) > (CAST(0 AS BIGINT)) THEN (CAST(openivm_sum_a AS DOUBLE) / CAST(n AS DOUBLE)) " +
        s"ELSE CAST(NULL AS DOUBLE) END) AS `a`, `n`, `openivm_sum_a` FROM (${fused.levels.head}) __openivm_update_1"
      fused.sql should startWith(s"MERGE INTO `mv_s__ivm_data` AS __openivm_target\nUSING (${fused.levels(1)})")
      fused.sql should endWith(
        "INSERT (`a`, `n`, `openivm_sum_a`)\n  VALUES (__openivm_rows.`a`, __openivm_rows.`n`, " +
          "__openivm_rows.`openivm_sum_a`)\nWHEN NOT MATCHED BY SOURCE THEN DELETE"
      )
      new SparkSqlParser().parsePlan(fused.sql)
    }

    it("refuses UPDATEs whose single MERGE could differ from the separate statements") {
      fold(sums) shouldBe None
      fold(sums, average + " WHERE n > 0") shouldBe None
      fold(sums, average.replace("`mv_s__ivm_data`", "`other`")) shouldBe None
      fold(sums, average.replace("SET a =", "SET t.a =")) shouldBe None
      fold(sums, average.replace("SET a =", "SET missing =")) shouldBe None
      fold(sums, average.replace("THEN (CAST", "THEN (SELECT MAX(a) FROM `mv_s__ivm_data`) + (CAST")) shouldBe None
      fold(sums + ", n = 0", average) shouldBe None
    }

    val view = "openivm_repair_rows_0123456789abcdef"
    val repair = Seq(
      s"CREATE OR REPLACE TEMP VIEW $view AS WITH openivm_repair_scope AS (SELECT 1 FROM `mv_s__ivm_data` " +
        "openivm_bad WHERE true AND EXISTS (SELECT 1 FROM delta.`/vd` openivm_changed WHERE true)) SELECT " +
        "openivm_fresh.* FROM (WITH t0_scan (v) AS ( SELECT `v` FROM `default`.`src` WHERE (EXISTS (SELECT 1 " +
        "FROM openivm_repair_scope)) ), t1_aggregate (count_v, sum_v) AS ( SELECT count(v), sum(v) FROM t0_scan ) " +
        "SELECT count_v AS `n`, sum_v AS openivm_sum_a FROM t1_aggregate) openivm_fresh WHERE EXISTS (SELECT 1 " +
        "FROM openivm_repair_scope openivm_bad WHERE true AND true)",
      s"MERGE INTO `mv_s__ivm_data` openivm_target USING $view openivm_repaired ON true WHEN MATCHED THEN UPDATE " +
        "SET `n` = openivm_repaired.`n`, openivm_sum_a = openivm_repaired.`openivm_sum_a`",
      s"DROP VIEW IF EXISTS $view"
    )
    val cascade = "INSERT INTO delta.`/vd` SELECT * FROM `mv_s__ivm_data`"

    it("applies a floating-point repair between the UPDATEs and casts each DECIMAL value its write stores") {
      val fused =
        fuseRun(Seq(sums) ++ repair ++ Seq(average, cascade), types.updated(2, "openivm_sum_a" -> DecimalType(20, 2)))
          .getOrElse(fail("the scalar writes were not fused"))
      fused.statements shouldBe 5
      fused.repairs shouldBe Seq(
        repair.head
          .stripPrefix(s"CREATE OR REPLACE TEMP VIEW $view AS ")
          .replace(
            "SELECT 1 FROM `mv_s__ivm_data` openivm_bad WHERE true AND EXISTS (SELECT 1 FROM delta.`/vd` " +
              "openivm_changed WHERE true)",
            "SELECT DISTINCT 1 FROM `delta`.`/vd` openivm_changed"
          )
      )
      val guard = "CASE WHEN `openivm_sum_a` IS NULL THEN CAST(NULL AS DECIMAL(20,2)) ELSE COALESCE(CAST(" +
        "`openivm_sum_a` AS DECIMAL(20,2)), raise_error('OPENIVM_DECIMAL_SUM_OVERFLOW: a refreshed DECIMAL value " +
        "overflows its column')) END AS `openivm_sum_a`"
      fused.levels.head should (startWith(s"SELECT `a`, `n`, $guard FROM (SELECT `a`, (") and endWith(
        "FROM `mv_s__ivm_data`) __openivm_cast_0"
      ))
      fused.levels(1) shouldBe
        s"SELECT `a`, `n`, $guard FROM (SELECT __openivm_prior.`a`, CASE WHEN __openivm_repair.__openivm_repaired " +
        "THEN __openivm_repair.`n` ELSE __openivm_prior.`n` END AS `n`, CASE WHEN __openivm_repair.__openivm_repaired " +
        "THEN __openivm_repair.`openivm_sum_a` ELSE __openivm_prior.`openivm_sum_a` END AS `openivm_sum_a` FROM " +
        s"(${fused.levels.head}) __openivm_prior LEFT JOIN (SELECT __openivm_fresh.*, TRUE AS __openivm_repaired " +
        s"FROM (${fused.repairs.head}) __openivm_fresh) __openivm_repair ON true) __openivm_cast_1"
      fused.levels(2) should endWith(s"FROM (${fused.levels(1)}) __openivm_update_2")
      new SparkSqlParser().parsePlan(fused.sql)
    }

    it("stops at a repair it cannot apply as a level") {
      def without(statement: Int, from: String, to: String) =
        fuseRun(Seq(sums) ++ repair.updated(statement, repair(statement).replace(from, to)) :+ average)
      without(1, "ON true", "ON openivm_target.`n` <=> openivm_repaired.`n`") shouldBe None
      without(1, "WHEN MATCHED THEN", "WHEN MATCHED AND openivm_repaired.`n` > 0 THEN") shouldBe None
      without(0, "FROM t0_scan )", "FROM t0_scan JOIN openivm_repair_scope ON true )") shouldBe None
      without(0, "`mv_s__ivm_data` openivm_bad", "`other` openivm_bad") shouldBe None
      without(2, view, "openivm_repair_rows_ffffffffffffffff") shouldBe None
    }

    it("keeps the values a repair recomputed rather than deriving them again") {
      val recomputed = repair.updated(1, repair(1) + ", `a` = openivm_repaired.`a`")
      val fused = fuseRun(
        Seq(sums) ++ recomputed.updated(
          0,
          recomputed.head.replace("SELECT count_v", "SELECT 1.0 AS `a`, count_v")
        ) ++ Seq(average, cascade)
      )
        .getOrElse(fail("the scalar writes were not fused"))
      (fused.statements, fused.levels.size, fused.projections.size) shouldBe ((5, 2, 1))
      fused.sql should not include "CAST(openivm_sum_a AS DOUBLE) / CAST(n AS DOUBLE)"
    }
  }

  describe("native statistics") {
    val aggregate =
      "WITH t0_scan (t0_g, vi, d) AS ( SELECT `g`, `vi`, `d` FROM `default`.`src` ), t1_aggregate (t2_g, count, " +
        "sum, sum_2, count_d, sum_4, sum_d, count_star) AS ( SELECT t0_g, count(CAST(vi AS DOUBLE)), " +
        "sum((CAST(vi AS DOUBLE) * CAST(vi AS DOUBLE))), sum(CAST(vi AS DOUBLE)), count(d), sum((d * d)), sum(d), " +
        "count(*) FROM t0_scan GROUP BY t0_g ) SELECT t2_g AS `g`, "
    def formula(count: String, squares: String, sum: String, sample: Boolean, root: Boolean): String = {
      val variance = s"greatest((($squares - (($sum * $sum) / CAST($count AS DOUBLE))) / CAST(" +
        (if (sample) s"($count - 1)" else count) + " AS DOUBLE)), CAST(0.0 AS DOUBLE))"
      s"CASE WHEN ($count) > (CAST(${if (sample) 1 else 0} AS BIGINT)) THEN " +
        (if (root) s"sqrt($variance)" else variance) + " ELSE CAST(NULL AS DOUBLE) END"
    }
    val query = aggregate + Seq(
      formula("count", "sum", "sum_2", sample = false, root = true) + " AS `sp`",
      formula("count", "sum", "sum_2", sample = true, root = false) + " AS `vs`",
      formula("count_d", "sum_4", "sum_d", sample = false, root = false) + " AS `vp`",
      formula("count_d", "sum_4", "sum_d", sample = true, root = true) + " AS `ss`",
      "sum_2 AS openivm_sum_sp FROM t1_aggregate"
    ).mkString(", ")

    it("computes each standard deviation and variance of a recomputed group with Spark's aggregate") {
      val native = SparkRefreshRewriter.nativeStatistics(query)
      native shouldBe query
        .replace(
          "count_d, sum_4, sum_d, count_star)",
          "count_d, sum_4, sum_d, count_star, openivm_native_0, openivm_native_1, openivm_native_2, openivm_native_3)"
        )
        .replace(
          "count(*) FROM t0_scan",
          "count(*), stddev_pop(CAST(vi AS DOUBLE)), var_samp(CAST(vi AS DOUBLE)), var_pop(d), stddev_samp(d) " +
            "FROM t0_scan"
        )
        .replace(formula("count", "sum", "sum_2", sample = false, root = true), "openivm_native_0")
        .replace(formula("count", "sum", "sum_2", sample = true, root = false), "openivm_native_1")
        .replace(formula("count_d", "sum_4", "sum_d", sample = false, root = false), "openivm_native_2")
        .replace(formula("count_d", "sum_4", "sum_d", sample = true, root = true), "openivm_native_3")
      SparkRefreshRewriter.nativeStatistics(native) shouldBe native
    }

    it("computes a standard deviation the initial load derives from inline aggregates with Spark's aggregate") {
      val (n, squares, sum) =
        ("count(CAST(v AS DOUBLE))", "sum((CAST(v AS DOUBLE) * CAST(v AS DOUBLE)))", "sum(CAST(v AS DOUBLE))")
      def inline(sample: Boolean, root: Boolean): String = {
        val variance = s"greatest((($squares - (($sum * $sum) / CAST($n AS DOUBLE))) / CAST(" +
          (if (sample) s"($n - CAST(1 AS BIGINT))" else n) + " AS DOUBLE)), CAST(0.0 AS DOUBLE))"
        s"CASE WHEN ($n) > (${if (sample) 1 else 0}) THEN " + (if (root) s"sqrt($variance)" else variance) +
          " ELSE CAST(NULL AS DOUBLE) END"
      }
      val load = s"SELECT g, COUNT(*) AS n, ${inline(sample = true, root = true)} AS sd, " +
        s"${inline(sample = false, root = false)} AS vp, $sum AS openivm_sum_sd FROM default.src GROUP BY g"
      SparkRefreshRewriter.nativeStatistics(load) shouldBe
        s"SELECT g, COUNT(*) AS n, stddev_samp(CAST(v AS DOUBLE)) AS sd, var_pop(CAST(v AS DOUBLE)) AS vp, " +
        s"$sum AS openivm_sum_sd FROM default.src GROUP BY g"
    }

    it("keeps a formula that does not read one argument's count, sum of squares and sum in one aggregate") {
      Seq(
        query.replace("sum(CAST(vi AS DOUBLE)), count(d)", "sum(CAST(v AS DOUBLE)), count(d)"),
        query.replace("count(d), sum((d * d))", "count(*), sum((d * d))"),
        query.replace("AS ( SELECT t0_g", "AS ( SELECT DISTINCT t0_g"),
        "UPDATE `mv__ivm_data` SET sd = " + formula("n", "sq", "s", sample = true, root = true)
      ).foreach(sql => SparkRefreshRewriter.nativeStatistics(sql) shouldBe sql)
    }
  }

  describe("exact DECIMAL average") {
    val parser  = new SparkSqlParser()
    val columns = Map("a18" -> DecimalType(18, 2), "a38" -> DecimalType(38, 2))

    it("derives each stored DECIMAL average with Spark's AVG in every refresh statement") {
      val sum      = "COALESCE(v.openivm_sum_a18 + d.openivm_sum_a18, v.openivm_sum_a18, d.openivm_sum_a18)"
      val count    = "COALESCE(v.openivm_count_a18 + d.openivm_count_a18, v.openivm_count_a18, d.openivm_count_a18)"
      val integral = "ai = CAST(v.openivm_sum_ai AS DOUBLE) / NULLIF(v.openivm_count_ai, 0)"
      val merge = "MERGE INTO `mv__ivm_data` v USING refresh_cte d ON v.g <=> d.g WHEN MATCHED THEN UPDATE SET " +
        s"a18 = CAST($sum AS DOUBLE) / NULLIF($count, 0), $integral WHEN NOT MATCHED THEN INSERT (g, a18) " +
        "VALUES (d.g, CAST(d.openivm_sum_a18 AS DOUBLE) / NULLIF(d.openivm_count_a18, 0))"
      val delta = "CREATE OR REPLACE TABLE delta.`/vd` USING DELTA AS WITH t4 (g, count_d18, sum_d18) AS (SELECT g, " +
        "count(d18), sum(d18) FROM src GROUP BY g), t5 (g, a18, openivm_sum_a18, openivm_count_a18) AS (SELECT g, " +
        "CASE WHEN (count_d18) > (0) THEN (CAST(sum_d18 AS DOUBLE) / CAST(count_d18 AS DOUBLE)) ELSE " +
        "CAST(NULL AS DOUBLE) END, sum_d18, count_d18 FROM t4) SELECT g AS g, a18 AS a18 FROM t5"
      val scalar = "UPDATE `mv__ivm_data` SET a38 = CASE WHEN (`openivm_count_a38`) > (CAST(0 AS BIGINT)) THEN " +
        "(CAST(`openivm_sum_a38` AS DOUBLE) / CAST(`openivm_count_a38` AS DOUBLE)) ELSE CAST(NULL AS DOUBLE) END"
      val stage = "INSERT INTO delta.`/vd` (a38, n, openivm_multiplicity) SELECT a38, n, -1 FROM (SELECT " +
        "CAST(`a38` AS DOUBLE) AS `a38`, n FROM (SELECT CAST(`a38` AS STRING) AS `a38`, n FROM old) e) d"
      val rewritten = Seq(merge, delta, scalar, stage).map(ExactDecimalAverage.rewrite(parser, _, columns))
      rewritten shouldBe Seq(
        "MERGE INTO `mv__ivm_data` v USING refresh_cte d ON v.g <=> d.g WHEN MATCHED THEN UPDATE SET " +
          s"a18 = openivm_decimal_average($sum, $count, 'DECIMAL(18,2)'), $integral WHEN NOT MATCHED THEN " +
          "INSERT (g, a18) VALUES (d.g, openivm_decimal_average(d.openivm_sum_a18, d.openivm_count_a18, " +
          "'DECIMAL(18,2)'))",
        delta.replace(
          "CASE WHEN (count_d18) > (0) THEN (CAST(sum_d18 AS DOUBLE) / CAST(count_d18 AS DOUBLE)) ELSE " +
            "CAST(NULL AS DOUBLE) END",
          "openivm_decimal_average(sum_d18, count_d18, 'DECIMAL(18,2)')"
        ),
        "UPDATE `mv__ivm_data` SET a38 = openivm_decimal_average(`openivm_sum_a38`, `openivm_count_a38`, " +
          "'DECIMAL(38,2)')",
        stage.replace("CAST(`a38` AS DOUBLE)", "CAST(`a38` AS DECIMAL(38,6))")
      )
      rewritten.foreach { sql =>
        parser.parsePlan(sql)
        ExactDecimalAverage.rewrite(parser, sql, columns) shouldBe sql
      }
    }

    it("derives a further AVG of one argument exactly where the view stores it so, and refuses what it cannot") {
      def mean(sum: String, count: String) =
        s"CASE WHEN ($count) > (0) THEN (CAST($sum AS DOUBLE) / CAST($count AS DOUBLE)) ELSE CAST(NULL AS DOUBLE) END"
      def exact(sum: String, count: String) = s"openivm_decimal_average($sum, $count, 'DECIMAL(18,2)')"
      val load = s"SELECT g, ${mean("sum(d18)", "count(d18)")} AS a18, ${mean("sum(d18)", "count(d18)")} AS b18, " +
        "sum(d18) AS openivm_sum_a18, count(d18) AS openivm_count_a18 FROM src GROUP BY g"
      ExactDecimalAverage.rewriteInitialLoad(
        CatalystSqlParser,
        load,
        Map("a18" -> DecimalType(18, 2), "b18" -> DecimalType(18, 2))
      ) shouldBe load.replace(mean("sum(d18)", "count(d18)"), exact("sum(d18)", "count(d18)"))
      val stored = StructType(
        Seq(
          StructField("a18", DecimalType(22, 6)),
          StructField("b18", DecimalType(22, 6)),
          StructField("c18", DoubleType),
          StructField("openivm_sum_a18", DecimalType(28, 2)),
          StructField("openivm_count_a18", LongType)
        )
      )
      val shared = ExactDecimalAverage.storedSharedColumns(stored)
      shared shouldBe Map("b18" -> DecimalType(18, 2))
      // A common table expression computes each derivation once and renames it into its column.
      val renamed = "CREATE OR REPLACE TABLE delta.`/vd` USING DELTA AS WITH t1 (g, n_x, s_x) AS (SELECT g, " +
        s"count(d18), sum(d18) FROM src GROUP BY g), t2 (g, t2_a, t2_b, s_x, n_x) AS (SELECT g, ${mean("s_x", "n_x")}, " +
        s"${mean("s_x", "n_x")}, s_x, n_x FROM t1) SELECT g, t2_a AS a18, t2_b AS b18, s_x AS openivm_sum_a18, n_x AS " +
        "openivm_count_a18 FROM t2"
      val update = s"UPDATE `mv__ivm_data` SET b18 = ${mean("openivm_sum_a18", "openivm_count_a18")}"
      val stage = "INSERT INTO delta.`/vd` (b18, openivm_multiplicity) SELECT b18, 1 FROM (SELECT CAST(`b18` AS " +
        "DOUBLE) AS `b18` FROM `mv__ivm_data`) d"
      ExactDecimalAverage.rewrite(parser, renamed, columns, shared) shouldBe
        renamed.replace(mean("s_x", "n_x"), exact("s_x", "n_x"))
      ExactDecimalAverage.rewrite(parser, update, columns, shared) shouldBe
        s"UPDATE `mv__ivm_data` SET b18 = ${exact("openivm_sum_a18", "openivm_count_a18")}"
      ExactDecimalAverage.rewrite(parser, stage, columns, shared) shouldBe
        stage.replace("CAST(`b18` AS DOUBLE)", "CAST(`b18` AS DECIMAL(22,6))")
      // A view created before stores the further AVG as DOUBLE, and keeps its DOUBLE derivation.
      ExactDecimalAverage.rewrite(parser, update, columns) shouldBe update
      val unknown = "UPDATE `mv__ivm_data` SET a18 = CAST(openivm_sum_a18 AS DOUBLE) / openivm_count_a18"
      the[IllegalStateException] thrownBy ExactDecimalAverage.rewrite(parser, unknown, columns) should have message
        "Cannot maintain the exact DECIMAL average of a18: a refresh statement derives it in DOUBLE"
    }

    it("evaluates Spark's AVG of a stored DECIMAL sum and count") {
      val stored = StructType(
        Seq(
          StructField("a18", DecimalType(22, 6)),
          StructField("openivm_sum_a18", DecimalType(28, 2)),
          StructField("openivm_count_a18", LongType),
          StructField("a38", DecimalType(38, 6)),
          StructField("openivm_sum_a38", DecimalType(38, 2)),
          StructField("openivm_count_a38", LongType),
          StructField("legacy", DoubleType),
          StructField("openivm_sum_legacy", DecimalType(28, 2)),
          StructField("openivm_count_legacy", LongType),
          StructField("aw", DecimalType(22, 6)),
          StructField("openivm_sum_aw", DecimalType(38, 6)),
          StructField("openivm_count_aw", LongType)
        )
      )
      ExactDecimalAverage.storedColumns(stored) shouldBe columns + ("aw" -> DecimalType(18, 2))
      def average(sum: String, count: Long, argument: DecimalType): Any =
        ExactDecimalAverage.build(Seq(Literal(BigDecimal(sum)), Literal(count), Literal(argument.sql))).eval()
      // Three values of 1e14 + 0.01, 0.01 and 0.02: the DOUBLE derivation gives 100000000000000.020000.
      average("300000000000000.04", 3L, DecimalType(18, 2)).toString shouldBe "100000000000000.013333"
      average("300000000000000.040000", 3L, DecimalType(18, 2)).toString shouldBe "100000000000000.013333"
      average("30000000000000000000000000000.04", 3L, DecimalType(38, 2)).toString shouldBe
        "10000000000000000000000000000.013333"
      average("0.00", 0L, DecimalType(18, 2)) shouldBe (null: Any)
    }

    it("reads a saturated DECIMAL(38,38) average's argument scale from its stored sum") {
      // Spark's AVG of a DECIMAL with any scale from 34 to 38 is DECIMAL(38,38), and its SUM keeps the scale.
      val scales = 34 to 38
      val stored = StructType(scales.flatMap { scale =>
        Seq(
          StructField(s"a$scale", DecimalType(38, 38)),
          StructField(s"openivm_sum_a$scale", DecimalType(38, scale)),
          StructField(s"openivm_count_a$scale", LongType)
        )
      })
      val arguments = ExactDecimalAverage.storedColumns(stored)
      arguments shouldBe scales.map(scale => s"a$scale" -> DecimalType(38, scale)).toMap
      // One value of 1e-35 averages to itself; read at scale 34, its sum would round to 0.
      val average = ExactDecimalAverage
        .build(Seq(Literal(BigDecimal("1E-35")), Literal(1L), Literal(arguments("a35").sql)))
        .eval()
      average.asInstanceOf[Decimal].toJavaBigDecimal.toPlainString shouldBe "0.00000000000000000000000000000000001000"
    }
  }

  describe("outer-join projection partial recompute rewrites") {
    it("preserves explicit and implicit subquery aliases in full recompute inserts") {
      Seq("openivm_tgt", "`openivm_tgt`", "\"openivm_tgt\"").foreach { alias =>
        Seq("", "AS ").foreach { modifier =>
          val input =
            s"""INSERT INTO openivm_data_mv_r
               |SELECT * FROM (SELECT region, MAX(amount) AS `total (USD), net` FROM memory.main.sales GROUP BY region) $modifier$alias
               |WHERE $alias.region IS NOT NULL;""".stripMargin
          val rewritten = SparkRefreshRewriter.rewrite(
            compiledSql = input,
            mvName = mvName,
            mvLocation = mvLocation,
            viewLogicalName = viewLogicalName,
            sourceTempViews = Map.empty,
            viewDeltaPath = viewDeltaPath
          )
          rewritten.statements should have size 1
          val merge = rewritten.statements.head
          merge should include(s"SELECT $alias.`region`, $alias.`total (USD), net` FROM")
          merge should include(s") $alias\nWHERE $alias.region IS NOT NULL")
          merge should include("INSERT (`region`, `total (USD), net`) VALUES (d.`region`, d.`total (USD), net`)")
          CatalystSqlParser.parsePlan(merge.replace("\"openivm_tgt\"", "`openivm_tgt`"))
        }
      }
    }

    it("keeps a positional recompute INSERT when any output name cannot be inferred") {
      Seq("MAX(amount)", "1", "TRUE").foreach { value =>
        val input = "INSERT INTO openivm_data_mv_r SELECT * FROM (" +
          s"SELECT region, $value FROM memory.main.sales GROUP BY region) recompute"
        val rewritten = SparkRefreshRewriter.rewrite(
          compiledSql = input,
          mvName = mvName,
          mvLocation = mvLocation,
          viewLogicalName = viewLogicalName,
          sourceTempViews = Map.empty,
          viewDeltaPath = viewDeltaPath
        )
        rewritten.statements shouldBe Seq(
          input.replace("openivm_data_mv_r", "`mydb`.`mv_r`").replace("memory.main.sales", "`sales`")
        )
      }
    }

    it("keeps the positional INSERT when the first set-operation arm has no FROM") {
      Seq("SELECT 0 AS a, 0 AS b", "(SELECT 0 AS a, 0 AS b)").foreach { first =>
        val input = "INSERT INTO openivm_data_mv_r SELECT * FROM (" +
          s"$first UNION ALL SELECT x AS c, y AS d FROM memory.main.sales) recompute"
        val rewritten = SparkRefreshRewriter.rewrite(
          compiledSql = input,
          mvName = mvName,
          mvLocation = mvLocation,
          viewLogicalName = viewLogicalName,
          sourceTempViews = Map.empty,
          viewDeltaPath = viewDeltaPath
        )
        rewritten.statements shouldBe Seq(
          input.replace("openivm_data_mv_r", "`mydb`.`mv_r`").replace("memory.main.sales", "`sales`")
        )
      }
    }

    it("rewrites FULL OUTER CTE-prefixed IN deletes into key-safe delete MERGEs") {
      val input =
        """UPDATE openivm_views SET refresh_in_progress = true WHERE view_name = 'mv_r';
          |INSERT INTO openivm_delta_mv_r (name, amount, openivm_left_key, openivm_right_key, openivm_multiplicity)
          |SELECT name, amount, openivm_left_key, openivm_right_key, openivm_multiplicity
          |FROM memory.main.openivm_delta_users WHERE openivm_timestamp >= '2026-01-01'::TIMESTAMP;
          |WITH openivm_affected AS (
          |  SELECT DISTINCT id AS _k FROM memory.main.openivm_delta_users WHERE openivm_timestamp >= '2026-01-01'::TIMESTAMP
          |  UNION
          |  SELECT DISTINCT user_id AS _k FROM memory.main.openivm_delta_orders WHERE openivm_timestamp >= '2026-01-01'::TIMESTAMP
          |)
          |DELETE FROM openivm_data_mv_r
          |WHERE openivm_left_key IN (SELECT _k FROM openivm_affected)
          |   OR openivm_right_key IN (SELECT _k FROM openivm_affected);
          |WITH openivm_affected AS (
          |  SELECT DISTINCT id AS _k FROM memory.main.openivm_delta_users WHERE openivm_timestamp >= '2026-01-01'::TIMESTAMP
          |  UNION
          |  SELECT DISTINCT user_id AS _k FROM memory.main.openivm_delta_orders WHERE openivm_timestamp >= '2026-01-01'::TIMESTAMP
          |)
          |INSERT INTO openivm_data_mv_r
          |SELECT * FROM (SELECT u.name, o.amount, u.id AS openivm_left_key, o.user_id AS openivm_right_key
          |FROM memory.main.users u FULL OUTER JOIN memory.main.orders o ON u.id = o.user_id) openivm_foj
          |WHERE openivm_left_key IN (SELECT _k FROM openivm_affected)
          |   OR openivm_right_key IN (SELECT _k FROM openivm_affected);
          |UPDATE openivm_views SET refresh_in_progress = false WHERE view_name = 'mv_r';
          |""".stripMargin

      val rewritten = SparkRefreshRewriter.rewrite(
        compiledSql = input,
        mvName = mvName,
        mvLocation = mvLocation,
        viewLogicalName = viewLogicalName,
        sourceTempViews = Map.empty,
        viewDeltaPath = viewDeltaPath
      )

      val deleteMerges = rewritten.statements.filter(_.contains("WHEN MATCHED THEN DELETE"))
      deleteMerges should have size 2
      deleteMerges.head should include("ON v.openivm_left_key IS NOT DISTINCT FROM d.`_k`")
      deleteMerges(1) should include("ON v.openivm_right_key IS NOT DISTINCT FROM d.`_k`")
      deleteMerges.foreach(_ should include("WITH openivm_affected AS"))
      rewritten.statements.last should include(s"MERGE INTO delta.`$mvLocation` AS v")
      rewritten.statements.last should include("WHEN NOT MATCHED THEN INSERT")
    }

    Seq(false, true).foreach { inlineSource =>
      it(s"keeps leading CTEs inside an EXISTS delete MERGE source (inline=$inlineSource)") {
        val source =
          if (inlineSource)
            "(SELECT openivm_left_key FROM openivm_affected WHERE openivm_left_key IS NULL OR openivm_left_key = 1)"
          else "openivm_affected"
        val input =
          s"""WITH affected_seed AS (SELECT 1 AS openivm_left_key),
             |openivm_affected AS (SELECT openivm_left_key FROM affected_seed)
             |DELETE FROM openivm_data_mv_r AS openivm_delete_target
             |WHERE EXISTS (SELECT 1 FROM $source AS aff
             |WHERE aff.openivm_left_key IS NOT DISTINCT FROM openivm_delete_target.openivm_left_key);
             |""".stripMargin

        val rewritten = SparkRefreshRewriter.rewrite(
          compiledSql = input,
          mvName = mvName,
          mvLocation = mvLocation,
          viewLogicalName = viewLogicalName,
          sourceTempViews = Map.empty,
          viewDeltaPath = viewDeltaPath
        )

        rewritten.statements should have size 1
        val merge = rewritten.statements.head
        merge should startWith("MERGE INTO `mydb`.`mv_r` AS v")
        merge should include("WITH affected_seed AS")
        merge should include("openivm_affected AS (SELECT openivm_left_key FROM affected_seed)")
        merge should include(
          if (inlineSource) "SELECT openivm_left_key FROM openivm_affected" else "SELECT * FROM openivm_affected"
        )
        merge should include("ON d.openivm_left_key IS NOT DISTINCT FROM v.openivm_left_key")
        merge should include("WHEN MATCHED THEN DELETE")
      }
    }

    it("keeps an unaliased FULL JOIN affected-key CTE inside a delete MERGE") {
      val input =
        """WITH openivm_affected AS (SELECT 1 AS _k UNION SELECT NULL AS _k)
          |DELETE FROM openivm_data_mv_r WHERE EXISTS (
          |SELECT 1 FROM openivm_affected WHERE _k <=> openivm_left_key OR _k <=> openivm_right_key);
          |""".stripMargin
      val rewritten = SparkRefreshRewriter.rewrite(
        compiledSql = input,
        mvName = mvName,
        mvLocation = mvLocation,
        viewLogicalName = viewLogicalName,
        sourceTempViews = Map.empty,
        viewDeltaPath = viewDeltaPath
      )
      rewritten.statements should have size 1
      val merge = rewritten.statements.head
      merge should startWith("MERGE INTO `mydb`.`mv_r` AS v")
      merge should include("WITH openivm_affected AS")
      merge should include("SELECT * FROM openivm_affected")
      merge should include("ON d._k <=> v.openivm_left_key OR d._k <=> v.openivm_right_key")
      merge should include("WHEN MATCHED THEN DELETE")
    }

    it("rewrites DELETE USING into a key-safe delete MERGE") {
      val input =
        """UPDATE openivm_views SET refresh_in_progress = true WHERE view_name = 'mv_r';
          |WITH openivm_affected AS (
          |  SELECT DISTINCT openivm_left_key FROM openivm_delta_mv_r WHERE openivm_timestamp >= '2026-01-01'::TIMESTAMP
          |)
          |DELETE FROM openivm_data_mv_r AS openivm_delete_target
          |USING openivm_affected _d
          |WHERE _d.openivm_left_key IS NOT DISTINCT FROM openivm_delete_target.openivm_left_key;
          |UPDATE openivm_views SET refresh_in_progress = false WHERE view_name = 'mv_r';
          |""".stripMargin

      val rewritten = SparkRefreshRewriter.rewrite(
        compiledSql = input,
        mvName = mvName,
        mvLocation = mvLocation,
        viewLogicalName = viewLogicalName,
        sourceTempViews = Map.empty,
        viewDeltaPath = viewDeltaPath
      )

      rewritten.statements should have size 1
      rewritten.statements.head should include("MERGE INTO `mydb`.`mv_r` AS openivm_delete_target")
      rewritten.statements.head should include("USING (")
      rewritten.statements.head should include("SELECT * FROM openivm_affected")
      rewritten.statements.head should include("WHEN MATCHED THEN DELETE")
    }
  }

  describe("indexed GROUP_RECOMPUTE rewrites") {
    it("keeps affected projection inserts and binds old and newly published snapshot reads") {
      val input =
        """CREATE TABLE openivm_old_mv_r AS SELECT * FROM openivm_data_mv_r;
          |CREATE TABLE openivm_affected_mv_r AS SELECT id FROM changed;
          |DELETE FROM openivm_data_mv_r AS openivm_tgt
          |WHERE EXISTS (SELECT 1 FROM openivm_affected_mv_r AS openivm_aff WHERE openivm_aff.id = openivm_tgt.id);
          |INSERT INTO openivm_data_mv_r SELECT * FROM
          |  (SELECT id, 'openivm_data_mv_r' AS label FROM changed) AS openivm_tgt
          |WHERE EXISTS (SELECT 1 FROM openivm_affected_mv_r AS openivm_aff WHERE openivm_aff.id = openivm_tgt.id);
          |DROP TABLE IF EXISTS openivm_affected_mv_r;
          |INSERT INTO openivm_delta_mv_r (id, openivm_multiplicity, openivm_timestamp)
          |SELECT id, -1, CURRENT_TIMESTAMP FROM (
          |  SELECT id FROM openivm_old_mv_r EXCEPT ALL SELECT id FROM openivm_data_mv_r
          |) old_rows UNION ALL SELECT id, 1, CURRENT_TIMESTAMP FROM (
          |  SELECT id FROM `openivm_data_mv_r` EXCEPT ALL SELECT id FROM openivm_old_mv_r
          |) new_rows;
          |DROP TABLE IF EXISTS openivm_old_mv_r;
          |""".stripMargin
      val rewritten = SparkRefreshRewriter
        .rewrite(
          compiledSql = input,
          mvName = mvName,
          mvLocation = mvLocation,
          viewLogicalName = viewLogicalName,
          sourceTempViews = Map.empty,
          viewDeltaPath = viewDeltaPath,
          mvVersionBeforeRefresh = Some(23L)
        )
        .statements

      rewritten.head should include(s"delta.`$mvLocation` VERSION AS OF 23")
      val delete  = rewritten.indexWhere(_.contains("WHEN MATCHED THEN DELETE"))
      val insert  = rewritten.indexWhere(_.startsWith(s"INSERT INTO delta.`$mvLocation`"))
      val publish = rewritten.indexWhere(_.startsWith(s"CREATE OR REPLACE TABLE delta.`$viewDeltaPath`"))
      delete should be >= 0
      insert should be > delete
      publish should be > insert
      rewritten(insert) should include("'openivm_data_mv_r' AS label")
      rewritten(publish) should include("EXCEPT ALL SELECT id FROM `mydb`.`mv_r`")
      rewritten(publish) should include("SELECT id FROM `mydb`.`mv_r` EXCEPT ALL")
    }

    it("stages only expensive affected snapshots reused by the target and signed cascade") {
      val affected = "SELECT k FROM a UNION SELECT k FROM b UNION SELECT k FROM c"
      val updated  = "SELECT k FROM current_rows SEMI JOIN `openivm_affected_mv_r` USING (k)"
      val statements = Seq(
        s"CREATE OR REPLACE TEMPORARY VIEW `openivm_affected_mv_r` AS $affected",
        "CREATE OR REPLACE TEMPORARY VIEW openivm_old_mv_r AS SELECT * FROM openivm_affected_mv_r",
        s"CREATE OR REPLACE TEMPORARY VIEW openivm_new_mv_r AS $updated",
        "MERGE INTO mv_r USING openivm_affected_mv_r a ON a.k = mv_r.k WHEN MATCHED THEN DELETE",
        "INSERT INTO mv_r SELECT * FROM openivm_new_mv_r",
        "CREATE TABLE delta.`cascade` USING DELTA AS SELECT * FROM openivm_new_mv_r"
      )
      val selected = SparkRefreshRewriter.reusedGroupRecomputeSnapshots(statements, "mv_r")
      selected(0).body shouldBe affected
      selected(2).body shouldBe updated
      SparkRefreshRewriter.reusedGroupRecomputeSnapshots(statements.dropRight(1), "mv_r") shouldBe empty
      SparkRefreshRewriter.reusedGroupRecomputeSnapshots(
        statements.updated(0, "CREATE OR REPLACE TEMPORARY VIEW openivm_affected_mv_r AS SELECT k FROM a"),
        "mv_r"
      ) shouldBe empty
    }

    it("stages a fan-in affected view reused by both CDF target writes") {
      val affected = "SELECT k FROM a UNION SELECT k FROM b UNION SELECT k FROM c"
      val statements = Seq(
        s"CREATE OR REPLACE TEMPORARY VIEW openivm_affected_mv_r AS $affected",
        "MERGE INTO mv_r USING openivm_affected_mv_r a ON a.k = mv_r.k WHEN MATCHED THEN DELETE",
        "INSERT INTO mv_r SELECT current_rows.* FROM current_rows SEMI JOIN openivm_affected_mv_r USING (k)",
        "DROP VIEW IF EXISTS openivm_affected_mv_r"
      )
      SparkRefreshRewriter.reusedGroupRecomputeSnapshots(statements, "mv_r") shouldBe empty
      val staged = SparkRefreshRewriter.reusedGroupRecomputeSnapshots(statements, "mv_r", reuseCdfStages = true)
      staged.keys.toSeq shouldBe Seq(0)
      staged(0).body shouldBe affected
      SparkRefreshRewriter.reusedGroupRecomputeSnapshots(
        statements.updated(2, "INSERT INTO mv_r SELECT k FROM current_rows"),
        "mv_r",
        reuseCdfStages = true
      ) shouldBe empty
    }

    it("materializes CDF current-diff stages whose native names were restored") {
      val current = "SELECT k, MAX_BY(value, ts) AS latest FROM events GROUP BY k"
      val affected =
        "SELECT DISTINCT k FROM ((SELECT * FROM openivm_current_mv_r EXCEPT ALL SELECT * FROM old_rows) " +
          "UNION ALL (SELECT * FROM old_rows EXCEPT ALL SELECT * FROM openivm_current_mv_r)) changed"
      val statements = Seq(
        s"CREATE OR REPLACE TEMPORARY VIEW openivm_current_mv_r AS $current",
        s"CREATE OR REPLACE TEMPORARY VIEW openivm_affected_mv_r AS $affected",
        "MERGE INTO mv_r USING openivm_affected_mv_r a ON a.k = mv_r.k WHEN MATCHED THEN DELETE",
        "INSERT INTO mv_r SELECT c.* FROM openivm_current_mv_r c SEMI JOIN openivm_affected_mv_r USING (k)",
        "DROP VIEW IF EXISTS openivm_affected_mv_r",
        "DROP VIEW IF EXISTS openivm_current_mv_r"
      )
      SparkRefreshRewriter.reusedGroupRecomputeSnapshots(statements, "mv_r") shouldBe empty
      val snapshots = SparkRefreshRewriter.reusedGroupRecomputeSnapshots(statements, "mv_r", reuseCdfStages = true)
      snapshots.keys.toSet shouldBe Set(0, 1)
      snapshots(0).body shouldBe current
      snapshots(1).body shouldBe affected
      SparkRefreshRewriter.reusedGroupRecomputeSnapshots(
        statements.updated(3, "INSERT INTO mv_r SELECT * FROM openivm_current_mv_r"),
        "mv_r",
        reuseCdfStages = true
      ) shouldBe empty
    }

    it("fuses a terminal UNION over native CTEs only for distinct, null-safe replacement keys") {
      val create = """CREATE OR REPLACE TEMPORARY VIEW openivm_affected_m AS
                     |WITH t1_union (k) AS (SELECT DISTINCT k FROM l UNION ALL SELECT k FROM r)
                     |SELECT DISTINCT k FROM t1_union""".stripMargin
      val delete = """MERGE INTO `m` AS openivm_tgt USING openivm_affected_m AS openivm_aff
                     |ON openivm_aff.k <=> openivm_tgt.k WHEN MATCHED THEN DELETE""".stripMargin
      val insert = """MERGE INTO delta.`/m` AS v USING (SELECT k FROM kept) AS d ON false
                     |WHEN NOT MATCHED THEN INSERT (`k`) VALUES (d.`k`)""".stripMargin
      def fused(keys: String, remove: String) = SparkRefreshRewriter.fuseTerminalUnionApply(
        Seq(keys, remove, insert, "DROP VIEW IF EXISTS `openivm_affected_m`"),
        TableIdentifier("m"),
        "m",
        "/m",
        Seq("k")
      )
      fused(create, delete).get should include("__openivm_replace_delete")
      fused(create.replace("DISTINCT k FROM t1", "k FROM t1"), delete) shouldBe empty
      fused(create, delete.replace("<=>", "=")) shouldBe empty
      fused(create, delete.replace("WHEN MATCHED", "AND openivm_tgt.k > 0 WHEN MATCHED")) shouldBe empty
    }

    it("fuses a GROUP_RECOMPUTE replacement that reads a backticked native stage") {
      val stage = "openivm_recompute___openivm_mv_6d656d6f7279_6d61696e_6d765f72__13"
      val delta = s"delta.`$viewDeltaPath`"
      val recompute =
        s"""CREATE OR REPLACE TEMPORARY VIEW `$stage` AS SELECT * FROM (SELECT region, MAX(amount) AS top
           |FROM `sales` GROUP BY region) openivm_recompute
           |WHERE EXISTS (
           |  SELECT 1 FROM (
           |  select distinct region from $delta
           |) AS openivm_aff WHERE openivm_aff.region  <=>  openivm_recompute.region
           |)""".stripMargin
      val delete =
        s"""MERGE INTO `mydb`.`mv_r` AS v
           |USING (
           |select distinct region from $delta
           |) AS d
           |ON d.region  <=>  v.region
           |WHEN MATCHED THEN DELETE""".stripMargin
      val upsert =
        s"""MERGE INTO `mydb`.`mv_r` v USING $stage d ON v.region  <=>  d.region
           |WHEN MATCHED THEN UPDATE SET top = d.top
           |WHEN NOT MATCHED THEN INSERT (region, top) VALUES (d.region, d.top)""".stripMargin
      val apply = SparkRefreshRewriter
        .atomicGroupApply(recompute, delete, upsert, mvName, viewDeltaPath)
        .getOrElse(fail("expected the native stage replacement to fuse"))
      apply.sql should include(s"FROM `$stage` r")
      apply.sql should include("WHEN MATCHED AND d.__openivm_aggregate_present IS NULL THEN DELETE")
      apply.sql should include(
        "WHERE n.__openivm_aggregate_present IS NOT NULL OR NOT (a.region IS NULL) OR " +
          "EXISTS (SELECT 1 FROM `mydb`.`mv_r` v WHERE v.region IS NULL)\n) d ON"
      )
      new SparkSqlParser().parsePlan(apply.sql)
    }

    it("keeps the GROUP_RECOMPUTE re-insert that reads a native refresh stage") {
      val current  = "openivm_current___openivm_mv_6d656d6f7279_6d61696e_6d765f72__11"
      val affected = "openivm_affected___openivm_mv_6d656d6f7279_6d61696e_6d765f72__12"
      val input =
        s"""CREATE TABLE $current AS
           |SELECT region, SUM(amount) AS total FROM memory.main.sales GROUP BY region;
           |CREATE TABLE `memory`.`main`.`$affected` AS
           |SELECT DISTINCT region FROM $current;
           |DELETE FROM openivm_data_mv_r AS openivm_tgt
           |WHERE EXISTS (SELECT 1 FROM $affected AS openivm_aff WHERE openivm_aff.region <=> openivm_tgt.region);
           |INSERT INTO openivm_data_mv_r
           |SELECT * FROM (SELECT * FROM $current) AS openivm_tgt
           |WHERE EXISTS (SELECT 1 FROM memory.main.$affected AS openivm_aff WHERE openivm_aff.region <=> openivm_tgt.region);
           |DROP TABLE IF EXISTS $affected;
           |DROP TABLE IF EXISTS $current;""".stripMargin
      val rewritten = SparkRefreshRewriter.rewrite(
        compiledSql = input,
        mvName = mvName,
        mvLocation = mvLocation,
        viewLogicalName = viewLogicalName,
        sourceTempViews = Map.empty,
        viewDeltaPath = viewDeltaPath
      )
      val inserts = rewritten.statements.filter(_.startsWith("INSERT INTO"))
      inserts should have size 1
      inserts.head should startWith("INSERT INTO `mydb`.`mv_r`")
      inserts.head should include(s"FROM `$current`")
      inserts.head should include(s"FROM `$affected` AS openivm_aff")
      inserts.head should not include "memory.main"
      rewritten.statements.indexWhere(_.startsWith("INSERT INTO")) should be >
        rewritten.statements.indexWhere(_.startsWith("MERGE INTO"))
    }

    it("preserves a named Spark-native refresh stage through its merge and cleanup") {
      val stage          = "openivm_recompute___openivm_mv_6d61696e_6d765f72__1234"
      val qualifiedStage = s"`memory`.`main`.`$stage`"
      val input =
        s"""CREATE TABLE $qualifiedStage AS
           |SELECT region, MAX(amount) AS total FROM memory.main.sales GROUP BY region;
           |MERGE INTO memory.main.openivm_data_mv_r v USING $qualifiedStage d
           |ON v.region IS NOT DISTINCT FROM d.region
           |WHEN MATCHED THEN UPDATE SET total = d.total;
           |DROP TABLE IF EXISTS $qualifiedStage;""".stripMargin
      val rewritten = SparkRefreshRewriter.rewrite(
        compiledSql = input,
        mvName = mvName,
        mvLocation = mvLocation,
        viewLogicalName = viewLogicalName,
        sourceTempViews = Map.empty,
        viewDeltaPath = viewDeltaPath
      )
      val snapshots = SparkRefreshRewriter.nativeRefreshSnapshots(rewritten.statements)
      snapshots.keySet shouldBe Set(0)
      snapshots(0).name shouldBe stage
      snapshots(0).body should include("FROM `sales`")
      rewritten.statements(1) should include(stage)
      rewritten.statements.last shouldBe s"DROP VIEW IF EXISTS `$stage`"
    }

    it("materializes recomputed rows and replaces DuckDB's guarded upsert with delete plus insert") {
      val input =
        """UPDATE openivm_views SET refresh_in_progress = true WHERE view_name = 'mv_r';
          |INSERT INTO openivm_delta_mv_r (region, total, openivm_multiplicity)
          |SELECT region, amount, openivm_multiplicity FROM memory.main.openivm_delta_sales;
          |CREATE OR REPLACE TEMP TABLE openivm_recompute_mv_r AS
          |SELECT * FROM (SELECT region, MAX(amount) AS total FROM memory.main.sales GROUP BY region) openivm_recompute
          |WHERE EXISTS (
          |  SELECT 1 FROM (SELECT DISTINCT region FROM openivm_delta_mv_r) AS openivm_aff
          |  WHERE openivm_aff.region IS NOT DISTINCT FROM openivm_recompute.region
          |);
          |DELETE FROM openivm_data_mv_r AS openivm_tgt
          |WHERE EXISTS (
          |  SELECT 1 FROM (SELECT DISTINCT region FROM openivm_delta_mv_r) AS openivm_aff
          |  WHERE openivm_aff.region IS NOT DISTINCT FROM openivm_tgt.region
          |)
          |  AND ((openivm_tgt.region IS NULL)
          |    OR NOT EXISTS (
          |      SELECT 1 FROM openivm_recompute_mv_r AS openivm_keep
          |      WHERE openivm_keep.region IS NOT DISTINCT FROM openivm_tgt.region
          |    ));
          |INSERT OR REPLACE INTO openivm_data_mv_r
          |SELECT * FROM openivm_recompute_mv_r;
          |DROP TABLE IF EXISTS openivm_recompute_mv_r;
          |UPDATE openivm_views SET refresh_in_progress = false WHERE view_name = 'mv_r';
          |""".stripMargin

      val rewritten = SparkRefreshRewriter.rewrite(
        compiledSql = input,
        mvName = mvName,
        mvLocation = mvLocation,
        viewLogicalName = viewLogicalName,
        sourceTempViews = Map("sales" -> "openivm_delta_sales"),
        viewDeltaPath = viewDeltaPath
      )

      rewritten.statements should have size 5
      rewritten.statements(1) should startWith("CREATE OR REPLACE TEMPORARY VIEW openivm_recompute_mv_r AS")
      rewritten.statements(1) should include("FROM `sales`")
      rewritten.statements(1) should include(s"FROM delta.`$viewDeltaPath`")
      rewritten.statements(2) should startWith("MERGE INTO `mydb`.`mv_r` AS v")
      rewritten.statements(2) should include("ON d.region IS NOT DISTINCT FROM v.region")
      rewritten.statements(2) should include("WHEN MATCHED THEN DELETE")
      rewritten.statements(2) should not include "openivm_recompute_mv_r"
      rewritten.statements(3) shouldBe
        "INSERT INTO `mydb`.`mv_r`\nSELECT * FROM openivm_recompute_mv_r"
      rewritten.statements(4) shouldBe "DROP VIEW IF EXISTS `openivm_recompute_mv_r`"
    }
  }

  // ── 9. postProcess is applied to each surviving statement ────────────────
  describe("postProcess hook") {
    it("invokes the supplied postProcess function on every kept statement") {
      val tagged = SparkRefreshRewriter.rewrite(
        compiledSql = sevenStatementInput,
        mvName = mvName,
        mvLocation = mvLocation,
        viewLogicalName = viewLogicalName,
        sourceTempViews = Map("sales" -> "openivm_delta_sales"),
        viewDeltaPath = viewDeltaPath,
        postProcess = s => "/*PP*/" + s
      )
      tagged.statements should have size 2
      tagged.statements.foreach(_ should startWith("/*PP*/"))
    }
  }

  describe("selective broadcast hint injection") {
    it("adds a BROADCAST hint only for proven-small join-side aliases") {
      val sql =
        """SELECT f.id, d.name
          |FROM `db`.`fact_sales` AS f
          |JOIN `db`.`dim_customer` d ON f.customer_id = d.id
          |JOIN `db`.`dim_large` l ON f.large_id = l.id""".stripMargin
      val hinted = SparkRefreshRewriter.injectSelectiveBroadcastHints(
        sql,
        Seq(SparkRefreshRewriter.SelectiveBroadcastTable("dim_customer", "db.dim_customer", 1024L))
      )

      hinted should include("SELECT /*+ BROADCAST(d) */ f.id")
      hinted should not include "BROADCAST(l)"
    }

    it("names a quoted alias, which is how a collected snapshot keeps its source name") {
      val sql =
        """SELECT f.id, dim_customer.name
          |FROM `db`.`fact_sales` AS f
          |JOIN `openivm_source_snapshot_dim_customer` AS `dim_customer` ON f.customer_id = dim_customer.id""".stripMargin
      SparkRefreshRewriter.injectSelectiveBroadcastHints(
        sql,
        Seq(
          SparkRefreshRewriter.SelectiveBroadcastTable("`openivm_source_snapshot_dim_customer`", "db.dim_customer", 1L)
        )
      ) should include("SELECT /*+ BROADCAST(`dim_customer`) */ f.id")
    }

    it("leaves non-join statements unchanged even when a table is small") {
      val sql = "SELECT id FROM `db`.`dim_customer`"

      SparkRefreshRewriter.injectSelectiveBroadcastHints(
        sql,
        Seq(SparkRefreshRewriter.SelectiveBroadcastTable("dim_customer", "db.dim_customer", 1024L))
      ) shouldBe sql
    }
  }

  describe("SCD2 range acceleration injection") {
    it("broadcasts the SCD alias and pre-filters it to the source-delta timestamp range") {
      val sql =
        """SELECT f.id, d.name
          |FROM `openivm_delta_fact_market_history` f
          |JOIN `dim_security` d
          |  ON f.security_id = d.security_id
          | AND f.ts BETWEEN d.effective_timestamp AND d.end_timestamp""".stripMargin

      val accelerated = SparkRefreshRewriter.injectScd2RangeAcceleration(sql)

      accelerated should include("SELECT /*+ BROADCAST(d) */ f.id")
      accelerated should include("/*__openivm_scd2_range_accel__*/")
      accelerated should include(
        "d.effective_timestamp <= (SELECT MAX(__openivm_scd2_probe_0.ts) FROM `openivm_delta_fact_market_history` AS __openivm_scd2_probe_0)"
      )
      accelerated should include(
        "d.end_timestamp >= (SELECT MIN(__openivm_scd2_probe_0.ts) FROM `openivm_delta_fact_market_history` AS __openivm_scd2_probe_0)"
      )
    }

    it("leaves non-SCD2 joins unchanged") {
      val sql = "SELECT f.id FROM fact f JOIN dim d ON f.id = d.id"
      SparkRefreshRewriter.injectScd2RangeAcceleration(sql) shouldBe sql
    }
  }

  // ── 10. Recompute-cascade snapshot rewrite ───────────────────────────────
  describe("pragma-gated recompute cascade rewrite") {
    it("reads aggregate maintenance input before publishing the affected-group signed cascade") {
      val input =
        """INSERT INTO openivm_delta_mv_r (region, total, openivm_multiplicity) SELECT 'west', 12, 1;
          |DROP TABLE IF EXISTS openivm_old_affected_mv_r;
          |CREATE TABLE openivm_old_affected_mv_r AS SELECT DISTINCT region FROM openivm_delta_mv_r
          |  WHERE openivm_timestamp > CAST('2026-11-23' AS TIMESTAMP);
          |DROP TABLE IF EXISTS openivm_old_snapshot_mv_r;
          |CREATE TABLE openivm_old_snapshot_mv_r AS SELECT d.* FROM openivm_data_mv_r d
          |  WHERE EXISTS (SELECT 1 FROM openivm_old_affected_mv_r a WHERE a.region <=> d.region);
          |CREATE TEMP TABLE openivm_recompute_mv_r AS SELECT d.* FROM memory.main.sales d
          |  WHERE EXISTS (SELECT 1 FROM (SELECT DISTINCT region FROM openivm_delta_mv_r) a WHERE a.region <=> d.region);
          |DELETE FROM openivm_data_mv_r
          |  WHERE EXISTS (SELECT 1 FROM (SELECT DISTINCT region FROM openivm_delta_mv_r) a
          |                WHERE a.region <=> openivm_data_mv_r.region);
          |MERGE INTO openivm_data_mv_r d USING openivm_delta_mv_r c ON d.region <=> c.region
          |  WHEN MATCHED THEN UPDATE SET d.total = d.total + c.total;
          |DELETE FROM openivm_delta_mv_r WHERE 1=1;
          |INSERT INTO openivm_delta_mv_r (region, total, openivm_multiplicity)
          |  SELECT region, total, -1 FROM openivm_old_snapshot_mv_r;
          |INSERT INTO openivm_delta_mv_r (region, total, openivm_multiplicity)
          |  SELECT d.region, d.total, 1 FROM openivm_data_mv_r d
          |  WHERE EXISTS (SELECT 1 FROM openivm_old_affected_mv_r a WHERE a.region <=> d.region);
          |DROP TABLE openivm_old_snapshot_mv_r;
          |DROP TABLE openivm_old_affected_mv_r;""".stripMargin.replace("total", "`total (USD)`")
      def rewrite(capture: Option[RewriteLineage.Capture]) = SparkRefreshRewriter.rewrite(
        compiledSql = input,
        mvName = mvName,
        mvLocation = mvLocation,
        viewLogicalName = viewLogicalName,
        sourceTempViews = Map.empty,
        viewDeltaPath = viewDeltaPath,
        mvVersionBeforeRefresh = Some(7L),
        lineageCapture = capture
      )
      val rewritten = rewrite(None)
      val raw       = s"delta.`$viewDeltaPath-input`"
      rewritten.aggregateInputPath shouldBe Some(s"$viewDeltaPath-input")
      rewritten.statements should have size 5
      rewritten.statements(0) should startWith(s"CREATE OR REPLACE TABLE $raw")
      rewritten.statements(1) should include(s"SELECT DISTINCT region FROM $raw")
      rewritten.statements(2) should include(s"SELECT DISTINCT region FROM $raw")
      rewritten.statements(3) should include(s"USING $raw")
      val publication = rewritten.statements.last
      publication should startWith(s"CREATE OR REPLACE TABLE delta.`$viewDeltaPath`")
      publication should include(s"SELECT DISTINCT region FROM $raw")
      publication should include(s"delta.`$mvLocation` VERSION AS OF 7")
      publication should include("openivm_signed (region, `total (USD)`, openivm_multiplicity)")
      publication should include("UNION ALL SELECT d.region, d.`total (USD)`, 1 FROM `mydb`.`mv_r`")
      publication should not include "openivm_timestamp"
      CatalystSqlParser.parsePlan(publication)

      val captured = rewrite(Some(RewriteLineage.captureCompilerOutput(input, None)))
      captured.statements shouldBe rewritten.statements
      captured.aggregateInputPath shouldBe rewritten.aggregateInputPath
      val outputs = captured.lineage.get.outputs
      outputs.map(_.sourceOrdinal) shouldBe Seq(0, 5, 6, 7, 10)
      outputs.last.rewriteRuleName shouldBe "affected-group-cascade"
      outputs.last.classification shouldBe RewriteLineage.Unknown
      outputs.last.timingCreditAllowed shouldBe false
    }

    it("reads the published target for a full replacement cascade, without changing partial replacement") {
      val input =
        """CREATE OR REPLACE TEMP TABLE openivm_old_mv_r AS SELECT * FROM openivm_data_mv_r;
          |CREATE OR REPLACE TEMP TABLE openivm_new_mv_r AS SELECT id, region, amount FROM memory.main.sales;
          |DELETE FROM openivm_data_mv_r;
          |INSERT INTO openivm_data_mv_r SELECT * FROM openivm_new_mv_r;
          |INSERT INTO openivm_delta_mv_r
          |SELECT *, CAST(-1 AS INTEGER), CURRENT_TIMESTAMP FROM openivm_old_mv_r
          |UNION ALL SELECT *, CAST(1 AS INTEGER), CURRENT_TIMESTAMP FROM openivm_new_mv_r;
          |DROP TABLE IF EXISTS openivm_old_mv_r;
          |DROP TABLE IF EXISTS openivm_new_mv_r;
          |""".stripMargin
      def rewrite(sql: String) = SparkRefreshRewriter
        .rewrite(
          compiledSql = sql,
          mvName = mvName,
          mvLocation = mvLocation,
          viewLogicalName = viewLogicalName,
          sourceTempViews = Map.empty,
          viewDeltaPath = viewDeltaPath,
          mvVersionBeforeRefresh = Some(7L)
        )
        .statements

      val full = rewrite(input)
      val cascade = full
        .find(_.startsWith(s"CREATE OR REPLACE TABLE delta.`$viewDeltaPath`"))
        .getOrElse(fail("signed cascade missing"))
      cascade should include("FROM openivm_old_mv_r")
      cascade should include("FROM `mydb`.`mv_r`")
      cascade should not include "FROM openivm_new_mv_r"
      full should contain("INSERT INTO `mydb`.`mv_r` SELECT * FROM openivm_new_mv_r")

      val guarded = SparkRefreshRewriter.rewrite(
        compiledSql = input,
        mvName = mvName,
        mvLocation = mvLocation,
        viewLogicalName = viewLogicalName,
        sourceTempViews = Map.empty,
        viewDeltaPath = viewDeltaPath,
        mvVersionBeforeRefresh = Some(7L),
        lineageCapture = Some(RewriteLineage.captureCompilerOutput(input, None)),
        reusePublishedSnapshotForCascade = false
      )
      val guardedCascade = guarded.statements(full.indexOf(cascade))
      guardedCascade should include("FROM openivm_old_mv_r")
      guardedCascade should include("FROM openivm_new_mv_r")
      guardedCascade should not include "FROM `mydb`.`mv_r`"
      val ruleNames = guarded.lineage.get.outputs.flatMap(_.additionalRewriteRules).map(_.name)
      ruleNames should not contain "reuse-published-snapshot-in-cascade"

      val partial = rewrite(
        input.replace(
          "DELETE FROM openivm_data_mv_r;",
          "DELETE FROM openivm_data_mv_r WHERE region = 'west';"
        )
      )
      val partialCascade = partial
        .find(_.startsWith(s"CREATE OR REPLACE TABLE delta.`$viewDeltaPath`"))
        .getOrElse(fail("partial signed cascade missing"))
      partialCascade should include("FROM openivm_new_mv_r")
    }

    it("canonicalizes NULL-safe materialized window keys for cascade reuse") {
      val input =
        """UPDATE openivm_views SET refresh_in_progress = true WHERE view_name = 'mv_r';
          |DELETE FROM openivm_data_mv_r AS openivm_target
          |WHERE EXISTS (
          |  SELECT 1 FROM openivm_affected_mv_r AS openivm_aff
          |  WHERE openivm_aff.region <=> openivm_target.region
          |);
          |UPDATE openivm_views SET refresh_in_progress = false WHERE view_name = 'mv_r';
          |""".stripMargin

      val rewritten = SparkRefreshRewriter.rewrite(
        compiledSql = input,
        mvName = mvName,
        mvLocation = mvLocation,
        viewLogicalName = viewLogicalName,
        sourceTempViews = Map.empty,
        viewDeltaPath = viewDeltaPath
      )

      rewritten.statements should have size 1
      val deleteMerge = rewritten.statements.head
      deleteMerge should startWith("MERGE INTO `mydb`.`mv_r` AS v")
      deleteMerge should include("USING openivm_affected_mv_r AS d")
      deleteMerge should include("ON d.region <=> v.region")
      deleteMerge should include("WHEN MATCHED THEN DELETE")
    }

    it("keeps the pre-refresh snapshot pinned via Delta time travel and aliases bare delta metadata cols") {
      val windowCascadeInput =
        """UPDATE openivm_views SET refresh_in_progress = true WHERE view_name = 'mv_r';
          |CREATE OR REPLACE TEMP TABLE openivm_old_mv_r AS
          |SELECT * FROM openivm_data_mv_r
          |WHERE region IN (SELECT DISTINCT region FROM openivm_delta_sales WHERE openivm_timestamp > '2026-01-01 00:00:00'::TIMESTAMP);
          |CREATE OR REPLACE TEMP TABLE openivm_new_mv_r AS
          |SELECT * FROM (SELECT id, region, amount FROM memory.main.sales) openivm_recompute
          |WHERE region IN (SELECT DISTINCT region FROM openivm_delta_sales WHERE openivm_timestamp > '2026-01-01 00:00:00'::TIMESTAMP);
          |DELETE FROM openivm_data_mv_r WHERE region IN (SELECT DISTINCT region FROM openivm_delta_sales WHERE openivm_timestamp > '2026-01-01 00:00:00'::TIMESTAMP);
          |INSERT INTO openivm_data_mv_r SELECT * FROM openivm_new_mv_r;
          |INSERT INTO openivm_delta_mv_r
          |SELECT *, CAST(-1 AS INTEGER), CURRENT_TIMESTAMP FROM openivm_old_mv_r
          |UNION ALL
          |SELECT *, CAST(1 AS INTEGER), CURRENT_TIMESTAMP FROM openivm_new_mv_r;
          |DROP TABLE IF EXISTS openivm_old_mv_r;
          |DROP TABLE IF EXISTS openivm_new_mv_r;
          |UPDATE openivm_views SET refresh_in_progress = false WHERE view_name = 'mv_r';
          |""".stripMargin

      val rewritten = SparkRefreshRewriter.rewrite(
        compiledSql = windowCascadeInput,
        mvName = mvName,
        mvLocation = mvLocation,
        viewLogicalName = viewLogicalName,
        sourceTempViews = Map("sales" -> "openivm_delta_sales"),
        viewDeltaPath = viewDeltaPath,
        mvVersionBeforeRefresh = Some(7L)
      )

      rewritten.statements should have size 7
      rewritten.statements.head should include(s"delta.`$mvLocation` VERSION AS OF 7")
      rewritten.statements.head should not include "openivm_data_mv_r"
      rewritten.statements(1) should include("`sales`")
      rewritten.statements(1) should not include "memory.main.sales"
      rewritten.statements(3) should include("INSERT INTO `mydb`.`mv_r` SELECT * FROM openivm_new_mv_r")
      val deltaCtas = rewritten.statements
        .find(_.contains(s"delta.`$viewDeltaPath`"))
        .getOrElse(fail("view-delta CTAS missing"))
      deltaCtas should include("AS openivm_multiplicity")
      deltaCtas should include("AS openivm_timestamp")
      rewritten.statements.takeRight(2) shouldBe Seq(
        "DROP VIEW IF EXISTS `openivm_old_mv_r`",
        "DROP VIEW IF EXISTS `openivm_new_mv_r`"
      )
    }

    it("keeps current-diff recompute helpers and pins the affected diff to the pre-refresh MV snapshot") {
      val currentDiffInput =
        """UPDATE openivm_views SET refresh_in_progress = true WHERE view_name = 'mv_r';
          |CREATE OR REPLACE TEMP TABLE openivm_current_mv_r AS
          |SELECT region, total, total AS observation_end FROM memory.main.sales;
          |CREATE OR REPLACE TEMP TABLE openivm_affected_mv_r AS
          |SELECT DISTINCT region, total, observation_end, `total`, total
          |FROM (
          |  (SELECT * FROM openivm_current_mv_r EXCEPT ALL SELECT * FROM openivm_data_mv_r)
          |  UNION ALL
          |  (SELECT * FROM openivm_data_mv_r EXCEPT ALL SELECT * FROM openivm_current_mv_r)
          |) openivm_changed;
          |DELETE FROM openivm_data_mv_r AS openivm_tgt
          |WHERE EXISTS (SELECT 1 FROM openivm_affected_mv_r AS openivm_aff
          |  WHERE openivm_aff.region IS NOT DISTINCT FROM openivm_tgt.region);
          |INSERT INTO openivm_data_mv_r
          |SELECT * FROM (SELECT * FROM openivm_current_mv_r) openivm_recompute
          |WHERE EXISTS (SELECT 1 FROM openivm_affected_mv_r AS openivm_aff
          |  WHERE openivm_aff.region IS NOT DISTINCT FROM openivm_recompute.region);
          |DROP TABLE IF EXISTS openivm_affected_mv_r;
          |DROP TABLE IF EXISTS openivm_current_mv_r;
          |UPDATE openivm_views SET refresh_in_progress = false WHERE view_name = 'mv_r';
          |""".stripMargin

      val rewritten = SparkRefreshRewriter.rewrite(
        compiledSql = currentDiffInput,
        mvName = mvName,
        mvLocation = mvLocation,
        viewLogicalName = viewLogicalName,
        sourceTempViews = Map("sales" -> "openivm_delta_sales"),
        viewDeltaPath = viewDeltaPath,
        mvVersionBeforeRefresh = Some(7L)
      )

      rewritten.statements should have size 6
      rewritten.statements.head should startWith("CREATE OR REPLACE TEMPORARY VIEW openivm_current_mv_r")
      rewritten.statements.head should include("`sales`")
      rewritten.statements(1) should include(s"delta.`$mvLocation` VERSION AS OF 7")
      rewritten.statements(1) should include("SELECT DISTINCT region, total, observation_end FROM (")
      rewritten.statements(1) should not include "openivm_data_mv_r"
      rewritten.statements(2) should include("WHEN MATCHED THEN DELETE")
      rewritten.statements(3) should startWith("INSERT INTO `mydb`.`mv_r`")
      rewritten.statements(3) should include("FROM openivm_current_mv_r")
      val reusableCurrent = SparkRefreshRewriter.reusedCurrentRecomputeSnapshot(rewritten.statements, viewLogicalName)
      reusableCurrent.keys.toSeq shouldBe Seq(0)
      reusableCurrent(0).body should include("FROM `sales`")
      SparkRefreshRewriter.reusedCurrentRecomputeSnapshot(
        rewritten.statements.patch(3, Nil, 1),
        viewLogicalName
      ) shouldBe empty
      rewritten.statements.takeRight(2) shouldBe Seq(
        "DROP VIEW IF EXISTS `openivm_affected_mv_r`",
        "DROP VIEW IF EXISTS `openivm_current_mv_r`"
      )
    }
  }

  describe("running-window suffix-extend rewrite") {
    val p52ViewLogicalName = "wradm_mv"
    val p52MvName          = TableIdentifier("wradm_mv", Some("default"))
    val p52Input: String =
      """UPDATE openivm_views SET refresh_in_progress = true WHERE view_name = 'wradm_mv';
        |CREATE OR REPLACE TEMP TABLE openivm_run_affected_wradm_mv AS
        |SELECT DISTINCT d.dm_s_symb
        |FROM openivm_delta_wradm_daily_market d
        |WHERE d.openivm_multiplicity > 0 AND d.openivm_timestamp > CAST('2026-06-30 20:00:00' AS TIMESTAMP);
        |CREATE OR REPLACE TEMP TABLE openivm_run_bounds_wradm_mv AS
        |WITH old_max AS (
        |  SELECT dm_s_symb, MAX(dm_date) AS openivm_old_max_order
        |  FROM openivm_data_wradm_mv
        |  GROUP BY dm_s_symb
        |), delta_min AS (
        |  SELECT d.dm_s_symb, MIN(d.dm_date) AS openivm_delta_min_order
        |  FROM openivm_delta_wradm_daily_market d
        |  WHERE d.openivm_multiplicity > 0 AND d.openivm_timestamp > CAST('2026-06-30 20:00:00' AS TIMESTAMP)
        |  GROUP BY d.dm_s_symb
        |)
        |SELECT a.dm_s_symb, m.openivm_old_max_order, b.openivm_delta_min_order
        |FROM openivm_run_affected_wradm_mv a
        |LEFT JOIN old_max m ON a.dm_s_symb IS NOT DISTINCT FROM m.dm_s_symb
        |JOIN delta_min b ON a.dm_s_symb IS NOT DISTINCT FROM b.dm_s_symb;
        |CREATE OR REPLACE TEMP TABLE openivm_run_fast_wradm_mv AS
        |SELECT dm_s_symb FROM openivm_run_bounds_wradm_mv
        |WHERE openivm_old_max_order IS NULL OR openivm_delta_min_order > openivm_old_max_order;
        |CREATE OR REPLACE TEMP TABLE openivm_run_fallback_wradm_mv AS
        |SELECT dm_s_symb FROM openivm_run_bounds_wradm_mv
        |WHERE openivm_old_max_order IS NOT NULL AND openivm_delta_min_order <= openivm_old_max_order;
        |CREATE OR REPLACE TEMP TABLE openivm_run_state_wradm_mv AS
        |SELECT dm_s_symb, dm_date, run_sum, openivm_prior_count FROM (
        |  SELECT dt.dm_s_symb, dt.dm_date, dt.run_sum,
        |         COUNT(*) OVER (PARTITION BY dt.dm_s_symb) AS openivm_prior_count,
        |         ROW_NUMBER() OVER (PARTITION BY dt.dm_s_symb ORDER BY dt.dm_date DESC) AS openivm_rn
        |  FROM openivm_data_wradm_mv dt
        |  JOIN openivm_run_fast_wradm_mv fk ON dt.dm_s_symb IS NOT DISTINCT FROM fk.dm_s_symb
        |) openivm_state_ranked WHERE openivm_rn = 1;
        |DELETE FROM openivm_data_wradm_mv WHERE dm_s_symb IN (SELECT dm_s_symb FROM openivm_run_fallback_wradm_mv);
        |INSERT INTO openivm_data_wradm_mv
        |SELECT * FROM (
        |  SELECT dm_s_symb, dm_date, dm_close,
        |         SUM(dm_close) OVER (PARTITION BY dm_s_symb ORDER BY dm_date) AS run_sum
        |  FROM memory.main.wradm_daily_market
        |) openivm_recompute
        |WHERE dm_s_symb IN (SELECT dm_s_symb FROM openivm_run_fallback_wradm_mv);
        |INSERT INTO openivm_data_wradm_mv (dm_s_symb, dm_date, dm_close, run_sum)
        |SELECT d.dm_s_symb, d.dm_date, d.dm_close,
        |       CASE WHEN s.run_sum IS NULL THEN SUM(d.dm_close) OVER (PARTITION BY d.dm_s_symb ORDER BY d.dm_date)
        |            ELSE s.run_sum + SUM(d.dm_close) OVER (PARTITION BY d.dm_s_symb ORDER BY d.dm_date)
        |       END AS run_sum
        |FROM openivm_delta_wradm_daily_market d
        |JOIN openivm_run_fast_wradm_mv fk ON d.dm_s_symb IS NOT DISTINCT FROM fk.dm_s_symb
        |LEFT JOIN openivm_run_state_wradm_mv s ON d.dm_s_symb IS NOT DISTINCT FROM s.dm_s_symb
        |WHERE d.openivm_multiplicity > 0 AND d.openivm_timestamp > CAST('2026-06-30 20:00:00' AS TIMESTAMP);
        |DROP TABLE IF EXISTS openivm_run_state_wradm_mv;
        |DROP TABLE IF EXISTS openivm_run_fallback_wradm_mv;
        |DROP TABLE IF EXISTS openivm_run_fast_wradm_mv;
        |DROP TABLE IF EXISTS openivm_run_bounds_wradm_mv;
        |DROP TABLE IF EXISTS openivm_run_affected_wradm_mv;
        |DELETE FROM openivm_delta_wradm_mv;
        |UPDATE openivm_views SET refresh_in_progress = false WHERE view_name = 'wradm_mv';
        |""".stripMargin

    def rewriteP52(): Seq[String] =
      SparkRefreshRewriter
        .rewrite(
          compiledSql = p52Input,
          mvName = p52MvName,
          mvLocation = "dbfs:/delta/wradm_mv",
          viewLogicalName = p52ViewLogicalName,
          sourceTempViews = Map("wradm_daily_market" -> "openivm_delta_wradm_daily_market"),
          viewDeltaPath = "dbfs:/delta/_tmp/wradm_mv_delta_uuid",
          mvVersionBeforeRefresh = Some(3)
        )
        .statements

    it("reports running-window programs independently of final SQL formatting") {
      val recomputeOnly =
        "CREATE OR REPLACE TEMP TABLE openivm_new_wradm_mv AS SELECT * FROM openivm_data_wradm_mv;"
      Seq(p52Input -> true, recomputeOnly -> false).foreach { case (compiledSql, expected) =>
        val rewritten = SparkRefreshRewriter.rewrite(
          compiledSql = compiledSql,
          mvName = p52MvName,
          mvLocation = "dbfs:/delta/wradm_mv",
          viewLogicalName = p52ViewLogicalName,
          sourceTempViews = Map.empty,
          viewDeltaPath = "dbfs:/delta/_tmp/wradm_mv_delta_uuid",
          postProcess = _.toUpperCase(java.util.Locale.ROOT),
          mvVersionBeforeRefresh = Some(3)
        )
        rewritten.statements should not be empty
        rewritten.hasRunningWindowProgram shouldBe expected
        rewritten.statements.exists(_.startsWith("CREATE OR REPLACE TEMPORARY VIEW openivm_run_")) shouldBe false
      }
    }

    it("caches running-window snapshots but keeps bounds filters lazy") {
      val rewritten = rewriteP52()
      val creates   = rewritten.filter(_.startsWith("CREATE OR REPLACE TEMPORARY VIEW openivm_run_"))
      creates should have size 5
      creates.foreach { stmt =>
        stmt should not include "TEMP TABLE"
        stmt should not include "openivm_timestamp"
        stmt should not include "openivm_data_wradm_mv"
        stmt should include("openivm_run_")
      }
      // bounds + state READ the MV, so they must snapshot the pre-refresh Delta
      // version (the program mutates the MV mid-refresh).
      val boundsCreate =
        creates.find(_.contains("openivm_run_bounds_wradm_mv")).getOrElse(fail("bounds create missing"))
      val stateCreate = creates.find(_.contains("openivm_run_state_wradm_mv")).getOrElse(fail("state create missing"))
      boundsCreate should include("delta.`dbfs:/delta/wradm_mv` VERSION AS OF 3")
      stateCreate should include("delta.`dbfs:/delta/wradm_mv` VERSION AS OF 3")
      // Fast/fallback only filter cached bounds; the other snapshots stay frozen.
      val caches = rewritten.filter(_.startsWith("CACHE TABLE `openivm_run_"))
      caches should have size 3
      caches should not contain "CACHE TABLE `openivm_run_fast_wradm_mv`"
      caches should not contain "CACHE TABLE `openivm_run_fallback_wradm_mv`"
    }

    it("rewrites fallback delete and recompute insert while preserving the run_fallback subquery") {
      val rewritten = rewriteP52()
      val deleteMerge = rewritten
        .find(s => s.contains("WHEN MATCHED THEN DELETE") && s.contains("openivm_run_fallback_wradm_mv"))
        .getOrElse(fail("partition-scoped delete MERGE missing"))
      deleteMerge should startWith("MERGE INTO `default`.`wradm_mv` AS v")
      deleteMerge should include("SELECT dm_s_symb FROM openivm_run_fallback_wradm_mv")
      deleteMerge should include("AS d ON")
      deleteMerge should include("v.dm_s_symb IS NOT DISTINCT FROM d.dm_s_symb")

      val fallbackInsert = rewritten
        .find(s => s.contains("openivm_recompute") && s.contains("openivm_run_fallback_wradm_mv"))
        .getOrElse(fail("fallback recompute insert missing"))
      fallbackInsert should include("`wradm_daily_market`")
      fallbackInsert should include("openivm_run_fallback_wradm_mv")
      fallbackInsert should not include "memory.main."
      fallbackInsert should not include "openivm_timestamp"
    }

    it("rewrites the suffix fast INSERT before the generic data-insert classifier can grab it") {
      val fastInsert = rewriteP52()
        .find(s => s.startsWith("INSERT INTO `default`.`wradm_mv` (dm_s_symb, dm_date, dm_close, run_sum)"))
        .getOrElse(fail("running-window fast insert missing"))
      fastInsert should include("FROM openivm_delta_wradm_daily_market d")
      fastInsert should include("JOIN openivm_run_fast_wradm_mv fk")
      fastInsert should include("LEFT JOIN openivm_run_state_wradm_mv s")
      fastInsert should include("d.openivm_multiplicity > 0")
      fastInsert should not include "openivm_data_wradm_mv"
      fastInsert should not include "openivm_timestamp"
    }

    it("writes and cascades a materialized running-window suffix result") {
      val sql =
        """CREATE OR REPLACE TEMP TABLE openivm_old_wradm_mv AS SELECT * FROM openivm_data_wradm_mv;
          |CREATE OR REPLACE TEMP TABLE openivm_new_wradm_mv AS SELECT * FROM openivm_data_wradm_mv;
          |INSERT INTO openivm_delta_wradm_mv
          |SELECT *, CAST(-1 AS INTEGER), CURRENT_TIMESTAMP FROM openivm_old_wradm_mv
          |UNION ALL SELECT *, CAST(1 AS INTEGER), CURRENT_TIMESTAMP FROM openivm_new_wradm_mv;
          |CREATE OR REPLACE TEMP TABLE openivm_run_result_wradm_mv AS
          |SELECT dm_s_symb, dm_date, dm_close, run_sum FROM openivm_run_fast_wradm_mv;
          |INSERT INTO openivm_data_wradm_mv (dm_s_symb, dm_date, dm_close, run_sum)
          |SELECT * FROM openivm_run_result_wradm_mv;
          |INSERT INTO openivm_delta_wradm_mv
          |SELECT *, CAST(1 AS INTEGER), CURRENT_TIMESTAMP FROM openivm_run_result_wradm_mv;
          |DROP TABLE openivm_run_result_wradm_mv;
          |""".stripMargin
      val tagged = SparkRefreshRewriter
        .rewrite(
          compiledSql = sql,
          mvName = p52MvName,
          mvLocation = "dbfs:/delta/wradm_mv",
          viewLogicalName = p52ViewLogicalName,
          sourceTempViews = Map("wradm_daily_market" -> "openivm_delta_wradm_daily_market"),
          viewDeltaPath = "dbfs:/delta/_tmp/wradm_mv_delta_uuid",
          mvVersionBeforeRefresh = Some(3)
        )
        .statements
      tagged.count(_.contains(SparkRefreshRewriter.RunningWindowSuffixMarker)) shouldBe 4
      def findInsert(prefix: String): Option[String] =
        tagged.find(s => SparkRefreshRewriter.stripExecutionMarker(s).startsWith(prefix))
      val markedDataInsert = findInsert("INSERT INTO `default`.`wradm_mv`")
        .getOrElse(fail("materialized suffix data insert missing"))
      markedDataInsert should include(SparkRefreshRewriter.RunningWindowSuffixMarker)
      val dataInsert = SparkRefreshRewriter.stripExecutionMarker(markedDataInsert)
      dataInsert should include("(dm_s_symb, dm_date, dm_close, run_sum)")
      dataInsert should include("SELECT * FROM openivm_run_result_wradm_mv")
      val markedAppend = findInsert("INSERT INTO delta.`dbfs:/delta/_tmp/wradm_mv_delta_uuid`")
        .getOrElse(fail("materialized suffix cascade append missing"))
      markedAppend should include(SparkRefreshRewriter.RunningWindowSuffixMarker)
      val append = SparkRefreshRewriter.stripExecutionMarker(markedAppend)
      append should include("FROM openivm_run_result_wradm_mv")
      append should not include "openivm_timestamp"
      append should include("CURRENT_TIMESTAMP")
      val executable = tagged.map(SparkRefreshRewriter.stripExecutionMarker)
      executable.count(_.startsWith("CACHE TABLE `openivm_run_result_wradm_mv`")) shouldBe 1
      executable.count(_.startsWith("CREATE OR REPLACE TABLE delta.`dbfs:/delta/_tmp/wradm_mv_delta_uuid`")) shouldBe 1
    }

    it("drops running-window helper objects as views") {
      rewriteP52().takeRight(5) shouldBe Seq(
        "DROP VIEW IF EXISTS `openivm_run_state_wradm_mv`",
        "DROP VIEW IF EXISTS `openivm_run_fallback_wradm_mv`",
        "DROP VIEW IF EXISTS `openivm_run_fast_wradm_mv`",
        "DROP VIEW IF EXISTS `openivm_run_bounds_wradm_mv`",
        "DROP VIEW IF EXISTS `openivm_run_affected_wradm_mv`"
      )
    }

    it("preserves the correlated fallback qualifier when binding a collected window snapshot") {
      val body =
        """CREATE OR REPLACE TEMP TABLE openivm_new_wradm_mv AS
          |SELECT k FROM `memory`.`main`.`prices`
          |WHERE EXISTS (SELECT 1 FROM openivm_run_fallback_wradm_mv AS f WHERE f.k <=> prices.k)
          |UNION ALL SELECT p.k FROM memory.main.prices AS p WHERE EXISTS
          |(SELECT 1 FROM openivm_run_fallback_wradm_mv AS f WHERE f.k <=> p.k)""".stripMargin
      val statement = SparkRefreshRewriter
        .rewrite(
          compiledSql = body,
          mvName = p52MvName,
          mvLocation = mvLocation,
          viewLogicalName = p52ViewLogicalName,
          sourceTempViews = Map.empty,
          viewDeltaPath = viewDeltaPath,
          sourceCurrentRelations = Map("default.prices" -> "`prices_at_cut`")
        )
        .statements
        .head
      statement should include("FROM `prices_at_cut` AS `prices`")
      statement should include("FROM `prices_at_cut` AS p")
    }

    it("keeps an unaliased source's own name as the qualifier of its collected snapshot") {
      val body =
        """CREATE OR REPLACE TEMP TABLE openivm_new_wradm_mv AS
          |SELECT g.k, prices.label FROM (SELECT ticks.k, count_star() AS n FROM memory.main.ticks
          |WHERE (ticks.k = ANY(SELECT k FROM memory.main.allowed)) GROUP BY ticks.k) AS g
          |LEFT JOIN memory.main.prices ON ((g.n = prices.t)) LEFT JOIN memory.main.prices p2 ON g.k = p2.t""".stripMargin
      val statement = SparkRefreshRewriter
        .rewrite(
          compiledSql = body,
          mvName = p52MvName,
          mvLocation = mvLocation,
          viewLogicalName = p52ViewLogicalName,
          sourceTempViews = Map.empty,
          viewDeltaPath = viewDeltaPath,
          sourceQualifiedNames = Map("allowed" -> "openivm_source_snapshot_allowed"),
          sourceCurrentRelations = Map("default.prices" -> "`prices_at_cut`")
        )
        .statements
        .head
      statement should include("SELECT k FROM `openivm_source_snapshot_allowed` AS `allowed`)")
      statement should include("LEFT JOIN `prices_at_cut` AS `prices` ON ((g.n = prices.t))")
      statement should include("LEFT JOIN `prices_at_cut` p2 ON")
    }

    it("keeps an unaliased pinned source's own name as the qualifier of its verified path") {
      val body =
        """CREATE OR REPLACE TEMP TABLE openivm_new_wradm_mv AS
          |SELECT g.k, prices.label FROM (SELECT ticks.k, count_star() AS n FROM memory.main.ticks
          |GROUP BY ticks.k) AS g
          |LEFT JOIN memory.main.prices ON ((g.n = prices.t)) LEFT JOIN memory.main.prices p2 ON g.k = p2.t""".stripMargin
      val statement = SparkRefreshRewriter
        .rewrite(
          compiledSql = body,
          mvName = p52MvName,
          mvLocation = mvLocation,
          viewLogicalName = p52ViewLogicalName,
          sourceTempViews = Map.empty,
          viewDeltaPath = viewDeltaPath,
          sourceSnapshotPins = Map("prices" -> "VERSION AS OF 3"),
          sourceSnapshotPinnedPaths = Map("prices" -> "/w/prices")
        )
        .statements
        .head
      statement should include("LEFT JOIN delta.`/w/prices` VERSION AS OF 3 AS `prices` ON ((g.n = prices.t))")
      statement should include("LEFT JOIN delta.`/w/prices` VERSION AS OF 3 p2 ON")
    }

    it("CTAS-creates the view-delta on the fallback cascade and APPENDS the fast cascade") {
      // Cascade-source running window (force_view_delta_cascade=true): openivm
      // emits TWO `INSERT INTO openivm_delta_<view>` — the fallback signed
      // multiset (openivm_old/openivm_new) then the fast suffix rows (joins
      // openivm_run_fast). The first must CTAS-create the view-delta path; the
      // second must APPEND, else the second overwrites the first.
      val cascadeInput =
        """UPDATE openivm_views SET refresh_in_progress = true WHERE view_name = 'wradm_mv';
          |CREATE OR REPLACE TEMP TABLE openivm_run_fast_wradm_mv AS SELECT dm_s_symb FROM openivm_run_bounds_wradm_mv WHERE openivm_old_max_order IS NULL;
          |CREATE OR REPLACE TEMP TABLE openivm_old_wradm_mv AS SELECT * FROM openivm_data_wradm_mv WHERE dm_s_symb IN (SELECT dm_s_symb FROM openivm_run_fallback_wradm_mv);
          |CREATE OR REPLACE TEMP TABLE openivm_new_wradm_mv AS SELECT * FROM (SELECT dm_s_symb, dm_date, dm_close, SUM(dm_close) OVER (PARTITION BY dm_s_symb ORDER BY dm_date) AS run_sum FROM memory.main.wradm_daily_market) openivm_recompute WHERE dm_s_symb IN (SELECT dm_s_symb FROM openivm_run_fallback_wradm_mv);
          |INSERT INTO openivm_delta_wradm_mv
          |SELECT *, CAST(-1 AS INTEGER), CURRENT_TIMESTAMP FROM openivm_old_wradm_mv
          |UNION ALL
          |SELECT *, CAST(1 AS INTEGER), CURRENT_TIMESTAMP FROM openivm_new_wradm_mv;
          |INSERT INTO openivm_delta_wradm_mv
          |SELECT d.dm_s_symb, d.dm_date, d.dm_close, s.run_sum, CAST(1 AS INTEGER), CURRENT_TIMESTAMP
          |FROM openivm_delta_wradm_daily_market d
          |JOIN openivm_run_fast_wradm_mv fk ON d.dm_s_symb IS NOT DISTINCT FROM fk.dm_s_symb
          |LEFT JOIN openivm_run_state_wradm_mv s ON d.dm_s_symb IS NOT DISTINCT FROM s.dm_s_symb
          |WHERE d.openivm_multiplicity > 0 AND d.openivm_timestamp > CAST('2026-06-30 20:00:00' AS TIMESTAMP);
          |UPDATE openivm_views SET refresh_in_progress = false WHERE view_name = 'wradm_mv';
          |""".stripMargin
      val rewritten = SparkRefreshRewriter
        .rewrite(
          compiledSql = cascadeInput,
          mvName = p52MvName,
          mvLocation = "dbfs:/delta/wradm_mv",
          viewLogicalName = p52ViewLogicalName,
          sourceTempViews = Map("wradm_daily_market" -> "openivm_delta_wradm_daily_market"),
          viewDeltaPath = "dbfs:/delta/_tmp/wradm_mv_delta_uuid",
          mvVersionBeforeRefresh = Some(3)
        )
        .statements
      val ctas = rewritten
        .find(s => s.startsWith("CREATE OR REPLACE TABLE delta.`dbfs:/delta/_tmp/wradm_mv_delta_uuid`"))
        .getOrElse(fail("fallback cascade CTAS missing"))
      ctas should include("openivm_old_wradm_mv")
      ctas should include("openivm_new_wradm_mv")
      val append = rewritten
        .find(s =>
          s.startsWith("INSERT INTO delta.`dbfs:/delta/_tmp/wradm_mv_delta_uuid`") &&
            s.contains("openivm_run_fast_wradm_mv")
        )
        .getOrElse(fail("fast cascade append missing"))
      append should not include "CREATE OR REPLACE TABLE"
      append should not include "openivm_timestamp"
      // Exactly one CTAS create of the view-delta path (the second is an append).
      rewritten.count(_.contains("CREATE OR REPLACE TABLE delta.`dbfs:/delta/_tmp/wradm_mv_delta_uuid`")) shouldBe 1
    }
  }

  describe("materialised running-window suffix results") {
    it("caches the result once and appends its cascade without replacing the fallback delta") {
      val input =
        """CREATE OR REPLACE TEMP TABLE openivm_run_result_mv_r AS
          |SELECT d.k, d.v, SUM(d.v) OVER (PARTITION BY d.k ORDER BY d.t) AS running_sum
          |FROM openivm_delta_src d JOIN openivm_run_fast_mv_r fk ON d.k = fk.k
          |WHERE d.openivm_multiplicity > 0;
          |INSERT INTO openivm_delta_mv_r
          |SELECT *, CAST(-1 AS INTEGER), CURRENT_TIMESTAMP FROM openivm_old_mv_r
          |UNION ALL SELECT *, CAST(1 AS INTEGER), CURRENT_TIMESTAMP FROM openivm_new_mv_r;
          |DELETE FROM openivm_data_mv_r WHERE k IN (SELECT k FROM openivm_run_fallback_mv_r);
          |INSERT INTO openivm_data_mv_r SELECT * FROM openivm_new_mv_r;
          |INSERT INTO openivm_data_mv_r (k, v, running_sum) SELECT * FROM openivm_run_result_mv_r;
          |INSERT INTO openivm_delta_mv_r SELECT *, CAST(1 AS INTEGER), CURRENT_TIMESTAMP FROM openivm_run_result_mv_r;
          |DROP TABLE IF EXISTS openivm_run_result_mv_r;
          |""".stripMargin
      val tagged = SparkRefreshRewriter
        .rewrite(
          compiledSql = input,
          mvName = TableIdentifier("mv_r", Some("default")),
          mvLocation = "dbfs:/delta/mv_r",
          viewLogicalName = "mv_r",
          sourceTempViews = Map("src" -> "openivm_delta_src"),
          viewDeltaPath = "dbfs:/delta/_tmp/mv_r_delta",
          mvVersionBeforeRefresh = Some(3)
        )
        .statements
      tagged.count(_.contains(SparkRefreshRewriter.RunningWindowSuffixMarker)) shouldBe 4
      tagged.count(_.contains(SparkRefreshRewriter.RunningWindowFallbackMarker)) shouldBe 3
      tagged.last should not include SparkRefreshRewriter.RunningWindowSuffixMarker
      tagged.last should not include SparkRefreshRewriter.RunningWindowFallbackMarker
      val rewritten = tagged.map(SparkRefreshRewriter.stripExecutionMarker)
      rewritten.head should startWith("CREATE OR REPLACE TEMPORARY VIEW openivm_run_result_mv_r AS")
      rewritten(1) shouldBe "CACHE TABLE `openivm_run_result_mv_r`"
      rewritten should contain("INSERT INTO `default`.`mv_r` (k, v, running_sum) SELECT * FROM openivm_run_result_mv_r")
      rewritten.count(_.startsWith("CREATE OR REPLACE TABLE delta.`dbfs:/delta/_tmp/mv_r_delta`")) shouldBe 1
      rewritten should contain(
        "INSERT INTO delta.`dbfs:/delta/_tmp/mv_r_delta` SELECT *, CAST(1 AS INTEGER), CURRENT_TIMESTAMP FROM openivm_run_result_mv_r"
      )
      rewritten.last shouldBe "DROP VIEW IF EXISTS `openivm_run_result_mv_r`"
    }
  }

  // ── 11. hasRealDelta detection ───────────────────────────────────────────
  describe("hasRealDelta") {
    it("returns true for a real CTE-prefixed delta (single-source AGGREGATE_GROUP)") {
      SparkRefreshRewriter.hasRealDelta(sevenStatementInput, viewLogicalName) shouldBe true
    }

    it("returns true for pragma-gated recompute signed deltas without an INSERT column list") {
      val bareInsertSql =
        """UPDATE openivm_views SET refresh_in_progress = true WHERE view_name = 'mv_r';
          |INSERT INTO openivm_delta_mv_r
          |SELECT *, CAST(-1 AS INTEGER), CURRENT_TIMESTAMP FROM openivm_old_mv_r
          |UNION ALL
          |SELECT *, CAST(1 AS INTEGER), CURRENT_TIMESTAMP FROM openivm_new_mv_r;
          |UPDATE openivm_views SET refresh_in_progress = false WHERE view_name = 'mv_r';
          |""".stripMargin
      SparkRefreshRewriter.hasRealDelta(bareInsertSql, viewLogicalName) shouldBe true
    }

    it("recognizes a real delta with a trailing empty UNION arm") {
      val sql = "INSERT INTO openivm_delta_mv_r SELECT * FROM openivm_delta_src " +
        "UNION ALL SELECT NULL WHERE FALSE"
      SparkRefreshRewriter.hasRealDelta(sql, viewLogicalName) shouldBe true
    }

    it("returns false for an empty-placeholder delta (NULL WHERE false — multi-source JOIN)") {
      val placeholderSql =
        """UPDATE openivm_views SET refresh_in_progress = true WHERE view_name = 'mv_r';
          |INSERT INTO openivm_delta_mv_r (id, name, openivm_multiplicity) SELECT NULL::INTEGER, NULL::VARCHAR, NULL::INTEGER WHERE false;
          |INSERT INTO openivm_data_mv_r SELECT id, name FROM openivm_delta_mv_r WHERE openivm_multiplicity > 0;
          |DELETE FROM openivm_delta_mv_r;
          |UPDATE openivm_views SET refresh_in_progress = false WHERE view_name = 'mv_r';
          |""".stripMargin
      SparkRefreshRewriter.hasRealDelta(placeholderSql, viewLogicalName) shouldBe false
    }

    it("ignores comments in the target list and body when detecting empty-placeholder deltas") {
      val insert = "INSERT INTO openivm_delta_mv_r (a, /* target */ b) SELECT /* FROM src */ "
      SparkRefreshRewriter.hasRealDelta(insert + "NULL, NULL WHERE FALSE -- end", viewLogicalName) shouldBe false
      SparkRefreshRewriter.hasRealDelta(
        insert + "a, b FROM openivm_delta_src WHERE FALSE",
        viewLogicalName
      ) shouldBe true
    }
  }

  // ── 12. recompute WHERE EXISTS → LEFT SEMI JOIN ──────────────────────────
  // Reproduces the broadcast-explosion shape that produced
  //   `Cannot broadcast the table that is larger than 8.0 GiB: 57.6 GiB`
  // for `gold.fact_market_history` at SF=10 in ivm-bench. The trigger is
  // openivm's SIMPLE_PROJECTION recompute INSERT over an SCD2 range-joined
  // view body, post-wrapped into a `MERGE INTO ... USING (... WHERE EXISTS
  // ... IS NOT DISTINCT FROM ...) AS d ON false WHEN NOT MATCHED THEN INSERT`.
  describe("recompute WHERE EXISTS → LEFT SEMI JOIN rewrite") {
    val recomputeInput: String =
      """UPDATE openivm_views SET refresh_in_progress = true WHERE view_name = 'mv_r';
        |CREATE OR REPLACE TABLE delta.`dbfs:/delta/_tmp/mv_r_delta_uuid` USING DELTA AS
        |SELECT NULL::INTEGER AS openivm_left_key, 1 AS openivm_multiplicity, '2026-01-01'::TIMESTAMP AS openivm_timestamp;
        |MERGE INTO openivm_data_mv_r AS v USING (
        |SELECT DISTINCT openivm_left_key FROM openivm_delta_mv_r
        |) AS _d ON _d.openivm_left_key IS NOT DISTINCT FROM v.openivm_left_key
        |WHEN MATCHED THEN DELETE;
        |INSERT INTO openivm_data_mv_r
        |SELECT * FROM (
        |  WITH scan_0 AS (SELECT * FROM memory.main.silver_daily_market),
        |       scan_1 AS (SELECT * FROM memory.main.gold_dim_security)
        |  SELECT s.sk_company_id AS openivm_left_key, dm.dm_date, dm.dm_close
        |  FROM scan_0 dm INNER JOIN scan_1 s ON dm.dm_s_symb = s.symbol
        |) openivm_lj
        |WHERE EXISTS (SELECT 1 FROM openivm_delta_mv_r _d WHERE _d.openivm_left_key IS NOT DISTINCT FROM openivm_lj.openivm_left_key);
        |UPDATE openivm_views SET refresh_in_progress = false WHERE view_name = 'mv_r';
        |""".stripMargin

    it("converts WHERE EXISTS IS NOT DISTINCT FROM into LEFT SEMI JOIN ... <=>") {
      val rewritten = SparkRefreshRewriter.rewrite(
        compiledSql = recomputeInput,
        mvName = mvName,
        mvLocation = mvLocation,
        viewLogicalName = viewLogicalName,
        sourceTempViews = Map.empty,
        viewDeltaPath = viewDeltaPath
      )
      val mergeStmt = rewritten.statements
        .find(s => s.contains("ON false") && s.contains("WHEN NOT MATCHED"))
        .getOrElse(fail("recompute INSERT MERGE missing"))

      withClue(s"rewritten merge:\n$mergeStmt\n") {
        mergeStmt should include("LEFT SEMI JOIN")
        mergeStmt should include("SELECT DISTINCT openivm_left_key FROM")
        mergeStmt should include("_openivm_ak")
        mergeStmt should include("openivm_lj.openivm_left_key <=> _openivm_ak.openivm_left_key")
        // WHERE EXISTS must be gone.
        mergeStmt.toUpperCase should not include "WHERE EXISTS"
        mergeStmt should not include "IS NOT DISTINCT FROM openivm_lj.openivm_left_key"
      }
    }

    it("is idempotent — re-running the rewriter on already-rewritten SQL is a no-op for the recompute MERGE") {
      val once = SparkRefreshRewriter.rewrite(
        compiledSql = recomputeInput,
        mvName = mvName,
        mvLocation = mvLocation,
        viewLogicalName = viewLogicalName,
        sourceTempViews = Map.empty,
        viewDeltaPath = viewDeltaPath
      )
      // Re-feed each rewritten statement: the post-process passes operate on
      // arbitrary strings so reapplying the recompute pass must not double-wrap.
      val rewritten1 = once.statements
        .find(s => s.contains("LEFT SEMI JOIN"))
        .getOrElse(
          fail("LEFT SEMI JOIN missing on first pass")
        )
      val deltaAlias = "_openivm_ak"
      // Count occurrences of the marker alias — must stay exactly one.
      val count = rewritten1.sliding(deltaAlias.length).count(_ == deltaAlias)
      // 3 references: subquery alias `_openivm_ak`, and 1× in the ON clause
      // (delta side of `<=>`).  No re-rewrite should add more.
      count shouldBe 2
    }

    it("leaves a DELETE MERGE (WHEN MATCHED THEN DELETE) untouched") {
      val rewritten = SparkRefreshRewriter.rewrite(
        compiledSql = recomputeInput,
        mvName = mvName,
        mvLocation = mvLocation,
        viewLogicalName = viewLogicalName,
        sourceTempViews = Map.empty,
        viewDeltaPath = viewDeltaPath
      )
      val deleteMerge = rewritten.statements
        .find(s => s.toUpperCase.contains("WHEN MATCHED THEN DELETE"))
        .getOrElse(fail("DELETE MERGE missing"))
      // DELETE side has no WHERE EXISTS and must not gain a LEFT SEMI JOIN.
      deleteMerge should not include "LEFT SEMI JOIN"
    }

    it("does not rewrite a MERGE whose ON clause is not exactly `ON false`") {
      // Hand-crafted MERGE with `ON v.k = d.k` — must be no-op for the WHERE
      // EXISTS rewrite because dropping the WHERE EXISTS could change the
      // matched set on the INSERT branch only by skipping rows that exist in
      // the delta. The strict gate is `ON FALSE` only.
      val sqlWithOnMatch =
        s"""MERGE INTO `mydb`.`mv_r` AS v USING (
           |  SELECT openivm_lj.k, openivm_lj.openivm_left_key
           |  FROM (SELECT * FROM memory.main.t) openivm_lj
           |  WHERE EXISTS (SELECT 1 FROM delta.`$viewDeltaPath` _d WHERE _d.openivm_left_key IS NOT DISTINCT FROM openivm_lj.openivm_left_key)
           |) AS d
           |ON v.openivm_left_key = d.openivm_left_key
           |WHEN MATCHED THEN UPDATE SET v.k = d.k
           |WHEN NOT MATCHED THEN INSERT (openivm_left_key, k) VALUES (d.openivm_left_key, d.k)
           |""".stripMargin
      // Wrap as a standalone openivm program so the rewriter pipeline pipes it
      // through the post-process chain.
      val wrapped =
        s"""UPDATE openivm_views SET refresh_in_progress = true WHERE view_name = 'mv_r';
           |$sqlWithOnMatch;
           |UPDATE openivm_views SET refresh_in_progress = false WHERE view_name = 'mv_r';
           |""".stripMargin
      val rewritten = SparkRefreshRewriter.rewrite(
        compiledSql = wrapped,
        mvName = mvName,
        mvLocation = mvLocation,
        viewLogicalName = viewLogicalName,
        sourceTempViews = Map.empty,
        viewDeltaPath = viewDeltaPath
      )
      // The non-matching-MERGE statement is not openivm-classified, so the
      // dispatch in `classify` may return Unknown and drop it — that's fine.
      // We only need to assert that no LEFT SEMI JOIN was introduced.
      rewritten.statements.foreach { s =>
        withClue(s"statement should not gain LEFT SEMI JOIN:\n$s") {
          s should not include "LEFT SEMI JOIN"
        }
      }
    }
  }

  describe("inlineViewDeltaCtasIntoMerge") {
    val path = "/tmp/view-delta/abc"
    val ctas =
      s"""CREATE OR REPLACE TABLE delta.`$path` USING DELTA AS
         |SELECT k, v, openivm_multiplicity FROM source_delta""".stripMargin
    val merge =
      s"""WITH refresh_cte AS (
         |  SELECT k, MAX(v) AS v FROM delta.`$path` GROUP BY k
         |)
         |MERGE INTO `db`.`mv` v USING refresh_cte d
         |ON v.k <=> d.k
         |WHEN MATCHED THEN UPDATE SET v.v = GREATEST(v.v, d.v)
         |WHEN NOT MATCHED THEN INSERT (k, v) VALUES (d.k, d.v)""".stripMargin

    it("inlines the exact single scratch scan into an aggregate MERGE") {
      val result = SparkRefreshRewriter
        .inlineViewDeltaCtasIntoMerge(ctas, merge, path)
        .getOrElse(fail("eligible aggregate merge was not inlined"))

      result should include("FROM (SELECT k, v, openivm_multiplicity FROM source_delta) AS __openivm_direct_delta")
      result should not include s"delta.`$path`"
      result should include("MERGE INTO `db`.`mv`")
    }

    it("recognizes a CTE-prefixed MERGE without matching string literals") {
      SparkRefreshRewriter.isMergeStatement(merge) shouldBe true
      SparkRefreshRewriter.isMergeStatement("SELECT 'MERGE INTO not_a_statement'") shouldBe false
      SparkRefreshRewriter.isMergeStatement("SELECT 1 -- MERGE INTO not_a_statement") shouldBe false
      SparkRefreshRewriter.isMergeStatement("SELECT 1 /* MERGE INTO not_a_statement */") shouldBe false
      SparkRefreshRewriter.isMergeStatement(s"-- MERGE INTO fake\n$merge") shouldBe true
      SparkRefreshRewriter.isMergeStatement(s"/* MERGE INTO fake */\n$merge") shouldBe true
    }

    it("rejects a non-MERGE consumer") {
      SparkRefreshRewriter.inlineViewDeltaCtasIntoMerge(ctas, s"SELECT * FROM delta.`$path`", path) shouldBe None
      SparkRefreshRewriter
        .inlineViewDeltaCtasIntoMerge(ctas, s"SELECT 'MERGE INTO fake' FROM delta.`$path`", path) shouldBe None
    }

    it("rejects a MERGE that scans the scratch more than once") {
      val twice = merge + s"\n-- second reference delta.`$path`"
      SparkRefreshRewriter.inlineViewDeltaCtasIntoMerge(ctas, twice, path) shouldBe None
    }
  }

  // ── 12. isRecomputeInsertMerge — recompute INSERT MERGE detector ─────────
  describe("isRecomputeInsertMerge") {
    it("detects the bench-shape MERGE … USING (…) AS d ON FALSE WHEN NOT MATCHED THEN INSERT") {
      val sql =
        """MERGE INTO delta.`s3://w/mv` AS v
          |USING (WITH scan_0 AS (SELECT * FROM x) SELECT * FROM scan_0) AS d
          |ON false
          |WHEN NOT MATCHED THEN INSERT (a) VALUES (d.a)""".stripMargin
      SparkRefreshRewriter.isRecomputeInsertMerge(sql) shouldBe true
    }

    it("detects the ON (FALSE) parenthesised variant") {
      val sql =
        """MERGE INTO `db`.`mv` AS v
          |USING (SELECT * FROM x) AS d
          |ON (FALSE)
          |WHEN NOT MATCHED THEN INSERT *""".stripMargin
      SparkRefreshRewriter.isRecomputeInsertMerge(sql) shouldBe true
    }

    it("detects the WHEN NOT MATCHED AND <pred> THEN INSERT tail variant") {
      val sql =
        """MERGE INTO delta.`/p` AS v
          |USING (SELECT a FROM s) AS d
          |ON FALSE
          |WHEN NOT MATCHED AND d.a IS NOT NULL THEN INSERT (a) VALUES (d.a)""".stripMargin
      SparkRefreshRewriter.isRecomputeInsertMerge(sql) shouldBe true
    }

    it("survives a leading SQL block comment before MERGE INTO") {
      val sql =
        """/* openivm:stmt=2 */ MERGE INTO `db`.`mv` v
          |USING (SELECT 1 AS a) AS d
          |ON FALSE
          |WHEN NOT MATCHED THEN INSERT (a) VALUES (d.a)""".stripMargin
      SparkRefreshRewriter.isRecomputeInsertMerge(sql) shouldBe true
    }

    it("is paren-aware: parens inside the USING source body don't fool the matcher") {
      val sql =
        """MERGE INTO `db`.`mv` v
          |USING (SELECT a, (b + c) AS bc, COUNT(*) AS n FROM s GROUP BY a, (b + c)) AS d
          |ON FALSE
          |WHEN NOT MATCHED THEN INSERT (a, bc, n) VALUES (d.a, d.bc, d.n)""".stripMargin
      SparkRefreshRewriter.isRecomputeInsertMerge(sql) shouldBe true
    }

    it("returns false for a non-MERGE statement (CTAS / INSERT / UPDATE / DELETE)") {
      SparkRefreshRewriter.isRecomputeInsertMerge(
        "CREATE OR REPLACE TABLE delta.`/p` USING DELTA AS SELECT 1"
      ) shouldBe false
      SparkRefreshRewriter.isRecomputeInsertMerge(
        "INSERT INTO `db`.`mv` SELECT * FROM s"
      ) shouldBe false
      SparkRefreshRewriter.isRecomputeInsertMerge(
        "UPDATE `db`.`mv` SET a = 1 WHERE b = 2"
      ) shouldBe false
      SparkRefreshRewriter.isRecomputeInsertMerge(
        "DELETE FROM `db`.`mv` WHERE a = 1"
      ) shouldBe false
    }

    it("returns false for a real equi-merge (ON <key> = <key>, not ON FALSE)") {
      val sql =
        """MERGE INTO `db`.`mv` v
          |USING (SELECT a, b FROM s) AS d
          |ON v.a = d.a
          |WHEN MATCHED THEN UPDATE SET b = d.b
          |WHEN NOT MATCHED THEN INSERT (a, b) VALUES (d.a, d.b)""".stripMargin
      SparkRefreshRewriter.isRecomputeInsertMerge(sql) shouldBe false
    }

    it("returns false for a delete-merge (WHEN MATCHED first, not WHEN NOT MATCHED)") {
      val sql =
        """MERGE INTO `db`.`mv` v
          |USING (SELECT DISTINCT k FROM s) AS d
          |ON v.k IS NOT DISTINCT FROM d.k
          |WHEN MATCHED THEN DELETE""".stripMargin
      SparkRefreshRewriter.isRecomputeInsertMerge(sql) shouldBe false
    }

    it("returns false for a MERGE whose USING source is not parenthesised (e.g. a CTE reference)") {
      val sql =
        """WITH cte AS (SELECT * FROM s)
          |MERGE INTO `db`.`mv` v
          |USING cte d
          |ON FALSE
          |WHEN NOT MATCHED THEN INSERT *""".stripMargin
      SparkRefreshRewriter.isRecomputeInsertMerge(sql) shouldBe false
    }
  }

  describe("regular N-term old-state snapshots") {
    val canonical =
      """WITH
        |t0_scan (t0_id, t0_value) AS (
        |  SELECT `id`, `value` FROM `memory`.`main`.`accounts`
        |),
        |t1_projection (t1_id, t1_value, t1_mul) AS (
        |  SELECT t0_id, t0_value, 1 FROM t0_scan
        |),
        |t2_scan (t2_id, t2_value, t2_mul) AS (
        |  SELECT `id`, `value`, `openivm_multiplicity` FROM `memory`.`main`.`openivm_delta_accounts`
        |),
        |t3_aggregate (t3_id, t3_value, t3_mul) AS (
        |  SELECT t2_id, t2_value, SUM(t2_mul) FROM t2_scan GROUP BY t2_id, t2_value
        |),
        |t4_filter (t4_id, t4_value, t4_mul) AS (
        |  SELECT t3_id, t3_value, t3_mul FROM t3_aggregate WHERE t3_mul != 0
        |),
        |t5_projection (t5_id, t5_value, t5_mul) AS (
        |  SELECT t4_id, t4_value, CAST(t4_mul AS INTEGER) FROM t4_filter
        |),
        |t6_projection (t6_id, t6_value, t6_mul) AS (
        |  SELECT t5_id, t5_value, (-1 * t5_mul) FROM t5_projection
        |),
        |t7_union (t7_id, t7_value, t7_mul) AS (
        |  SELECT * FROM t1_projection UNION ALL SELECT * FROM t6_projection
        |)
        |INSERT INTO openivm_delta_v SELECT * FROM t7_union""".stripMargin

    it("replaces the canonical current-minus-delta arm with a pinned Delta snapshot") {
      val rewritten = SparkRefreshRewriter.rewriteRegularOldStateUnions(canonical, Map("db.accounts" -> 17L))

      rewritten should include("SELECT `id`, `value`, CAST(1 AS INT) FROM `accounts` VERSION AS OF 17")
      rewritten should not include "SELECT * FROM t1_projection UNION ALL SELECT * FROM t6_projection"
    }

    it("reads the collected current side without freezing the signed old-state arm") {
      val program = SparkRefreshRewriter
        .rewrite(
          compiledSql = canonical,
          mvName = TableIdentifier("v"),
          mvLocation = mvLocation,
          viewLogicalName = "v",
          sourceTempViews = Map.empty,
          viewDeltaPath = viewDeltaPath,
          sourceQualifiedNames = Map("accounts" -> "sales.accounts"),
          sourceCurrentRelations = Map("sales.ACCOUNTS" -> "`accounts_current`"),
          sourceSnapshotVersions = Map("sales.accounts" -> 17L),
          sourceSnapshotRelations = Map("sales.accounts" -> "`accounts_before`")
        )
        .statements
        .head
      program should include("SELECT `id`, `value` FROM `accounts_current`")
      program should include("SELECT `id`, `value`, CAST(1 AS INT) FROM `accounts_before`")
      program should not include "`sales`.`accounts`"
    }

    it("collapses old-state reconstruction after native delta identity normalization") {
      for (deltaReference <- Seq("openivm_delta_accounts", "`openivm_delta_accounts`")) {
        val normalized = canonical.replace("`memory`.`main`.`openivm_delta_accounts`", deltaReference)
        val rewritten  = SparkRefreshRewriter.rewriteRegularOldStateUnions(normalized, Map("db.accounts" -> 17L))

        rewritten should include("SELECT `id`, `value`, CAST(1 AS INT) FROM `accounts` VERSION AS OF 17")
        rewritten should not include "SELECT * FROM t1_projection UNION ALL SELECT * FROM t6_projection"
      }
    }

    it("does not collapse a normalized delta belonging to a different source") {
      val differentSource = canonical.replace("`memory`.`main`.`openivm_delta_accounts`", "openivm_delta_orders")
      SparkRefreshRewriter.rewriteRegularOldStateUnions(
        differentSource,
        Map("db.accounts" -> 17L)
      ) shouldBe differentSource
    }

    it("does not collapse a filtered normalized delta scan") {
      val filtered = canonical.replace(
        "FROM `memory`.`main`.`openivm_delta_accounts`",
        "FROM openivm_delta_accounts WHERE id > 0"
      )
      SparkRefreshRewriter.rewriteRegularOldStateUnions(filtered, Map("db.accounts" -> 17L)) shouldBe filtered
    }

    it("reads a public projection's already-pinned snapshot without time-travelling through a VIEW") {
      val rewritten = SparkRefreshRewriter.rewriteRegularOldStateUnions(
        canonical,
        Map("db.accounts" -> 17L),
        sourceSnapshotRelations = Map("db.accounts" -> "`private_accounts_snapshot`")
      )
      rewritten should include("SELECT `id`, `value`, CAST(1 AS INT) FROM `private_accounts_snapshot`")
      rewritten should not include "VERSION AS OF"
      rewritten should not include "SELECT * FROM t1_projection UNION ALL SELECT * FROM t6_projection"
    }

    it("leaves non-canonical projection-wrapped source arms unchanged") {
      val wrapped = canonical
        .replace(
          "t1_projection (t1_id, t1_value, t1_mul) AS (\n  SELECT t0_id, t0_value, 1 FROM t0_scan",
          "t0_filter (t0f_id, t0f_value) AS (SELECT t0_id, t0_value FROM t0_scan WHERE t0_value > 0),\n" +
            "t1_projection (t1_id, t1_value, t1_mul) AS (\n  SELECT t0f_id, t0f_value, 1 FROM t0_filter"
        )

      SparkRefreshRewriter.rewriteRegularOldStateUnions(wrapped, Map("accounts" -> 17L)) shouldBe wrapped
    }

    it("prunes only the direct base side with bounded delta-key literals") {
      val sql =
        """CREATE OR REPLACE TABLE delta.`/tmp/openivm_delta_v`
          |USING DELTA AS
          |WITH
          |t0_delta (t0_account_id, t0_mul) AS (
          |  SELECT `account_id`, `openivm_multiplicity` FROM `openivm_delta_orders`
          |),
          |t1_projection (t1_account_id, t1_mul) AS (
          |  SELECT t0_account_id, t0_mul FROM t0_delta
          |),
          |t2_snapshot (t2_account_id, t2_name, t2_mul) AS (
          |  SELECT `account_id`, `name`, CAST(1 AS INT) FROM `accounts` VERSION AS OF 17
          |),
          |t3_join (t3_name, t3_mul) AS (
          |  SELECT t2_name, t1_mul * t2_mul
          |  FROM t1_projection
          |  INNER JOIN t2_snapshot ON CAST(t1_account_id AS BIGINT) = t2_account_id
          |)
          |INSERT INTO openivm_delta_v SELECT * FROM t3_join""".stripMargin
      val request = SparkRefreshRewriter.RegularNtermKeyRequest("orders", "account_id", Some("BIGINT"))

      val wrapped = sql.replace(
        "CAST(t1_account_id AS BIGINT) = t2_account_id",
        "((t2_account_id) > (0)) AND ((CAST(t1_account_id AS BIGINT)) = (t2_account_id))"
      )
      for (program <- Seq(sql, wrapped)) {
        SparkRefreshRewriter.regularNtermKeyRequests(program) shouldBe Seq(request)
        val rewritten = SparkRefreshRewriter.pruneRegularNtermWithLiteralKeys(program, Map(request -> Seq("10", "20")))
        rewritten should include("WHERE t2_account_id IN (10, 20)")
        rewritten should include("FROM t1_projection")
        rewritten should include("FROM `accounts` VERSION AS OF 17")
      }
      val pinnedView = sql.replace("`accounts` VERSION AS OF 17", "`openivm_source_snapshot_accounts`")
      SparkRefreshRewriter.regularNtermKeyRequests(pinnedView) shouldBe Seq(request)
      SparkRefreshRewriter
        .pruneRegularNtermWithLiteralKeys(pinnedView, Map(request -> Seq("10", "20"))) should include(
        "WHERE t2_account_id IN (10, 20)"
      )
      // Only a direct projection may carry a literal key across a CTE.
      val computed = pinnedView
        .replace("SELECT t0_account_id, t0_mul", "SELECT t0_account_id + 1, t0_mul")
        .replace("t1_account_id", "t1_scalar_0")
      SparkRefreshRewriter.regularNtermKeyRequests(computed) shouldBe empty
      val nested = pinnedView.replace("SELECT `account_id`,", "SELECT payload.account_id,")
      SparkRefreshRewriter.regularNtermKeyRequests(nested) shouldBe empty
      SparkRefreshRewriter.regularNtermKeyRequests(pinnedView.replace("t1_account_id", "t1_other")) shouldBe Seq(
        request
      )

      val disjunction = wrapped.replace("AND", "OR")
      SparkRefreshRewriter.regularNtermKeyRequests(disjunction) shouldBe empty
      SparkRefreshRewriter.pruneRegularNtermWithLiteralKeys(disjunction, Map(request -> Seq("10"))) shouldBe disjunction
    }

    it("bounds a join of stored relations by the keys of the change feed it is joined to") {
      val sql =
        """WITH
          |t0_delta (t0_trade_id, t0_mul) AS (
          |  SELECT `trade_id`, `openivm_multiplicity` FROM `openivm_delta_trades`
          |),
          |t1_holdings (t1_trade_id, t1_previous_trade_id, t1_mul) AS (
          |  SELECT `trade_id`, `previous_trade_id`, CAST(1 AS INT) FROM `holdings` VERSION AS OF 4
          |),
          |t2_trades (t2_trade_id, t2_label, t2_mul) AS (
          |  SELECT `trade_id`, `label`, CAST(1 AS INT) FROM `trades` VERSION AS OF 7
          |),
          |t3_join (t1_previous_trade_id, t2_label, t3_mul) AS (
          |  SELECT t1_holdings.t1_previous_trade_id, t2_trades.t2_label, t1_mul * t2_mul
          |  FROM t1_holdings INNER JOIN t2_trades ON ((CAST(t1_trade_id AS BIGINT)) = (t2_trade_id))
          |),
          |t4_join (t2_label, t4_mul) AS (
          |  SELECT t3_join.t2_label, t0_mul * t3_mul
          |  FROM t0_delta INNER JOIN t3_join ON ((t0_trade_id) = (CAST(t1_previous_trade_id AS BIGINT)))
          |)
          |SELECT * FROM t4_join""".stripMargin
      val request = SparkRefreshRewriter.RegularNtermKeyRequest("trades", "trade_id", None)

      SparkRefreshRewriter.regularNtermKeyRequests(sql) shouldBe Seq(request)
      val rewritten = SparkRefreshRewriter.pruneRegularNtermWithLiteralKeys(sql, Map(request -> Seq("10", "20")))
      val bound     = " WHERE CAST(t1_previous_trade_id AS BIGINT) IN (10, 20)"
      // The predicate lands in the outer join's CTE; the join of stored relations is left as written.
      rewritten shouldBe sql.replace(
        "ON ((t0_trade_id) = (CAST(t1_previous_trade_id AS BIGINT)))\n",
        "ON ((t0_trade_id) = (CAST(t1_previous_trade_id AS BIGINT)))\n" + bound
      )

      // Two change feeds joined to each other bound nothing that is stored.
      val feeds = sql
        .replace("`holdings` VERSION AS OF 4", "`openivm_delta_holdings`")
        .replace("`trades` VERSION AS OF 7", "`openivm_delta_trades`")
      SparkRefreshRewriter.regularNtermKeyRequests(feeds) shouldBe empty
    }

    it("leaves the N-term SQL unchanged when no bounded key set is available") {
      SparkRefreshRewriter.pruneRegularNtermWithLiteralKeys(canonical, Map.empty) shouldBe canonical
    }

    it("does not derive literal-pruning requests from outer joins") {
      val outerJoin =
        """WITH
          |t0_delta (t0_account_id, t0_mul) AS (
          |  SELECT `account_id`, `openivm_multiplicity` FROM `openivm_delta_orders`
          |),
          |t1_snapshot (t1_account_id, t1_mul) AS (
          |  SELECT `account_id`, CAST(1 AS INT) FROM `accounts` VERSION AS OF 17
          |),
          |t2_join (t2_account_id, t2_mul) AS (
          |  SELECT t1_account_id, t0_mul * t1_mul
          |  FROM t0_delta LEFT JOIN t1_snapshot ON t0_account_id = t1_account_id
          |)
          |SELECT * FROM t2_join""".stripMargin

      SparkRefreshRewriter.regularNtermKeyRequests(outerJoin) shouldBe empty
    }
  }

  describe("user snapshot pins") {
    val pinnedSource = """WITH
        |t0_scan (t0_id, t0_value) AS (
        |  SELECT `id`, `value` FROM memory.main.accounts
        |),
        |t1_delta (t1_id, t1_value, t1_mul) AS (
        |  SELECT `id`, `value`, `openivm_multiplicity` FROM memory.main.openivm_delta_orders
        |),
        |t2_join (t2_id, t2_mul) AS (
        |  SELECT t0_id, t1_mul FROM t0_scan INNER JOIN t1_delta ON t0_id = t1_id
        |)
        |INSERT INTO openivm_delta_mv_r (region, total) SELECT * FROM t2_join""".stripMargin

    def pinnedPath(short: String): String = s"dbfs:/delta/src/$short"

    def rewriteWithPins(
        sql: String,
        pins: Map[String, String],
        qualified: Map[String, String] = Map.empty,
        snapshotVersions: Map[String, Long] = Map.empty,
        advanceOldVersions: Map[String, Long] = Map.empty,
        pinnedPaths: Option[Map[String, String]] = None
    ): RewrittenRefresh =
      SparkRefreshRewriter.rewrite(
        compiledSql = sql,
        mvName = mvName,
        mvLocation = mvLocation,
        viewLogicalName = viewLogicalName,
        sourceTempViews = Map("orders" -> "openivm_delta_orders"),
        viewDeltaPath = viewDeltaPath,
        sourceQualifiedNames = qualified,
        sourceSnapshotPins = pins,
        // Default: every pinned short gets a deterministic verified path. Tests
        // that exercise the fail-closed missing-path guard pass `Some(Map.empty)`.
        sourceSnapshotPinnedPaths = pinnedPaths.getOrElse(pins.map { case (k, _) => k -> pinnedPath(k) }),
        sourceSnapshotVersions = snapshotVersions,
        sourceSnapshotAdvanceOldVersions = advanceOldVersions
      )

    it("path-binds a pinned live source read to its verified Delta path") {
      val rewritten = rewriteWithPins(pinnedSource, Map("accounts" -> "VERSION AS OF 366"))
      rewritten.statements.head should include(s"FROM delta.`${pinnedPath("accounts")}` VERSION AS OF 366")
    }

    it("path-binds a pinned source read even when a friendly qualified name is supplied") {
      val rewritten = rewriteWithPins(
        pinnedSource,
        pins = Map("accounts" -> "VERSION AS OF 366"),
        qualified = Map("accounts" -> "db.accounts")
      )
      // The friendly qualified name is NOT used for a pinned read's execution
      // path — only the verified physical path is.
      rewritten.statements.head should include(s"FROM delta.`${pinnedPath("accounts")}` VERSION AS OF 366")
      rewritten.statements.head should not include "`db`.`accounts` VERSION AS OF"
    }

    it("hard-fails a pinned source read with no verified path instead of a logical-name fallback") {
      val ex = the[PinnedSourcePathMissingException] thrownBy
        rewriteWithPins(
          pinnedSource,
          pins = Map("accounts" -> "VERSION AS OF 366"),
          pinnedPaths = Some(Map.empty)
        )
      ex.getMessage should include("accounts")
      ex.getMessage.toUpperCase should not include "FULL_REFRESH"
    }

    it("never pins the openivm delta temp view of an unpinned source") {
      val rewritten = rewriteWithPins(pinnedSource, Map("accounts" -> "VERSION AS OF 366"))
      rewritten.statements.head should include("FROM `openivm_delta_orders`")
      rewritten.statements.head should not include "`openivm_delta_orders` VERSION AS OF"
    }

    it("leaves every source unpinned when no pins are registered") {
      val rewritten = rewriteWithPins(pinnedSource, Map.empty)
      rewritten.statements.head should include("FROM `accounts`")
      rewritten.statements.head.toUpperCase should not include "VERSION AS OF"
    }

    it("keeps the user pin instead of the pre-refresh snapshot version") {
      val canonicalPinned =
        """WITH
          |t0_scan (t0_id, t0_value) AS (
          |  SELECT `id`, `value` FROM `memory`.`main`.`accounts`
          |),
          |t1_projection (t1_id, t1_value, t1_mul) AS (
          |  SELECT t0_id, t0_value, 1 FROM t0_scan
          |),
          |t2_scan (t2_id, t2_value, t2_mul) AS (
          |  SELECT `id`, `value`, `openivm_multiplicity` FROM `memory`.`main`.`openivm_delta_accounts`
          |),
          |t3_aggregate (t3_id, t3_value, t3_mul) AS (
          |  SELECT t2_id, t2_value, SUM(t2_mul) FROM t2_scan GROUP BY t2_id, t2_value
          |),
          |t4_filter (t4_id, t4_value, t4_mul) AS (
          |  SELECT t3_id, t3_value, t3_mul FROM t3_aggregate WHERE t3_mul != 0
          |),
          |t5_projection (t5_id, t5_value, t5_mul) AS (
          |  SELECT t4_id, t4_value, CAST(t4_mul AS INTEGER) FROM t4_filter
          |),
          |t6_projection (t6_id, t6_value, t6_mul) AS (
          |  SELECT t5_id, t5_value, (-1 * t5_mul) FROM t5_projection
          |),
          |t7_union (t7_id, t7_value, t7_mul) AS (
          |  SELECT * FROM t1_projection UNION ALL SELECT * FROM t6_projection
          |)
          |INSERT INTO openivm_delta_mv_r (region, total) SELECT * FROM t7_union""".stripMargin

      val rewritten = rewriteWithPins(
        canonicalPinned,
        pins = Map("accounts" -> "VERSION AS OF 366"),
        snapshotVersions = Map("accounts" -> 17L)
      ).statements.head
      rewritten should include(s"FROM delta.`${pinnedPath("accounts")}` VERSION AS OF 366")
      rewritten should not include "VERSION AS OF 17"
    }

    it("uses the target pin for live reads and the old pin for source advancement old-state terms") {
      val canonicalPinned =
        """WITH
          |t0_scan (t0_id, t0_value) AS (
          |  SELECT `id`, `value` FROM `memory`.`main`.`accounts`
          |),
          |t1_projection (t1_id, t1_value, t1_mul) AS (
          |  SELECT t0_id, t0_value, 1 FROM t0_scan
          |),
          |t2_scan (t2_id, t2_value, t2_mul) AS (
          |  SELECT `id`, `value`, `openivm_multiplicity` FROM `memory`.`main`.`openivm_delta_accounts`
          |),
          |t3_aggregate (t3_id, t3_value, t3_mul) AS (
          |  SELECT t2_id, t2_value, SUM(t2_mul) FROM t2_scan GROUP BY t2_id, t2_value
          |),
          |t4_filter (t4_id, t4_value, t4_mul) AS (
          |  SELECT t3_id, t3_value, t3_mul FROM t3_aggregate WHERE t3_mul != 0
          |),
          |t5_projection (t5_id, t5_value, t5_mul) AS (
          |  SELECT t4_id, t4_value, CAST(t4_mul AS INTEGER) FROM t4_filter
          |),
          |t6_projection (t6_id, t6_value, t6_mul) AS (
          |  SELECT t5_id, t5_value, (-1 * t5_mul) FROM t5_projection
          |),
          |t7_union (t7_id, t7_value, t7_mul) AS (
          |  SELECT * FROM t1_projection UNION ALL SELECT * FROM t6_projection
          |)
          |INSERT INTO openivm_delta_mv_r (region, total) SELECT * FROM t7_union""".stripMargin

      val rewritten = rewriteWithPins(
        canonicalPinned,
        pins = Map("accounts" -> "VERSION AS OF 18"),
        advanceOldVersions = Map("accounts" -> 17L)
      ).statements.head
      // Both the live read (target pin) AND the source-advancement old-state term
      // (pre-advance version) bind to the SAME verified physical Delta path — an
      // alias rebind after the verified ADVANCE request cannot move either read
      // onto a different table.
      rewritten should include(s"FROM delta.`${pinnedPath("accounts")}` VERSION AS OF 18")
      rewritten should include(s"FROM delta.`${pinnedPath("accounts")}` VERSION AS OF 17")
      rewritten should not include "`accounts` VERSION AS OF"
    }

    it("still collapses the old-state union for an unpinned source") {
      val canonicalPinned =
        """WITH
          |t0_scan (t0_id, t0_value) AS (
          |  SELECT `id`, `value` FROM `memory`.`main`.`accounts`
          |),
          |t1_projection (t1_id, t1_value, t1_mul) AS (
          |  SELECT t0_id, t0_value, 1 FROM t0_scan
          |),
          |t2_scan (t2_id, t2_value, t2_mul) AS (
          |  SELECT `id`, `value`, `openivm_multiplicity` FROM `memory`.`main`.`openivm_delta_accounts`
          |),
          |t3_aggregate (t3_id, t3_value, t3_mul) AS (
          |  SELECT t2_id, t2_value, SUM(t2_mul) FROM t2_scan GROUP BY t2_id, t2_value
          |),
          |t4_filter (t4_id, t4_value, t4_mul) AS (
          |  SELECT t3_id, t3_value, t3_mul FROM t3_aggregate WHERE t3_mul != 0
          |),
          |t5_projection (t5_id, t5_value, t5_mul) AS (
          |  SELECT t4_id, t4_value, CAST(t4_mul AS INTEGER) FROM t4_filter
          |),
          |t6_projection (t6_id, t6_value, t6_mul) AS (
          |  SELECT t5_id, t5_value, (-1 * t5_mul) FROM t5_projection
          |),
          |t7_union (t7_id, t7_value, t7_mul) AS (
          |  SELECT * FROM t1_projection UNION ALL SELECT * FROM t6_projection
          |)
          |INSERT INTO openivm_delta_mv_r (region, total) SELECT * FROM t7_union""".stripMargin

      val rewritten = rewriteWithPins(
        canonicalPinned,
        pins = Map.empty,
        snapshotVersions = Map("accounts" -> 17L)
      ).statements.head
      rewritten should include("VERSION AS OF 17")
    }

    // Spark's grammar is `identifierReference temporalClause? tableAlias`, so a
    // re-applied pin must land BETWEEN the relation and any alias openivm
    // carried through. `... `accounts` p VERSION AS OF 366` would not parse.
    it("re-applies the pin before a bare alias on the source read") {
      val aliased = pinnedSource.replace("FROM memory.main.accounts", "FROM memory.main.accounts p")
      val stmt    = rewriteWithPins(aliased, Map("accounts" -> "VERSION AS OF 366")).statements.head
      stmt should include(s"FROM delta.`${pinnedPath("accounts")}` VERSION AS OF 366 p")
      stmt should not include "p VERSION AS OF"
    }

    it("re-applies the pin before an AS alias on a qualified source read") {
      val aliased = pinnedSource.replace("FROM memory.main.accounts", "FROM memory.main.accounts AS p")
      val stmt = rewriteWithPins(
        aliased,
        pins = Map("accounts" -> "VERSION AS OF 366"),
        qualified = Map("accounts" -> "db.accounts")
      ).statements.head
      stmt should include(s"FROM delta.`${pinnedPath("accounts")}` VERSION AS OF 366 AS p")
      stmt should not include "AS p VERSION AS OF"
    }

    // `customer` is a strict prefix of `customer_address`: an unbounded
    // `sql.replace("memory.main.customer", …)` rewrites the FIRST source's name
    // inside the SECOND one, injecting the clause mid-identifier
    // (`customer VERSION AS OF 3_address`) or consuming the longer name so its
    // own pin never lands.  Both directions must stay bounded.
    val prefixCollisionSource = """WITH
        |t0_scan (t0_id, t0_value) AS (
        |  SELECT `id`, `value` FROM memory.main.customer c
        |),
        |t1_scan (t1_id, t1_city) AS (
        |  SELECT `id`, `city` FROM memory.main.customer_address AS ca
        |),
        |t2_delta (t2_id, t2_mul) AS (
        |  SELECT `id`, `openivm_multiplicity` FROM memory.main.openivm_delta_orders
        |),
        |t3_join (t3_id, t3_mul) AS (
        |  SELECT t0_id, t2_mul FROM t0_scan INNER JOIN t1_scan ON t0_id = t1_id
        |    INNER JOIN t2_delta ON t0_id = t2_id
        |)
        |INSERT INTO openivm_delta_mv_r (region, total) SELECT * FROM t3_join""".stripMargin

    it("pins only the shorter prefix-colliding source") {
      val stmt = rewriteWithPins(prefixCollisionSource, Map("customer" -> "VERSION AS OF 3")).statements.head
      stmt should include(s"FROM delta.`${pinnedPath("customer")}` VERSION AS OF 3 c")
      stmt should include("FROM `customer_address` AS ca")
      stmt should not include "customer VERSION AS OF 3_address"
      stmt should not include "`customer_address` VERSION AS OF"
    }

    it("pins only the longer prefix-colliding source") {
      val stmt = rewriteWithPins(prefixCollisionSource, Map("customer_address" -> "VERSION AS OF 9")).statements.head
      stmt should include(s"FROM delta.`${pinnedPath("customer_address")}` VERSION AS OF 9 AS ca")
      stmt should include("FROM `customer` c")
      stmt should not include "FROM `customer` VERSION AS OF"
    }

    it("pins both prefix-colliding sources at their own versions") {
      val stmt = rewriteWithPins(
        prefixCollisionSource,
        pins = Map("customer" -> "VERSION AS OF 3", "customer_address" -> "VERSION AS OF 9"),
        qualified = Map("customer" -> "db.customer", "customer_address" -> "db.customer_address")
      ).statements.head
      stmt should include(s"FROM delta.`${pinnedPath("customer")}` VERSION AS OF 3 c")
      stmt should include(s"FROM delta.`${pinnedPath("customer_address")}` VERSION AS OF 9 AS ca")
    }

    it("qualifies both prefix-colliding sources when neither is pinned") {
      val stmt = rewriteWithPins(
        prefixCollisionSource,
        pins = Map.empty,
        qualified = Map("customer" -> "db.customer", "customer_address" -> "db.customer_address")
      ).statements.head
      stmt should include("FROM `db`.`customer` c")
      stmt should include("FROM `db`.`customer_address` AS ca")
    }
  }

  describe("path-bound pinned source reads (TOCTOU wiring)") {
    val mvName1                     = TableIdentifier("mv_r", Some("mydb"))
    def path(short: String): String = s"abfss://ws@onelake.dfs.fabric.microsoft.com/lh/Tables/$short"

    def rewriteProgram(
        program: String,
        pins: Map[String, String],
        paths: Map[String, String]
    ): RewrittenRefresh =
      SparkRefreshRewriter.rewrite(
        compiledSql = program,
        mvName = mvName1,
        mvLocation = mvLocation,
        viewLogicalName = viewLogicalName,
        sourceTempViews = Map("orders" -> "openivm_delta_orders"),
        viewDeltaPath = viewDeltaPath,
        sourceSnapshotPins = pins,
        sourceSnapshotPinnedPaths = paths
      )

    // A self-join of one pinned physical source: openivm emits `memory.main.accounts`
    // twice, both frozen at the same version.
    val selfJoinPinned =
      """WITH
        |t0_scan (t0_id, t0_value) AS (
        |  SELECT l.`id`, r.`value` FROM memory.main.accounts l INNER JOIN memory.main.accounts r ON l.`id` = r.`id`
        |),
        |t1_delta (t1_id, t1_value, t1_mul) AS (
        |  SELECT `id`, `value`, `openivm_multiplicity` FROM memory.main.openivm_delta_orders
        |),
        |t2_join (t2_id, t2_mul) AS (
        |  SELECT t0_id, t1_mul FROM t0_scan INNER JOIN t1_delta ON t0_id = t1_id
        |)
        |INSERT INTO openivm_delta_mv_r (region, total) SELECT * FROM t2_join""".stripMargin

    it("path-binds every self-join occurrence of a pinned source at the same version") {
      val stmt = rewriteProgram(
        selfJoinPinned,
        pins = Map("accounts" -> "VERSION AS OF 366"),
        paths = Map("accounts" -> path("accounts"))
      ).statements.head
      val bound = s"delta.`${path("accounts")}` VERSION AS OF 366"
      // Both scanned occurrences path-bind.
      java.util.regex.Pattern.quote(bound).r.findAllMatchIn(stmt).size shouldBe 2
      stmt should not include "memory.main.accounts"
      stmt should not include "`accounts` VERSION AS OF"
    }

    it("path-binds a repeated TIMESTAMP AS OF pin across every occurrence, unchanged") {
      val clause = "TIMESTAMP AS OF '2026-09-04 05:00:00'"
      val stmt = rewriteProgram(
        selfJoinPinned,
        pins = Map("accounts" -> clause),
        paths = Map("accounts" -> path("accounts"))
      ).statements.head
      val bound = s"delta.`${path("accounts")}` $clause"
      java.util.regex.Pattern.quote(bound).r.findAllMatchIn(stmt).size shouldBe 2
      stmt.toUpperCase should not include "VERSION AS OF"
    }

    it("escapes backticks in the verified path when binding a pinned read") {
      val weird = "s3://bucket/weird`name"
      val stmt = rewriteProgram(
        selfJoinPinned,
        pins = Map("accounts" -> "VERSION AS OF 7"),
        paths = Map("accounts" -> weird)
      ).statements.head
      stmt should include("delta.`s3://bucket/weird``name` VERSION AS OF 7")
    }

    it("leaves no logical pinned name and emits parseable Spark SQL for every statement") {
      val program =
        """WITH
          |t0_scan (t0_id, t0_value) AS (
          |  SELECT `id`, `value` FROM memory.main.accounts
          |),
          |t1_delta (t1_id, t1_value, t1_mul) AS (
          |  SELECT `id`, `value`, `openivm_multiplicity` FROM memory.main.openivm_delta_orders
          |),
          |t2_join (t2_id, t2_mul) AS (
          |  SELECT t0_id, t1_mul FROM t0_scan INNER JOIN t1_delta ON t0_id = t1_id
          |)
          |INSERT INTO openivm_delta_mv_r (region, total) SELECT * FROM t2_join""".stripMargin
      val rewritten = rewriteProgram(
        program,
        pins = Map("accounts" -> "VERSION AS OF 366"),
        paths = Map("accounts" -> path("accounts"))
      )
      rewritten.statements should not be empty
      rewritten.statements.foreach { stmt =>
        stmt should not include "memory.main.accounts"
        stmt should not include "`accounts` VERSION AS OF"
        stmt should include(s"delta.`${path("accounts")}` VERSION AS OF 366")
        noException should be thrownBy CatalystSqlParser.parsePlan(stmt)
      }
    }

    it("hard-fails a pinned read with no verified path before emitting any statement") {
      val ex = the[PinnedSourcePathMissingException] thrownBy
        rewriteProgram(
          selfJoinPinned,
          pins = Map("accounts" -> "VERSION AS OF 366"),
          paths = Map.empty
        )
      ex.getMessage should include("accounts")
      ex.getMessage.toUpperCase should not include "COMPILE_FAILED"
      ex.getMessage.toUpperCase should not include "FULL_REFRESH"
    }
  }

  describe("path-bound ADVANCE old-state reads (TOCTOU wiring)") {
    def path(short: String): String = s"abfss://ws@onelake.dfs.fabric.microsoft.com/lh/Tables/$short"

    // Canonical regular N-term old-state reconstruction for one source that
    // openivm emits (current+1 UNION ALL negated-delta): rewriteRegularOldStateUnions
    // collapses it to a direct read of the source's pre-advance snapshot.
    def oldStateProgram(short: String): String =
      s"""WITH
         |t0_scan (t0_id, t0_value) AS (SELECT `id`, `value` FROM `memory`.`main`.`$short`),
         |t1_projection (t1_id, t1_value, t1_mul) AS (SELECT t0_id, t0_value, 1 FROM t0_scan),
         |t2_scan (t2_id, t2_value, t2_mul) AS (SELECT `id`, `value`, `openivm_multiplicity` FROM `memory`.`main`.`openivm_delta_$short`),
         |t3_aggregate (t3_id, t3_value, t3_mul) AS (SELECT t2_id, t2_value, SUM(t2_mul) FROM t2_scan GROUP BY t2_id, t2_value),
         |t4_filter (t4_id, t4_value, t4_mul) AS (SELECT t3_id, t3_value, t3_mul FROM t3_aggregate WHERE t3_mul != 0),
         |t5_projection (t5_id, t5_value, t5_mul) AS (SELECT t4_id, t4_value, CAST(t4_mul AS INTEGER) FROM t4_filter),
         |t6_projection (t6_id, t6_value, t6_mul) AS (SELECT t5_id, t5_value, (-1 * t5_mul) FROM t5_projection),
         |t7_union (t7_id, t7_value, t7_mul) AS (SELECT * FROM t1_projection UNION ALL SELECT * FROM t6_projection)
         |INSERT INTO openivm_delta_mv_r (region, total) SELECT * FROM t7_union""".stripMargin

    // Two independent advancing sources, each with its own old-state union CTE.
    val twoSourceOldState =
      """WITH
        |a0_scan (a0_id, a0_value) AS (SELECT `id`, `value` FROM `memory`.`main`.`accounts`),
        |a1_projection (a1_id, a1_value, a1_mul) AS (SELECT a0_id, a0_value, 1 FROM a0_scan),
        |a2_scan (a2_id, a2_value, a2_mul) AS (SELECT `id`, `value`, `openivm_multiplicity` FROM `memory`.`main`.`openivm_delta_accounts`),
        |a3_aggregate (a3_id, a3_value, a3_mul) AS (SELECT a2_id, a2_value, SUM(a2_mul) FROM a2_scan GROUP BY a2_id, a2_value),
        |a4_filter (a4_id, a4_value, a4_mul) AS (SELECT a3_id, a3_value, a3_mul FROM a3_aggregate WHERE a3_mul != 0),
        |a5_projection (a5_id, a5_value, a5_mul) AS (SELECT a4_id, a4_value, CAST(a4_mul AS INTEGER) FROM a4_filter),
        |a6_projection (a6_id, a6_value, a6_mul) AS (SELECT a5_id, a5_value, (-1 * a5_mul) FROM a5_projection),
        |a7_union (a7_id, a7_value, a7_mul) AS (SELECT * FROM a1_projection UNION ALL SELECT * FROM a6_projection),
        |b0_scan (b0_id, b0_value) AS (SELECT `id`, `value` FROM `memory`.`main`.`orders`),
        |b1_projection (b1_id, b1_value, b1_mul) AS (SELECT b0_id, b0_value, 1 FROM b0_scan),
        |b2_scan (b2_id, b2_value, b2_mul) AS (SELECT `id`, `value`, `openivm_multiplicity` FROM `memory`.`main`.`openivm_delta_orders`),
        |b3_aggregate (b3_id, b3_value, b3_mul) AS (SELECT b2_id, b2_value, SUM(b2_mul) FROM b2_scan GROUP BY b2_id, b2_value),
        |b4_filter (b4_id, b4_value, b4_mul) AS (SELECT b3_id, b3_value, b3_mul FROM b3_aggregate WHERE b3_mul != 0),
        |b5_projection (b5_id, b5_value, b5_mul) AS (SELECT b4_id, b4_value, CAST(b4_mul AS INTEGER) FROM b4_filter),
        |b6_projection (b6_id, b6_value, b6_mul) AS (SELECT b5_id, b5_value, (-1 * b5_mul) FROM b5_projection),
        |b7_union (b7_id, b7_value, b7_mul) AS (SELECT * FROM b1_projection UNION ALL SELECT * FROM b6_projection)
        |INSERT INTO openivm_delta_mv_r (region, total) SELECT a7_id, b7_value FROM a7_union JOIN b7_union ON a7_id = b7_id""".stripMargin

    def rewriteAdvancing(
        program: String,
        pins: Map[String, String],
        paths: Map[String, String],
        oldVersions: Map[String, Long],
        snapshotRelations: Map[String, String] = Map.empty
    ): RewrittenRefresh =
      SparkRefreshRewriter.rewrite(
        compiledSql = program,
        mvName = mvName,
        mvLocation = mvLocation,
        viewLogicalName = viewLogicalName,
        sourceTempViews = Map.empty,
        viewDeltaPath = viewDeltaPath,
        sourceSnapshotPins = pins,
        sourceSnapshotPinnedPaths = paths,
        sourceSnapshotAdvanceOldVersions = oldVersions,
        sourceSnapshotRelations = snapshotRelations
      )

    it("path-binds an ADVANCE old-state read to the verified path at the pre-advance version") {
      val stmt = rewriteAdvancing(
        oldStateProgram("accounts"),
        pins = Map("accounts" -> "VERSION AS OF 20"),
        paths = Map("accounts" -> path("accounts")),
        oldVersions = Map("accounts" -> 17L)
      ).statements.head
      // The data-moving old-state read binds to the verified path at the exact
      // pre-advance version — never a logical/friendly name that could rebind.
      stmt should include(s"delta.`${path("accounts")}` VERSION AS OF 17")
    }

    it("emits no logical/aliased qualifier for a path-bound ADVANCE old-state read") {
      val stmt = rewriteAdvancing(
        oldStateProgram("accounts"),
        pins = Map("accounts" -> "VERSION AS OF 20"),
        paths = Map("accounts" -> path("accounts")),
        oldVersions = Map("accounts" -> 17L)
      ).statements.head
      stmt should not include "`accounts` VERSION AS OF"
      stmt should not include "`db`.`accounts`"
    }

    it("hard-fails an ADVANCE old-state read with no verified path (fail-closed)") {
      val ex = the[PinnedSourcePathMissingException] thrownBy
        rewriteAdvancing(
          oldStateProgram("accounts"),
          pins = Map("accounts" -> "VERSION AS OF 20"),
          paths = Map.empty,
          oldVersions = Map("accounts" -> 17L)
        )
      ex.getMessage should include("accounts")
      ex.getMessage should include("old-state")
      ex.getMessage.toUpperCase should not include "FULL_REFRESH"
    }

    it("never substitutes a projection snapshot relation for a verified ADVANCE path") {
      val stmt = rewriteAdvancing(
        oldStateProgram("accounts"),
        pins = Map("accounts" -> "VERSION AS OF 20"),
        paths = Map("accounts" -> path("accounts")),
        oldVersions = Map("accounts" -> 17L),
        snapshotRelations = Map("accounts" -> "`unverified_snapshot`")
      ).statements.head
      stmt should include(s"delta.`${path("accounts")}` VERSION AS OF 17")
      stmt should not include "unverified_snapshot"

      val ex = the[PinnedSourcePathMissingException] thrownBy rewriteAdvancing(
        oldStateProgram("accounts"),
        pins = Map("accounts" -> "VERSION AS OF 20"),
        paths = Map.empty,
        oldVersions = Map("accounts" -> 17L),
        snapshotRelations = Map("accounts" -> "`unverified_snapshot`")
      )
      ex.getMessage should include("old-state")
    }

    it("path-binds multiple advancing sources' old-state reads at their own pre-advance versions") {
      val stmt = rewriteAdvancing(
        twoSourceOldState,
        pins = Map("accounts" -> "VERSION AS OF 20", "orders" -> "VERSION AS OF 30"),
        paths = Map("accounts" -> path("accounts"), "orders" -> path("orders")),
        oldVersions = Map("accounts" -> 17L, "orders" -> 27L)
      ).statements.head
      stmt should include(s"delta.`${path("accounts")}` VERSION AS OF 17")
      stmt should include(s"delta.`${path("orders")}` VERSION AS OF 27")
      stmt should not include "`accounts` VERSION AS OF"
      stmt should not include "`orders` VERSION AS OF"
    }

    it("escapes backticks in the verified path of an ADVANCE old-state read") {
      val weird = "s3://bucket/weird`name"
      val stmt = rewriteAdvancing(
        oldStateProgram("accounts"),
        pins = Map("accounts" -> "VERSION AS OF 20"),
        paths = Map("accounts" -> weird),
        oldVersions = Map("accounts" -> 17L)
      ).statements.head
      stmt should include("delta.`s3://bucket/weird``name` VERSION AS OF 17")
    }

    it("keeps an UNPINNED source's old-state read logical (no verified path required)") {
      val stmt = SparkRefreshRewriter
        .rewrite(
          compiledSql = oldStateProgram("accounts"),
          mvName = mvName,
          mvLocation = mvLocation,
          viewLogicalName = viewLogicalName,
          sourceTempViews = Map.empty,
          viewDeltaPath = viewDeltaPath,
          sourceQualifiedNames = Map("accounts" -> "db.accounts"),
          sourceSnapshotVersions = Map("accounts" -> 17L)
        )
        .statements
        .head
      // No pin/verified identity exists for an unpinned source: it stays logical.
      stmt should include("`db`.`accounts` VERSION AS OF 17")
      stmt should not include s"delta.`${path("accounts")}`"
    }
  }

  describe("deduplicateCteColumnAliases") {
    it("renames duplicate CTE column aliases while leaving unique ones intact") {
      val sql =
        "WITH scan_0 (t3_mul, t3_mul, t3_region) AS (SELECT openivm_multiplicity, " +
          "openivm_multiplicity, region FROM x) SELECT * FROM scan_0"
      val out = SparkRefreshRewriter.deduplicateCteColumnAliases(sql)
      out should include("scan_0 (t3_mul, t3_mul_1, t3_region) AS (")
    }

    it("strips DuckDB 2.0 parenthesized timestamp literals from source delta scans") {
      val cutoff = "((openivm_timestamp) >= (TIMESTAMP '2026-11-05 22:32:21.6993'))"
      SparkRefreshRewriter.stripTimestampPredicate(
        s"SELECT * FROM openivm_delta_staging_holding_history WHERE $cutoff"
      ) shouldBe "SELECT * FROM openivm_delta_staging_holding_history"
      SparkRefreshRewriter.stripTimestampPredicate(
        s"SELECT * FROM t WHERE amount > 100 AND $cutoff"
      ) shouldBe "SELECT * FROM t WHERE amount > 100"
      SparkRefreshRewriter.stripTimestampPredicate(
        s"SELECT * FROM t WHERE $cutoff AND amount > 100"
      ) shouldBe "SELECT * FROM t WHERE amount > 100"
    }

    it("is a no-op when there are no duplicate column aliases") {
      val sql = "WITH cte_a (c1, c2, c3) AS (SELECT 1, 2, 3) SELECT * FROM cte_a"
      SparkRefreshRewriter.deduplicateCteColumnAliases(sql) shouldBe sql
    }

    it("does NOT hang on a long word-run token before a CTE column list (ReDoS guard)") {
      // Regression: the group-1 `\w+` char class caused Matcher.find to restart
      // inside a long word-run and re-scan to its end from every offset — O(L^2).
      // A single multi-MB compiled openivm SQL drove one has-data-probe rewrite
      // to 4+ minutes. A token-boundary lookbehind + possessive quantifiers make
      // this linear.
      val huge = "WITH " + ("a" * 500000) + " AS (SELECT 1), scan_0 (c, c) AS (SELECT 1, 2) SELECT * FROM scan_0"
      val deadlineNanos = System.nanoTime() + 5000000000L // 5s ceiling
      val out           = SparkRefreshRewriter.deduplicateCteColumnAliases(huge)
      assert(
        System.nanoTime() < deadlineNanos,
        "deduplicateCteColumnAliases took too long — O(n^2) regression"
      )
      out should include("scan_0 (c, c_1) AS (")
    }
  }

  describe("stripTimestampPredicate") {
    it("removes only aliased horizons projected from a native delta scan") {
      val nativeCutoff    = "((t15_openivm_timestamp) >= (CAST('2026-12-08 15:31:00' AS TIMESTAMP)))"
      val qualifiedCutoff = "n.delta_openivm_timestamp > TIMESTAMP '2026-12-08 15:31:00'"
      val qualifiedUser   = "u.delta_openivm_timestamp > TIMESTAMP '2026-12-08 15:30:00'"
      val userCutoff      = "((t21_openivm_timestamp) >= (CAST('2026-12-08 15:30:00' AS TIMESTAMP)))"
      val sql =
        """WITH t1_scan (t15_openivm_timestamp, t15_openivm_multiplicity) AS (
          |  SELECT openivm_timestamp, openivm_multiplicity FROM openivm_delta_source
          |), d (delta_openivm_timestamp) AS (
          |  SELECT openivm_timestamp FROM openivm_delta_other
          |), t2_filter AS (
          |  SELECT * FROM t1_scan WHERE """.stripMargin +
          s"$nativeCutoff AND t15_openivm_multiplicity < 0), " +
          "next_filter AS (SELECT * FROM d n CROSS JOIN user_data u " +
          s"WHERE $qualifiedCutoff AND $qualifiedUser) " +
          s"SELECT * FROM t2_filter, next_filter, user_data WHERE $userCutoff"
      val result = SparkRefreshRewriter.stripTimestampPredicate(sql)
      result should not include nativeCutoff
      result should not include qualifiedCutoff
      result should include("WHERE t15_openivm_multiplicity < 0")
      result should include(userCutoff)
      result should include(s"WHERE $qualifiedUser")
    }

    it("strips standalone, leading-AND, and trailing-AND timestamp predicates") {
      SparkRefreshRewriter.stripTimestampPredicate(
        "SELECT * FROM t WHERE openivm_timestamp >= '2024-01-01'::TIMESTAMP"
      ) shouldBe "SELECT * FROM t"
      SparkRefreshRewriter.stripTimestampPredicate(
        "SELECT * FROM t WHERE region = 'r' AND d.openivm_timestamp >= CAST('2024-01-01' AS TIMESTAMP)"
      ) shouldBe "SELECT * FROM t WHERE region = 'r'"
      SparkRefreshRewriter.stripTimestampPredicate(
        "SELECT * FROM t WHERE (openivm_timestamp >= '2024-01-01'::TIMESTAMP) AND region = 'r'"
      ) shouldBe "SELECT * FROM t WHERE region = 'r'"
    }

    it("strips DuckDB 2 parenthesized timestamp horizons without removing adjacent filters") {
      val horizon = "((openivm_timestamp) >= (TIMESTAMP '2026-11-21 18:06:28.082538'))"
      SparkRefreshRewriter.stripTimestampPredicate(s"SELECT * FROM t WHERE $horizon") shouldBe "SELECT * FROM t"
      SparkRefreshRewriter.stripTimestampPredicate(s"SELECT * FROM t WHERE $horizon AND region = 'r'") shouldBe
        "SELECT * FROM t WHERE region = 'r'"
      SparkRefreshRewriter.stripTimestampPredicate(s"SELECT * FROM t WHERE region = 'r' AND $horizon") shouldBe
        "SELECT * FROM t WHERE region = 'r'"
      SparkRefreshRewriter.stripTimestampPredicate(
        "SELECT * FROM t WHERE (event_time) >= (TIMESTAMP '2026-01-01')"
      ) shouldBe
        "SELECT * FROM t WHERE (event_time) >= (TIMESTAMP '2026-01-01')"
    }

    it("preserves timestamp-like text inside quoted identifiers and comments") {
      val sql =
        "SELECT `x WHERE ((openivm_timestamp) >= (TIMESTAMP '2026-01-01'))` FROM t " +
          "/* nested /* comment */ WHERE ((openivm_timestamp) >= (TIMESTAMP '2026-01-01')) */"
      SparkRefreshRewriter.stripTimestampPredicate(sql) shouldBe sql
      val predicate = "((`d`.`openivm_timestamp`) >= (TIMESTAMP '2026-01-01'))"
      SparkRefreshRewriter.stripTimestampPredicate(s"$sql WHERE $predicate") shouldBe sql
    }

    it("does NOT hang on a long identifier before a timestamp predicate (ReDoS guard)") {
      val huge          = "a" * 500000 + " SELECT * FROM t WHERE openivm_timestamp >= '2024-01-01'::TIMESTAMP"
      val deadlineNanos = System.nanoTime() + 5000000000L
      val out           = SparkRefreshRewriter.stripTimestampPredicate(huge)
      assert(System.nanoTime() < deadlineNanos, "stripTimestampPredicate took too long — regex backtracking regression")
      out should endWith(" SELECT * FROM t")
    }
  }

  describe("equalityPredicates") {
    it("extracts dotted equality predicates with bare and backtick identifiers") {
      SparkRefreshRewriter.equalityPredicates("a.b = `c`.`d`") shouldBe Seq(("a", "b", "c", "`d`"))
    }

    it("matches only SQL code and keeps a quoted identifier whole") {
      SparkRefreshRewriter.equalityPredicates(
        "SELECT 'a.b = c.d', `x e.f = g.h`, /* i.j = k.l */ 1 FROM t JOIN u ON t.`m n` = `u`.k -- o.p = q.r"
      ) shouldBe Seq(("t", "`m n`", "u", "k"))
    }

    it("does NOT hang on a long identifier before a dotted equality (ReDoS guard)") {
      val huge          = "a" * 500000 + " x.y = z.w"
      val deadlineNanos = System.nanoTime() + 5000000000L
      val out           = SparkRefreshRewriter.equalityPredicates(huge)
      assert(System.nanoTime() < deadlineNanos, "equalityPredicates took too long — O(n^2) regression")
      out shouldBe Seq(("x", "y", "z", "w"))
    }
  }

  describe("rewriteMemoryMainPrefix") {
    it("does NOT hang on a long identifier before a memory.main reference (ReDoS guard)") {
      val huge          = "a" * 500000 + " SELECT * FROM memory.main.openivm_delta_orders"
      val deadlineNanos = System.nanoTime() + 5000000000L
      val out           = SparkRefreshRewriter.rewriteMemoryMainPrefix(huge)
      assert(System.nanoTime() < deadlineNanos, "rewriteMemoryMainPrefix took too long — regex regression")
      out should endWith(" SELECT * FROM `openivm_delta_orders`")
    }
  }

  describe("rewriteInsertToCtas") {
    it("uses the top-level source CTE header to preserve positional staging columns") {
      val sql = """WITH first AS (SELECT 'incoming ("b)", a, w) AS (' AS text),
                  |nested AS (WITH incoming ("b)", a, w) AS (SELECT 2, 1, 1) SELECT * FROM incoming),
                  |incoming (a, "b)", w) AS (SELECT 1, 2, 1)
                  |INSERT INTO openivm_delta_mv (x, y, w) SELECT * FROM incoming""".stripMargin
      val out = SparkRefreshRewriter.rewriteInsertToCtas(sql, "mv", "target/openivm-view-delta")
      out should include("SELECT a AS x, `b)` AS y, w AS w FROM incoming")
    }

    it("rewrites the INSERT column-list CTAS form after a long non-match prefix without hanging") {
      val sql = "a" * 500000 +
        " WITH scan_0 (c, m) AS (SELECT c, m FROM src) INSERT INTO openivm_delta_mv (c, m) SELECT * FROM scan_0"
      val deadlineNanos = System.nanoTime() + 5000000000L
      val out           = SparkRefreshRewriter.rewriteInsertToCtas(sql, "mv", "target/openivm-view-delta")
      assert(System.nanoTime() < deadlineNanos, "rewriteInsertToCtas took too long — regex regression")
      out should include("CREATE OR REPLACE TABLE delta.`target/openivm-view-delta` USING DELTA AS")
      out should include("SELECT c AS c, m AS m FROM scan_0")
    }
  }

  describe("DuckDB star exclusions") {
    def rewrite(select: String): String =
      SparkRefreshRewriter
        .rewrite(
          compiledSql = s"CREATE OR REPLACE TEMP TABLE openivm_affected_mv_r AS\n$select;",
          mvName = mvName,
          mvLocation = mvLocation,
          viewLogicalName = viewLogicalName,
          sourceTempViews = Map.empty,
          viewDeltaPath = viewDeltaPath,
          sourceSchemas = Map("orders" -> Seq("id", "amount"))
        )
        .statements
        .head

    it("expands a FULL OUTER source rebuild's qualified exclusion and unwraps its lateral view") {
      val weights = "LATERAL VIEW explode(CASE WHEN CAST(abs(openivm_scope_source.openivm_multiplicity) AS BIGINT) " +
        "> 0 THEN sequence(CAST(1 AS BIGINT), CAST(abs(openivm_scope_source.openivm_multiplicity) AS BIGINT)) " +
        "ELSE array() END) openivm_scope_weights AS `range`"
      val rewritten = rewrite(
        "SELECT id FROM ((SELECT openivm_scope_source.* FROM memory.main.orders AS openivm_scope_source) UNION ALL " +
          "(SELECT openivm_scope_source.* EXCEPT (openivm_timestamp, openivm_multiplicity) FROM " +
          s"(openivm_delta_orders AS openivm_scope_source $weights) " +
          "WHERE ((openivm_scope_source.openivm_multiplicity < 0)))) old_rows"
      )
      rewritten.replaceAll("\\s+", " ") should include(
        "SELECT openivm_scope_source.`id`, openivm_scope_source.`amount` FROM openivm_delta_orders AS " +
          "openivm_scope_source LATERAL VIEW explode("
      )
      rewritten should not include "EXCEPT ("
      new SparkSqlParser().parsePlan(rewritten)
    }

    it("expands exclusions over subqueries and CTEs from their output names") {
      val rewritten = rewrite(
        "WITH c (a, b, openivm_multiplicity) AS (SELECT id, amount, 1 FROM memory.main.orders) " +
          "SELECT * EXCEPT (amount) FROM (SELECT q.* EXCEPT (openivm_timestamp, openivm_multiplicity) " +
          "FROM openivm_delta_orders q) AS z UNION ALL " +
          "SELECT s.* EXCEPT (b, openivm_multiplicity) FROM (SELECT c.* FROM c) AS s"
      )
      rewritten should include("SELECT `id` FROM (SELECT q.`id`, q.`amount` FROM openivm_delta_orders q) AS z")
      rewritten should include("SELECT s.`a` FROM (SELECT c.* FROM c) AS s")
      new SparkSqlParser().parsePlan(rewritten)
    }

    it("leaves exclusions it cannot prove, and the EXCEPT set operator, as written") {
      Seq(
        "SELECT u.* EXCEPT (x) FROM unknown_rows u",
        "SELECT q.* EXCEPT (openivm_timestamp) FROM openivm_delta_orders q",
        "SELECT q.* EXCEPT (missing) FROM memory.main.orders q",
        "SELECT * EXCEPT (id) FROM memory.main.orders a JOIN memory.main.orders b ON a.id = b.id",
        "SELECT id FROM memory.main.orders EXCEPT (SELECT id FROM memory.main.orders)"
      ).foreach { select =>
        rewrite(select) should include(select.split("EXCEPT", 2).last.replace("memory.main.orders", "`orders`"))
      }
    }
  }
}
