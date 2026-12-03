package org.openivm.spark.parity

import org.openivm.spark.parity.base.IvmParitySpecBase

import org.apache.spark.sql.execution.exchange.ReusedExchangeExec
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.openivm.spark.common.{FeatureGate, GroupRecomputeAffectedUnion, MvCatalog, RefreshTypeCode}

/** Depth-2 cascade regression for a GROUP_RECOMPUTE upstream after openivm
  * `4471f4e929fd3b21ac55ea0c47249d4716853c98` started emitting
  * `openivm_delta_<view>` from recompute paths whenever
  * `force_view_delta_cascade=true` is set in the CompileFacts payload (which
  * openivm-spark always sets).
  */
abstract class ChainedGroupRecomputeCascadeScenarios extends IvmParitySpecBase("chained-group-recompute-cascade") {
  self: org.openivm.spark.parity.base.IvmParityMode =>

  override protected def extraSparkConf: Map[String, String] =
    super.extraSparkConf ++ Map(
      "spark.openivm.queryLog.enabled"     -> "true",
      FeatureGate.StateSyncAsyncEnabledKey -> "false"
    )

  protected def refreshChain(mvs: String*): Unit =
    mvs.foreach(m => sql(s"REFRESH MATERIALIZED VIEW $m").collect())

  protected def mvRefreshType(name: String): Int = {
    val id = spark.sessionState.sqlParser.parseTableIdentifier(name)
    MvCatalog.lookup(spark, id).getOrElse(fail(s"MV $name not found in catalog")).refreshType
  }

  protected def mvRefreshTypeName(name: String): String = {
    val id = spark.sessionState.sqlParser.parseTableIdentifier(name)
    MvCatalog.lookup(spark, id).getOrElse(fail(s"MV $name not found in catalog")).refreshTypeName
  }

  describe("GROUP_RECOMPUTE upstream → SIMPLE_PROJECTION downstream") {
    it("shares repeated affected-key scans without changing DISTINCT or null and floating keys") {
      val tables = (1 to 4).map(i => s"cgrc_scan_arm_$i")
      tables.zipWithIndex.foreach { case (table, index) =>
        sql(s"CREATE TABLE $table (k STRING, v DOUBLE) USING DELTA")
        sql(s"INSERT INTO $table VALUES (NULL, double('NaN')), ('gone', -0.0), ('new', $index)")
      }
      val variants = tables.indices.map { variant =>
        val inner = tables.zipWithIndex.map { case (table, index) =>
          val adjustment = if (variant == index) "v" else s"v + ${variant + 1}.0"
          s"SELECT k, $adjustment AS v FROM $table"
        }.mkString(" UNION ALL ")
        s"SELECT upper(k) AS k, v FROM (SELECT DISTINCT k, v FROM ($inner))"
      }
      val adaptive = spark.conf.get("spark.sql.adaptive.enabled")
      spark.conf.set("spark.sql.adaptive.enabled", "false")
      try {
        val expected = spark.sql(variants.mkString(" UNION "))
        val original = expected.queryExecution.optimizedPlan
        val shapes = original.collect {
          case u: org.apache.spark.sql.catalyst.plans.logical.Union =>
            u.children.map(c => s"${c.nodeName}:${c.stats.sizeInBytes}:${c.semanticHash()}")
        }
        val factored = GroupRecomputeAffectedUnion
          .shareScans(original, maxPartitions = 2)
          .getOrElse(fail(s"repeated scans were not selected: $shapes\n${original.treeString}"))
        val actual = StreamingDatasetAccess.ofRows(spark, factored)
        actual.queryExecution.executedPlan.collect { case _: ReusedExchangeExec => 1 }.sum should be > 0
        actual.exceptAll(expected).count() shouldBe 0L
        expected.exceptAll(actual).count() shouldBe 0L
      } finally spark.conf.set("spark.sql.adaptive.enabled", adaptive)
    }

    it("keeps the downstream incremental across a no-op recompute plus two refresh batches") {
      sql("CREATE TABLE IF NOT EXISTS cgrc_src(id INT, region STRING, amount INT) USING DELTA")
      sql(
        "INSERT INTO cgrc_src VALUES " +
          "(1,'east',10), (2,'east',10), (3,'east',20), (4,'west',30)"
      )

      val upstreamSql =
        "SELECT region, SUM(DISTINCT amount) AS total_distinct FROM cgrc_src GROUP BY region"
      val downstreamSql =
        s"SELECT region, total_distinct FROM ($upstreamSql) cgrc_expected"

      sql(s"CREATE MATERIALIZED VIEW cgrc_totals AS $upstreamSql")
      sql("CREATE MATERIALIZED VIEW cgrc_totals_proj AS SELECT region, total_distinct FROM cgrc_totals")

      mvRefreshType("cgrc_totals") shouldBe RefreshTypeCode.GroupRecompute
      refreshChain("cgrc_totals", "cgrc_totals_proj")
      mvRefreshTypeName("cgrc_totals_proj") should not equal "FULL_REFRESH"
      assertMvCorrect("cgrc_totals_proj", downstreamSql)

      // No-op recompute: old rows == new rows for the affected region.
      sql("UPDATE cgrc_src SET amount = 20 WHERE id = 3")
      refreshChain("cgrc_totals", "cgrc_totals_proj")
      assertMvCorrect("cgrc_totals_proj", downstreamSql)

      // Batch 1: INSERT a new distinct value into the existing 'east' group.
      sql("INSERT INTO cgrc_src VALUES (5,'east',40)")
      refreshChain("cgrc_totals", "cgrc_totals_proj")
      assertMvCorrect("cgrc_totals_proj", downstreamSql)

      // Batch 2: UPDATE + DELETE in the same group across the next refresh.
      sql("UPDATE cgrc_src SET amount = 25 WHERE id = 3")
      sql("DELETE FROM cgrc_src WHERE id = 5")
      refreshChain("cgrc_totals", "cgrc_totals_proj")
      assertMvCorrect("cgrc_totals_proj", downstreamSql)
    }

    it("reuses a fan-in recompute for strict target and downstream bags including a null key") {
      val tables = (1 to 3).map(i => s"cgrc_wide_src_$i")
      tables.zipWithIndex.foreach { case (table, index) =>
        sql(s"CREATE TABLE $table (region STRING, amount INT) USING DELTA")
        sql(s"INSERT INTO $table VALUES (NULL, 10), ('unaffected', $index)")
      }
      val union    = tables.map(table => s"SELECT region, amount FROM $table").mkString(" UNION ALL ")
      val expected = s"SELECT region, SUM(DISTINCT amount) AS amount FROM ($union) u GROUP BY region"
      val hash     = "0123456789abcdef0123456789abcdef"
      val props    = s"TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash')"
      sql(s"CREATE MATERIALIZED VIEW cgrc_wide $props REFRESH POLICY INCREMENTAL STRICT AS $expected")
      sql(
        s"CREATE MATERIALIZED VIEW cgrc_wide_leaf $props REFRESH POLICY INCREMENTAL STRICT AS " +
          "SELECT region, amount FROM cgrc_wide"
      )
      mvRefreshType("cgrc_wide") shouldBe RefreshTypeCode.GroupRecompute

      sql(s"DELETE FROM ${tables(0)} WHERE region IS NULL")
      sql(s"INSERT INTO ${tables(1)} VALUES (NULL, 30)")
      sql(s"INSERT INTO ${tables(2)} VALUES (NULL, 30)")
      val receipt = sql(s"REFRESH MATERIALIZED VIEW cgrc_wide EXPECT QUERY HASH '$hash' IF EXISTS").head()
      receipt.getAs[String]("outcome") shouldBe "incremental_executed"
      val refreshId = receipt.getAs[String]("refresh_id")
      val staged = sql("SHOW OPENIVM QUERY LOG").collect().count { row =>
        val text = row.getString(9)
        row.getString(0) == refreshId && text.startsWith("CREATE TABLE delta.") && text.contains("-recompute-")
      }
      staged shouldBe 2
      refreshChain("cgrc_wide_leaf")
      assertMvCorrect("cgrc_wide", expected)
      assertMvCorrect("cgrc_wide_leaf", expected)
    }
  }
}
