package org.openivm.spark.parity

import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{FeatureGate, MvCatalog, MvMetadata, RefreshTypeCode}
import org.openivm.spark.parity.base.{CdfMode, InterceptMode, IvmParityMode, IvmParitySpecBase}

/** Aggregates without GROUP BY: their one row is maintained, but WHERE, HAVING or UNION ALL above it decides whether
  * the row is output at all, which the SIMPLE_AGGREGATE program can't follow.
  */
abstract class SimpleAggregateFilterScenarios extends IvmParitySpecBase("simple-aggregate-filter") {
  self: IvmParityMode =>

  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")

  private val hash = "0123456789abcdef0123456789abcdef"

  private def create(view: String, policy: String, query: String): Unit =
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash') " +
        s"REFRESH POLICY $policy AS $query"
    )

  private def refresh(view: String): String =
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head().getAs[String]("outcome")

  private def meta(view: String): MvMetadata =
    MvCatalog.lookupReadOnly(spark, TableIdentifier(view)).getOrElse(fail(s"$view is missing"))

  private def changes(p: String) = Seq(
    s"INSERT INTO ${p}_t VALUES ('x', 5), ('c', 7)",
    s"DELETE FROM ${p}_t WHERE k IN ('a', 'x')",
    s"UPDATE ${p}_t SET v = v + 10 WHERE k = 'b'",
    s"INSERT INTO ${p}_u VALUES ('u3')",
    s"DELETE FROM ${p}_t"
  )

  private def tables(p: String): Unit = {
    sql(s"CREATE TABLE ${p}_t (k STRING, v INT) USING DELTA")
    sql(s"CREATE TABLE ${p}_u (k STRING) USING DELTA")
    sql(s"INSERT INTO ${p}_t VALUES ('a', 1), ('b', 2)")
    sql(s"INSERT INTO ${p}_u VALUES ('u1'), ('u2')")
  }

  it("refuses WHERE, HAVING and UNION ALL over an aggregate without GROUP BY, and recomputes them otherwise") {
    tables("saf")
    val queries = Seq(
      "saf_having" -> "SELECT COUNT(*) AS n FROM saf_t HAVING COUNT(*) > 2",
      "saf_where"  -> "SELECT n FROM (SELECT COUNT(*) AS n FROM saf_t) c WHERE n > 2",
      "saf_absent" -> "SELECT 'x' AS k FROM (SELECT COUNT(*) AS matches FROM saf_t WHERE k = 'x') m WHERE matches = 0",
      "saf_union"  -> "SELECT COUNT(*) AS n FROM saf_t UNION ALL SELECT COUNT(*) FROM saf_u"
    )
    queries.foreach { case (view, query) =>
      withClue(query) {
        val error = intercept[AnalysisException](create(view, "INCREMENTAL STRICT", query))
        error.getMessage should include("OPERATOR_NOT_INCREMENTALIZABLE")
        error.getMessage should include("over an aggregate without GROUP BY decides whether its one row is output")
        create(view, "AUTO", query)
        meta(view).refreshType shouldBe RefreshTypeCode.FullRefresh
        meta(view).properties.get(MvMetadata.RefreshReasonKey) shouldBe Some("whole_aggregate_operator")
        assertMvCorrect(view, query)
      }
    }
    changes("saf").foreach { change =>
      sql(change)
      queries.foreach { case (view, query) =>
        refreshMv(view)
        withClue(s"$view after $change: ")(assertMvCorrect(view, query))
      }
    }
  }

  it("keeps projections of an aggregate without GROUP BY and a default row of a UNION incremental") {
    tables("safp")
    val queries = Seq(
      "safp_case" -> "SELECT CASE WHEN COUNT(*) > 2 THEN 'many' ELSE 'few' END AS m, COUNT(*) * 2 AS twice FROM safp_t",
      "safp_default" ->
        ("WITH combined AS (SELECT k, 'data' AS src, CAST(v AS STRING) AS note FROM safp_t UNION DISTINCT " +
          "SELECT k, 'data' AS src, k AS note FROM safp_u), default_row AS (SELECT 'x' AS k, 'default' AS src, " +
          "NULL AS note FROM (SELECT COUNT(*) AS matches FROM combined WHERE k = 'x') m WHERE matches = 0) " +
          "SELECT k, src, note FROM combined UNION DISTINCT SELECT k, src, note FROM default_row")
    )
    queries.foreach { case (view, query) =>
      create(view, "INCREMENTAL STRICT", query)
      meta(view).refreshType should not be RefreshTypeCode.FullRefresh
      assertMvCorrect(view, query)
    }
    changes("safp").foreach { change =>
      sql(change)
      queries.foreach { case (view, query) =>
        withClue(s"$view after $change: ") {
          refresh(view) should not be "full_refresh_executed"
          assertMvCorrect(view, query)
        }
      }
    }
  }
}

class SimpleAggregateFilterSpec    extends SimpleAggregateFilterScenarios with InterceptMode
class SimpleAggregateFilterCdfSpec extends SimpleAggregateFilterScenarios with CdfMode
