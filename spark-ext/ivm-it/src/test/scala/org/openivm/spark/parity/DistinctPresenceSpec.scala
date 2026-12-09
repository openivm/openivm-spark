package org.openivm.spark.parity

import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.MvCatalog
import org.openivm.spark.parity.base.{CdfMode, InterceptMode, IvmParitySpecBase}

abstract class DistinctPresenceScenarios extends IvmParitySpecBase("distinct-presence") {
  self: org.openivm.spark.parity.base.IvmParityMode =>

  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.openivm.refresh.distinctPresence.enabled"          -> "true",
    "spark.openivm.refresh.countedDistinctWrites.enabled"     -> "true",
    "spark.openivm.refresh.countedDistinctProjection.enabled" -> "true",
    "spark.openivm.queryLog.enabled"                          -> "true",
    "spark.openivm.profile.refresh"                           -> "true"
  )

  it("appends new distinct keys and repairs only changed keys when rows retract") {
    sql("CREATE TABLE observations (id INT, site STRING, pool INT) USING DELTA")
    sql("INSERT INTO observations VALUES (1, 'a', 1), (2, 'b', NULL), (3, 'b', NULL), (4, 'c', 1)")
    val query  = "SELECT DISTINCT UPPER(site) AS site, pool FROM observations WHERE id > 0"
    val policy = "REFRESH POLICY INCREMENTAL STRICT"
    sql(s"CREATE MATERIALIZED VIEW distinct_profiles $policy AS $query")
    sql(
      s"CREATE MATERIALIZED VIEW profile_counts $policy AS " +
        "SELECT site, COUNT(*) AS n FROM distinct_profiles GROUP BY site"
    )
    val meta = MvCatalog.lookup(spark, TableIdentifier("distinct_profiles")).get
    meta.properties.get("_ivm_distinct_presence") shouldBe Some("true")

    def refreshAndCheck(mutation: String): Unit = {
      sql(mutation)
      refreshMv("distinct_profiles")
      refreshMv("profile_counts")
      assertMvCorrect("distinct_profiles", query)
      assertMvCorrect("profile_counts", s"SELECT site, COUNT(*) AS n FROM ($query) q GROUP BY site")
    }

    refreshAndCheck("INSERT INTO observations VALUES (5, 'a', 1), (6, 'd', 1), (7, 'd', 1), (8, 'b', NULL)")
    val append = sql("SHOW OPENIVM QUERY LOG").collect().filter { row =>
      row.getAs[String]("view_name").endsWith("distinct_profiles") && row.getAs[String]("category") == "rewritten_stmt"
    }
    append.count(_.getAs[String]("stmt_kind") == "insert_into") shouldBe 1
    append.count(_.getAs[String]("stmt_kind") == "merge") shouldBe 0
    append.exists(_.getAs[String]("sql_text").contains("openivm_distinct_rows_")) shouldBe true

    refreshAndCheck("DELETE FROM observations WHERE id IN (1, 2, 4, 6)")
    sql("SELECT site FROM distinct_profiles ORDER BY site").collect().map(_.getString(0)).toSeq shouldBe Seq(
      "A",
      "B",
      "D"
    )
    refreshAndCheck("DELETE FROM observations WHERE id IN (3, 5, 7, 8)")
    sql("SELECT count(*) FROM distinct_profiles").head().getLong(0) shouldBe 0L

    val steps = sql("SHOW OPENIVM REFRESH PROFILE")
      .collect()
      .filter { row =>
        row.getAs[String]("view_name").endsWith("distinct_profiles")
      }
      .map(_.getAs[String]("step_name"))
    steps should contain("distinct_presence")
    steps should not contain "counted_distinct_writes"
    steps should not contain "counted_distinct_projection"
  }
}

class DistinctPresenceSpec    extends DistinctPresenceScenarios with InterceptMode
class DistinctPresenceCdfSpec extends DistinctPresenceScenarios with CdfMode
