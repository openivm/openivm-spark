package org.openivm.spark.parity

import org.openivm.spark.parity.base.{CdfMode, InterceptMode, IvmParitySpecBase}

abstract class CountedDistinctWritesScenarios extends IvmParitySpecBase("counted-distinct-writes") {
  self: org.openivm.spark.parity.base.IvmParityMode =>
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.openivm.refresh.countedDistinctWrites.enabled" -> "true",
    "spark.openivm.refresh.appendOnlyProjection.enabled"  -> "true",
    "spark.openivm.queryLog.enabled"                      -> "true"
  )

  it("retains the backing counts and the cascaded output while folding writes") {
    sql("CREATE TABLE profiles (id INT, site STRING, pool INT) USING DELTA")
    sql("INSERT INTO profiles VALUES (1, 'a', 1), (2, 'b', NULL), (3, 'b', NULL), (4, 'c', 1)")
    val query  = "SELECT DISTINCT site, pool FROM profiles"
    val policy = "REFRESH POLICY INCREMENTAL STRICT"
    sql(s"CREATE MATERIALIZED VIEW projected_profiles $policy AS SELECT site, pool FROM profiles WHERE id > 0")
    sql(s"CREATE MATERIALIZED VIEW distinct_profiles $policy AS SELECT DISTINCT site, pool FROM projected_profiles")
    sql(
      s"CREATE MATERIALIZED VIEW profile_counts $policy AS " +
        "SELECT site, COUNT(*) AS n FROM distinct_profiles GROUP BY site"
    )
    for (
      mutation <- Seq(
        "INSERT INTO profiles VALUES (5, 'a', 1), (6, 'd', 1), (7, 'd', 1)",
        "DELETE FROM profiles WHERE id IN (2, 4, 6)",
        "DELETE FROM profiles WHERE id IN (3, 5, 7)"
      )
    ) {
      sql(mutation)
      refreshMv("projected_profiles")
      refreshMv("distinct_profiles")
      refreshMv("profile_counts")
      assertMvCorrect("distinct_profiles", query)
      assertMvCorrect("profile_counts", s"SELECT site, COUNT(*) AS n FROM ($query) q GROUP BY site")
    }
    val dispatched = sql("SHOW OPENIVM QUERY LOG").collect().filter(_.getAs[String]("category") == "rewritten_stmt")
    val projection = dispatched.filter(_.getAs[String]("view_name").endsWith("projected_profiles"))
    val distinct   = dispatched.filter(_.getAs[String]("view_name").endsWith("distinct_profiles"))
    projection.count(_.getAs[String]("sql_text").contains("openivm_append_")) shouldBe 1
    // The existing insert-only CDF program is already shorter than the signed program.
    val foldedRefreshes = if (modeLabel == "cdf") 2 else 3
    distinct.count(_.getAs[String]("sql_text").contains("openivm_already_present")) shouldBe foldedRefreshes
    distinct.count(_.getAs[String]("sql_text").contains("WHEN NOT MATCHED BY SOURCE")) shouldBe foldedRefreshes
  }
}
class CountedDistinctWritesSpec    extends CountedDistinctWritesScenarios with InterceptMode
class CountedDistinctWritesCdfSpec extends CountedDistinctWritesScenarios with CdfMode
