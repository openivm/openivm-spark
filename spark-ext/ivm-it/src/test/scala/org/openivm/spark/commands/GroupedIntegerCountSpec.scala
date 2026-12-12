package org.openivm.spark.commands

import org.openivm.spark.common.RefreshProfileCatalog
import org.openivm.spark.optimizer.GroupedIntegerCount
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class GroupedIntegerCountSpec extends IvmParitySpecBase("grouped-integer-count") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map("spark.openivm.profile.refresh" -> "true")
  private val query                                          = """
    WITH base AS (
      SELECT * FROM VALUES
      ('a',NULL,0,1), ('a',NULL,0,0), ('a','x',-1,1), ('a','x',63,0),
      ('a','x',64,1), ('a','x',-64,1), ('a','x',-65,NULL),
      ('a','x',NULL,0), ('a','x',NULL,1), ('a','x',-2147483648,1),
      ('b','x',2147483647,0), (NULL,'x',NULL,NULL)
      AS s(k,t,i,p)
      UNION ALL SELECT 'dense','x', CAST(id%128 AS INT), 1 FROM range(1024)
    ), fine AS (
      SELECT k,t,i, COUNT(*) n, SUM(CASE WHEN p=1 THEN 0 ELSE 1 END) bad
      FROM base GROUP BY k,t,i
    )
    SELECT k, SUM(n) rows, COUNT(*) grains, SUM(bad) bad,
           SUM(CASE WHEN i IS NULL OR t IS NULL THEN n ELSE 0 END) nulls
    FROM fine GROUP BY k
  """
  it("packs the pinned initial snapshot and retains its schema and counts on refresh") {
    val base = query.substring(query.indexOf("SELECT"), query.indexOf("), fine AS"))
    sql(s"CREATE TABLE grain_rows USING DELTA AS $base")
    val text = "WITH fine AS (" + query.split("fine AS \\(").last.replace("FROM base", "FROM grain_rows")
    sql(s"CREATE MATERIALIZED VIEW counted_grains REFRESH POLICY FULL AS $text")
    assertMvCorrect("counted_grains", text)
    sql("INSERT INTO grain_rows VALUES ('dense', 'x', 129, 1)")
    refreshMv("counted_grains")
    assertMvCorrect("counted_grains", text)
    val markers = RefreshProfileCatalog.scanAll(spark).map(_.stepName)
    assert(markers.contains("create_grouped_integer_count"))
    assert(markers.contains("full_refresh_grouped_integer_count"))
  }

  it("counts signed integer buckets, dense masks, duplicates and null groups exactly") {
    for (text <- Seq(query, query.replace("FROM base GROUP", "FROM base WHERE FALSE GROUP"))) {
      val original = spark.sql(text)
      val updated  = GroupedIntegerCount(original)
      assert(updated ne original)
      assert(updated.schema == original.schema)
      assert(updated.exceptAll(original).take(1).isEmpty)
      assert(original.exceptAll(updated).take(1).isEmpty)
    }
  }

  it("follows the aliases of a repeated fine-grain CTE while preserving the original consumer") {
    // Both branches inline the same aggregation. One still needs the individual integers.
    val plan =
      spark.sql(query + " UNION ALL SELECT k, SUM(n), COUNT(DISTINCT i), SUM(bad), SUM(n) FROM fine GROUP BY k")
    val result = GroupedIntegerCount(plan)
    assert(result ne plan)
    assert(result.schema == plan.schema)
    assert(result.exceptAll(plan).take(1).isEmpty)
    assert(plan.exceptAll(result).take(1).isEmpty)
  }

  it("rejects observed key values, nonadditive measures and filtered counts") {
    for (
      text <- Seq(
        query.replace("i IS NULL", "i < 0"),
        query.replace("WHEN p=1 THEN 0 ELSE 1", "WHEN p=1 THEN -1 ELSE 1"),
        query.replace("COUNT(*) grains", "COUNT(*) FILTER (WHERE n>1) grains"),
        query.replace("COUNT(*) grains", "MAX(n) grains"),
        query.replace("COUNT(*) grains", "COUNT(DISTINCT i) grains")
      )
    ) {
      val original = spark.sql(text)
      assert(GroupedIntegerCount(original) eq original)
    }
  }
}
