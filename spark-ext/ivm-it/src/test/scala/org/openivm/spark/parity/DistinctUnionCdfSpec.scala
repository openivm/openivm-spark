package org.openivm.spark.parity

import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.CdfMode

/** CDF-mode entry point for [[DistinctUnionScenarios]]. */
class DistinctUnionCdfSpec extends DistinctUnionScenarios with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.QueryLogEnabledKey                            -> "true",
    "spark.openivm.refresh.countedDistinctProjection.enabled" -> "false"
  )

  for (
    (suffix, policy, value, key) <- Seq(
      ("auto", "", "amt", "d"),
      ("strict", "REFRESH POLICY INCREMENTAL STRICT", "CAST(amt AS DOUBLE)", "d"),
      ("control", "REFRESH POLICY INCREMENTAL STRICT", "CAST(amt AS DOUBLE)", "x")
    )
  ) {
    it(s"cascades a counted UNION ALL DISTINCT with key $key ($suffix)") {
      val view  = s"du_alias_$suffix"
      val left  = s"${view}_left"
      val right = s"${view}_right"
      val child = s"${view}_child"
      sql(s"CREATE TABLE $left (id INT, amt INT) USING DELTA")
      sql(s"CREATE TABLE $right (id INT, w INT) USING DELTA")
      sql(s"INSERT INTO $left VALUES (1,10),(2,20),(3,NULL)")
      sql(s"INSERT INTO $right VALUES (1,10),(2,30)")
      val union = s"(SELECT amt FROM $left UNION ALL SELECT w AS amt FROM $right) u"
      val body  = s"SELECT DISTINCT $value AS $key FROM $union"
      sql(s"CREATE MATERIALIZED VIEW $view $policy AS $body")
      sql(s"CREATE MATERIALIZED VIEW $child $policy AS SELECT * FROM $view")

      def check(): Unit = {
        refreshMv(view)
        assertMvCorrect(view, body)
        val counts = sql(s"SELECT $value, COUNT(*) FROM $union GROUP BY $value")
        val stored = spark.read.format("delta").load(mvDataLocation(view)).select(key, "openivm_distinct_count")
        assert(stored.exceptAll(counts).isEmpty && counts.exceptAll(stored).isEmpty)
        refreshMv(child)
        assertMvCorrect(child, body)
      }
      sql(s"INSERT INTO $left VALUES (4,1),(5,NULL),(6,20)")
      sql(s"UPDATE $right SET w=11 WHERE id=1")
      check()
      sql(s"DELETE FROM $left WHERE id IN (1,2,3,5)")
      check()
      val writes = sql("SHOW OPENIVM QUERY LOG").collect().filter { row =>
        row.getAs[String]("view_name").endsWith(view) && row.getAs[String]("category") == "rewritten_stmt"
      }
      writes.exists(r =>
        r.getAs[String]("stmt_kind") == "insert_into" &&
          r.getAs[String]("sql_text").contains("openivm_distinct_count")
      ) shouldBe true
    }
  }
}
