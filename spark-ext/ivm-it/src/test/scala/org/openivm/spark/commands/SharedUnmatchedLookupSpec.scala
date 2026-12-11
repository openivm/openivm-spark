package org.openivm.spark.commands

import org.apache.spark.sql.SparkSession
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class SharedUnmatchedLookupSpec extends IvmParitySpecBase("shared-unmatched-lookup") with CdfMode {
  override protected def extraSparkConf = Map(SharedUnmatchedLookup.EnabledKey -> "true")

  it("preserves duplicate lookup rows and ordinary NULL-key equality") {
    val spark    = SparkSession.active
    val original = """
      WITH lookup AS (
        SELECT * FROM VALUES (1, 'a'), (1, 'b'), (NULL, 'missing') AS l(k, payload)
      ), edge AS (
        SELECT DISTINCT k FROM VALUES (1), (2), (2), (NULL) AS e(k)
      )
      SELECT k, payload FROM lookup
      UNION ALL
      SELECT e.k, CAST(NULL AS STRING) AS payload
      FROM edge AS e LEFT ANTI JOIN lookup AS l ON e.k = l.k
    """
    def rewrite(query: String) =
      SharedUnmatchedLookup.rewrite(spark, query, spark.sql(query).queryExecution.analyzed)
    val sql = rewrite(original).get._1
    assert(sql.contains("FULL OUTER JOIN"))
    val expected = spark.sql(original)
    val actual   = spark.sql(sql)
    assert(expected.exceptAll(actual).take(1).isEmpty)
    assert(actual.exceptAll(expected).take(1).isEmpty)
    assert(rewrite(original.replace("SELECT DISTINCT k", "SELECT k")).isEmpty)
    assert(rewrite(original.replace("e.k = l.k", "e.k <=> l.k")).isEmpty)
    val changedLookup = original.replace("lookup AS l ON", "(SELECT -k AS k, payload FROM lookup) AS l ON")
    assert(rewrite(changedLookup).isEmpty)
  }
}
