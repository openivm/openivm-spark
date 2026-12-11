package org.openivm.spark.optimizer

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.execution.columnar.InMemoryRelation
import org.scalatest.funsuite.AnyFunSuite

class SharedFullLookupInputSpec extends AnyFunSuite {
  test("shares a deterministic lookup CTE while preserving duplicate and NULL rows") {
    val spark = SparkSession
      .builder()
      .master("local[2]")
      .appName("shared-full-lookup-input")
      .config("spark.ui.enabled", "false")
      .config("spark.sql.shuffle.partitions", "2")
      .getOrCreate()
    try {
      spark.conf.set(SharedFullLookupInput.Config, "true")
      val query = """
        |WITH facts AS (SELECT * FROM VALUES (1, 10), (1, 10), (2, 20), (NULL, 30) AS f(k, value)),
        |  required AS (SELECT * FROM VALUES (1, 'a'), (2, 'b'), (NULL, 'missing') AS r(k, label)),
        |  optional AS (SELECT * FROM VALUES (1, 22), (1, 22), (NULL, NULL) AS o(k, detail)),
        |  enriched AS (
        |    SELECT f.k, f.value, r.label, o.detail
        |    FROM facts f INNER JOIN required r ON f.k <=> r.k
        |    LEFT JOIN optional o ON f.k <=> o.k
        |  )
        |SELECT * FROM enriched WHERE value >= 10
        |UNION ALL SELECT * FROM enriched WHERE detail IS NULL
        |UNION ALL SELECT * FROM enriched WHERE k IS NULL
        |""".stripMargin
      def bag(df: DataFrame) = df.collect().toSeq.groupBy(identity).map { case (row, matches) => row -> matches.size }
      val expected           = bag(spark.sql(query))
      SharedFullLookupInput(spark, spark.sql(query)) { (rows, shared) =>
        assert(shared)
        assert(rows.queryExecution.analyzed.collect { case cache: InMemoryRelation => cache }.size == 1)
        assert(bag(rows) == expected)
      }
      val nondeterministic = query.replace(
        "LEFT JOIN optional o",
        "LEFT JOIN (SELECT * FROM optional WHERE RAND() < 0.5) o"
      )
      SharedFullLookupInput(spark, spark.sql(nondeterministic)) { (_, shared) => assert(!shared) }
    } finally spark.stop()
  }
}
