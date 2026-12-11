package org.openivm.spark.commands

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions.AttributeSet
import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.apache.spark.sql.catalyst.plans.logical.SubqueryAlias
import org.apache.spark.sql.functions.{col, sum}
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

class CdfNetChangeGroupingSpec extends AnyFunSpec with Matchers {
  private def withSpark(test: SparkSession => Unit): Unit = {
    val spark = SparkSession
      .builder()
      .master("local[1]")
      .appName("CdfNetChangeGroupingSpec")
      .config("spark.ui.enabled", "false")
      .config("spark.sql.shuffle.partitions", "1")
      .getOrCreate()
    try test(spark)
    finally {
      spark.stop()
      SparkSession.clearActiveSession()
      SparkSession.clearDefaultSession()
    }
  }

  it("preserves signed zero for float and double and still cancels identical nulls") {
    withSpark { spark =>
      val rows = spark.sql("""SELECT * FROM VALUES
                             |  (CAST('-0.0' AS DOUBLE), CAST('-0.0' AS FLOAT), -1),
                             |  (CAST('0.0' AS DOUBLE), CAST('0.0' AS FLOAT), 1),
                             |  (CAST(NULL AS DOUBLE), CAST(NULL AS FLOAT), -1),
                             |  (CAST(NULL AS DOUBLE), CAST(NULL AS FLOAT), 1)
                             |AS delta(double_value, float_value, sign)""".stripMargin)
      Seq("double_value", "float_value").foreach { column =>
        val key   = CdfNetChangeGrouping.key(rows.schema(column))
        val signs = rows.groupBy(key).agg(sum(col("sign")).as("net")).collect().map(_.getLong(1))
        signs.sorted.toSeq shouldBe Seq(-1L, 0L, 1L)
      }
    }
  }

  it("traces selected outputs and row-producing keys through aggregates, windows and generators") {
    withSpark { spark =>
      spark
        .sql("""SELECT * FROM VALUES (1, 2, 3, 4, true, TIMESTAMP '2026-01-01', 5)
                  |AS rows(scope, position, amount, width, keep, clock, noise)""".stripMargin)
        .createOrReplaceTempView("source_payload")
      val query = spark.sql("""WITH counts AS (
                              |  SELECT scope, position, SUM(amount) AS total_amount,
                              |         MAX(width) AS width, MAX(clock) AS clock, MAX(noise) AS noise
                              |  FROM source_payload WHERE keep GROUP BY scope, position
                              |), ranked AS (
                              |  SELECT scope, width, clock, noise,
                              |         SUM(total_amount) OVER (PARTITION BY scope ORDER BY position) AS score
                              |  FROM counts
                              |)
                              |SELECT scope, clock, score, noise FROM ranked
                              |LATERAL VIEW EXPLODE(SEQUENCE(0, width)) generator AS slot""".stripMargin)
      val plan     = InlineCTE(alwaysInline = true)(query.queryExecution.analyzed)
      val source   = "source_payload"
      val required = AttributeSet(plan.output.filter(a => a.name == "scope" || a.name == "score"))
      val dependencies = CdfNetChangeGrouping.readColumns(
        plan,
        {
          case alias: SubqueryAlias if alias.identifier.name == source => Some(source)
          case _                                                       => None
        },
        Set(source),
        required
      )
      dependencies shouldBe Map(source -> Set("scope", "position", "amount", "width", "keep"))
    }
  }
}
