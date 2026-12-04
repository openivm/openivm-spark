package org.openivm.spark.commands

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions.Literal
import org.apache.spark.sql.catalyst.plans.logical.{Filter, Window}
import org.apache.spark.sql.types.DateType
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

import java.time.LocalDate

class WindowSourceDatePruneSpec extends AnyFunSpec with Matchers {
  it("pushes the affected date beneath a composite rank and preserves the winners") {
    val spark = SparkSession
      .builder()
      .master("local[1]")
      .appName("WindowSourceDatePruneSpec")
      .config("spark.ui.enabled", "false")
      .config("spark.sql.shuffle.partitions", "1")
      .getOrCreate()
    try {
      val query = """WITH candidates AS (
                    |  SELECT DATE_ADD(DATE '2020-01-01', CAST(id % 3 AS INT)) AS report_date,
                    |         id % 2 AS entity_key, id AS observation
                    |  FROM range(18)
                    |), ranked AS (
                    |  SELECT *, ROW_NUMBER() OVER (
                    |    PARTITION BY report_date, entity_key ORDER BY observation DESC
                    |  ) AS rn FROM candidates
                    |)
                    |SELECT report_date, entity_key, observation, label
                    |FROM ranked LEFT JOIN VALUES (0L, 'zero'), (1L, 'one') AS labels(k, label)
                    |  ON ranked.entity_key = labels.k
                    |WHERE rn = 1""".stripMargin
      val scoped      = spark.sql(s"SELECT * FROM ($query) snapshot WHERE report_date IN (DATE '2020-01-02')")
      val window      = scoped.queryExecution.optimizedPlan.collectFirst { case w: Window => w }.get
      val affectedDay = LocalDate.parse("2020-01-02").toEpochDay.toInt
      window.child.exists {
        case Filter(condition, _) =>
          condition.exists {
            case Literal(value: Int, DateType) => value == affectedDay
            case _                             => false
          }
        case _ => false
      } shouldBe true
      scoped.collect().toSeq should contain theSameElementsAs spark
        .sql(query)
        .collect()
        .filter { row =>
          row.getDate(0).toString == "2020-01-02"
        }
        .toSeq
    } finally {
      spark.stop()
      SparkSession.clearActiveSession()
      SparkSession.clearDefaultSession()
    }
  }
}
