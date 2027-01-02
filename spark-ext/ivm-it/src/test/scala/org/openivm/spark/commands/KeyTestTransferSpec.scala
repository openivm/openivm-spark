package org.openivm.spark.commands

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.catalyst.expressions.XxHash64
import org.apache.spark.sql.catalyst.plans.logical.{Filter, Join, LogicalPlan}
import org.apache.spark.sql.execution.datasources.LogicalRelation
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A slice write tests each key column by its hash. Bounded write planning propagates no constraints, yet a test of one
  * column reaches every input a join equates that column with, as the SLA verdict's snapshot and table keys must reach
  * its history scans (#810), and never an input whose rows it would wrongly remove.
  */
class KeyTestTransferSpec extends IvmParitySpecBase("key-test-transfer") with CdfMode {
  private val bounded = Map("spark.sql.constraintPropagation.enabled" -> "false")

  private def hash(value: String): Long = spark.sql(s"SELECT xxhash64($value)").head().getLong(0)

  private def test(column: String, values: String*): String =
    s"xxhash64($column) IN (${values.map(hash).mkString(",")})"

  private def scans(plan: LogicalPlan, table: String): Boolean = plan.exists {
    case r: LogicalRelation => r.catalogTable.exists(_.identifier.table == table)
    case _                  => false
  }

  /** Whether the optimized plan of `rows` tests a column of `table` by its hash below every join. */
  private def tested(rows: DataFrame, table: String): Boolean =
    MvCommandHelper.withSessionConf(spark, bounded)(rows.queryExecution.optimizedPlan).exists {
      case f: Filter =>
        f.condition.exists(_.isInstanceOf[XxHash64]) && scans(f.child, table) && !f.child.exists(_.isInstanceOf[Join])
      case _ => false
    }

  private def sameRows(actual: DataFrame, expected: DataFrame): Unit = MvCommandHelper.withSessionConf(spark, bounded) {
    actual.exceptAll(expected).count() shouldBe 0
    expected.exceptAll(actual).count() shouldBe 0
  }

  it("carries a key test across an inner and a left join's equality onto the other input's scan") {
    spark.sql("CREATE TABLE ktt_p (k STRING, owner STRING) USING DELTA")
    spark.sql("CREATE TABLE ktt_d (k STRING, day INT, v INT) USING DELTA")
    spark.sql("INSERT INTO ktt_p VALUES ('a', 'o1'), ('b', 'o2'), ('c', 'o3')")
    spark.sql(
      "INSERT INTO ktt_d SELECT CONCAT('', CHAR(97 + id % 4)), CAST(id % 5 AS INT), CAST(id AS INT) FROM range(60)"
    )
    Seq("JOIN", "LEFT JOIN").foreach { join =>
      val query = s"SELECT p.k, p.owner, d.day, d.v FROM ktt_p p $join ktt_d d ON p.k = d.k"
      val rows  = spark.sql(query).where(test("k", "'a'", "'c'"))
      withClue(join)(tested(rows, "ktt_d") shouldBe true)
      sameRows(rows, spark.sql(query).where("k IN ('a', 'c')"))
    }
  }

  it("never carries a test onto the rows an outer join keeps, nor across keys that equal in other bytes") {
    spark.sql("CREATE TABLE ktt_o (k STRING, owner STRING) USING DELTA")
    spark.sql("CREATE TABLE ktt_r (k STRING, v INT) USING DELTA")
    spark.sql("INSERT INTO ktt_o VALUES ('a', 'o1'), ('b', 'o2')")
    spark.sql("INSERT INTO ktt_r VALUES ('a', 1), ('z', 2)")
    // The test of the optional side admits NULL: every left row without a match stays.
    val outer = "SELECT o.k AS left_k, o.owner, r.k AS right_k, r.v FROM ktt_o o LEFT JOIN ktt_r r ON o.k = r.k"
    val kept  = spark.sql(outer).where(s"xxhash64(right_k) IN (${hash("'a'")}, ${hash("CAST(NULL AS STRING)")})")
    tested(kept, "ktt_o") shouldBe false
    sameRows(kept, spark.sql(outer).where("right_k = 'a' OR right_k IS NULL"))

    spark.sql("CREATE TABLE ktt_x (x DOUBLE, owner STRING) USING DELTA")
    spark.sql("CREATE TABLE ktt_y (x DOUBLE, v INT) USING DELTA")
    spark.sql("INSERT INTO ktt_x VALUES (0.0, 'o1'), (1.5, 'o2')")
    spark.sql("INSERT INTO ktt_y VALUES (-0.0, 1), (1.5, 2)")
    val floats = spark.sql("SELECT a.x, a.owner, b.v FROM ktt_x a JOIN ktt_y b ON a.x = b.x").where(test("x", "0.0D"))
    tested(floats, "ktt_y") shouldBe false
    sameRows(floats, spark.sql("SELECT a.x, a.owner, b.v FROM ktt_x a JOIN ktt_y b ON a.x = b.x WHERE a.x = 0.0D"))
  }

  it("tests each snapshot's history by both key columns, as the SLA verdict crosses its history with its snapshots") {
    spark.sql("CREATE TABLE ktt_policy (table_id STRING, owner STRING) USING DELTA")
    spark.sql("CREATE TABLE ktt_daily (table_id STRING, date_key INT, files INT) USING DELTA")
    spark.sql("INSERT INTO ktt_policy SELECT CONCAT('t', id), CONCAT('o', id) FROM range(8)")
    spark.sql("INSERT INTO ktt_daily SELECT CONCAT('t', id % 8), CAST(id % 13 AS INT), CAST(id AS INT) FROM range(400)")
    val query =
      """WITH bounds AS (
        |  SELECT date_key AS snapshot_key, MAX(files) AS observed FROM ktt_daily GROUP BY date_key
        |), table_snapshot_days AS (
        |  SELECT b.snapshot_key, d.table_id, COUNT(*) AS days, SUM(d.files) AS files
        |  FROM ktt_daily d CROSS JOIN bounds b
        |  WHERE d.date_key <= b.snapshot_key AND d.files <= b.observed
        |  GROUP BY b.snapshot_key, d.table_id
        |)
        |SELECT p.table_id, p.owner, b.snapshot_key, s.days, s.files
        |FROM ktt_policy p
        |JOIN table_snapshot_days s ON p.table_id = s.table_id
        |JOIN bounds b ON s.snapshot_key = b.snapshot_key""".stripMargin
    val rows = spark.sql(query).where(s"(${test("table_id", "'t3'", "'t5'")}) AND (${test("snapshot_key", "12")})")
    tested(rows, "ktt_daily") shouldBe true
    val plan = MvCommandHelper.withSessionConf(spark, bounded)(rows.queryExecution.optimizedPlan)
    // Both sides of the history's cross join with its snapshots read only the tested keys.
    plan.collect { case j: Join if j.condition.forall(!_.exists(_.isInstanceOf[XxHash64])) => j }.forall { j =>
      j.children.forall(_.exists {
        case f: Filter => f.condition.exists(_.isInstanceOf[XxHash64])
        case _         => false
      })
    } shouldBe true
    sameRows(rows, spark.sql(query).where("table_id IN ('t3', 't5') AND snapshot_key = 12"))
  }
}
