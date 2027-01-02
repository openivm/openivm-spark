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

  /** The map of bits a slice write tests more keys than a literal list holds by (RefreshMaterializedViewCommand). */
  private def bits(column: String, values: String*): String = {
    val bytes = new Array[Byte](values.length * java.lang.Long.BYTES)
    val width = 7 * bytes.length
    values.map(hash).foreach { h =>
      val i = Math.floorMod(h, width.toLong).toInt
      bytes(i / 7) = (bytes(i / 7) | (1 << (i % 7))).toByte
    }
    val map  = org.apache.commons.codec.binary.Hex.encodeHexString(bytes, false)
    val slot = s"cast(pmod(xxhash64($column), $width) AS INT)"
    s"getbit(ascii(substring(X'$map', cast($slot DIV 7 AS INT) + 1, 1)), $slot % 7) = 1"
  }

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

  it("carries a key test, a list or a map of bits, across an inner and a left join's equality onto the other scan") {
    spark.sql("CREATE TABLE ktt_p (k STRING, owner STRING) USING DELTA")
    spark.sql("CREATE TABLE ktt_d (k STRING, day INT, v INT) USING DELTA")
    spark.sql("INSERT INTO ktt_p VALUES ('a', 'o1'), ('b', 'o2'), ('c', 'o3')")
    spark.sql(
      "INSERT INTO ktt_d SELECT CONCAT('', CHAR(97 + id % 4)), CAST(id % 5 AS INT), CAST(id AS INT) FROM range(60)"
    )
    for {
      ansi <- Seq("false", "true")
      join <- Seq("JOIN", "LEFT JOIN")
      keys <- Seq(test("k", "'a'", "'c'"), bits("k", "'a'", "'c'"))
    } MvCommandHelper.withSessionConf(spark, Map("spark.sql.ansi.enabled" -> ansi)) {
      val query = s"SELECT p.k, p.owner, d.day, d.v FROM ktt_p p $join ktt_d d ON p.k = d.k"
      val rows  = spark.sql(query).where(keys)
      // A map of bits may admit other keys as well.
      val admitted = spark.sql(s"SELECT k FROM VALUES ('a'), ('b'), ('c'), ('d') AS v(k) WHERE $keys").collect()
      withClue(s"$join $keys ansi=$ansi")(tested(rows, "ktt_d") shouldBe true)
      sameRows(rows, spark.sql(query).where(admitted.map(r => s"'${r.getString(0)}'").mkString("k IN (", ",", ")")))
    }
  }

  // A left join keeps its left row with its match. No left row matches 'bad', on which a cast to INT fails.
  Seq(
    "a cast inside its hash"  -> "xxhash64(CAST(l.k AS INT)) = xxhash64(1)",
    "an expression around it" -> "xxhash64(l.k) = xxhash64('1') OR CAST(l.k AS INT) = 0"
  ).foreach { case (shape, keys) =>
    it(s"keeps a test that could fail, by $shape, on the input it was written for") {
      spark.sql("CREATE TABLE IF NOT EXISTS ktt_l USING DELTA AS SELECT '1' AS k")
      spark.sql("CREATE TABLE IF NOT EXISTS ktt_m USING DELTA AS SELECT * FROM VALUES ('1', 7), ('bad', 8) AS m(k, v)")
      MvCommandHelper.withSessionConf(spark, bounded + ("spark.sql.ansi.enabled" -> "true")) {
        val rows = spark.sql(s"SELECT l.k, m.v FROM ktt_l l LEFT JOIN ktt_m m ON l.k = m.k WHERE $keys")
        rows.collect().map(r => (r.getString(0), r.getInt(1))).toSeq shouldBe Seq(("1", 7))
        tested(rows, "ktt_m") shouldBe false
      }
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

  it("tests both inputs of a history crossed with its snapshots by each of two key columns") {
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
