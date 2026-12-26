package org.openivm.spark.parity

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions.col
import org.openivm.spark.commands.MaterializedViewLifecycle
import org.openivm.spark.common.{FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, InterceptMode, IvmParityMode, IvmParitySpecBase}

/** A view stores the value Spark computes for a DECIMAL sum or difference of aggregates (#375). Spark rounds each step
  * of it: SUM(a) + SUM(b) over DECIMAL(38,18) is DECIMAL(38,17), and adding SUM(c) rounds again to DECIMAL(38,16). A
  * refresh derived such a column from the stored and changed sums, added all of them exactly and rounded once, so a
  * nested sum, or one inside a product, differed in its last digit, and an AVG inside one was derived in DOUBLE. Each
  * AUTO and INCREMENTAL STRICT view stores Spark's type and rows at CREATE and after every refresh, which stays
  * incremental. So does a difference of sums the native compiler types apart from Spark (#388) in a CTE, or in an
  * aggregate under a join or a union (#489).
  */
abstract class DecimalAggregateArithmeticScenarios(name: String) extends IvmParitySpecBase(name) {
  self: IvmParityMode =>

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    FeatureGate.StatePathKey             -> s"$warehouseDir/state"
  )

  private val hash = "0123456789abcdef0123456789abcdef"

  private def row(id: Int, g: String, a: String, b: String, c: String, d: String, e: String, f: String): String = {
    val wide   = Seq(a, b, c, d).map(v => s"CAST('$v' AS DECIMAL(38,18))")
    val narrow = Seq(e, f).map(v => s"CAST('$v' AS DECIMAL(20,10))")
    s"($id, '$g', ${(wide ++ narrow).mkString(", ")})"
  }

  // After the INSERT, group x's SUM(a) + SUM(b) ends in 45 at its 17th and 18th digits, so Spark rounds it up before
  // adding SUM(c), and the whole table's ends in 145. After the UPDATE it ends in 225, which Spark rounds to 23 before
  // doubling. The new group z ends in 45 too. d has 19 significant digits, which an average in DOUBLE loses.
  private val initial = Seq(
    row(
      1,
      "x",
      "0.000000000000000020",
      "0.000000000000000020",
      "0",
      "1.234567890123456789",
      "0.0000000004",
      "0.0000000004"
    ),
    row(2, "y", "0.000000000000000100", "0", "0", "9.876543210987654321", "1.2345678901", "0.0000000009")
  )

  // An INSERT, an UPDATE, a DELETE of the inserted row, an UPDATE of another group and an INSERT of a new group.
  private val rounds = Seq(
    "INSERT INTO SRC VALUES " +
      row(3, "x", "0.000000000000000005", "0", "0", "0.111111111111111111", "0.0000000001", "0"),
    "UPDATE SRC SET b = CAST('0.000000000000000200' AS DECIMAL(38,18)) WHERE id = 1",
    "DELETE FROM SRC WHERE id = 3",
    "UPDATE SRC SET c = CAST('0.000000000000000005' AS DECIMAL(38,18)), f = f + CAST('0.0000000005' AS DECIMAL(20,10)) " +
      "WHERE id = 2",
    "INSERT INTO SRC VALUES " +
      row(4, "z", "3.000000000000000045", "0", "0.000000000000000001", "2.5", "0.5", "0.5")
  )

  private def sameRows(actual: DataFrame, expected: DataFrame): Unit = {
    actual.exceptAll(expected).count() shouldBe 0L
    expected.exceptAll(actual).count() shouldBe 0L
  }

  /** Each view's query over SRC, under AUTO and, when `strict`, INCREMENTAL STRICT, keeps its refresh type, stores
    * the types Spark gives the query and returns its rows at CREATE and after each round.
    *
    * @param views code, query and refresh type of each view, and whether it also has an INCREMENTAL STRICT twin
    */
  private def check(tag: String, ansi: Boolean, views: Seq[(String, String, String, Boolean)]): Unit = {
    spark.conf.set("spark.sql.ansi.enabled", ansi.toString)
    val src = s"daa_${tag}_src"
    sql(
      s"CREATE TABLE $src (id INT, g STRING, a DECIMAL(38,18), b DECIMAL(38,18), c DECIMAL(38,18), d DECIMAL(38,18), " +
        "e DECIMAL(20,10), f DECIMAL(20,10)) USING DELTA"
    )
    sql(s"INSERT INTO $src VALUES ${initial.mkString(", ")}")
    val created = for {
      (code, select, refreshType, strict) <- views
      (policy, suffix) <- Seq("AUTO" -> "a") ++ (if (strict) Seq("INCREMENTAL STRICT" -> "s") else Nil)
    } yield {
      val mv    = s"daa_${tag}_${code}_$suffix"
      val query = select.replace("SRC", src)
      sql(
        s"CREATE MATERIALIZED VIEW $mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
          s"REFRESH POLICY $policy AS $query"
      )
      (mv, query, refreshType)
    }
    def exact(mv: String, query: String, refreshType: String): Unit = {
      MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(mv)).get.refreshTypeName shouldBe
        refreshType
      val expected = spark.sql(query)
      val stored =
        spark.read.format("delta").load(mvDataLocation(mv)).select(expected.columns.toSeq.map(c => col(s"`$c`")): _*)
      stored.schema.map(_.dataType) shouldBe expected.schema.map(_.dataType)
      spark.table(mv).schema.map(_.dataType) shouldBe expected.schema.map(_.dataType)
      sameRows(spark.table(mv), expected)
    }
    created.foreach { case (mv, query, refreshType) => withClue(s"$mv at CREATE: ")(exact(mv, query, refreshType)) }
    rounds.zipWithIndex.foreach { case (statement, round) =>
      sql(statement.replace("SRC", src))
      created.foreach { case (mv, query, refreshType) =>
        withClue(s"$mv round ${round + 1}: ") {
          val result = sql(s"REFRESH MATERIALIZED VIEW $mv EXPECT QUERY HASH '$hash' IF EXISTS").head()
          result.getAs[String]("outcome") should not be "full_refresh_executed"
          exact(mv, query, refreshType)
        }
      }
    }
  }

  private val grouped = "AGGREGATE_GROUP"

  it("keeps nested sums and differences of DECIMAL aggregates, and one inside a product, at Spark's rounding") {
    check(
      "ng",
      ansi = true,
      Seq(
        ("s3", "SELECT g, COUNT(*) AS n, SUM(a) + SUM(b) + SUM(c) AS s FROM SRC GROUP BY g", grouped, true),
        ("d3", "SELECT g, SUM(a) - SUM(b) - SUM(c) AS s, SUM(a) + SUM(b) AS t FROM SRC GROUP BY g", grouped, false),
        ("m2", "SELECT g, (SUM(a) + SUM(b)) * 2 AS m FROM SRC GROUP BY g", grouped, true),
        ("k1", "SELECT g, SUM(d) + 1 AS k, 1 - SUM(a) AS j FROM SRC GROUP BY g", grouped, false)
      )
    )
  }

  it("keeps an average inside a sum, narrower sums, the whole table's sums and a HAVING sum at Spark's rounding") {
    check(
      "av",
      ansi = false,
      Seq(
        ("v1", "SELECT g, SUM(a) + AVG(d) AS v FROM SRC GROUP BY g", grouped, true),
        ("w1", "SELECT g, SUM(e) + SUM(f) AS w, SUM(e) - SUM(f) AS u FROM SRC GROUP BY g", grouped, false),
        (
          "t1",
          "SELECT COUNT(*) AS n, SUM(a) + SUM(b) + SUM(c) AS s, (SUM(a) + SUM(b)) * 2 AS m, SUM(a) + AVG(d) AS v, " +
            "SUM(e) - SUM(f) AS w FROM SRC",
          "SIMPLE_AGGREGATE",
          true
        ),
        (
          "h1",
          "SELECT g, SUM(a) + SUM(b) + SUM(c) AS s FROM SRC GROUP BY g HAVING SUM(a) + SUM(b) + SUM(c) > 0",
          "AGGREGATE_HAVING",
          false
        )
      )
    )
  }

  it("keeps a difference of DECIMAL sums at Spark's type in a CTE, and under a join or a union") {
    spark.conf.set("spark.sql.ansi.enabled", "false")
    val src = "daa_ct_src"
    sql(s"CREATE TABLE $src (id INT, g STRING, e DECIMAL(20,10), p DECIMAL(18,8)) USING DELTA")
    sql(
      s"INSERT INTO $src VALUES (1, 'x', 0.0000000004, 0.00000004), (2, 'y', 1.2345678901, 1.23456789), " +
        "(3, 'z', 0.0000000004, 0.00000000)"
    )
    // Spark types SUM(e) - SUM(p) DECIMAL(31,10); the native compiler's common type DECIMAL(38,9) drops a digit.
    val u = "SUM(e) - SUM(p)"
    val h = s"h AS (SELECT g, $u AS u FROM $src GROUP BY g)"
    val views = Seq(
      ("c1", s"WITH $h SELECT g, u FROM h", grouped, true),
      ("c2", s"WITH $h, i AS (SELECT * FROM h) SELECT g, u FROM i", grouped, false),
      (
        "c3",
        s"WITH h AS (SELECT g, $u AS u, COUNT(*) AS n FROM $src GROUP BY g HAVING COUNT(*) >= 1) SELECT g, u, n FROM h",
        "AGGREGATE_HAVING",
        false
      ),
      ("j1", s"WITH $h SELECT h1.g, h1.u, h2.u AS t FROM h h1 JOIN h h2 ON h1.g = h2.g", "GROUP_RECOMPUTE", true),
      (
        "j2",
        s"SELECT x.g, x.u, y.n FROM (SELECT g, $u AS u FROM $src GROUP BY g HAVING $u > 0) x " +
          s"JOIN (SELECT g, COUNT(*) AS n FROM $src GROUP BY g) y ON x.g = y.g",
        "GROUP_RECOMPUTE",
        false
      ),
      ("u1", s"WITH $h SELECT g, u FROM h UNION ALL SELECT 'all' AS g, $u AS u FROM $src", "GROUP_RECOMPUTE", false),
      // A HAVING that repeats such a sum keeps the native arithmetic and recomputes, as without the CTE (#411).
      (
        "r1",
        s"WITH h AS (SELECT g, $u AS u FROM $src GROUP BY g HAVING $u > 0) SELECT g, u FROM h",
        "FULL_REFRESH",
        false
      )
    )
    def create(mv: String, policy: String, query: String): Unit =
      sql(
        s"CREATE MATERIALIZED VIEW $mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
          s"REFRESH POLICY $policy AS $query"
      )
    val created = views.flatMap { case (code, query, refreshType, strict) =>
      create(s"daa_ct_${code}_a", "AUTO", query)
      if (strict) create(s"daa_ct_${code}_s", "INCREMENTAL STRICT", query)
      (Seq(s"daa_ct_${code}_a") ++ (if (strict) Seq(s"daa_ct_${code}_s") else Nil)).map(mv => (mv, query, refreshType))
    }
    def exact(mv: String, query: String, refreshType: String): Unit = {
      MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(mv)).get.refreshTypeName shouldBe
        refreshType
      val expected = spark.sql(query)
      val stored =
        spark.read.format("delta").load(mvDataLocation(mv)).select(expected.columns.toSeq.map(c => col(s"`$c`")): _*)
      stored.schema.map(_.dataType) shouldBe expected.schema.map(_.dataType)
      sameRows(spark.table(mv), expected)
    }
    created.foreach { case (mv, query, refreshType) => withClue(s"$mv at CREATE: ")(exact(mv, query, refreshType)) }
    Seq(
      s"INSERT INTO $src VALUES (4, 'x', 0.0000000001, 0.00000001)",
      s"UPDATE $src SET e = e + 0.0000000001, p = p + 0.00000001 WHERE id = 2",
      s"DELETE FROM $src WHERE id = 4",
      s"INSERT INTO $src VALUES (5, 'w', 3.0000000005, 0.00000001)"
    ).zipWithIndex.foreach { case (statement, round) =>
      sql(statement)
      created.foreach { case (mv, query, refreshType) =>
        withClue(s"$mv round ${round + 1}: ") {
          val result = sql(s"REFRESH MATERIALIZED VIEW $mv EXPECT QUERY HASH '$hash' IF EXISTS").head()
          if (refreshType != "FULL_REFRESH") result.getAs[String]("outcome") should not be "full_refresh_executed"
          exact(mv, query, refreshType)
        }
      }
    }
    val refused = intercept[org.apache.spark.sql.AnalysisException](
      create("daa_ct_r1_s", "INCREMENTAL STRICT", views.last._2)
    )
    refused.getMessage should include("decimal_having_rounded")
  }
}

class DecimalAggregateArithmeticSpec
    extends DecimalAggregateArithmeticScenarios("decimal-aggregate-sum")
    with InterceptMode

class DecimalAggregateArithmeticCdfSpec
    extends DecimalAggregateArithmeticScenarios("decimal-aggregate-sum")
    with CdfMode
