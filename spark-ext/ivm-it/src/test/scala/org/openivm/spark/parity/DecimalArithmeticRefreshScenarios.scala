package org.openivm.spark.parity

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions.col
import org.openivm.spark.commands.MaterializedViewLifecycle
import org.openivm.spark.common.{FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, InterceptMode, IvmParityMode, IvmParitySpecBase}

/** A view stores the type and digits Spark computes for a DECIMAL product or quotient (#353). The native compiler
  * widened one operand of a product to the other's width, so `x * -1` over DECIMAL(38,18) was stored as DECIMAL(38,6)
  * where Spark's is DECIMAL(38,16), and divided DECIMALs as DOUBLEs. Spark 3.5 compares that stored DECIMAL(38,6) with
  * a refresh's DECIMAL(38,16) at the latter, so each row a refresh deleted or updated stayed. Each AUTO and INCREMENTAL
  * STRICT view stores Spark's type and rows at CREATE and after every refresh, which stays incremental.
  */
abstract class DecimalArithmeticRefreshScenarios(name: String) extends IvmParitySpecBase(name) {
  self: IvmParityMode =>

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    FeatureGate.StatePathKey             -> s"$warehouseDir/state"
  )

  private val hash = "0123456789abcdef0123456789abcdef"

  private def row(id: Int, g: String, n: Int, j: Long, x: String, y: String, z: String): String =
    s"($id, '$g', $n, $j, CAST('$x' AS DECIMAL(38,18)), CAST('$y' AS DECIMAL(28,10)), CAST('$z' AS DECIMAL(18,2)))"

  // Values with 18 fraction digits and past 1e18, and divisors that are never zero.
  private val initial = Seq(
    row(
      1,
      "a",
      3,
      7L,
      "-1234567890123456789.123456789012345678",
      "123456789012345678.1234567891",
      "1234567890123456.78"
    ),
    row(2, "a", -2, -3L, "0.123456789012345678", "0.1234567891", "0.01"),
    row(3, "b", 5, 11L, "6000000000000000000.000000000000000001", "-98765432109876543.9876543219", "-0.99"),
    row(4, "b", 1, 2L, "2.5", "2.5", "2.50")
  )

  // An INSERT, a DELETE of the row with 18 fraction digits, an UPDATE, and a DELETE of the inserted row.
  private val rounds = Seq(
    "INSERT INTO SRC VALUES " + row(5, "c", 4, 5L, "2.718281828459045235", "3.1415926535", "2.71"),
    "DELETE FROM SRC WHERE id = 1",
    "UPDATE SRC SET x = CAST('0.987654321098765432' AS DECIMAL(38,18)), y = CAST('9.8765432109' AS DECIMAL(28,10)), " +
      "z = CAST('0.33' AS DECIMAL(18,2)) WHERE id = 2",
    "DELETE FROM SRC WHERE id = 5"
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
    val src = s"dar_${tag}_src"
    sql(
      s"CREATE TABLE $src (id INT, g STRING, n INT, j BIGINT, x DECIMAL(38,18), y DECIMAL(28,10), z DECIMAL(18,2)) " +
        "USING DELTA"
    )
    sql(s"INSERT INTO $src VALUES ${initial.mkString(", ")}")
    val created = for {
      (code, select, refreshType, strict) <- views
      (policy, suffix) <- Seq("AUTO" -> "a") ++ (if (strict) Seq("INCREMENTAL STRICT" -> "s") else Nil)
    } yield {
      val mv    = s"dar_${tag}_${code}_$suffix"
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

  private val projection = "SIMPLE_PROJECTION"

  it("stores products of a wide DECIMAL and a constant at Spark's type and digits") {
    check(
      "pc",
      ansi = true,
      Seq(
        ("m1", "SELECT id, x * -1 AS m FROM SRC", projection, true),
        ("m2", "SELECT id, x * -2 AS m FROM SRC", projection, false),
        ("m3", "SELECT id, -1 * x AS m FROM SRC", projection, false),
        ("m4", "SELECT id, x * 3 AS m FROM SRC", projection, false),
        ("m5", "SELECT id, x * 100000 AS m FROM SRC", projection, false),
        ("m6", "SELECT id, x * -1.0 AS m, x * 1.1 AS p FROM SRC", projection, false),
        ("m7", "SELECT id, x * CAST(-1 AS INT) AS m FROM SRC", projection, false),
        ("m8", "SELECT id, y * -1 AS m FROM SRC", projection, true)
      )
    )
  }

  it("stores products and quotients of DECIMAL and integer columns at Spark's type and digits") {
    check(
      "cc",
      ansi = false,
      Seq(
        ("c1", "SELECT id, n * x AS m FROM SRC", projection, true),
        ("c2", "SELECT id, x / y AS m FROM SRC", projection, true),
        ("c3", "SELECT id, y / z AS m, x / j AS q FROM SRC", projection, false)
      )
    )
  }

  it("stores quotients of a DECIMAL and a constant as Spark's DECIMAL") {
    check(
      "qc",
      ansi = true,
      Seq(
        ("q1", "SELECT id, x / -1 AS m, x / 2 AS q FROM SRC", projection, true),
        ("q2", "SELECT id, z / -1 AS m, z / 4 AS q FROM SRC", projection, false),
        ("q3", "SELECT id, (z * 3) / 2 AS m, round(z / 3, 2) AS r FROM SRC", projection, false)
      )
    )
  }

  it("filters on a DECIMAL product as Spark does") {
    check(
      "fw",
      ansi = false,
      Seq(
        (
          "w1",
          "SELECT id, x FROM SRC WHERE x * -1 > 1234567890123456789.1234569 OR x * -1 < -1",
          projection,
          true
        )
      )
    )
  }

  it("keeps MIN and MAX of a product, MIN and SUM of a quotient and a product key per group at Spark's type") {
    check(
      "ag",
      ansi = true,
      Seq(
        ("a1", "SELECT g, MIN(x * -1) AS mn, MAX(x * -1) AS mx FROM SRC GROUP BY g", "AGGREGATE_GROUP", true),
        ("a2", "SELECT g, MIN(z / 3) AS mn, SUM(z / 2) AS s FROM SRC GROUP BY g", "AGGREGATE_GROUP", false),
        ("a3", "SELECT s.x * -1 AS k, COUNT(*) AS c FROM SRC s GROUP BY X*-1", "AGGREGATE_GROUP", false),
        ("a4", "SELECT z / 4 AS q, COUNT(*) AS c FROM SRC GROUP BY Z / 4", "AGGREGATE_GROUP", false)
      )
    )
  }

  it("keeps products and quotients of aggregates, an average among them, at Spark's type and digits") {
    check(
      "pa",
      ansi = false,
      Seq(
        ("p1", "SELECT g, SUM(x) * -1 AS m, SUM(x) * 100 AS h FROM SRC GROUP BY g", "AGGREGATE_GROUP", true),
        (
          "p2",
          "SELECT g, SUM(z) / SUM(y) AS r, ROUND(SUM(z) / NULLIF(SUM(y), 0) * 100, 2) AS pct FROM SRC GROUP BY g",
          "AGGREGATE_GROUP",
          true
        ),
        ("p3", "SELECT g, AVG(z) * 100 AS pct, MAX(x) * -1 AS mx FROM SRC GROUP BY g", "AGGREGATE_GROUP", false),
        ("p4", "SELECT SUM(z) / SUM(y) AS r, SUM(n * x) / SUM(n) AS w FROM SRC", "SIMPLE_AGGREGATE", false),
        ("p5", "SELECT g, SUM(z) AS s FROM SRC GROUP BY g HAVING SUM(z) * 2 > 1", "AGGREGATE_HAVING", false)
      )
    )
  }
}

class DecimalArithmeticRefreshSpec extends DecimalArithmeticRefreshScenarios("decimal-arithmetic") with InterceptMode

class DecimalArithmeticRefreshCdfSpec extends DecimalArithmeticRefreshScenarios("decimal-arithmetic") with CdfMode
