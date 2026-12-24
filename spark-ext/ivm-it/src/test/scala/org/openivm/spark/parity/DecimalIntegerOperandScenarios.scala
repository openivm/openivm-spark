package org.openivm.spark.parity

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions.col
import org.openivm.spark.commands.MaterializedViewLifecycle
import org.openivm.spark.common.{FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, InterceptMode, IvmParityMode, IvmParitySpecBase}

/** A view stores the value Spark computes for an INT beside a DECIMAL with 30 or 38 fractional digits, and for two
  * DECIMALs that need more than 38 digits at one type (#364). Spark adds or subtracts an INT and a DECIMAL(38,30) at
  * DECIMAL(38,27), keeping the INT's ten digits, and Spark 4 widens LEAST and GREATEST to keep them too, while Spark
  * 3.5 keeps the larger scale of two DECIMALs. The compiler cast the INT to the DECIMAL's own type, which has no room
  * for its digits, so with ANSI off a row stored NULL or the other value, and it rounded a DECIMAL(38,30) beside a
  * DECIMAL(38,18) away. Each AUTO and INCREMENTAL STRICT view stores Spark's type and rows at CREATE and after every
  * refresh.
  */
abstract class DecimalIntegerOperandScenarios(name: String) extends IvmParitySpecBase(name) {
  self: IvmParityMode =>

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    FeatureGate.StatePathKey             -> s"$warehouseDir/state"
  )

  private val hash = "0123456789abcdef0123456789abcdef"

  // Group a's w values sum to nine integer digits, which DECIMAL(38,30) cannot hold and Spark 4's DECIMAL(38,28)
  // can. Its i values are INT's extremes beside a w of eight integer digits. A w of 1e-30 beside an x is the
  // fraction a DECIMAL(38,18) loses.
  private val initial = Seq(
    "(1, 'a', 98765432.123456789012345678901234567890, 0.12345678901234567890123456789012345678, " +
      "1.000000000000000001, 2147483647)",
    "(2, 'a', 98765433.209012345678901234567890123456, 0.00000000000000000000000000000000000001, 2.5, -7)",
    "(3, 'b', 0.000000000000000000000000000001, 0.5, 3.333333333333333333, 0)",
    "(4, 'b', NULL, NULL, 7.000000000000000007, -2147483647)",
    "(5, 'c', 1.000000000000000000000000000001, 0.99999999999999999999999999999999999999, 0.1, 1)"
  )

  private val rounds = Seq(
    "INSERT INTO SRC VALUES (6, 'a', 98765431.000000000000000000000000000001, 0.25, 4.0, 2147483646), " +
      "(7, 'c', 12345678.999999999999999999999999999999, 0.75, 5.5, -2147483648), " +
      "(8, 'd', 0.000000000000000000000000000001, 0.000000000000000000000000000000000001, 6.0, 46341)",
    "UPDATE SRC SET i = i - 1 WHERE id IN (2, 3)",
    "DELETE FROM SRC WHERE id = 6"
  )

  private def sameRows(actual: DataFrame, expected: DataFrame): Unit = {
    actual.exceptAll(expected).count() shouldBe 0L
    expected.exceptAll(actual).count() shouldBe 0L
  }

  /** Each view's query over SRC, under AUTO and, when `strict`, INCREMENTAL STRICT, keeps its refresh type, stores
    * the types Spark gives the query and returns its rows at CREATE and after each round, which stays incremental.
    * When `overflows`, Spark's own sum overflows its type, and a round may instead recompute as #349 does.
    *
    * @param views code, query and refresh type of each view, and whether it also has an INCREMENTAL STRICT twin
    */
  private def check(
      tag: String,
      ansi: Boolean,
      views: Seq[(String, String, String, Boolean)],
      overflows: Boolean = false
  ): Unit = {
    spark.conf.set("spark.sql.ansi.enabled", ansi.toString)
    val src = s"dio_${tag}_src"
    sql(
      s"CREATE TABLE $src (id INT, g STRING, w DECIMAL(38,30), v DECIMAL(38,38), x DECIMAL(38,18), i INT) USING DELTA"
    )
    sql(s"INSERT INTO $src VALUES ${initial.mkString(", ")}")
    val created = for {
      (code, select, refreshType, strict) <- views
      (policy, suffix) <- Seq("AUTO" -> "a") ++ (if (strict) Seq("INCREMENTAL STRICT" -> "s") else Nil)
    } yield {
      val mv    = s"dio_${tag}_${code}_$suffix"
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
          if (!overflows || result.getAs[String]("reason") != "decimal_sum_overflow")
            result.getAs[String]("outcome") should not be "full_refresh_executed"
          exact(mv, query, refreshType)
        }
      }
    }
  }

  private val grouped    = "AGGREGATE_GROUP"
  private val projection = "SIMPLE_PROJECTION"

  it("adds, subtracts and widens an INT beside wide DECIMALs as Spark does with ANSI off") {
    check(
      "off",
      ansi = false,
      Seq(
        ("ad", "SELECT id, w + i AS s, w - i AS d, v + i AS s38, i - v AS d38 FROM SRC", projection, true),
        ("lg", "SELECT id, LEAST(v, i) AS l, GREATEST(w, i) AS h FROM SRC", projection, false),
        ("wx", "SELECT id, LEAST(w, x) AS l, COALESCE(w, x) AS c, GREATEST(v, x) AS h FROM SRC", projection, false),
        (
          "sa",
          "SELECT g, SUM(w + i) AS s, MAX(GREATEST(v, i)) AS m, MIN(LEAST(w, i)) AS l, COUNT(*) AS n FROM SRC GROUP BY g",
          grouped,
          true
        ),
        ("ky", "SELECT w + i AS k, COUNT(*) AS n FROM SRC GROUP BY w + i", grouped, false),
        ("wh", "SELECT id, w FROM SRC WHERE w + i > 0", projection, false)
      )
    )
  }

  it("sums COALESCE(w, 0) over a DECIMAL(38,30) past eight integer digits as Spark does with ANSI off") {
    // Spark 4 sums at DECIMAL(38,28), which holds the sum, incrementally. Spark 3.5 sums at DECIMAL(38,30), whose sum
    // overflows to NULL, and a round that changes it recomputes the view.
    val sparkThree = spark.version.startsWith("3.")
    check(
      "co",
      ansi = false,
      Seq(("sc", "SELECT g, SUM(COALESCE(w, 0)) AS e, COUNT(*) AS n FROM SRC GROUP BY g", grouped, !sparkThree)),
      overflows = sparkThree
    )
  }

  it("adds and subtracts an INT beside wide DECIMALs as Spark does with ANSI on, where CREATE failed") {
    check(
      "on",
      ansi = true,
      Seq(
        ("ad", "SELECT id, w + i AS s, w - i AS d, v + i AS s38, i - v AS d38 FROM SRC", projection, true),
        ("sa", "SELECT g, SUM(w + i) AS s, COUNT(*) AS n FROM SRC GROUP BY g", grouped, false)
      )
    )
  }
}

class DecimalIntegerOperandSpec extends DecimalIntegerOperandScenarios("decimal-integer-operand") with InterceptMode

class DecimalIntegerOperandCdfSpec extends DecimalIntegerOperandScenarios("decimal-integer-operand") with CdfMode
