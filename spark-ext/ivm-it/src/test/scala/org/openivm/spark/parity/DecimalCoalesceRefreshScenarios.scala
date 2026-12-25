package org.openivm.spark.parity

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions.col
import org.openivm.spark.commands.MaterializedViewLifecycle
import org.openivm.spark.common.{FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, InterceptMode, IvmParityMode, IvmParitySpecBase}

import scala.util.Try

/** A view sums `COALESCE(x, 0)` of a DECIMAL with more than 28 fractional digits as Spark does (#364). Spark 4 widens
  * `COALESCE`, `IFNULL`, `IF` and `CASE` of such a DECIMAL and an INT to DECIMAL(38,28), keeping the INT's integer
  * digits, so it rounds each row before the sum; Spark 3.5 keeps the DECIMAL's type. The native compiler kept the
  * DECIMAL's scale, so on Spark 4.1 a view's CREATE summed the unrounded rows, and failed with an overflow where
  * Spark's DECIMAL(38,28) holds the sum. Each AUTO and INCREMENTAL STRICT view returns Spark's rows at CREATE and after
  * every refresh, which stays incremental, on both lines, and CREATE fails exactly where Spark cannot compute the query.
  */
abstract class DecimalCoalesceRefreshScenarios(name: String) extends IvmParitySpecBase(name) {
  self: IvmParityMode =>

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    FeatureGate.StatePathKey             -> s"$warehouseDir/state"
  )

  private val hash = "0123456789abcdef0123456789abcdef"

  private def decimal(value: String, scale: Int): String =
    if (value == null) "NULL" else s"CAST('$value' AS DECIMAL(38,$scale))"

  private def row(id: Int, g: String, x38: String, x36: String, x30: String, x29: String): String =
    s"($id, '$g', ${decimal(x38, 38)}, ${decimal(x36, 36)}, ${decimal(x30, 30)}, ${decimal(x29, 29)})"

  private def sameRows(actual: DataFrame, expected: DataFrame): Unit = {
    actual.exceptAll(expected).count() shouldBe 0L
    expected.exceptAll(actual).count() shouldBe 0L
  }

  /** Each view's query over SRC, under AUTO and, when `strict`, INCREMENTAL STRICT, is created exactly where Spark
    * computes the query. A created view keeps its refresh type, stores the types Spark gives the query and returns its
    * rows at CREATE and after each round.
    */
  private def check(
      tag: String,
      ansi: Boolean,
      rows: Seq[String],
      rounds: Seq[String],
      views: Seq[(String, String, String, Boolean)]
  ): Unit = {
    spark.conf.set("spark.sql.ansi.enabled", ansi.toString)
    val src = s"dco_${tag}_src"
    sql(
      s"CREATE TABLE $src (id INT, g STRING, x38 DECIMAL(38,38), x36 DECIMAL(38,36), x30 DECIMAL(38,30), " +
        "x29 DECIMAL(38,29)) USING DELTA"
    )
    sql(s"INSERT INTO $src VALUES ${rows.mkString(", ")}")
    val created = for {
      (code, select, refreshType, strict) <- views
      (policy, suffix) <- Seq("AUTO" -> "a") ++ (if (strict) Seq("INCREMENTAL STRICT" -> "s") else Nil)
    } yield {
      val query    = select.replace("SRC", src)
      val mv       = s"dco_${tag}_${code}_$suffix"
      val computed = Try(spark.sql(query).collect()).isSuccess
      val made = Try(
        sql(
          s"CREATE MATERIALIZED VIEW $mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
            s"REFRESH POLICY $policy AS $query"
        )
      )
      withClue(s"$mv CREATE ${made.failed.toOption.map(_.getMessage.take(200)).getOrElse("")}: ") {
        made.isSuccess shouldBe computed
      }
      (mv, query, refreshType, made.isSuccess)
    }
    val live = created.collect { case (mv, query, refreshType, true) => (mv, query, refreshType) }
    def exact(mv: String, query: String, refreshType: String): Unit = {
      MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(mv)).get.refreshTypeName shouldBe
        refreshType
      val expected = spark.sql(query)
      val stored =
        spark.read.format("delta").load(mvDataLocation(mv)).select(expected.columns.toSeq.map(c => col(s"`$c`")): _*)
      stored.schema.map(_.dataType) shouldBe expected.schema.map(_.dataType)
      sameRows(spark.table(mv), expected)
    }
    live.foreach { case (mv, query, refreshType) => withClue(s"$mv at CREATE: ")(exact(mv, query, refreshType)) }
    rounds.zipWithIndex.foreach { case (statement, round) =>
      sql(statement.replace("SRC", src))
      live.foreach { case (mv, query, refreshType) =>
        withClue(s"$mv round ${round + 1}: ") {
          val result = sql(s"REFRESH MATERIALIZED VIEW $mv EXPECT QUERY HASH '$hash' IF EXISTS").head()
          result.getAs[String]("outcome") should not be "full_refresh_executed"
          exact(mv, query, refreshType)
        }
      }
    }
  }

  private val x38 = (1 to 7).map(n => s"0.0${n}${n}12345678901234567890123456789012345")
  private val x36 = (1 to 7).map(n => s"0.0${n}${n}123456789012345678901234567890123")
  private val x30 = (1 to 7).map(n => s"0.${n}${n}1234567890123456789012345678")
  private val x29 = (1 to 7).map(n => s"0.${n}2345678901234567890123456789")

  // Fractions to the last digit, so rounding each row to 28 digits changes the sum's last digit.
  private def fraction(id: Int, g: String, n: Int): String = row(id, g, x38(n - 1), x36(n - 1), x30(n - 1), x29(n - 1))

  private val fractions =
    Seq(fraction(1, "a", 1), fraction(2, "a", 2), fraction(3, "b", 3), row(4, "c", null, null, null, null))

  // A row into the NULL-only group, an emptied group brought back, a new group, a literal UPDATE and an explicit zero.
  private val changes = Seq(
    "INSERT INTO SRC VALUES " + fraction(5, "c", 4),
    "DELETE FROM SRC WHERE g = 'b'",
    "INSERT INTO SRC VALUES " + fraction(6, "b", 5) + ", " + fraction(7, "d", 6),
    s"UPDATE SRC SET x38 = CAST('${x38(6)}' AS DECIMAL(38,38)), x36 = CAST('${x36(6)}' AS DECIMAL(38,36)), " +
      s"x30 = CAST('${x30(6)}' AS DECIMAL(38,30)) WHERE id = 1",
    "INSERT INTO SRC VALUES " + row(8, "a", "0", "0", "0", "0")
  )

  it("sums COALESCE, IFNULL, IF and CASE of a DECIMAL past 28 fractional digits with Spark's rows") {
    check(
      "f",
      ansi = false,
      fractions,
      changes,
      Seq(
        ("v1", "SELECT g, COUNT(*) AS n, SUM(COALESCE(x36, 0)) AS s FROM SRC GROUP BY g", "AGGREGATE_GROUP", true),
        (
          "v2",
          "SELECT g, SUM(IFNULL(x30, 0)) AS s, SUM(IF(x29 IS NULL, 0, x29)) AS t FROM SRC GROUP BY g",
          "AGGREGATE_GROUP",
          false
        ),
        ("v3", "SELECT COUNT(*) AS n, SUM(COALESCE(x36, 0)) AS s FROM SRC", "SIMPLE_AGGREGATE", true),
        (
          "v4",
          "SELECT g, SUM(CASE WHEN x36 IS NULL THEN 0 ELSE x36 END) AS s FROM SRC GROUP BY g",
          "AGGREGATE_GROUP",
          false
        ),
        (
          "v5",
          "SELECT id, COALESCE(x36, 0) AS c, CASE WHEN x30 IS NULL THEN 0 ELSE x30 END AS d FROM SRC",
          "SIMPLE_PROJECTION",
          true
        )
      ) ++ (
        // Spark 3.5 sums a DECIMAL(38,38) at its own scale, which has no exact incremental form (#345).
        if (spark.version.startsWith("4."))
          Seq(
            ("v6", "SELECT g, COUNT(*) AS n, SUM(COALESCE(x38, 0)) AS s FROM SRC GROUP BY g", "AGGREGATE_GROUP", true)
          )
        else Nil
      )
    )
  }

  // Two 8- and 9-digit values per group overflow DECIMAL(38,30) and DECIMAL(38,29), but not DECIMAL(38,28). The rounds
  // change only small values: Spark 3.5's DECIMAL(38,30) sum recomputes a change to an 8-digit value (#345).
  private val wide = Seq(
    row(1, "a", null, null, "98765432.111234567890123456789012345678", "987654321.11234567890123456789012345678"),
    row(2, "a", null, null, "98765432.221234567890123456789012345678", "987654321.22234567890123456789012345678"),
    row(3, "b", null, null, "98765432.331234567890123456789012345678", "987654321.33234567890123456789012345678"),
    row(4, "c", null, null, null, null)
  )

  it("creates a sum that fits Spark's type exactly where Spark computes it, with Spark's rows") {
    Seq(true, false).foreach { ansi =>
      withClue(s"ANSI $ansi: ") {
        check(
          if (ansi) "wa" else "wo",
          ansi,
          wide,
          Seq(
            "INSERT INTO SRC VALUES " + row(5, "c", null, null, "0.5", "0.5"),
            "DELETE FROM SRC WHERE id = 5",
            "INSERT INTO SRC VALUES " + row(6, "d", null, null, "1.000000000000000000000000000001", "2")
          ),
          Seq(
            (
              "v1",
              "SELECT g, COUNT(*) AS n, SUM(COALESCE(x30, 0)) AS s FROM SRC GROUP BY g",
              "AGGREGATE_GROUP",
              true
            ),
            ("v2", "SELECT g, SUM(COALESCE(x29, 0)) AS t FROM SRC GROUP BY g", "AGGREGATE_GROUP", false)
          )
        )
      }
    }
  }
}

class DecimalCoalesceRefreshSpec extends DecimalCoalesceRefreshScenarios("decimal-coalesce") with InterceptMode

class DecimalCoalesceRefreshCdfSpec extends DecimalCoalesceRefreshScenarios("decimal-coalesce") with CdfMode
