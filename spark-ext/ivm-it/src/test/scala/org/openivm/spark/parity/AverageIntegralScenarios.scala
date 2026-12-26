package org.openivm.spark.parity

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.types.DoubleType
import org.openivm.spark.commands.MaterializedViewLifecycle
import org.openivm.spark.common.{FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, InterceptMode, IvmParityMode, IvmParitySpecBase}

/** A view's AVG of integral values sums them in DOUBLE, as Spark's AVG does (#390). A view kept that sum in the
  * values' own type, which wraps past BIGINT's range with ANSI off, so the average of {9223372036854775807, 1} came out
  * negative, and with ANSI on CREATE failed. Each AUTO and INCREMENTAL STRICT view keeps its refresh type, stores
  * each average's sum in DOUBLE and returns Spark's rows at CREATE and after every refresh, through inserts that
  * overflow BIGINT and deletions that bring a sum back into its range.
  */
abstract class AverageIntegralScenarios(name: String) extends IvmParitySpecBase(name) {
  self: IvmParityMode =>

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    FeatureGate.StatePathKey             -> s"$warehouseDir/state"
  )

  private val hash = "0123456789abcdef0123456789abcdef"
  private val max  = "9223372036854775807"

  // Group a holds BIGINT's largest value beside 1, and group b the opposite signs. Group c holds epoch nanoseconds,
  // whose sum passes BIGINT's range at its sixth row.
  private val initial = Seq(
    s"(1, 'a', $max, 2147483647, 32767, 127)",
    "(2, 'a', 1, 1, 1, 1)",
    s"(3, 'b', -$max, -2147483647, -32767, -127)",
    "(4, 'b', -5, -3, -2, -1)",
    "(5, 'c', 1700000000000000000, 1700000000, 17000, 17)",
    "(6, 'c', 1700000000000000001, 1700000001, 17001, 18)"
  )

  // Four more nanoseconds and a group of two largest values, a deletion that brings groups a and the whole table back
  // into range and empties group d, a sign change that overflows group b, and a deletion that brings c back.
  private val rounds = Seq(
    "INSERT INTO SRC VALUES (7, 'c', 1700000000000000002, 1700000002, 17002, 19), " +
      "(8, 'c', 1700000000000000003, 1700000003, 17003, 20), (9, 'c', 1700000000000000004, 1700000004, 17004, 21), " +
      s"(10, 'c', 1700000000000000005, 1700000005, 17005, 22), (11, 'd', $max, 2147483647, 32767, 127), " +
      s"(12, 'd', $max, 2147483647, 32767, 127)",
    s"DELETE FROM SRC WHERE b = $max",
    "UPDATE SRC SET b = -b WHERE g = 'b'",
    "DELETE FROM SRC WHERE g = 'c' AND id > 8"
  )

  private def sameRows(actual: DataFrame, expected: DataFrame): Unit = {
    actual.exceptAll(expected).count() shouldBe 0L
    expected.exceptAll(actual).count() shouldBe 0L
  }

  /** Each view's query over SRC, under AUTO and, when `strict`, INCREMENTAL STRICT, keeps its refresh type, sums each
    * average in DOUBLE, stores the types Spark gives the query and returns its rows at CREATE and after each round.
    *
    * @param views code, query and refresh type of each view, and whether it also has an INCREMENTAL STRICT twin
    */
  private def check(tag: String, ansi: Boolean, views: Seq[(String, String, String, Boolean)]): Unit = {
    spark.conf.set("spark.sql.ansi.enabled", ansi.toString)
    val src = s"avi_${tag}_src"
    sql(s"CREATE TABLE $src (id INT, g STRING, b BIGINT, i INT, s SMALLINT, t TINYINT) USING DELTA")
    sql(s"INSERT INTO $src VALUES ${initial.mkString(", ")}")
    val created = for {
      (code, select, refreshType, strict) <- views
      (policy, suffix) <- Seq("AUTO" -> "a") ++ (if (strict) Seq("INCREMENTAL STRICT" -> "s") else Nil)
    } yield {
      val mv    = s"avi_${tag}_${code}_$suffix"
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
      val backing = spark.read.format("delta").load(mvDataLocation(mv))
      val counts  = backing.columns.map(_.toLowerCase).filter(_.startsWith("openivm_count_")).toSet
      val sums = backing.schema.fields.filter { field =>
        val column = field.name.toLowerCase
        column.startsWith("openivm_sum_") && counts.contains("openivm_count_" + column.stripPrefix("openivm_sum_"))
      }
      sums should not be empty
      sums.foreach(sum => withClue(s"${sum.name}: ")(sum.dataType shouldBe DoubleType))
      val expected = spark.sql(query)
      backing.select(expected.columns.toSeq.map(c => col(s"`$c`")): _*).schema.map(_.dataType) shouldBe
        expected.schema.map(_.dataType)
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

  it("averages BIGINT, INT, SMALLINT and TINYINT values as Spark does with ANSI off, past BIGINT's range and back") {
    check(
      "off",
      ansi = false,
      Seq(
        ("g1", "SELECT g, COUNT(*) AS n, AVG(b) AS m FROM SRC GROUP BY g", grouped, true),
        ("s1", "SELECT COUNT(*) AS n, AVG(b) AS m, AVG(i) AS mi FROM SRC", "SIMPLE_AGGREGATE", true),
        ("g2", "SELECT g, AVG(i) AS mi, AVG(s) AS ms, AVG(t) AS mt, SUM(i) AS si FROM SRC GROUP BY g", grouped, false),
        ("a1", "SELECT g, AVG(b) * 2 AS m, AVG(i) + 1 AS mi FROM SRC GROUP BY g", grouped, false)
      )
    )
  }

  it("averages BIGINT values past BIGINT's range as Spark does with ANSI on, where CREATE failed") {
    check(
      "on",
      ansi = true,
      Seq(
        ("g1", "SELECT g, COUNT(*) AS n, AVG(b) AS m FROM SRC GROUP BY g", grouped, true),
        ("h1", "SELECT g, AVG(b) AS m FROM SRC GROUP BY g HAVING AVG(b) > 0", "AGGREGATE_HAVING", false)
      )
    )
  }
}

class AverageIntegralSpec extends AverageIntegralScenarios("average-integral") with InterceptMode

class AverageIntegralCdfSpec extends AverageIntegralScenarios("average-integral") with CdfMode
