package org.openivm.spark.parity

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions.col
import org.openivm.spark.commands.MaterializedViewLifecycle
import org.openivm.spark.common.{FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, InterceptMode, IvmParityMode, IvmParitySpecBase}

import scala.util.Try

/** A view holds the rows Spark computes for a negated DECIMAL wider than 34 digits (#350). Spark 4.1 negates a DECIMAL
  * through Scala 2.13's BigDecimal, which rounds it to 34 digits (SPARK-45438); Spark 3.5 negates exactly. The native
  * compiler negated exactly: it folded a negated constant, and moved a negation compared with a constant onto the
  * constant. So on Spark 4.1 a view filtered on `-x` or on a negated constant, or projecting one, held other rows than
  * its query. Each AUTO and INCREMENTAL STRICT view returns Spark's rows at CREATE and after every refresh, which stays
  * incremental, on both lines.
  */
abstract class DecimalNegationRefreshScenarios(name: String) extends IvmParitySpecBase(name) {
  self: IvmParityMode =>

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    FeatureGate.StatePathKey             -> s"$warehouseDir/state"
  )

  private val hash = "0123456789abcdef0123456789abcdef"
  private val big  = "1234567890123456789.123456789012345678"
  private val six1 = "6000000000000000000.000000000000000001"

  private def row(id: Int, g: String, x: String): String = s"($id, '$g', CAST('$x' AS DECIMAL(38,18)))"
  private def key(k: String, label: String): String      = s"(CAST('$k' AS DECIMAL(38,18)), '$label')"

  private def sameRows(actual: DataFrame, expected: DataFrame): Unit = {
    actual.exceptAll(expected).count() shouldBe 0L
    expected.exceptAll(actual).count() shouldBe 0L
  }

  /** Each view's query over SRC and KEYS, under AUTO and, when `strict`, INCREMENTAL STRICT, keeps its refresh type,
    * stores the types Spark gives the query and returns its rows at CREATE and after each round.
    *
    * @param views code, query and refresh type of each view, and whether it also has an INCREMENTAL STRICT twin
    */
  private def check(
      tag: String,
      ansi: Boolean,
      rows: Seq[String],
      keys: Seq[String],
      rounds: Seq[String],
      views: Seq[(String, String, String, Boolean)]
  ): Unit = {
    spark.conf.set("spark.sql.ansi.enabled", ansi.toString)
    val (src, lookup) = (s"dng_${tag}_src", s"dng_${tag}_keys")
    sql(s"CREATE TABLE $src (id INT, g STRING, x DECIMAL(38,18)) USING DELTA")
    sql(s"CREATE TABLE $lookup (k DECIMAL(38,18), label STRING) USING DELTA")
    sql(s"INSERT INTO $src VALUES ${rows.mkString(", ")}")
    sql(s"INSERT INTO $lookup VALUES ${keys.mkString(", ")}")
    def query(select: String) = select.replace("SRC", src).replace("KEYS", lookup)
    val created = for {
      (code, select, refreshType, strict) <- views
      (policy, suffix) <- Seq("AUTO" -> "a") ++ (if (strict) Seq("INCREMENTAL STRICT" -> "s") else Nil)
    } yield {
      val mv = s"dng_${tag}_${code}_$suffix"
      sql(
        s"CREATE MATERIALIZED VIEW $mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
          s"REFRESH POLICY $policy AS ${query(select)}"
      )
      (mv, query(select), refreshType)
    }
    def exact(mv: String, select: String, refreshType: String): Unit = {
      MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(mv)).get.refreshTypeName shouldBe
        refreshType
      val expected = spark.sql(select)
      val stored =
        spark.read.format("delta").load(mvDataLocation(mv)).select(expected.columns.toSeq.map(c => col(s"`$c`")): _*)
      stored.schema.map(_.dataType) shouldBe expected.schema.map(_.dataType)
      sameRows(spark.table(mv), expected)
    }
    created.foreach { case (mv, select, refreshType) => withClue(s"$mv at CREATE: ")(exact(mv, select, refreshType)) }
    rounds.zipWithIndex.foreach { case (statement, round) =>
      sql(query(statement))
      created.foreach { case (mv, select, refreshType) =>
        withClue(s"$mv round ${round + 1}: ") {
          val result = sql(s"REFRESH MATERIALIZED VIEW $mv EXPECT QUERY HASH '$hash' IF EXISTS").head()
          result.getAs[String]("outcome") should not be "full_refresh_executed"
          exact(mv, select, refreshType)
        }
      }
    }
  }

  it("filters on a negated wide DECIMAL compared with a constant as Spark does") {
    check(
      "w",
      ansi = true,
      Seq(
        row(1, "a", "6000000000000000000"),
        row(2, "a", six1),
        row(3, "b", "6000000000000000000.000000000000000002"),
        row(4, "b", "5999999999999999999.999999999999999999"),
        row(5, "c", "0.5")
      ),
      Seq(key("6000000000000000000", "six"), key(six1, "six1"), key("6000000000000000000.000000000000000003", "three")),
      Seq(
        "INSERT INTO SRC VALUES " + row(6, "c", "6000000000000000000.000000000000000003") + ", " +
          row(7, "c", "5999999999999999999.999999999999999998"),
        "UPDATE SRC SET x = CAST('6000000000000000000.000000000000000004' AS DECIMAL(38,18)) WHERE id = 5",
        "DELETE FROM SRC WHERE id IN (2, 4)",
        "UPDATE SRC SET x = CAST('6000000000000000000' AS DECIMAL(38,18)) WHERE id = 3"
      ),
      Seq(
        ("w1", "SELECT g, COUNT(*) AS n FROM SRC WHERE -x < -6000000000000000000 GROUP BY g", "AGGREGATE_GROUP", true),
        ("w2", "SELECT COUNT(*) AS n FROM SRC WHERE -x = -6000000000000000000", "SIMPLE_AGGREGATE", false),
        ("w3", "SELECT id, x FROM SRC WHERE -x < -6000000000000000000", "SIMPLE_PROJECTION", true),
        ("w4", "SELECT DISTINCT g FROM SRC WHERE -6000000000000000000 > -x", "AGGREGATE_GROUP", false),
        (
          "w5",
          "SELECT s.id, k.label FROM SRC s JOIN KEYS k ON s.x = k.k WHERE -s.x < -6000000000000000000",
          "SIMPLE_PROJECTION",
          false
        )
      )
    )
  }

  it("folds a negated wide DECIMAL constant and its absolute value to what Spark computes") {
    check(
      "f",
      ansi = false,
      Seq(
        row(1, "a", s"-$big"),
        row(2, "a", "-1234567890123456789.123456789012346000"),
        row(3, "b", s"-$six1"),
        row(4, "b", "-6000000000000000000"),
        row(5, "c", "0.5")
      ),
      Seq(key(s"-$six1", "exact"), key("-6000000000000000000", "six"), key(s"-$big", "big")),
      Seq(
        "INSERT INTO SRC VALUES " + row(6, "c", s"-$big") + ", " + row(7, "c", "-6000000000000000000"),
        "DELETE FROM SRC WHERE id IN (1, 4)",
        s"UPDATE SRC SET x = CAST('-$six1' AS DECIMAL(38,18)) WHERE id = 5",
        "INSERT INTO KEYS VALUES " + key("-6000000000000000000.000000000000000002", "two")
      ),
      Seq(
        ("f1", s"SELECT id, x, -($big) AS c FROM SRC", "SIMPLE_PROJECTION", true),
        ("f2", s"SELECT id, abs(-$six1) AS c FROM SRC", "SIMPLE_PROJECTION", false),
        ("f3", s"SELECT id, x FROM SRC WHERE x = -($big) OR x = -($six1)", "SIMPLE_PROJECTION", true),
        (
          "f4",
          s"SELECT g, COUNT(*) AS n, SUM(CASE WHEN x = -($six1) THEN 1 ELSE 0 END) AS s FROM SRC GROUP BY g",
          "AGGREGATE_GROUP",
          false
        ),
        (
          "f5",
          s"SELECT g, COUNT(*) AS n, MIN(x) AS mn FROM SRC GROUP BY g HAVING MIN(x) <> -($six1)",
          "AGGREGATE_HAVING",
          true
        ),
        (
          "f6",
          "SELECT g, COUNT(*) AS n, MIN(x) AS mn FROM SRC GROUP BY g HAVING -MIN(x) > 6000000000000000000",
          "AGGREGATE_HAVING",
          false
        ),
        (
          "f7",
          s"SELECT s.id, k.label FROM SRC s JOIN KEYS k ON s.x = k.k WHERE k.k <> -($six1)",
          "SIMPLE_PROJECTION",
          false
        )
      )
    )
  }

  it("creates a view on a negated constant only where Spark can compute it") {
    sql("CREATE TABLE dng_o_src (id INT, x DECIMAL(38,18)) USING DELTA")
    sql(s"INSERT INTO dng_o_src VALUES (1, CAST('$six1' AS DECIMAL(38,18)))")
    val select = "SELECT id, x FROM dng_o_src WHERE x <> -(99999999999999999999.999999999999999999)"
    Seq(true, false).foreach { ansi =>
      spark.conf.set("spark.sql.ansi.enabled", ansi.toString)
      val computed = Try(spark.sql(select).collect())
      // Spark 4.1 rounds the negation to 34 digits, which no longer fits DECIMAL(38,18).
      withClue(s"ANSI $ansi: ")(computed.isSuccess shouldBe spark.version.startsWith("3."))
      Seq("AUTO" -> "a", "INCREMENTAL STRICT" -> "s").foreach { case (policy, suffix) =>
        val mv = s"dng_o_${suffix}_$ansi"
        val created = Try(
          sql(
            s"CREATE MATERIALIZED VIEW $mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
              s"REFRESH POLICY $policy AS $select"
          )
        )
        withClue(s"$mv: ")(created.isSuccess shouldBe computed.isSuccess)
        if (created.isSuccess) sameRows(spark.table(mv), spark.sql(select))
      }
    }
  }
}

class DecimalNegationRefreshSpec extends DecimalNegationRefreshScenarios("decimal-negation") with InterceptMode

class DecimalNegationRefreshCdfSpec extends DecimalNegationRefreshScenarios("decimal-negation") with CdfMode
