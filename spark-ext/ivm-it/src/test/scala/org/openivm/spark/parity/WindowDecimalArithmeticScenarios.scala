package org.openivm.spark.parity

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions.col
import org.openivm.spark.commands.MaterializedViewLifecycle
import org.openivm.spark.common.{FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, InterceptMode, IvmParityMode, IvmParitySpecBase}

/** A view stores the value Spark computes for DECIMAL arithmetic over a window aggregate (#398). The native compiler
  * typed such arithmetic by its own rules: it divided `SUM(p) OVER w * 100.0` by another window SUM in DOUBLE, and
  * multiplied a DECIMAL window AVG in DOUBLE, where Spark keeps a DECIMAL. CREATE and each partition a refresh
  * recomputed stored those values, so a view held other rows than its query. Each AUTO and INCREMENTAL STRICT view
  * keeps WINDOW_PARTITION and stores Spark's types and rows at CREATE and after every refresh, in the partitions a
  * refresh recomputes and in those it leaves.
  */
abstract class WindowDecimalArithmeticScenarios(name: String) extends IvmParitySpecBase(name) {
  self: IvmParityMode =>

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    FeatureGate.StatePathKey             -> s"$warehouseDir/state"
  )

  private val hash = "0123456789abcdef0123456789abcdef"

  // A DOUBLE quotient of these sums differs from Spark's DECIMAL one in its last digits: 2600/27, 1300/21 and 700/9.
  // y has 19 significant digits, which an average in DOUBLE loses.
  private val initial = Seq(
    "('k1', 1, 26, 27, 1.10, 1.000000000000000001)",
    "('k2', 1, 13, 21, 2.25, 0.333333333333333333)",
    "('k3', 1, 7, 9, 3.33, 2.500000000000000005)",
    "('k1', 3, 5, 8, 0.07, 0.000000000000000003)"
  )

  // An INSERT into partition k1 and a new partition k4, an UPDATE of k2 and a DELETE in k1, each leaving k3 alone.
  private val rounds = Seq(
    "INSERT INTO SRC VALUES ('k1', 2, 13, 21, 4.44, 7.000000000000000007), ('k4', 1, 26, 27, 5.55, 0.1)",
    "UPDATE SRC SET p = p + 1, x = x + 0.01 WHERE k = 'k2'",
    "DELETE FROM SRC WHERE k = 'k1' AND d = 3"
  )

  private val w = "(PARTITION BY k ORDER BY d ROWS BETWEEN 6 PRECEDING AND CURRENT ROW)"

  private def sameRows(actual: DataFrame, expected: DataFrame): Unit = {
    actual.exceptAll(expected).count() shouldBe 0L
    expected.exceptAll(actual).count() shouldBe 0L
  }

  /** Each view's query over SRC, under AUTO and, when `strict`, INCREMENTAL STRICT, keeps WINDOW_PARTITION, stores
    * the types Spark gives the query and returns its rows at CREATE and after each round, which stays incremental.
    * With `upstream`, the views read a view over SRC, refreshed before them, as SRC.
    */
  private def check(
      tag: String,
      ansi: Boolean,
      views: Seq[(String, String, Boolean)],
      upstream: Boolean = false
  ): Unit = {
    spark.conf.set("spark.sql.ansi.enabled", ansi.toString)
    val table = s"wda_${tag}_t"
    sql(s"CREATE TABLE $table (k STRING, d INT, p BIGINT, b BIGINT, x DECIMAL(10,2), y DECIMAL(38,18)) USING DELTA")
    sql(s"INSERT INTO $table VALUES ${initial.mkString(", ")}")
    val base = s"wda_${tag}_base"
    if (upstream)
      sql(
        s"CREATE MATERIALIZED VIEW $base TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
          s"REFRESH POLICY INCREMENTAL STRICT AS SELECT * FROM $table"
      )
    val src = if (upstream) base else table
    val created = for {
      (code, select, strict) <- views
      (policy, suffix)       <- Seq("AUTO" -> "a") ++ (if (strict) Seq("INCREMENTAL STRICT" -> "s") else Nil)
    } yield {
      val mv    = s"wda_${tag}_${code}_$suffix"
      val query = select.replace("SRC", src)
      sql(
        s"CREATE MATERIALIZED VIEW $mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
          s"REFRESH POLICY $policy AS $query"
      )
      mv -> query
    }
    def exact(mv: String, query: String): Unit = {
      MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(mv)).get.refreshTypeName shouldBe
        "WINDOW_PARTITION"
      val expected = spark.sql(query)
      val stored =
        spark.read.format("delta").load(mvDataLocation(mv)).select(expected.columns.toSeq.map(c => col(s"`$c`")): _*)
      stored.schema.map(_.dataType) shouldBe expected.schema.map(_.dataType)
      spark.table(mv).schema.map(_.dataType) shouldBe expected.schema.map(_.dataType)
      sameRows(spark.table(mv), expected)
    }
    created.foreach { case (mv, query) => withClue(s"$mv at CREATE: ")(exact(mv, query)) }
    rounds.zipWithIndex.foreach { case (statement, round) =>
      sql(statement.replace("SRC", table))
      if (upstream) sql(s"REFRESH MATERIALIZED VIEW $base EXPECT QUERY HASH '$hash' IF EXISTS").head()
      created.foreach { case (mv, query) =>
        withClue(s"$mv round ${round + 1}: ") {
          val result = sql(s"REFRESH MATERIALIZED VIEW $mv EXPECT QUERY HASH '$hash' IF EXISTS").head()
          result.getAs[String]("outcome") should not be "full_refresh_executed"
          exact(mv, query)
        }
      }
    }
  }

  private val daily = "(SELECT k, d, SUM(p) AS p, SUM(b) AS b, SUM(x) AS x, SUM(y) AS y FROM SRC GROUP BY k, d) daily"

  it("divides window SUMs as Spark does, in every partition a refresh recomputes or leaves") {
    check(
      "ratio",
      ansi = false,
      Seq(
        (
          "pc",
          s"SELECT k, d, CAST(SUM(p) OVER $w * 100.0 / NULLIF(SUM(b) OVER $w, 0) AS DOUBLE) AS pct FROM $daily",
          true
        ),
        ("pd", s"SELECT k, d, SUM(p) OVER $w * 100.0 / NULLIF(SUM(b) OVER $w, 0) AS pct FROM $daily", true),
        ("rw", "SELECT k, d, p * 100.0 / NULLIF(SUM(b) OVER (PARTITION BY k), 0) AS share FROM SRC", false)
      )
    )
  }

  it("keeps DECIMAL arithmetic over window SUMs and averages at Spark's type") {
    check(
      "dec",
      ansi = true,
      Seq(
        ("mq", s"SELECT k, d, SUM(x) OVER $w * 3 AS m, SUM(x) OVER $w / 7 AS q FROM $daily", true),
        ("av", s"SELECT k, d, AVG(y) OVER $w * 2 AS a, SUM(y) OVER $w - SUM(x) OVER $w AS s FROM $daily", true),
        ("rn", "SELECT k, d, SUM(p) OVER (PARTITION BY k ORDER BY d) * 1.5 AS r FROM SRC", false)
      )
    )
  }

  it("divides window SUMs of an upstream view as Spark does") {
    check(
      "up",
      ansi = false,
      Seq(
        (
          "pc",
          s"SELECT k, d, CAST(SUM(p) OVER $w * 100.0 / NULLIF(SUM(b) OVER $w, 0) AS DOUBLE) AS pct FROM " +
            "(SELECT k, d, SUM(p) AS p, SUM(b) AS b FROM SRC GROUP BY k, d) daily",
          true
        )
      ),
      upstream = true
    )
  }
}

class WindowDecimalArithmeticSpec
    extends WindowDecimalArithmeticScenarios("window-decimal-arithmetic")
    with InterceptMode

class WindowDecimalArithmeticCdfSpec extends WindowDecimalArithmeticScenarios("window-decimal-arithmetic") with CdfMode
