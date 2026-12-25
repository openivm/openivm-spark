package org.openivm.spark.parity

import org.apache.spark.sql.{AnalysisException, DataFrame}
import org.apache.spark.sql.functions.col
import org.openivm.spark.commands.MaterializedViewLifecycle
import org.openivm.spark.common.{FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, InterceptMode, IvmParityMode, IvmParitySpecBase}

/** A view stores the value Spark computes for a DECIMAL sum or difference whose operands the native compiler types
  * apart from Spark (#388). It sums a DECIMAL(p, s) in DECIMAL(38, s) and integers in HUGEINT, and casts an operand of
  * another scale, or one stored in fewer bits, to a common type of 38 digits, to which Spark adds a carry digit by
  * dropping a fractional one. Over a DECIMAL(20,10) `e` and a DECIMAL(18,8) `p`, SUM(e) - SUM(p) was DECIMAL(38,9)
  * where the query keeps DECIMAL(31,10), from CREATE on. Below 38 digits Spark keeps the value with an integer digit
  * more: MAX(e) - MIN(p) was DECIMAL(22,10) where the query keeps DECIMAL(21,10) (#427). Each AUTO and INCREMENTAL
  * STRICT view stores Spark's type and rows at CREATE and after every refresh, which keeps its refresh type.
  */
abstract class DecimalMixedScaleScenarios(name: String) extends IvmParitySpecBase(name) {
  self: IvmParityMode =>

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    FeatureGate.StatePathKey             -> s"$warehouseDir/state"
  )

  private val hash = "0123456789abcdef0123456789abcdef"

  // Each difference of e and p, of e and r, and of x and y differs from its native value in its tenth fractional
  // digit, and group z's e - p and x - y are positive only at that digit.
  private val initial = Seq(
    "(1, 'x', 0.0000000004, 0.0000000003, 0.00000004, 0.000000000000000001, 0.0000000004, 1, 1, 1.25, 1.2345, " +
      "0.0000000004, 0.00000000)",
    "(2, 'y', 1.2345678901, 2.0000000001, 1.23456789, 1.000000000000000001, 0.1234567891, 2, 2, 2.50, 2.3456, " +
      "1.2345678901, 1.23456789)",
    "(3, 'z', 0.0000000004, 0.0000000001, 0.00000000, 0.5, 0.0000000001, 3, 3, 0.01, 0.0001, 0.0000000006, " +
      "0.00000000)"
  )

  // An INSERT, an UPDATE, a DELETE of the inserted row, an UPDATE of another group and an INSERT of a new group.
  private val rounds = Seq(
    "INSERT INTO SRC VALUES (4, 'x', 0.0000000001, 0.0000000001, 0.00000001, 0.000000000000000002, 0.0000000002, " +
      "4, 4, 0.75, 0.0005, 0.0000000001, 0.00000000)",
    "UPDATE SRC SET e = e + 0.0000000001, p = p + 0.00000001, x = x + 0.0000000001 WHERE id = 2",
    "DELETE FROM SRC WHERE id = 4",
    "UPDATE SRC SET f = f + 0.0000000005, r = r + 0.0000000003, y = y + 0.00000001 WHERE id = 3",
    "INSERT INTO SRC VALUES (5, 'w', 3.0000000005, 0.5, 0.00000001, 0.25, 0.0000000005, 5, 5, 1.00, 0.0001, " +
      "3.0000000005, 0.00000001)"
  )

  private def sameRows(actual: DataFrame, expected: DataFrame): Unit = {
    actual.exceptAll(expected).count() shouldBe 0L
    expected.exceptAll(actual).count() shouldBe 0L
  }

  /** Each view's query over SRC, under AUTO and, when `strict`, INCREMENTAL STRICT, keeps its refresh type, stores
    * the types Spark gives the query and returns its rows at CREATE and after each round.
    *
    * @param views code, query and refresh type of each view, and whether it also has an INCREMENTAL STRICT twin
    * @param types whether each view stores the types Spark gives its query
    */
  private def check(
      tag: String,
      ansi: Boolean,
      views: Seq[(String, String, String, Boolean)],
      types: Boolean = true
  ): Unit = {
    spark.conf.set("spark.sql.ansi.enabled", ansi.toString)
    val src = s"dms_${tag}_src"
    sql(
      s"CREATE TABLE $src (id INT, g STRING, e DECIMAL(20,10), f DECIMAL(20,10), p DECIMAL(18,8), q DECIMAL(38,18), " +
        "r DECIMAL(12,10), i INT, n BIGINT, m DECIMAL(18,2), c DECIMAL(20,4), x DECIMAL(37,10), y DECIMAL(27,8)) " +
        "USING DELTA"
    )
    sql(s"INSERT INTO $src VALUES ${initial.mkString(", ")}")
    val created = for {
      (code, select, refreshType, strict) <- views
      (policy, suffix) <- Seq("AUTO" -> "a") ++ (if (strict) Seq("INCREMENTAL STRICT" -> "s") else Nil)
    } yield {
      val mv    = s"dms_${tag}_${code}_$suffix"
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
      if (types) {
        val stored = spark.read
          .format("delta")
          .load(mvDataLocation(mv))
          .select(expected.columns.toSeq.map(c => col(s"`$c`")): _*)
        stored.schema.map(_.dataType) shouldBe expected.schema.map(_.dataType)
        spark.table(mv).schema.map(_.dataType) shouldBe expected.schema.map(_.dataType)
      }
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

  private val grouped   = "AGGREGATE_GROUP"
  private val recompute = "GROUP_RECOMPUTE"
  private val projected = "SIMPLE_PROJECTION"

  it("keeps sums and differences of SUMs of different scales at Spark's type") {
    check(
      "sp",
      ansi = false,
      Seq(
        ("du", "SELECT g, SUM(e) - SUM(p) AS u, SUM(e) + SUM(p) AS w FROM SRC GROUP BY g", grouped, true),
        (
          "t3",
          "SELECT g, SUM(e) - SUM(f) - SUM(p) AS a, SUM(e) - (SUM(f) + SUM(p)) AS b, SUM(e) + SUM(f) + SUM(p) AS d " +
            "FROM SRC GROUP BY g",
          grouped,
          false
        ),
        ("cz", "SELECT g, COALESCE(SUM(e) - SUM(p), 0) AS u, SUM(e) + 1 AS k FROM SRC GROUP BY g", grouped, false),
        ("ta", "SELECT COUNT(*) AS n, SUM(e) - SUM(p) AS u FROM SRC", "SIMPLE_AGGREGATE", true)
      )
    )
  }

  it("keeps a SUM beside a narrower aggregate, a constant or a sum of integers at Spark's type") {
    check(
      "nr",
      ansi = true,
      Seq(
        (
          "lt",
          "SELECT g, SUM(p) + 0.0000000001 AS l, SUM(p) - MAX(e) AS pm, SUM(e) - MAX(r) AS sr FROM SRC GROUP BY g",
          recompute,
          true
        ),
        ("in", "SELECT g, SUM(i) + MAX(e) AS ie, SUM(n) - SUM(e) AS ne FROM SRC GROUP BY g", recompute, false)
      )
    )
  }

  it("keeps a difference of SUMs of different scales under ORDER BY and LIMIT, over a subquery and in a HAVING") {
    check(
      "tk",
      ansi = false,
      Seq(
        ("tk", "SELECT g, SUM(e) - SUM(p) AS u FROM SRC GROUP BY g ORDER BY u DESC, g LIMIT 2", grouped, true),
        (
          "hv",
          "SELECT g, SUM(e) AS se, SUM(p) AS sp FROM SRC GROUP BY g HAVING SUM(e) - SUM(p) > 0",
          "AGGREGATE_HAVING",
          false
        ),
        (
          "dt",
          "SELECT g, se - sp AS d, se + sp AS a FROM (SELECT g, SUM(e) AS se, SUM(p) AS sp FROM SRC GROUP BY g) s",
          grouped,
          false
        )
      )
    )
  }

  it("keeps a difference of window SUMs of different scales at Spark's type") {
    check(
      "wn",
      ansi = false,
      Seq(
        (
          "wu",
          "SELECT g, id, SUM(e) OVER (PARTITION BY g ORDER BY id) - SUM(p) OVER (PARTITION BY g ORDER BY id) AS wu " +
            "FROM SRC",
          "WINDOW_PARTITION",
          true
        )
      )
    )
  }

  it("keeps a difference of rows whose common type has 38 digits at Spark's type") {
    check(
      "rw",
      ansi = false,
      Seq(
        ("dr", "SELECT id, g, x - y AS d FROM SRC", projected, true),
        ("sm", "SELECT g, SUM(x - y) AS s FROM SRC GROUP BY g", grouped, false),
        ("wh", "SELECT id, g FROM SRC WHERE x - y > 0", projected, false)
      )
    )
  }

  it("keeps differences the native types would widen at Spark's type") {
    check(
      "wd",
      ansi = false,
      Seq(
        ("mm", "SELECT g, MAX(e) - MIN(p) AS d, SUM(e - p) AS s FROM SRC GROUP BY g", grouped, true),
        ("ep", "SELECT id, g, e - p AS d, m + c AS o FROM SRC", projected, false),
        ("lo", "SELECT g, MAX(m) - MIN(c) AS d, SUM(m) + SUM(c) AS o FROM SRC GROUP BY g", recompute, false),
        (
          "wx",
          "SELECT g, id, MAX(e) OVER (PARTITION BY g) - MIN(p) OVER (PARTITION BY g) AS w FROM SRC",
          "WINDOW_PARTITION",
          false
        )
      )
    )
  }

  // The native compiler relates the HAVING to the output it repeats, so that output keeps the native type.
  private val widenedHaving = "SELECT g, MAX(e) - MIN(p) AS d FROM SRC GROUP BY g HAVING MAX(e) - MIN(p) > 0"

  it("keeps the marker of every output a HAVING over other aggregates neither reads nor repeats") {
    check(
      "ho",
      ansi = false,
      Seq(
        (
          "hc",
          "SELECT g, SUM(e) - SUM(p) AS u, COUNT(*) AS n FROM SRC GROUP BY g HAVING COUNT(*) >= 1",
          "AGGREGATE_HAVING",
          true
        ),
        (
          "od",
          "SELECT g, SUM(e) - SUM(p) AS u, SUM(e) AS se FROM SRC GROUP BY g HAVING SUM(e) > 0",
          "AGGREGATE_HAVING",
          true
        ),
        (
          "hs",
          "SELECT g, SUM(e - p) AS s, COUNT(*) AS n FROM SRC GROUP BY g HAVING COUNT(*) >= 1",
          "AGGREGATE_HAVING",
          true
        ),
        (
          "hm",
          "SELECT g, MAX(e) - MIN(p) AS d, COUNT(*) AS n FROM SRC GROUP BY g HAVING COUNT(*) >= 1",
          recompute,
          true
        )
      )
    )
  }

  it("keeps the refresh type and rows of a HAVING over a difference the native types would widen") {
    check("hw", ansi = false, Seq(("hw", widenedHaving, recompute, false)), types = false)
  }

  // TODO: #411 -- a marker the native compiler relates to the HAVING would store Spark's type.
  ignore("keeps an output a HAVING repeats at Spark's type where the native types would widen it") {
    check("hx", ansi = false, Seq(("hx", widenedHaving, recompute, false)))
  }

  it("keeps sums and differences the native types already compute as Spark does") {
    check(
      "ct",
      ansi = false,
      Seq(
        (
          "ag",
          "SELECT g, SUM(e) - SUM(f) AS s, SUM(q) - SUM(e) AS z, (SUM(e) - SUM(p)) * 2 AS t FROM SRC GROUP BY g",
          grouped,
          true
        )
      )
    )
  }

  it("recomputes in full a view whose HAVING reads or repeats such a difference, which INCREMENTAL STRICT refuses") {
    spark.conf.set("spark.sql.ansi.enabled", "false")
    val src = "dms_hv_src"
    sql(
      s"CREATE TABLE $src (id INT, g STRING, e DECIMAL(20,10), f DECIMAL(20,10), p DECIMAL(18,8), q DECIMAL(38,18), " +
        "r DECIMAL(12,10), i INT, n BIGINT, m DECIMAL(18,2), c DECIMAL(20,4), x DECIMAL(37,10), y DECIMAL(27,8)) " +
        "USING DELTA"
    )
    sql(s"INSERT INTO $src VALUES ${initial.mkString(", ")}")
    // The HAVING repeats the output, which the native compiler would keep a fractional digit short (#411).
    val query = s"SELECT g, SUM(e) - SUM(p) AS u FROM $src GROUP BY g HAVING SUM(e) - SUM(p) > 0"
    def create(mv: String, policy: String): Unit =
      sql(
        s"CREATE MATERIALIZED VIEW $mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
          s"REFRESH POLICY $policy AS $query"
      )
    val refused = intercept[AnalysisException](create("dms_hv_s", "INCREMENTAL STRICT"))
    refused.getMessage should include("decimal_having_rounded")
    refused.getMessage should include("#411")
    // So does one that reads the output by name, or one that repeats an output the native types widen beside it.
    Seq(
      "al" -> s"SELECT g, SUM(e) - SUM(p) AS u FROM $src GROUP BY g HAVING u > 0",
      "tw" -> s"SELECT g, SUM(e) - SUM(p) AS u, MAX(e) - MIN(p) AS d FROM $src GROUP BY g HAVING MAX(e) - MIN(p) > 0"
    ).foreach { case (code, sibling) =>
      def sole(mv: String, policy: String): Unit =
        sql(
          s"CREATE MATERIALIZED VIEW $mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
            s"REFRESH POLICY $policy AS $sibling"
        )
      intercept[AnalysisException](sole(s"dms_hv_${code}_s", "INCREMENTAL STRICT")).getMessage should include(
        "decimal_having_rounded"
      )
      sole(s"dms_hv_${code}_a", "AUTO")
      MvCatalog
        .lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(s"dms_hv_${code}_a"))
        .get
        .refreshTypeName shouldBe "FULL_REFRESH"
      sameRows(spark.table(s"dms_hv_${code}_a"), spark.sql(sibling))
    }
    create("dms_hv_a", "AUTO")
    MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier("dms_hv_a")).get.refreshTypeName shouldBe
      "FULL_REFRESH"
    sameRows(spark.table("dms_hv_a"), spark.sql(query))
    rounds.zipWithIndex.foreach { case (statement, round) =>
      sql(statement.replace("SRC", src))
      sql(s"REFRESH MATERIALIZED VIEW dms_hv_a EXPECT QUERY HASH '$hash' IF EXISTS").collect()
      withClue(s"round ${round + 1}: ")(sameRows(spark.table("dms_hv_a"), spark.sql(query)))
    }
  }
}

class DecimalMixedScaleSpec extends DecimalMixedScaleScenarios("decimal-mixed-scale") with InterceptMode

class DecimalMixedScaleCdfSpec extends DecimalMixedScaleScenarios("decimal-mixed-scale") with CdfMode
