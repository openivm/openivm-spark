package org.openivm.spark.parity

import org.apache.spark.sql.DataFrame
import org.openivm.spark.commands.MaterializedViewLifecycle
import org.openivm.spark.common.{DecimalSumOverflowException, FeatureGate, MvCatalog}
import org.openivm.spark.parity.DecimalScaleRefreshScenarios.{Column, View}
import org.openivm.spark.parity.base.{CdfMode, InterceptMode, IvmParityMode, IvmParitySpecBase}

import scala.util.Try

private object DecimalScaleRefreshScenarios {

  /** A DECIMAL type with more fractional digits than the 6 Spark keeps when it rounds a result to fit 38 digits. */
  final case class Column(precision: Int, scale: Int) {
    def sql: String = s"DECIMAL($precision,$scale)"

    /** `whole` cut to the type's scale, plus `units` of its last digit. */
    def literal(whole: String, units: Long = 0L): String = {
      val value = new java.math.BigDecimal(whole)
        .setScale(scale, java.math.RoundingMode.DOWN)
        .add(java.math.BigDecimal.valueOf(units, scale))
      s"CAST('${value.toPlainString}' AS $sql)"
    }
  }

  /** A view's query over SRC, and the DECIMAL AVG it stores as a DOUBLE from a sum and count it keeps. */
  final case class View(code: String, select: String, grouped: Boolean, average: Option[String])
}

/** A DECIMAL SUM or AVG with more than 6 fractional digits stays exact across incremental refreshes (#345). Spark keeps
  * a DECIMAL result's integer digits and rounds its fraction, to as few as 6 digits, when the result would need more
  * than 38: `openivm_multiplicity * s` over a view delta's DECIMAL(28,8) is DECIMAL(38,7), and the stored sum plus a
  * batch's is DECIMAL(38,6), so each refresh rounded the whole stored sum where the query's SUM is exact, and a later
  * change smaller than half its last kept digit vanished. Each refresh of an AUTO and an INCREMENTAL STRICT view
  * applies its changes in one commit and stores what the query returns, an AVG through the sum and count it divides.
  * Past 10^(37 - scale) an addition is exact when Spark's rounding keeps every digit, and the refresh recomputes, or
  * STRICT refuses, when it would not.
  */
abstract class DecimalScaleRefreshScenarios(name: String) extends IvmParitySpecBase(name) {
  self: IvmParityMode =>

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    FeatureGate.StatePathKey             -> s"$warehouseDir/state"
  )

  private val hash = "0123456789abcdef0123456789abcdef"

  private val scalar = View("c", "SELECT COUNT(*) AS n, SUM(m) AS s, AVG(m) AS a FROM SRC", grouped = false, Some("a"))
  private val grouped =
    View("g", "SELECT g, COUNT(*) AS n, SUM(m) AS s, AVG(m) AS a FROM SRC GROUP BY g", true, Some("a"))
  private val scalarFloat =
    View("cf", "SELECT COUNT(*) AS n, SUM(m) AS s, AVG(f) AS fa FROM SRC", grouped = false, None)
  private val groupedFloat =
    View("gf", "SELECT g, COUNT(*) AS n, SUM(m) AS s, AVG(m) AS a, SUM(f) AS fs FROM SRC GROUP BY g", true, Some("a"))
  private val scalarSum = View("cs", "SELECT COUNT(*) AS n, SUM(m) AS s FROM SRC", grouped = false, None)

  private sealed trait Expect
  private case object Applied    extends Expect
  private case object Recomputed extends Expect
  private case object Refused    extends Expect

  private def sameRows(actual: DataFrame, expected: DataFrame): Unit = {
    actual.exceptAll(expected).count() shouldBe 0L
    expected.exceptAll(actual).count() shouldBe 0L
  }

  /** The view holds what its query returns, and an AVG's stored sum and count what the query's SUM and COUNT do. */
  private def exact(mv: String, view: View, src: String): Unit = {
    def visible(rows: DataFrame) = view.average.fold(rows)(rows.drop(_))
    sameRows(visible(spark.table(mv)), visible(spark.sql(view.select.replace("SRC", src))))
    view.average.foreach { a =>
      val keys   = if (view.grouped) Seq("g") else Nil
      val stored = Seq(s"openivm_count_$a", s"CASE WHEN openivm_count_$a <> 0 THEN openivm_sum_$a END")
      sameRows(
        spark.read.format("delta").load(mvDataLocation(mv)).selectExpr(keys ++ stored: _*),
        spark.sql(
          s"SELECT ${(keys :+ "COUNT(m)" :+ "SUM(m)").mkString(", ")} FROM $src" + keys.map(" GROUP BY " + _).mkString
        )
      )
    }
  }

  /** @param rounds each round's statements and what the refresh of each AUTO and each INCREMENTAL STRICT view does */
  private def check(
      tag: String,
      views: Seq[View],
      column: Column,
      ansi: Boolean,
      initial: String,
      rounds: Seq[(Seq[String], Expect, Expect)]
  ): Unit = {
    spark.conf.set("spark.sql.ansi.enabled", ansi.toString)
    val src = s"dsr_${tag}_src"
    sql(s"CREATE TABLE $src (id INT, g STRING, m ${column.sql}, f DOUBLE) USING DELTA")
    sql(initial.replace("SRC", src))
    val created = for (view <- views; (policy, suffix) <- Seq("AUTO" -> "a", "INCREMENTAL STRICT" -> "s")) yield {
      val mv     = s"dsr_${tag}_${view.code}_$suffix"
      val select = view.select.replace("SRC", src)
      sql(
        s"CREATE MATERIALIZED VIEW $mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
          s"REFRESH POLICY $policy AS $select"
      )
      MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(mv)).get.refreshTypeName shouldBe
        (if (view.grouped) "AGGREGATE_GROUP" else "SIMPLE_AGGREGATE")
      spark.table(mv).schema("s").dataType shouldBe spark.sql(select).schema("s").dataType
      exact(mv, view, src)
      (mv, view, suffix == "s")
    }

    rounds.zipWithIndex.foreach { case ((statements, auto, strict), round) =>
      statements.foreach(statement => sql(statement.replace("SRC", src)))
      created.foreach { case (mv, view, isStrict) =>
        withClue(s"$mv round ${round + 1}: ") {
          val expect = if (isStrict) strict else auto
          val start  = mvDataVersion(mv)
          val result = Try(sql(s"REFRESH MATERIALIZED VIEW $mv EXPECT QUERY HASH '$hash' IF EXISTS").head())
          val end    = mvDataVersion(mv)
          expect match {
            case Refused =>
              result.failed.get shouldBe a[DecimalSumOverflowException]
              end shouldBe start
            case _ =>
              val outcome = if (expect == Applied) "incremental_executed" else "full_refresh_executed"
              (result.get.getAs[String]("outcome"), end) shouldBe ((outcome, start + 1))
              exact(mv, view, src)
          }
        }
      }
    }
  }

  private def initial(column: Column) =
    s"INSERT INTO SRC VALUES (1, 'a', ${column.literal("0.123456789012345678")}, 0.1), " +
      s"(2, 'a', ${column.literal("1", 1)}, 0.2), (3, 'b', ${column.literal("2.5")}, 0.3)"

  // Changes of a few units of the last digit after the sums hold every digit, 30 equal rows the view delta counts
  // once with a multiplicity of 30 and an UPDATE of all of them, a new group, a group deleted, and every row deleted
  // and inserted again.
  private def rounds(column: Column) = {
    def value(whole: String, units: Long = 0L) = column.literal(whole, units)
    Seq(
      Seq(
        s"INSERT INTO SRC VALUES (4, 'a', ${value("0", 3)}, 0.4), (5, 'b', ${value("0.333333333333333333")}, 0.5)",
        s"INSERT INTO SRC SELECT CAST(id AS INT), 'a', ${value("0.777777777777777777")}, 0.25 FROM range(100, 130)"
      ),
      Seq(
        s"UPDATE SRC SET m = ${value("0.123456789012345678", 7)} WHERE id = 1",
        s"UPDATE SRC SET m = ${value("0.555555555555555555")}, f = 0.125 WHERE id >= 100"
      ),
      Seq(
        "DELETE FROM SRC WHERE id IN (2, 100, 101) OR g = 'b'",
        s"INSERT INTO SRC VALUES (6, 'c', ${value("123456789.987654321987654321")}, 1.5), (7, 'c', ${value("0", -9)}, 2.5)"
      ),
      Seq("DELETE FROM SRC"),
      Seq(s"INSERT INTO SRC VALUES (8, 'b', ${value("0", 1)}, 0.75), (9, 'a', ${value("4.000000000000000004")}, 1)")
    ).map(statements => (statements, Applied, Applied))
  }

  for (
    (column, ansi) <- Seq(
      Column(18, 8)  -> false,
      Column(18, 8)  -> true,
      Column(28, 8)  -> true,
      Column(38, 18) -> false,
      Column(38, 18) -> true
    )
  )
    it(s"keeps a scalar and a grouped SUM and AVG of ${column.sql} exact with spark.sql.ansi.enabled=$ansi") {
      val tag = s"${column.precision}_${column.scale}_${if (ansi) "a" else "n"}"
      check(tag, Seq(scalar, grouped), column, ansi, initial(column), rounds(column))
    }

  it("keeps a DECIMAL(38,7) SUM and AVG beside a DOUBLE SUM, which a floating-point repair recomputes, exact") {
    val column = Column(38, 7)
    check("fl_g", Seq(groupedFloat), column, ansi = true, initial(column), rounds(column))
  }

  it("keeps a DECIMAL(30,12) SUM beside a DOUBLE AVG, which a floating-point repair recomputes, exact") {
    val column = Column(30, 12)
    check("fl_c", Seq(scalarFloat), column, ansi = false, initial(column), rounds(column))
  }

  it("keeps a DECIMAL(38,18) sum past 1e19 exact, and recomputes it when an addition would round its last digit") {
    def value(whole: String, units: Long = 0L) = Column(38, 18).literal(whole, units)
    check(
      "top",
      Seq(scalarSum),
      Column(38, 18),
      ansi = true,
      s"INSERT INTO SRC VALUES (1, 'a', ${value("6000000000000000000", 1)}, 0), (2, 'a', ${value("1")}, 0)",
      Seq(
        (Seq(s"INSERT INTO SRC VALUES (3, 'a', ${value("5000000000000000000")}, 0)"), Applied, Applied),
        (Seq(s"INSERT INTO SRC VALUES (4, 'a', ${value("1")}, 0)"), Recomputed, Refused),
        (Seq("DELETE FROM SRC WHERE id = 1"), Applied, Applied),
        (
          Seq(s"INSERT INTO SRC VALUES (5, 'a', ${value("9000000000000000000")}, 0), (6, 'a', ${value("0", 1)}, 0)"),
          Applied,
          Applied
        )
      )
    )
  }
}

class DecimalScaleRefreshSpec extends DecimalScaleRefreshScenarios("decimal-scale-refresh") with InterceptMode

class DecimalScaleRefreshCdfSpec extends DecimalScaleRefreshScenarios("decimal-scale-refresh") with CdfMode
