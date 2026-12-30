package org.openivm.spark.parity

import org.apache.spark.sql.DataFrame
import org.openivm.spark.commands.MaterializedViewLifecycle
import org.openivm.spark.common.{ChangeFeedMode, DecimalSumOverflowException, FeatureGate, MvCatalog}
import org.openivm.spark.parity.DecimalOverflowRefreshScenarios.Column
import org.openivm.spark.parity.base.{CdfMode, InterceptMode, IvmParityMode, IvmParitySpecBase}

import scala.util.Try

private object DecimalOverflowRefreshScenarios {

  /** A column type and a value of it: 10,000 rows of the value sum within the type's range and 12,000 do not, and
    * every average stays exact in the DOUBLE an AVG of a DECIMAL is stored as.
    */
  final case class Column(sql: String, value: String, code: String)
}

/** A DECIMAL SUM or AVG whose sum passes its type's range stays exact (#342). With spark.sql.ansi.enabled=false the
  * query returns NULL while the sum is out of range and the exact sum once it is back, where the refresh stored the
  * old sum, or a sum restarted from NULL, silently. An AUTO view recomputes in one commit when a sum overflows or an
  * overflow left it unknown, and applies its changes again once it is back; INCREMENTAL STRICT refuses with a typed
  * error and keeps its rows. With ANSI on, a refresh fails where the query fails.
  */
abstract class DecimalOverflowRefreshScenarios(name: String) extends IvmParitySpecBase(name) {
  self: IvmParityMode =>

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    FeatureGate.StatePathKey             -> s"$warehouseDir/state"
  )

  private val hash = "0123456789abcdef0123456789abcdef"

  private val columns = Seq(
    Column("DECIMAL(38,2)", "90000000000000000000000000000000", "w"), // 9e31; a SUM passes 1e36
    Column("DECIMAL(38,18)", "9000000000000000", "m")                 // 9e15; a SUM passes 1e20
  )

  private sealed trait Expect
  private case object Recomputed extends Expect
  private case object Applied    extends Expect
  private case object Quiet      extends Expect
  private case object Refused    extends Expect
  private case object Failed     extends Expect

  private def sameRows(actual: DataFrame, expected: DataFrame): Unit = {
    actual.exceptAll(expected).count() shouldBe 0L
    expected.exceptAll(actual).count() shouldBe 0L
  }

  private def overflowed(error: Throwable): Boolean =
    Iterator.iterate(error)(_.getCause).takeWhile(_ != null).take(32).exists { e =>
      Option(e.getMessage).exists(m => Seq("ARITHMETIC_OVERFLOW", "NUMERIC_VALUE_OUT_OF_RANGE").exists(m.contains))
    }

  /** @param rounds each round's statements and what the AUTO and the INCREMENTAL STRICT view's refresh does */
  private def check(
      tag: String,
      column: Column,
      grouped: Boolean,
      ansi: Boolean,
      initialRows: Int,
      rounds: Seq[(Seq[String], Expect, Expect)]
  ): Unit = {
    spark.conf.set("spark.sql.ansi.enabled", ansi.toString)
    val src = s"dor_${tag}_src"
    sql(s"CREATE TABLE $src (id INT, g STRING, m ${column.sql}) USING DELTA")
    sql(insert(column, 1, initialRows + 1).replace("SRC", src))
    if (grouped) sql(s"INSERT INTO $src VALUES (900001, 'b', 1.00)")
    val select =
      if (grouped) s"SELECT g, COUNT(*) AS n, SUM(m) AS s, AVG(m) AS a FROM $src GROUP BY g"
      else s"SELECT COUNT(*) AS n, SUM(m) AS s, AVG(m) AS a FROM $src"
    val views = Seq("AUTO" -> s"dor_${tag}_a", "INCREMENTAL STRICT" -> s"dor_${tag}_s").map { case (policy, mv) =>
      sql(
        s"CREATE MATERIALIZED VIEW $mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
          s"REFRESH POLICY $policy AS $select"
      )
      MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(mv)).get.refreshTypeName shouldBe
        (if (grouped) "AGGREGATE_GROUP" else "SIMPLE_AGGREGATE")
      sameRows(spark.table(mv), spark.sql(select))
      mv
    }

    rounds.zipWithIndex.foreach { case ((statements, auto, strict), round) =>
      statements.foreach(statement => sql(statement.replace("SRC", src)))
      views.zip(Seq(auto, strict)).foreach { case (mv, expect) =>
        withClue(s"$mv round ${round + 1}: ") {
          val start  = mvDataVersion(mv)
          val result = Try(sql(s"REFRESH MATERIALIZED VIEW $mv EXPECT QUERY HASH '$hash' IF EXISTS").head())
          val end    = mvDataVersion(mv)
          expect match {
            case Refused =>
              result.failed.get shouldBe a[DecimalSumOverflowException]
              end shouldBe start
            case Failed =>
              val error = result.failed.get
              error should not be a[DecimalSumOverflowException]
              overflowed(error) shouldBe true
              Try(spark.sql(select).collect()).isFailure shouldBe true
              end shouldBe start
            case _ =>
              val outcome = result.get.getAs[String]("outcome")
              expect match {
                case Recomputed => (outcome, end) shouldBe (("full_refresh_executed", start + 1))
                case Applied    => (outcome, end) shouldBe (("incremental_executed", start + 1))
                case _ =>
                  val expected =
                    if (changeFeedMode == ChangeFeedMode.Intercept) "runtime_empty_delta_skip" else "cdf_net_zero_skip"
                  (outcome, end) shouldBe ((expected, start))
              }
              sameRows(spark.table(mv), spark.sql(select))
          }
        }
      }
    }
  }

  private def insert(column: Column, from: Int, until: Int) =
    s"INSERT INTO SRC SELECT CAST(id AS INT), 'a', CAST('${column.value}' AS ${column.sql}) FROM range($from, $until)"
  private val later = "INSERT INTO SRC VALUES (900002, 'c', 2.00)"

  // A batch of 2,000 more rows passes the range, deleting 3,000 brings the sum back, a batch of 12,000 overflows on
  // its own, and deleting it brings the sum back again.
  private def overflowRounds(column: Column, grouped: Boolean, ansi: Boolean) = {
    val (overflow, back) =
      if (ansi) (Failed -> Failed, Applied -> Applied) else (Recomputed -> Refused, Recomputed -> Applied)
    Seq(
      (Seq(insert(column, 10001, 12001)), overflow._1, overflow._2),
      (Seq("DELETE FROM SRC WHERE id <= 3000"), back._1, back._2),
      (Seq(insert(column, 20001, 32001)), overflow._1, overflow._2),
      (Seq("DELETE FROM SRC WHERE id > 20000 AND id < 900000"), if (ansi) Quiet else Recomputed, Quiet),
      (insert(column, 40001, 40002) +: (if (grouped) Seq(later) else Nil), Applied, Applied)
    )
  }

  // CREATE stores the NULL the query returns for 12,000 rows; the stored sum is then unknown.
  private def createRounds(column: Column, grouped: Boolean) = Seq(
    (Seq("DELETE FROM SRC WHERE id <= 3000"), Recomputed, Refused),
    (insert(column, 40001, 40002) +: (if (grouped) Seq(later) else Nil), Applied, Refused)
  )

  for (column <- columns; grouped <- Seq(false, true)) {
    val shape = if (grouped) "grouped" else "scalar"
    val code  = column.code + (if (grouped) "g" else "s")
    // ANSI on fails where the query fails, whatever the scale; one type shows it.
    for (ansi <- if (column == columns.head) Seq(false, true) else Seq(false))
      it(s"keeps a $shape ${column.sql} SUM and AVG exact past its range with spark.sql.ansi.enabled=$ansi") {
        check(code + (if (ansi) "a" else "n"), column, grouped, ansi, 10000, overflowRounds(column, grouped, ansi))
      }
    it(s"recovers a $shape ${column.sql} sum CREATE stored as NULL after an overflow") {
      check(code + "c", column, grouped, ansi = false, 12000, createRounds(column, grouped))
    }
  }
}

class DecimalOverflowRefreshSpec extends DecimalOverflowRefreshScenarios("decimal-overflow-refresh") with InterceptMode

class DecimalOverflowRefreshCdfSpec extends DecimalOverflowRefreshScenarios("decimal-overflow-refresh") with CdfMode
