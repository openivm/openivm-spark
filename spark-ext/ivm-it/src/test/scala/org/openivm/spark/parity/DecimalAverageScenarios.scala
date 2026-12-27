package org.openivm.spark.parity

import org.openivm.spark.commands.MaterializedViewLifecycle
import org.openivm.spark.common.{FeatureGate, MvCatalog}
import org.openivm.spark.parity.DecimalAverageScenarios.Shape
import org.openivm.spark.parity.base.{IvmParityMode, IvmParitySpecBase}

object DecimalAverageScenarios {

  /** A view over `SRC` and `LKP`, the type it compiles to, and a view over it, with `MV` naming the view. */
  final case class Shape(name: String, select: String, refreshType: String, child: Option[String] = None)
}

/** A view maintains AVG over a DECIMAL argument as Spark computes it, in Spark's result type and rounding (#343).
  * OpenIVM derived the average from its running sum and count in DOUBLE, which differs from Spark once the average
  * needs 17 or more significant digits. The groups hold values around 10^8 to 10^14 in DECIMAL(18,2), (38,2),
  * (38,6) and (20,0); DOUBLE and integer averages keep their DOUBLE arithmetic.
  */
abstract class DecimalAverageScenarios extends IvmParitySpecBase("decimal-average") {
  self: IvmParityMode =>

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    FeatureGate.StatePathKey             -> s"$warehouseDir/state"
  )

  private val hash = "0123456789abcdef0123456789abcdef"

  private def row(id: Int, k: Int, step: Int, flag: Int): String = {
    val m = BigDecimal(10).pow(k)
    s"($id, 'e$k', $flag, ${m + BigDecimal(step) / 100}, ${m + BigDecimal(step) / 100}, " +
      s"${m + BigDecimal(step) / 1000000}, ${m + step}, ${flag * 0.25})"
  }

  // Rows added to every group and others updated; a group deleted, a new one with a NULL argument and every argument
  // of another group NULL; the groups the scalar views read deleted; and rows inserted again.
  private val rounds = Seq(
    Seq(
      "INSERT INTO SRC SELECT id + 100, g, k, d18 + 0.03, d38 + 0.03, d386 + 0.000003, d20 + 3, x FROM SRC " +
        "WHERE id % 10 = 0",
      "UPDATE SRC SET d18 = d18 + 0.01, d38 = d38 + 0.01, d386 = d386 + 0.000001, d20 = d20 + 1 WHERE id % 10 = 1"
    ),
    Seq(
      "DELETE FROM SRC WHERE g = 'e8'",
      s"INSERT INTO SRC VALUES ${row(90, 13, 1, 0)}, (91, 'e13', 1, NULL, NULL, NULL, NULL, NULL)",
      "UPDATE SRC SET d18 = NULL, d38 = NULL, d386 = NULL, d20 = NULL, x = NULL WHERE g = 'e12'"
    ),
    Seq("DELETE FROM SRC WHERE g IN ('e13', 'e14')"),
    Seq(s"INSERT INTO SRC VALUES ${row(92, 8, 3, 0)}, ${row(93, 14, 3, 1)}, ${row(94, 14, 2, 0)}")
  )

  private def create(view: String, policy: String, query: String): Unit =
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
        s"REFRESH POLICY $policy AS $query"
    )

  private def refresh(view: String): String =
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head().getAs[String]("outcome")

  /** The view stores each column in the type of its definition, a DECIMAL average included. */
  private def storesSparkTypes(view: String, query: String): Unit = {
    val stored = spark.read.format("delta").load(mvDataLocation(view)).schema
    spark.sql(query).schema.fields.foreach { field =>
      withClue(s"$view.${field.name}: ")(stored(field.name).dataType shouldBe field.dataType)
    }
  }

  private def maintain(prefix: String, policy: String, shapes: Seq[Shape], changes: Seq[Seq[String]] = rounds): Unit = {
    val (src, lkp)                  = (s"${prefix}_src", s"${prefix}_lkp")
    def over(query: String): String = query.replace("SRC", src).replace("LKP", lkp)
    sql(
      s"CREATE TABLE $src (id INT, g STRING, k INT, d18 DECIMAL(18,2), d38 DECIMAL(38,2), d386 DECIMAL(38,6), " +
        "d20 DECIMAL(20,0), x DOUBLE) USING DELTA"
    )
    sql(s"CREATE TABLE $lkp (g STRING, tag STRING) USING DELTA")
    val seeded = for {
      (k, group)  <- Seq(8, 10, 12, 14).zipWithIndex
      (step, pos) <- Seq(1, 1, 2).zipWithIndex
    } yield row(group * 10 + pos, k, step, pos % 2)
    sql(s"INSERT INTO $src VALUES ${seeded.mkString(", ")}")
    sql(s"INSERT INTO $lkp VALUES ('e8', 't1'), ('e10', 't1'), ('e12', 't2'), ('e13', 't2'), ('e14', 't3')")

    shapes.foreach { shape =>
      val view = s"${prefix}_${shape.name}"
      create(view, policy, over(shape.select))
      MvCatalog
        .lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view))
        .get
        .refreshTypeName shouldBe shape.refreshType
      shape.child.foreach(child => create(s"${view}_child", policy, child.replace("MV", view)))
      storesSparkTypes(view, over(shape.select))
      assertMvCorrect(view, over(shape.select))
    }
    changes.zipWithIndex.foreach { case (statements, round) =>
      statements.foreach(statement => sql(over(statement)))
      shapes.foreach { shape =>
        val view = s"${prefix}_${shape.name}"
        withClue(s"$view round ${round + 1}: ") {
          refresh(view) shouldBe "incremental_executed"
          assertMvCorrect(view, over(shape.select))
        }
        shape.child.foreach { child =>
          withClue(s"${view}_child round ${round + 1}: ") {
            Set("incremental_executed", "no_pending_deltas", "cdf_net_zero_skip") should contain(
              refresh(s"${view}_child")
            )
            assertMvCorrect(s"${view}_child", child.replace("MV", s"(${over(shape.select)}) AS q"))
          }
        }
      }
    }
    shapes.foreach(shape => storesSparkTypes(s"${prefix}_${shape.name}", over(shape.select)))
  }

  private val grouped = Shape(
    "grouped",
    "SELECT g, AVG(d18) AS a18, AVG(d38) AS a38, AVG(d386) AS a386, AVG(d20) AS a20, AVG(x) AS ax, AVG(k) AS ak, " +
      "COUNT(*) AS n FROM SRC GROUP BY g",
    "AGGREGATE_GROUP",
    Some("SELECT g, a18, a386 FROM MV")
  )

  Seq("AUTO" -> "dav_a", "INCREMENTAL STRICT" -> "dav_s").foreach { case (policy, prefix) =>
    it(s"maintains grouped DECIMAL averages as Spark computes them ($policy)") {
      maintain(
        prefix,
        policy,
        Seq(
          grouped,
          Shape("extreme", "SELECT g, MAX(d18) AS hi, AVG(d18) AS a18 FROM SRC GROUP BY g", "AGGREGATE_GROUP"),
          Shape(
            "having",
            "SELECT g, AVG(d38) AS a38, COUNT(*) AS n FROM SRC GROUP BY g HAVING COUNT(*) > 1",
            "AGGREGATE_HAVING"
          ),
          Shape(
            "distinct",
            "SELECT g, AVG(d18) AS a18, COUNT(DISTINCT k) AS dk FROM SRC GROUP BY g",
            "GROUP_RECOMPUTE"
          ),
          Shape(
            "joined",
            "SELECT l.tag, AVG(s.d18) AS a18, AVG(s.d20) AS a20 FROM SRC s JOIN LKP l ON s.g = l.g GROUP BY l.tag",
            "AGGREGATE_GROUP"
          )
        )
      )
    }

    it(s"maintains scalar DECIMAL averages as Spark computes them ($policy)") {
      maintain(
        s"${prefix}_scalar",
        policy,
        Seq(
          Shape(
            "scalar",
            "SELECT AVG(d18) AS a18, AVG(d38) AS a38, AVG(d386) AS a386, AVG(d20) AS a20, COUNT(*) AS n FROM SRC " +
              "WHERE g IN ('e13', 'e14')",
            "SIMPLE_AGGREGATE",
            Some("SELECT a18, a20, n FROM MV")
          ),
          Shape(
            "lowest",
            "SELECT MIN(d386) AS lo, AVG(d386) AS a386 FROM SRC WHERE g IN ('e13', 'e14')",
            "SIMPLE_AGGREGATE"
          ),
          Shape("total", "SELECT AVG(d20) AS a20, AVG(x) AS ax FROM SRC", "SIMPLE_AGGREGATE")
        )
      )
    }
  }

  it("keeps DECIMAL averages exact through REFRESH POLICY FULL and back to AUTO") {
    val (prefix, view) = ("dav_p", "dav_p_grouped")
    val select         = grouped.select.replace("SRC", s"${prefix}_src")
    maintain(prefix, "AUTO", Seq(grouped.copy(child = None)), rounds.take(1))
    sql(s"ALTER MATERIALIZED VIEW $view SET REFRESH POLICY FULL")
    sql(s"INSERT INTO ${prefix}_src VALUES ${row(95, 10, 5, 1)}")
    refresh(view) shouldBe "full_refresh_executed"
    assertMvCorrect(view, select)
    sql(s"ALTER MATERIALIZED VIEW $view SET REFRESH POLICY AUTO")
    sql(s"INSERT INTO ${prefix}_src VALUES ${row(96, 12, 7, 0)}")
    Set("incremental_executed", "full_refresh_executed") should contain(refresh(view))
    assertMvCorrect(view, select)
    rounds(1).foreach(statement => sql(statement.replace("SRC", s"${prefix}_src")))
    refresh(view) shouldBe "incremental_executed"
    assertMvCorrect(view, select)
    storesSparkTypes(view, select)
  }

  // Spark's AVG of a DECIMAL with any scale from 34 to 38 is DECIMAL(38,38), and its SUM keeps the scale.
  private val saturated = Seq(("s34", 38, 34), ("s35", 38, 35), ("t35", 35, 35), ("s36", 37, 36), ("s38", 38, 38))

  /** A row of group `g` with `whole` plus `units` of the last digit of each saturated column. */
  private def tinyRow(id: Int, g: String, whole: String, units: Long): String =
    saturated
      .map { case (_, precision, scale) =>
        val value = new java.math.BigDecimal(whole).add(java.math.BigDecimal.valueOf(units, scale))
        s"CAST('${value.toPlainString}' AS DECIMAL($precision,$scale))"
      }
      .mkString(s"($id, '$g', ", ", ", ")")

  /** Views of `policy` that sum and average values at the 34/35 boundary, 1e-34 and 1e-35, inserted and deleted. Each
    * hidden sum keeps its column's scale. Only an AUTO view reads the DECIMAL(38,38) column: its sums have no exact
    * form for a deleted value or for two non-zero values, so that view may recompute instead.
    */
  private def maintainSaturated(prefix: String, policy: String): Unit = {
    val src     = s"${prefix}_src"
    val scales  = saturated.map { case (column, _, scale) => column -> scale }.toMap
    val columns = saturated.map { case (column, precision, scale) => s"$column DECIMAL($precision,$scale)" }
    sql(s"CREATE TABLE $src (id INT, g STRING, ${columns.mkString(", ")}) USING DELTA")
    val seed = Seq(tinyRow(1, "a", "1E-34", 1), tinyRow(2, "a", "1E-34", 2), tinyRow(3, "b", "0", 1))
    sql(s"INSERT INTO $src VALUES ${seed.mkString(", ")}")
    val narrower = Seq("s34", "s35", "t35", "s36")
    val views = Seq(("g", narrower, true), ("c", narrower, false)) ++
      (if (policy == "AUTO") Seq(("x", Seq("s38"), true)) else Nil)
    def select(averaged: Seq[String], grouped: Boolean): String =
      s"SELECT ${if (grouped) "g, " else ""}${averaged.map(c => s"AVG($c) AS a_$c, SUM($c) AS u_$c").mkString(", ")}, " +
        s"COUNT(*) AS n " +
        s"FROM $src${if (grouped) " GROUP BY g" else ""}"
    def storesSums(view: String, averaged: Seq[String]): Unit = {
      val stored = spark.read.format("delta").load(mvDataLocation(view)).schema
      averaged.foreach { c =>
        withClue(s"$view.openivm_sum_a_$c: ") {
          stored(s"openivm_sum_a_$c").dataType.sql shouldBe s"DECIMAL(38,${scales(c)})"
        }
      }
    }
    views.foreach { case (code, averaged, grouped) =>
      val view = s"${prefix}_$code"
      create(view, policy, select(averaged, grouped))
      MvCatalog
        .lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view))
        .get
        .refreshTypeName shouldBe (if (grouped) "AGGREGATE_GROUP" else "SIMPLE_AGGREGATE")
      storesSparkTypes(view, select(averaged, grouped))
      storesSums(view, averaged)
      assertMvCorrect(view, select(averaged, grouped))
    }
    Seq(
      Seq(s"INSERT INTO $src VALUES ${tinyRow(4, "a", "0", 1)}, ${tinyRow(5, "b", "1E-34", 0)}"),
      Seq(s"DELETE FROM $src WHERE id = 1"),
      Seq(s"DELETE FROM $src WHERE g = 'b'", s"INSERT INTO $src VALUES ${tinyRow(6, "c", "0", 1)}"),
      Seq(s"DELETE FROM $src WHERE id = 4", s"INSERT INTO $src VALUES ${tinyRow(7, "c", "1E-34", 3)}")
    ).zipWithIndex.foreach { case (statements, round) =>
      statements.foreach(statement => sql(statement))
      views.foreach { case (code, averaged, grouped) =>
        val view = s"${prefix}_$code"
        withClue(s"$view round ${round + 1}: ") {
          val outcomes =
            if (averaged.contains("s38")) Set("incremental_executed", "full_refresh_executed")
            else Set("incremental_executed")
          outcomes should contain(refresh(view))
          assertMvCorrect(view, select(averaged, grouped))
        }
      }
    }
    views.foreach { case (code, averaged, grouped) =>
      storesSparkTypes(s"${prefix}_$code", select(averaged, grouped))
      storesSums(s"${prefix}_$code", averaged)
    }
  }

  Seq("AUTO" -> "dav_t", "INCREMENTAL STRICT" -> "dav_u").foreach { case (policy, prefix) =>
    it(s"keeps DECIMAL sums and averages that Spark's AVG saturates at DECIMAL(38,38) exact ($policy)") {
      maintainSaturated(prefix, policy)
    }
  }
}
