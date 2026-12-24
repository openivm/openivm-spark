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
            Set("incremental_executed", "no_pending_deltas") should contain(refresh(s"${view}_child"))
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
}
