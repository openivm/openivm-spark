package org.openivm.spark.parity

import org.openivm.spark.parity.base.{CdfMode, InterceptMode, IvmParityMode}

/** A view that compares, lists or unions a DECIMAL with an integer or another DECIMAL returns Spark's rows. Spark widens
  * such operands to one type of its own. Spark 4 keeps the integer digits and rounds the fraction past 38 digits, so
  * `w > i` over a DECIMAL(38,30) `w` and an INT `i` compares `w` rounded to 28 places; Spark 3.5 keeps the fraction, so
  * a large INT overflows to NULL. The native compiler cast the integer to the DECIMAL's own type instead: a row with
  * `w = 1e-30` and `i = 0` passed `w > i` on Spark 4.1, and a UNION ALL of `w` and `i` stored NULL for 2147483647
  * (#364). Each view keeps its incremental refresh and returns Spark's rows at CREATE and after every refresh, with
  * ANSI off, and on where Spark's own types hold every value.
  */
abstract class CompileBridgeDecimalWideningScenarios(name: String) extends CompileBridgeRefreshScenarios(name) {
  self: IvmParityMode =>

  private def modes(body: String => Unit): Unit =
    (if (spark.version.startsWith("3.")) Seq(false) else Seq(false, true)).foreach { ansi =>
      withClue(s"ANSI $ansi: ") {
        spark.conf.set("spark.sql.ansi.enabled", ansi.toString)
        body(if (ansi) "on" else "off")
      }
    }

  /** A source of DECIMALs at scales 30, 38 and 18 beside INT and BIGINT columns, and its rounds of changes. */
  private def source(prefix: String): Seq[Seq[String]] = {
    val src = s"${prefix}_src"
    sql(
      s"CREATE TABLE $src (id INT, g STRING, w DECIMAL(38,30), v DECIMAL(38,38), x DECIMAL(38,18), i INT, b BIGINT) " +
        "USING DELTA"
    )
    sql(
      s"INSERT INTO $src VALUES " +
        "(1, 'a', 0.000000000000000000000000000001, 0.12345678901234567890123456789012345678, 1.5, 0, 0), " +
        "(2, 'a', 1.000000000000000000000000000001, 0.5, 2, 1, 1), " +
        "(3, 'b', 12345678.123456789012345678901234567890, 0.99, 12345678901234567890.123456789012345678, " +
        "2147483647, 1000000000000000000), " +
        "(4, 'b', -1.5, -0.25, -3, -2147483647, -5), " +
        "(5, 'c', NULL, NULL, NULL, 46341, NULL), " +
        "(6, 'c', 0.5, 0.5, 0.5, -1, 2147483648)"
    )
    Seq(
      Seq(
        s"INSERT INTO $src VALUES (7, 'a', 0.000000000000000000000000000049, 0.00000000000000000000000000004999, " +
          "0.000000000000000049, 0, 0), (8, 'd', 12345678.999999999999999999999999999999, NULL, 7, 12345679, 9)"
      ),
      Seq(s"DELETE FROM $src WHERE id = 2", s"UPDATE $src SET i = 2147483646 WHERE id = 4"),
      Seq(s"UPDATE $src SET w = 0.000000000000000000000000000051 WHERE id = 1")
    )
  }

  it("compares a DECIMAL with an integer or another DECIMAL at Spark's type") {
    modes { mode =>
      val prefix = s"cdw_c$mode"
      val rounds = source(prefix)
      val src    = s"${prefix}_src"
      check(
        prefix,
        Seq(
          ("v1", s"SELECT id FROM $src WHERE w > i", "SIMPLE_PROJECTION"),
          ("v2", s"SELECT id FROM $src WHERE v < i OR w <= x OR w <=> b", "SIMPLE_PROJECTION"),
          ("v3", s"SELECT id, w > i AS gt, v = i AS eq, w BETWEEN i AND 2 AS bt FROM $src", "SIMPLE_PROJECTION"),
          ("v4", s"SELECT g, COUNT(*) AS n FROM $src WHERE w >= i GROUP BY g", "AGGREGATE_GROUP")
        ),
        rounds
      )
    }
  }

  it("lists a DECIMAL with integers at Spark's type") {
    modes { mode =>
      val prefix = s"cdw_l$mode"
      val rounds = source(prefix)
      check(
        prefix,
        Seq(("v1", s"SELECT id FROM ${prefix}_src WHERE w IN (0, 1) OR v IN (i, 0)", "SIMPLE_PROJECTION")),
        rounds
      )
    }
  }

  it("unions a DECIMAL with integers at Spark's type") {
    modes { mode =>
      val prefix = s"cdw_u$mode"
      val rounds = source(prefix)
      val src    = s"${prefix}_src"
      check(
        prefix,
        Seq(
          ("v1", s"SELECT id, w AS c FROM $src UNION ALL SELECT id, i AS c FROM $src", "SIMPLE_PROJECTION"),
          (
            "v2",
            s"SELECT id, v FROM $src UNION ALL SELECT id, i FROM $src UNION ALL SELECT id, b - 1 FROM $src",
            "SIMPLE_PROJECTION"
          )
        ),
        rounds
      )
    }
  }

  it("unions a DECIMAL with integers at Spark's type where a branch deduplicates the column") {
    modes { mode =>
      val prefix = s"cdw_d$mode"
      val src    = s"${prefix}_src"
      sql(s"CREATE TABLE $src (id INT, g STRING, w DECIMAL(38,30), i INT) USING DELTA")
      sql(
        s"INSERT INTO $src VALUES (1, 'a', 0.000000000000000000000000000001, 0), (2, 'a', 0.5, 2147483647), " +
          "(3, 'b', -1.5, 7)"
      )
      // Spark casts each branch after its DISTINCT: Spark 3.5 keeps one NULL per distinct INT its DECIMAL(38,30)
      // overflows, and Spark 4 one row per distinct fraction its DECIMAL(38,28) rounds to 0.
      check(
        prefix,
        Seq(
          (
            "v1",
            s"SELECT DISTINCT i AS c FROM $src UNION ALL SELECT w AS c FROM $src WHERE id = 1",
            "SIMPLE_PROJECTION"
          ),
          (
            "v2",
            s"SELECT DISTINCT w AS c FROM $src UNION ALL SELECT i AS c FROM $src WHERE id = 1",
            "SIMPLE_PROJECTION"
          ),
          (
            "v3",
            s"(SELECT w AS c FROM $src WHERE g = 'a' UNION SELECT w AS c FROM $src WHERE g = 'b') " +
              s"UNION ALL SELECT i AS c FROM $src WHERE id = 1",
            "GROUP_RECOMPUTE"
          )
        ),
        Seq(
          Seq(s"INSERT INTO $src VALUES (4, 'b', 0.000000000000000000000000000002, -2147483647)"),
          Seq(s"DELETE FROM $src WHERE id = 1"),
          Seq(s"UPDATE $src SET w = 0.000000000000000000000000000003, i = 2000000000 WHERE id = 3")
        )
      )
    }
  }

  it("compares, lists and unions a DECIMAL with a constant Spark rounds to the column's scale") {
    modes { mode =>
      val prefix = s"cdw_k$mode"
      val src    = s"${prefix}_src"
      val rounds = source(prefix)
      sql(
        s"INSERT INTO $src VALUES (9, 'e', 0, 0, 0.123456789012345679, 0, 0), " +
          "(10, 'e', 0, 0, 0.123456789012345678, 0, 0)"
      )
      check(
        prefix,
        Seq(
          ("v1", s"SELECT id FROM $src WHERE x = 0.1234567890123456789", "SIMPLE_PROJECTION"),
          ("v2", s"SELECT id FROM $src WHERE x > 0.1234567890123456785 AND x < 1", "SIMPLE_PROJECTION"),
          ("v3", s"SELECT id FROM $src WHERE x IN (0.1234567890123456789, 2)", "SIMPLE_PROJECTION"),
          (
            "v4",
            s"SELECT id, x AS c FROM $src UNION ALL SELECT id, 0.1234567890123456789 AS c FROM $src WHERE id = 1",
            "SIMPLE_PROJECTION"
          )
        ),
        rounds :+ Seq(
          s"INSERT INTO $src VALUES (11, 'e', 0, 0, 0.123456789012345679, 0, 0)",
          s"DELETE FROM $src WHERE id = 9"
        )
      )
    }
  }

  it("compares a DECIMAL with an integer constant Spark's type nulls, as Spark does") {
    modes { mode =>
      val prefix = s"cdw_n$mode"
      val src    = s"${prefix}_src"
      val rounds = source(prefix)
      check(
        prefix,
        Seq(
          ("v1", s"SELECT id, w FROM $src WHERE w < 123456789", "SIMPLE_PROJECTION"),
          ("v2", s"SELECT id, v FROM $src WHERE v >= 1 OR v IS NULL", "SIMPLE_PROJECTION"),
          ("v3", s"SELECT id FROM $src WHERE w IN (0.5, 123456789)", "SIMPLE_PROJECTION")
        ),
        rounds
      )
    }
  }

  it("compares a DECIMAL with a string as Spark does") {
    modes { mode =>
      val prefix = s"cdw_s$mode"
      val rounds = source(prefix)
      check(
        prefix,
        Seq(("v1", s"SELECT id FROM ${prefix}_src WHERE w = '0.5' OR x > '1.4'", "SIMPLE_PROJECTION")),
        rounds
      )
    }
  }
}

class CompileBridgeDecimalWideningSpec
    extends CompileBridgeDecimalWideningScenarios("compile-bridge-decimal-widening")
    with InterceptMode

class CompileBridgeDecimalWideningCdfSpec
    extends CompileBridgeDecimalWideningScenarios("compile-bridge-decimal-widening")
    with CdfMode
