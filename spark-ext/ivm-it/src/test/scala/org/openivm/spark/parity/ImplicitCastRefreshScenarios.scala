package org.openivm.spark.parity

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions.col
import org.openivm.spark.commands.MaterializedViewLifecycle
import org.openivm.spark.common.{FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, InterceptMode, IvmParityMode, IvmParitySpecBase}

import scala.util.Try

/** A view that compares, computes or combines a string with another type returns Spark's rows. Spark converts such a
  * mix through casts its analysis adds, at types that differ with ANSI mode. The native compiler rejected most of
  * these mixes, so INCREMENTAL STRICT refused `branchid > 0` over a STRING column, and bound the others with its
  * own casts and its own parsing of a constant: a join on `k = id` cast `k` to INT where ANSI mode casts it to BIGINT,
  * `k IN (1, 4)` compared numbers where Spark compares strings, and `n = '5.7'` matched 6. Each AUTO and INCREMENTAL
  * STRICT view keeps its incremental refresh and returns Spark's rows at CREATE and after every refresh, with ANSI on
  * and off. With ANSI on, an invalid string fails a CREATE or a refresh exactly where it fails Spark's query.
  */
abstract class ImplicitCastRefreshScenarios(name: String) extends IvmParitySpecBase(name) {
  self: IvmParityMode =>

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    FeatureGate.StatePathKey             -> s"$warehouseDir/state"
  )

  private val hash = "0123456789abcdef0123456789abcdef"

  private def sameRows(actual: DataFrame, expected: DataFrame): Unit = {
    actual.exceptAll(expected).count() shouldBe 0L
    expected.exceptAll(actual).count() shouldBe 0L
  }

  protected def create(mv: String, policy: String, query: String): Try[DataFrame] = Try(
    sql(
      s"CREATE MATERIALIZED VIEW $mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
        s"REFRESH POLICY $policy AS $query"
    )
  )

  protected def refresh(mv: String) = sql(s"REFRESH MATERIALIZED VIEW $mv EXPECT QUERY HASH '$hash' IF EXISTS").head()

  protected def tables(tag: String, rows: Seq[String]): Unit = {
    sql(
      s"CREATE TABLE ica_${tag}_src (id INT, aliasname STRING, branchid STRING, n INT, ds STRING, flag BOOLEAN) " +
        "USING DELTA"
    )
    sql(s"CREATE TABLE ica_${tag}_dim (id INT, code STRING) USING DELTA")
    sql(s"INSERT INTO ica_${tag}_src VALUES ${rows.mkString(", ")}")
    sql("INSERT INTO ica_" + tag + "_dim VALUES (1, '1'), (3, '03'), (4, '4'), (-2, '-2'), (7, '7')")
  }

  // Strings Spark converts otherwise than the native compiler: padded, zero-led, fractional, invalid and out of INT
  // range, beside dates Spark parses leniently or not at all.
  private val legacyRows = Seq(
    "(1, ' Ann ', '1', 1, '2024-01-05', true)",
    "(2, 'Bob', ' 3 ', 3, '2024-1-7', false)",
    "(3, 'cy', '04', 4, NULL, NULL)",
    "(4, 'Dee', '1.9', 5, 'not a date', true)",
    "(5, 'eve', 'abc', -3, '2024-02-30', false)",
    "(6, 'Fay', NULL, NULL, '2023-12-31', true)",
    "(7, 'gus', '99999999999', 7, '2024-03-01 10:00:00', true)",
    "(8, 'hal', '-2', -2, '2024-03-01', false)"
  )
  // The same rows where ANSI mode raises for none of them.
  protected val ansiRows: Seq[String] = legacyRows.filterNot(row => row.startsWith("(4,") || row.startsWith("(5,"))

  // New rows and join codes, deleted ones, then a changed string, with more invalid strings without ANSI mode.
  private val rounds = Seq(
    Seq(
      "INSERT INTO SRC VALUES (9, 'Ivy', '05', 4, '2024-02-20', true), (10, 'jo', ' -3', -3, '2024-02-16', false)",
      "INSERT INTO DIM VALUES (5, '05'), (-3, '-3')"
    ),
    Seq("DELETE FROM SRC WHERE id = 2", "DELETE FROM DIM WHERE id = 4"),
    Seq("UPDATE SRC SET branchid = '7 ', n = 7 WHERE id = 1")
  )
  private val legacyRounds =
    rounds.init :+ (rounds.last :+ "INSERT INTO SRC VALUES (11, 'kai', '2.5', 2, 'bad', true), (12, 'lu', 'x', 4, NULL, NULL)")

  /** Each view's query over SRC and DIM, under AUTO and INCREMENTAL STRICT, with ANSI mode off and on, keeps its
    * refresh type, stores the types Spark gives the query and returns its rows at CREATE and after each round, which
    * refreshes incrementally.
    */
  protected def check(tag: String, views: Seq[(String, String, String)]): Unit =
    Seq(false, true).foreach { ansi =>
      withClue(s"ANSI $ansi: ") {
        spark.conf.set("spark.sql.ansi.enabled", ansi.toString)
        val prefix = s"ica_$tag${if (ansi) "on" else "off"}"
        tables(prefix.stripPrefix("ica_"), if (ansi) ansiRows else legacyRows)
        def bind(text: String): String = text.replace("SRC", s"${prefix}_src").replace("DIM", s"${prefix}_dim")
        val created = for {
          (code, select, refreshType) <- views
          (policy, suffix)            <- Seq("AUTO" -> "a", "INCREMENTAL STRICT" -> "s")
        } yield {
          val mv = s"${prefix}_${code}_$suffix"
          withClue(s"$mv CREATE: ")(create(mv, policy, bind(select)).get)
          (mv, bind(select), refreshType)
        }
        def exact(mv: String, query: String, refreshType: String): Unit = {
          MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(mv)).get.refreshTypeName shouldBe
            refreshType
          val expected = spark.sql(query)
          val stored = spark.read
            .format("delta")
            .load(mvDataLocation(mv))
            .select(expected.columns.toSeq.map(c => col(s"`$c`")): _*)
          stored.schema.map(_.dataType) shouldBe expected.schema.map(_.dataType)
          sameRows(spark.table(mv), expected)
        }
        created.foreach { case (mv, query, refreshType) => withClue(s"$mv at CREATE: ")(exact(mv, query, refreshType)) }
        (if (ansi) rounds else legacyRounds).zipWithIndex.foreach { case (statements, round) =>
          statements.foreach(statement => sql(bind(statement)))
          created.foreach { case (mv, query, refreshType) =>
            withClue(s"$mv round ${round + 1}: ") {
              refresh(mv).getAs[String]("outcome") should not be "full_refresh_executed"
              exact(mv, query, refreshType)
            }
          }
        }
      }
    }
}

abstract class ImplicitCastFilterRefreshScenarios(name: String) extends ImplicitCastRefreshScenarios(name) {
  self: IvmParityMode =>

  it("filters strings compared with numbers, dates and booleans as Spark does") {
    check(
      "f",
      Seq(
        (
          "v1",
          "SELECT DISTINCT branchid, LOWER(TRIM(aliasname)) AS aliasname FROM SRC " +
            "WHERE branchid IS NOT NULL AND branchid > 0",
          "AGGREGATE_GROUP"
        ),
        (
          "v2",
          "SELECT id, branchid, n FROM SRC WHERE branchid IN (1, 4) OR branchid BETWEEN -3 AND -1 " +
            "OR n = '7' OR ds > DATE '2024-02-15' OR flag = 'true'",
          "SIMPLE_PROJECTION"
        )
      )
    )
  }

  it("joins a string key with an integer key as Spark does") {
    check(
      "j",
      Seq(
        ("v1", "SELECT s.id, d.code, s.n FROM SRC s JOIN DIM d ON s.branchid = d.id", "SIMPLE_PROJECTION"),
        ("v2", "SELECT s.id, d.id AS did, s.branchid FROM SRC s JOIN DIM d ON s.n = d.code", "SIMPLE_PROJECTION")
      )
    )
  }

  it("fails a CREATE or a refresh on an invalid string with ANSI on exactly where Spark's query fails") {
    spark.conf.set("spark.sql.ansi.enabled", "true")
    tables("r", ansiRows)
    val query = "SELECT id, branchid FROM ica_r_src WHERE branchid > 0"
    Seq("AUTO" -> "a", "INCREMENTAL STRICT" -> "s").foreach { case (policy, suffix) =>
      create(s"ica_r_v1_$suffix", policy, query).get
    }
    sql("INSERT INTO ica_r_src VALUES (9, 'Ivy', 'abc', 4, NULL, NULL)")
    Try(spark.sql(query).collect()).isFailure shouldBe true
    Seq("a", "s").foreach { suffix =>
      withClue(s"ica_r_v1_$suffix: ")(Try(refresh(s"ica_r_v1_$suffix")).isFailure shouldBe true)
    }
    Seq("AUTO" -> "a", "INCREMENTAL STRICT" -> "s").foreach { case (policy, suffix) =>
      withClue(s"ica_r_v2_$suffix: ")(create(s"ica_r_v2_$suffix", policy, query).isFailure shouldBe true)
    }
  }
}

abstract class ImplicitCastProjectionRefreshScenarios(name: String) extends ImplicitCastRefreshScenarios(name) {
  self: IvmParityMode =>

  it("projects and aggregates strings as Spark converts them") {
    check(
      "p",
      Seq(
        (
          "v1",
          "SELECT id, branchid + 1 AS p, branchid / 2 AS q, COALESCE(branchid, 0) AS c, " +
            "CASE WHEN n > 0 THEN branchid ELSE n END AS w, CONCAT(n, '-', branchid) AS t, " +
            "branchid = n AS e FROM SRC",
          "SIMPLE_PROJECTION"
        ),
        ("v2", "SELECT n, SUM(branchid) AS s, COUNT(*) AS c FROM SRC GROUP BY n", "AGGREGATE_GROUP"),
        ("v3", "SELECT branchid + 1 AS k, COUNT(*) AS c FROM SRC GROUP BY branchid + 1", "AGGREGATE_GROUP"),
        (
          "v4",
          "SELECT branchid, COUNT(*) AS c FROM SRC GROUP BY branchid HAVING branchid > 0",
          "AGGREGATE_HAVING"
        ),
        // The public view applies the HAVING to the backing table's grouping column, cast or not.
        (
          "v5",
          "SELECT branchid, COUNT(*) AS c FROM SRC GROUP BY branchid HAVING branchid <> '1'",
          "AGGREGATE_HAVING"
        )
      )
    )
  }
}

class ImplicitCastFilterRefreshSpec
    extends ImplicitCastFilterRefreshScenarios("implicit-cast-filter")
    with InterceptMode

class ImplicitCastFilterRefreshCdfSpec extends ImplicitCastFilterRefreshScenarios("implicit-cast-filter") with CdfMode

class ImplicitCastProjectionRefreshSpec
    extends ImplicitCastProjectionRefreshScenarios("implicit-cast-projection")
    with InterceptMode

class ImplicitCastProjectionRefreshCdfSpec
    extends ImplicitCastProjectionRefreshScenarios("implicit-cast-projection")
    with CdfMode
