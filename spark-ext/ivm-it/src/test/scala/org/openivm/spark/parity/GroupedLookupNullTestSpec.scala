package org.openivm.spark.parity

import org.apache.spark.sql.{AnalysisException, Row}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, InterceptMode, IvmParityMode, IvmParitySpecBase}

/** A filter that tests a DISTINCT lookup an outer join compares on two columns, or on one column whose value the
  * lookup's rows don't keep unique. The compiled program applies that filter before it finds the rows a lookup change
  * moves, so a refresh repairs those rows itself (#392, #436).
  */
abstract class GroupedLookupNullTestScenarios extends IvmParitySpecBase("grouped-lookup-null-test") {
  self: IvmParityMode =>
  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")
  override protected def compiledProgramOnly: Boolean        = true

  private val hash = "0123456789abcdef0123456789abcdef"

  private def tables(prefix: String, on: String = "f.k = c.k0 AND f.k2 = c.k1"): (String, String, String) = {
    val (facts, codes) = (s"${prefix}_facts", s"${prefix}_codes")
    sql(s"CREATE TABLE $facts (k STRING, k2 INT, v STRING) USING DELTA")
    sql(s"CREATE TABLE $codes (k STRING, k2 INT, w INT) USING DELTA")
    sql(s"INSERT INTO $facts VALUES ('a', 1, 'x'), ('b', 2, 'y'), ('c', 3, 'z')")
    sql(s"INSERT INTO $codes VALUES ('a', 1, 1), ('a', 1, 2), ('z', 9, 1)")
    val query = s"SELECT f.k, f.k2, f.v FROM $facts f LEFT JOIN (SELECT DISTINCT k AS k0, k2 AS k1 FROM $codes) c " +
      s"ON $on WHERE c.k0 IS NULL"
    (facts, codes, query)
  }

  private def create(view: String, policy: String, query: String): Unit = {
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash') " +
        s"REFRESH POLICY $policy AS $query"
    )
    // CREATE classifies and compiles this view as it did before the repair, so only the refresh keeps it exact.
    MvCatalog.lookupReadOnly(spark, TableIdentifier(view)).get.refreshTypeName shouldBe "SIMPLE_PROJECTION"
  }

  private def refresh(view: String): Row = {
    IvmParitySpecBase.keepCompiledProgram(spark, view)
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()
  }

  private def changes(facts: String, codes: String): Seq[String] =
    Seq(
      s"DELETE FROM $codes WHERE k = 'a' AND w = 1",
      s"DELETE FROM $codes WHERE k = 'a'",
      s"INSERT INTO $codes VALUES ('c', 3, 7), ('c', 1, 8)",
      s"INSERT INTO $facts VALUES ('d', 4, 'w'), ('c', 3, 'again')",
      s"DELETE FROM $codes WHERE k = 'c' AND k2 = 1",
      s"UPDATE $codes SET k = 'b', k2 = 2 WHERE k = 'c'",
      s"UPDATE $facts SET k2 = 5 WHERE k = 'b'",
      s"UPDATE $codes SET k2 = 1 WHERE k = 'b'",
      s"DELETE FROM $codes WHERE k = 'b'"
    )

  for {
    ((shape, on), i) <- Seq(
      "two keys"                            -> "f.k = c.k0 AND f.k2 = c.k1",
      "one key and a constant on the other" -> "f.k = c.k0 AND c.k1 = 1",
      "one key of a two-column lookup"      -> "f.k = c.k0"
    ).zipWithIndex
    policy <- Seq("AUTO", "INCREMENTAL STRICT")
  } {
    it(s"keeps the view exact as the lookup and the preserved side change: $shape ($policy)") {
      val prefix                = s"glnt_${modeLabel}_${i}_${policy.split(' ').last.toLowerCase}"
      val (facts, codes, query) = tables(prefix, on)
      val view                  = s"${prefix}_view"
      create(view, policy, query)
      changes(facts, codes).foreach { change =>
        sql(change)
        withClue(s"$view after $change: ")(refresh(view).getAs[String]("outcome") shouldBe "incremental_executed")
        assertMvCorrect(view, query)
      }
    }
  }

  itCdf("recomputes, or refuses under INCREMENTAL STRICT, a lookup change after a recorded setting changes") {
    val prefix            = s"glnt_${modeLabel}_untraced"
    val (_, codes, query) = tables(prefix)
    val (auto, strict)    = (s"${prefix}_auto", s"${prefix}_strict")
    create(auto, "AUTO", query)
    create(strict, "INCREMENTAL STRICT", query)
    val before = spark.table(strict).collect().toSeq
    sql(s"DELETE FROM $codes WHERE k = 'a'")
    // The repair reads the lookup only under the SQL settings recorded at CREATE.
    val zone     = "spark.sql.session.timeZone"
    val previous = spark.conf.get(zone)
    spark.conf.set(zone, if (previous == "UTC") "America/Los_Angeles" else "UTC")
    try {
      val recomputed = refresh(auto)
      (recomputed.getAs[String]("outcome"), recomputed.getAs[String]("reason")) shouldBe
        (("full_refresh_executed", "grouped_lookup_null_test"))
      intercept[Exception](refresh(strict)).getMessage should include("INCREMENTAL STRICT")
    } finally spark.conf.set(zone, previous)
    assertMvCorrect(auto, query)
    spark.table(strict).collect().toSeq should contain theSameElementsAs before
    refresh(strict).getAs[String]("outcome") shouldBe "incremental_executed"
    assertMvCorrect(strict, query)
  }

  it("keeps the RIGHT JOIN mirror exact, and refuses it under INCREMENTAL STRICT in intercept mode") {
    val prefix            = s"glnt_${modeLabel}_mirror"
    val (facts, codes, _) = tables(prefix)
    val query = s"SELECT f.k, f.k2, f.v FROM (SELECT DISTINCT k AS k0, k2 AS k1 FROM $codes) c RIGHT JOIN $facts f " +
      "ON f.k = c.k0 AND c.k1 = 1 WHERE c.k0 IS NULL"
    val (auto, strict) = (s"${prefix}_auto", s"${prefix}_strict")
    create(auto, "AUTO", query)
    val strictViews =
      if (modeLabel == "cdf") {
        create(strict, "INCREMENTAL STRICT", query)
        Seq(strict)
      } else {
        // The intercept refresh finds a lookup's moved rows only through a LEFT JOIN with the lookup on its right.
        val error = intercept[AnalysisException](
          sql(
            s"CREATE MATERIALIZED VIEW $strict TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash') " +
              s"REFRESH POLICY INCREMENTAL STRICT AS $query"
          )
        )
        error.getMessage should include("on the left of a RIGHT JOIN")
        error.getMessage should include("Write it as a LEFT JOIN with the lookup on the right")
        Nil
      }
    changes(facts, codes).foreach { change =>
      sql(change)
      (auto +: strictViews).foreach { view =>
        val outcome = refresh(view).getAs[String]("outcome")
        if (view == strict) withClue(s"$view after $change: ")(outcome shouldBe "incremental_executed")
        withClue(s"$view after $change: ")(assertMvCorrect(view, query))
      }
    }
  }

  it("refuses a lookup compared with an expression under INCREMENTAL STRICT, and recomputes it under AUTO") {
    val prefix                = s"glnt_${modeLabel}_computed"
    val (facts, codes, query) = tables(prefix, "upper(f.k) = c.k0 AND f.k2 = c.k1")
    val error = intercept[AnalysisException](
      sql(
        s"CREATE MATERIALIZED VIEW ${prefix}_strict TBLPROPERTIES " +
          s"('dbt.fabricspark.materialized_view.query_hash'='$hash') REFRESH POLICY INCREMENTAL STRICT AS $query"
      )
    )
    error.getMessage should include("upper(f.k)")
    error.getMessage should include("which isn't a column")
    sql(s"EXPLAIN CREATE MATERIALIZED VIEW ${prefix}_probe REFRESH POLICY INCREMENTAL STRICT AS $query")
      .head()
      .getString(1) should include("which isn't a column")
    val auto = s"${prefix}_auto"
    create(auto, "AUTO", query)
    Seq(
      s"INSERT INTO $codes VALUES ('A', 1, 5)",
      s"DELETE FROM $codes WHERE k = 'A'",
      s"INSERT INTO $facts VALUES ('d', 4, 'w')",
      s"INSERT INTO $codes VALUES ('D', 4, 1)"
    ).foreach { change =>
      sql(change)
      refresh(auto)
      withClue(s"$auto after $change: ")(assertMvCorrect(auto, query))
    }
  }
}

class GroupedLookupNullTestSpec    extends GroupedLookupNullTestScenarios with InterceptMode
class GroupedLookupNullTestCdfSpec extends GroupedLookupNullTestScenarios with CdfMode
