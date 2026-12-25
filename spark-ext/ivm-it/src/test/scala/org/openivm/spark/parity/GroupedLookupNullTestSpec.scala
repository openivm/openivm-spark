package org.openivm.spark.parity

import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, InterceptMode, IvmParityMode, IvmParitySpecBase}

/** A filter that tests a DISTINCT lookup an outer join compares on two columns. The compiled program applies that
  * filter before it finds the rows a lookup change moves, so a refresh repairs those rows itself (#392).
  */
abstract class GroupedLookupNullTestScenarios extends IvmParitySpecBase("grouped-lookup-null-test") {
  self: IvmParityMode =>
  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")
  override protected def compiledProgramOnly: Boolean        = true

  private val hash = "0123456789abcdef0123456789abcdef"

  private def tables(prefix: String): (String, String, String) = {
    val (facts, codes) = (s"${prefix}_facts", s"${prefix}_codes")
    sql(s"CREATE TABLE $facts (k STRING, k2 INT, v STRING) USING DELTA")
    sql(s"CREATE TABLE $codes (k STRING, k2 INT, w INT) USING DELTA")
    sql(s"INSERT INTO $facts VALUES ('a', 1, 'x'), ('b', 2, 'y'), ('c', 3, 'z')")
    sql(s"INSERT INTO $codes VALUES ('a', 1, 1), ('a', 1, 2), ('z', 9, 1)")
    val query = s"SELECT f.k, f.k2, f.v FROM $facts f LEFT JOIN (SELECT DISTINCT k AS k0, k2 AS k1 FROM $codes) c " +
      "ON f.k = c.k0 AND f.k2 = c.k1 WHERE c.k0 IS NULL"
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

  Seq("AUTO", "INCREMENTAL STRICT").foreach { policy =>
    it(s"keeps the view exact as the lookup and the preserved side change ($policy)") {
      val prefix                = s"glnt_${modeLabel}_${policy.split(' ').last.toLowerCase}"
      val (facts, codes, query) = tables(prefix)
      val view                  = s"${prefix}_view"
      create(view, policy, query)
      Seq(
        s"DELETE FROM $codes WHERE k = 'a' AND w = 1",
        s"DELETE FROM $codes WHERE k = 'a'",
        s"INSERT INTO $codes VALUES ('c', 3, 7)",
        s"INSERT INTO $facts VALUES ('d', 4, 'w'), ('c', 3, 'again')",
        s"UPDATE $codes SET k = 'b', k2 = 2 WHERE k = 'c'",
        s"UPDATE $facts SET k2 = 5 WHERE k = 'b'",
        s"DELETE FROM $codes WHERE k = 'b'"
      ).foreach { change =>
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
}

class GroupedLookupNullTestSpec    extends GroupedLookupNullTestScenarios with InterceptMode
class GroupedLookupNullTestCdfSpec extends GroupedLookupNullTestScenarios with CdfMode
