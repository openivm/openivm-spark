package org.openivm.spark.commands

import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A view whose refresh rolls back takes its own commits back out with a RESTORE. A view that reads it keeps refreshing
  * incrementally across that RESTORE, which keeps how its rows are read (#441).
  */
class RolledBackUpstreamCdfSpec extends IvmParitySpecBase("rolled-back-upstream") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")

  private val hash = "0123456789abcdef0123456789abcdef"

  private def create(view: String, query: String, key: Option[String] = None): Unit = {
    val declared = key.fold("")(k => s", 'openivm.contract.uniqueKey'='$k'")
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash'$declared) " +
        s"REFRESH POLICY INCREMENTAL STRICT AS $query"
    )
  }

  private def refresh(view: String): String =
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head().getAs[String]("outcome")

  // An owner view unique on alias only by its seed's data, and a fact numbered by k over a join to it, which the owner's
  // declared key makes total. The owner's refresh rolls back when the seed repeats an alias.
  private def views(prefix: String): String = {
    sql(s"CREATE TABLE ${prefix}_events (k INT, alias STRING, v INT) USING DELTA")
    sql(s"CREATE TABLE ${prefix}_seed (alias STRING, team STRING) USING DELTA")
    sql(s"INSERT INTO ${prefix}_events VALUES (1, 'ann', 1), (1, 'bob', 2), (2, 'bob', 5), (3, 'cy', 1)")
    sql(s"INSERT INTO ${prefix}_seed VALUES ('ann', 'red'), ('bob', 'blue')")
    create(
      s"${prefix}_owner",
      s"SELECT a.alias, s.team FROM (SELECT DISTINCT alias FROM ${prefix}_events) a " +
        s"LEFT JOIN ${prefix}_seed s ON a.alias = s.alias",
      Some("""["alias"]""")
    )
    val fact =
      s"""WITH latest AS (
         | SELECT k, alias, v FROM (
         |  SELECT k, alias, v, ROW_NUMBER() OVER (PARTITION BY k ORDER BY v DESC, STRUCT(*)) AS rn FROM ${prefix}_events
         | ) WHERE rn = 1
         |)
         |SELECT CAST(ROW_NUMBER() OVER (ORDER BY l.k) AS INT) AS fk, l.k, l.alias, l.v, o.team
         |FROM latest l LEFT JOIN ${prefix}_owner o ON l.alias = o.alias""".stripMargin
    create(s"${prefix}_fact", fact)
    sql(s"INSERT INTO ${prefix}_seed VALUES ('ann', 'gray')")
    intercept[org.apache.spark.sql.AnalysisException](refresh(s"${prefix}_owner")).getMessage should
      include("MATERIALIZED_VIEW_UNIQUE_KEY_VIOLATED")
    spark
      .sql(s"DESCRIBE HISTORY delta.`${mvDataLocation(s"${prefix}_owner")}`")
      .select("operation")
      .collect()
      .map(_.getString(0)) should contain("RESTORE")
    fact
  }

  private def restores(view: String): Int =
    spark
      .sql(s"DESCRIBE HISTORY delta.`${mvDataLocation(view)}`")
      .where("operation = 'RESTORE'")
      .count()
      .toInt

  it("refreshes a view over an upstream view across the RESTORE that rolled the upstream refresh back") {
    val fact = views("rbu_a")
    sql("DELETE FROM rbu_a_seed WHERE team = 'gray'")
    sql("INSERT INTO rbu_a_events VALUES (5, 'ann', 3)")
    refresh("rbu_a_owner") shouldBe "incremental_executed"
    refresh("rbu_a_fact") shouldBe "incremental_executed"
    assertMvCorrect("rbu_a_fact", fact)
  }

  it("refreshes a view over an upstream view across the RESTOREs of two rolled back refreshes") {
    val fact = views("rbu_b")
    sql("INSERT INTO rbu_b_events VALUES (4, 'dee', 7)")
    intercept[org.apache.spark.sql.AnalysisException](refresh("rbu_b_owner")).getMessage should
      include("MATERIALIZED_VIEW_UNIQUE_KEY_VIOLATED")
    restores("rbu_b_owner") should be >= 2
    sql("DELETE FROM rbu_b_seed WHERE team = 'gray'")
    refresh("rbu_b_owner") shouldBe "incremental_executed"
    refresh("rbu_b_fact") shouldBe "incremental_executed"
    assertMvCorrect("rbu_b_fact", fact)
  }
}
