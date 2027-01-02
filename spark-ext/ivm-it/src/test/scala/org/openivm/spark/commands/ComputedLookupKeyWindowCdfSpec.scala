package org.openivm.spark.commands

import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A lookup keyed by a value computed from both sides of a LEFT JOIN that ranks rows on each side, such as an owner
  * that falls back when a ranked rule is missing. No key of that lookup reads the join's preserved side alone, so the
  * refresh reads the ranked join whole and restricts its rows by the keys. Its windows rank every row in the order STRICT
  * proved total, so the refresh stays exact. CREATE completes a tied lookup order before choosing an owner.
  */
class ComputedLookupKeyWindowCdfSpec extends IvmParitySpecBase("computed-lookup-key-window") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")

  private val hash = "0123456789abcdef0123456789abcdef"

  private def create(view: String, query: String): Unit =
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash') " +
        s"REFRESH POLICY INCREMENTAL STRICT AS $query"
    )

  private def owners(p: String, order: String): String =
    s"""WITH identities AS (
       |  SELECT k, id, ROW_NUMBER() OVER (PARTITION BY id ORDER BY seen DESC, STRUCT(*)) = 1 AS is_current
       |  FROM ${p}_items
       |),
       |ranked AS (SELECT id, owner, ROW_NUMBER() OVER (PARTITION BY id ORDER BY $order) AS rn FROM ${p}_rules),
       |effective AS (
       |  SELECT i.k, i.id, i.is_current,
       |    CASE WHEN i.k = 'none' THEN 'UNKNOWN' WHEN r.id IS NOT NULL THEN 'RESOLVED' ELSE 'FALLBACK' END AS status,
       |    r.owner AS rule_owner
       |  FROM identities i LEFT JOIN (SELECT id, owner FROM ranked WHERE rn = 1) r ON i.id = r.id AND i.k <> 'none'
       |),
       |owned AS (
       |  SELECT *, CASE status WHEN 'RESOLVED' THEN rule_owner WHEN 'FALLBACK' THEN 'fallback' END AS owner
       |  FROM effective
       |)
       |SELECT o.k, o.id, o.is_current, o.status, o.owner, m.name
       |FROM owned o LEFT JOIN ${p}_members m ON o.owner = m.email""".stripMargin

  private def tables(p: String): Unit = {
    sql(s"CREATE TABLE ${p}_items (k STRING, id INT, seen INT) USING DELTA")
    sql(s"CREATE TABLE ${p}_rules (id INT, owner STRING, ver INT) USING DELTA")
    sql(s"CREATE TABLE ${p}_members (email STRING, name STRING) USING DELTA")
    sql(s"INSERT INTO ${p}_items VALUES ('a', 1, 1), ('b', 2, 1), ('none', 3, 1)")
    sql(s"INSERT INTO ${p}_rules VALUES (1, 'o1', 1), (1, 'o2', 2)")
    sql(s"INSERT INTO ${p}_members VALUES ('o2', 'Two'), ('fallback', 'Fallback')")
  }

  it("looks up an owner computed from both sides of a ranked LEFT JOIN as every input changes") {
    tables("clk_a")
    val query = owners("clk_a", "ver DESC, STRUCT(*)")
    create("clk_a_owners", query)
    assertMvCorrect("clk_a_owners", query)
    Seq(
      "UPDATE clk_a_members SET name = 'Two again' WHERE email = 'o2'",
      "INSERT INTO clk_a_rules VALUES (2, 'o1', 1)",
      "INSERT INTO clk_a_members VALUES ('o1', 'One')",
      "INSERT INTO clk_a_items VALUES ('a2', 1, 5)",
      "DELETE FROM clk_a_rules WHERE id = 1 AND ver = 2",
      "DELETE FROM clk_a_members WHERE email = 'fallback'"
    ).foreach { change =>
      sql(change)
      withClue(s"after $change: ") {
        sql(s"REFRESH MATERIALIZED VIEW clk_a_owners EXPECT QUERY HASH '$hash' IF EXISTS")
          .head()
          .getAs[String]("outcome") shouldBe "incremental_executed"
        assertMvCorrect("clk_a_owners", query)
      }
    }
  }

  it("completes a tied ranked lookup so a whole read chooses the same owner as incremental repair") {
    tables("clk_b")
    val written = owners("clk_b", "ver DESC")
    val manual  = owners("clk_b", "ver DESC, STRUCT(*)")
    TieOrder.findings(spark, sql(written).queryExecution.analyzed).map(_.code) shouldBe Seq(TieOrder.WindowCode)
    create("clk_b_owners", written)
    sql("INSERT INTO clk_b_rules VALUES (1, 'o1', 2)")
    sql(s"REFRESH MATERIALIZED VIEW clk_b_owners EXPECT QUERY HASH '$hash' IF EXISTS")
      .head()
      .getAs[String]("outcome") shouldBe "incremental_executed"
    assertMvCorrect("clk_b_owners", manual)
  }
}
