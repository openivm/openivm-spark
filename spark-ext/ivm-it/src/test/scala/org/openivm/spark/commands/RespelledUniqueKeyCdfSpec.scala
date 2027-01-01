package org.openivm.spark.commands

import org.apache.spark.sql.AnalysisException
import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A unique key declared on an output that the backing table stores under a generated name, such as `k-id` or `_k`
  * (#466). EXPLAIN and CREATE accept it by the name the definition gives the column, and every refresh checks it. The
  * views that read the view, and the view's own ROW_NUMBER(), rely on it as on a key declared on a plain name.
  */
class RespelledUniqueKeyCdfSpec extends IvmParitySpecBase("respelled-unique-key") with CdfMode {
  override protected def extraSparkConf: Map[String, String] =
    Map(FeatureGate.StateSyncAsyncEnabledKey -> "false", "spark.sql.ansi.enabled" -> "false")

  private val hash      = "0123456789abcdef0123456789abcdef"
  private val Violation = "MATERIALIZED_VIEW_UNIQUE_KEY_VIOLATED"
  private val ReliedOn  = "MATERIALIZED_VIEW_UNIQUE_KEY_RELIED_ON"

  private def create(view: String, query: String, key: Option[String] = None, verb: String = "CREATE"): Unit = {
    val declared = key.fold("")(k => s", 'openivm.contract.uniqueKey'='$k'")
    sql(
      s"$verb MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash'$declared) " +
        s"REFRESH POLICY INCREMENTAL STRICT AS $query"
    )
  }

  private def explained(view: String, query: String, key: String): String =
    sql(
      s"EXPLAIN CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('openivm.contract.uniqueKey'='$key') " +
        s"REFRESH POLICY INCREMENTAL STRICT AS $query"
    ).head().getAs[String]("explain")

  private def refresh(view: String): String =
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head().getAs[String]("outcome")

  // Each output name as the definition writes it, and as the key declares it.
  Seq("d" -> "`k-id`", "u" -> "_k").foreach { case (label, column) =>
    val name = column.stripPrefix("`").stripSuffix("`")
    it(s"accepts a key on $column at EXPLAIN and CREATE, and refuses a refresh whose rows repeat it") {
      val src   = s"rsk_${label}_src"
      val view  = s"rsk_${label}_v"
      val query = s"SELECT k AS $column, a FROM $src"
      val key   = s"""["$name"]"""
      sql(s"CREATE TABLE $src (k INT, a STRING) USING DELTA")
      sql(s"INSERT INTO $src VALUES (1, 'x'), (2, 'y')")
      explained(view, query, key) should include("\"eligible\":true")
      create(view, query, Some(key))
      spark.table(view).columns.toSeq shouldBe Seq(name, "a")
      assertMvCorrect(view, query)
      sql(s"INSERT INTO $src VALUES (3, 'z')")
      refresh(view) shouldBe "incremental_executed"
      assertMvCorrect(view, query)
      val before = spark.table(view).collect().toSet
      sql(s"INSERT INTO $src VALUES (3, 'w')")
      val error = intercept[AnalysisException](refresh(view))
      error.getMessage should include(s"$Violation: `$view` declares the unique key ($column)")
      error.getMessage should include("so the refresh published nothing")
      spark.table(view).collect().toSet shouldBe before
      sql(s"DELETE FROM $src WHERE a = 'w'")
      sql(s"INSERT INTO $src VALUES (4, 'v')")
      refresh(view) shouldBe "incremental_executed"
      assertMvCorrect(view, query)
    }
  }

  it("lets a view that joins the view rely on a key declared on a respelled output") {
    sql("CREATE TABLE rsk_r_events (k INT, alias STRING, v INT) USING DELTA")
    sql("CREATE TABLE rsk_r_seen (alias STRING) USING DELTA")
    sql("CREATE TABLE rsk_r_seed (alias STRING, team STRING) USING DELTA")
    sql("INSERT INTO rsk_r_events VALUES (1, 'ann', 1), (1, 'bob', 2), (2, 'bob', 5), (3, 'cy', 1)")
    sql("INSERT INTO rsk_r_seen VALUES ('ann'), ('bob'), ('bob'), ('cy')")
    sql("INSERT INTO rsk_r_seed VALUES ('ann', 'red'), ('bob', 'blue')")
    // Unique on the alias only in its data, since the seed may repeat one.
    val owner =
      """SELECT a.alias AS `owner-id`, s.team FROM (SELECT DISTINCT alias FROM rsk_r_seen) a
        |LEFT JOIN rsk_r_seed s ON a.alias = s.alias""".stripMargin
    // Numbered by k alone, which is total only where the owner is unique on `owner-id`.
    def fact(owner: String): String =
      s"""WITH latest AS (
         | SELECT k, alias, v FROM (
         |  SELECT k, alias, v, ROW_NUMBER() OVER (PARTITION BY k ORDER BY v DESC, STRUCT(*)) AS rn FROM rsk_r_events
         | ) WHERE rn = 1
         |)
         |SELECT CAST(ROW_NUMBER() OVER (ORDER BY l.k) AS INT) AS fk, l.k, l.alias, l.v, o.team
         |FROM latest l LEFT JOIN $owner o ON l.alias = o.`owner-id`""".stripMargin
    create("rsk_r_owner_plain", owner)
    create("rsk_r_owner", owner, Some("""["owner-id"]"""))
    val plain = fact("rsk_r_owner_plain")
    TieOrder.findings(spark, sql(plain).queryExecution.analyzed).map(_.code) shouldBe Seq(TieOrder.WindowCode)
    TieOrder.findings(spark, sql(fact("rsk_r_owner")).queryExecution.analyzed) shouldBe empty
    create("rsk_r_fact_plain", plain)
    assertMvCorrect("rsk_r_fact_plain", plain.replace("ORDER BY l.k)", "ORDER BY l.k, STRUCT(*))"))
    create("rsk_r_fact", fact("rsk_r_owner"))
    assertMvCorrect("rsk_r_fact", fact("rsk_r_owner"))
    Seq(
      "INSERT INTO rsk_r_events VALUES (4, 'dee', 1), (2, 'ann', 9)",
      "INSERT INTO rsk_r_seen VALUES ('dee')",
      "UPDATE rsk_r_seed SET team = 'teal' WHERE alias = 'bob'",
      "DELETE FROM rsk_r_events WHERE k = 1"
    ).foreach { change =>
      sql(change)
      refreshMv("rsk_r_owner")
      withClue(s"after $change: ") {
        refresh("rsk_r_fact") shouldBe "incremental_executed"
        assertMvCorrect("rsk_r_fact", fact("rsk_r_owner"))
      }
    }
  }

  it("numbers a view's rows by a key declared on a respelled output, and refuses to drop the key") {
    sql("CREATE TABLE rsk_o_src (k INT, a STRING) USING DELTA")
    sql("CREATE TABLE rsk_o_tag (k INT, tag STRING) USING DELTA")
    sql("INSERT INTO rsk_o_src VALUES (2, 'b'), (5, 'd'), (5, 'e'), (7, 'g')")
    sql("INSERT INTO rsk_o_tag VALUES (2, 'x'), (7, 'y')")
    // A dimension numbered over a join, with an Unknown member: only the declared key proves the start of its ordering
    // unique.
    val dim =
      """WITH latest AS (
        | SELECT k, a FROM (
        |  SELECT k, a, ROW_NUMBER() OVER (PARTITION BY k ORDER BY a DESC, STRUCT(*)) AS rn FROM rsk_o_src
        | ) WHERE rn = 1
        |)
        |SELECT CAST(ROW_NUMBER() OVER (ORDER BY l.k, STRUCT(*)) AS INT) AS sk, l.k AS `k-id`, l.a, t.tag
        |FROM latest l LEFT JOIN rsk_o_tag t ON l.k = t.k
        |UNION ALL
        |SELECT CAST(-1 AS INT), -1, 'Unknown', CAST(NULL AS STRING)""".stripMargin
    intercept[AnalysisException](create("rsk_o_dim", dim)).getMessage should
      include("OPERATOR_NOT_INCREMENTALIZABLE: row_number() over all rows")
    create("rsk_o_dim", dim, Some("""["k-id"]"""))
    assertMvCorrect("rsk_o_dim", dim)
    // Without the key, every refresh would still renumber from `k-id`, which nothing would check any more.
    val refused = intercept[AnalysisException](create("rsk_o_dim", dim, verb = "CREATE OR REPLACE"))
    refused.getMessage should include(s"$ReliedOn: its refreshes renumber its ROW_NUMBER() from the start of its")
    refused.getMessage should include("ordering, (`k-id`), which CREATE proved unique by the key (`k-id`)")
    create("rsk_o_dim", dim, Some("""["k-id"]"""), verb = "CREATE OR REPLACE")
    Seq(
      "INSERT INTO rsk_o_src VALUES (1, 'a'), (6, 'f'), (7, 'h')",
      "INSERT INTO rsk_o_tag VALUES (6, 'z')",
      "DELETE FROM rsk_o_src WHERE k = 5",
      "UPDATE rsk_o_tag SET tag = 'w' WHERE k = 7"
    ).foreach { change =>
      sql(change)
      withClue(s"after $change: ") {
        refresh("rsk_o_dim") shouldBe "incremental_executed"
        assertMvCorrect("rsk_o_dim", dim)
      }
    }
  }

  it("still refuses a key that names no output, such as the column it renames, at EXPLAIN and CREATE") {
    sql("CREATE TABLE rsk_n_src (k INT, a STRING) USING DELTA")
    val query = "SELECT k AS `k-id`, a FROM rsk_n_src"
    Seq("k_id", "k").foreach { name =>
      withClue(name) {
        val reason = s"column '$name' must identify a unique materialized-view output"
        intercept[IllegalArgumentException](explained("rsk_n_v", query, s"""["$name"]""")).getMessage should
          include(reason)
        intercept[IllegalArgumentException](create("rsk_n_v", query, Some(s"""["$name"]"""))).getMessage should
          include(reason)
        spark.catalog.tableExists("rsk_n_v") shouldBe false
      }
    }
  }
}
