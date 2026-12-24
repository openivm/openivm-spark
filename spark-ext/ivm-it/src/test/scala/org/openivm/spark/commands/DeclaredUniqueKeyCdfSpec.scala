package org.openivm.spark.commands

import org.apache.spark.sql.{AnalysisException, Row}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.catalog.CatalogTableType
import org.openivm.spark.common.{FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A unique key a view declares in `openivm.contract.uniqueKey`, which CREATE checks on the rows it loads and every
  * refresh on the rows it is about to publish. INCREMENTAL STRICT relies on it as on a key it proves: views that join
  * the view on the key, and the view's own surrogate key, refresh incrementally to their queries. Rows that repeat the
  * key fail the statement with a typed error and publish nothing.
  */
class DeclaredUniqueKeyCdfSpec extends IvmParitySpecBase("declared-unique-key") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")

  private val hash      = "0123456789abcdef0123456789abcdef"
  private val Violation = "MATERIALIZED_VIEW_UNIQUE_KEY_VIOLATED"

  private def create(
      view: String,
      query: String,
      key: Option[String] = None,
      policy: String = "INCREMENTAL STRICT",
      verb: String = "CREATE"
  ): Unit = {
    val declared = key.fold("")(k => s", 'openivm.contract.uniqueKey'='$k'")
    sql(
      s"$verb MATERIALIZED VIEW $view TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash'$declared) " +
        s"REFRESH POLICY $policy AS $query"
    )
  }

  private def refresh(view: String): Row =
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()

  private def maintains(views: Seq[(String, String)], changes: Seq[String], upstream: Seq[String]): Unit =
    changes.foreach { change =>
      sql(change)
      upstream.foreach(refreshMv)
      views.foreach { case (view, query) =>
        withClue(s"$view after $change: ") {
          refresh(view).getAs[String]("outcome") shouldBe "incremental_executed"
          assertMvCorrect(view, query)
        }
      }
    }

  private def rows(view: String): Set[Row] = spark.table(view).collect().toSet

  private def tableId(view: String): String =
    spark.sql(s"DESCRIBE DETAIL delta.`${mvDataLocation(view)}`").head().getAs[String]("id")

  // An owner dimension: every alias seen, joined to a seed that is unique on alias only in its data.
  private def owners(prefix: String): String =
    s"""SELECT a.alias, s.team, m.seen FROM (SELECT DISTINCT alias FROM ${prefix}_seen) a
       |LEFT JOIN ${prefix}_seed s ON a.alias = s.alias
       |LEFT JOIN (SELECT alias, COUNT(*) AS seen FROM ${prefix}_seen GROUP BY alias) m ON a.alias = m.alias""".stripMargin

  // A fact that numbers its latest rows per k over a join to an owner view.
  private def numbered(prefix: String, owner: String): String =
    s"""WITH latest AS (
       | SELECT k, alias, v FROM (
       |  SELECT k, alias, v, ROW_NUMBER() OVER (PARTITION BY k ORDER BY v DESC, STRUCT(*)) AS rn FROM ${prefix}_events
       | ) WHERE rn = 1
       |)
       |SELECT CAST(ROW_NUMBER() OVER (ORDER BY l.k, STRUCT(*)) AS INT) AS fk, l.k, l.alias, l.v, o.team, o.seen
       |FROM latest l LEFT JOIN $owner o ON l.alias = o.alias""".stripMargin

  private def tables(prefix: String): Unit = {
    sql(s"CREATE TABLE ${prefix}_events (k INT, alias STRING, v INT) USING DELTA")
    sql(s"CREATE TABLE ${prefix}_seen (alias STRING) USING DELTA")
    sql(s"CREATE TABLE ${prefix}_seed (alias STRING, team STRING) USING DELTA")
    sql(s"INSERT INTO ${prefix}_events VALUES (1, 'ann', 1), (1, 'bob', 2), (2, 'bob', 5), (3, 'cy', 1)")
    sql(s"INSERT INTO ${prefix}_seen VALUES ('ann'), ('bob'), ('bob'), ('cy')")
    sql(s"INSERT INTO ${prefix}_seed VALUES ('ann', 'red'), ('bob', 'blue')")
  }

  it("relies on a declared key it verifies for a fact that joins the view, and refuses the fact without it") {
    tables("duk_a")
    create("duk_a_owner_plain", owners("duk_a"))
    create("duk_a_owner", owners("duk_a"), Some("""["alias"]"""))
    val refused = intercept[AnalysisException](create("duk_a_fact_plain", numbered("duk_a", "duk_a_owner_plain")))
    refused.getMessage should include("cannot use INCREMENTAL STRICT: OPERATOR_NOT_INCREMENTALIZABLE")
    val fact = numbered("duk_a", "duk_a_owner")
    create("duk_a_fact", fact)
    assertMvCorrect("duk_a_fact", fact)
    maintains(
      Seq("duk_a_fact" -> fact),
      Seq(
        "INSERT INTO duk_a_events VALUES (4, 'dee', 1), (2, 'ann', 9)",
        "INSERT INTO duk_a_seen VALUES ('dee'), ('ann')",
        "INSERT INTO duk_a_seed VALUES ('dee', 'green')",
        "UPDATE duk_a_seed SET team = 'teal' WHERE alias = 'bob'",
        "DELETE FROM duk_a_events WHERE k = 1"
      ),
      upstream = Seq("duk_a_owner")
    )
  }

  it("fails CREATE on rows that repeat the declared key and creates nothing") {
    tables("duk_b")
    sql("INSERT INTO duk_b_seed VALUES ('bob', 'gray')")
    val error = intercept[AnalysisException](create("duk_b_owner", owners("duk_b"), Some("""["alias"]""")))
    error.getMessage should include(s"$Violation: `duk_b_owner` declares the unique key (alias)")
    error.getMessage should include("2 of its rows share the value ('bob'), so CREATE created nothing")
    spark.catalog.tableExists("duk_b_owner") shouldBe false
    sql("DELETE FROM duk_b_seed WHERE team = 'gray'")
    create("duk_b_owner", owners("duk_b"), Some("""["alias"]"""))
    assertMvCorrect("duk_b_owner", owners("duk_b"))
  }

  it("fails a refresh whose rows would repeat the key, publishing nothing, until its rows are unique again") {
    tables("duk_c")
    create("duk_c_owner", owners("duk_c"), Some("""["alias"]"""))
    val fact = numbered("duk_c", "duk_c_owner")
    create("duk_c_fact", fact)
    val before = rows("duk_c_owner")
    sql("INSERT INTO duk_c_seed VALUES ('ann', 'gray')")
    val error = intercept[AnalysisException](refresh("duk_c_owner"))
    error.getMessage should include(s"$Violation: `duk_c_owner` declares the unique key (alias)")
    error.getMessage should include("so the refresh published nothing")
    rows("duk_c_owner") shouldBe before
    intercept[AnalysisException](refresh("duk_c_owner")).getMessage should include(Violation)
    rows("duk_c_owner") shouldBe before
    sql("DELETE FROM duk_c_seed WHERE team = 'gray'")
    sql("INSERT INTO duk_c_events VALUES (5, 'ann', 3)")
    refresh("duk_c_owner")
    assertMvCorrect("duk_c_owner", owners("duk_c"))
    refresh("duk_c_fact").getAs[String]("outcome") shouldBe "incremental_executed"
    assertMvCorrect("duk_c_fact", fact)
  }

  it("refuses a declaration that doesn't name distinct output columns, at CREATE and EXPLAIN") {
    tables("duk_d")
    Seq(
      "alias"                 -> "must be a JSON array of column names",
      "[]"                    -> "must name at least one column",
      """["alias","alias"]""" -> "contains duplicate columns",
      """["nope"]"""          -> "column 'nope' must identify a unique materialized-view output"
    ).foreach { case (key, reason) =>
      withClue(key) {
        intercept[IllegalArgumentException](create("duk_d_owner", owners("duk_d"), Some(key))).getMessage should
          include(reason)
        intercept[IllegalArgumentException](
          sql(
            s"EXPLAIN CREATE MATERIALIZED VIEW duk_d_owner TBLPROPERTIES ('openivm.contract.uniqueKey'='$key') " +
              s"REFRESH POLICY INCREMENTAL STRICT AS ${owners("duk_d")}"
          ).collect()
        ).getMessage should include(reason)
        spark.catalog.tableExists("duk_d_owner") shouldBe false
      }
    }
  }

  it("numbers a view's own latest rows by the key it declares, over a DISTINCT it can't prove unique") {
    sql("CREATE TABLE duk_e_img (image STRING, snap DATE, repo STRING) USING DELTA")
    sql("CREATE TABLE duk_e_own (image STRING, owner STRING) USING DELTA")
    sql(
      "INSERT INTO duk_e_img VALUES ('b', DATE'2026-12-01', 'r1'), ('b', DATE'2026-12-02', 'r2'), " +
        "('d', DATE'2026-12-01', 'r3')"
    )
    sql("INSERT INTO duk_e_own VALUES ('b', 'zed'), ('b', 'amy'), ('d', 'bob')")
    // One row per (image, owner), with columns each image fixes: unique on image only after the DISTINCT below.
    create(
      "duk_e_owners",
      "SELECT o.image, o.owner, p.primary_owner, p.owners FROM (SELECT DISTINCT image, owner FROM duk_e_own) o " +
        "JOIN (SELECT image, MIN(owner) AS primary_owner, COUNT(*) AS owners FROM duk_e_own GROUP BY image) p " +
        "ON o.image = p.image",
      policy = "AUTO"
    )
    val dim =
      """WITH findings AS (
        | SELECT image, repo, snap, ROW_NUMBER() OVER (PARTITION BY image ORDER BY snap DESC, STRUCT(*)) AS rn
        | FROM duk_e_img WHERE image IS NOT NULL
        |), latest AS (SELECT image, repo FROM findings WHERE rn = 1),
        |image_owners AS (SELECT DISTINCT image, primary_owner, owners FROM duk_e_owners),
        |known AS (
        | SELECT CAST(ROW_NUMBER() OVER (ORDER BY l.image, STRUCT(*)) AS INT) AS image_key, l.image, l.repo,
        |  io.primary_owner, COALESCE(io.owners, 0) AS owners, FALSE AS is_unknown
        | FROM latest AS l LEFT JOIN image_owners AS io ON l.image = io.image
        |)
        |SELECT * FROM known
        |UNION ALL
        |SELECT CAST(-1 AS INT), 'Unknown', CAST(NULL AS STRING), CAST(NULL AS STRING), CAST(0 AS BIGINT), TRUE""".stripMargin
    def explained(key: Option[String]): Boolean = {
      val declared = key.fold("")(k => s"TBLPROPERTIES ('openivm.contract.uniqueKey'='$k') ")
      sql(s"EXPLAIN CREATE MATERIALIZED VIEW duk_e_dim ${declared}REFRESH POLICY INCREMENTAL STRICT AS $dim")
        .head()
        .getAs[String]("explain")
        .contains("\"eligible\":true")
    }
    explained(None) shouldBe false
    explained(Some("""["image"]""")) shouldBe true
    intercept[AnalysisException](create("duk_e_dim", dim)).getMessage should
      include("OPERATOR_NOT_INCREMENTALIZABLE: row_number() over all rows")
    create("duk_e_dim", dim, Some("""["image"]"""))
    assertMvCorrect("duk_e_dim", dim)
    maintains(
      Seq("duk_e_dim" -> dim),
      Seq(
        "INSERT INTO duk_e_img VALUES ('a', DATE'2026-12-03', 'r4'), ('c', DATE'2026-12-03', 'r5')",
        "UPDATE duk_e_img SET repo = 'r9' WHERE image = 'b' AND snap = DATE'2026-12-02'",
        "INSERT INTO duk_e_own VALUES ('d', 'abe'), ('c', 'cat')",
        "DELETE FROM duk_e_img WHERE image = 'a'"
      ),
      upstream = Seq("duk_e_owners")
    )
  }

  it("declares a key on a view that others read by restating it, without rebuilding it, and keeps it while read") {
    tables("duk_f")
    create("duk_f_owner", owners("duk_f"))
    create("duk_f_reader", "SELECT alias, team FROM duk_f_owner", policy = "AUTO")
    val id   = tableId("duk_f_owner")
    val fact = numbered("duk_f", "duk_f_owner")
    intercept[AnalysisException](create("duk_f_fact", fact)).getMessage should include("OPERATOR_NOT_INCREMENTALIZABLE")
    // Rows that repeat the key leave the view undeclared.
    sql("INSERT INTO duk_f_seed VALUES ('cy', 'gray'), ('cy', 'pink')")
    refreshMv("duk_f_owner")
    intercept[AnalysisException](
      create("duk_f_owner", owners("duk_f"), Some("""["alias"]"""), verb = "CREATE OR REPLACE")
    ).getMessage should include("so the key was not declared and the view is unchanged")
    sql("DELETE FROM duk_f_seed WHERE team = 'pink'")
    refreshMv("duk_f_owner")
    create("duk_f_owner", owners("duk_f"), Some("""["alias"]"""), verb = "CREATE OR REPLACE")
    tableId("duk_f_owner") shouldBe id
    val meta = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier("duk_f_owner")).get
    meta.properties.get("openivm.contract.uniqueKey") shouldBe Some("""["alias"]""")
    create("duk_f_fact", fact)
    assertMvCorrect("duk_f_fact", fact)
    intercept[AnalysisException](
      create("duk_f_owner", owners("duk_f"), verb = "CREATE OR REPLACE")
    ).getMessage should include("may rely on the unique key it declares")
    maintains(
      Seq("duk_f_fact" -> fact),
      Seq("INSERT INTO duk_f_events VALUES (6, 'cy', 2)", "UPDATE duk_f_seed SET team = 'gold' WHERE alias = 'cy'"),
      upstream = Seq("duk_f_owner")
    )
  }

  it("declares a key in place from CREATE IF NOT EXISTS that restates the view, and lists it on a backed view") {
    tables("duk_g")
    create("duk_g_owner", owners("duk_g"))
    val id   = tableId("duk_g_owner")
    val fact = numbered("duk_g", "duk_g_owner")
    // Another definition, or a statement without the key, leaves the view as it is.
    create("IF NOT EXISTS duk_g_owner", owners("duk_g") + " WHERE a.alias IS NOT NULL", Some("""["alias"]"""))
    create("IF NOT EXISTS duk_g_owner", owners("duk_g"))
    intercept[AnalysisException](create("duk_g_fact", fact)).getMessage should include("OPERATOR_NOT_INCREMENTALIZABLE")
    sql("INSERT INTO duk_g_seed VALUES ('cy', 'gray'), ('cy', 'pink')")
    refreshMv("duk_g_owner")
    intercept[AnalysisException](
      create("IF NOT EXISTS duk_g_owner", owners("duk_g"), Some("""["alias"]"""))
    ).getMessage should include("so the key was not declared and the view is unchanged")
    sql("DELETE FROM duk_g_seed WHERE team = 'pink'")
    refreshMv("duk_g_owner")
    create("IF NOT EXISTS duk_g_owner", owners("duk_g"), Some("""["alias"]"""))
    tableId("duk_g_owner") shouldBe id
    create("duk_g_fact", fact)
    assertMvCorrect("duk_g_fact", fact)
    maintains(
      Seq("duk_g_fact" -> fact),
      Seq("INSERT INTO duk_g_events VALUES (6, 'cy', 2)", "UPDATE duk_g_seed SET team = 'gold' WHERE alias = 'cy'"),
      upstream = Seq("duk_g_owner")
    )
    val counts = "SELECT alias, COUNT(*) AS seen FROM duk_g_seen GROUP BY alias HAVING COUNT(*) > 0"
    create("duk_g_counts", counts, policy = "AUTO")
    create("IF NOT EXISTS duk_g_counts", counts, Some("""["alias"]"""), policy = "AUTO")
    spark.sessionState.catalog.getTableMetadata(TableIdentifier("duk_g_counts")).tableType shouldBe
      CatalogTableType.VIEW
    sql("SHOW TBLPROPERTIES duk_g_counts")
      .collect()
      .map(r => r.getString(0) -> r.getString(1))
      .toMap
      .get(
        "openivm.contract.uniqueKey"
      ) shouldBe Some("""["alias"]""")
  }

  it("checks a key an older engine stored without checking it, before anything relies on it") {
    tables("duk_h")
    create("duk_h_owner", owners("duk_h"))
    val id   = spark.sessionState.sqlParser.parseTableIdentifier("duk_h_owner")
    val fact = numbered("duk_h", "duk_h_owner")
    // An engine before declared keys stored the property as written, over rows that repeat it.
    sql("INSERT INTO duk_h_seed VALUES ('cy', 'gray'), ('cy', 'pink')")
    refreshMv("duk_h_owner")
    val meta = MvCatalog.lookup(spark, id).get
    MvCatalog.updateProperties(spark, id, meta.properties + ("openivm.contract.uniqueKey" -> """["alias"]"""))
    intercept[AnalysisException](create("duk_h_fact", fact)).getMessage should include("OPERATOR_NOT_INCREMENTALIZABLE")
    intercept[AnalysisException](
      create("IF NOT EXISTS duk_h_owner", owners("duk_h"), Some("""["alias"]"""))
    ).getMessage should include("so the key was not declared and the view is unchanged")
    sql("DELETE FROM duk_h_seed WHERE team = 'pink'")
    refreshMv("duk_h_owner")
    create("IF NOT EXISTS duk_h_owner", owners("duk_h"), Some("""["alias"]"""))
    create("duk_h_fact", fact)
    assertMvCorrect("duk_h_fact", fact)
  }
}
