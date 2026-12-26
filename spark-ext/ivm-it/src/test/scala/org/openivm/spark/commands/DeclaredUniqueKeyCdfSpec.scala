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
  private val ReliedOn  = "MATERIALIZED_VIEW_UNIQUE_KEY_RELIED_ON"
  private val Tied      = "NONDETERMINISTIC_WINDOW_ORDER"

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

  // The fact numbered by k alone: its order is total only where the owner is unique on alias. The STRUCT(*) fact needs
  // no key, since its view keeps the sort keys it doesn't output.
  private def ranked(prefix: String, owner: String): String =
    numbered(prefix, owner).replace("ORDER BY l.k, STRUCT(*)", "ORDER BY l.k")

  private def eligible(view: String, query: String): Boolean =
    sql(s"EXPLAIN CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $query")
      .head()
      .getAs[String]("explain")
      .contains("\"eligible\":true")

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
    val refused = intercept[AnalysisException](create("duk_a_fact_plain", ranked("duk_a", "duk_a_owner_plain")))
    refused.getMessage should include(s"cannot use INCREMENTAL STRICT: $Tied")
    eligible("duk_a_fact_ranked", ranked("duk_a", "duk_a_owner")) shouldBe true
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
    // A run that stops declaring the key restates the view without it, which removes the key in place (#449).
    val id = tableId("duk_b_owner")
    create("IF NOT EXISTS duk_b_owner", owners("duk_b"))
    tableId("duk_b_owner") shouldBe id
    contract("duk_b_owner").take(2) shouldBe Seq(None, None)
    sql("INSERT INTO duk_b_seed VALUES ('bob', 'gray')")
    refresh("duk_b_owner")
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

  // An image dimension numbered by image over a DISTINCT the engine can't prove unique on image, with an Unknown member.
  private def images(prefix: String): String = {
    sql(s"CREATE TABLE ${prefix}_img (image STRING, snap DATE, repo STRING) USING DELTA")
    sql(s"CREATE TABLE ${prefix}_own (image STRING, owner STRING) USING DELTA")
    sql(
      s"INSERT INTO ${prefix}_img VALUES ('b', DATE'2026-12-01', 'r1'), ('b', DATE'2026-12-02', 'r2'), " +
        "('d', DATE'2026-12-01', 'r3')"
    )
    sql(s"INSERT INTO ${prefix}_own VALUES ('b', 'zed'), ('b', 'amy'), ('d', 'bob')")
    // One row per (image, owner), with columns each image fixes: unique on image only after the DISTINCT below.
    create(
      s"${prefix}_owners",
      s"SELECT o.image, o.owner, p.primary_owner, p.owners FROM (SELECT DISTINCT image, owner FROM ${prefix}_own) o " +
        s"JOIN (SELECT image, MIN(owner) AS primary_owner, COUNT(*) AS owners FROM ${prefix}_own GROUP BY image) p " +
        "ON o.image = p.image",
      policy = "AUTO"
    )
    s"""WITH findings AS (
       | SELECT image, repo, snap, ROW_NUMBER() OVER (PARTITION BY image ORDER BY snap DESC, STRUCT(*)) AS rn
       | FROM ${prefix}_img WHERE image IS NOT NULL
       |), latest AS (SELECT image, repo FROM findings WHERE rn = 1),
       |image_owners AS (SELECT DISTINCT image, primary_owner, owners FROM ${prefix}_owners),
       |known AS (
       | SELECT CAST(ROW_NUMBER() OVER (ORDER BY l.image, STRUCT(*)) AS INT) AS image_key, l.image, l.repo,
       |  io.primary_owner, COALESCE(io.owners, 0) AS owners, FALSE AS is_unknown
       | FROM latest AS l LEFT JOIN image_owners AS io ON l.image = io.image
       |)
       |SELECT * FROM known
       |UNION ALL
       |SELECT CAST(-1 AS INT), 'Unknown', CAST(NULL AS STRING), CAST(NULL AS STRING), CAST(0 AS BIGINT), TRUE""".stripMargin
  }

  // The key a view declares, the one its CREATE checked, the unique prefix CREATE proved by it, and its policy.
  private def contract(view: String): Seq[Option[String]] = {
    val meta = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get
    Seq(
      MvColumnContract.UniqueKeyProperty,
      MvColumnContract.VerifiedUniqueKey,
      OrdinalSuffix.UniquePrefixKey
    ).map(meta.properties.get) :+ Some(meta.refreshPolicy.toString)
  }

  it("numbers a view's own latest rows by the key it declares, over a DISTINCT it can't prove unique") {
    val dim = images("duk_e")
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
    intercept[AnalysisException](create("duk_f_fact", ranked("duk_f", "duk_f_owner"))).getMessage should include(Tied)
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
    eligible("duk_f_fact", ranked("duk_f", "duk_f_owner")) shouldBe true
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
    intercept[AnalysisException](create("duk_g_fact", ranked("duk_g", "duk_g_owner"))).getMessage should include(Tied)
    sql("INSERT INTO duk_g_seed VALUES ('cy', 'gray'), ('cy', 'pink')")
    refreshMv("duk_g_owner")
    intercept[AnalysisException](
      create("IF NOT EXISTS duk_g_owner", owners("duk_g"), Some("""["alias"]"""))
    ).getMessage should include("so the key was not declared and the view is unchanged")
    sql("DELETE FROM duk_g_seed WHERE team = 'pink'")
    refreshMv("duk_g_owner")
    create("IF NOT EXISTS duk_g_owner", owners("duk_g"), Some("""["alias"]"""))
    tableId("duk_g_owner") shouldBe id
    eligible("duk_g_fact", ranked("duk_g", "duk_g_owner")) shouldBe true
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

  it("refuses to drop a key its own ROW_NUMBER() renumbers by, before changing anything, and accepts it restated") {
    val dim = images("duk_i")
    create("duk_i_dim", dim, Some("""["image"]"""))
    val before = contract("duk_i_dim")
    before(2).map(OrdinalSuffix.decodePrefix) shouldBe Some(Seq("image"))
    // Without the key, every refresh would still renumber from that prefix, which nothing would check any more.
    Seq("INCREMENTAL STRICT", "AUTO").foreach { policy =>
      val refused = intercept[AnalysisException](create("duk_i_dim", dim, policy = policy, verb = "CREATE OR REPLACE"))
      refused.getMessage should include(ReliedOn)
      refused.getMessage should include("CREATE OR REPLACE cannot redefine materialized view")
      refused.getMessage should include("DROP MATERIALIZED VIEW and CREATE it again")
      contract("duk_i_dim") shouldBe before
    }
    // So is a run that restates it without the key, and its refusal names that statement (#449).
    val restated = intercept[AnalysisException](create("IF NOT EXISTS duk_i_dim", dim)).getMessage
    restated should include(ReliedOn)
    restated should include("CREATE MATERIALIZED VIEW IF NOT EXISTS cannot restate materialized view")
    restated should not include "CREATE OR REPLACE"
    contract("duk_i_dim") shouldBe before
    create("duk_i_dim", dim, Some("""["image"]"""), verb = "CREATE OR REPLACE")
    create("IF NOT EXISTS duk_i_dim", dim, Some("""["image"]"""))
    contract("duk_i_dim") shouldBe before
    maintains(
      Seq("duk_i_dim" -> dim),
      Seq("INSERT INTO duk_i_img VALUES ('a', DATE'2026-12-03', 'r4')", "DELETE FROM duk_i_img WHERE image = 'b'"),
      upstream = Seq("duk_i_owners")
    )
  }

  it("refuses to change a key its own ROW_NUMBER() renumbers by, from CREATE OR REPLACE or CREATE IF NOT EXISTS") {
    val dim = images("duk_j")
    create("duk_j_dim", dim, Some("""["image"]"""))
    val before = contract("duk_j_dim")
    // A wider key can hold while the prefix repeats, and another key says nothing about the prefix.
    Seq(
      () => create("duk_j_dim", dim, Some("""["image", "repo"]"""), verb = "CREATE OR REPLACE"),
      () => create("IF NOT EXISTS duk_j_dim", dim, Some("""["repo"]"""))
    ).foreach { statement =>
      intercept[AnalysisException](statement()).getMessage should include(ReliedOn)
      contract("duk_j_dim") shouldBe before
    }
    maintains(
      Seq("duk_j_dim" -> dim),
      Seq("INSERT INTO duk_j_img VALUES ('c', DATE'2026-12-03', 'r5')"),
      upstream = Seq("duk_j_owners")
    )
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
    intercept[AnalysisException](create("duk_h_fact", ranked("duk_h", "duk_h_owner"))).getMessage should include(Tied)
    intercept[AnalysisException](
      create("IF NOT EXISTS duk_h_owner", owners("duk_h"), Some("""["alias"]"""))
    ).getMessage should include("so the key was not declared and the view is unchanged")
    sql("DELETE FROM duk_h_seed WHERE team = 'pink'")
    refreshMv("duk_h_owner")
    create("IF NOT EXISTS duk_h_owner", owners("duk_h"), Some("""["alias"]"""))
    eligible("duk_h_fact", ranked("duk_h", "duk_h_owner")) shouldBe true
    create("duk_h_fact", fact)
    assertMvCorrect("duk_h_fact", fact)
  }

  // Two dimensions that number rows they can't prove unique on the columns a fact joins them on, as (view, query, key).
  private def dimensions(prefix: String): Seq[(String, String, String)] = {
    sql(s"CREATE TABLE ${prefix}_raw (rid INT, aid INT, grp STRING, step STRING, code STRING) USING DELTA")
    sql(s"CREATE TABLE ${prefix}_step_raw (grp STRING, step STRING) USING DELTA")
    sql(s"CREATE TABLE ${prefix}_code_raw (code STRING) USING DELTA")
    sql(s"INSERT INTO ${prefix}_raw VALUES (1, 1, 'g', 's1', 'e1'), (1, 2, 'g', 's2', NULL), (2, 1, 'h', 's1', 'e2')")
    sql(s"INSERT INTO ${prefix}_step_raw VALUES ('g', 's1'), ('g', 's2'), ('h', 's1')")
    sql(s"INSERT INTO ${prefix}_code_raw VALUES ('e1'), ('e2')")
    val dims = Seq(
      (
        s"${prefix}_steps",
        "SELECT CAST(ROW_NUMBER() OVER (ORDER BY grp, step, STRUCT(*)) AS INT) AS step_key, grp, step " +
          s"FROM ${prefix}_step_raw",
        """["grp","step"]"""
      ),
      (
        s"${prefix}_codes",
        s"SELECT CAST(ROW_NUMBER() OVER (ORDER BY code, STRUCT(*)) AS INT) AS code_key, code FROM ${prefix}_code_raw",
        """["code"]"""
      )
    )
    dims.foreach { case (view, query, _) => create(view, query) }
    dims
  }

  // A fact numbered over its rows, whose dimensions' surrogate keys reach its output only through COALESCE.
  private def coalescedFact(prefix: String, facts: String): String =
    s"""SELECT CAST(ROW_NUMBER() OVER (ORDER BY f.rid, f.aid) AS INT) AS fact_key, f.rid, f.aid,
       |  COALESCE(s.step_key, -1) AS step_key, COALESCE(c.code_key, -1) AS code_key
       |FROM $facts f
       |LEFT JOIN ${prefix}_steps s ON f.grp = s.grp AND f.step = s.step
       |LEFT JOIN ${prefix}_codes c ON f.code = c.code""".stripMargin

  it("names the joined views and keys to declare when a window's tied columns reach the output through COALESCE") {
    val dims = dimensions("duk_i")
    create(
      "duk_i_facts",
      "SELECT rid, aid, MAX(grp) AS grp, MAX(step) AS step, MAX(code) AS code FROM duk_i_raw " +
        "GROUP BY rid, aid"
    )
    val fact    = coalescedFact("duk_i", "duk_i_facts")
    val advice  = dims.map { case (view, _, key) => s"'openivm.contract.uniqueKey'='$key' on `default`.`$view`" }
    val refused = intercept[AnalysisException](create("duk_i_fact", fact)).getMessage
    refused should include("NONDETERMINISTIC_WINDOW_ORDER: row_number() OVER (ORDER BY rid, aid)")
    refused should include("reach the output only through an expression")
    refused should not include "to its ORDER BY"
    val explained =
      sql(s"EXPLAIN CREATE MATERIALIZED VIEW duk_i_fact REFRESH POLICY INCREMENTAL STRICT AS $fact")
        .head()
        .getAs[String]("plan")
    advice.foreach { declaration =>
      refused should include(declaration)
      explained should include(declaration)
    }
    dims.foreach { case (view, query, key) => create(s"IF NOT EXISTS $view", query, Some(key)) }
    create("duk_i_fact", fact)
    assertMvCorrect("duk_i_fact", fact)
    maintains(
      Seq("duk_i_fact" -> fact),
      Seq(
        "INSERT INTO duk_i_raw VALUES (3, 1, 'h', 's2', 'e1')",
        "INSERT INTO duk_i_step_raw VALUES ('h', 's2')",
        "DELETE FROM duk_i_raw WHERE rid = 1 AND aid = 2"
      ),
      upstream = Seq("duk_i_facts", "duk_i_steps", "duk_i_codes")
    )
  }

  it("keeps the append advice when keys on the joined views would still leave the order tied") {
    dimensions("duk_j")
    val refused = intercept[AnalysisException](create("duk_j_fact", coalescedFact("duk_j", "duk_j_raw"))).getMessage
    refused should include("NONDETERMINISTIC_WINDOW_ORDER: row_number() OVER (ORDER BY rid, aid)")
    refused should include("to its ORDER BY: ORDER BY rid, aid, ")
    refused should not include "openivm.contract.uniqueKey"
  }
}
