package org.openivm.spark.commands

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{DeltaSourcePolicy, FeatureGate, MvCatalog, MvMetadata, RefreshPolicy}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import scala.jdk.CollectionConverters._

/** CREATE declares relation-local options for the raw Delta inputs a definition does not annotate: the change-feed
  * mode each input supports and, from the table property or the session's list of databases, whether it skips
  * change commits.
  */
class DeltaInputDefaultsCdfSpec extends IvmParitySpecBase("delta-input-defaults") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.ProfileRefreshKey -> "true")

  private val Listed = FeatureGate.DeltaInputsSkipChangeCommitsDatabasesKey
  private val Cdf    = "TBLPROPERTIES ('delta.enableChangeDataFeed'='true')"

  private def withConf[A](settings: (String, String)*)(body: => A): A = {
    settings.foreach { case (key, value) => spark.conf.set(key, value) }
    try body
    finally settings.foreach { case (key, _) => spark.conf.unset(key) }
  }

  private def table(name: String, columns: String, properties: String = "")(rows: String): Unit = {
    name.split('.').dropRight(1).foreach(db => spark.sql(s"CREATE DATABASE IF NOT EXISTS $db"))
    spark.sql(s"CREATE TABLE $name ($columns) USING DELTA $properties")
    spark.sql(s"INSERT INTO $name VALUES $rows")
    ()
  }

  private def meta(view: String): MvMetadata =
    MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get

  /** Each input's recorded change-feed mode and whether it skips change commits, by table name. */
  private def inputs(view: String): Map[String, (String, Boolean)] =
    DeltaInputs.recordedPolicies(meta(view)).map { case (name, policy) =>
      name.split('.').last -> (policy.mode -> policy.skip)
    }

  private def usual(view: String): Unit = meta(view).properties should not contain key(DeltaSourcePolicy.Property)

  private def messages(error: Throwable): String =
    Iterator.iterate(error)(_.getCause).takeWhile(_ != null).map(e => String.valueOf(e.getMessage)).mkString(" | ")

  it("skips change commits of inputs in a listed database and reads every other input exactly") {
    table("did_src.did_events", "id INT, v INT", Cdf)("(1, 10), (2, 20)")
    table("did_ref.did_rates", "id INT, v INT", Cdf)("(1, 10)")
    table("did_seed", "k INT, label STRING")("(1, 'a'), (2, 'b')")
    withConf(Listed -> "did_src", FeatureGate.CreateDefaultRefreshPolicyKey -> "INCREMENTAL STRICT") {
      sql("CREATE MATERIALIZED VIEW did_events_mv AS SELECT id, v FROM did_src.did_events")
      sql("CREATE MATERIALIZED VIEW did_seed_mv AS SELECT k, label FROM did_seed")
      sql("CREATE MATERIALIZED VIEW did_rates_mv AS SELECT id, v FROM did_ref.did_rates")
    }
    inputs("did_events_mv") shouldBe Map("did_events" -> ("cdf" -> true))
    inputs("did_seed_mv") shouldBe Map("did_seed" -> ("log" -> false))
    usual("did_rates_mv")
    meta("did_events_mv").refreshPolicy shouldBe RefreshPolicy.IncrementalStrict

    spark.sql("UPDATE did_src.did_events SET v = 11 WHERE id = 1")
    spark.sql("INSERT INTO did_src.did_events VALUES (3, 30)")
    spark.sql("UPDATE did_seed SET label = 'z' WHERE k = 1")
    spark.sql("UPDATE did_ref.did_rates SET v = 12 WHERE id = 1")
    Seq("did_events_mv", "did_seed_mv", "did_rates_mv").foreach(refreshMv)
    assertMvCorrect("did_events_mv", "SELECT * FROM VALUES (1, 10), (2, 20), (3, 30) AS t(id, v)")
    assertMvCorrect("did_seed_mv", "SELECT k, label FROM did_seed")
    assertMvCorrect("did_rates_mv", "SELECT id, v FROM did_ref.did_rates")

    // A definition that reads a listed table more than once declares its options at every occurrence.
    table("did_src.did_pulls", "id INT, part INT, stamp INT", Cdf)("(1, 1, 1), (2, 1, 1), (3, 0, 9)")
    val latest =
      """WITH p AS (SELECT MAX(part) AS part FROM did_src.did_pulls),
        | s AS (SELECT a.part, MAX(a.stamp) AS stamp FROM did_src.did_pulls a JOIN p ON a.part = p.part GROUP BY a.part)
        | SELECT DISTINCT t.id, t.part, t.stamp FROM did_src.did_pulls t JOIN s ON t.part = s.part AND t.stamp = s.stamp
        | WHERE t.id > 0""".stripMargin
    withConf(Listed -> "did_src") {
      sql(s"CREATE MATERIALIZED VIEW did_pulls_mv REFRESH POLICY INCREMENTAL STRICT AS $latest")
    }
    inputs("did_pulls_mv") shouldBe Map("did_pulls" -> ("cdf" -> true))
    spark.sql("INSERT INTO did_src.did_pulls VALUES (4, 1, 2), (5, 1, 2)")
    refreshMv("did_pulls_mv")
    assertMvCorrect("did_pulls_mv", latest)

    // Every occurrence of an input agrees: an exact annotation on each read overrides the list, and a
    // definition that annotates only some reads is refused.
    val exact = latest.replace("FROM did_src.did_pulls", "FROM did_src.did_pulls WITH ('skipChangeCommits'='false')")
    val mixed = latest.replace("did_src.did_pulls t", "did_src.did_pulls WITH ('skipChangeCommits'='false') t")
    withConf(Listed -> "did_src") {
      sql(s"CREATE MATERIALIZED VIEW did_pulls_exact_mv REFRESH POLICY INCREMENTAL STRICT AS $exact")
      messages(intercept[Exception](sql(s"CREATE MATERIALIZED VIEW did_pulls_mixed_mv AS $mixed"))) should
        include("did_src.did_pulls")
    }
    inputs("did_pulls_exact_mv") shouldBe Map("did_pulls" -> ("cdf" -> false))
    MvCatalog.lookup(spark, TableIdentifier("did_pulls_mixed_mv")) shouldBe None
    spark.sql("UPDATE did_src.did_pulls SET id = 40 WHERE id = 4")
    refreshMv("did_pulls_exact_mv")
    assertMvCorrect("did_pulls_exact_mv", latest)
  }

  it("matches the listed databases against each Delta table a stored view reads") {
    table("did_src.did_east", "id INT, v INT", Cdf)("(1, 10)")
    table("did_src.did_west", "id INT, v INT", Cdf)("(2, 20)")
    table("did_ref.did_north", "id INT, v INT", Cdf)("(3, 30)")
    spark.sql(
      "CREATE VIEW did_ref.did_regions_v AS SELECT id, v FROM did_src.did_east UNION ALL " +
        "SELECT id, v FROM did_src.did_west UNION ALL SELECT id, v FROM did_ref.did_north"
    )
    withConf(Listed -> "did_src") {
      sql("CREATE MATERIALIZED VIEW did_regions_mv AS SELECT id, v FROM did_ref.did_regions_v")
    }
    inputs("did_regions_mv") shouldBe Map(
      "did_east"  -> ("cdf" -> true),
      "did_west"  -> ("cdf" -> true),
      "did_north" -> ("cdf" -> false)
    )

    spark.sql("UPDATE did_src.did_east SET v = 11 WHERE id = 1")
    spark.sql("UPDATE did_ref.did_north SET v = 31 WHERE id = 3")
    spark.sql("INSERT INTO did_src.did_west VALUES (4, 40)")
    refreshMv("did_regions_mv")
    assertMvCorrect("did_regions_mv", "SELECT * FROM VALUES (1, 10), (2, 20), (4, 40), (3, 31) AS t(id, v)")
  }

  it("keeps the rows of a listed input that a predicate DELETE empties") {
    table("did_src.did_retained", "region STRING, id INT", Cdf)("('x', 1), ('x', 2)")
    withConf(Listed -> "did_src") {
      sql(
        "CREATE MATERIALIZED VIEW did_retained_mv REFRESH POLICY INCREMENTAL STRICT AS " +
          "SELECT region, id FROM did_src.did_retained"
      )
    }
    spark.sql("DELETE FROM did_src.did_retained WHERE region = 'x'")
    spark.table("did_src.did_retained").count() shouldBe 0L
    refreshMv("did_retained_mv")
    assertMvCorrect("did_retained_mv", "SELECT * FROM VALUES ('x', 1), ('x', 2) AS t(region, id)")

    spark.sql("INSERT INTO did_src.did_retained VALUES ('y', 3)")
    refreshMv("did_retained_mv")
    assertMvCorrect("did_retained_mv", "SELECT * FROM VALUES ('x', 1), ('x', 2), ('y', 3) AS t(region, id)")
  }

  it("reads a seed in another database exactly through every DELETE and INSERT rewrite") {
    table("did_seeds.did_date_dim", "d INT, label STRING")("(1, 'a'), (2, 'b')")
    val query = "SELECT d, label FROM did_seeds.did_date_dim"
    withConf(Listed -> "did_src") {
      sql(s"CREATE MATERIALIZED VIEW did_dates_mv REFRESH POLICY INCREMENTAL STRICT AS $query")
    }
    inputs("did_dates_mv") shouldBe Map("did_date_dim" -> ("log" -> false))

    spark.sql("DELETE FROM did_seeds.did_date_dim")
    spark.sql("INSERT INTO did_seeds.did_date_dim VALUES (1, 'a'), (2, 'b'), (3, 'c')")
    refreshMv("did_dates_mv")
    assertMvCorrect("did_dates_mv", query)
    spark.sql("DELETE FROM did_seeds.did_date_dim")
    refreshMv("did_dates_mv")
    spark.sql("INSERT INTO did_seeds.did_date_dim VALUES (1, 'z')")
    refreshMv("did_dates_mv")
    assertMvCorrect("did_dates_mv", query)
  }

  it("lets a table property override the list in either direction") {
    table(
      "did_src.did_corrected",
      "id INT, v INT",
      "TBLPROPERTIES ('delta.enableChangeDataFeed'='true', 'openivm.skipChangeCommits'='false')"
    )("(1, 10), (2, 20)")
    table(
      "did_marked",
      "id INT, v INT",
      "TBLPROPERTIES ('delta.enableChangeDataFeed'='true', 'openivm.skipChangeCommits'='TRUE')"
    )("(1, 10), (2, 20)")
    withConf(Listed -> "did_src") {
      sql("CREATE MATERIALIZED VIEW did_corrected_mv AS SELECT id, v FROM did_src.did_corrected")
    }
    sql("CREATE MATERIALIZED VIEW did_marked_mv AS SELECT id, v FROM did_marked")
    usual("did_corrected_mv")
    inputs("did_marked_mv") shouldBe Map("did_marked" -> ("cdf" -> true))

    spark.sql("UPDATE did_src.did_corrected SET v = 11 WHERE id = 1")
    spark.sql("UPDATE did_marked SET v = 11 WHERE id = 1")
    refreshMv("did_corrected_mv")
    refreshMv("did_marked_mv")
    assertMvCorrect("did_corrected_mv", "SELECT id, v FROM did_src.did_corrected")
    assertMvCorrect("did_marked_mv", "SELECT * FROM VALUES (1, 10), (2, 20) AS t(id, v)")
  }

  it("refuses a list naming the view's own database, and a table property that is not a boolean") {
    table("did_own_src", "id INT", Cdf)("(1)")
    spark.sql("CREATE DATABASE IF NOT EXISTS did_src")
    val create = "CREATE MATERIALIZED VIEW did_own_mv AS SELECT id FROM did_own_src"
    withConf(Listed -> "did_src, default") {
      messages(intercept[Exception](sql(create))) should (include(Listed) and include("did_own_mv"))
    }
    table("did_bad", "id INT", "TBLPROPERTIES ('openivm.skipChangeCommits'='maybe')")("(1)")
    messages(intercept[Exception](sql("CREATE MATERIALIZED VIEW did_bad_mv AS SELECT id FROM did_bad"))) should
      include("openivm.skipChangeCommits")
    Seq("did_own_mv", "did_bad_mv").foreach(view => MvCatalog.lookup(spark, TableIdentifier(view)) shouldBe None)
  }

  it("leaves out a listed database that does not exist and names it") {
    table("did_src.did_clicks", "id INT, v INT", Cdf)("(1, 10), (2, 20)")
    val body = "AS SELECT id, v FROM did_src.did_clicks"
    def unresolved(node: JsonNode): Seq[String] =
      Option(node.get("unresolved_listed_databases")).toSeq.flatMap(_.elements().asScala.map(_.asText()))
    val mapper = new ObjectMapper()
    withConf(Listed -> "did_absent_db, did_src") {
      val explained = sql(s"EXPLAIN CREATE MATERIALIZED VIEW did_clicks_preview_mv $body").head().getString(0)
      unresolved(mapper.readTree(explained).get("delta_inputs")) shouldBe Seq("did_absent_db")
      sql(s"CREATE MATERIALIZED VIEW did_clicks_mv $body")
      // Only a read in the missing database fails, as Spark reports any missing table.
      messages(
        intercept[Exception](sql("CREATE MATERIALIZED VIEW did_lost_mv AS SELECT id FROM did_absent_db.t"))
      ) should
        (include("TABLE_OR_VIEW_NOT_FOUND") and not include (Listed))
    }
    inputs("did_clicks_mv") shouldBe Map("did_clicks" -> ("cdf" -> true))
    val created =
      RefreshEvidence.evidence(spark, "did_clicks_mv", RefreshEvidence.createRefreshId(spark, "did_clicks_mv"))
    unresolved(mapper.readTree(created)) shouldBe Seq("did_absent_db")

    spark.sql("UPDATE did_src.did_clicks SET v = 11 WHERE id = 1")
    spark.sql("INSERT INTO did_src.did_clicks VALUES (3, 30)")
    refreshMv("did_clicks_mv")
    assertMvCorrect("did_clicks_mv", "SELECT * FROM VALUES (1, 10), (2, 20), (3, 30) AS t(id, v)")
  }

  it("lets a written option win, with or without a change-feed mode, and keeps FULL views on the usual path") {
    table("did_src.did_sales", "region_id INT, amount INT", Cdf)("(1, 10), (2, 20), (1, 5)")
    table("did_src.did_regions", "id INT, label STRING", Cdf)("(1, 'north'), (2, 'south')")
    val body =
      "SELECT s.region_id, r.label, SUM(s.amount) AS total FROM did_src.did_sales AS s " +
        "LEFT JOIN did_src.did_regions %s AS r ON s.region_id = r.id GROUP BY s.region_id, r.label"
    withConf(Listed -> "did_src") {
      sql("CREATE MATERIALIZED VIEW did_mixed_mv AS " + body.format("WITH ('skipChangeCommits'='false')"))
      sql("CREATE MATERIALIZED VIEW did_full_mv REFRESH POLICY FULL AS SELECT region_id, amount FROM did_src.did_sales")
    }
    inputs("did_mixed_mv") shouldBe Map("did_sales" -> ("cdf" -> true), "did_regions" -> ("cdf" -> false))
    usual("did_full_mv")

    spark.sql("INSERT INTO did_src.did_sales VALUES (2, 7)")
    spark.sql("UPDATE did_src.did_regions SET label = 'south-east' WHERE id = 2")
    refreshMv("did_mixed_mv")
    refreshMv("did_full_mv")
    assertMvCorrect("did_mixed_mv", body.format(""))
    assertMvCorrect("did_full_mv", "SELECT region_id, amount FROM did_src.did_sales")
  }

  it("keeps recorded options on a rerun of the same definition and gives a new definition the current defaults") {
    table("did_src.did_feed", "id INT, v INT", Cdf)("(1, 10), (2, 20)")
    val body = "AS SELECT id, v FROM did_src.did_feed"
    withConf(Listed -> "did_src") {
      sql(s"CREATE MATERIALIZED VIEW IF NOT EXISTS did_kept_mv $body")
    }
    sql(s"CREATE MATERIALIZED VIEW IF NOT EXISTS did_kept_mv $body")
    sql(s"CREATE OR REPLACE MATERIALIZED VIEW did_kept_mv $body")
    inputs("did_kept_mv") shouldBe Map("did_feed" -> ("cdf" -> true))
    spark.sql("UPDATE did_src.did_feed SET v = 11 WHERE id = 1")
    spark.sql("INSERT INTO did_src.did_feed VALUES (3, 30)")
    sql(s"CREATE OR REPLACE MATERIALIZED VIEW did_kept_mv $body")
    assertMvCorrect("did_kept_mv", "SELECT * FROM VALUES (1, 10), (2, 20), (3, 30) AS t(id, v)")

    sql(s"CREATE MATERIALIZED VIEW did_moved_mv $body")
    usual("did_moved_mv")
    val changed = s"CREATE OR REPLACE MATERIALIZED VIEW did_moved_mv $body WHERE v > 0"
    withConf(Listed -> "did_src") {
      sql(s"CREATE OR REPLACE MATERIALIZED VIEW did_moved_mv $body")
      usual("did_moved_mv")
      messages(intercept[Exception](sql(changed))) should include("explicit lifecycle change")
      usual("did_moved_mv")
      sql("DROP MATERIALIZED VIEW did_moved_mv")
      sql(changed)
    }
    inputs("did_moved_mv") shouldBe Map("did_feed" -> ("cdf" -> true))
  }

  it("explains how CREATE reads each input and what chose it") {
    table("did_src.did_far_events", "id INT, k INT", Cdf)("(1, 1)")
    table("did_near_seed", "k INT, label STRING")("(1, 'a')")
    val query =
      "SELECT e.k, s.label, COUNT(*) AS n FROM did_src.did_far_events e LEFT JOIN did_near_seed s ON e.k = s.k " +
        "GROUP BY e.k, s.label"
    def explained(clause: String = ""): JsonNode =
      new ObjectMapper()
        .readTree(sql(s"EXPLAIN CREATE MATERIALIZED VIEW did_explained_mv $clause AS $query").head().getString(0))
        .get("delta_inputs")
    def entries(node: JsonNode): Map[String, (String, Boolean, String)] =
      node
        .get("inputs")
        .elements()
        .asScala
        .map { input =>
          input.get("name").asText().split('.').last -> ((
            input.get("change_feed_mode").asText(),
            input.get("skip_change_commits").asBoolean(),
            input.get("options").asText()
          ))
        }
        .toMap

    val listed = withConf(Listed -> "did_src")(explained())
    listed.get("relation_local").asBoolean() shouldBe true
    entries(listed) shouldBe Map(
      "did_far_events" -> (("cdf", true, "listed_database")),
      "did_near_seed"  -> (("log", false, "default"))
    )
    // The clause's policy decides, as at CREATE: a FULL view reads its inputs the usual way.
    val full = withConf(Listed -> "did_src")(explained("REFRESH POLICY FULL"))
    full.get("relation_local").asBoolean() shouldBe false
    entries(full) shouldBe Map(
      "did_far_events" -> (("snapshot", false, "session")),
      "did_near_seed"  -> (("snapshot", false, "session"))
    )
    // Whatever the session's default policy, each clause gets the inputs its CREATE then records.
    withConf(Listed -> "did_src", FeatureGate.CreateDefaultRefreshPolicyKey -> "INCREMENTAL STRICT") {
      entries(explained("REFRESH POLICY FULL")) shouldBe entries(full)
      sql(s"CREATE MATERIALIZED VIEW did_explained_full_mv REFRESH POLICY FULL AS $query")
    }
    usual("did_explained_full_mv")
    val maintained = withConf(Listed -> "did_src", FeatureGate.CreateDefaultRefreshPolicyKey -> "FULL") {
      val node = explained("REFRESH POLICY INCREMENTAL")
      sql(s"CREATE MATERIALIZED VIEW did_explained_incremental_mv REFRESH POLICY INCREMENTAL AS $query")
      node
    }
    maintained.get("relation_local").asBoolean() shouldBe true
    entries(maintained) shouldBe entries(listed)
    inputs("did_explained_incremental_mv") shouldBe Map(
      "did_far_events" -> ("cdf" -> true),
      "did_near_seed"  -> ("log" -> false)
    )
    spark.sql("ALTER TABLE did_near_seed SET TBLPROPERTIES ('delta.enableChangeDataFeed'='true')")
    val session = explained()
    session.get("relation_local").asBoolean() shouldBe false
    entries(session) shouldBe Map(
      "did_far_events" -> (("cdf", false, "session")),
      "did_near_seed"  -> (("cdf", false, "session"))
    )
    val written = new ObjectMapper()
      .readTree(
        sql(
          "EXPLAIN CREATE MATERIALIZED VIEW did_written_mv AS SELECT k, label FROM did_near_seed " +
            "WITH ('changeFeedMode'='log', 'skipChangeCommits'='true')"
        ).head().getString(0)
      )
      .get("delta_inputs")
    written.get("relation_local").asBoolean() shouldBe true
    entries(written) shouldBe Map("did_near_seed" -> (("log", true, "sql")))
  }

  it("leaves streaming tables as they were") {
    table("did_src.did_stream_in", "id INT, v INT", Cdf)("(1, 10)")
    def run(): String = {
      val status = spark
        .sql(
          "CREATE STREAMING TABLE did_stream OPTIONS ('trigger'='availableNow') AS SELECT id, v FROM " +
            "STREAM(did_src.did_stream_in) WITH ('ignoreChanges'='true', 'ignoreDeletes'='true')"
        )
        .head()
      val queryId = status.getAs[String]("query_id")
      Option(spark.streams.get(queryId)).foreach(q => q.awaitTermination(120000L) shouldBe true)
      queryId
    }
    val queryId = run()
    spark.sql("UPDATE did_src.did_stream_in SET v = 11 WHERE id = 1")
    withConf(Listed -> "did_src")(run()) shouldBe queryId
    assertMvCorrect("did_stream", "SELECT * FROM VALUES (1, 10), (1, 11) AS t(id, v)")
  }
}
