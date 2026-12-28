package org.openivm.spark.commands

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{CdfChangeAvailability, CdfWatermarkCatalog, LogInputs, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.util.regex.Pattern

import scala.jdk.CollectionConverters._
import scala.util.Try

/** In CDF mode a view reads a Delta input without a change data feed, such as a seed another project created and
  * reloads in place, from its Delta log: exactly, deletion vectors included, under INCREMENTAL STRICT.
  */
class CdfLogInputCdfSpec extends IvmParitySpecBase("cdf-log-input") with CdfMode {

  private val json = new ObjectMapper()

  // A seed outside OpenIVM: no change data feed, deletion vectors on.
  private def seed(table: String, columns: String, rows: String): Unit = {
    spark.sql(
      s"CREATE TABLE $table ($columns) USING DELTA " +
        "TBLPROPERTIES ('delta.enableChangeDataFeed'='false', 'delta.enableDeletionVectors'='true')"
    )
    spark.sql(s"INSERT INTO $table VALUES $rows")
  }

  // The adapter's in-place reload: every row deleted, then the new rows appended.
  private def reload(table: String, rows: String): Unit = {
    spark.sql(s"DELETE FROM $table")
    spark.sql(s"INSERT INTO $table VALUES $rows")
  }

  private def properties(mv: String): Map[String, String] =
    MvCatalog.lookupStored(spark, TableIdentifier(mv)).get.properties

  private def dimension(roster: String, sightings: String): String =
    s"""WITH roster AS (SELECT LOWER(TRIM(alias)) AS owner_alias, display_name, active FROM $roster),
       |all_aliases AS (SELECT owner_alias FROM roster UNION SELECT owner_alias FROM $sightings),
       |unified AS (
       |  SELECT a.owner_alias, r.display_name, r.active, s.n
       |  FROM all_aliases a
       |  LEFT JOIN roster r ON a.owner_alias = r.owner_alias
       |  LEFT JOIN $sightings s ON a.owner_alias = s.owner_alias)
       |SELECT CAST(ROW_NUMBER() OVER (ORDER BY owner_alias, STRUCT(*)) AS INT) AS owner_key,
       |  owner_alias, display_name, active, COALESCE(n, 0) AS n
       |FROM unified""".stripMargin

  it("keeps STRICT projection and grouped views over a seed exact across in-place reloads") {
    seed("cli_seed", "id INT, grp STRING, v INT", "(1, 'a', 10), (2, 'a', 20), (3, 'b', 5)")
    val projection = "SELECT id, grp, v FROM cli_seed WHERE v > 1"
    val grouped    = "SELECT grp, COUNT(*) AS n, SUM(v) AS s FROM cli_seed GROUP BY grp"
    sql(s"CREATE MATERIALIZED VIEW cli_proj REFRESH POLICY INCREMENTAL STRICT AS $projection")
    sql(s"CREATE MATERIALIZED VIEW cli_grp REFRESH POLICY INCREMENTAL STRICT AS $grouped")
    Seq(
      "(1, 'a', 10), (2, 'a', 25), (4, 'c', 7)",
      "(2, 'a', 25), (4, 'c', 1), (5, 'b', 30), (6, 'b', 31)",
      "(6, 'd', 2)"
    ).foreach { rows =>
      reload("cli_seed", rows)
      spark.sql("UPDATE cli_seed SET v = v + 1 WHERE grp = 'a'")
      refreshMv("cli_proj")
      refreshMv("cli_grp")
      withClue(s"after reload $rows: ") {
        assertMvCorrect("cli_proj", projection)
        assertMvCorrect("cli_grp", grouped)
      }
    }
  }

  it("accepts a keyed dimension over a seed and a view, and keeps it exact across in-place reloads") {
    seed(
      "cli_roster",
      "alias STRING, display_name STRING, active BOOLEAN",
      "('Ann', 'Ann A', true), ('bob ', 'Bob B', false)"
    )
    sql("CREATE TABLE cli_events (owner_alias STRING, kind STRING) USING DELTA")
    sql("INSERT INTO cli_events VALUES ('ann', 'x'), ('cy', 'y'), ('cy', 'z')")
    sql(
      "CREATE MATERIALIZED VIEW cli_sightings AS SELECT owner_alias, COUNT(*) AS n FROM cli_events GROUP BY owner_alias"
    )
    val query = dimension("cli_roster", "cli_sightings")
    sql(s"CREATE MATERIALIZED VIEW cli_dim REFRESH POLICY INCREMENTAL STRICT AS $query")
    val recorded = json.readTree(properties("cli_dim").getOrElse("_ivm_log_inputs_v1", "[]")).elements().asScala.toSeq
    recorded.map(_.path("source").asText().split('.').last) shouldBe Seq("cli_roster")
    val explained = json.readTree(
      sql(s"EXPLAIN CREATE MATERIALIZED VIEW cli_dim_plan REFRESH POLICY INCREMENTAL STRICT AS $query")
        .head()
        .getString(0)
    )
    val explainedInputs = explained.path("log_inputs").elements().asScala.toSeq
    explainedInputs.map(_.path("source").asText().split('.').last) shouldBe Seq("cli_roster")
    explainedInputs.map(i => i.path("mode").asText() -> i.path("reason").asText()) shouldBe Seq(
      "log" -> "cdf_unavailable"
    )
    assertMvCorrect("cli_dim", query)
    Seq(
      "('Ann', 'Ann A', true), ('bob', 'Bob B', true), ('dee', 'Dee D', true)",
      "('dee', 'Dee D', false), ('eve', 'Eve E', true)"
    ).zipWithIndex.foreach { case (rows, i) =>
      reload("cli_roster", rows)
      sql(s"INSERT INTO cli_events VALUES ('eve', 'x$i'), ('ann', 'y$i')")
      refreshMv("cli_sightings")
      refreshMv("cli_dim")
      withClue(s"after reload ${i + 1}: ")(assertMvCorrect("cli_dim", query))
    }
  }

  it("reads one view's change-feed input and its seed together") {
    seed("cli_regions", "id INT, label STRING", "(1, 'north'), (2, 'south')")
    sql("CREATE TABLE cli_sales (region_id INT, amount INT) USING DELTA")
    sql("INSERT INTO cli_sales VALUES (1, 10), (2, 20), (1, 5)")
    val query =
      "SELECT r.label, SUM(s.amount) AS total FROM cli_sales s JOIN cli_regions r ON s.region_id = r.id GROUP BY r.label"
    sql(s"CREATE MATERIALIZED VIEW cli_mixed REFRESH POLICY INCREMENTAL STRICT AS $query")
    reload("cli_regions", "(1, 'north'), (2, 'south'), (3, 'east')")
    sql("INSERT INTO cli_sales VALUES (3, 7), (2, 1)")
    refreshMv("cli_mixed")
    assertMvCorrect("cli_mixed", query)
    spark.sql("UPDATE cli_regions SET label = 'west' WHERE id = 2")
    sql("DELETE FROM cli_sales WHERE amount = 5")
    refreshMv("cli_mixed")
    assertMvCorrect("cli_mixed", query)
  }

  it("still refuses, typed, a seed whose rows its log cannot compare") {
    spark.sql(
      "CREATE TABLE cli_tags (alias STRING, display_name STRING, active BOOLEAN, attrs MAP<STRING, STRING>) " +
        "USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='false')"
    )
    spark.sql("INSERT INTO cli_tags VALUES ('ann', 'Ann A', true, map('k', 'v'))")
    sql("CREATE TABLE cli_more (owner_alias STRING, kind STRING) USING DELTA")
    sql("INSERT INTO cli_more VALUES ('ann', 'x')")
    sql(
      "CREATE MATERIALIZED VIEW cli_more_seen AS SELECT owner_alias, COUNT(*) AS n FROM cli_more GROUP BY owner_alias"
    )
    val refused = intercept[AnalysisException] {
      sql(
        s"CREATE MATERIALIZED VIEW cli_tag_dim REFRESH POLICY INCREMENTAL STRICT AS ${dimension("cli_tags", "cli_more_seen")}"
      )
    }
    refused.getMessage should include("delta.enableChangeDataFeed")
    refused.getMessage should include("cli_tags")
    spark.catalog.tableExists("cli_tag_dim") shouldBe false
  }

  // Spark's set operations reject VARIANT as they do MAP, so a commit that rewrites the seed's files can't be read as
  // the difference of its rows: appends stay incremental, and an UPDATE refuses as for a MAP column, rows kept.
  private def refusesRewrittenVariant(seed: String, view: String, from: String): Unit = {
    assume(!org.apache.spark.SPARK_VERSION.startsWith("3."), "Spark 3.5 has no VARIANT type")
    spark.sql(
      s"CREATE TABLE $seed (id INT, label STRING, doc VARIANT) USING DELTA " +
        "TBLPROPERTIES ('delta.enableChangeDataFeed'='false', 'delta.enableDeletionVectors'='false')"
    )
    spark.sql(s"""INSERT INTO $seed VALUES (1, 'a', parse_json('{"k":1}'))""")
    sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS SELECT id, label FROM $from")
    spark.sql(s"""INSERT INTO $seed VALUES (2, 'b', parse_json('{"k":2}'))""")
    refreshMv(view)
    assertMvCorrect(view, s"SELECT id, label FROM $seed")
    val rows    = spark.table(view).collect().map(_.toString).toSeq.sorted
    val version = mvDataVersion(view)
    spark.sql(s"UPDATE $seed SET label = 'z' WHERE id = 1")
    val refused = intercept[Exception](refreshMv(view))
    Iterator
      .iterate[Throwable](refused)(_.getCause)
      .takeWhile(_ != null)
      .map(e => String.valueOf(e.getMessage))
      .mkString(" ") should include("containing maps or variants")
    spark.table(view).collect().map(_.toString).toSeq.sorted shouldBe rows
    mvDataVersion(view) shouldBe version
  }

  it("refuses an UPDATE of a VARIANT seed it reads from its log, as for a MAP column") {
    refusesRewrittenVariant("cli_vseed", "cli_vseed_mv", "cli_vseed")
  }

  it("refuses an UPDATE of a VARIANT seed a log-mode subscription reads, as for a MAP column") {
    refusesRewrittenVariant(
      "cli_vsub",
      "cli_vsub_mv",
      "cli_vsub WITH ('changeFeedMode'='log','skipChangeCommits'='false')"
    )
  }

  // A roster-shaped Delta table with its change data feed on and two rows.
  private def fedRoster(table: String): Unit = {
    spark.sql(
      s"CREATE TABLE $table (alias STRING, display_name STRING, active BOOLEAN) USING DELTA " +
        "TBLPROPERTIES ('delta.enableChangeDataFeed'='true')"
    )
    spark.sql(s"INSERT INTO $table VALUES ('ann', 'Ann A', true), ('bob', 'Bob B', false)")
  }

  private def setFeed(table: String, on: Boolean): Unit =
    spark.sql(s"ALTER TABLE $table SET TBLPROPERTIES ('delta.enableChangeDataFeed'='$on')")

  private def latestVersion(table: String): Long =
    spark.sql(s"DESCRIBE HISTORY $table LIMIT 1").head().getAs[Long]("version")

  /** What view `b`, an ordinary STRICT projection that reads `table` from its change data feed, does across the feed
    * turned off and on again, while `other` runs with the feed off: the refusal of its REFRESH with the table and view
    * named generically, its rows, its watermark, and the gap CdfChangeAvailability finds in the interval it reads.
    */
  private def acrossToggle(table: String, b: String)(
      other: => Unit
  ): (Option[String], Seq[String], Option[Long], Option[String]) = {
    fedRoster(table)
    sql(
      s"CREATE MATERIALIZED VIEW $b REFRESH POLICY INCREMENTAL STRICT AS SELECT alias, display_name, active FROM $table"
    )
    val source = MvCatalog.lookupStored(spark, TableIdentifier(b)).get.sourceTables.head
    properties(b).get(LogInputs.Property) shouldBe None
    setFeed(table, on = false)
    spark.sql(s"INSERT INTO $table VALUES ('cy', 'Cy C', true)")
    other
    setFeed(table, on = true)
    val start = CdfWatermarkCatalog.get(spark, b, source)
    val gap = start.flatMap(s =>
      Try(CdfChangeAvailability.unavailableReason(spark, table, s, latestVersion(table))).toOption.flatten
    )
    def generic(text: String): String =
      text.replaceAll("(?i)" + Pattern.quote(b), "<b>").replaceAll("(?i)" + Pattern.quote(table), "<t>")
    val refused = Try(refreshMv(b)).failed.toOption.map(e => generic(String.valueOf(e.getMessage)))
    val rows    = spark.table(b).select("alias", "display_name", "active").collect().map(_.toString).toSeq.sorted
    (refused, rows, CdfWatermarkCatalog.get(spark, b, source), gap)
  }

  // A keyed dimension over `roster`, which the signed input program cannot serve, so CREATE records `roster`, whose
  // feed is off, as a log input.
  private def logInputView(view: String, roster: String, prefix: String): Unit = {
    sql(s"CREATE TABLE ${prefix}_events (owner_alias STRING, kind STRING) USING DELTA")
    sql(s"INSERT INTO ${prefix}_events VALUES ('ann', 'x'), ('cy', 'y')")
    sql(
      s"CREATE MATERIALIZED VIEW ${prefix}_seen AS " +
        s"SELECT owner_alias, COUNT(*) AS n FROM ${prefix}_events GROUP BY owner_alias"
    )
    sql(
      s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS ${dimension(roster, s"${prefix}_seen")}"
    )
    LogInputs.recorded(properties(view)).map(_.split('.').last) shouldBe Seq(roster)
  }

  it("keeps a change-feed view's contract when another view records its table as a log input") {
    val withA    = acrossToggle("cli_gap_k", "cli_gap_k_b")(logInputView("cli_gap_k_a", "cli_gap_k", "cli_gap_k"))
    val withoutA = acrossToggle("cli_gap_kn", "cli_gap_kn_b")(())
    withA shouldBe withoutA
  }

  it("keeps a change-feed view's contract after the view recording its table as a log input is dropped") {
    val withA = acrossToggle("cli_gap_d", "cli_gap_d_b") {
      logInputView("cli_gap_d_a", "cli_gap_d", "cli_gap_d")
      sql("DROP MATERIALIZED VIEW cli_gap_d_a")
    }
    val withoutA = acrossToggle("cli_gap_dn", "cli_gap_dn_b")(())
    withA shouldBe withoutA
  }

  it("keeps a change-feed view's contract when a CREATE that would record its table as a log input fails") {
    val withA = acrossToggle("cli_gap_f", "cli_gap_f_b") {
      spark.sql(
        "CREATE TABLE cli_gap_f_m (owner_alias STRING, n BIGINT, attrs MAP<STRING, STRING>) USING DELTA " +
          "TBLPROPERTIES ('delta.enableChangeDataFeed'='false')"
      )
      spark.sql("INSERT INTO cli_gap_f_m VALUES ('ann', 1, map('k', 'v'))")
      val refused = intercept[AnalysisException] {
        sql(
          "CREATE MATERIALIZED VIEW cli_gap_f_a REFRESH POLICY INCREMENTAL STRICT AS " +
            dimension("cli_gap_f", "cli_gap_f_m")
        )
      }
      refused.getMessage should include("cli_gap_f_m")
      spark.catalog.tableExists("cli_gap_f_a") shouldBe false
    }
    val withoutA = acrossToggle("cli_gap_fn", "cli_gap_fn_b")(())
    withA shouldBe withoutA
  }
}
