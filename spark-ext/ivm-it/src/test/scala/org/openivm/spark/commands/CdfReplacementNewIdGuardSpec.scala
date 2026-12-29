package org.openivm.spark.commands

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{FeatureGate, LogInputs, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.io.File
import scala.jdk.CollectionConverters._

/** What still stops a view from reading a source under a new table ID as the difference of its rows (#503): a table
  * dropped and created again or moved, which no commit connects to the one the view read, a replacement read with the
  * difference turned off, rows it cannot compare as a set and a retyped column it reads. A source without a change data
  * feed, which a view reads from its Delta log, is read across a republish the same way.
  */
class CdfReplacementNewIdGuardSpec extends IvmParitySpecBase("cdf-replacement-new-id-guard") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")

  private val hash = "2b8e6f0a4c1d3e5f7a9b0c2d4e6f8a1b"
  private val json = new ObjectMapper()

  private def create(view: String, policy: String, query: String): Unit =
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}' = '$hash') " +
        s"REFRESH POLICY $policy AS $query"
    ).collect()

  private def refresh(view: String): String =
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head().getAs[String]("outcome")

  // A typed refusal that names the source, the version the view last read and why, and leaves the view as it was.
  private def refuses(view: String, fragments: String*): Unit = {
    val version = mvDataVersion(view)
    val refused = intercept[AnalysisException](refresh(view)).getMessage
    (Seq(
      CdfCreateSnapshots.SourceReplacedErrorClass,
      "INCREMENTAL STRICT refuses a full refresh",
      "source_identity_changed",
      s"REFRESH MATERIALIZED VIEW `$view` FULL"
    ) ++ fragments).foreach(fragment => refused should include(fragment))
    mvDataVersion(view) shouldBe version
  }

  private def onReplace(body: String): Seq[String] =
    json
      .readTree(sql(s"EXPLAIN CREATE MATERIALIZED VIEW crg_explain AS $body").head().getString(0))
      .get("delta_inputs")
      .get("inputs")
      .elements()
      .asScala
      .map(_.path("on_replace").asText())
      .toSeq

  it("refuses a source dropped and created again, or moved, under STRICT and rebuilds it under AUTO") {
    sql("CREATE TABLE crg_d (id INT, k STRING) USING DELTA")
    sql("INSERT INTO crg_d VALUES (1, 'a'), (2, 'b')")
    sql("CREATE TABLE crg_m (id INT, k STRING) USING DELTA")
    sql("INSERT INTO crg_m VALUES (1, 'a')")
    Seq("crg_d", "crg_m").foreach { src =>
      create(s"${src}s", "INCREMENTAL STRICT", s"SELECT id, k FROM $src")
      create(s"${src}a", "AUTO", s"SELECT id, k FROM $src")
    }
    sql("INSERT INTO crg_d VALUES (3, 'c')")
    Seq("crg_ds", "crg_da").foreach(view => refresh(view) shouldBe "incremental_executed")
    // The new log reaches past the version the views last read, under another table ID.
    sql("DROP TABLE crg_d")
    sql("CREATE TABLE crg_d (id INT, k STRING) USING DELTA")
    (5 to 7).foreach(i => sql(s"INSERT INTO crg_d VALUES ($i, 'e')"))
    refuses("crg_ds", "dropped and created again", "no commit connects the two tables")
    sql("DROP TABLE crg_m")
    sql(s"CREATE TABLE crg_m (id INT, k STRING) USING DELTA LOCATION '${new File(warehouseDir, "crg_m_moved").toURI}'")
    sql("INSERT INTO crg_m VALUES (8, 'h')")
    refuses("crg_ms", "crg_m_moved")
    Seq("crg_d", "crg_m").foreach { src =>
      refresh(s"${src}a") shouldBe "full_refresh_executed"
      assertMvCorrect(s"${src}a", s"SELECT id, k FROM $src")
    }
  }

  it("keeps the rebuild while the difference is off, then reads the same pending republish") {
    sql("CREATE TABLE crg_f (id INT, k STRING) USING DELTA")
    sql("INSERT INTO crg_f VALUES (1, 'a'), (2, 'b')")
    create("crg_fs", "INCREMENTAL STRICT", "SELECT id, k FROM crg_f")
    create("crg_fa", "AUTO", "SELECT id, k FROM crg_f")
    sql("CREATE OR REPLACE TABLE crg_f USING DELTA AS SELECT * FROM VALUES (2, 'b'), (5, 'c') AS t(id, k)")
    spark.conf.set(FeatureGate.ReplacementDiffEnabledKey, "false")
    try {
      refuses("crg_fs", s"${FeatureGate.ReplacementDiffEnabledKey} is false")
      refresh("crg_fa") shouldBe "full_refresh_executed"
      assertMvCorrect("crg_fa", "SELECT id, k FROM crg_f")
    } finally spark.conf.unset(FeatureGate.ReplacementDiffEnabledKey)
    refresh("crg_fs") shouldBe "incremental_executed"
    assertMvCorrect("crg_fs", "SELECT id, k FROM crg_f")
  }

  it("rebuilds a view whose rows it cannot compare as a set, and reports how EXPLAIN reads each replacement") {
    sql("CREATE TABLE crg_t (id INT, tags MAP<STRING, INT>) USING DELTA")
    sql("INSERT INTO crg_t VALUES (1, map('a', 1)), (2, map('b', 2))")
    val sized = "SELECT id, size(tags) AS n FROM crg_t"
    create("crg_ts", "INCREMENTAL STRICT", sized)
    create("crg_tk", "INCREMENTAL STRICT", "SELECT id FROM crg_t")
    create("crg_ta", "AUTO", sized)
    onReplace(sized) shouldBe Seq("rebaseline")
    onReplace("SELECT id FROM crg_t") shouldBe Seq("snapshot_diff")
    sql(
      "CREATE OR REPLACE TABLE crg_t USING DELTA AS " +
        "SELECT 2 AS id, map('b', 3) AS tags UNION ALL SELECT 4 AS id, map('d', 4) AS tags"
    )
    refuses("crg_ts", "cannot be compared as a set")
    refresh("crg_tk") shouldBe "incremental_executed"
    assertMvCorrect("crg_tk", "SELECT id FROM crg_t")
    refresh("crg_ta") shouldBe "full_refresh_executed"
    assertMvCorrect("crg_ta", sized)
  }

  it("refuses a republish that retypes a column the view reads, and diffs one that retypes another") {
    sql("CREATE TABLE crg_r (id INT, a INT, u INT) USING DELTA")
    sql("INSERT INTO crg_r VALUES (1, 10, 100), (2, 20, 200)")
    create("crg_ra", "INCREMENTAL STRICT", "SELECT id, a FROM crg_r")
    create("crg_ru", "INCREMENTAL STRICT", "SELECT id, u FROM crg_r")
    sql(
      "CREATE OR REPLACE TABLE crg_r USING DELTA AS SELECT id, a, CAST(u AS BIGINT) AS u " +
        "FROM VALUES (2, 20, 200), (3, 30, 5000000000) AS t(id, a, u)"
    )
    refresh("crg_ra") shouldBe "incremental_executed"
    assertMvCorrect("crg_ra", "SELECT id, a FROM crg_r")
    val version = mvDataVersion("crg_ru")
    intercept[AnalysisException](refresh("crg_ru")).getMessage should include("INCOMPATIBLE_VIEW_SCHEMA_CHANGE")
    mvDataVersion("crg_ru") shouldBe version
  }

  it("reads a republish of a seed without a change data feed, read from its Delta log, as the difference of its rows") {
    def republish(rows: String): Unit =
      spark.sql(
        "CREATE OR REPLACE TABLE crg_roster USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='false') " +
          s"AS SELECT * FROM VALUES $rows AS t(alias, display_name, active)"
      )
    spark.sql(
      "CREATE TABLE crg_roster (alias STRING, display_name STRING, active BOOLEAN) USING DELTA " +
        "TBLPROPERTIES ('delta.enableChangeDataFeed'='false')"
    )
    spark.sql("INSERT INTO crg_roster VALUES ('Ann', 'Ann A', true), ('bob ', 'Bob B', false)")
    sql("CREATE TABLE crg_events (owner_alias STRING, kind STRING) USING DELTA")
    sql("INSERT INTO crg_events VALUES ('ann', 'x'), ('cy', 'y'), ('cy', 'z')")
    sql(
      "CREATE MATERIALIZED VIEW crg_sightings AS SELECT owner_alias, COUNT(*) AS n FROM crg_events GROUP BY owner_alias"
    )
    val query =
      """WITH roster AS (SELECT LOWER(TRIM(alias)) AS owner_alias, display_name, active FROM crg_roster),
        |all_aliases AS (SELECT owner_alias FROM roster UNION SELECT owner_alias FROM crg_sightings),
        |unified AS (
        |  SELECT a.owner_alias, r.display_name, r.active, s.n
        |  FROM all_aliases a
        |  LEFT JOIN roster r ON a.owner_alias = r.owner_alias
        |  LEFT JOIN crg_sightings s ON a.owner_alias = s.owner_alias)
        |SELECT CAST(ROW_NUMBER() OVER (ORDER BY owner_alias, STRUCT(*)) AS INT) AS owner_key,
        |  owner_alias, display_name, active, COALESCE(n, 0) AS n
        |FROM unified""".stripMargin
    create("crg_dim", "INCREMENTAL STRICT", query)
    val logInputs = MvCatalog
      .lookupStored(spark, TableIdentifier("crg_dim"))
      .get
      .properties
      .get(LogInputs.Property)
      .toSeq
      .flatMap(json.readTree(_).elements().asScala.map(_.path("source").asText().split('.').last))
    logInputs shouldBe Seq("crg_roster")
    onReplace(query) shouldBe Seq("snapshot_diff", "rebaseline")
    republish("('Ann', 'Ann A', true), ('bob', 'Bob B', true), ('dee', 'Dee D', true)")
    sql("INSERT INTO crg_events VALUES ('dee', 'x')")
    refreshMv("crg_sightings")
    refresh("crg_dim") shouldBe "incremental_executed"
    assertMvCorrect("crg_dim", query)
    republish("('dee', 'Dee D', true), ('Ann', 'Ann A', true), ('bob', 'Bob B', true)")
    refresh("crg_dim") shouldBe "noop_fast_exit"
    assertMvCorrect("crg_dim", query)
  }
}
