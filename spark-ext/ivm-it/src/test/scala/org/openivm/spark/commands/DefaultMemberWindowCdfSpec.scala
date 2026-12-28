package org.openivm.spark.commands

import org.apache.spark.sql.{AnalysisException, Row}
import org.openivm.spark.common.{CdfWatermarkCatalog, FeatureGate, MvCatalog, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A dimension can add a constant default member only while no row has its key: a constant row filtered on a COUNT(*)
  * over all rows that reads the latest row per key. That row only ever holds its constant key, so a refresh repairs
  * the key whenever an input under it changes, counting only the rows with that key, as they enter and leave. A
  * constant row repeated per input row still fails closed, and CREATE refuses a member that takes its key from an
  * aggregate.
  */
class DefaultMemberWindowCdfSpec extends IvmParitySpecBase("default-member-window") with CdfMode {
  override protected def extraSparkConf: Map[String, String] =
    Map(FeatureGate.ProfileRefreshKey -> "true", FeatureGate.StateSyncAsyncEnabledKey -> "false")

  private val hash = "0123456789abcdef0123456789abcdef"

  private def create(view: String, query: String): Unit = {
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash') " +
        s"REFRESH POLICY INCREMENTAL STRICT AS $query"
    )
    assertMvCorrect(view, query)
  }

  private def refresh(view: String): Row =
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()

  private def maintains(views: Seq[(String, String)], changes: Seq[String]): Unit = {
    views.foreach { case (view, query) => create(view, query) }
    changes.foreach { change =>
      sql(change)
      views.foreach { case (view, query) =>
        withClue(s"$view after $change: ") {
          val row = refresh(view)
          row.getAs[String]("outcome") shouldBe "incremental_executed"
          assertMvCorrect(view, query)
          val counts = RefreshProfileCatalog
            .scanAll(spark)
            .filter(s => s.refreshId == row.getAs[String]("refresh_id") && s.stepName == "window_guarded_row")
          counts.map(_.detail).distinct shouldBe Seq("bounded=true")
        }
      }
    }
  }

  private def tables(p: String): Unit = {
    sql(s"CREATE TABLE ${p}_rows (id STRING, tier STRING, label STRING, updated DATE) USING DELTA")
    sql(s"CREATE TABLE ${p}_listed (id STRING) USING DELTA")
    sql(
      s"INSERT INTO ${p}_rows VALUES ('a', 'gold', 'red', DATE'2026-12-01'), ('a', 'silver', 'blue', DATE'2026-11-01'), " +
        "('b', 'bronze', 'None', DATE'2026-12-02')"
    )
    sql(s"INSERT INTO ${p}_listed VALUES ('a'), ('c')")
  }

  private def latest(p: String): String =
    s"""ranked AS (
       | SELECT id, tier, label, ROW_NUMBER() OVER (PARTITION BY id
       |  ORDER BY updated DESC NULLS LAST, tier ASC NULLS LAST, label ASC NULLS LAST, STRUCT(*)) AS rn
       | FROM ${p}_rows
       |), latest_rows AS (SELECT id, tier, label FROM ranked WHERE rn = 1)""".stripMargin

  private def listed(p: String): String =
    s"""missing AS (
       | SELECT DISTINCT r.id, CAST(NULL AS STRING) AS tier, CAST(NULL AS STRING) AS label
       | FROM ${p}_listed r LEFT JOIN latest_rows c ON r.id = c.id WHERE r.id IS NOT NULL AND c.id IS NULL
       |)""".stripMargin

  private def withDefault(value: String): String =
    s"""fallback AS (
       | SELECT '0000' AS id, $value AS tier, $value AS label
       | FROM (SELECT COUNT(*) AS matches FROM combined WHERE id = '0000') WHERE matches = 0
       |), final AS (SELECT * FROM combined UNION DISTINCT SELECT * FROM fallback)
       |SELECT id, COALESCE(NULLIF(tier, ''), 'Unknown') AS o, COALESCE(NULLIF(label, ''), 'Unknown') AS w
       |FROM final""".stripMargin

  it("adds the default member over the latest row per key only while no row has its key") {
    tables("dmw_a")
    maintains(
      Seq(
        "dmw_a_mv" ->
          s"WITH ${latest("dmw_a")}, combined AS (SELECT * FROM latest_rows), ${withDefault("CAST(NULL AS STRING)")}"
      ),
      Seq(
        "INSERT INTO dmw_a_rows VALUES ('c', 'gold', 'red', DATE'2026-12-10'), ('a', 'iron', 'Blank', DATE'2026-12-11')",
        "INSERT INTO dmw_a_rows VALUES ('0000', 'gold', '', DATE'2026-12-12'), (NULL, 'bronze', 'blue', DATE'2026-12-12')",
        "UPDATE dmw_a_rows SET tier = 'bronze' WHERE id = '0000'",
        "UPDATE dmw_a_rows SET updated = DATE'2026-10-01' WHERE id = 'a' AND tier = 'iron'",
        "DELETE FROM dmw_a_rows WHERE id = '0000'",
        "DELETE FROM dmw_a_rows WHERE id = 'b' OR id IS NULL"
      )
    )
  }

  it("adds the default member over latest rows and the keys a lookup lists without one") {
    tables("dmw_b")
    val combined = s"${latest("dmw_b")}, ${listed("dmw_b")}, " +
      "combined AS (SELECT * FROM latest_rows UNION DISTINCT SELECT * FROM missing)"
    maintains(
      Seq(
        "dmw_b_mv"    -> s"WITH $combined, ${withDefault("CAST(NULL AS STRING)")}",
        "dmw_b_named" -> s"WITH $combined, ${withDefault("'Default'")}"
      ),
      Seq(
        "INSERT INTO dmw_b_rows VALUES ('c', 'gold', 'red', DATE'2026-12-10'), ('a', 'iron', 'Blank', DATE'2026-12-11')",
        "INSERT INTO dmw_b_listed VALUES ('d'), ('b')",
        "INSERT INTO dmw_b_listed VALUES ('0000')",
        "INSERT INTO dmw_b_rows VALUES ('0000', 'gold', 'red', DATE'2026-12-12')",
        "UPDATE dmw_b_rows SET label = 'blue' WHERE id = '0000'",
        "DELETE FROM dmw_b_listed WHERE id = '0000'",
        "DELETE FROM dmw_b_rows WHERE id = '0000'",
        "UPDATE dmw_b_listed SET id = 'e' WHERE id = 'd'",
        "DELETE FROM dmw_b_rows WHERE id = 'c'"
      )
    )
  }

  it("fails closed when the member repeats per input row, and refuses one keyed by an aggregate at CREATE") {
    tables("dmw_c")
    val keyed =
      s"""WITH ${latest("dmw_c")}, fallback AS (
         | SELECT COALESCE(MAX(id), '0000') AS id, CAST(NULL AS STRING) AS tier, CAST(NULL AS STRING) AS label
         | FROM latest_rows WHERE id > 'a'
         |)
         |SELECT * FROM latest_rows UNION DISTINCT SELECT * FROM fallback""".stripMargin
    // The refresh can't trace a key an aggregate computes, so CREATE refuses the view with the refresh's reason.
    intercept[AnalysisException](
      sql(s"CREATE MATERIALIZED VIEW dmw_c_keyed REFRESH POLICY INCREMENTAL STRICT AS $keyed")
    ).getMessage should (include("OPERATOR_NOT_INCREMENTALIZABLE") and include("Unsupported window input: Aggregate"))
    spark.catalog.tableExists("dmw_c_keyed") shouldBe false
    val view = "dmw_c_copies"
    create(
      view,
      s"""WITH ${latest("dmw_c")}, fallback AS (
         | SELECT '0000' AS id, CAST(NULL AS STRING) AS tier, CAST(NULL AS STRING) AS label
         | FROM dmw_c_listed WHERE id > 'b'
         |)
         |SELECT * FROM latest_rows UNION ALL SELECT * FROM fallback""".stripMargin
    )
    sql("INSERT INTO dmw_c_rows VALUES ('c', 'gold', 'red', DATE'2026-12-10')")
    sql("INSERT INTO dmw_c_listed VALUES ('d')")
    def meta = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get
    def state =
      (mvDataVersion(view), meta.changeWatermarks, CdfWatermarkCatalog.getAll(spark, view, meta.sourceTables))
    val before = state
    val rows   = spark.table(view).collect().toSeq
    intercept[AnalysisException](refresh(view)).getMessage should
      (include("MATERIALIZED_VIEW_NOT_INCREMENTALIZABLE") and include("No stored window owner"))
    state shouldBe before
    spark.table(view).collect().toSeq should contain theSameElementsAs rows
  }
}
