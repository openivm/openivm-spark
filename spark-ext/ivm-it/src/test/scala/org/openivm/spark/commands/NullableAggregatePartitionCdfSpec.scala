package org.openivm.spark.commands

import org.apache.spark.sql.Row
import org.openivm.spark.common.{FeatureGate, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A window can be partitioned by a group's aggregate. A refresh finds the groups of a changed key through a row that
  * holds it, also a NULL key, and reads every group when no row does. Each view below refreshes incrementally to its
  * query as groups move between keys, NULL included (#394).
  */
class NullableAggregatePartitionCdfSpec extends IvmParitySpecBase("nullable-aggregate-partition") with CdfMode {
  override protected def extraSparkConf: Map[String, String] =
    Map(FeatureGate.StateSyncAsyncEnabledKey -> "false", FeatureGate.ProfileRefreshKey -> "true")

  private val hash = "0123456789abcdef0123456789abcdef"

  private def refresh(view: String): Row =
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()

  private def maintains(
      views: Seq[(String, String)],
      changes: Seq[String],
      cancelledInputs: Set[(String, String)] = Set.empty
  ): Unit = {
    views.foreach { case (view, query) =>
      sql(
        s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash') " +
          s"REFRESH POLICY INCREMENTAL STRICT AS $query"
      )
      assertMvCorrect(view, query)
    }
    changes.foreach { change =>
      sql(change)
      views.foreach { case (view, query) =>
        withClue(s"$view after $change: ") {
          val start = mvDataVersion(view)
          val row   = refresh(view)
          if (cancelledInputs((view, change))) {
            row.getAs[String]("outcome") shouldBe "runtime_empty_delta_skip"
            row.getAs[String]("reason") shouldBe null
            mvDataVersion(view) shouldBe start
            val steps = RefreshProfileCatalog
              .scanAll(spark)
              .filter(_.refreshId == row.getAs[String]("refresh_id"))
              .map(s => s.stepName -> s.detail)
              .toMap
            steps.getOrElse("runtime_empty_delta_skip", "") should endWith(";signal=limit1_empty")
            steps.get("window_execution_scope") shouldBe None
          } else row.getAs[String]("outcome") shouldBe "incremental_executed"
          assertMvCorrect(view, query)
        }
      }
    }
  }

  // Moves groups into and out of the NULL key, and between keys.
  private def moves(src: String): Seq[String] = Seq(
    s"INSERT INTO $src VALUES (4, 20, 5), (2, 30, 6)",
    s"UPDATE $src SET t = NULL WHERE k = 3",
    s"INSERT INTO $src VALUES (1, 10, 7)",
    s"DELETE FROM $src WHERE k = 2 AND t IS NOT NULL",
    s"UPDATE $src SET t = 20 WHERE k = 5",
    s"DELETE FROM $src WHERE k = 4"
  )

  private def setup(src: String): Unit = {
    sql(s"CREATE TABLE $src (k INT, t INT, v INT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1, NULL, 1), (2, NULL, 2), (2, 20, 3), (3, 10, 4), (5, NULL, 5)")
  }

  it("repairs a window partitioned by a nullable MAX as groups move into and out of NULL") {
    setup("nap_a_src")
    maintains(
      Seq(
        "nap_a_ranked" -> ("WITH g AS (SELECT k, MAX(t) AS t, MAX(v) AS v FROM nap_a_src GROUP BY k) " +
          "SELECT g.k, g.t, g.v, ROW_NUMBER() OVER (PARTITION BY g.t ORDER BY g.k) AS rn FROM g"),
        "nap_a_least" -> ("WITH g AS (SELECT k, MIN(t) AS t, COUNT(*) AS n FROM nap_a_src GROUP BY k) " +
          "SELECT g.k, g.t, g.n, SUM(g.n) OVER (PARTITION BY g.t) AS total FROM g")
      ),
      moves("nap_a_src")
    )
  }

  it("repairs a window partitioned by an aggregate no row holds, reading every group") {
    setup("nap_b_src")
    maintains(
      Seq(
        "nap_b_sum" -> ("WITH g AS (SELECT k, SUM(v) AS total FROM nap_b_src GROUP BY k) " +
          "SELECT g.k, g.total, ROW_NUMBER() OVER (PARTITION BY g.total ORDER BY g.k) AS rn FROM g"),
        "nap_b_case" -> ("WITH g AS (SELECT k, CASE WHEN COUNT(t) > 1 THEN MAX(t) END AS t FROM nap_b_src GROUP BY k) " +
          "SELECT g.k, g.t, ROW_NUMBER() OVER (PARTITION BY g.t ORDER BY g.k) AS rn FROM g")
      ),
      moves("nap_b_src"),
      cancelledInputs = Set(
        "nap_b_sum" -> "UPDATE nap_b_src SET t = NULL WHERE k = 3",
        "nap_b_sum" -> "UPDATE nap_b_src SET t = 20 WHERE k = 5"
      )
    )
  }
}
