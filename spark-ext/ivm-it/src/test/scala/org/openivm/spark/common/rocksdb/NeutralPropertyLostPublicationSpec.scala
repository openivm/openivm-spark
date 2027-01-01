package org.openivm.spark.common.rocksdb

import org.openivm.spark.commands.MaterializedViewLifecycle
import org.openivm.spark.common.FeatureGate

/** A refresh whose state publication was lost, then a commit that changes only a read-neutral property of the view's
  * own table, as Fabric's separate V-Order setting does (#726). The next application publishes the stopped refresh
  * from its write's evidence as it would without that commit, for a view over a skip-listed input and for one over
  * an ordinary input, under AUTO and INCREMENTAL STRICT.
  */
class NeutralPropertyLostPublicationSpec extends StrictRefreshLagSpecBase("neutral-property-lost-publication") {
  override protected def extraSparkConf: Map[String, String] =
    super.extraSparkConf ++ Map(
      unmarkedRefreshes                                         -> "false",
      FeatureGate.DeltaAutoCompactKey                           -> "false",
      "spark.databricks.delta.allowArbitraryProperties.enabled" -> "true"
    )

  private val hash = "7e1c0f2a9b8d4c6e5f3a2b1c0d9e8f7a"

  private def outcome(view: String): String =
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head().getAs[String]("outcome")

  for {
    (policy, p)  <- Seq("AUTO", "INCREMENTAL STRICT").zipWithIndex
    (kind, skip) <- Seq("a skip-listed" -> true, "an ordinary" -> false)
  } it(s"publishes a lost $policy refresh over $kind input across a later V-Order setting on the view's own table") {
    val label   = s"nplp_${if (skip) "skip" else "plain"}_$p"
    val src     = s"default.${label}_src"
    val view    = s"${label}_mv"
    val body    = s"SELECT id, SUM(v) AS total, COUNT(*) AS n FROM $src GROUP BY id"
    val options = if (skip) " WITH ('changeFeedMode'='cdf','skipChangeCommits'='true')" else ""
    val create =
      s"CREATE MATERIALIZED VIEW IF NOT EXISTS $view TBLPROPERTIES " +
        s"('${MaterializedViewLifecycle.QueryHashKey}'='$hash') REFRESH POLICY $policy AS " +
        s"SELECT id, SUM(v) AS total, COUNT(*) AS n FROM $src$options GROUP BY id"
    sql(s"CREATE TABLE $src (id INT, v INT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1, 10), (2, 20)")
    sql(create).collect()
    sql(s"INSERT INTO $src VALUES (1, 5), (1, 5), (NULL, 7)")
    outcome(view) shouldBe "incremental_executed"
    val recorded = meta(view).lastVersion
    sql(s"INSERT INTO $src VALUES (2, 3), (3, 30)")
    losePublication(view)
    mvDataVersion(view) should be > recorded
    spark
      .sql(s"ALTER TABLE delta.`${meta(view).location}` SET TBLPROPERTIES ('delta.parquet.vorder.enabled'='true')")
      .collect()

    coldStart()
    meta(view).lastVersion shouldBe recorded
    sql(create).collect()
    outcome(view) should not be "full_refresh_executed"
    assertMvCorrect(view, body)
    meta(view).lastVersion shouldBe mvDataVersion(view)
    commits(view, recorded).map(_._1) should not contain "RESTORE"
    sql(s"INSERT INTO $src VALUES (3, 1), (NULL, 1)")
    outcome(view) shouldBe "incremental_executed"
    assertMvCorrect(view, body)
  }
}
