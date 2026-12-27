package org.openivm.spark.parity

import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.commands.MaterializedViewLifecycle
import org.openivm.spark.common.{FeatureGate, MvCatalog, RefreshTypeCode}
import org.openivm.spark.parity.base.{IvmParityMode, IvmParitySpecBase}

/** #340: a FULL OUTER JOIN view's native view delta leaves out the null-extended rows that appear or disappear when
  * the other side gains or loses a match, though the view applies them through its affected keys. Its consumers
  * receive its exact row changes instead, so they stay incremental and exact.
  */
abstract class FullOuterJoinCascadeScenarios extends IvmParitySpecBase("full-outer-join-cascade") {
  self: IvmParityMode =>
  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")

  private val hash = "0123456789abcdef0123456789abcdef"

  private def seed(p: String): Unit =
    Seq(
      1 -> "(1, 1, 1), (2, 2, 1), (3, 3, 2)",
      2 -> "(11, 1, 1), (12, 2, 2), (13, 4, 2)",
      3 -> "(21, 1, 1), (22, 5, 2), (23, 6, 3)"
    ).foreach { case (n, rows) =>
      sql(s"CREATE TABLE ${p}_t$n (id INT, k INT, g INT) USING DELTA")
      sql(s"INSERT INTO ${p}_t$n VALUES $rows")
    }

  /** Appends that give unmatched rows a match, key updates that take matches away, then deletes on every side. */
  private def rounds(p: String): Seq[Seq[String]] = Seq(
    Seq(
      s"INSERT INTO ${p}_t1 VALUES (4, 4, 3), (5, 9, 9)",
      s"INSERT INTO ${p}_t2 VALUES (14, 3, 3)",
      s"INSERT INTO ${p}_t3 VALUES (24, 2, 2), (25, 9, 9)"
    ),
    Seq(s"UPDATE ${p}_t1 SET k = 2 WHERE id = 1", s"UPDATE ${p}_t3 SET k = 4 WHERE id = 23"),
    Seq(s"DELETE FROM ${p}_t1 WHERE id = 2", s"DELETE FROM ${p}_t2 WHERE id = 13", s"DELETE FROM ${p}_t3 WHERE id = 21")
  )

  private def meta(view: String) = MvCatalog.lookup(spark, TableIdentifier(view)).get

  /** Creates the views in order, each under its policy, then applies each round and refreshes them in that order. */
  private def maintain(views: Seq[(String, String, String)], rounds: Seq[Seq[String]]): Unit = {
    views.foreach { case (view, policy, body) =>
      sql(
        s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
          s"REFRESH POLICY $policy AS $body"
      )
      withClue(s"$view: ")(meta(view).refreshType should not be RefreshTypeCode.FullRefresh)
      assertMvCorrect(view, body)
    }
    withClue(s"${views.head._1}: ")(meta(views.head._1).refreshType shouldBe RefreshTypeCode.SimpleProjection)
    rounds.zipWithIndex.foreach { case (statements, round) =>
      statements.foreach(sql)
      views.foreach { case (view, _, body) =>
        withClue(s"$view after round ${round + 1}: ") {
          val outcome =
            sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head().getAs[String]("outcome")
          Seq("incremental_executed", "no_pending_deltas", "cdf_net_zero_skip") should contain(outcome)
          assertMvCorrect(view, body)
        }
      }
    }
  }

  for ((policy, slug) <- Seq("AUTO" -> "auto", "INCREMENTAL STRICT" -> "strict"))
    it(s"keeps copies, a filter and a count exact over a FULL OUTER JOIN view under $policy") {
      val p = s"focs_$slug"
      val m = s"${p}_mv"
      seed(p)
      maintain(
        Seq(
          (m, policy, s"SELECT t1.id AS a, t2.id AS b FROM ${p}_t1 t1 FULL OUTER JOIN ${p}_t2 t2 ON t1.k = t2.k"),
          (s"${p}_copy_auto", "AUTO", s"SELECT x.a, x.b FROM $m x"),
          (s"${p}_copy_strict", "INCREMENTAL STRICT", s"SELECT x.a, x.b FROM $m x"),
          (s"${p}_kept", "AUTO", s"SELECT x.a, x.b FROM $m x WHERE x.a IS NULL OR x.b IS NULL OR x.a < 5"),
          (s"${p}_count", "AUTO", s"SELECT x.b, COUNT(*) AS n FROM $m x GROUP BY x.b")
        ),
        rounds(p)
      )
    }

  it("keeps a copy of a three-way FULL OUTER JOIN chain exact") {
    val p = "focs_three"
    val m = s"${p}_mv"
    seed(p)
    maintain(
      Seq(
        (
          m,
          "AUTO",
          s"SELECT t1.id AS a, t2.id AS b, t3.id AS c FROM ${p}_t1 t1 FULL OUTER JOIN ${p}_t2 t2 ON t1.k = t2.k " +
            s"FULL OUTER JOIN ${p}_t3 t3 ON t3.k = t1.k"
        ),
        (s"${p}_copy", "INCREMENTAL STRICT", s"SELECT x.a, x.b, x.c FROM $m x")
      ),
      rounds(p)
    )
  }
}
