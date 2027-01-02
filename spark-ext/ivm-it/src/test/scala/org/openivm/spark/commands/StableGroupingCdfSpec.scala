package org.openivm.spark.commands

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.catalyst.expressions.Attribute
import org.apache.spark.sql.catalyst.plans.physical.HashPartitioning
import org.apache.spark.sql.execution.UnionExec
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.execution.exchange.ShuffleExchangeExec
import org.apache.spark.sql.functions.lit
import org.openivm.spark.common.{FeatureGate, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class StableGroupingCdfSpec extends IvmParitySpecBase("stable-grouping") with CdfMode with AdaptiveSparkPlanHelper {
  // With one shuffle partition Spark plans any distribution as a single partition.
  override protected def extraSparkConf: Map[String, String] =
    Map("spark.sql.shuffle.partitions" -> "2", FeatureGate.ProfileRefreshKey -> "true")

  // What each shuffle of the united computed and stored rows distributes them by.
  private def distributions(rows: DataFrame): Seq[Seq[String]] = {
    rows.collect()
    collect(rows.queryExecution.executedPlan) {
      case shuffle: ShuffleExchangeExec if find(shuffle.child)(_.isInstanceOf[UnionExec]).nonEmpty =>
        shuffle.outputPartitioning match {
          case HashPartitioning(keys, _) => keys.map { case a: Attribute => a.name; case other => other.sql }
          case other                     => Seq(other.toString)
        }
    }
  }

  private def changes(query: String, stored: String): DataFrame = {
    val prior = sql(stored)
    RecomputeDiff.changes(sql(query), prior, prior.schema)
  }

  it("does not let the digits of a floating-point sum choose the partition that compares a row") {
    sql("CREATE TABLE sgr_rows (k INT, d DOUBLE) USING DELTA")
    sql("INSERT INTO sgr_rows SELECT CAST(id % 20 AS INT), id / 8 FROM range(200)")
    val sums =
      "SELECT k, COUNT(*) AS n, SUM(d) AS total, CAST(SUM(d) AS DECIMAL(18, 2)) AS shown FROM sgr_rows GROUP BY k"
    sql(s"CREATE TABLE sgr_stored USING DELTA AS SELECT k, n, IF(k = 3, 0D, total) AS total, shown FROM ($sums)")

    val changed = changes(sums, "SELECT * FROM sgr_stored")
    distributions(changed) shouldBe Seq(Seq("k", "n"))
    changed.select("k").collect().map(_.getInt(0)).toSeq shouldBe Seq(3, 3)

    WindowRankOne.withStagedChanges(sql(sums)) { staged =>
      val sign = DistinctPresence.SignColumn
      val net = NetProjection.consolidated(
        staged.withColumn(sign, lit(1L)).unionByName(sql("SELECT * FROM sgr_stored").withColumn(sign, lit(-1L)))
      )
      distributions(net) shouldBe Seq(Seq("k", "n", "shown"))
      net.select("k").collect().map(_.getInt(0)).toSeq shouldBe Seq(3, 3)
    }

    val moved = WindowActiveKeys.changedKeys(sql(sums), sql("SELECT * FROM sgr_stored"), Seq("k"))
    distributions(moved).last shouldBe Seq("k", "n")
    moved.collect().map(_.getInt(0)).toSeq shouldBe Seq(3)

    distributions(changes(s"SELECT total FROM ($sums)", "SELECT total FROM sgr_stored")) shouldBe
      Seq(Seq("SinglePartition"))
    val exact = "SELECT k, MAX(d) AS top FROM sgr_rows GROUP BY k"
    distributions(changes(exact, "SELECT k, total AS top FROM sgr_stored")).map(_.size) shouldBe Seq(2)
  }

  // A STRICT group view over a LEFT JOIN repairs an update of most of its groups by their keys, more than a driver
  // holds, and reads the keys once for the rows it removes and once for those it inserts. Keys that depend on a sum of
  // floating-point values, returned as such or only as a DECIMAL, can come out otherwise when Spark adds them again.
  // The same views over DECIMAL values, or with MIN and MAX only, take the compiled route.
  Seq(
    "a DOUBLE sum"                          -> "SUM(f.d) AS raw, CAST(SUM(f.d) AS DECIMAL(18, 2)) AS total",
    "only a DECIMAL result of a DOUBLE sum" -> "CAST(SUM(f.d) AS DECIMAL(18, 2)) AS total"
  ).zipWithIndex.foreach { case ((shape, values), i) =>
    it(s"keeps the changed keys of a repair with $shape as first computed") {
      val p = s"sgkeys$i"
      sql(s"CREATE TABLE ${p}_fact (k INT, d DOUBLE) USING DELTA")
      sql(s"CREATE TABLE ${p}_dim (k INT, label STRING) USING DELTA")
      sql(s"INSERT INTO ${p}_fact SELECT CAST(id % 1000 AS INT), CAST(id AS DOUBLE) / 8 FROM range(4000)")
      sql(s"INSERT INTO ${p}_dim SELECT CAST(id AS INT), CONCAT('l', id) FROM range(900)")
      val view = s"${p}_mv"
      val query =
        s"""SELECT f.k, COUNT(*) AS n, $values, l.label
           |FROM ${p}_fact f LEFT JOIN ${p}_dim l ON f.k = l.k GROUP BY f.k, l.label""".stripMargin
      sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $query").collect()
      sql(s"UPDATE ${p}_fact SET d = d + 1 WHERE k < 700")
      val version         = mvDataVersion(view)
      val (outcome, lost) = DetachedRows.withLostStage("_changed_keys")(refreshMv(view))
      val steps = RefreshProfileCatalog.scanAll(spark).filter(_.viewName.endsWith(view)).map(_.stepName).distinct
      withClue(steps.mkString(",")) {
        lost shouldBe true
        steps.exists(_.endsWith("_changed_keys_detached")) shouldBe true
      }
      outcome.failed.toOption.foreach { error =>
        // Keys kept as first computed fail the refresh before it commits, and the next refresh computes them again.
        withClue(error)(DetachedRows.lost(error) shouldBe true)
        mvDataVersion(view) shouldBe version
        refreshMv(view)
      }
      assertMvCorrect(view, query)
    }
  }
}
