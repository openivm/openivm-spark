package org.openivm.spark.commands

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.catalyst.expressions.Attribute
import org.apache.spark.sql.catalyst.plans.physical.HashPartitioning
import org.apache.spark.sql.execution.UnionExec
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.execution.exchange.ShuffleExchangeExec
import org.apache.spark.sql.functions.lit
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class StableGroupingCdfSpec extends IvmParitySpecBase("stable-grouping") with CdfMode with AdaptiveSparkPlanHelper {
  // With one shuffle partition Spark plans any distribution as a single partition.
  override protected def extraSparkConf: Map[String, String] = Map("spark.sql.shuffle.partitions" -> "2")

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
}
