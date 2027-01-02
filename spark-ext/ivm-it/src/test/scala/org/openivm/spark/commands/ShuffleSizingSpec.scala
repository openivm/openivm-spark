package org.openivm.spark.commands

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.execution.adaptive.{
  AQEShuffleReadExec,
  AdaptiveSparkPlanExec,
  QueryStageExec,
  ShuffleQueryStageExec
}
import org.apache.spark.sql.functions.{count, lit, max}
import org.openivm.spark.common.{FeatureGate, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A statement that reads more than its shuffle partitions hold runs with more of them, after adaptive execution
  * merged the small ones. One whose input they hold keeps its plan.
  */
class ShuffleSizingSpec extends IvmParitySpecBase("shuffle-sizing") with CdfMode {
  override protected def sparkMaster: String = "local[4]"
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey   -> "true",
    "spark.sql.shuffle.partitions"  -> "2",
    "spark.sql.adaptive.enabled"    -> "true",
    ShuffleSizing.PartitionBytesKey -> (1024 * 1024).toString
  )

  /** The operators `plan` ran, inside adaptive execution's stages as well. */
  private def operators(plan: SparkPlan): Seq[SparkPlan] = plan match {
    case adaptive: AdaptiveSparkPlanExec => operators(adaptive.executedPlan)
    case stage: QueryStageExec           => stage +: operators(stage.plan)
    case other                           => other +: other.children.flatMap(operators)
  }

  /** The partitions the shuffle of `rows` ran with, once adaptive execution merged them. */
  private def tasks(rows: DataFrame): Int = {
    rows.collect()
    operators(rows.queryExecution.executedPlan).collectFirst {
      case read: AQEShuffleReadExec     => read.partitionSpecs.size
      case stage: ShuffleQueryStageExec => stage.shuffle.numPartitions
    }.get
  }

  private def grouped(table: String): DataFrame =
    spark.table(table).groupBy("k").agg(count(lit(1)).as("n"), max("v").as("v"))

  private def sized(table: String): Int = {
    val rows = grouped(table)
    ShuffleSizing.withSized(spark, ShuffleSizing.inputBytes(rows.queryExecution.analyzed))(tasks(rows))
  }

  it("runs a statement that reads more than its shuffle partitions hold with more of them") {
    spark.sql(
      "CREATE TABLE shs_large USING DELTA AS SELECT id % 100000 AS k, sha2(CAST(id AS STRING), 256) AS v FROM range(300000)"
    )
    val planned = tasks(grouped("shs_large"))
    planned shouldBe 2
    sized("shs_large") should be > planned
    val merge = "MERGE INTO shs_large t USING (SELECT k, v FROM shs_large) s ON t.k = s.k WHEN MATCHED THEN DELETE"
    ShuffleSizing.conf(spark, ShuffleSizing.statementBytes(spark, merge)) should not be empty
  }

  it("sizes a ranked CREATE before the writer runs and leaves the caller's partitions alone") {
    spark.sql(
      "CREATE TABLE shs_events USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true') AS " +
        "SELECT id % 10000 AS k, id AS seq, sha2(CAST(id AS STRING), 256) AS v FROM range(100000)"
    )
    val query = "SELECT k, seq, v FROM (SELECT *, row_number() OVER (PARTITION BY k ORDER BY seq DESC, v DESC) AS rn " +
      "FROM shs_events) r WHERE rn = 1"
    def create(view: String): Int = {
      val before = spark.sessionState.conf.numShufflePartitions
      sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $query")
      spark.sessionState.conf.numShufflePartitions shouldBe before
      assertMvCorrect(view, query)
      val load = RefreshProfileCatalog
        .scanAll(spark)
        .find(r => r.viewName.endsWith(view) && r.stepName == "create_ctas_data_write")
        .get
      load.detail.split(";").find(_.startsWith("initial_partitions=")).get.split("=")(1).toInt
    }
    val partitions = create("shs_latest")
    partitions should be > 2
    partitions should be <= 8
    MvCommandHelper.withSessionConf(spark, Map("spark.sql.shuffle.partitions" -> "12")) {
      create("shs_explicit") shouldBe 12
    }
    MvCommandHelper.withSessionConf(spark, Map("spark.sql.adaptive.enabled" -> "false")) {
      create("shs_fixed") shouldBe 2
    }
  }

  it("keeps the plan of a statement whose input its shuffle partitions hold") {
    spark.sql("CREATE TABLE shs_small USING DELTA AS SELECT id % 10 AS k, CAST(id AS STRING) AS v FROM range(100)")
    ShuffleSizing.conf(spark, ShuffleSizing.inputBytes(grouped("shs_small").queryExecution.analyzed)) shouldBe empty
    sized("shs_small") shouldBe tasks(grouped("shs_small"))
  }
}
