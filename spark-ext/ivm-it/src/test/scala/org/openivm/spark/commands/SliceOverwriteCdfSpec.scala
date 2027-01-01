package org.openivm.spark.commands

import org.apache.spark.OpenIvmCostCountBus
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, V2WriteCommand}
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.apache.spark.sql.execution.{LogicalRDD, QueryExecution}
import org.apache.spark.sql.execution.datasources.SaveIntoDataSourceCommand
import org.apache.spark.sql.util.QueryExecutionListener
import org.openivm.spark.common.DeltaTableVersion
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import scala.collection.mutable

/** A writer may run a replaceWhere's input more than once: Fabric's checks the predicate over every row, then writes
  * them. A slice overwrite hands it rows evaluated once.
  */
class SliceOverwriteCdfSpec extends IvmParitySpecBase("slice-overwrite-cdf") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map("spark.sql.shuffle.partitions" -> "4")

  /** The inputs of the writes `body` runs. */
  private def written(body: => Unit): Seq[LogicalPlan] = {
    val plans = mutable.ArrayBuffer.empty[LogicalPlan]
    val listener = new QueryExecutionListener {
      override def onSuccess(funcName: String, qe: QueryExecution, durationNs: Long): Unit = plans.synchronized {
        plans ++= qe.analyzed.collect {
          case save: SaveIntoDataSourceCommand => save.query
          case write: V2WriteCommand           => write.query
        }
      }
      override def onFailure(funcName: String, qe: QueryExecution, exception: Exception): Unit = ()
    }
    spark.listenerManager.register(listener)
    try {
      body
      OpenIvmCostCountBus.drain(spark.sparkContext)
      plans.synchronized(plans.toList)
    } finally spark.listenerManager.unregister(listener)
  }

  private def staged(plans: Seq[LogicalPlan]): Boolean =
    plans.nonEmpty && plans.forall(_.collectLeaves().forall(_.isInstanceOf[LogicalRDD]))

  private def sameBag(actual: DataFrame, expected: DataFrame): Unit = {
    actual.exceptAll(expected).count() shouldBe 0L
    expected.exceptAll(actual).count() shouldBe 0L
  }

  private def source(name: String): Unit =
    spark.sql(
      s"CREATE TABLE $name USING DELTA AS " +
        "SELECT CAST(id % 7 AS INT) AS d, id AS k, CAST(id AS STRING) AS v FROM range(2000)"
    )

  private def overwrite(target: String, rows: DataFrame, filter: String): Seq[LogicalPlan] = {
    val path   = DeltaTableVersion.deltaLogOption(spark, target).get.dataPath.toString
    val option = DeltaSQLConf.REPLACEWHERE_DATACOLUMNS_WITH_CDF_ENABLED.key
    spark.conf.set(option, "true")
    try written(CompactCdfWrite.overwrite(rows, path, filter))
    finally spark.conf.unset(option)
  }

  it("writes a data-column slice of a change-feed table from rows evaluated once") {
    source("sov_src")
    spark.sql(
      "CREATE TABLE sov_t (d INT, k BIGINT, v STRING) USING DELTA " +
        "TBLPROPERTIES ('delta.enableChangeDataFeed'='true')"
    )
    spark.sql("INSERT INTO sov_t SELECT d, k, 'old' FROM sov_src WHERE k < 40")
    val version = DeltaTableVersion.deltaLogOption(spark, "sov_t").get.update().version
    staged(overwrite("sov_t", spark.table("sov_src").where("d = 3"), "d = 3")) shouldBe true
    val kept = spark.sql("SELECT d, k, 'old' AS v FROM sov_src WHERE k < 40")
    val next = spark.sql("SELECT d, k, v FROM sov_src WHERE d = 3")
    sameBag(spark.table("sov_t"), kept.where("d <> 3").unionByName(next))
    val changes = spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", version + 1)
      .table("sov_t")
    sameBag(changes.where("_change_type = 'delete'").select("d", "k", "v"), kept.where("d = 3"))
    sameBag(changes.where("_change_type = 'insert'").select("d", "k", "v"), next)
  }

  it("writes a partition slice from rows evaluated once and leaves a whole overwrite to the writer") {
    source("sop_src")
    spark.sql("CREATE TABLE sop_t (d INT, k BIGINT, v STRING) USING DELTA PARTITIONED BY (d)")
    spark.sql("INSERT INTO sop_t SELECT d, k, 'old' FROM sop_src WHERE k < 40")
    staged(overwrite("sop_t", spark.table("sop_src").where("d = 5"), "d = 5")) shouldBe true
    val kept = spark.sql("SELECT d, k, 'old' AS v FROM sop_src WHERE k < 40 AND d <> 5")
    sameBag(spark.table("sop_t"), kept.unionByName(spark.sql("SELECT d, k, v FROM sop_src WHERE d = 5")))
    val whole = overwrite("sop_t", spark.table("sop_src"), "true")
    whole should not be empty
    staged(whole) shouldBe false
    sameBag(spark.table("sop_t"), spark.table("sop_src").select("d", "k", "v"))
  }

  it(
    "runs a keyed INSERT ... REPLACE WHERE over rows evaluated once, leaving REPLACE WHERE true and the clock to the writer"
  ) {
    source("sor_src")
    spark.sql(
      "CREATE TABLE sor_t (d INT, k BIGINT, v STRING) USING DELTA " +
        "TBLPROPERTIES ('delta.enableChangeDataFeed'='true')"
    )
    spark.sql("INSERT INTO sor_t SELECT d, k, 'old' FROM sor_src WHERE k < 40")
    val target = s"delta.`${DeltaTableVersion.deltaLogOption(spark, "sor_t").get.dataPath}`"
    val option = DeltaSQLConf.REPLACEWHERE_DATACOLUMNS_WITH_CDF_ENABLED.key
    spark.conf.set(option, "true")
    try {
      val keyed = s"INSERT INTO $target REPLACE WHERE d = 3 SELECT d, k, v FROM sor_src WHERE d = 3"
      var ran   = Option.empty[DataFrame]
      staged(written { ran = StagedReplaceWhere.run(spark, keyed) }) shouldBe true
      ran should not be empty
      StagedReplaceWhere.run(spark, s"INSERT INTO $target REPLACE WHERE true SELECT d, k, v FROM sor_src") shouldBe None
      val clocked =
        s"INSERT INTO $target REPLACE WHERE d = 3 SELECT d, k, CAST(now() AS STRING) FROM sor_src WHERE d = 3"
      StagedReplaceWhere.run(spark, clocked) shouldBe None
    } finally spark.conf.unset(option)
    val kept = spark.sql("SELECT d, k, 'old' AS v FROM sor_src WHERE k < 40 AND d <> 3")
    sameBag(spark.table("sor_t"), kept.unionByName(spark.sql("SELECT d, k, v FROM sor_src WHERE d = 3")))
  }
}
