package org.openivm.spark.commands

import org.apache.spark.OpenIvmCostCountBus
import org.apache.spark.scheduler.{SparkListener, SparkListenerTaskEnd}
import org.apache.spark.sql.catalyst.plans.logical.{Filter, Join, LogicalPlan}
import org.apache.spark.sql.catalyst.expressions.XxHash64
import org.apache.spark.sql.execution.QueryExecution
import org.apache.spark.sql.execution.datasources.{HadoopFsRelation, LogicalRelation}
import org.apache.spark.sql.util.QueryExecutionListener
import org.openivm.spark.common.{FeatureGate, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import scala.collection.mutable

/** A view of 110000 rows under a composite key, of which a refresh replaces a few, or many, through a MERGE. */
class LeftJoinMergeStoredKeysCdfSpec extends IvmParitySpecBase("left-join-merge-stored-keys") with CdfMode {
  override protected def extraSparkConf: Map[String, String] =
    Map(
      FeatureGate.StateSyncAsyncEnabledKey   -> "false",
      FeatureGate.ProfileRefreshKey          -> "true",
      "spark.databricks.delta.stats.collect" -> "true",
      // Without row positions only a MERGE can use deletion vectors.
      "spark.databricks.delta.deletionVectors.useMetadataRowIndex" -> "false",
      // Allow Spark's 1 MiB hash page plus the changed keys and index. The stored rows do not.
      "spark.buffer.pageSize"                -> "1m",
      "spark.sql.autoBroadcastJoinThreshold" -> "2097152"
    )

  private val hash = "0123456789abcdef0123456789abcdef"
  private val strict =
    s"TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') PARTITIONED BY (hkey) REFRESH POLICY INCREMENTAL STRICT"

  private val view = "ljm_status"
  private val body = """WITH base AS (
                       |  SELECT f.ts, r.path AS owner, r.account FROM ljm_events f
                       |  JOIN (SELECT reg, path, account FROM ljm_registry WHERE live) r ON f.reg = r.reg
                       |)
                       |SELECT b.ts, b.owner, COALESCE(h.hkey, 1) AS hkey FROM base b
                       |LEFT JOIN ljm_matches m ON b.account = m.account
                       |LEFT JOIN ljm_households h ON COALESCE(m.household, -1) = h.household""".stripMargin

  private def stored(plan: LogicalPlan): Boolean = plan.exists {
    case relation: LogicalRelation =>
      relation.relation match {
        case files: HadoopFsRelation => files.location.rootPaths.exists(_.getName.startsWith(view))
        case _                       => false
      }
    case _ => false
  }

  /** Whether each join of the MERGE that reads the stored rows tests the hash of their key below it. */
  private def tested(plan: LogicalPlan): Seq[Boolean] = plan.collect {
    case Join(_, right, _, _, _) if stored(right) =>
      right.exists {
        case Filter(condition, _) => condition.exists(_.isInstanceOf[XxHash64])
        case _                    => false
      }
  }

  private final class Refreshed(val steps: Map[String, String], val shuffled: Long, val joins: Seq[Boolean])

  private def refresh(): Refreshed = {
    val joins = mutable.ArrayBuffer.empty[Boolean]
    val listener = new QueryExecutionListener {
      override def onSuccess(name: String, qe: QueryExecution, durationNs: Long): Unit =
        joins.synchronized(joins ++= tested(qe.optimizedPlan))
      override def onFailure(name: String, qe: QueryExecution, error: Exception): Unit = ()
    }
    val shuffled = new java.util.concurrent.atomic.AtomicLong()
    val tasks = new SparkListener {
      override def onTaskEnd(end: SparkListenerTaskEnd): Unit =
        Option(end.taskMetrics).foreach(m => shuffled.addAndGet(m.shuffleWriteMetrics.recordsWritten))
    }
    OpenIvmCostCountBus.drain(spark.sparkContext)
    spark.listenerManager.register(listener)
    spark.sparkContext.addSparkListener(tasks)
    val row =
      try {
        val receipt = sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()
        OpenIvmCostCountBus.drain(spark.sparkContext)
        receipt
      } finally {
        spark.sparkContext.removeSparkListener(tasks)
        spark.listenerManager.unregister(listener)
      }
    row.getAs[String]("outcome") shouldBe "incremental_executed"
    row.getAs[String]("reason") shouldBe "left_join_affected_keys"
    assertMvCorrect(view, body)
    // With row positions a partitioned view is replaced without a MERGE.
    val placed = MvCommandHelper.withSessionConf(
      spark,
      Map("spark.databricks.delta.deletionVectors.useMetadataRowIndex" -> "true")
    )(sql(s"REFRESH MATERIALIZED VIEW ljm_placed EXPECT QUERY HASH '$hash' IF EXISTS").head())
    placed.getAs[String]("outcome") shouldBe "incremental_executed"
    assertMvCorrect("ljm_placed", body)
    val steps = RefreshProfileCatalog
      .scanAll(spark)
      .filter(_.refreshId == row.getAs[String]("refresh_id"))
      .map(s => s.stepName -> s.detail)
      .toMap
    new Refreshed(steps, shuffled.get(), joins.synchronized(joins.toSeq))
  }

  it("joins only the stored rows of the changed keys to the source of the MERGE") {
    sql("CREATE TABLE ljm_events (ts INT, reg INT) USING DELTA")
    sql("CREATE TABLE ljm_registry (reg INT, path STRING, account INT, live BOOLEAN) USING DELTA")
    sql("CREATE TABLE ljm_matches (account INT, household INT) USING DELTA")
    sql("CREATE TABLE ljm_households (household INT, hkey INT) USING DELTA")
    // Ten facts for each of 11000 owners, of which owner 5 has no account and owner 6 is filtered out.
    sql("INSERT INTO ljm_events SELECT CAST(id AS INT), CAST(id % 11000 AS INT) FROM range(110000)")
    sql(
      "INSERT INTO ljm_registry SELECT CAST(id AS INT), concat('p', id), " +
        "CASE WHEN id = 5 THEN NULL ELSE CAST(id AS INT) END, id <> 6 FROM range(11000)"
    )
    sql("INSERT INTO ljm_matches VALUES (1, 10), (2, 20), (3, 30), (4, 40)")
    // Household -1 is the member an owner without a match defaults to.
    sql("INSERT INTO ljm_households VALUES (10, 100), (20, 200), (30, 300), (40, 400), (-1, 7)")
    Seq(view, "ljm_placed").foreach(name => sql(s"CREATE MATERIALIZED VIEW $name $strict AS $body"))
    assertMvCorrect(view, body)

    // The ten rows of one owner change, and three facts arrive.
    sql("UPDATE ljm_households SET hkey = 999 WHERE household = 30")
    sql("INSERT INTO ljm_events VALUES (300000, 1), (300001, 7), (300002, 6)")
    val few = refresh()
    few.steps should contain key "left_join_slice_merge"
    few.steps("left_join_execution_scope") shouldBe "scope=affected_keys;changed_keys=10;selected_rows=12"
    // Each pass of the MERGE over the stored rows keeps those whose key hashes like a changed one.
    few.joins should not be empty
    few.joins.forall(identity) shouldBe true
    // So nothing the refresh runs sorts the 109990 stored rows against the 10 keys.
    few.shuffled should be < 50000L

    // A match moves and one is withdrawn, facts leave, and an owner moves to another account.
    sql("UPDATE ljm_matches SET household = 20 WHERE account = 1")
    sql("DELETE FROM ljm_matches WHERE account = 4")
    sql("DELETE FROM ljm_events WHERE ts IN (2, 300000)")
    sql("UPDATE ljm_registry SET account = 3 WHERE reg = 8")
    val moved = refresh()
    moved.joins.forall(identity) shouldBe true

    // Four owners in ten get a match. A map of one word for each of these keys is longer than a predicate may be, so
    // they share the widest map that fits.
    sql("INSERT INTO ljm_matches SELECT CAST(id AS INT), 20 FROM range(100, 4500)")
    val many = refresh()
    many.steps should contain key "left_join_slice_merge"
    many.steps("left_join_execution_scope") should startWith("scope=affected_keys;changed_keys=44000;")
    many.joins should not be empty
    many.joins.forall(identity) shouldBe true

    // The default member changes the rows of the others, which are most of the view, so no MERGE reads it.
    sql("UPDATE ljm_households SET hkey = 8 WHERE household = -1")
    val most = refresh()
    most.steps("left_join_whole_view") should startWith("by=owners;written=true;")
    most.joins shouldBe empty

    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS")
      .head()
      .getAs[String]("outcome") shouldBe "no_pending_deltas"
    RefreshProfileCatalog
      .scanAll(spark)
      .count(s => s.viewName.endsWith("ljm_placed") && s.stepName == "left_join_located_replace") shouldBe 3
  }
}
