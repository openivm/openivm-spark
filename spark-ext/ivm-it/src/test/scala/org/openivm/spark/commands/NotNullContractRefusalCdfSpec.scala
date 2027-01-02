package org.openivm.spark.commands

import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger

import org.apache.spark.OpenIvmCostCountBus
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.SparkSessionExtensions
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.plans.logical.{AppendData, LogicalPlan}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.TreeNodeTag
import org.apache.spark.sql.execution.{FileSourceScanExec, SparkPlan, UnaryExecNode}
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.apache.spark.util.LongAccumulator
import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import scala.jdk.CollectionConverters._

private[commands] object DeclaredInsertPreparation {
  val calls   = new AtomicInteger()
  val scans   = new ConcurrentHashMap[String, LongAccumulator]()
  val counted = TreeNodeTag[Boolean]("declared-create-counted")
}

private[commands] case class DeclaredCreateScan(child: SparkPlan, count: LongAccumulator) extends UnaryExecNode {
  override def output             = child.output
  override def outputPartitioning = child.outputPartitioning
  override def outputOrdering     = child.outputOrdering
  override protected def doExecute(): RDD[InternalRow] = {
    val seen = count
    child
      .execute()
      .mapPartitions(_.map { row =>
        seen.add(1L)
        row
      })
  }
  override protected def withNewChildInternal(next: SparkPlan): SparkPlan = copy(child = next)
}

class DeclaredInsertPreparation extends (SparkSessionExtensions => Unit) {
  override def apply(extensions: SparkSessionExtensions): Unit = {
    extensions.injectPostHocResolutionRule { session =>
      new Rule[LogicalPlan] {
        override def apply(plan: LogicalPlan): LogicalPlan = {
          plan.foreach {
            case append: AppendData if append.table.toString.contains("nnc_once_mv") =>
              if (DeclaredInsertPreparation.calls.getAndIncrement() == 0) {
                // Fabric prepares the input shuffles, then plans the actual INSERT independently.
                StreamingDatasetAccess.ofRows(session, append.query).queryExecution.toRdd
              }
            case _ =>
          }
          plan
        }
      }
    }
    extensions.injectQueryStagePrepRule { session =>
      new Rule[SparkPlan] {
        override def apply(plan: SparkPlan): SparkPlan =
          plan.transformUp {
            case scan: FileSourceScanExec if !scan.getTagValue(DeclaredInsertPreparation.counted).contains(true) =>
              scan.relation.location.rootPaths.find(p => Set("nnc_once_left", "nnc_once_right")(p.getName)) match {
                case Some(path) =>
                  scan.setTagValue(DeclaredInsertPreparation.counted, true)
                  val count = DeclaredInsertPreparation.scans.computeIfAbsent(
                    path.getName,
                    name => session.sparkContext.longAccumulator(name)
                  )
                  DeclaredCreateScan(scan, count)
                case None => scan
              }
          }
      }
    }
  }
}

/** A refresh whose rows leave a column of `openivm.contract.notNullColumns` NULL publishes nothing and fails with
  * Delta's NOT NULL violation, which names the column (#469). Delta 3.2 reports that violation inside a partial
  * overwrite as a mismatch with the overwrite's condition, such as the hidden hash of a UNION's group keys.
  */
class NotNullContractRefusalCdfSpec extends IvmParitySpecBase("not-null-contract-refusal") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    "spark.sql.extensions" -> ("io.delta.sql.DeltaSparkSessionExtension,org.openivm.spark.OpenIvmSparkExtensions," +
      classOf[DeclaredInsertPreparation].getName),
    // Delta's default, which the test JVMs turn off: a partial overwrite checks each row it writes.
    "spark.databricks.delta.replaceWhere.constraintCheck.enabled" -> "true"
  )

  private val Violation = "[DELTA_NOT_NULL_CONSTRAINT_VIOLATED] NOT NULL constraint violated for column: item_id"

  private def create(view: String, query: String, declared: Boolean = true): Unit = {
    val contract = if (declared) """TBLPROPERTIES ('openivm.contract.notNullColumns' = '["item_id"]') """ else ""
    sql(s"CREATE MATERIALIZED VIEW $view ${contract}REFRESH POLICY INCREMENTAL STRICT AS $query")
  }

  // Two inputs, each read through a materialized view of its own.
  private def inputs(prefix: String): Unit =
    Seq("a", "b").foreach { s =>
      sql(
        s"CREATE TABLE ${prefix}_${s}_base " +
          "(item_id STRING, item_arm_id STRING, item_name STRING, parent_arm_id STRING, seen_at TIMESTAMP) USING DELTA"
      )
      sql(
        s"CREATE MATERIALIZED VIEW ${prefix}_$s REFRESH POLICY INCREMENTAL STRICT AS " +
          s"SELECT * FROM ${prefix}_${s}_base"
      )
    }

  private def union(a: String, b: String, outer: String = "item_id, item_arm_id, item_name, parent_arm_id, seen_at") =
    s"""WITH all_sources AS (
       |  SELECT item_arm_id AS item_id, item_arm_id, item_name, parent_arm_id, seen_at FROM $a
       |  UNION
       |  SELECT item_id, item_arm_id, item_name, parent_arm_id, seen_at FROM $b
       |)
       |SELECT $outer FROM all_sources""".stripMargin

  // Two valid rounds, then a row that leaves item_id NULL and one more valid row.
  private val rounds = Seq(
    "('s1', 's1', 'n1', 's1', TIMESTAMP'2026-12-24 05:00:00'), " +
      "('s1', 's1', 'n1', 's1', TIMESTAMP'2026-12-24 05:00:00'), " +
      "('s2', 's2', 'n2', 's2', TIMESTAMP'2026-12-24 05:00:00')",
    "('/subscriptions/A/resourceGroups/R/providers/P/x', '/subscriptions/A/resourceGroups/R/providers/P/x', 'n3', " +
      "'/subscriptions/A/resourceGroups/R/providers/P', TIMESTAMP'2026-12-24 06:00:00')",
    "(NULL, NULL, 'n4', NULL, TIMESTAMP'2026-12-24 07:00:00')",
    "('s5', 's5', 'n5', 's5', TIMESTAMP'2026-12-24 08:00:00')"
  )

  // The same rows go into both inputs, whose views then refresh.
  private def insert(prefix: String, rows: String): Unit = {
    Seq("a", "b").foreach(s => sql(s"INSERT INTO ${prefix}_${s}_base VALUES $rows"))
    Seq("a", "b").foreach(s => refreshMv(s"${prefix}_$s"))
  }

  private def refused(view: String): Unit = withClue(s"$view: ") {
    val message = intercept[Exception](refreshMv(view)).getMessage
    message should include(Violation)
    message should not include "DELTA_REPLACE_WHERE_MISMATCH"
  }

  private def rows(view: String) = spark.table(view).collect().toSet

  // Each refresh after the NULL row arrives fails and leaves the view's rows; removing the row lets it publish again.
  private def refusesUntilFixed(prefix: String, view: String, query: String): Unit = {
    rounds.take(2).foreach { round =>
      insert(prefix, round)
      refreshMv(view)
      assertMvCorrect(view, query)
    }
    val before = rows(view)
    rounds.drop(2).foreach { round =>
      insert(prefix, round)
      refused(view)
      rows(view) shouldBe before
    }
    Seq("a", "b").foreach(s => sql(s"DELETE FROM ${prefix}_${s}_base WHERE item_name = 'n4'"))
    Seq("a", "b").foreach(s => refreshMv(s"${prefix}_$s"))
    refreshMv(view)
    assertMvCorrect(view, query)
  }

  it("reads joined sources once when a declared INSERT prepares its input before the writer plans it again") {
    sql(
      "CREATE TABLE nnc_once_left USING DELTA AS SELECT CAST(id AS STRING) AS item_id, id % 200 AS k FROM range(1000)"
    )
    sql("CREATE TABLE nnc_once_right USING DELTA AS SELECT id AS k, id * 2 AS v FROM range(200)")
    val query =
      "SELECT l.item_id, r.v FROM nnc_once_left l LEFT JOIN nnc_once_right r ON l.k = r.k"
    DeclaredInsertPreparation.calls.set(0)
    DeclaredInsertPreparation.scans.clear()
    MvCommandHelper.withSessionConf(
      spark,
      Map("spark.sql.adaptive.enabled" -> "true", "spark.sql.autoBroadcastJoinThreshold" -> "-1")
    ) {
      create("nnc_once_mv", query)
      OpenIvmCostCountBus.drain(spark.sparkContext)
    }
    DeclaredInsertPreparation.calls.get() should be > 0
    val reads = DeclaredInsertPreparation.scans.asScala.map { case (name, count) => name -> count.value }.toMap
    reads shouldBe Map("nnc_once_left" -> 1000L, "nnc_once_right" -> 200L)
    assertMvCorrect("nnc_once_mv", query)
    sql("INSERT INTO nnc_once_left VALUES ('1001', 1)")
    refreshMv("nnc_once_mv")
    assertMvCorrect("nnc_once_mv", query)
  }

  it("names the NULL column of a UNION over materialized views, and publishes nothing until the row is removed") {
    inputs("nnc_a")
    val query = union("nnc_a_a", "nnc_a_b")
    create("nnc_a_v", query)
    refusesUntilFixed("nnc_a", "nnc_a_v", query)
  }

  it("names it when the view normalises the UNION's columns, so the overwrite hashes hidden group keys") {
    inputs("nnc_b")
    val query = union(
      "nnc_b_a",
      "nnc_b_b",
      "CAST(COALESCE(LOWER(NULLIF(TRIM(item_id), '')), LOWER(NULLIF(TRIM(item_arm_id), ''))) AS STRING) AS item_id, " +
        "LOWER(NULLIF(TRIM(item_arm_id), '')) AS item_arm_id, item_name, " +
        "LOWER(NULLIF(TRIM(parent_arm_id), '')) AS parent_arm_id, seen_at"
    )
    create("nnc_b_v", query)
    refusesUntilFixed("nnc_b", "nnc_b_v", query)
  }

  it("names it for the UNION over plain tables and for one branch, and keeps the NULL row without the contract") {
    inputs("nnc_c")
    val tables = union("nnc_c_a_base", "nnc_c_b_base")
    val single = "SELECT item_id, item_arm_id, item_name, parent_arm_id, seen_at FROM nnc_c_b"
    val free   = union("nnc_c_a", "nnc_c_b")
    create("nnc_c_tables", tables)
    create("nnc_c_single", single)
    create("nnc_c_free", free, declared = false)
    val views = Seq("nnc_c_tables" -> tables, "nnc_c_single" -> single, "nnc_c_free" -> free)
    rounds.take(2).foreach { round =>
      insert("nnc_c", round)
      views.foreach { case (view, query) =>
        refreshMv(view)
        assertMvCorrect(view, query)
      }
    }
    insert("nnc_c", rounds(2))
    refused("nnc_c_tables")
    refused("nnc_c_single")
    refreshMv("nnc_c_free")
    assertMvCorrect("nnc_c_free", free)
  }
}
