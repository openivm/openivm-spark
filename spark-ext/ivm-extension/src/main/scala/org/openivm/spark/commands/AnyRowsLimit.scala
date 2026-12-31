package org.openivm.spark.commands

import java.time.Instant
import java.util.UUID

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.expressions.{Expression, Literal}
import org.apache.spark.sql.catalyst.plans.logical.{
  Filter,
  GlobalLimit,
  LocalLimit,
  LogicalPlan,
  Project,
  SubqueryAlias
}
import org.apache.spark.sql.execution.FileSourceScanExec
import org.apache.spark.sql.execution.datasources.LogicalRelation
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.types.IntegerType
import org.openivm.spark.common.{DeltaCommitClassifier, DeltaTableVersion, MvMetadata, RefreshTypeCode}

private[commands] final case class AnyRowsLimit(frozen: LogicalPlan, unlimited: LogicalPlan, limit: Int)
    extends ClockedCdf.Plan {
  val reason                                         = AnyRowsLimit.Reason
  val refreshType                                    = RefreshTypeCode.SimpleProjection
  val refreshTypeName                                = "SIMPLE_PROJECTION"
  override def unchanged(previous: Instant): Boolean = true
  override def readsPriorInputs: Boolean             = false

  def initial(spark: SparkSession, cut: CdfCreateSnapshots.Captured): (DataFrame, () => Option[Long]) = {
    val all = cut.initialRows(spark, unlimited)
    if (limit == 0) all.limit(0) -> (() => Some(0L))
    else {
      val scan = new AnyRowsLimit.MeasuredScan(all)
      AnyRowsSample.prefix(scan.rows, limit) -> (() => scan.read)
    }
  }

  def changes(input: ClockedCdf.Inputs): Option[ClockedCdf.Result] = {
    require(input.pinned.sources.size == 1 && input.batches.size <= 1, "Expected one bounded LIMIT input and interval")
    val spark     = input.spark
    val source    = input.pinned.sources.head.name
    lazy val feed = input.read(input.batches.head)
    def image(first: String, second: String): DataFrame = {
      val raw = feed.where(col("_change_type").isin(first, second)).drop("_change_type")
      input.pinned.withInput(source, () => raw).initialRows(spark, unlimited)
    }
    Some(
      ClockedCdf.Update(
        reason,
        () => {
          val old = StatementClockProjection.previousRows(spark, input.meta)
          // Use ordinary untracked paths so Delta VACUUM can reclaim an abandoned precommit stage. A retry after a
          // backing commit adopts that commit's rows/intent, never a second evaluation of the unordered prefix.
          val scratch = new Path(input.meta.location, "anyrows-stage-" + UUID.randomUUID())
          val fs      = scratch.getFileSystem(spark.sessionState.newHadoopConf())
          require(!fs.exists(scratch), "Bounded LIMIT staging path already exists")
          def stage(label: String, rows: DataFrame): DataFrame = {
            val path = new Path(scratch, label).toString
            rows.write.mode("errorifexists").parquet(path)
            CommandConcurrencyInjection.sampleStage.value.foreach(_(label))
            spark.read
              .schema(rows.schema)
              .option("ignoreMissingFiles", "false")
              .option("ignoreCorruptFiles", "false")
              .parquet(path)
          }
          try {
            lazy val refill = new AnyRowsLimit.MeasuredScan(input.pinned.initialRows(spark, unlimited))
            val sample =
              AnyRowsSample.transition(limit, old, input.insertOnly, measuredRefillReads = () => refill.read)(
                image("delete", "update_preimage"),
                image("insert", "update_postimage"),
                refill.rows
              )(stage)
            AnyRowsLimit.report(input.profile, limit, sample.heldRows, sample.preRefillDeficit, sample.refillRowsRead)
            if (limit != 0 && !(sample.candidate eq old)) {
              sample.candidate.write
                .format("delta")
                .mode("overwrite")
                .option("replaceWhere", "true")
                .option("partitionOverwriteMode", "static")
                .option(
                  "userMetadata",
                  DeltaCommitClassifier.tagged(spark, DeltaCommitClassifier.FullRecomputeCdfCommit)
                )
                .save(input.meta.location)
            }
          } finally {
            if (fs.exists(scratch)) require(fs.delete(scratch, true), "Could not release bounded LIMIT staging files")
          }
        },
        keepsHistory = true
      )
    )
  }
}

private[commands] object AnyRowsLimit {
  val Enabled  = "spark.openivm.anyRowsLimit.enabled"
  val Reason   = "bounded_any_rows_limit"
  val Property = "_ivm_any_rows_limit_v1"
  val Step     = "any_rows_limit"
  val ScanStep = "any_rows_refill_scan"

  // Retain the executed source plan, not the surrounding write plan (which also reads the backing and stages).
  // Internal rows preserve bytes; an optimizer rewrite of the later LIMIT cannot substitute a new scan/accumulator.
  private[commands] final class MeasuredScan(source: DataFrame) {
    private val execution = source.queryExecution
    val rows: DataFrame   = StreamingDatasetAccess.fromInternalRows(source.sparkSession, execution.toRdd, source.schema)
    def read: Option[Long] = {
      val metrics = execution.executedPlan.collect { case scan: FileSourceScanExec =>
        scan.metrics.get("numOutputRows")
      }
      if (metrics.nonEmpty && metrics.forall(_.isDefined)) Some(metrics.flatten.map(_.value).sum) else None
    }
  }

  private val json = new ObjectMapper()

  def enabled(spark: SparkSession): Boolean = spark.conf.get(Enabled, "false").toBoolean
  def recorded(meta: MvMetadata): Boolean   = meta.properties.get(MvMetadata.RefreshReasonKey).contains(Reason)

  def createStage(spark: SparkSession, location: String, tablesRoot: Option[String], token: String): Path = {
    val dest = new Path(location)
    val fs   = dest.getFileSystem(spark.sessionState.newHadoopConf())
    val atomicRename = fs.getScheme match {
      case "file" | "hdfs" => true
      // ABFS reports ACL capability precisely when hierarchical namespace is enabled.
      case "abfs" | "abfss" => fs.hasPathCapability(dest, org.apache.hadoop.fs.CommonPathCapabilities.FS_ACLS)
      case _                => false
    }
    require(atomicRename, "Bounded CREATE requires storage with atomic directory rename")
    val parent = tablesRoot match {
      case Some(value) =>
        val root = new Path(value)
        require(root.getName == "Tables" && root.getParent != null, "Unrecognized managed bounded CREATE location")
        new Path(root.getParent, "Files/_ivm-create-staging")
      case None => new Path(fs.makeQualified(dest).getParent, "_ivm-create-staging")
    }
    new Path(parent, token)
  }

  def plan(query: LogicalPlan): Option[AnyRowsLimit] = {
    def local(expr: Expression): Boolean =
      AppendOnlyProjection.rowLocal(expr) && !expr.exists(FullSourceSnapshot.changesWithoutCommit) &&
        !expr.references.exists(a => a.metadata.contains("__metadata_col") || a.name.equalsIgnoreCase("_metadata"))
    def direct(p: LogicalPlan): Boolean = p match {
      case a: SubqueryAlias      => direct(a.child)
      case Project(cols, child)  => cols.forall(local) && direct(child)
      case Filter(cond, child)   => local(cond) && direct(child)
      case leaf: LogicalRelation => DeltaTableVersion.deltaLogFromPlan(leaf).isDefined
      case _                     => false
    }
    query match {
      case GlobalLimit(Literal(n: Int, IntegerType), LocalLimit(Literal(k: Int, IntegerType), child))
          if n >= 0 && k == n && direct(child) && AnyRowsSample.supports(child.schema) =>
        Some(AnyRowsLimit(query, child, n))
      case _ => None
    }
  }

  def report(profile: RefreshProfile, n: Int, held: Long, deficit: Long, read: Option[Long]): Unit = {
    val node = json
      .createObjectNode()
      .put("semantics", "any_rows")
      .put("limit", n)
      .put("held_rows", held)
      .put("deficit", deficit)
    read.fold(node.putNull("refill_rows_read"))(node.put("refill_rows_read", _))
    profile.appendStep(Step, json.writeValueAsString(node), 0L)
  }
}
