package org.openivm.spark.analyzer

import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.sql.catalyst.CatalystTypeConverters
import org.apache.spark.sql.catalyst.expressions.{Attribute, CurrentDate, LocalTimestamp}
import org.apache.spark.sql.catalyst.optimizer.ComputeCurrentTime
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.catalyst.trees.TreePattern.CURRENT_LIKE
import org.apache.spark.sql.delta.DeltaRelation
import org.apache.spark.sql.delta.catalog.DeltaTableV2
import org.apache.spark.sql.execution.command.LeafRunnableCommand
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.types.{StructField, StructType}
import org.openivm.spark.commands.RefreshMutex
import org.openivm.spark.common.{DeltaPaths, StagingCatalog, StagingDelta}
import org.openivm.spark.common.rocksdb.OpenIvmStateBarrier
import org.openivm.spark.insights.{OpenIvmInsightJson, OpenIvmInsightsBroker, OpenIvmInsightsContract}

import org.apache.hadoop.fs.Path
import java.nio.charset.StandardCharsets.UTF_8
import java.security.MessageDigest
import java.sql.Timestamp
import java.util.Locale
import java.util.concurrent.ConcurrentHashMap
import scala.collection.mutable

/**
 * Runnable command wrapping DELETE / UPDATE / MERGE / INSERT / OVERWRITE operations.
 *
 * Execution contract (under the base table's mutation lock):
 *   1. Set [[IvmDmlInterceptorRule.bypass]] to prevent re-interception, and capture any
 *      unrecorded commit of the table ([[SourceChangeLedger.reconcilePinned]]), keeping the Delta
 *      table its position belongs to.
 *   2. For each op in [[stagingOps]] (pre-DML): execute the plan and write rows
 *      to [[stagingPath]] as a Delta table (append). If a staging write fails,
 *      the exception propagates and [[dml]] is never executed. Staging plans run apart from
 *      [[dml]], so they share its current-time instant, and a write with a nondeterministic
 *      staging plan stages nothing in advance (see [[StagedDmlNode.exact]]).
 *   3. Execute [[dml]] via `executePlan`, recording the Delta transactions it starts and the table each
 *      one writes.  Delta re-lowers
 *      the plan if it is still in pre-lowered form; if it is already `ReplaceData` / `WriteDelta`
 *      it passes through analysis unchanged and is physically executed by Delta.
 *   4. For each op in [[postStagingOps]] (post-DML): same as step 2 but executed
 *      after [[dml]] completes so the plan reads the updated table state.
 *   5. Publish every record together with the committed table position in one write
 *      ([[SourceChangeLedger.publishWrite]]), so an OCC retry cannot consume a phantom delta
 *      and a failure after the commit leaves the commit to be captured from the Delta log.
 *      Records describe a version only when its commit is one of the recorded transactions on the
 *      table the position belongs to, and the name still resolves to that table.
 *   6. Clear [[IvmDmlInterceptorRule.bypass]] in the `finally` block.
 *
 * @param dml             the original DML logical plan (pre- or post-Delta-lowered)
 * @param stagingOps      pre-DML sequence of (plan, stagingPath, opType) tuples
 * @param baseTable       qualified name of the base table being modified
 * @param postStagingOps  post-DML sequence of (plan, stagingPath, opType) tuples
 * @param dependentMaterializedViews identities of MVs whose change feed receives this write
 * @param captureCommittedChanges capture exact target changes after MERGE, whose source is not a signed row image
 */
case class StagedDmlNode(
    dml: LogicalPlan,
    stagingOps: Seq[(LogicalPlan, String, String)],
    baseTable: String,
    postStagingOps: Seq[(LogicalPlan, String, String)] = Seq.empty,
    dependentMaterializedViews: Seq[String] = Seq.empty,
    captureCommittedChanges: Boolean = false
) extends LeafRunnableCommand {

  override lazy val output: Seq[Attribute] = dml.output

  override def run(spark: SparkSession): Seq[Row] =
    RefreshMutex.withLock(RefreshMutex.interceptSourceKey(baseTable))(runUnderLock(spark))

  private def runUnderLock(spark: SparkSession): Seq[Row] =
    OpenIvmStateBarrier.withMutation(spark) {
      StagedDmlNode.withBaseTableMutationLock(baseTable) {
        val previousBypass = IvmDmlInterceptorRule.bypass.get()
        IvmDmlInterceptorRule.bypass.set(true)
        try {
          val before    = SourceChangeLedger.reconcilePinned(spark, baseTable)
          val statement = exact(spark, committedLog = before.isDefined)
          val preDeltas = statement.stagingOps.map { case (preReadPlan, stagPath, opTyp) =>
            writeStagingDelta(spark, preReadPlan, stagPath, opTyp)
          }
          val writes =
            try {
              // Execute the original DML. With bypass=true our rule is a no-op so
              // Delta can lower / plan / execute without re-interception.
              DeltaWriteTransactions
                .observe(spark.sessionState.executePlan(statement.dml).executedPlan.executeCollect())
                ._2
            } catch {
              case failure: Throwable =>
                preDeltas.foreach(delta => StagedDmlNode.cleanupStagingPath(spark, delta.stagingPath, failure))
                throw failure
            }

          // Records publish only once complete: if staging the post-DML image fails, nothing is
          // published and the commit is captured from the Delta log by the next reconciliation.
          val deltas = mutable.ArrayBuffer.empty[StagingDelta] ++= preDeltas
          try
            for ((postReadPlan, stagPath, opTyp) <- statement.postStagingOps)
              deltas += writeStagingDelta(spark, postReadPlan, stagPath, opTyp)
          catch {
            case failure: Throwable =>
              deltas.foreach(delta => StagedDmlNode.cleanupStagingPath(spark, delta.stagingPath, failure))
              throw failure
          }
          val published = SourceChangeLedger.publishWrite(
            spark,
            baseTable,
            before,
            deltas.toVector,
            writes,
            captureCommittedChanges
          )
          if (OpenIvmInsightsBroker.hasActiveRegularSparkCapture(spark))
            StagedDmlNode.emitChangeCapture(spark, baseTable, published, dependentMaterializedViews)
        } finally {
          IvmDmlInterceptorRule.bypass.set(previousBypass)
        }
        Seq.empty
      }
    }

  /** This write with staging plans that stage only rows its DML commits.
    *
    * Each staging plan executes apart from the DML. Spark fixes `current_timestamp()` and the other
    * current-time functions once per execution, so they are fixed here to one instant shared by the
    * DML and its staging plans. A nondeterministic staging plan cannot be shared: such a write
    * stages nothing in advance and its commit is captured from the Delta log, and a table without a
    * Delta log refuses the write before it runs.
    *
    * @param spark        active session
    * @param committedLog whether the base table is a Delta table whose commits can be captured
    */
  private[analyzer] def exact(spark: SparkSession, committedLog: Boolean): StagedDmlNode = {
    val staging = stagingOps ++ postStagingOps
    if (staging.isEmpty) this
    else if (staging.exists { case (plan, _, _) => !StagedDmlNode.repeatable(plan) }) {
      if (!committedLog)
        throw new IllegalStateException(
          s"[openivm] refusing a nondeterministic write to $baseTable: staging it in advance would " +
            "evaluate different rows than it commits, and the table has no Delta log to capture its " +
            "committed rows from"
        )
      copy(stagingOps = Seq.empty, postStagingOps = Seq.empty)
    } else {
      val plans = StagedDmlNode.sharedClock(spark, dml +: staging.map(_._1))
      val ops   = staging.zip(plans.tail).map { case ((_, stagPath, opTyp), plan) => (plan, stagPath, opTyp) }
      copy(dml = plans.head, stagingOps = ops.take(stagingOps.size), postStagingOps = ops.drop(stagingOps.size))
    }
  }

  private def writeStagingDelta(
      spark: SparkSession,
      plan: LogicalPlan,
      stagPath: String,
      opTyp: String
  ): StagingDelta = {
    val schema = StructType(
      plan.output.map(a => StructField(a.name, a.dataType, a.nullable, a.metadata))
    )
    // Write-target relations may retain their V2-only tag; staging needs a batch-readable relation.
    val readPlan = plan.transformUp { case relation: DataSourceV2Relation =>
      relation.table match {
        case delta: DeltaTableV2 => DeltaRelation.fromV2Relation(delta, relation, relation.options)
        case _                   => relation
      }
    }
    val qe = spark.sessionState.executePlan(readPlan)
    val externalRdd = qe.toRdd.mapPartitions { iter =>
      val converter = CatalystTypeConverters.createToScalaConverter(schema)
      iter.map(ir => converter(ir).asInstanceOf[Row])
    }
    StagedDmlNode.writeStaging(spark, spark.createDataFrame(externalRdd, schema), baseTable, stagPath, opTyp)
  }
}

private[analyzer] object StagedDmlNode {
  private val mutationLocks = new ConcurrentHashMap[String, AnyRef]()

  /** Whether `plan`, including its subqueries, produces the same rows each time it executes. */
  def repeatable(plan: LogicalPlan): Boolean =
    plan.collectWithSubqueries { case node if node.expressions.exists(!_.deterministic) => node }.isEmpty

  /** `plans` with every current-time expression fixed to one instant, as Spark fixes them for one
    * query execution.
    *
    * @param spark active session, whose time zone applies where analysis has not yet resolved one
    * @param plans plans that must observe the same clock
    */
  def sharedClock(spark: SparkSession, plans: Seq[LogicalPlan]): Seq[LogicalPlan] = {
    val zone = spark.sessionState.conf.sessionLocalTimeZone
    val zoned = SharedClock(plans).transformDownWithSubqueriesAndPruning(_.containsPattern(CURRENT_LIKE)) { case node =>
      node.transformAllExpressionsWithPruning(_.containsPattern(CURRENT_LIKE)) {
        case date: CurrentDate if date.timeZoneId.isEmpty              => date.withTimeZone(zone)
        case timestamp: LocalTimestamp if timestamp.timeZoneId.isEmpty => timestamp.withTimeZone(zone)
      }
    }
    ComputeCurrentTime(zoned).children
  }

  /** Plans that [[ComputeCurrentTime]] pins to a single instant. */
  private final case class SharedClock(children: Seq[LogicalPlan]) extends LogicalPlan {
    override def output: Seq[Attribute] = Nil
    override protected def withNewChildrenInternal(newChildren: IndexedSeq[LogicalPlan]): SharedClock =
      copy(children = newChildren)
  }

  def withBaseTableMutationLock[A](baseTable: String)(body: => A): A = {
    val key       = baseTable.trim.toLowerCase(Locale.ROOT)
    val candidate = new Object
    val existing  = mutationLocks.putIfAbsent(key, candidate)
    val lock      = if (existing == null) candidate else existing
    lock.synchronized(body)
  }

  /** Write `rows` to a fresh staging path, leaving no partial output behind on failure.
    *
    * @param spark       active session
    * @param rows        rows to stage, in the base table's column order
    * @param baseTable   qualified name of the base table the rows describe
    * @param stagingPath fresh staging location for this op
    * @param opType      one of [[StagingDelta.OpTypes]]
    */
  def writeStaging(
      spark: SparkSession,
      rows: DataFrame,
      baseTable: String,
      stagingPath: String,
      opType: String
  ): StagingDelta = {
    try DeltaPaths.writer(rows).mode("append").save(stagingPath)
    catch {
      case failure: Throwable =>
        cleanupStagingPath(spark, stagingPath, failure)
        throw failure
    }
    StagingCatalog.ensureTables(spark)
    StagingDelta(
      baseTable = baseTable,
      opType = opType,
      stagingPath = stagingPath,
      txnTs = new Timestamp(System.currentTimeMillis()),
      consumedBy = Seq.empty
    )
  }

  /** Delete an unpublished staging path.
    *
    * @param spark       active session
    * @param stagingPath staging location that no catalog record references
    */
  def deleteStagingPath(spark: SparkSession, stagingPath: String): Unit = {
    val path = new Path(stagingPath)
    val fs   = path.getFileSystem(spark.sparkContext.hadoopConfiguration)
    if (fs.exists(path) && !fs.delete(path, true))
      throw new IllegalStateException(s"Failed to clean uncommitted OpenIVM staging path: $stagingPath")
  }

  /** Delete an unpublished staging path after `failure`, recording any cleanup error on it.
    *
    * @param spark       active session
    * @param stagingPath staging location that no catalog record references
    * @param failure     the error that abandoned the staging write
    */
  def cleanupStagingPath(spark: SparkSession, stagingPath: String, failure: Throwable): Unit =
    try deleteStagingPath(spark, stagingPath)
    catch { case cleanupFailure: Throwable => failure.addSuppressed(cleanupFailure) }

  /** Emit the regular-Spark change-capture insight for published staging records.
    *
    * @param spark                      active session
    * @param baseTable                  qualified name of the written base table
    * @param deltas                     staging records published for the write
    * @param dependentMaterializedViews MVs whose change feed receives the write
    */
  def emitChangeCapture(
      spark: SparkSession,
      baseTable: String,
      deltas: Seq[StagingDelta],
      dependentMaterializedViews: Seq[String]
  ): Unit = {
    if (deltas.isEmpty || dependentMaterializedViews.isEmpty) return
    OpenIvmInsightsBroker.emit(spark) {
      val modelContext  = OpenIvmInsightsBroker.currentModelContext(spark)
      val dependents    = dependentMaterializedViews.distinct.sorted
      val opTypes       = deltas.iterator.map(_.opType).toVector.distinct.sorted
      val signedChanges = opTypes.map(StagedDmlNode.signedChange)
      val stagingArtifacts = deltas.map { delta =>
        Map(
          "category" -> "source_change_capture",
          "op_type"  -> delta.opType,
          "path_id"  -> StagedDmlNode.pathIdentity(delta.stagingPath)
        )
      }
      OpenIvmInsightsContract.EventDraft(
        operation = OpenIvmInsightsContract.Operation.RegularSpark,
        stage = "change_capture",
        eventType = OpenIvmInsightsContract.EventType.ActionCompleted,
        level = OpenIvmInsightsContract.Level.Info,
        code = OpenIvmInsightsContract.Code.RegularSparkChangeCapture,
        message = "Regular Spark write completed with OpenIVM change capture.",
        status = Some("captured"),
        detailsJson = Some(
          OpenIvmInsightJson.obj(
            OpenIvmInsightsContract.DetailField.BranchCode -> OpenIvmInsightsContract.BranchCode.R2,
            OpenIvmInsightsContract.DetailField.ExecutionMode ->
              OpenIvmInsightsContract.ExecutionMode.RegularSpark,
            OpenIvmInsightsContract.DetailField.Materialization                -> modelContext.map(_.materialization),
            OpenIvmInsightsContract.DetailField.TargetRelation                 -> modelContext.map(_.targetRelation),
            OpenIvmInsightsContract.DetailField.SourceRelation                 -> baseTable,
            OpenIvmInsightsContract.DetailField.OperationTypes                 -> opTypes,
            OpenIvmInsightsContract.DetailField.DependentMaterializedViews     -> dependents,
            OpenIvmInsightsContract.DetailField.DependentMaterializedViewCount -> dependents.size,
            OpenIvmInsightsContract.DetailField.SignedChanges                  -> signedChanges,
            OpenIvmInsightsContract.DetailField.StagingArtifacts               -> stagingArtifacts
          )
        ),
        terminal = Some(false)
      )
    }
    ()
  }

  private def signedChange(opType: String): Map[String, Any] =
    opType match {
      case "DELETE" | "UPDATE_BEFORE" =>
        Map("op_type" -> opType, "row_image" -> "old", "multiplicity" -> -1)
      case "INSERT" | "OVERWRITE" | "UPDATE_AFTER" =>
        Map("op_type" -> opType, "row_image" -> "new", "multiplicity" -> 1)
      case "MERGE_SRC" =>
        Map(
          "op_type"                -> opType,
          "row_image"              -> "source",
          "multiplicity_available" -> false
        )
      case other =>
        Map(
          "op_type"                -> other,
          "row_image"              -> "unknown",
          "multiplicity_available" -> false
        )
    }

  private def pathIdentity(path: String): String = {
    val digest = MessageDigest.getInstance("SHA-256").digest(Option(path).getOrElse("").getBytes(UTF_8))
    "sha256:" + digest.map(byte => f"${byte & 0xff}%02x").mkString
  }
}
