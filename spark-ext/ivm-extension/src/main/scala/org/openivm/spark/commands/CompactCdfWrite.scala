package org.openivm.spark.commands

import org.apache.spark.sql.{DataFrame, SaveMode}
import org.apache.spark.sql.catalyst.expressions.{
  Alias,
  Attribute,
  CaseWhen,
  IsNotNull,
  Literal,
  EqualNullSafe,
  EqualTo,
  Expression,
  Length,
  PredicateHelper,
  RowNumber,
  WindowExpression,
  SubqueryExpression
}
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, Count, Max, Min, Sum}
import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.apache.spark.sql.catalyst.planning.ExtractEquiJoinKeys
import org.apache.spark.sql.catalyst.plans.{ExistenceJoin, Inner, LeftOuter, LeftSemi}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.apache.spark.sql.delta.{DeltaLog, DeltaOperations, DeltaOptions}
import org.apache.spark.sql.delta.actions.AddCDCFile
import org.apache.spark.sql.delta.commands.WriteIntoDelta
import org.apache.spark.sql.delta.commands.cdc.CDCReader
import org.apache.spark.sql.functions.{array, explode, expr, lit, when}
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.apache.spark.sql.delta.files.{
  CdcAddFileIndex,
  TahoeBatchFileIndex,
  TahoeChangeFileIndex,
  TahoeLogFileIndex,
  TahoeRemoveFileIndex
}
import org.apache.spark.sql.execution.LogicalRDD
import org.apache.spark.sql.execution.datasources.{HadoopFsRelation, LogicalRelation}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.LongType

import org.openivm.spark.common.{ChangeFeedStatistics, DeltaCommitClassifier, DeltaTableVersion, MvMetadata}

import org.openivm.spark.optimizer.SharedMaxByAggregateRule.Replace

import scala.util.control.NonFatal

/** Keep small, shuffled MV writes from creating a file per reducer. Budget
  * the final writers using the cost Spark assigns to opening one file.
  * Only shrink the input to a grouping when its change files fit that same budget.
  */
private[commands] object CompactCdfWrite extends PredicateHelper {
  private def feedBytes(leaf: LogicalPlan): Option[Long] = leaf match {
    case r: LogicalRelation => ChangeFeedStatistics.estimatedBytes(r.relation).filter(_ > 0L)
    case _                  => None
  }

  // Regroup only exact, order-independent functions. A group can neither
  // multiply its inputs nor introduce a global row for an empty input.
  def exactGroup(a: Aggregate, countFlags: Boolean = false): Boolean =
    a.groupingExpressions.nonEmpty && orderIndependent(a, countFlags, integralSums = false)

  def orderIndependent(a: Aggregate): Boolean = orderIndependent(a, countFlags = false, integralSums = true)

  private def orderIndependent(a: Aggregate, countFlags: Boolean, integralSums: Boolean): Boolean =
    bounded(a) &&
      a.groupingExpressions.forall(e => CdfNetChangeGrouping.lossless(e.dataType)) &&
      !a.aggregateExpressions.exists(_.exists {
        case e: AggregateExpression =>
          e.aggregateFunction match {
            case _: Count | _: Min | _: Max => !CdfNetChangeGrouping.lossless(e.dataType)
            // Integral addition wraps associatively. With checked addition,
            // mixed signs can overflow in only one order; TRY_SUM can even return NULL.
            case s: Sum if integralSums =>
              val oneSign = s.child.foldable || s.child.isInstanceOf[Length]
              s.dataType != LongType || s != Sum(s.child) || (SQLConf.get.ansiEnabled && !oneSign)
            case s: Sum if countFlags =>
              // A 0/1 count is exact in any reduction order. Keep general
              // sums on Spark's original plan, including floating-point sums.
              def flag(v: Expression): Boolean = v match {
                case Literal(n: Int, _) => n == 0 || n == 1
                case _                  => false
              }
              s.child match {
                case c: CaseWhen => !c.branches.forall(b => flag(b._2)) || !c.elseValue.forall(flag)
                case _           => true
              }
            case _ => true
          }
        case _ => false
      })

  // Count every occurrence in a UNION ALL, including repeated feeds. Only `anyMaster` sizing runs off a local master.
  private def compactBytes(
      rows: DataFrame,
      keyProbe: Boolean,
      membership: Boolean = false,
      budget: Option[Long] = None,
      anyMaster: Boolean = false
  ): Option[Long] = {
    val spark = rows.sparkSession
    val conf  = spark.sessionState.conf
    if ((!anyMaster && !spark.sparkContext.isLocal) || conf.numShufflePartitions <= 1 || rows.isStreaming) return None
    planBytes(
      rows.queryExecution.analyzed,
      keyProbe,
      membership,
      math.min(budget.getOrElse(conf.filesOpenCostInBytes), conf.filesMaxPartitionBytes),
      allowLookupChain = keyProbe
    )
  }

  // The byte-exact reader exposes the physical CDF scans instead of a DeltaCDFRelation.
  // A remove index counts an unknown file size as zero, which is not a bound.
  private def physicalFeedBytes(leaf: LogicalPlan): Option[Long] = leaf match {
    case r: LogicalRelation if !r.isStreaming =>
      r.relation match {
        case files: HadoopFsRelation =>
          files.location match {
            case _: CdcAddFileIndex | _: TahoeChangeFileIndex => Some(files.sizeInBytes)
            case index: TahoeRemoveFileIndex if index.filesByVersion.forall(_.actions.forall(_.size.exists(_ >= 0L))) =>
              Some(files.sizeInBytes)
            case _ => None
          }
        case _ => None
      }
    case _ => None
  }

  private def equiLookup(j: Join): Boolean =
    j.joinType == LeftOuter && j.hint == JoinHint.NONE && ExtractEquiJoinKeys.unapply(j).isDefined &&
      j.expressions.forall(e => e.deterministic && !SubqueryExpression.hasSubquery(e))

  private def planBytes(
      input: LogicalPlan,
      keyProbe: Boolean,
      membership: Boolean,
      budget: Long,
      allowLookupChain: Boolean = false
  ): Option[Long] = {
    if (
      input.exists {
        case v: View if v.isTempView || keyProbe || membership => false
        case _: Distinct if keyProbe                           => false
        case a: Aggregate if keyProbe                          => !exactGroup(a)
        case j: Join if membership && j.joinType.isInstanceOf[ExistenceJoin] =>
          membershipKey(j).isEmpty
        case j: Join if allowLookupChain && equiLookup(j) => false
        case j: Join if keyProbe && j.joinType == LeftSemi =>
          j.expressions.exists(e => !e.deterministic || SubqueryExpression.hasSubquery(e))
        // CDCReader unions an empty schema anchor with its file scans.
        case r: LogicalRDD => r.isStreaming || r.rdd.getNumPartitions != 0
        // The small change-image window may already group its input on one task.
        // Still charge the enclosing key probe for every file below that hint.
        case Repartition(1, false, _) => false
        // A window keeps its input's rows, as the netting of change images does (#544).
        case n @ (_: Project | _: Filter | _: Window | _: SubqueryAlias | _: Union | _: LogicalRelation) => !bounded(n)
        case _                                                                                           => true
      }
    ) return None
    def measuredFeed(leaf: LogicalPlan): Option[Long] =
      feedBytes(leaf).orElse(physicalFeedBytes(leaf))
    val leaves = input.collectLeaves().filterNot(_.isInstanceOf[LogicalRDD])
    if (!membership && !leaves.exists(measuredFeed(_).isDefined)) return None
    val bytes = leaves.foldLeft(BigInt(0)) { (sum, leaf) =>
      sum + measuredFeed(leaf).orElse(sourceBytes(leaf)).filter(_ >= 0L).getOrElse(return None)
    }
    if (bytes > budget) None
    else Some(bytes.toLong)
  }

  // Put COALESCE below the grouping. After the aggregate it would leave the
  // original shuffle in place. This sizes the write on any master.
  def forGrouping(rows: DataFrame, observe: Long => Unit): DataFrame = try {
    compactBytes(rows, keyProbe = false, anyMaster = true)
      .map { bytes =>
        val hinted = rows.coalesce(1)
        observe(bytes)
        hinted
      }
      .getOrElse(rows)
  } catch { case NonFatal(_) => rows }

  private def membershipKey(j: Join): Option[Attribute] = j.condition match {
    case Some(_: EqualTo | _: EqualNullSafe) =>
      joinKeys(j).find(a => j.right.outputSet.contains(a) && CdfNetChangeGrouping.lossless(a.dataType))
    case _ => None
  }

  private def single(child: LogicalPlan): LogicalPlan = Repartition(1, shuffle = false, child)

  private def distinctKeys(right: LogicalPlan, key: Attribute): LogicalPlan =
    Distinct(Project(Seq(key), single(right)))

  // Each lookup in a UNION can run independently. Spark pushes a semi
  // join through COALESCE, so make the right key unique and project only
  // the left columns. This preserves duplicates on the left and the exact
  // null semantics of the original comparison.
  def forUnionLookupKeys(rows: DataFrame): Option[DataFrame] = try {
    val spark = rows.sparkSession
    val conf  = spark.sessionState.conf
    if (!spark.sparkContext.isLocal || conf.numShufflePartitions <= 1 || rows.isStreaming) return None
    val budget = math.min(conf.getConf(SQLConf.ADVISORY_PARTITION_SIZE_IN_BYTES), conf.filesMaxPartitionBytes)
    val input  = ChangeFeedStatistics.sized(spark, rows).queryExecution.analyzed
    val probes = input.transformUp { case j @ Join(left, right, LeftSemi, _, JoinHint.NONE) =>
      membershipKey(j)
        .filter(_ => planBytes(j, keyProbe = true, membership = false, budget = budget).nonEmpty)
        .map { key =>
          val matched = j.copy(left = single(left), right = distinctKeys(right, key), joinType = Inner)
          Project(left.output, matched)
        }
        .getOrElse(j)
    }
    if (probes eq input) None else Some(StreamingDatasetAccess.ofRows(spark, probes))
  } catch { case NonFatal(_) => None }

  // A semi join can only discard keys. Bound all of its scans, including
  // repeated inputs. Leave the actual payload joins distributed.
  def forLookupKeys(rows: DataFrame): Option[DataFrame] = try {
    val measured = ChangeFeedStatistics.sized(rows.sparkSession, rows)
    compactBytes(measured, keyProbe = true).map { _ =>
      // A lookup through another lookup can multiply keys. Keep the joins
      // distributed. The hash probe caps the number of buckets it collects.
      val plan = measured.queryExecution.analyzed
      if (
        plan.exists {
          case j: Join => j.joinType == LeftOuter
          case _       => false
        }
      ) rows
      else {
        val probes = plan.transformUp {
          case d: Distinct  => d.copy(child = single(d.child))
          case a: Aggregate => a.copy(child = single(a.child))
          case j: Join      => j.copy(left = single(j.left), right = single(j.right))
        }
        StreamingDatasetAccess.ofRows(rows.sparkSession, probes)
      }
    }
  } catch { case NonFatal(_) => None }

  private def targetSize(input: DataFrame, meta: MvMetadata): Option[(Long, Long)] =
    for {
      log <- DeltaTableVersion.deltaLogOption(input.sparkSession, meta.location)
      head = log.update()
      if head.version == meta.lastVersion && meta.properties
        .get(MvMetadata.TargetDeltaTableIdKey)
        .contains(head.metadata.id)
      crc <- head.checksumOpt
      if crc.tableSizeBytes >= 0L && crc.numFiles >= 0L
    } yield (crc.tableSizeBytes, crc.numFiles)

  private def smallTarget(
      input: DataFrame,
      meta: MvMetadata,
      inputBytes: Long,
      eligible: => Boolean
  ): Option[DataFrame] = {
    val conf   = input.sparkSession.sessionState.conf
    val budget = math.min(conf.filesOpenCostInBytes, conf.filesMaxPartitionBytes)
    targetSize(input, meta)
      .filter { case (bytes, _) => bytes <= budget - inputBytes && eligible }
      .map(_ => StatementClockProjection.previousRows(input.sparkSession, meta))
  }

  // Whole-result folds require a terminal view and bound both the old
  // snapshot and the change scans. Bucket repairs may have consumers.
  def priorState(delta: DataFrame, meta: MvMetadata, eligible: => Boolean): Option[DataFrame] = try {
    compactBytes(delta, keyProbe = false)
      .flatMap(bytes => smallTarget(delta, meta, bytes, eligible))
      .map(old => LockedDeltaScan.pinned(old, meta.lastVersion))
  } catch { case NonFatal(_) => None }

  /** One winner per key bounds this join. Keep at most one wave of writers
    * at Spark's advisory size, and retain the shuffle above one partition.
    * Only terminal results can carry unchanged keys into the next snapshot.
    */
  def winnerState(delta: DataFrame, meta: MvMetadata, terminal: => Boolean): Option[(DataFrame, Replace)] = try {
    val spark  = delta.sparkSession
    val conf   = spark.sessionState.conf
    val budget = math.min(conf.getConf(SQLConf.ADVISORY_PARTITION_SIZE_IN_BYTES), conf.filesMaxPartitionBytes)
    val slots  = math.min(conf.numShufflePartitions, spark.sparkContext.defaultParallelism)
    for {
      changes        <- compactBytes(delta, keyProbe = false, budget = Some(budget)) if budget > 0L
      (bytes, files) <- targetSize(delta, meta)
      total = BigInt(bytes) + changes
      if total <= BigInt(budget) * slots && terminal
      writers = ((total + budget - 1) / budget).max(1).toInt
      old     = StatementClockProjection.previousRows(spark, meta)
    } yield LockedDeltaScan.pinned(old, meta.lastVersion) -> Replace(writers, files)
  } catch { case NonFatal(_) => None }

  // Calendar projections can have several lookup changes in one refresh.
  // Charge all inputs (including repeated lookups) and the old target before
  // folding its unchanged rows into the same write as the repaired groups.
  private def lookupWriters(rows: DataFrame, meta: MvMetadata): Option[Int] = try {
    val spark = rows.sparkSession
    val conf  = spark.sessionState.conf
    val cost  = conf.filesOpenCostInBytes
    if (!spark.sparkContext.isLocal || rows.isStreaming || conf.numShufflePartitions <= 1 || cost <= 0) return None
    val plan = rows.queryExecution.analyzed
    if (
      plan.exists {
        case j: Join                                                                        => !equiLookup(j)
        case n @ (_: Project | _: Filter | _: SubqueryAlias | _: LogicalRelation | _: View) => !bounded(n)
        case _                                                                              => true
      }
    ) return None
    val budget = math.min(conf.getConf(SQLConf.ADVISORY_PARTITION_SIZE_IN_BYTES), conf.filesMaxPartitionBytes)
    for {
      (stored, _) <- targetSize(rows, meta) if stored <= budget
      inputs      <- scanBytes(plan)
      total = inputs + stored
      if total <= budget
      writers = ((total + cost - 1) / cost).max(1)
      if writers < conf.numShufflePartitions
    } yield writers.toInt
  } catch { case NonFatal(_) => None }

  def tryLookupSlice(rows: DataFrame, meta: MvMetadata, filter: String, onReplacement: Int => Unit): Boolean =
    lookupWriters(rows, meta).exists { writers =>
      val current =
        if (writers != 1) rows
        else {
          val packed = rows.queryExecution.analyzed.transformUp { case j: Join =>
            j.copy(left = single(j.left), right = single(j.right))
          }
          StreamingDatasetAccess.ofRows(rows.sparkSession, packed)
        }
      writeSlice(current.where(filter), meta, filter, Some(writers), onReplacement) {
        Some(StatementClockProjection.previousRows(rows.sparkSession, meta))
      }
    }

  // An insert-only feed can still replace a ranked winner. Only omit the
  // delete if the exact replacement predicate misses the entire old target.
  // Require a file list so the probe cannot start a Delta snapshot shuffle.
  private def inspectSlice(
      rows: DataFrame,
      meta: MvMetadata,
      filter: String,
      previous: => Option[DataFrame]
  ): Option[(DataFrame, Boolean)] = try {
    if (!rows.sparkSession.sparkContext.isLocal) return None
    previous.flatMap { old =>
      val pinned = LockedDeltaScan.pinned(old, meta.lastVersion)
      val sameSchema = old.schema.fields
        .map(f => f.name -> f.dataType)
        .sameElements(rows.schema.fields.map(f => f.name -> f.dataType))
      if ((pinned eq old) || !sameSchema) None
      else Some(pinned -> pinned.where(filter).coalesce(1).isEmpty)
    }
  } catch { case NonFatal(_) => None }

  def trySlice(
      rows: DataFrame,
      meta: MvMetadata,
      filter: String,
      singleWriter: Boolean,
      onReplacement: Int => Unit = _ => ()
  ): Boolean =
    writeSlice(rows, meta, filter, if (singleWriter) Some(1) else None, onReplacement) {
      smallTarget(rows, meta, 0L, eligible = true)
    }

  /** The caller must prove absence of all replaced keys at the verified target version. */
  def appendSlice(rows: DataFrame, meta: MvMetadata): Unit =
    RefreshProfile.timeActiveStep("slice_append") {
      rows.write
        .format("delta")
        .mode("append")
        .option("userMetadata", DeltaCommitClassifier.tagged(rows.sparkSession, DeltaCommitClassifier.WindowCdfCommit))
        .save(meta.location)
    }

  private def writeSlice(
      rows: DataFrame,
      meta: MvMetadata,
      filter: String,
      writers: Option[Int],
      onReplacement: Int => Unit
  )(previous: => Option[DataFrame]): Boolean =
    RefreshProfile.timeActiveStep("slice_target_probe") { inspectSlice(rows, meta, filter, previous) }.exists {
      case (_, true) =>
        appendSlice(rows, meta)
        true
      case (prior, false) =>
        writers.nonEmpty && replaceFromFileList(rows, meta, writers, Some(prior -> filter)).exists { files =>
          onReplacement(files)
          true
        }
    }

  // A bounded terminal fold already has all rows for the next version. Stage
  // them with Delta's normal writer and retire the verified old files in the
  // *same* transaction. There is no separate append commit. This avoids
  // planning a DELETE and shuffling the complete Delta log for a TRUE filter.
  def publishTerminal(rows: DataFrame, meta: MvMetadata, profile: RefreshProfile, writers: Int = 1): Unit =
    replaceFromFileList(rows, meta, Some(writers)) match {
      case Some(files) => profile.appendStep("terminal_file_replacement", s"files=$files", 0L)
      case None        => publish(rows, meta.location, writers = writers)
    }

  // The clock or affected keys cover every target row. Bound file metadata, but leave the
  // scan and write parallel even when the target spans many scan partitions.
  def publishClock(rows: DataFrame, meta: MvMetadata): Unit =
    if (replaceFromFileList(rows, meta, None).isEmpty) overwrite(rows, meta.location, "true")

  private def replaceFromFileList(
      rows: DataFrame,
      meta: MvMetadata,
      writers: Option[Int],
      slice: Option[(DataFrame, String)] = None
  ): Option[Int] = {
    val spark = rows.sparkSession
    val conf  = spark.sessionState.conf
    val id    = meta.properties.get(MvMetadata.TargetDeltaTableIdKey)
    val canStage = spark.sparkContext.isLocal && id.nonEmpty &&
      conf.getConf(DeltaSQLConf.DELTA_IDEMPOTENT_DML_TXN_APP_ID).isEmpty &&
      conf.getConf(DeltaSQLConf.DELTA_IDEMPOTENT_DML_TXN_VERSION).isEmpty
    if (!canStage) return None
    DeltaTableVersion.deltaLogOption(spark, meta.location).flatMap { log =>
      val written = log.withNewTransaction(None) { txn =>
        val head = txn.snapshot
        require(
          head.version == meta.lastVersion && id.contains(head.metadata.id),
          "The target changed after its bounded refresh was planned"
        )
        val simple = head.protocol.writerFeatures
          .forall(_.subsetOf(Set("appendOnly", "invariants", "changeDataFeed", "deletionVectors"))) &&
          head.metadata.schema.fields
            .map(f => f.name -> f.dataType)
            .sameElements(rows.schema.fields.map(f => f.name -> f.dataType))
        val active =
          if (!simple || (slice.nonEmpty && !CDCReader.isCDCEnabledOnTable(head.metadata, spark))) None
          else LockedDeltaScan.committedFiles(head, conf, whole = writers.isEmpty)
        active.filter(_.forall(_.deletionVector == null)).map { old =>
          DeltaLog.assertRemovable(head)
          txn.readWholeTable()
          txn.trackFilesRead(old)
          val opts = new DeltaOptions(
            Map("userMetadata" -> DeltaCommitClassifier.tagged(spark, DeltaCommitClassifier.WindowCdfCommit)),
            conf
          )
          val predicate = slice.fold("true")(_._2)
          val operation = DeltaOperations.Write(SaveMode.Overwrite, Some(Nil), Some(predicate), opts.userMetadata)
          val removed   = old.map(_.remove)
          slice match {
            case None =>
              def replace(data: DataFrame): Unit = {
                val writer = WriteIntoDelta(log, SaveMode.Append, opts, Nil, Map.empty, data)
                val added  = writer.writeAndReturnCommitData(txn, spark)
                txn.commitIfNeeded(added.actions ++ removed, operation, tags = added.stringTags)
              }
              writers match {
                case Some(n) => replace(rows.coalesce(n))
                case None    => RefreshProfile.timeActiveStep("clock_file_replacement")(replace(rows))
              }
            case Some((prior, filter)) =>
              // Delta routes tagged rows to change files and untagged rows to the
              // new snapshot. Carry unmatched rows, including UNKNOWN, exactly once.
              // The slice has a removal or an insertion, so a change file must exist.
              val kind     = CDCReader.CDC_TYPE_COLUMN_NAME
              val previous = prior.withColumn(kind, when(expr(filter), CDCReader.CDC_TYPE_DELETE_STRING))
              val next =
                rows.withColumn(kind, explode(array(lit(null).cast("string"), lit(CDCReader.CDC_TYPE_INSERT))))
              val files = RefreshProfile.timeActiveStep("slice_file_write") {
                txn.writeFiles(previous.unionByName(next).coalesce(writers.getOrElse(1)))
              }
              require(files.exists(_.isInstanceOf[AddCDCFile]), "Missing changes for a nonempty key slice")
              txn.commitIfNeeded(files ++ removed, operation)
          }
          old.size
        }
      }
      // Direct commits bypass Delta's normal cache refresh after a write.
      written.foreach(_ => spark.catalog.refreshByPath(meta.location))
      written
    }
  }

  // The count repair already has a pinned priorState. Carry rows outside
  // the affected buckets without reporting them as changes to consumers.
  def publishCountedSlice(rows: DataFrame, prior: DataFrame, meta: MvMetadata, filter: String): Unit =
    if (replaceFromFileList(rows, meta, Some(1), Some(prior -> filter)).isEmpty)
      publish(rows, meta.location, filter)

  /** Replace a proved region with explicit net images, or the entire snapshot with inferred Delta CDF. */
  def publishWindowImages(rows: DataFrame, images: DataFrame, meta: MvMetadata, version: Long, filter: String): Unit =
    publishWindowReplacement(rows, meta, version, Some(filter -> images))

  def publishWindowReplacement(
      rows: DataFrame,
      meta: MvMetadata,
      version: Long,
      scoped: Option[(String, DataFrame)]
  ): Unit = {
    val spark = rows.sparkSession
    val log = DeltaTableVersion
      .deltaLogOption(spark, meta.location)
      .getOrElse(throw new IllegalStateException("Missing Delta window target"))
    log.withNewTransaction(None) { txn =>
      require(
        txn.snapshot.version == version &&
          meta.properties.get(MvMetadata.TargetDeltaTableIdKey).contains(txn.metadata.id),
        "Window target changed"
      )
      require(CDCReader.isCDCEnabledOnTable(txn.metadata, spark), "Window target no longer records changes")
      txn.readWholeTable()
      val filter  = scoped.map(_._1)
      val options = filter.fold(Map("partitionOverwriteMode" -> "static"))(p => Map("replaceWhere" -> p))
      val tag     = DeltaCommitClassifier.tagged(spark, DeltaCommitClassifier.WindowCdfCommit)
      val opts    = new DeltaOptions(options.updated("userMetadata", tag), spark.sessionState.conf)
      val data =
        WriteIntoDelta(log, SaveMode.Overwrite, opts, Nil, Map.empty, rows).writeAndReturnCommitData(txn, spark)
      val actions = scoped.fold(data.actions) { case (_, images) =>
        val changes = txn.writeFiles(images)
        require(changes.nonEmpty && changes.forall(_.isInstanceOf[AddCDCFile]), "Expected explicit window change files")
        data.actions.filterNot(_.isInstanceOf[AddCDCFile]) ++ changes
      }
      txn.commitIfNeeded(
        actions,
        DeltaOperations.Write(SaveMode.Overwrite, Some(txn.metadata.partitionColumns), filter, opts.userMetadata),
        tags = data.stringTags
      )
    }
    spark.catalog.refreshByPath(meta.location)
  }

  def publish(rows: DataFrame, path: String, filter: String = "true", writers: Int = 1): Unit =
    overwrite(rows.coalesce(writers), path, filter)

  // A writer can run a replaceWhere's input once to check the predicate and again to write it, as Fabric's does.
  // Both passes read the rows of a slice evaluated once.
  def overwrite(rows: DataFrame, path: String, filter: String): Unit =
    if (filter.trim.equalsIgnoreCase("true")) replaceWhere(rows, path, filter)
    else WindowRankOne.withStagedChanges(rows)(replaceWhere(_, path, filter))

  private def replaceWhere(rows: DataFrame, path: String, filter: String): Unit =
    rows.write
      .format("delta")
      .mode("overwrite")
      .option("replaceWhere", filter)
      .option("userMetadata", DeltaCommitClassifier.tagged(rows.sparkSession, DeltaCommitClassifier.WindowCdfCommit))
      .save(path)

  // Keep the entire grouping tree local only when the byte budget covers
  // all inputs and every level is exact. A projected DISTINCT still groups
  // by the original physical columns, before any lossy public projection.
  private def compactGroups(plan: LogicalPlan): Option[(String, LogicalPlan)] = {
    if (plan.exists(n => n.isInstanceOf[Window] || n.isInstanceOf[Join])) return None
    val groups = plan.collect { case a: Aggregate => a }
    if (groups.isEmpty || !groups.forall(g => exactGroup(g))) return None
    val label =
      if (groups.exists(_.aggregateExpressions.exists(_.exists(_.isInstanceOf[AggregateExpression]))))
        "coalesced_group_extrema"
      else if (groups.size == 1 && groups.head.child.exists(_.isInstanceOf[Union])) "coalesced_union_distinct"
      else return None
    Some(label -> plan.transformUp { case a: Aggregate => a.copy(child = Repartition(1, shuffle = false, a.child)) })
  }

  // Inside each matched partition, consecutive [d, LEAD(d)) ranges
  // are disjoint. The first lower bound may be replaced by a sentinel.
  // Reserve two matches, since two leading NULLs can give the first row
  // an open upper bound that overlaps a later range.
  private def historyLookup(join: Join, keys: Seq[Attribute]): Boolean = {
    import org.apache.spark.sql.catalyst.expressions.{
      Ascending,
      Coalesce,
      GreaterThanOrEqual,
      Lead,
      LessThan,
      NullsFirst,
      SortOrder
    }
    val w = join.right.collect { case w: Window => w } match {
      case Seq(w) if w.partitionSpec.nonEmpty && w.partitionSpec.forall(p => keys.exists(_.semanticEquals(p))) => w
      case _ => return false
    }
    val day = w.orderSpec match {
      case Seq(SortOrder(a: Attribute, Ascending, NullsFirst, _)) => a
      case _                                                      => return false
    }
    val aliases = join.right
      .collect { case p: Project => p.projectList.collect { case a: Alias => a.exprId -> a.child } }
      .flatten
      .toMap
    def resolve(e: Expression): Expression = e match {
      case a: Attribute => aliases.getOrElse(a.exprId, a)
      case _            => e
    }
    def lower(e: Expression) = resolve(e) match {
      case CaseWhen(Seq((c, _)), Some(d)) if d.semanticEquals(day) =>
        WindowRankOne.oneRankAttribute(c).exists { a =>
          w.windowExpressions.exists {
            case r @ Alias(WindowExpression(_: RowNumber, _), _) => a.exprId == r.exprId
            case _                                               => false
          }
        }
      case d => d.semanticEquals(day)
    }
    def upper(e: Expression) = resolve(e) match {
      case Coalesce(Seq(a: Attribute, _)) =>
        w.windowExpressions.exists {
          case n @ Alias(WindowExpression(Lead(d, Literal(1, _), _, _), _), _) =>
            a.exprId == n.exprId && day.semanticEquals(d)
          case _ => false
        }
      case _ => false
    }
    val terms = join.condition.toSeq.flatMap(splitConjunctivePredicates)
    terms.exists {
      case GreaterThanOrEqual(t: Attribute, lo) if join.left.outputSet.contains(t) && lower(lo) =>
        terms.exists {
          case LessThan(time, hi) => time.semanticEquals(t) && upper(hi)
          case _                  => false
        }
      case _ => false
    }
  }

  private def historyExpansion(root: LogicalPlan): Option[BigInt] = {
    if (!CalendarKeyed.historyJoin(root)) return None
    if (
      root.exists {
        case j: Join =>
          j.joinType != LeftOuter || j.right.exists(_.isInstanceOf[Join]) ||
          j.expressions.exists(e => !e.deterministic || SubqueryExpression.hasSubquery(e))
        case _: Aggregate | _: Union => true
        case n                       => !bounded(n)
      }
    ) return None
    val ranges = root.collect { case j: Join => j }.filterNot(j => WindowRankOne.uniqueOn(j.right, joinKeys(j)))
    if (ranges.nonEmpty && ranges.forall(j => historyLookup(j, joinKeys(j)))) Some(BigInt(1) << ranges.size)
    else None
  }

  // ROW_NUMBER predicates in LEFT JOIN ... ON restrict only the lookup.
  // Prove it contributes at most one row per key before grouping the inputs
  // locally. Do not actually push the predicate through the outer join.
  private def rankedLookups(plan: LogicalPlan): Boolean = {
    val joins = plan.collect { case j: Join => j }
    joins.nonEmpty && joins.forall { j =>
      val terms = j.condition.toSeq.flatMap(splitConjunctivePredicates)
      j.joinType == LeftOuter && terms.forall(e => e.deterministic && !SubqueryExpression.hasSubquery(e)) &&
      terms.exists { term =>
        term.references.subsetOf(j.right.outputSet) && WindowRankOne.oneRankAttribute(term).isDefined &&
        WindowRankOne.uniqueOn(Filter(term, j.right), joinKeys(j))
      }
    } && !plan.exists {
      case _: View | _: Join => false
      case w: Window =>
        !bounded(w) || w.partitionSpec.isEmpty || w.child.exists(_.isInstanceOf[Join]) ||
        !w.windowExpressions.forall(_.exists {
          case WindowExpression(_: RowNumber, _) => true
          case _                                 => false
        })
      case _: Aggregate => true
      case n            => !bounded(n)
    }
  }

  // A filtered COUNT over a complete partition keeps at most one non-null
  // match per left key. The join itself may fan out, so only bound the
  // writers above the filter. Leave the join and the window distributed.
  private def oneMatchPerKey(root: LogicalPlan): Boolean = {
    import org.apache.spark.sql.catalyst.expressions.{
      Alias,
      IsNotNull,
      SpecifiedWindowFrame,
      UnboundedFollowing,
      UnboundedPreceding
    }
    val join = root.collect { case j: Join => j } match {
      case Seq(j)
          if j.joinType == LeftOuter && j.expressions
            .forall(e => e.deterministic && !SubqueryExpression.hasSubquery(e)) =>
        j
      case _ => return false
    }
    if (
      root.exists {
        case _: Join  => false
        case _: Union => true
        case n        => !bounded(n)
      }
    ) return false
    def path(node: LogicalPlan): List[LogicalPlan] = node match {
      case _: Project | _: SubqueryAlias | _: Filter => node :: path(node.children.head)
      case _                                         => List(node)
    }
    root.exists {
      case Filter(test, child) =>
        val toWindow = path(child)
        toWindow.last match {
          case w: Window if w.partitionSpec.nonEmpty =>
            val toJoin = path(w.child)
            val terms  = splitConjunctivePredicates(test)
            val single = terms.flatMap(WindowRankOne.oneRankAttribute).flatMap(WindowRankOne.atWindow(_, toWindow))
            val nonNull = terms
              .collect { case IsNotNull(k: Attribute) => k }
              .flatMap(WindowRankOne.atWindow(_, toWindow ::: toJoin))
            (toJoin.last eq join) && w.partitionSpec.forall {
              case a: Attribute => WindowRankOne.atWindow(a, toJoin).exists(join.left.outputSet.contains)
              case _            => false
            } && w.windowExpressions.exists {
              case f @ Alias(WindowExpression(a: AggregateExpression, spec), _) if !a.isDistinct && a.filter.isEmpty =>
                (a.aggregateFunction, spec.frameSpecification) match {
                  case (
                        Count(Seq(field: Attribute)),
                        SpecifiedWindowFrame(_, UnboundedPreceding, UnboundedFollowing)
                      ) =>
                    single.exists(_.exprId == f.exprId) &&
                    WindowRankOne.atWindow(field, toJoin).exists(k => nonNull.exists(_.exprId == k.exprId))
                  case _ => false
                }
              case _ => false
            }
          case _ => false
        }
      case _ => false
    }
  }

  // Only a refresh (`anyMaster`) sizes this way off a local master; a CREATE keeps the local-only sizing.
  def apply(rows: DataFrame, compact: Option[(String, Long) => Unit] = None, anyMaster: Boolean = false)(
      observe: Int => Unit
  ): DataFrame = try {
    val spark = rows.sparkSession
    val conf  = spark.sessionState.conf
    val cost  = conf.filesOpenCostInBytes
    val plan  = rows.queryExecution.analyzed
    // Projected EXISTS produces exactly one boolean per left row. Count
    // every input, including dimensions used in multiple subqueries.
    if (
      compact.nonEmpty && plan.exists {
        case j: Join => j.joinType.isInstanceOf[ExistenceJoin]
        case _       => false
      }
    ) {
      return compactBytes(rows, keyProbe = false, membership = true)
        .map { bytes =>
          val joined = plan.transformUp {
            // Spark multiplies the size estimates across successive existence joins.
            // A distinct right key makes the cardinality bound visible to the planner.
            // Test a separate marker so NULL <=> NULL is still a match.
            case j @ Join(left, right, ExistenceJoin(found), _, _) =>
              val key    = membershipKey(j).get
              val keys   = distinctKeys(right, key)
              val marker = Alias(Literal(true), "__openivm_match")()
              val joined = j.copy(left = single(left), right = Project(Seq(key, marker), keys), joinType = LeftOuter)
              val exists =
                Alias(IsNotNull(joined.output.last), found.name)(exprId = found.exprId, qualifier = found.qualifier)
              Project(left.output :+ exists, joined)
          }
          val result = StreamingDatasetAccess.ofRows(spark, joined)
          compact.foreach(_("coalesced_membership", bytes))
          result
        }
        .getOrElse(rows)
    }
    if (
      (!anyMaster && !spark.sparkContext.isLocal) || conf.numShufflePartitions <= 1 || cost <= 0 ||
      !plan.exists {
        case a: Aggregate => a.groupingExpressions.nonEmpty
        case w: Window    => w.partitionSpec.nonEmpty
        case _            => false
      }
    ) return rows
    val root    = InlineCTE(alwaysInline = true)(plan)
    val ranked  = compact.nonEmpty && root.exists(_.isInstanceOf[Window]) && rankedLookups(root)
    val history = if (compact.nonEmpty && !ranked) historyExpansion(root) else None
    if (!ranked && history.isEmpty && root.exists(n => !bounded(n)) && !oneMatchPerKey(root)) return rows
    val bytes   = scanBytes(root).getOrElse(return rows)
    val writers = ((bytes + cost - 1) / cost).max(1)
    if (
      history.exists(f =>
        writers != 1 || bytes * f > math
          .min(conf.getConf(SQLConf.ADVISORY_PARTITION_SIZE_IN_BYTES), conf.filesMaxPartitionBytes)
      )
    ) return rows
    if (writers >= conf.numShufflePartitions || bytes > conf.filesMaxPartitionBytes || (ranked && writers > 1)) rows
    else {
      val grouped = compact.filter(_ => writers == 1).flatMap { record =>
        val local =
          if (ranked)
            Some("coalesced_window_rank" -> root.transformUp { case w: Window =>
              w.copy(child = Repartition(1, shuffle = false, w.child))
            })
          else if (history.nonEmpty)
            Some("coalesced_window_history" -> root.transformUp { case l: LogicalRelation => single(l) })
          else compactGroups(root)
        local.map { case (label, input) =>
          val result = StreamingDatasetAccess.ofRows(spark, input)
          record(label, bytes.toLong)
          result
        }
      }
      observe(writers.toInt)
      grouped.getOrElse(rows).coalesce(writers.toInt)
    }
  } catch { case NonFatal(_) => rows }

  // A row-local UNION can pass every input file through to a separate
  // writer. For a small, unpartitioned replacement, keep the output below
  // Delta's compaction threshold instead of writing and clustering twice.
  def forTaggedUnion(rows: DataFrame, meta: MvMetadata, alreadySized: Int => Unit)(observe: Int => Unit): DataFrame =
    try {
      val spark = rows.sparkSession
      val conf  = spark.sessionState.conf
      if (rows.isStreaming || conf.numShufflePartitions <= 1) return rows
      val scans = rows.queryExecution.analyzed.collectLeaves().map(leaf => scanSize(leaf).getOrElse(return rows))
      val files = scans.map(_._2).sum
      if (
        files <= 0 || files > Int.MaxValue || scans.exists(_._1 < 0L) ||
        scans.map(s => BigInt(s._1)).sum > conf.filesMaxPartitionBytes
      ) return rows
      // Each arm is a row-local projection or filter. When even one writer per input file
      // stays below the compaction threshold, keep that plan without a sizing shuffle.
      if (files < conf.getConf(DeltaSQLConf.DELTA_AUTO_COMPACT_MIN_NUM_FILES)) {
        alreadySized(files.toInt)
        rows
      } else belowCompactionThreshold(rows, meta, files.toInt, checkTargetSize = false)(observe)
    } catch { case NonFatal(_) => rows }

  // A covered grid expands *after* the shuffle. Keep all reducers and cap
  // only the final writers, using the previous grid's stored size as a hint.
  def forCoveredGrid(rows: DataFrame, meta: MvMetadata)(observe: Int => Unit): DataFrame = {
    val reducers = rows.sparkSession.sessionState.conf.numShufflePartitions
    belowCompactionThreshold(rows, meta, reducers, checkTargetSize = true)(observe)
  }

  private def belowCompactionThreshold(rows: DataFrame, meta: MvMetadata, partitions: Int, checkTargetSize: Boolean)(
      observe: Int => Unit
  ): DataFrame = try {
    val spark = rows.sparkSession
    val conf  = spark.sessionState.conf
    if (rows.isStreaming || partitions <= 1) return rows
    val writers = IntervalGridJoin.writerBudget(spark, partitions)
    if (writers <= 1 || writers >= partitions) return rows
    val target = DeltaTableVersion.deltaLogOption(spark, meta.location).getOrElse(return rows).update()
    val compact = conf
      .getConf(DeltaSQLConf.DELTA_AUTO_COMPACT_ENABLED)
      .orElse(target.metadata.configuration.get("delta.autoOptimize.autoCompact"))
    if (
      target.version != meta.lastVersion || target.metadata.partitionColumns.nonEmpty ||
      !compact.exists(_.equalsIgnoreCase("true")) ||
      (checkTargetSize && target.sizeInBytes > conf.filesMaxPartitionBytes)
    ) return rows
    val result = rows.coalesce(writers)
    observe(writers)
    result
  } catch { case NonFatal(_) => rows }

  // A global ROW_NUMBER will sort the complete suffix on a single worker.
  // For a small local repair, group the scans at each lookup too. Count the
  // retained rows and each lookup separately, even for repeated relations.
  def forRankedSuffix(rows: DataFrame): DataFrame = try {
    val spark = rows.sparkSession
    val conf  = spark.sessionState.conf
    if (!spark.sparkContext.isLocal || conf.numShufflePartitions <= 1 || rows.isStreaming) return rows
    val plan = rows.queryExecution.analyzed
    plan match {
      case union: Union
          if union.children.size == 2 && !union.children.head.exists(_.isInstanceOf[Join]) &&
            union.children.last.exists {
              case _: Join | _: Aggregate | _: Distinct => true
              case _                                    => false
            } =>
        ()
      case _ => return rows
    }
    // A streak joins its grouped input back to a partitioned ranking of
    // the same rows. Charge the scans on both sides to the same budget.
    val ranked = plan.exists(_.isInstanceOf[Window])
    if (
      plan.exists {
        case n if n eq plan => false
        case j: Join =>
          (j.joinType != LeftOuter && !(ranked && j.joinType == Inner)) || j.hint != JoinHint.NONE ||
          (!ranked && j.right.exists(_.isInstanceOf[Join])) ||
          ExtractEquiJoinKeys.unapply(j).isEmpty ||
          j.expressions.exists(e => !e.deterministic || SubqueryExpression.hasSubquery(e))
        case _: Union if !ranked    => false
        case d: Distinct if !ranked => !d.output.forall(a => CdfNetChangeGrouping.lossless(a.dataType))
        case a: Aggregate if exactGroup(a, countFlags = true) => false
        // The global ranking can pack the lookups *above* a grouped source
        // without changing how Spark reduces its metrics, including averages.
        case a: Aggregate =>
          ranked || a.groupingExpressions.isEmpty || !bounded(a) || a.child.exists {
            case _: Aggregate | _: Distinct | _: Join => true
            case _                                    => false
          }
        case w: Window =>
          !bounded(w) || w.partitionSpec.isEmpty || !w.windowExpressions.forall {
            case Alias(WindowExpression(_: RowNumber, _), _) => true
            case Alias(WindowExpression(e: AggregateExpression, _), _) =>
              e.aggregateFunction.isInstanceOf[Count] && !e.isDistinct
            case _ => false
          }
        case n @ (_: Project | _: Filter | _: SubqueryAlias | _: LogicalRelation | _: View) => !bounded(n)
        case _                                                                              => true
      }
    ) return rows
    val budget = math.min(conf.filesOpenCostInBytes, conf.filesMaxPartitionBytes)
    if (scanBytes(plan).forall(_ > budget)) return rows
    RefreshProfile.timeActiveStep("ordinal_compact_joins") {
      val packed = plan.transformUp {
        case j: Join                                          => j.copy(left = single(j.left), right = single(j.right))
        case a: Aggregate if exactGroup(a, countFlags = true) => a.copy(child = single(a.child))
        case d: Distinct                                      => d.copy(child = single(d.child))
        case win: Window                                      => win.copy(child = single(win.child))
      }
      StreamingDatasetAccess.ofRows(spark, single(packed))
    }
  } catch { case NonFatal(_) => rows }

  private def scanBytes(root: LogicalPlan): Option[BigInt] =
    Some(root.collectLeaves().foldLeft(BigInt(0)) { (sum, leaf) =>
      sum + sourceBytes(leaf).filter(_ >= 0L).getOrElse(return None)
    })

  private def sourceBytes(leaf: LogicalPlan): Option[Long] = scanSize(leaf).map(_._1)

  private def scanSize(leaf: LogicalPlan): Option[(Long, Long)] = leaf match {
    case r: LogicalRelation if !r.isStreaming =>
      r.relation match {
        case fs: HadoopFsRelation =>
          fs.location match {
            case t: TahoeLogFileIndex   => t.getSnapshot.checksumOpt.map(c => c.tableSizeBytes -> c.numFiles)
            case t: TahoeBatchFileIndex => Some(t.sizeInBytes -> t.addFiles.size.toLong)
            case _                      => None
          }
        case _ => None
      }
    case _ => None
  }

  private def bounded(n: LogicalPlan): Boolean = n match {
    case _: Project | _: Filter | _: Window | _: Aggregate | _: SubqueryAlias | _: Union | _: LogicalRelation |
        _: View =>
      n.expressions.forall(e => e.deterministic && !SubqueryExpression.hasSubquery(e))
    // Only join two ranked sides on all of their partition keys. General
    // many-to-many joins can expand even when both inputs are tiny.
    case j: Join =>
      val keys = joinKeys(j)
      keys.nonEmpty && WindowRankOne.uniqueOn(j.left, keys) && WindowRankOne.uniqueOn(j.right, keys)
    case _ => false
  }

  private def joinKeys(j: Join): Seq[Attribute] = {
    val pairs = j.condition.toSeq.flatMap(splitConjunctivePredicates).collect {
      case EqualTo(a: Attribute, b: Attribute)       => a -> b
      case EqualNullSafe(a: Attribute, b: Attribute) => a -> b
    }
    pairs.flatMap { case (a, b) =>
      if (
        (j.left.outputSet.contains(a) && j.right.outputSet.contains(b)) ||
        (j.left.outputSet.contains(b) && j.right.outputSet.contains(a))
      ) Seq(a, b)
      else Nil
    }
  }
}
