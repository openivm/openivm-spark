package org.openivm.spark.commands

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{
  Alias,
  Attribute,
  CurrentDate,
  Expression,
  Literal,
  PredicateHelper,
  SubqueryExpression,
  UnsafeRow
}
import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.apache.spark.sql.catalyst.plans.logical.{Filter, LogicalPlan, Project, SubqueryAlias, Window}
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.apache.spark.sql.delta.{DeltaLog, Snapshot}
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.types.{DateType, StructType}
import org.openivm.spark.common.{AppendStateTargetIndexStore, DeltaCommitClassifier, FeatureGate, RefreshTypeCode}
import org.openivm.spark.analyzer.{DeltaWriteTransactions, WindowChangeFiles}
import org.openivm.spark.optimizer.BroadcastBoundedSides

import java.time.Instant
import scala.util.Try

/** Partitioned ranking over a moving calendar range. A day change can also
  * affect a filter on the winner after ranking. Include those partitions even
  * if the underlying row remains in the input range.
  */
private[commands] object CalendarRanking extends PredicateHelper {
  import ClockedCdf.{Inputs, Plan, Update}

  def publish(head: org.apache.spark.sql.delta.Snapshot, rows: DataFrame, prior: DataFrame)(
      write: DataFrame => Unit
  ): Unit =
    WindowRankOne.withStagedChanges(rows) { fresh =>
      WindowPartitionKeys.withChangedImages(fresh, prior) { (images, cancels) =>
        def publish(): Unit = DeltaWriteTransactions.fenced(head)(write(fresh))
        if (cancels) WindowChangeFiles.withImages(head.metadata.id, head.version, images)(publish())
        else publish()
      }
    }

  def plan(spark: SparkSession, query: LogicalPlan, sources: Seq[String], now: Instant): Option[Plan] = Try {
    val root                          = InlineCTE(alwaysInline = true)(query)
    def dated(e: Expression): Boolean = e.exists(_.isInstanceOf[CurrentDate])
    def above(node: LogicalPlan, terms: Seq[Expression]): (Window, Seq[Expression]) = node match {
      case a: SubqueryAlias => above(a.child, terms)
      case p: Project if !p.expressions.exists(dated) && !p.expressions.exists(SubqueryExpression.hasSubquery) =>
        above(p.child, terms)
      case f: Filter if !SubqueryExpression.hasSubquery(f.condition) =>
        above(f.child, terms ++ splitConjunctivePredicates(f.condition).filter(dated))
      case w: Window if !w.expressions.exists(dated) => w -> terms
      case n                                         => throw new IllegalArgumentException(n.nodeName)
    }
    val (window, after) = above(root, Nil)
    require(window.partitionSpec.nonEmpty && after.forall(_.references.subsetOf(window.child.outputSet)))
    // An exposed subset suffices. If the remaining key distinguishes several
    // partitions, the write replaces all of them together.
    require(window.partitionSpec.forall(_.isInstanceOf[Attribute]))
    val keys = window.partitionSpec
      .collect {
        case k: Attribute if CdfNetChangeGrouping.lossless(k.dataType) => k
      }
      .flatMap { k =>
        root.output
          .find(a => WindowActiveKeys.toWindow(window, root, a.exprId).contains(k.exprId))
          .map(out => Alias(k, out.name)())
      }
    require(keys.nonEmpty)
    val lower   = CalendarProjection.plan(spark, Project(keys, window.child), sources, now).get
    val current = lower.frozen.asInstanceOf[Project]
    // A row entering or leaving the window input is covered by lower. For
    // retained rows, test each date-sensitive conjunct on the new input.
    val upper = after.map { condition =>
      val probe = current.copy(child = Filter(condition, current.child))
      CalendarProjection.plan(spark, probe, sources, now).get
    }
    val pinned = root.transformDown {
      case f: Filter if dated(f.condition) => f.copy(condition = lower.freeze(f.condition))
    }
    Ranked(pinned, keys.map(_.name), lower, upper)
  }.toOption

  def winnersSurvive(plan: Plan, input: Inputs): Boolean = plan match {
    case ranked: Ranked
        if ranked.upper.isEmpty && input.regional && input.rowsProven && input.meta.sourceTables.size == 1 =>
      ranked.lower.forwardFloor(input.previous).exists { case (date, floor) =>
        ranked.frozen.output.find(_.semanticEquals(date)).filterNot(a => ranked.names.contains(a.name)).exists { key =>
          ranked.expired(input).map(_._2.isEmpty).getOrElse {
            val prior = StatementClockProjection.previousRows(input.spark, input.meta)
            prior.where(s"${DistinctPresence.quote(key.name)} < ${Literal(floor, DateType).sql}").isEmpty
          }
        }
      }
    case _ => false
  }

  private final case class Ranked(
      frozen: LogicalPlan,
      names: Seq[String],
      lower: CalendarProjection.Projection,
      upper: Seq[CalendarProjection.Projection]
  ) extends Plan {
    val reason                                         = "calendar_window_partitions"
    val refreshType                                    = RefreshTypeCode.WindowPartition
    val refreshTypeName                                = "WINDOW_PARTITION"
    override def unchanged(previous: Instant): Boolean = lower.unchanged(previous)

    def changes(input: Inputs): Option[Update] =
      newDay(input).orElse(clockKeys(input)).orElse(keyChanges(input))

    private def indexSchema(input: Inputs, head: Snapshot): Option[StructType] = {
      if (
        !FeatureGate.appendStateEnabled(input.spark) || !input.regional || !input.rowsProven ||
        input.meta.sourceTables.size != 1 || !input.policies.get(input.meta.sourceTables.head).exists(_.skip) ||
        input.originalTables.nonEmpty || input.reconcileOwners || input.agedPrior.nonEmpty || input.checkOutput ||
        EvaluationClock.dependsOn(frozen) ||
        !WindowRankOne.uniqueOn(frozen, frozen.output.filter(a => names.contains(a.name)))
      ) return None
      val schema = StreamingDatasetAccess.ofRows(input.spark, frozen).schema
      if (
        AppendStateTargetIndex.compatibleSchema(head.metadata.schema, schema) &&
        LocatedReplace.canLocate(input.spark, head, 0L, allowDistributed = true, schema.fieldNames.toSeq)
      ) Some(schema)
      else None
    }

    def expired(input: Inputs): Option[(StructType, Vector[AppendStateTargetIndex.Entry])] =
      for {
        head                   <- input.calendarFeedTarget
        schema                 <- indexSchema(input, head)
        (date, previous, next) <- lower.forwardBounds(input.previous)
        key                    <- frozen.output.find(_.semanticEquals(date)).filterNot(a => names.contains(a.name))
        if upper.isEmpty
        view = MvCommandHelper.metaName(input.meta.name)
        entries <- AppendStateTargetIndex.range(
          input.spark,
          view,
          input.meta.location,
          head,
          schema,
          names,
          key.name,
          Some(AppendStateTargetIndex.DateBound(previous)),
          Some(AppendStateTargetIndex.DateBound(next))
        )
      } yield schema -> entries

    private def clockKeys(input: Inputs): Option[Update] =
      if (input.batches.nonEmpty) None
      else
        expired(input).flatMap { case (schema, entries) =>
          // Only a visible rank-one winner can reveal a runner-up on expiry. Recompute that key from accepted inputs.
          val keys = AppendStateTargetIndex
            .frame(input.spark, schema, entries)
            .select(names.map(n => col(DistinctPresence.quote(n))): _*)
          updateKeys(input, keys)
        }

    private def collectedKeys(input: Inputs, schema: StructType, changed: Seq[Array[Byte]]): DataFrame = {
      val keySchema = StructType(names.map(name => schema(name)))
      val rows: Seq[InternalRow] = changed.map { bytes =>
        val row = new UnsafeRow(names.size)
        row.pointTo(bytes, bytes.length)
        row
      }
      val spark      = input.spark
      val partitions = rows.size.min(spark.sparkContext.defaultParallelism).max(1)
      val frame =
        StreamingDatasetAccess.fromInternalRows(spark, spark.sparkContext.parallelize(rows, partitions), keySchema)
      val conf   = spark.sessionState.conf
      val budget = BroadcastBoundedSides.budget(conf, Some(conf.autoBroadcastJoinThreshold))
      WindowPartitionKeys.measuredKeys(frame, rows.size.toLong, changed.iterator.map(_.length.toLong).sum, budget)
    }

    private def writeIndexed(input: Inputs, head: Snapshot, keys: DataFrame)(fresh: DataFrame => DataFrame): Boolean = {
      val schema = input.profile.timeStep("calendar_index_schema")(indexSchema(input, head)).getOrElse(return false)
      val spark  = input.spark
      val view   = MvCommandHelper.metaName(input.meta.name)
      // A clock repair must not add a whole-target seed to the ordinary repair it can already execute.
      if (AppendStateTargetIndex.lookupAt(spark, view, input.meta.location, head, schema, names, Seq.empty).isEmpty)
        return false
      val changed = input.profile
        .timeStep("calendar_index_keys")(AppendStateTargetIndex.changedKeys(keys, names))
        .getOrElse(return false)
      if (changed.isEmpty) return true
      if (!AppendStateTargetIndex.belowTouchLimit(head, changed.size.toLong)) return false
      val lookup = input.profile
        .timeStep("calendar_index_lookup") {
          AppendStateTargetIndex.lookupTokenAt(
            spark,
            view,
            input.meta.location,
            head,
            schema,
            names,
            changed,
            orderedColumn = None
          )
        }
        .getOrElse(return false)
      val stored =
        input.profile.timeStep("calendar_index_frame")(AppendStateTargetIndex.frame(spark, schema, lookup.entries))
      val stagedKeys = collectedKeys(input, keys.schema, changed)
      val log        = DeltaLog.forTable(spark, new Path(input.meta.location))
      var committed  = false
      input.profile.timeStep("calendar_index_publish") {
        publish(
          head,
          fresh(stagedKeys),
          stored.drop(AppendStateTargetIndex.FileColumn, AppendStateTargetIndex.PositionColumn)
        ) { rows =>
          val writers = rows.rdd.getNumPartitions.min(spark.sparkContext.defaultParallelism).max(1)
          val published = input.profile.timeStep("calendar_index_commit") {
            LocatedReplace.commitIndexed(
              log,
              head,
              stored,
              rows,
              writers,
              AppendStateTargetIndex.fileCounts(spark, view)
            )
          }
          published.foreach { case (_, files) =>
            val next = log.update()
            val advanced = input.profile.timeStep("calendar_index_advance") {
              AppendStateTargetIndex.update(
                spark,
                view,
                input.meta.location,
                head,
                next,
                schema,
                names,
                changed,
                lookup,
                files
              )
            }
            if (!advanced) AppendStateTargetIndexStore.clear(spark, view)
            committed = true
          }
        }
      }
      committed
    }

    // A rising DATE floor removes entire ranking partitions. A single new day absent from the target has no
    // retained winners to re-rank; replace the two regions in one transaction, without enumerating expired keys.
    private def newDay(input: Inputs): Option[Update] = {
      if (
        upper.nonEmpty || input.batches.size != 1 ||
        !input.spark.sessionState.conf.getConf(DeltaSQLConf.REPLACEWHERE_DATACOLUMNS_ENABLED)
      ) return None
      lower.expiring(input).flatMap { case (name, floor, feed) =>
        val key   = DistinctPresence.quote(name)
        val dates = feed.selectExpr(s"datediff($key, DATE '1970-01-01')").distinct().take(2)
        if (dates.length != 1 || dates.head.isNullAt(0)) None
        else {
          val day   = Literal(dates.head.getInt(0), DateType).sql
          val fresh = s"$key = $day"
          val old   = StatementClockProjection.previousRows(input.spark, input.meta)
          if (!old.where(fresh).isEmpty) None
          else
            Some(
              Update(
                "calendar_window_new_day",
                () =>
                  MvCommandHelper.withBoundedWritePlanning(input.spark) {
                    val rows = input.pinned.initialRows(input.spark, frozen).where(fresh)
                    val cdf  = DeltaSQLConf.REPLACEWHERE_DATACOLUMNS_WITH_CDF_ENABLED.key
                    MvCommandHelper.withSessionConf(input.spark, Map(cdf -> "true")) {
                      WriteSizing
                        .sized(rows, rows.queryExecution.optimizedPlan.stats.sizeInBytes, computed = false)
                        .write
                        .format("delta")
                        .mode("overwrite")
                        .option("replaceWhere", s"$key < ${Literal(floor, DateType).sql} OR $fresh")
                        .option("partitionOverwriteMode", "static")
                        .option(
                          "userMetadata",
                          DeltaCommitClassifier.tagged(input.spark, DeltaCommitClassifier.WindowCdfCommit)
                        )
                        .save(input.meta.location)
                    }
                  }
              )
            )
        }
      }
    }

    private def keyChanges(input: Inputs): Option[Update] = {
      val probes  = if (unchanged(input.previous)) Seq(lower) else lower +: upper
      val changes = probes.map(_.signedChanges(input))
      if (changes.exists(_.isEmpty)) return None
      // An update can replace a winner without changing the multiplicity
      // of its key. Keep both images until after extracting the key set.
      val affected = changes.flatten.reduce(_ union _).drop(DistinctPresence.SignColumn).distinct()
      updateKeys(input, affected)
    }

    private def updateKeys(input: Inputs, affected: DataFrame): Option[Update] = {
      val current = input.pinned.bind(input.spark, frozen, (_, _) => (), pinSmallInputs = true)
      def scoped(keys: DataFrame) =
        WindowActiveKeys.scopedPlan(current, keys.queryExecution.analyzed, names)
      scoped(affected).map { _ =>
        Update(
          reason,
          () =>
            input.calendarFeedTarget match {
              case None =>
                input.replaceKeys(affected, _ => StreamingDatasetAccess.ofRows(input.spark, current)) { staged =>
                  StreamingDatasetAccess.ofRows(input.spark, scoped(staged).get)
                }
              case Some(head) =>
                if (
                  !writeIndexed(input, head, affected) { keys =>
                    StreamingDatasetAccess.ofRows(input.spark, scoped(keys).get)
                  }
                ) {
                  val slice = ClockedCdf.KeySlice(
                    Seq(affected),
                    _ => StreamingDatasetAccess.ofRows(input.spark, current),
                    None,
                    keepDistinct = false,
                    calendarTarget = Some(head)
                  )
                  if (!input.writeSlice(slice)) {
                    val conf   = input.spark.sessionState.conf
                    val budget = BroadcastBoundedSides.budget(conf, Some(conf.autoBroadcastJoinThreshold))
                    WindowRankOne.withStagedChanges(affected, keyBudget = budget) { keys =>
                      val stored = StatementClockProjection.previousRows(input.spark, input.meta)
                      publish(
                        head,
                        StreamingDatasetAccess.ofRows(input.spark, scoped(keys).get),
                        UnionRepairKeys.restrict(stored, keys)
                      ) { fresh =>
                        WindowActiveKeys.replaceKeys(input.target, keys, fresh)
                      }
                    }
                  }
                }
            }
        )
      }
    }
  }
}
