package org.openivm.spark.commands

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.expressions.{
  Alias,
  Attribute,
  Cast,
  CurrentDate,
  Expression,
  Literal,
  PredicateHelper,
  SubqueryExpression
}
import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.apache.spark.sql.catalyst.plans.logical.{Filter, LogicalPlan, Project, SubqueryAlias, Window}
import org.apache.spark.sql.catalyst.plans.logical.statsEstimation.EstimationUtils
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{DateType, IntegerType, StringType}
import org.openivm.spark.common.{DeltaCommitClassifier, RefreshTypeCode}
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

  val Reason = "calendar_window_partitions"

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
    // Only a direct integer cast of a partition attribute can use the text-domain proof.
    val numeric = root match {
      case p: Project =>
        p.projectList
          .flatMap {
            case a @ Alias(c: Cast, _) if c.dataType == IntegerType =>
              c.child match {
                case key: Attribute if key.dataType == StringType =>
                  val original = WindowActiveKeys.toWindow(window, p.child, key.exprId)
                  window.partitionSpec.collectFirst {
                    case k: Attribute if original.contains(k.exprId) => Alias(k, a.name)()
                  }
                case _ => None
              }
            case _ => None
          }
          .headOption
          .flatMap(k => CalendarProjection.plan(spark, Project(Seq(k), window.child), sources, now))
      case _ => None
    }
    Ranked(pinned, keys.map(_.name), lower, upper, numeric)
  }.toOption

  def winnersSurvive(plan: Plan, input: Inputs): Boolean = plan match {
    case ranked: Ranked
        if ranked.upper.isEmpty && input.regional && input.rowsProven && input.meta.sourceTables.size == 1 =>
      ranked.lower.forwardFloor(input.previous).exists { case (date, floor) =>
        ranked.frozen.output.find(_.semanticEquals(date)).filterNot(a => ranked.names.contains(a.name)).exists { key =>
          val prior = StatementClockProjection.previousRows(input.spark, input.meta)
          prior.where(s"${DistinctPresence.quote(key.name)} < ${Literal(floor, DateType).sql}").isEmpty
        }
      }
    case _ => false
  }

  private final case class Ranked(
      frozen: LogicalPlan,
      names: Seq[String],
      lower: CalendarProjection.Projection,
      upper: Seq[CalendarProjection.Projection],
      numeric: Option[CalendarProjection.Projection]
  ) extends Plan {
    val reason                                         = Reason
    override def publishesWhole                        = true
    val refreshType                                    = RefreshTypeCode.WindowPartition
    val refreshTypeName                                = "WINDOW_PARTITION"
    override def unchanged(previous: Instant): Boolean = lower.unchanged(previous)

    def changes(input: Inputs): Option[Update] = newDay(input).orElse(keyChanges(input))

    // A rising daily floor removes entire ranking partitions. A single new day absent from the target has no
    // retained winners to re-rank; replace the two regions in one transaction, without enumerating expired keys.
    private def newDay(input: Inputs): Option[Update] = {
      if (
        upper.nonEmpty || input.batches.size != 1 ||
        !input.spark.sessionState.conf.getConf(DeltaSQLConf.REPLACEWHERE_DATACOLUMNS_ENABLED)
      ) return None
      val expiry = lower
        .expiring(input)
        .map { case (name, floor, feed) => (CalendarProjection.RankingExpiry(name, floor, feed, None), DateType) }
        .orElse(numeric.flatMap(_.numericExpiry(input)).map(_ -> IntegerType))
      expiry.flatMap { case (probe, kind) =>
        val name  = probe.name
        val floor = probe.floor
        val key   = DistinctPresence.quote(name)
        val proof = probe.appended.orElse {
          // A global aggregate needs one final task, not a shuffle partition per possible date.
          // Distinct would also count a null as a second day, so require every row to have a date.
          val dates = probe.feed
            .selectExpr(
              if (kind == DateType) s"datediff($key, DATE '1970-01-01') AS day" else s"CAST($key AS INT) AS day"
            )
            .selectExpr("min(day)", "max(day)", "count(day)", "count(*)")
            .head()
          if (dates.isNullAt(0) || dates.getInt(0) != dates.getInt(1) || dates.getLong(2) != dates.getLong(3)) None
          else
            Some(
              CalendarProjection.DaySlice(
                dates.getInt(0),
                BigInt(dates.getLong(3)) * EstimationUtils.getSizePerRow(frozen.output),
                input.pinned
              )
            )
        }
        proof.flatMap { candidate =>
          val day        = Literal(candidate.value, kind).sql
          val fresh      = s"$key = $day"
          lazy val prior = StatementClockProjection.previousRows(input.spark, input.meta).where(fresh)
          // No candidate files proves absence without planning a vector scan of the entire target.
          val absent = probe.appended.nonEmpty || input.calendarFeedTarget.exists { head =>
            head.version == input.meta.lastVersion && (prior.queryExecution.analyzed match {
              case Filter(condition, _) => head.filesForScan(Seq(condition)).files.isEmpty
              case _                    => false
            })
          }
          if (probe.appended.nonEmpty) input.profile.appendStep("calendar_partition_proof", "source=log", 0L)
          if (!absent && !prior.isEmpty) None
          else
            Some(
              Update(
                "calendar_window_new_day",
                () =>
                  MvCommandHelper.withBoundedWritePlanning(input.spark) {
                    val rows   = candidate.cut.initialRows(input.spark, frozen).where(fresh)
                    val bytes  = candidate.bytes
                    val output = WriteSizing.sized(rows, bytes, computed = false)
                    val sizing = if (output eq rows) WriteSizing.sliceConf(input.spark) else Map.empty[String, String]
                    // replaceWhere also shuffles the touched file names, even for a one-file delete.
                    // Include the target in the estimate before reducing parallelism for the Delta command.
                    val conf = input.spark.sessionState.conf
                    val budget =
                      math.min(conf.filesMaxPartitionBytes, conf.getConf(SQLConf.ADVISORY_PARTITION_SIZE_IN_BYTES))
                    val small =
                      conf.numShufflePartitions > 1 && bytes <= budget && input.calendarFeedTarget.exists { head =>
                        !head.metadata.partitionColumns.contains(name) && bytes + head.sizeInBytes <= budget
                      }
                    val settings =
                      if (small)
                        sizing.updated(SQLConf.SHUFFLE_PARTITIONS.key, "1")
                      else sizing
                    val cdf = DeltaSQLConf.REPLACEWHERE_DATACOLUMNS_WITH_CDF_ENABLED.key
                    MvCommandHelper.withSessionConf(input.spark, settings.updated(cdf, "true")) {
                      output.write
                        .format("delta")
                        .mode("overwrite")
                        .option("replaceWhere", s"$key < ${Literal(floor, kind).sql} OR $fresh")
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
      val current  = input.pinned.bind(input.spark, frozen, (_, _) => (), pinSmallInputs = true)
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
        )
      }
    }
  }
}
