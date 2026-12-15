package org.openivm.spark.commands

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.catalyst.expressions.{
  Attribute,
  EqualNullSafe,
  EqualTo,
  PredicateHelper,
  SubqueryExpression
}
import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.apache.spark.sql.catalyst.plans.LeftSemi
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.apache.spark.sql.delta.files.{TahoeBatchFileIndex, TahoeLogFileIndex}
import org.apache.spark.sql.execution.datasources.{HadoopFsRelation, LogicalRelation}

import org.openivm.spark.common.{ChangeFeedStatistics, DeltaCommitClassifier, DeltaTableVersion, MvMetadata}

import scala.util.control.NonFatal

/** Keep small, shuffled MV writes from creating a file per reducer. Budget
  * the final writers using the cost Spark assigns to opening one file.
  * Only shrink the input to a grouping when its change files fit that same budget.
  */
private[commands] object CompactCdfWrite extends PredicateHelper {
  private def feedBytes(leaf: LogicalPlan): Option[Long] = leaf match {
    case r: LogicalRelation if r.relation.isInstanceOf[ChangeFeedStatistics.SizedChangeFeed] =>
      Some(r.relation.sizeInBytes).filter(_ > 0L)
    case _ => None
  }

  // Count every occurrence in a UNION ALL, including repeated feeds.
  private def compactBytes(rows: DataFrame, keyProbe: Boolean): Option[Long] = {
    val spark = rows.sparkSession
    val conf  = spark.sessionState.conf
    if (!spark.sparkContext.isLocal || conf.numShufflePartitions <= 1 || rows.isStreaming) return None
    val input = rows.queryExecution.analyzed
    if (
      input.exists {
        case v: View if v.isTempView || keyProbe => false
        case _: Distinct if keyProbe             => false
        case j: Join if keyProbe && j.joinType == LeftSemi =>
          j.expressions.exists(e => !e.deterministic || SubqueryExpression.hasSubquery(e))
        case n @ (_: Project | _: Filter | _: SubqueryAlias | _: Union | _: LogicalRelation) => !bounded(n)
        case _                                                                               => true
      }
    ) return None
    val leaves = input.collectLeaves()
    if (!leaves.exists(feedBytes(_).isDefined)) return None
    val bytes = leaves.foldLeft(BigInt(0)) { (sum, leaf) =>
      sum + feedBytes(leaf).orElse(sourceBytes(leaf)).filter(_ >= 0L).getOrElse(return None)
    }
    if (bytes > math.min(conf.filesOpenCostInBytes, conf.filesMaxPartitionBytes)) None
    else Some(bytes.toLong)
  }

  // Put COALESCE below the grouping. After the aggregate it would leave the
  // original shuffle in place.
  def forGrouping(rows: DataFrame, observe: Long => Unit): DataFrame = try {
    compactBytes(rows, keyProbe = false)
      .map { bytes =>
        val hinted = rows.coalesce(1)
        observe(bytes)
        hinted
      }
      .getOrElse(rows)
  } catch { case NonFatal(_) => rows }

  // A semi join can only discard keys. Bound all of its scans, including
  // repeated inputs. Leave the actual payload joins distributed.
  def forLookupKeys(rows: DataFrame): Option[DataFrame] = try {
    compactBytes(rows, keyProbe = true).map { _ =>
      def single(child: LogicalPlan) = Repartition(1, shuffle = false, child)
      val probes = rows.queryExecution.analyzed.transformUp {
        case d: Distinct => d.copy(child = single(d.child))
        case j: Join     => j.copy(left = single(j.left), right = single(j.right))
      }
      StreamingDatasetAccess.ofRows(rows.sparkSession, probes)
    }
  } catch { case NonFatal(_) => None }

  // A row-local signed projection cannot multiply the input rows. When
  // both the old result and its change feed fit in the cost of opening one
  // file, read that result once instead of deleting and reinserting buckets.
  // Never do this in the middle of a cascade: its CDF would include every row.
  def priorState(delta: DataFrame, meta: MvMetadata, terminal: => Boolean): Option[DataFrame] = try {
    val spark = delta.sparkSession
    val conf  = spark.sessionState.conf
    if (!spark.sparkContext.isLocal || conf.numShufflePartitions <= 1) return None
    val budget = math.min(conf.filesOpenCostInBytes, conf.filesMaxPartitionBytes)
    for {
      bytes <- delta.queryExecution.analyzed.collectLeaves() match {
        case Seq(leaf) => feedBytes(leaf)
        case _         => None
      }
      if bytes <= budget
      log <- DeltaTableVersion.deltaLogOption(spark, meta.location)
      head = log.update()
      if head.version == meta.lastVersion && meta.properties
        .get(MvMetadata.TargetDeltaTableIdKey)
        .contains(head.metadata.id)
      crc <- head.checksumOpt
      if crc.tableSizeBytes >= 0L && crc.tableSizeBytes <= budget - bytes && terminal
      old = StatementClockProjection.previousRows(spark, meta)
    } yield LockedDeltaScan.pinned(old, meta.lastVersion)
  } catch { case NonFatal(_) => None }

  def publish(rows: DataFrame, path: String): Unit =
    rows
      .coalesce(1)
      .write
      .format("delta")
      .mode("overwrite")
      .option("replaceWhere", "true")
      .option("userMetadata", DeltaCommitClassifier.WindowCdfCommit)
      .save(path)

  def apply(rows: DataFrame)(observe: Int => Unit): DataFrame = try {
    val spark = rows.sparkSession
    val conf  = spark.sessionState.conf
    val cost  = conf.filesOpenCostInBytes
    val plan  = rows.queryExecution.analyzed
    if (
      !spark.sparkContext.isLocal || conf.numShufflePartitions <= 1 || cost <= 0 ||
      !plan.exists {
        case a: Aggregate => a.groupingExpressions.nonEmpty
        case w: Window    => w.partitionSpec.nonEmpty
        case _            => false
      }
    ) return rows
    val root = InlineCTE(alwaysInline = true)(plan)
    if (root.exists(n => !bounded(n))) return rows
    val bytes = root.collectLeaves().foldLeft(BigInt(0)) { (sum, leaf) =>
      sum + sourceBytes(leaf).filter(_ >= 0L).getOrElse(return rows)
    }
    val writers = ((bytes + cost - 1) / cost).max(1)
    if (writers >= conf.numShufflePartitions || bytes > conf.filesMaxPartitionBytes) rows
    else {
      observe(writers.toInt)
      rows.coalesce(writers.toInt)
    }
  } catch { case NonFatal(_) => rows }

  private def sourceBytes(leaf: LogicalPlan): Option[Long] = leaf match {
    case r: LogicalRelation if !r.isStreaming =>
      r.relation match {
        case fs: HadoopFsRelation =>
          fs.location match {
            case t: TahoeLogFileIndex   => t.getSnapshot.checksumOpt.map(_.tableSizeBytes)
            case t: TahoeBatchFileIndex => Some(t.sizeInBytes)
            case _                      => None
          }
        case _ => None
      }
    case _ => None
  }

  private def bounded(n: LogicalPlan): Boolean = n match {
    case _: Project | _: Filter | _: Window | _: Aggregate | _: SubqueryAlias | _: Union | _: LogicalRelation =>
      n.expressions.forall(e => e.deterministic && !SubqueryExpression.hasSubquery(e))
    // Only join two ranked sides on all of their partition keys. General
    // many-to-many joins can expand even when both inputs are tiny.
    case j: Join =>
      val pairs = j.condition.toSeq.flatMap(splitConjunctivePredicates).collect {
        case EqualTo(a: Attribute, b: Attribute)       => a -> b
        case EqualNullSafe(a: Attribute, b: Attribute) => a -> b
      }
      val keys = pairs.flatMap { case (a, b) =>
        if (
          (j.left.outputSet.contains(a) && j.right.outputSet.contains(b)) ||
          (j.left.outputSet.contains(b) && j.right.outputSet.contains(a))
        ) Seq(a, b)
        else Nil
      }
      keys.nonEmpty && WindowRankOne.uniqueOn(j.left, keys) && WindowRankOne.uniqueOn(j.right, keys)
    case _ => false
  }
}
