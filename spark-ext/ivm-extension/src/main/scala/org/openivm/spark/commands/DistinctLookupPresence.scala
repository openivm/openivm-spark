package org.openivm.spark.commands

import java.util.concurrent.{Executors, Future}

import org.apache.spark.internal.Logging
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.expressions.{Alias, Attribute, IsNotNull, Literal}
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, Count}
import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.apache.spark.sql.catalyst.plans.LeftOuter
import org.apache.spark.sql.catalyst.plans.logical.{
  Aggregate,
  Distinct,
  Filter,
  Join,
  LogicalPlan,
  Project,
  SubqueryAlias,
  View
}
import org.apache.spark.sql.execution.datasources.LogicalRelation
import org.apache.spark.sql.functions.{col, count, sum, when}
import org.apache.spark.sql.openivm.SparkSessionAccess
import org.apache.spark.sql.types.StringType
import org.openivm.spark.common.{
  CdfChangeBatch,
  CdfChangePropagation,
  LookupPresenceState,
  MvProjectionSource,
  PublicOutputNames,
  StagingDeltaView
}

import scala.util.control.NonFatal

private[commands] object DistinctLookupPresence extends Logging {
  val Enabled       = "spark.openivm.refresh.leftJoinLookupPresence.enabled"
  val StateEnabled  = "spark.openivm.refresh.leftJoinLookupPresence.state.enabled"
  val ParallelBuild = "spark.openivm.refresh.leftJoinLookupPresence.state.parallelBuild.enabled"

  private lazy val bootstrapPool = Executors.newSingleThreadExecutor { runnable =>
    val thread = new Thread(runnable, "openivm-lookup-presence-bootstrap")
    thread.setDaemon(true)
    thread
  }
  final case class Build(indexes: Int, elapsedMs: Long)

  final case class Lookup(
      source: CdfCreateSnapshots.Source,
      column: String,
      publicNames: Option[PublicOutputNames]
  )

  def warmAsync(spark: SparkSession, lookups: Seq[Lookup]): Future[Build] =
    SparkSessionAccess.submit(spark, bootstrapPool) {
      val started = System.nanoTime()
      val indexes = warm(spark, lookups)
      Build(indexes, (System.nanoTime() - started) / 1000000L)
    }

  private def snapshotEnabled(spark: SparkSession): Boolean = spark.conf.getOption(Enabled).contains("true")
  def stateEnabled(spark: SparkSession): Boolean            = spark.conf.getOption(StateEnabled).contains("true")
  def enabled(spark: SparkSession): Boolean                 = stateEnabled(spark) || snapshotEnabled(spark)

  def lookupColumns(
      spark: SparkSession,
      analyzed: LogicalPlan,
      captured: CdfCreateSnapshots.Captured
  ): Seq[Lookup] = try {
    val parser   = spark.sessionState.sqlParser
    val resolver = spark.sessionState.conf.resolver
    val sources  = captured.sources.filter(_.tracked).map(source => parser.parseTableIdentifier(source.name) -> source)
    def id(node: LogicalPlan): Option[TableIdentifier] = node match {
      case v: View if MvProjectionSource.isProjection(v) => Some(v.desc.identifier)
      case r: LogicalRelation                            => r.catalogTable.map(_.identifier)
      case _                                             => None
    }
    val lookups = InlineCTE(alwaysInline = true)(analyzed).collect {
      case join: Join if join.joinType == LeftOuter => join.right
    }
    lookups.flatMap { lookup =>
      for {
        relation <- lookup.collectFirst { case node if id(node).isDefined => node }
        sourceId <- id(relation)
        source <- sources.collectFirst {
          case (candidate, name)
              if resolver(candidate.table, sourceId.table) && candidate.database == sourceId.database =>
            name
        }
        attribute <- key(lookup, id(_).contains(sourceId)) if attribute.dataType == StringType
      } yield Lookup(
        source,
        attribute.name,
        MvProjectionSource.projection(relation).map(view => PublicOutputNames.of(view.desc.properties))
      )
    }.distinct
  } catch {
    case NonFatal(error) =>
      logDebug("Could not discover bootstrap lookup keys", error)
      Seq.empty
  }

  def warm(spark: SparkSession, lookups: Seq[Lookup]): Int = lookups.count { lookup =>
    val source = lookup.source
    try {
      LookupPresenceState.bootstrap(
        spark,
        source.name,
        lookup.column,
        source.dataPath,
        source.tableId,
        source.version
      )(source.read(spark, lookup.publicNames))
    } catch {
      case NonFatal(error) =>
        logDebug(s"Could not bootstrap lookup counts for ${source.name}", error)
        false
    }
  }

  /** The native representation of DISTINCT can carry the count of each key. */
  def countedKey(aggregate: Aggregate): Option[Attribute] = aggregate.groupingExpressions match {
    case Seq(group: Attribute) if aggregate.aggregateExpressions.forall {
          case a: Attribute           => a.exprId == group.exprId
          case Alias(a: Attribute, _) => a.exprId == group.exprId
          case Alias(a: AggregateExpression, _) if !a.isDistinct && a.filter.isEmpty =>
            a.aggregateFunction match {
              case Count(Seq(literal: Literal)) => literal.value != null
              case _                            => false
            }
          case _ => false
        } =>
      Some(group)
    case _ => None
  }

  /** One output key, one source column, and no predicates other than key IS NOT NULL. */
  def key(node: LogicalPlan, isSource: LogicalPlan => Boolean, allowCounted: Boolean = false): Option[Attribute] = {
    def trace(
        plan: LogicalPlan,
        output: Attribute,
        distinct: Boolean,
        nonNull: Boolean
    ): Option[Attribute] =
      if (isSource(plan)) plan.output.find(a => distinct && nonNull && a.exprId == output.exprId)
      else
        plan match {
          case alias: SubqueryAlias                      => trace(alias.child, output, distinct, nonNull)
          case Distinct(child) if child.output.size == 1 => trace(child, output, distinct = true, nonNull = nonNull)
          case aggregate: Aggregate if allowCounted =>
            countedKey(aggregate).flatMap { group =>
              aggregate.aggregateExpressions.find(_.exprId == output.exprId).flatMap {
                case a: Attribute if a.exprId == group.exprId           => trace(aggregate.child, group, true, nonNull)
                case Alias(a: Attribute, _) if a.exprId == group.exprId => trace(aggregate.child, group, true, nonNull)
                case _                                                  => None
              }
            }
          case Project(columns, child) =>
            columns.find(_.exprId == output.exprId).flatMap {
              case a: Attribute           => trace(child, a, distinct, nonNull)
              case Alias(a: Attribute, _) => trace(child, a, distinct, nonNull)
              case _                      => None
            }
          case Filter(IsNotNull(a: Attribute), child) if a.exprId == output.exprId =>
            trace(child, output, distinct, nonNull = true)
          case _ => None
        }

    if (!allowCounted && node.output.size != 1) return None
    val keys = node.output
      .filter(output => CdfNetChangeGrouping.lossless(output.dataType))
      .flatMap { output =>
        trace(node, output, distinct = false, nonNull = false)
      }
      .distinct
    keys match {
      case Seq(key) => Some(key)
      case _        => None
    }
  }

  final case class Transitions(rows: DataFrame, fromState: Boolean)

  def transitions(spark: SparkSession, batch: CdfChangeBatch, key: Attribute): Option[Transitions] = {
    val name      = "lookup_key"
    val keyColumn = col("`" + key.name.replace("`", "``") + "`")
    val viewName  = StagingDeltaView.deltaViewName(batch.baseTable)
    val signed = spark
      .table("`" + viewName.replace("`", "``") + "`")
      .select(keyColumn.as(name), col(CdfChangePropagation.SignColumn).cast("long").as("sign"))
      .filter(col(name).isNotNull)
      .groupBy(col(name))
      .agg(sum(col("sign")).as("net"))
      .filter(col("net") =!= 0L)
    if (key.dataType == StringType && stateEnabled(spark)) {
      val stored = LookupPresenceState.transitions(spark, batch, signed, name, key.name)
      if (stored.isDefined) return stored.map(Transitions(_, fromState = true))
    }
    if (!snapshotEnabled(spark)) return None
    val current = MvProjectionSource
      .read(spark, batch.baseTable, Map("versionAsOf" -> batch.endVersionInclusive.toString))
      .select(keyColumn.as(name))
      .join(signed.select(col(name)), Seq(name), "left_semi")
      .groupBy(col(name))
      .agg(count("*").as("support"))
    // The old multiplicity is current support minus the signed change.
    // Only the first insertion and the last deletion change DISTINCT's output.
    Some(
      Transitions(
        signed
          .join(current, Seq(name), "left_outer")
          .filter(col("support").isNull || (col("support") === col("net")))
          .select(col(name).as(key.name)),
        fromState = false
      )
    )
  }

  /** After the row-local append planner has verified the shape of the whole join chain,
    * prove every changed lookup occurrence sees the same DISTINCT key bag.
    */
  def proveUnchangedLookups(
      spark: SparkSession,
      query: LogicalPlan,
      batches: Map[String, CdfChangeBatch]
  ): Either[String, Unit] = {
    val sourceOf = WindowRefreshSources.resolve(spark, batches.keys.toSeq).getOrElse(return Left("lookup_binding"))
    val matches = InlineCTE(alwaysInline = true)(query)
      .collect { case join: Join =>
        join.right
      }
      .flatMap { right =>
        right.collectFirst(Function.unlift(sourceOf)).map { source =>
          source -> key(right, sourceOf(_).contains(source), allowCounted = true)
        }
      }
    if (matches.map(_._1).toSet != batches.keySet) return Left("lookup_coverage")
    if (matches.exists(_._2.isEmpty)) return Left("lookup_key_lineage")
    val changes = matches.map { case (source, key) => source -> key.get.name }.distinct.map { case (source, column) =>
      val batch = batches(source)
      val rows = MvProjectionSource.read(
        spark,
        source,
        Map(
          "readChangeFeed"  -> "true",
          "startingVersion" -> (batch.startVersionExclusive + 1L).toString,
          "endingVersion"   -> batch.endVersionInclusive.toString
        )
      )
      val value = col("`" + column.replace("`", "``") + "`")
      val sign  = when(col("_change_type").isin("insert", "update_postimage"), 1L).otherwise(-1L)
      rows
        .select(value.as("lookup_key"), sign.as("sign"))
        .where(col("lookup_key").isNotNull)
        .groupBy("lookup_key")
        .agg(sum(col("sign")).as("net"))
        .where(col("net") =!= 0L)
        .select(col("net"))
    }
    if (changes.nonEmpty && changes.reduce(_.union(_)).take(1).isEmpty) Right(())
    else Left("lookup_counts_changed")
  }
}
