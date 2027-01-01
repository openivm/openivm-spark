package org.openivm.spark.commands

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.expressions.{
  Alias,
  Attribute,
  CurrentDate,
  CurrentTimestamp,
  DenseRank,
  Explode,
  RowNumber,
  SubqueryExpression
}
import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.execution.datasources.LogicalRelation
import org.apache.spark.sql.functions.current_timestamp
import org.apache.spark.sql.types.TimestampType
import org.openivm.spark.common.{
  CdfChangeBatch,
  DeltaPaths,
  DeltaTableVersion,
  MvMetadata,
  MvProjectionSource,
  RewriteLineage
}

import scala.util.Try

/** A ranked query can reuse its non-clock columns at the exact same input versions
  * or after a proven substitution of uniform parent timestamps. The existing full
  * writer still emits a fresh timestamp and the full delete/insert feed.
  */
private[commands] object StatementClockProjection {
  val Property = "_ivm_statement_clock_snapshot"

  def previousRows(spark: SparkSession, meta: MvMetadata): DataFrame = {
    val old = DeltaPaths
      .reader(spark)
      .option("ignoreMissingFiles", "false")
      .option("ignoreCorruptFiles", "false")
      .option("versionAsOf", meta.lastVersion)
      .load(meta.location)
    val id = meta.properties(MvMetadata.TargetDeltaTableIdKey)
    CdfCreateSnapshots.verifyRead(old, meta.name.table, meta.location, id, meta.lastVersion)
    old
  }

  // Only a scope containing every pinned row can retire whole files.
  // The replacement query still reads just the affected groups.
  // A later layout-only commit can leave the recorded files eligible for VACUUM.
  def coversTarget(spark: SparkSession, meta: MvMetadata, predicate: String): Boolean =
    DeltaTableVersion.requireLatest(spark, meta.location) == meta.lastVersion &&
      LockedDeltaScan
        .wholeTarget(previousRows(spark, meta), meta.lastVersion)
        .where(s"NOT coalesce(($predicate), false)")
        .isEmpty

  final case class Proof(
      column: String,
      snapshot: FullSourceSnapshot.Snapshot,
      day: Option[AppendOnlyProjection.DateSnapshot]
  ) {
    def atVersion(version: Long): String = FullSourceSnapshot.encode(version, snapshot)

    def prior(
        spark: SparkSession,
        meta: MvMetadata,
        original: DataFrame,
        batches: Seq[CdfChangeBatch] = Nil
    ): Option[DataFrame] = Try {
      if (batches.isEmpty) require(meta.properties.get(Property).exists(snapshot.encodings(meta.lastVersion).contains))
      else require(day.nonEmpty)
      val head = DeltaTableVersion.deltaLogOption(spark, meta.location).get.update()
      require(
        head.version == meta.lastVersion && meta.properties
          .get(MvMetadata.TargetDeltaTableIdKey)
          .contains(head.metadata.id)
      )
      val old                      = previousRows(spark, meta)
      def layout(frame: DataFrame) = frame.schema.fields.toSeq.map(f => f.name -> f.dataType)
      require(ClockedCdf.sameColumns(layout(old), layout(original)))
      require(old.columns.count(_.equalsIgnoreCase(column)) == 1)
      val stable = if (batches.isEmpty) old else ForwardedClock(spark, meta, this, batches, old)
      require(day.forall(_.stillToday))
      stable.withColumn(column, current_timestamp())
    }.toOption
  }

  private[commands] def clock(p: LogicalPlan): Option[Attribute] = p match {
    case alias: SubqueryAlias       => clock(alias.child)
    case sort: Sort if !sort.global => clock(sort.child).filterNot(c => sort.references.contains(c))
    // A final SELECT with a window can lift the timestamp into its child Project.
    // Follow this move only when the window does not consume that column.
    case w: Window =>
      clock(w.child).filter(c => !w.references.contains(c) && w.output.count(_.exprId == c.exprId) == 1)
    case p: Project =>
      p.projectList.collect { case a @ Alias(_: CurrentTimestamp, _) => a.toAttribute } match {
        case Seq(c) => Some(c)
        case Nil if p.projectList.forall(_.isInstanceOf[Attribute]) =>
          clock(p.child).filter(c => p.output.count(_.exprId == c.exprId) == 1)
        case _ => None
      }
    case _ => None
  }

  private def eligible(plan: LogicalPlan, day: Option[AppendOnlyProjection.DateSnapshot]): Boolean = {
    def supported(node: LogicalPlan): Boolean = node match {
      case _: Project | _: Filter | _: Join | _: SubqueryAlias | _: Union | _: LogicalRelation => true
      case view: View   => MvProjectionSource.isProjection(view)
      case g: Generate  => g.generator.isInstanceOf[Explode]
      case s: Sort      => !s.global
      case a: Aggregate => day.nonEmpty && ForwardedClock.safeAggregate(a)
      case w: Window =>
        w.windowExpressions.forall(
          _.exists(e => e.isInstanceOf[RowNumber] || (day.nonEmpty && e.isInstanceOf[DenseRank]))
        )
      case _ => false
    }
    !plan.exists(n =>
      !supported(n) || !n.expressions.forall(e =>
        e.deterministic &&
          !SubqueryExpression.hasSubquery(e) && !e.exists(FullSourceSnapshot.changesWithoutCommit)
      )
    ) &&
    plan.collect { case n => n.expressions.flatMap(_.collect { case x: CurrentTimestamp => x }).size }.sum == 1 &&
    MvDeterminism.varyingExpressions(plan).forall {
      case _: CurrentTimestamp => true
      case c: CurrentDate      => day.exists(d => c.timeZoneId.forall(_ == d.zone))
      case _                   => false
    }
  }

  def candidate(plan: LogicalPlan): Boolean =
    plan.exists(_.isInstanceOf[Window]) &&
      plan.exists(_.expressions.exists(_.exists(_.isInstanceOf[CurrentTimestamp])))

  def capture(
      spark: SparkSession,
      querySql: String,
      analyzed: LogicalPlan,
      inputs: CdfCreateSnapshots.Captured
  ): Option[Proof] = Try {
    for {
      plan <- Some(analyzed)
        .filter(candidate)
        .map(p => InlineCTE(alwaysInline = true)(p))
      column <- clock(plan)
      date =
        if (
          plan.exists(_.isInstanceOf[Aggregate]) && plan.exists(
            _.expressions.exists(_.exists(_.isInstanceOf[CurrentDate]))
          )
        )
          Some(AppendOnlyProjection.dateSnapshot(spark, plan))
        else None
      if column.dataType == TimestampType && eligible(plan, date)
      sources = inputs.sources if sources.nonEmpty && sources.forall(_.tracked)
      settings = date.fold[Seq[String]](
        FullSourceSnapshot.settingsCandidates(
          spark,
          ignoreBinaryOutputStyle = !FullSourceSnapshot.usesBinary(plan),
          plans = Seq(plan)
        )
      )(d => (d.settings +: d.earlier).map(_ + ":" + d.day))
      signature = ":" + RewriteLineage.sha256Utf8(querySql) + ":" + column.name
      versions  = sources.sortBy(_.name).map(s => FullSourceSnapshot.Source(s.name, s.dataPath, s.tableId, s.version))
    } yield Proof(
      column.name,
      FullSourceSnapshot.Snapshot(settings.head + signature, versions, settings.tail.map(_ + signature)),
      date
    )
  }.toOption.flatten
}
