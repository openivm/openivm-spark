package org.openivm.spark.commands

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.expressions.{
  Alias,
  Attribute,
  CurrentTimestamp,
  Explode,
  RowNumber,
  SubqueryExpression
}
import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.execution.datasources.LogicalRelation
import org.apache.spark.sql.functions.current_timestamp
import org.apache.spark.sql.types.TimestampType
import org.openivm.spark.common.{DeltaTableVersion, MvMetadata, MvProjectionSource, RewriteLineage}

import scala.util.Try

/** A ranked query with a single statement clock in its final projection can reuse its
  * non-clock columns at the exact same input versions. The existing full writer
  * still emits a fresh timestamp and the full delete/insert feed.
  */
private[commands] object StatementClockProjection {
  val Property = "_ivm_statement_clock_snapshot"

  final case class Proof(column: String, snapshot: FullSourceSnapshot.Snapshot) {
    def atVersion(version: Long): String = FullSourceSnapshot.encode(version, snapshot)

    def prior(spark: SparkSession, meta: MvMetadata, original: DataFrame): Option[DataFrame] = Try {
      require(meta.properties.get(Property).contains(atVersion(meta.lastVersion)))
      val head = DeltaTableVersion.deltaLogOption(spark, meta.location).get.update()
      require(
        head.version == meta.lastVersion && meta.properties
          .get(MvMetadata.TargetDeltaTableIdKey)
          .contains(head.metadata.id)
      )
      val old = spark.read
        .format("delta")
        .option("ignoreMissingFiles", "false")
        .option("ignoreCorruptFiles", "false")
        .option("versionAsOf", meta.lastVersion)
        .load(meta.location)
      CdfCreateSnapshots.verifyRead(old, meta.name.table, meta.location, head.metadata.id, meta.lastVersion)
      def layout(frame: DataFrame) = frame.schema.fields.toSeq.map(f => f.name -> f.dataType)
      require(layout(old) == layout(original))
      require(old.columns.count(_.equalsIgnoreCase(column)) == 1)
      old.withColumn(column, current_timestamp())
    }.toOption
  }

  private def clock(p: LogicalPlan): Option[Attribute] = p match {
    case alias: SubqueryAlias       => clock(alias.child)
    case sort: Sort if !sort.global => clock(sort.child).filterNot(c => sort.references.contains(c))
    case p: Project =>
      p.projectList.collect { case a @ Alias(_: CurrentTimestamp, _) => a.toAttribute } match {
        case Seq(c) => Some(c)
        case Nil if p.projectList.forall(_.isInstanceOf[Attribute]) =>
          clock(p.child).filter(c => p.output.count(_.exprId == c.exprId) == 1)
        case _ => None
      }
    case _ => None
  }

  private def eligible(plan: LogicalPlan): Boolean = {
    def supported(node: LogicalPlan): Boolean = node match {
      case _: Project | _: Filter | _: Join | _: SubqueryAlias | _: Union | _: LogicalRelation => true
      case view: View  => MvProjectionSource.isProjection(view)
      case g: Generate => g.generator.isInstanceOf[Explode]
      case s: Sort     => !s.global
      case w: Window   => w.windowExpressions.forall(_.exists(_.isInstanceOf[RowNumber]))
      case _           => false
    }
    !plan.exists(n =>
      !supported(n) || !n.expressions.forall(e =>
        e.deterministic &&
          !SubqueryExpression.hasSubquery(e) && !e.exists(FullSourceSnapshot.changesWithoutCommit)
      )
    ) &&
    plan.collect { case n => n.expressions.flatMap(_.collect { case x: CurrentTimestamp => x }).size }.sum == 1 &&
    MvDeterminism.varyingExpressions(plan).forall(_.isInstanceOf[CurrentTimestamp])
  }

  def capture(
      spark: SparkSession,
      querySql: String,
      analyzed: LogicalPlan,
      inputs: CdfCreateSnapshots.Captured
  ): Option[Proof] = Try {
    for {
      plan <- Some(analyzed)
        .filter(p =>
          p.exists(_.isInstanceOf[Window]) && p.exists(_.expressions.exists(_.exists(_.isInstanceOf[CurrentTimestamp])))
        )
        .map(p => InlineCTE(alwaysInline = true)(p))
      column <- clock(plan)
      if column.dataType == TimestampType && eligible(plan)
      sources  = inputs.sources if sources.nonEmpty && sources.forall(_.tracked)
      settings = FullSourceSnapshot.settings(spark, ignoreBinaryOutputStyle = !FullSourceSnapshot.usesBinary(plan))
      versions = sources.sortBy(_.name).map(s => FullSourceSnapshot.Source(s.name, s.dataPath, s.tableId, s.version))
    } yield Proof(
      column.name,
      FullSourceSnapshot.Snapshot(settings + ":" + RewriteLineage.sha256Utf8(querySql) + ":" + column.name, versions)
    )
  }.toOption.flatten
}
