package org.openivm.spark.commands

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions.{Alias, And, Expression, Literal, PredicateHelper}
import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.apache.spark.sql.catalyst.plans.{Cross, Inner, LeftAnti, LeftOuter, LeftSemi}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.delta.Snapshot
import org.apache.spark.sql.execution.datasources.LogicalRelation
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.openivm.spark.common.{DeltaPaths, DeltaTableVersion, MvMetadata}
import scala.util.control.NonFatal

/** A filtered UNION can remain empty even when lookup tables on its right change.
  * Prove emptiness from the preserved inputs alone, without planning the window,
  * expanding the lookup joins, or comparing two empty output bags.
  */
private[commands] object EmptyWindowInputs extends PredicateHelper with org.apache.spark.internal.Logging {
  // A positive record count can rule out this fast path without a Spark job.
  // Never infer emptiness from statistics. They can be absent or incomplete.
  def mayBeEmpty(target: Snapshot): Boolean =
    try !target.checksumOpt.flatMap(_.allFiles).exists(_.exists(_.numLogicalRecords.exists(_ > 0L)))
    catch { case NonFatal(_) => true }

  def unchanged(
      spark: SparkSession,
      meta: MvMetadata,
      analyzed: => LogicalPlan,
      fact: String => BoundedLeftJoinFact
  ): Boolean = try {
    val target = DeltaTableVersion.deltaLogOption(spark, meta.location).get.update()
    if (
      target.version != meta.lastVersion ||
      !meta.properties.get(MvMetadata.TargetDeltaTableIdKey).contains(target.metadata.id)
    ) return false
    // Delta can commit a real Parquet file for a zero-row CTAS.
    if (target.numOfFiles > 0L) {
      if (target.sizeInBytes > spark.sessionState.conf.filesOpenCostInBytes || !mayBeEmpty(target)) return false
      val old = DeltaPaths
        .reader(spark)
        .option("ignoreMissingFiles", "false")
        .option("ignoreCorruptFiles", "false")
        .option("versionAsOf", meta.lastVersion)
        .load(meta.location)
      CdfCreateSnapshots.verifyRead(old, meta.name.table, meta.location, target.metadata.id, meta.lastVersion)
      if (!old.isEmpty) return false
    }
    val plan = InlineCTE(alwaysInline = true)(analyzed)
    if (
      !plan.exists(_.isInstanceOf[Union]) || !plan.exists(_.isInstanceOf[Window]) ||
      plan.exists(n => !n.expressions.forall(AppendOnlyProjection.rowLocal))
    ) return false

    val sourceOf = WindowRefreshSources.resolve(spark, meta.sourceTables).get
    val pinned   = scala.collection.mutable.Map.empty[String, BoundedLeftJoinFact]
    // Dropping predicates can only enlarge the witness set. Never push a filter
    // through a window, grouping, union or arbitrary expression.
    def witnesses(node: LogicalPlan, filters: Seq[Expression] = Nil): Seq[LogicalPlan] = node match {
      case f: Filter        => witnesses(f.child, filters ++ splitConjunctivePredicates(f.condition))
      case s: SubqueryAlias => witnesses(s.child, filters)
      case Join(left, _, LeftOuter | LeftSemi | LeftAnti | Inner | Cross, _, _) =>
        witnesses(left, filters.filter(_.references.subsetOf(left.outputSet)))
      case u: Union                                       => u.children.flatMap(child => witnesses(child))
      case _: Project | _: Window | _: Distinct           => witnesses(node.children.head)
      case a: Aggregate if a.groupingExpressions.nonEmpty => witnesses(a.child)
      case leaf: LogicalRelation if filters.nonEmpty =>
        val name  = sourceOf(leaf).get
        val input = pinned.getOrElseUpdate(name, fact(name)).bind(leaf, sourceOf)
        Seq(Project(Seq(Alias(Literal(1), "present")()), Filter(filters.reduceLeft(And), input)))
      case _ => throw new IllegalArgumentException("Unproven window input")
    }
    val probes = witnesses(plan)
    probes.nonEmpty && StreamingDatasetAccess.ofRows(spark, Union(probes)).isEmpty
  } catch {
    case NonFatal(e) =>
      logDebug("Cannot prove empty window inputs, keeping the compiled refresh", e)
      false
  }
}
