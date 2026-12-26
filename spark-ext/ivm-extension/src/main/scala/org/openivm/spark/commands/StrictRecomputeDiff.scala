package org.openivm.spark.commands

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.expressions.Alias
import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.apache.spark.sql.catalyst.plans.{LeftOuter, RightOuter}
import org.apache.spark.sql.catalyst.plans.logical.{
  Aggregate,
  Filter,
  Join,
  LogicalPlan,
  Project,
  ResolvedHint,
  SubqueryAlias,
  View,
  Window
}
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.openivm.StreamingDatasetAccess

/** Decides when an INCREMENTAL STRICT window view recomputes itself and writes only the rows that differ
  * ([[RecomputeDiff]]) instead of replacing each window partition a lookup change reaches.
  *
  * The partition replacement reads the stored rows and the inputs of every partition the change reaches several
  * times. Once a change reaches most partitions of a window over a lookup, one recomputation and one comparison with
  * the stored rows read less, and the view still gets only the rows that changed.
  */
private[commands] object StrictRecomputeDiff {
  val Step     = "strict_recompute_diff"
  val GateStep = "strict_recompute_diff_gate"

  /** A change must reach at least this share of a lookup window's partitions, */
  val Share = 0.5

  /** and at least this many of them. Replacing fewer partitions reads little. */
  val MinPartitions = 1000L

  /** A window over one changed input: its partitions over the changed rows and, once those reach
    * [[MinPartitions]], over the whole input.
    */
  final case class Reach(source: String, changed: Long, partitions: Option[Long]) {
    def share: Double  = partitions.filter(_ > 0L).fold(0.0)(changed.toDouble / _)
    def fires: Boolean = changed >= MinPartitions && share >= Share
    def detail: String = {
      val counted = partitions.fold("not_counted")(_.toString)
      f"source=$source;changed_partitions=$changed;partitions=$counted;share=$share%.3f"
    }
  }

  private def quote(name: String): String = "`" + name.replace("`", "``") + "`"

  /** Windows on the nullable side of an outer join whose input reads one changed source through deterministic
    * projections and filters only, with that source's relation.
    */
  private def scoped(
      plan: LogicalPlan,
      sourceOf: LogicalPlan => Option[String],
      changed: Set[String]
  ): Seq[(Window, LogicalPlan, String)] = {
    def leaf(node: LogicalPlan): Option[(LogicalPlan, String)] = sourceOf(node) match {
      case Some(source) => if (changed(source)) Some(node -> source) else None
      case None =>
        node match {
          case p: Project if p.projectList.forall(AppendOnlyProjection.rowLocal) => leaf(p.child)
          case f: Filter if AppendOnlyProjection.rowLocal(f.condition)           => leaf(f.child)
          case a: SubqueryAlias                                                  => leaf(a.child)
          case v: View                                                           => leaf(v.child)
          case h: ResolvedHint                                                   => leaf(h.child)
          case _                                                                 => None
        }
    }
    def lookups(node: LogicalPlan): Seq[Window] = node match {
      case Join(left, right, LeftOuter, _, _)  => lookups(left) ++ right.collect { case w: Window => w }
      case Join(left, right, RightOuter, _, _) => left.collect { case w: Window => w } ++ lookups(right)
      case _                                   => node.children.flatMap(lookups)
    }
    val windows = lookups(plan).filter(_.partitionSpec.nonEmpty).flatMap { w =>
      leaf(w.child).map { case (l, s) => (w, l, s) }
    }
    windows.groupBy(_._1.canonicalized).values.map(_.head).toSeq
  }

  /** How many partitions of each such window the change reaches, and how many the whole input has when the change
    * reaches enough of them to matter.
    */
  def reach(
      spark: SparkSession,
      analyzed: LogicalPlan,
      sourceOf: LogicalPlan => Option[String],
      changed: Set[String],
      changes: String => DataFrame,
      input: String => DataFrame
  ): Seq[Reach] =
    scoped(InlineCTE(alwaysInline = true)(analyzed), sourceOf, changed).map { case (window, relation, source) =>
      def partitions(rows: DataFrame): Long = {
        val input = rows.select(relation.output.map(a => col(quote(a.name))): _*).queryExecution.analyzed
        val bound = Project(
          relation.output.zip(input.output).map { case (a, b) => Alias(b, a.name)(exprId = a.exprId) },
          input
        )
        val child = window.child.transformUp { case node if node eq relation => bound }
        val keys  = window.partitionSpec.zipWithIndex.map { case (e, i) => Alias(e, s"openivm_partition_$i")() }
        StreamingDatasetAccess.ofRows(spark, Aggregate(window.partitionSpec, keys, child)).count()
      }
      val reached = partitions(changes(source))
      Reach(source, reached, if (reached >= MinPartitions) Some(partitions(input(source))) else None)
    }
}
