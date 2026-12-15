package org.openivm.spark.commands

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, LogicalPlan, Project, SubqueryAlias, Window}
import org.apache.spark.sql.expressions.{Window => Ordered}
import org.apache.spark.sql.functions.{col, lit, row_number}
import org.apache.spark.sql.types.{DateType, IntegerType, LongType, StringType}
import org.openivm.spark.common.DeltaCommitClassifier

/** A projected global ROW_NUMBER can shift following rows, even when the
  * groups that produced those rows are unchanged. Recompute just the changed
  * groups, then number them together with the retained suffix in key order.
  */
private[commands] final case class OrdinalSuffix(key: String, rank: String, unnumbered: LogicalPlan) {
  import DistinctPresence.quote

  def write(input: ClockedCdf.Inputs, keys: DataFrame, rows: DataFrame): Unit = {
    val sort = col(quote(key))
    require(keys.columns.toList == List(key))
    keys.persist()
    try {
      // Both update images contribute. The earliest key includes all ties
      // and the NULL bucket precedes any non-null key.
      keys.orderBy(sort.asc_nulls_first).take(1).headOption.foreach { first =>
        val old      = StatementClockProjection.previousRows(input.spark, input.meta)
        val before   = if (first.isNullAt(0)) lit(false) else sort.isNull || sort < lit(first.get(0))
        val offset   = if (first.isNullAt(0)) 0L else old.where(before).count()
        val retained = UnionRepairKeys.restrict(old.where(!before), keys, exclude = true)
        val changed  = UnionRepairKeys.restrict(rows, keys)
        val numbered = retained
          .unionByName(changed)
          .withColumn(rank, (row_number().over(Ordered.orderBy(sort.asc_nulls_first)) + lit(offset)).cast(IntegerType))
        numbered.write
          .format("delta")
          .mode("overwrite")
          .option("replaceWhere", s"${quote(rank)} > $offset")
          .option("userMetadata", DeltaCommitClassifier.WindowCdfCommit)
          .save(input.meta.location)
      }
    } finally keys.unpersist()
  }
}

private[commands] object OrdinalSuffix {
  // Above the window the rank must only be copied, never used to select
  // rows or calculate another column. The ordering key must survive too.
  def analyze(root: LogicalPlan): Option[OrdinalSuffix] = scala.util.Try {
    val win = root.collect { case w: Window => w } match {
      case Seq(w) => w
      case _      => return None
    }
    require(win.partitionSpec.isEmpty && win.child.exists(_.isInstanceOf[Aggregate]))
    val key = win.orderSpec match {
      case Seq(SortOrder(a: Attribute, Ascending, NullsFirst, _)) => a
      case _                                                      => return None
    }
    require(
      key.dataType == StringType || key.dataType == IntegerType || key.dataType == LongType || key.dataType == DateType
    )
    val rank = win.windowExpressions match {
      case Seq(a @ Alias(WindowExpression(_: RowNumber, _), _)) => a.toAttribute
      case _                                                    => return None
    }
    def exposed(p: LogicalPlan): (Attribute, AttributeSet) = p match {
      case w if w eq win    => key -> AttributeSet(Seq(rank))
      case a: SubqueryAlias => exposed(a.child)
      case p: Project =>
        val (k, r) = exposed(p.child)
        def direct(e: Expression, a: Attribute): Boolean = e match {
          case x: Attribute => x.exprId == a.exprId
          case x: Alias     => direct(x.child, a)
          case c: Cast      => c.dataType == a.dataType && direct(c.child, a)
          case _            => false
        }
        val outputs = p.projectList.filter(_.references.intersect(r).nonEmpty)
        require(outputs.nonEmpty && outputs.forall(e => r.exists(direct(e, _))))
        p.projectList.find(direct(_, k)).get.toAttribute -> AttributeSet(outputs.map(_.toAttribute))
      case _ => throw new IllegalArgumentException("rank is consumed")
    }
    val (visibleKey, visibleRank) = exposed(root)
    require(root.output.count(visibleRank.contains) == 1)
    require(root.output.map(_.name.toLowerCase(java.util.Locale.ROOT)).distinct.size == root.output.size)
    // Retain the output schema and Catalyst attribute identities for key tracing.
    // The placeholder is replaced by the suffix rank before anything is written.
    val unnumbered = root.transformDown {
      case w if w eq win => Project(win.child.output :+ Alias(Literal(0), rank.name)(exprId = rank.exprId), win.child)
    }
    require(!unnumbered.exists(_.isInstanceOf[Window]))
    OrdinalSuffix(visibleKey.name, visibleRank.head.name, unnumbered)
  }.toOption
}
