package org.openivm.spark.commands

import org.apache.spark.sql.{Column, DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.apache.spark.sql.catalyst.expressions.AttributeSet
import org.apache.spark.sql.catalyst.plans.logical.{
  Aggregate,
  Distinct,
  Filter,
  Join,
  LogicalPlan,
  OneRowRelation,
  Project,
  Sort,
  SubqueryAlias,
  Union,
  Window
}
import org.apache.spark.sql.functions.{col, lit, sum}
import org.apache.spark.sql.types._
import org.openivm.spark.common.{CdfChangePropagation, FloatingPointBits}

private[spark] object CdfNetChangeGrouping {
  def lossless(dataType: DataType): Boolean = dataType match {
    case BooleanType | ByteType | ShortType | IntegerType | LongType | BinaryType | DateType | TimestampType |
        TimestampNTZType =>
      true
    case _: DecimalType => true
    case other          => other == StringType
  }

  def supports(dataType: DataType): Boolean =
    dataType == DoubleType || dataType == FloatType || lossless(dataType)

  def key(field: StructField): Column = {
    val value = col("`" + field.name.replace("`", "``") + "`")
    // Spark's floating-point grouping normalizes signed zero and NaN payloads.
    // The net-zero shortcut needs the original bits, including NULLs as NULLs.
    field.dataType match {
      case DoubleType => FloatingPointBits.doubleBits(value)
      case FloatType  => FloatingPointBits.floatBits(value)
      case _          => value
    }
  }

  /** If the bag of inputs to a ranking over DISTINCT is unchanged, so is the
    * ranking. Never drop a column used by a filter, sort or partition key.
    */
  def windowColumns(spark: SparkSession, input: LogicalPlan, source: String): Map[String, Set[String]] = {
    val plan     = InlineCTE(alwaysInline = true)(input)
    val sourceOf = WindowRefreshSources.resolve(spark, Seq(source)).get
    def eligible(node: LogicalPlan): Boolean =
      if (sourceOf(node).contains(source)) true
      else
        node match {
          case _: Sort | _: Window | _: Project | _: Filter | _: SubqueryAlias | _: Distinct =>
            node.expressions.forall(e =>
              AppendOnlyProjection.rowLocal(e) && !e.exists(FullSourceSnapshot.changesWithoutCommit)
            ) &&
            eligible(node.children.head)
          case _ => false
        }
    if (plan.exists(_.isInstanceOf[Distinct]) && eligible(plan))
      readColumns(plan, sourceOf, Set(source))
    else Map.empty
  }

  /** Physical columns read by a plan, including predicates and DISTINCT keys. */
  def readColumns(
      plan: LogicalPlan,
      sourceOf: LogicalPlan => Option[String],
      selected: Set[String]
  ): Map[String, Set[String]] = {
    def read(node: LogicalPlan, required: AttributeSet): Seq[(String, String)] = sourceOf(node) match {
      case Some(source) if selected(source) => node.output.filter(required.contains).map(a => source -> a.name)
      case Some(_)                          => Seq.empty
      case None =>
        node match {
          case p: Project =>
            val refs = p.projectList.filter(c => required.contains(c.toAttribute)).flatMap(_.references)
            read(p.child, AttributeSet(refs))
          case f: Filter    => read(f.child, required ++ f.condition.references)
          case a: Aggregate => read(a.child, a.references)
          case j: Join =>
            val refs = required ++ j.condition.map(_.references).getOrElse(AttributeSet.empty)
            read(j.left, refs.intersect(j.left.outputSet)) ++ read(j.right, refs.intersect(j.right.outputSet))
          case _: OneRowRelation => Seq.empty
          case a: SubqueryAlias  => read(a.child, required)
          case d: Distinct       => read(d.child, d.child.outputSet)
          case w: Window         => read(w.child, (required ++ w.references).intersect(w.child.outputSet))
          case s: Sort           => read(s.child, required ++ s.references)
          case u: Union if !u.byName && !u.allowMissingCol =>
            u.children.flatMap(child =>
              read(
                child,
                AttributeSet(u.output.zip(child.output).collect {
                  case (parent, input) if required.contains(parent) => input
                })
              )
            )
          case _ => throw new IllegalArgumentException(s"Cannot trace required columns through ${node.nodeName}")
        }
    }
    read(plan, plan.outputSet).groupBy(_._1).map { case (source, columns) => source -> columns.map(_._2).toSet }
  }

  /** Whether two rows with the same values always contribute the same rows to `plan`: it reads no file location or
    * other storage detail and nothing random. A clock is fixed within an evaluation.
    */
  def valueDetermined(plan: LogicalPlan): Boolean =
    MvDeterminism.varyingExpressions(plan).forall(MvDeterminism.isTimeDependent) &&
      !plan
        .collectWithSubqueries { case node => node }
        .exists(_.expressions.exists(_.exists(FullSourceSnapshot.changesWithoutCommit)))

  /** Per input, the columns `plans` read from it: change images that agree on them change nothing the plans compute
    * (#544). An input some plan reads where it cannot be named is left out, and so is every input of a plan whose rows
    * depend on more than its inputs' values.
    */
  def imageColumns(spark: SparkSession, plans: Seq[LogicalPlan], sources: Seq[String]): Map[String, Seq[String]] =
    if (plans.isEmpty || !plans.forall(valueDetermined)) Map.empty
    else
      WindowRefreshSources.resolve(spark, sources).fold(Map.empty[String, Seq[String]]) { identify =>
        val derived = plans.map(plan => RetainedProjection.derive(plan, identify))
        sources.distinct.flatMap { source =>
          val read = derived.map(_.get(source))
          if (read.forall(_.nonEmpty)) Some(source -> read.flatten.flatMap(_.columns).distinct) else None
        }.toMap
      }

  def projectionUnchanged(rows: DataFrame, names: Set[String]): Boolean = {
    val fields    = rows.schema.fields.toSeq
    val projected = fields.filter(f => names(f.name))
    if (names.isEmpty || projected.size != names.size || !projected.forall(f => supports(f.dataType))) false
    else {
      val net = Iterator
        .from(0)
        .map(i => s"openivm_projection_net_$i")
        .find(n => !fields.exists(f => f.name.equalsIgnoreCase(n)))
        .get
      rows
        .groupBy(projected.map(key): _*)
        .agg(sum(col(CdfChangePropagation.SignColumn).cast("long")).as(net))
        .filter(col(net) =!= lit(0L))
        .limit(1)
        .collect()
        .isEmpty
    }
  }

}
