package org.openivm.spark.commands

import org.apache.spark.sql.{Column, DataFrame}
import org.apache.spark.sql.catalyst.expressions.AttributeSet
import org.apache.spark.sql.catalyst.plans.logical.{
  Aggregate,
  Distinct,
  Filter,
  Generate,
  Join,
  LocalRelation,
  LogicalPlan,
  OneRowRelation,
  Project,
  SubqueryAlias,
  Union,
  Window
}
import org.apache.spark.sql.functions.{col, lit, sum, udf}
import org.apache.spark.sql.types._
import org.openivm.spark.common.CdfChangePropagation

private[spark] object CdfNetChangeGrouping {
  private val doubleBits = udf((value: java.lang.Double) =>
    if (value == null) null else java.lang.Long.valueOf(java.lang.Double.doubleToRawLongBits(value))
  )
  private val floatBits = udf((value: java.lang.Float) =>
    if (value == null) null else java.lang.Integer.valueOf(java.lang.Float.floatToRawIntBits(value))
  )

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
      case DoubleType => doubleBits(value)
      case FloatType  => floatBits(value)
      case _          => value
    }
  }

  /** Physical columns the selected plan outputs and row-producing operators depend on. */
  def readColumns(
      plan: LogicalPlan,
      sourceOf: LogicalPlan => Option[String],
      selected: Set[String]
  ): Map[String, Set[String]] = readColumns(plan, sourceOf, selected, plan.outputSet)

  def readColumns(
      plan: LogicalPlan,
      sourceOf: LogicalPlan => Option[String],
      selected: Set[String],
      outputs: AttributeSet
  ): Map[String, Set[String]] = {
    def read(node: LogicalPlan, required: AttributeSet): Seq[(String, String)] = sourceOf(node) match {
      case Some(source) if selected(source) => node.output.filter(required.contains).map(a => source -> a.name)
      case Some(_)                          => Seq.empty
      case None =>
        node match {
          case p: Project =>
            val refs = p.projectList.filter(c => required.contains(c.toAttribute)).flatMap(_.references)
            read(p.child, AttributeSet(refs))
          case f: Filter => read(f.child, required ++ f.condition.references)
          case j: Join =>
            val refs = required ++ j.condition.map(_.references).getOrElse(AttributeSet.empty)
            read(j.left, refs.intersect(j.left.outputSet)) ++ read(j.right, refs.intersect(j.right.outputSet))
          case a: Aggregate =>
            val values = a.aggregateExpressions.filter(c => required.contains(c.toAttribute))
            read(a.child, AttributeSet((a.groupingExpressions ++ values).flatMap(_.references)))
          case w: Window =>
            val orderAndPartition = w.partitionSpec ++ w.orderSpec
            val values            = w.windowExpressions.filter(c => required.contains(c.toAttribute))
            val refs =
              if (values.isEmpty) AttributeSet.empty
              else AttributeSet((orderAndPartition ++ values).flatMap(_.references))
            read(w.child, (required ++ refs).intersect(w.child.outputSet))
          case g: Generate      => read(g.child, (required ++ g.generator.references).intersect(g.child.outputSet))
          case a: SubqueryAlias => read(a.child, required)
          case d: Distinct      => read(d.child, d.child.outputSet)
          case _: LocalRelation | _: OneRowRelation => Seq.empty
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
    read(plan, outputs).groupBy(_._1).map { case (source, columns) => source -> columns.map(_._2).toSet }
  }

  def projectionUnchanged(rows: DataFrame, names: Set[String]): Boolean =
    projectedChanges(rows, names).exists(_.limit(1).collect().isEmpty)

  def projectedChanges(rows: DataFrame, names: Set[String]): Option[DataFrame] = {
    val fields    = rows.schema.fields.toSeq
    val projected = fields.filter(f => names(f.name))
    if (names.isEmpty || projected.size != names.size || !projected.forall(f => supports(f.dataType))) None
    else {
      val net = Iterator
        .from(0)
        .map(i => s"openivm_projection_net_$i")
        .find(n => !fields.exists(f => f.name.equalsIgnoreCase(n)))
        .get
      Some(
        rows
          .groupBy(projected.map(key): _*)
          .agg(sum(col(CdfChangePropagation.SignColumn).cast("long")).as(net))
          .filter(col(net) =!= lit(0L))
      )
    }
  }

}
