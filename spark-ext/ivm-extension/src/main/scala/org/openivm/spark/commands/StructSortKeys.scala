package org.openivm.spark.commands

import org.apache.spark.sql.catalyst.expressions.{
  Ascending,
  Attribute,
  CreateNamedStruct,
  Expression,
  ExpressionSet,
  NullsFirst,
  NullsLast,
  SortOrder
}
import org.apache.spark.sql.catalyst.plans.logical.Window

import scala.util.Try

/** A window sort key that is a struct of columns, such as the `struct(*)` tiebreak INCREMENTAL STRICT asks for, orders
  * rows as its fields do: each field ascending with NULLs first, or each descending with NULLs last when the struct
  * sorts descending. The struct may stay in the window's ORDER BY, or Spark may compute it as a column of the
  * projection below the windows of its SELECT (`_w1`).
  */
private[commands] object StructSortKeys {

  /** `w`'s ordering with each struct sort key whose fields are all columns of `w`'s input read as those fields, so a
    * refresh that needs plain sort keys keeps its path for a struct as for its fields listed (#362). A field that repeats
    * the PARTITION BY or an earlier sort key, or that follows a prefix covering a unique key of the window's input, never
    * changes the order and is left out.
    */
  def fields(w: Window): Seq[SortOrder] = {
    val computed = UniqueKeys.aliases(w.child)
    val columns  = w.child.outputSet
    def leaves(e: Expression): Option[Seq[Attribute]] = e match {
      case struct: CreateNamedStruct =>
        val found = struct.valExprs.map(leaves)
        if (found.forall(_.isDefined)) Some(found.flatten.flatten) else None
      case a: Attribute if columns.contains(a) => Some(Seq(a))
      case _                                   => None
    }
    def struct(e: Expression): Option[Seq[Attribute]] = e match {
      case s: CreateNamedStruct => leaves(s)
      case a: Attribute         => computed.get(a.exprId).collect { case s: CreateNamedStruct => s }.flatMap(leaves)
      case _                    => None
    }
    lazy val keys = Try(w.child.distinctKeys).getOrElse(Set.empty[ExpressionSet]).filter(_.nonEmpty)
    var seen      = w.partitionSpec
    def covered   = keys.exists(_.forall(k => seen.exists(_.semanticEquals(k))))
    val ordering = w.orderSpec.flatMap { o =>
      struct(o.child) match {
        case Some(fields) =>
          val nulls = if (o.direction == Ascending) NullsFirst else NullsLast
          fields.flatMap { f =>
            if (covered || seen.exists(_.semanticEquals(f))) None
            else {
              seen :+= f
              Some(SortOrder(f, o.direction, nulls, Seq.empty))
            }
          }
        case None =>
          seen :+= o.child
          Seq(o)
      }
    }
    if (ordering.isEmpty) w.orderSpec else ordering
  }
}
