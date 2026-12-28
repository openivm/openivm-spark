package org.openivm.spark.commands

import java.time.Instant
import java.util.Locale

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.expressions.{Alias, Attribute, InSubquery, NamedExpression, Not}
import org.apache.spark.sql.catalyst.plans.logical.{Filter, LogicalPlan, Project}
import org.apache.spark.sql.functions.{col, lit}
import org.openivm.spark.common.RefreshTypeCode

private[commands] object NullableTupleAnti {
  import ClockedCdf.{Inputs, Plan, Update}
  import DistinctPresence.quote

  private def column(e: NamedExpression): Option[Attribute] = e match {
    case a: Attribute           => Some(a)
    case Alias(a: Attribute, _) => Some(a)
    case _                      => None
  }

  def plan(spark: SparkSession, query: LogicalPlan, sources: Seq[String]): Option[Plan] = query match {
    case Project(output, Filter(Not(InSubquery(values, sub)), left))
        if sources.size == 2 && values.size > 1 && sub.children.isEmpty && sub.joinCond.isEmpty =>
      sub.plan match {
        case Project(items, right) if items.size == values.size =>
          val compared = values.collect { case a: Attribute => a }
          val lookup   = items.flatMap(column)
          val returned = output.flatMap(column)
          val names    = output.map(_.name.toLowerCase(Locale.ROOT))
          val owners = returned.zip(output).collect {
            case (a, out) if compared.exists(_.semanticEquals(a)) => a.name -> out.name
          }
          def bound(a: Attribute, from: LogicalPlan): Boolean =
            from.output.exists(_.semanticEquals(a)) && from.output.count(_.name.equalsIgnoreCase(a.name)) == 1
          if (
            compared.size != values.size || lookup.size != items.size || returned.size != output.size ||
            !returned.forall(bound(_, left)) || !output.forall(e => CdfNetChangeGrouping.supports(e.dataType)) ||
            names.distinct != names || names.exists(_.startsWith("openivm_")) || owners.isEmpty ||
            !compared.zip(lookup).forall { case (a, b) =>
              bound(a, left) && bound(b, right) && a.dataType == b.dataType && CdfNetChangeGrouping.lossless(a.dataType)
            } || !(compared ++ lookup).exists(_.nullable)
          ) None
          else
            for {
              sourceOf <- WindowRefreshSources.resolve(spark, sources)
              a        <- sourceOf(left)
              b        <- sourceOf(right) if a != b
            } yield Repair(
              query,
              a,
              b,
              left,
              right,
              compared.map(_.name).zip(lookup.map(_.name)),
              returned.map(_.name).zip(output.map(_.name)),
              owners
            )
        case _ => None
      }
    case _ => None
  }

  private final case class Repair(
      frozen: LogicalPlan,
      outer: String,
      inner: String,
      left: LogicalPlan,
      right: LogicalPlan,
      pairs: Seq[(String, String)],
      output: Seq[(String, String)],
      owners: Seq[(String, String)]
  ) extends Plan {
    val reason                                         = "nullable_tuple_anti_cdf"
    val refreshType                                    = RefreshTypeCode.SimpleProjection
    val refreshTypeName                                = "SIMPLE_PROJECTION"
    override val byteExactOrder                        = true
    override def unchanged(previous: Instant): Boolean = true

    // A right tuple blocks a left tuple unless at least one coordinate is known to differ.
    private def joined(a: DataFrame, b: DataFrame, kind: String): DataFrame = {
      val overlaps = pairs
        .map { case (x, y) =>
          val lhs = col(s"lhs.${quote(x)}")
          val rhs = col(s"rhs.${quote(y)}")
          lhs.isNull || rhs.isNull || lhs === rhs
        }
        .reduce(_ && _)
      a.alias("lhs").join(b.alias("rhs"), overlaps, kind)
    }

    def changes(input: Inputs): Option[Update] = {
      val a                                = input.pinned.initialRows(input.spark, left)
      val b                                = input.pinned.initialRows(input.spark, right)
      val fields                           = owners.map(_._1).distinct
      def keys(rows: DataFrame): DataFrame = rows.select(fields.map(k => col(quote(k)).as(k)): _*)
      val touched = input.batches.map { batch =>
        val feed = input.read(batch)
        if (batch.baseTable == outer) keys(feed)
        else {
          require(batch.baseTable == inner)
          keys(joined(a, feed, "left_semi"))
        }
      }
      Some(
        Update(
          reason,
          () => {
            if (touched.nonEmpty) {
              val affected = touched.reduce(_ unionByName _).distinct()
              val scoped   = UnionRepairKeys.restrict(a, affected)
              val fresh = joined(scoped, b, "left_anti").select(output.map { case (k, name) =>
                col(quote(k)).as(name)
              }: _*)
              val targetKeys = affected.select(owners.map { case (k, name) => col(quote(k)).as(name) }: _*)
              val stored     = StatementClockProjection.previousRows(input.spark, input.meta)
              val prior      = UnionRepairKeys.restrict(stored, targetKeys)
              WindowRankOne.withStagedChanges(fresh) { rows =>
                val sign = DistinctPresence.SignColumn
                val net = NetProjection
                  .consolidated(
                    rows.withColumn(sign, lit(1L)).unionByName(prior.withColumn(sign, lit(-1L)))
                  )
                  .persist()
                try {
                  if (!net.isEmpty) {
                    val names   = owners.map(_._2)
                    val changed = net.select(names.map(n => col(quote(n))): _*).distinct()
                    val predicate = input.keyPredicate(changed).getOrElse {
                      // Keep driver metadata bounded even for wide or non-literal owner keys.
                      val bucket = s"pmod(xxhash64(${names.map(quote).mkString(",")}), 256)"
                      val values = changed.selectExpr(bucket).distinct().collect().map(_.getLong(0))
                      s"$bucket IN (${values.mkString(",")})"
                    }
                    val kept = UnionRepairKeys.restrict(stored.where(predicate), changed, exclude = true)
                    val next = kept.unionByName(UnionRepairKeys.restrict(rows, changed))
                    CompactCdfWrite.publishWindowImages(
                      next,
                      NetProjection.images(net),
                      input.meta,
                      input.meta.lastVersion,
                      predicate
                    )
                  }
                } finally net.unpersist()
              }
            }
          }
        )
      )
    }
  }
}
