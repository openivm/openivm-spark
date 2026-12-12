package org.openivm.spark.commands

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions.{
  Alias,
  Attribute,
  AttributeMap,
  Cast,
  CurrentTimestamp,
  Expression,
  Literal,
  NamedExpression,
  SubqueryExpression
}
import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.apache.spark.sql.catalyst.plans.logical.{Filter, LogicalPlan, Project, SubqueryAlias, Union}
import org.apache.spark.sql.types.TimestampType

import scala.util.control.NonFatal
import org.openivm.spark.common.FullRefreshInputWitness
import org.openivm.spark.common.RewriteLineage

/** Splits a row-local UNION ALL without deriving arm identity from user data.
  * A statement timestamp is deferrable only if it reaches an output as a forwarded value.
  */
private[commands] object ClockedUnionInputs {

  val EnabledKey = "spark.openivm.refresh.fullInputWitness.enabled"

  def eligible(spark: SparkSession, plan: LogicalPlan, sources: Seq[String]): Boolean =
    WindowRefreshSources
      .resolve(spark, sources)
      .flatMap(analyze(plan, _))
      .exists(_.arms.flatMap(_.sources).toSet == sources.toSet)

  def witness(
      spark: SparkSession,
      query: String,
      capture: CdfCreateSnapshots.Captured
  ): FullRefreshInputWitness.Snapshot =
    FullRefreshInputWitness.Snapshot(
      RewriteLineage.sha256Utf8(query),
      FullSourceSnapshot.settings(spark),
      capture.sources.map { s =>
        val schema = s.readMetadata.map(FullRefreshInputWitness.schemaDigest)
        require(schema.nonEmpty, "witness source has no captured schema")
        FullRefreshInputWitness.Source(s.name, s.dataPath, s.tableId, s.version, schema)
      }
    )

  final case class Arm(payload: LogicalPlan, clocks: Set[Int], sources: Set[String])
  final case class Layout(names: Seq[String], arms: Seq[Arm])

  def analyze(plan: LogicalPlan, sourceOf: LogicalPlan => Option[String]): Option[Layout] = try {
    val inlined    = InlineCTE(alwaysInline = true)(plan)
    val names      = inlined.output.map(_.name)
    val normalized = names.map(_.toLowerCase(java.util.Locale.ROOT))
    if (normalized.distinct.size != names.size)
      return None

    def rowLocal(expression: Expression): Boolean = expression.deterministic &&
      !SubqueryExpression.hasSubquery(expression) &&
      // Spark 4 SQL functions can be redefined without changing the table or query text.
      !expression.exists(e =>
        MvDeterminism.introducesVariance(e) || FullSourceSnapshot.changesWithoutCommit(e) ||
          e.getClass.getSimpleName == "SQLFunctionExpression" || e.getClass.getSimpleName == "SQLScalarFunction"
      )

    def directClock(expression: Expression): Boolean = expression match {
      case _: CurrentTimestamp => true
      case cast: Cast if cast.dataType == TimestampType && cast.child.dataType == TimestampType =>
        directClock(cast.child)
      case _ => false
    }

    def rebind(expression: Expression, attributes: AttributeMap[Attribute]): Expression =
      expression.transform { case attribute: Attribute => attributes(attribute) }

    def through(node: LogicalPlan): Option[Seq[Arm]] = node match {
      case p: Project =>
        through(p.child).flatMap { inputs =>
          val arms = inputs.map { input =>
            val child    = input.payload
            val clocks   = input.clocks.map(i => p.child.output(i).exprId)
            val bindings = AttributeMap(p.child.output.zip(child.output))
            val expressions = p.projectList.map { original =>
              val expression = original match {
                case alias: Alias    => alias.child
                case attr: Attribute => attr
                case _               => return None
              }
              val forwarded = expression match {
                case attr: Attribute => clocks(attr.exprId)
                case _               => false
              }
              if (directClock(expression)) {
                val alias = original.asInstanceOf[Alias]
                Some(
                  alias.withNewChildren(Seq(Literal.create(null, TimestampType))).asInstanceOf[NamedExpression] -> true
                )
              } else if (forwarded) {
                Some(rebind(original, bindings).asInstanceOf[NamedExpression] -> true)
              } else if (rowLocal(expression) && !expression.references.exists(a => clocks(a.exprId))) {
                Some(rebind(original, bindings).asInstanceOf[NamedExpression] -> false)
              } else None
            }
            if (expressions.exists(_.isEmpty)) None
            else {
              val bound = expressions.flatten
              Some(
                input.copy(
                  payload = Project(bound.map(_._1), child),
                  clocks = bound.indices.filter(i => bound(i)._2).toSet
                )
              )
            }
          }
          if (arms.forall(_.isDefined)) Some(arms.flatten) else None
        }
      case f: Filter if rowLocal(f.condition) =>
        through(f.child).flatMap { arms =>
          if (arms.exists(arm => arm.clocks.exists(i => f.condition.references.contains(f.child.output(i))))) None
          else
            Some(arms.map { arm =>
              val bindings = AttributeMap(f.child.output.zip(arm.payload.output))
              arm.copy(payload = Filter(rebind(f.condition, bindings), arm.payload))
            })
        }
      case a: SubqueryAlias if sourceOf(a).isEmpty =>
        through(a.child).map(_.map(arm => arm.copy(payload = a.copy(child = arm.payload))))
      case u: Union if !u.byName && !u.allowMissingCol =>
        val inputs = u.children.map(through)
        if (inputs.forall(_.isDefined)) Some(inputs.flatten.flatten) else None
      case leaf => sourceOf(leaf).map(source => Seq(Arm(leaf, Set.empty, Set(source))))
    }

    through(inlined)
      .filter(arms => arms.size > 1 && arms.exists(_.clocks.nonEmpty))
      .filter { arms =>
        arms.forall(_.payload.output.map(_.dataType) == inlined.output.map(_.dataType))
      }
      .map(Layout(names, _))
  } catch { case NonFatal(_) => None }

}
