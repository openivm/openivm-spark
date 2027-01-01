package org.openivm.spark.optimizer

import java.util.regex.Pattern

import scala.util.Try

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.plans.logical.{Filter, Generate, LogicalPlan, Project}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.types.{BooleanType, StringType}
import org.openivm.spark.common.FeatureGate

/** Reuse keys from a stream before exploding their children. Runs after column
  * pruning so a key carried across a Generate does not widen the input scan.
  */
private[spark] final class StreamKeyProjection(session: SparkSession) extends Rule[LogicalPlan] {
  override def apply(plan: LogicalPlan): LogicalPlan = {
    if (!plan.isStreaming || !FeatureGate.enabled(session)) return plan
    plan.transformUp {
      // Catalyst pushes the null test on CASE WHEN v IS NULL THEN NULL ELSE f(v)
      // down separately. Avoid executing f in the test when non-null v is enough.
      case f: Filter if f.isStreaming =>
        f.transformExpressionsDown {
          case CaseWhen(Seq((IsNull(value: CaseWhen), Literal(false, BooleanType))), Some(IsNotNull(body)))
              if normalization(value, body) =>
            IsNotNull(value)
        }
      case p @ Project(_, inner: Project) if p.isStreaming && inner.child.isInstanceOf[Generate] =>
        liftHashes(p, inner)
    }
  }

  private def normalization(value: Expression, body: Expression): Boolean =
    value.dataType == StringType && value.deterministic && !SubqueryExpression.hasSubquery(
      value
    ) && value.references.nonEmpty &&
      body.exists(_.isInstanceOf[RegExpReplace]) && body.exists(_ == value) && total(body, value)

  // A fixed regex with an existing group returns the empty string on a miss.
  // Leave dynamic patterns, backreferences in replacements, invalid groups
  // and expressions that could read another nullable value in place.
  private def total(e: Expression, input: Expression): Boolean =
    e == input || (e match {
      case literal: Literal => literal.value != null
      case c: CaseWhen      => c.elseValue.nonEmpty && c.children.forall(total(_, input))
      case _: StringTrim | _: Lower | _: Concat =>
        e.dataType == StringType && e.children.forall(total(_, input))
      case RLike(s, Literal(pattern, StringType)) =>
        validPattern(pattern, 0) && total(s, input)
      case RegExpReplace(s, Literal(pattern, StringType), Literal(rep, StringType), Literal(1, _)) =>
        rep != null && rep.toString.isEmpty && validPattern(pattern, 0) && total(s, input)
      case RegExpExtract(s, Literal(pattern, StringType), Literal(index: Int, _)) =>
        validPattern(pattern, index) && total(s, input)
      case _ => false
    })

  private def validPattern(pattern: Any, index: Int): Boolean =
    pattern != null && index >= 0 && Try(Pattern.compile(pattern.toString).matcher("").groupCount()).toOption
      .exists(_ >= index)

  private def liftHashes(p: Project, inner: Project): LogicalPlan = {
    var lower = inner.child
    val keys  = Seq.newBuilder[Attribute]
    val cols = p.projectList.map {
      case a @ Alias(hash @ XxHash64(Seq(CaseWhen(Seq((IsNull(ref: Attribute), Literal(null, _))), Some(body))), _), _)
          if normalization(ref, body) =>
        val binding = inner.projectList.collectFirst {
          case v @ Alias(value: CaseWhen, _)
              if ref.exprId == v.exprId && value.deterministic && !SubqueryExpression.hasSubquery(value) =>
            value
        }
        binding.flatMap(move(lower, _, ref, hash, expanded = false)) match {
          case Some((child, key)) =>
            lower = child
            keys += key
            a.withNewChildren(Seq(key)).asInstanceOf[NamedExpression]
          case None => a
        }
      case a => a
    }
    if (lower eq inner.child) p
    else {
      val refs = AttributeSet(cols.flatMap(_.references))
      val remaining =
        inner.projectList.filter(a => !p.references.contains(a.toAttribute) || refs.contains(a.toAttribute))
      p.copy(projectList = cols, child = inner.copy(projectList = remaining ++ keys.result(), child = lower))
    }
  }

  // Stop at the filter that already evaluates the key, even if an empty
  // array or a later filter discards every child. Never cross a join or state.
  private def move(
      node: LogicalPlan,
      value: Expression,
      ref: Attribute,
      hash: Expression,
      expanded: Boolean
  ): Option[(LogicalPlan, Attribute)] = node match {
    case g: Generate if value.references.subsetOf(g.child.outputSet) =>
      move(g.child, value, ref, hash, expanded = true).flatMap { case (base, k) =>
        // Generate prunes by ordinal. A new child column precedes the
        // generator's output and can shift those ordinals at the next level.
        val pos = base.output.indexWhere(_.exprId == k.exprId)
        if (pos < 0 || base.output.patch(pos, Nil, 1) != g.child.output) None
        else {
          val shifted = g.unrequiredChildIndex.map(i => if (i < pos) i else i + 1)
          Some(g.copy(child = base, unrequiredChildIndex = shifted) -> k)
        }
      }
    case p: Project =>
      val renamed = p.projectList.collect {
        case a @ Alias(x: GetStructField, _) if x.child.isInstanceOf[Attribute] => a.exprId -> x
      }.toMap
      val next = value.transformDown { case x: Attribute if renamed.contains(x.exprId) => renamed(x.exprId) }
      if (!next.references.subsetOf(p.child.outputSet)) None
      else
        move(p.child, next, ref, hash, expanded).map { case (base, k) =>
          p.copy(projectList = p.projectList :+ k, child = base) -> k
        }
    case f: Filter if expanded && value.references.subsetOf(f.outputSet) && guarded(f.condition, value) =>
      val v = Alias(value, "_key_input")()
      val key =
        Alias(hash.transformDown { case x: Attribute if x.exprId == ref.exprId => v.toAttribute }, "_parent_key")()
      Some(Project(f.output :+ key, Project(f.output :+ v, f)) -> key.toAttribute)
    case f: Filter if f.condition.deterministic =>
      move(f.child, value, ref, hash, expanded).map { case (base, k) => f.copy(child = base) -> k }
    case _ => None
  }

  private def guarded(condition: Expression, value: Expression): Boolean = condition match {
    case And(left, right) => guarded(left, value) || guarded(right, value)
    case IsNotNull(v)     => v.semanticEquals(value)
    case _                => false
  }
}
