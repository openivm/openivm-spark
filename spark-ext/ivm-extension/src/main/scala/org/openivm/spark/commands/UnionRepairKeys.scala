package org.openivm.spark.commands

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.expressions.{
  Alias,
  And,
  Attribute,
  AttributeMap,
  EqualNullSafe,
  EqualTo,
  Expression,
  PredicateHelper
}
import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.apache.spark.sql.catalyst.plans.{Inner, LeftOuter, LeftSemi}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.execution.datasources.LogicalRelation
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import scala.util.control.NonFatal

/** Derive repair keys for UNION ALL queries with window groups or lookup joins.
  * A key must reach every changing occurrence through projections, window
  * partitions, grouping keys or join equalities. Changes on the nullable side
  * can only affect matching preserved keys. Include both images of key moves.
  */
private[commands] object UnionRepairKeys extends PredicateHelper {
  def repair(
      spark: SparkSession,
      physical: String,
      sources: Seq[String],
      changed: Set[String],
      facts: => Seq[BoundedLeftJoinFact]
  ): Either[String, (DataFrame, DataFrame)] = try {
    val root = InlineCTE(alwaysInline = true)(spark.sql(physical).queryExecution.analyzed)
    if (
      !root.exists(_.isInstanceOf[Union]) ||
      root.exists(
        _.expressions
          .exists(e => !AppendOnlyProjection.rowLocal(e) || e.exists(FullSourceSnapshot.changesWithoutCommit))
      )
    )
      return Left("query_shape")
    val sourceOf = WindowRefreshSources.resolve(spark, sources).get
    def strip(e: Expression): Expression = e match {
      case a: Alias => a.child
      case _        => e
    }
    def through(key: Expression, from: Seq[Attribute], to: Seq[Expression]): Expression = {
      val mapping = AttributeMap(from.zip(to.map(strip)))
      key.transformUp { case a: Attribute => mapping(a) }
    }
    def lookupKey(key: Expression, join: Join): Expression = {
      val terms = join.condition.toSeq.flatMap(splitConjunctivePredicates)
      val map = terms
        .flatMap {
          case EqualTo(a, b)       => Seq(a -> b, b -> a)
          case EqualNullSafe(a, b) => Seq(a -> b, b -> a)
          case _                   => Nil
        }
        .collect {
          case (a: Attribute, b)
              if a.dataType == b.dataType && CdfNetChangeGrouping.lossless(a.dataType) &&
                b.references.subsetOf(join.right.outputSet) =>
            a -> b
        }
      val bindings = AttributeMap(map)
      key.transformUp { case a: Attribute => bindings(a) }
    }
    def trace(node: LogicalPlan, key: Expression): Seq[(String, Expression, Seq[Attribute])] = {
      require(key.references.subsetOf(node.outputSet))
      node match {
        case leaf: LogicalRelation =>
          val name = sourceOf(leaf).get
          if (changed(name)) Seq((name, key, leaf.output)) else Nil
        case a: SubqueryAlias => trace(a.child, key)
        case p: Project       => trace(p.child, through(key, p.output, p.projectList))
        case f: Filter        => trace(f.child, key)
        case d: Distinct      => trace(d.child, key)
        case u: Union if !u.byName && !u.allowMissingCol =>
          u.children.flatMap(c => trace(c, through(key, u.output, c.output)))
        case a: Aggregate if a.groupingExpressions.nonEmpty =>
          val childKey = through(key, a.output, a.aggregateExpressions)
          require(
            !childKey.exists(_.isInstanceOf[org.apache.spark.sql.catalyst.expressions.aggregate.AggregateExpression])
          )
          require(
            childKey.references.forall(ref =>
              a.groupingExpressions.exists(_.semanticEquals(ref)) &&
                CdfNetChangeGrouping.lossless(ref.dataType)
            )
          )
          trace(a.child, childKey)
        case w: Window =>
          require(
            key.references.forall(ref =>
              w.partitionSpec.exists(_.semanticEquals(ref)) &&
                CdfNetChangeGrouping.lossless(ref.dataType)
            )
          )
          trace(w.child, key)
        case j: Join if j.joinType == Inner || j.joinType == LeftOuter =>
          val left = trace(j.left, key)
          if (j.right.exists(n => sourceOf(n).exists(changed)))
            left ++ trace(j.right, lookupKey(key, j))
          else left
        case _ => throw new IllegalArgumentException(node.nodeName)
      }
    }
    val (input, candidates) = root match {
      case a: Aggregate if a.groupingExpressions.nonEmpty && root.exists(_.isInstanceOf[Window]) =>
        a.child -> a.aggregateExpressions.filter(e => a.groupingExpressions.exists(_.semanticEquals(strip(e))))
      case p: Project if root.exists(_.isInstanceOf[Join]) && !root.exists(_.isInstanceOf[Window]) =>
        p.child -> p.projectList.filter(e => strip(e).isInstanceOf[Attribute])
      case _ => return Left("query_shape")
    }
    val proofs = candidates.filter(e => CdfNetChangeGrouping.lossless(e.dataType)).flatMap { output =>
      scala.util.Try {
        val arms = trace(input, strip(output))
        require(arms.map(_._1).toSet == changed)
        output.toAttribute -> arms
      }.toOption
    }
    if (!proofs.exists(_._2.exists(_._2.references.nonEmpty))) return Left("no_common_key")
    val direct = facts.map(f => f.name -> f).toMap
    if (direct.keySet != sources.toSet) return Left("indirect_source")
    val current = direct.values.foldLeft(root)((query, fact) => fact.bind(query, sourceOf))
    if (current.exists(n => sourceOf(n).nonEmpty)) return Left("unbound_source")

    // Each trace visits the changed leaves in the same order. Keep all the
    // columns proved on every branch, then deduplicate equivalent CDF scans.
    val scans = proofs.head._2.indices.map { index =>
      val (source, _, attrs) = proofs.head._2(index)
      val delta              = direct(source).changes.get.queryExecution.analyzed
      val columns            = attrs.map(a => delta.output.find(d => d.name == a.name && d.dataType == a.dataType).get)
      val keys = proofs.map { case (output, arms) =>
        val (other, key, inputs) = arms(index)
        require(source == other && inputs == attrs)
        Alias(through(key, attrs, columns), output.name)()
      }
      Project(keys, delta)
    }
    val unique = scans.groupBy(_.canonicalized).values.map(_.head).toSeq
    val keys   = Distinct(Union(unique))
    val conditions = proofs.map(_._1).zip(keys.output).map { case (out, key) =>
      EqualNullSafe(out, key): Expression
    }
    val replacement = Join(current, keys, LeftSemi, Some(conditions.reduce(And(_, _))), JoinHint.NONE)
    Right(StreamingDatasetAccess.ofRows(spark, keys) -> StreamingDatasetAccess.ofRows(spark, replacement))
  } catch { case NonFatal(e) => Left("proof_failed:" + e.getClass.getSimpleName) }
}
