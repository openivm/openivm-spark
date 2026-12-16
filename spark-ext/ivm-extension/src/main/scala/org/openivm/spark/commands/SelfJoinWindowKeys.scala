package org.openivm.spark.commands

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.apache.spark.sql.catalyst.plans.{Inner, LeftOuter}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.apache.spark.sql.{functions => F}
import scala.util.Try

/** A chain of ranks and self joins can alternate between two identities.
  * Each window or equality join must use the exposed owner or the same
  * intermediate key. Include changed owners AND every owner of a shared
  * intermediate key across both versions. All remaining owners are isolated:
  * no join or window touches another owner's rows, and their inputs are intact.
  */
private[commands] object SelfJoinWindowKeys extends PredicateHelper {
  import UnionRepairKeys.Slice
  private final case class Term(source: Int, expression: Expression)
  private type Fields = AttributeMap[Term]

  // Never identify expressions combining columns of different join rows.
  private def term(e: Expression, fields: Fields): Option[Term] = {
    val refs = e.references.toSeq
    if (refs.isEmpty || !refs.forall(fields.contains)) None
    else {
      val origin = fields(refs.head).source
      if (!refs.forall(a => fields(a).source == origin)) None
      else
        Some {
          Term(origin, e.transformUp { case a: Attribute => fields(a).expression })
        }
    }
  }

  def plan(
      spark: SparkSession,
      analyzed: LogicalPlan,
      name: String,
      current: DataFrame,
      delta: => DataFrame
  ): Option[Slice] = Try {
    val root = InlineCTE(alwaysInline = true)(analyzed)
    require(
      root.exists(_.isInstanceOf[Join]) && !root.exists(
        _.expressions.exists(e =>
          !AppendOnlyProjection.rowLocal(e) || e.exists(FullSourceSnapshot.changesWithoutCommit)
        )
      )
    )
    val sourceOf             = WindowRefreshSources.resolve(spark, Seq(name)).get
    def rows(p: LogicalPlan) = StreamingDatasetAccess.ofRows(spark, p)
    val input                = current.queryExecution.analyzed
    val links                = scala.collection.mutable.ArrayBuffer.empty[Seq[Expression]]
    var occurrences          = 0
    var ranked               = false
    def read(n: LogicalPlan): Fields = n match {
      case leaf if sourceOf(leaf).contains(name) =>
        require(input.output.map(a => a.name -> a.dataType) == leaf.output.map(a => a.name -> a.dataType))
        occurrences += 1
        AttributeMap(leaf.output.zip(input.output).map { case (a, b) => a -> Term(occurrences, b) })
      case a: SubqueryAlias => read(a.child)
      case f: Filter        => read(f.child)
      case p: Project =>
        val fields = read(p.child)
        AttributeMap(p.output.zip(p.projectList).flatMap { case (out, col) =>
          val expression = col match { case a: Alias => a.child; case _ => col }
          term(expression, fields).map(out -> _)
        })
      case w: Window =>
        val fields = read(w.child)
        ranked = true
        links += w.partitionSpec.flatMap(e => term(e, fields).map(_.expression))
        fields
      case j: Join if j.joinType == Inner || j.joinType == LeftOuter =>
        val l = read(j.left)
        val r = read(j.right)
        val matches = splitConjunctivePredicates(j.condition.get).flatMap {
          case EqualTo(a, b)       => Seq(a -> b, b -> a)
          case EqualNullSafe(a, b) => Seq(a -> b, b -> a)
          case _                   => Nil
        }
        links += matches.flatMap { case (a, b) =>
          for {
            x <- term(a, l)
            y <- term(b, r) if x.expression.semanticEquals(y.expression)
          } yield x.expression
        }
        if (j.joinType == Inner) AttributeMap(l.toSeq ++ r.toSeq) else l
      case _ => throw new IllegalArgumentException(n.nodeName)
    }
    val fields = read(root)
    require(occurrences > 1 && ranked)
    val (output, owner, via) = root.output.iterator
      .flatMap { out =>
        fields.get(out).filter(t => CdfNetChangeGrouping.lossless(t.expression.dataType)).flatMap { t =>
          val rest = links.filterNot(_.exists(_.semanticEquals(t.expression)))
          rest.headOption
            .flatMap(
              _.find(x =>
                CdfNetChangeGrouping.lossless(x.dataType) &&
                  rest.forall(_.exists(_.semanticEquals(x)))
              )
            )
            .map(key => (out, t.expression, key))
        }
      }
      .next()
    def bind(e: Expression, attributes: Seq[Attribute]): Expression = {
      val map = AttributeMap(input.output.map { a =>
        a -> attributes.find(x => x.name == a.name && x.dataType == a.dataType).get
      })
      e.transformUp { case a: Attribute => map(a) }
    }
    def pair(p: LogicalPlan, changed: Boolean) = rows(
      Project(
        Seq(
          Alias(bind(owner, p.output), "k")(),
          Alias(bind(via, p.output), "d")(),
          Alias(Literal(changed), "touched")()
        ),
        p
      )
    )
    val candidates = pair(input, false).union(pair(delta.queryExecution.analyzed, true))
    val byKey      = org.apache.spark.sql.expressions.Window.partitionBy("d")
    // Wrapping the key in a struct keeps NULL in MIN and MAX.
    val k = F.struct(F.col("k"))
    val keys = candidates
      .withColumn("lo", F.min(k).over(byKey))
      .withColumn("hi", F.max(k).over(byKey))
      .where(F.col("touched") || !F.col("lo").eqNullSafe(F.col("hi")))
      .select(F.col("k").as(output.name))
      .distinct()
    def restrict(sql: String): DataFrame = {
      val predicate = keys.where(sql).queryExecution.analyzed.asInstanceOf[Filter]
      def applyTo(n: LogicalPlan): LogicalPlan = if (sourceOf(n).contains(name)) {
        val value = bind(owner, n.output)
        Filter(
          predicate.condition.transformUp {
            case a: Attribute if a.exprId == predicate.child.output.head.exprId => value
          },
          n
        )
      } else n.mapChildren(applyTo)
      rows(applyTo(root))
    }
    Slice(keys, rows(root), restrict)
  }.toOption
}
