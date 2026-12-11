package org.openivm.spark.commands

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.expressions.{Alias, Attribute, EqualTo, InSet, Literal}
import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.apache.spark.sql.catalyst.plans.{LeftOuter, LeftSemi}
import org.apache.spark.sql.catalyst.plans.logical.{Filter, Join, JoinHint, LogicalPlan, Project, SubqueryAlias}
import org.apache.spark.sql.functions.{array, col, collect_list, count, explode, length, lit, struct, sum, when}
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.apache.spark.sql.types.StringType
import org.apache.spark.unsafe.types.UTF8String

private[commands] object LeftJoinLookupDomain {
  private final case class Lookup(join: Join, factKey: Attribute, lookupKey: Attribute)

  /** Filter independent lookups with keys from the already scoped fact input.
    * All right matches for the scoped facts are retained, including duplicates.
    * Callers must bind stable source snapshots for both the probe and the write.
    */
  def prune(spark: SparkSession, input: LogicalPlan): Either[String, (DataFrame, Int)] = {
    val plan   = InlineCTE(alwaysInline = true)(input)
    val budget = NestedLeftJoinAffectedKeys.LookupKeyByteBudget

    def through(node: LogicalPlan, child: LogicalPlan): (LogicalPlan, List[Join]) = {
      val (fact, joins) = chain(child)
      if (joins.isEmpty) node -> Nil else fact -> joins
    }
    def chain(node: LogicalPlan): (LogicalPlan, List[Join]) = node match {
      case j: Join if j.joinType == LeftOuter =>
        val (fact, rest) = chain(j.left)
        fact -> (j :: rest)
      case p: Project                        => through(p, p.child)
      case f: Filter                         => through(f, f.child)
      case a: SubqueryAlias                  => through(a, a.child)
      case j: Join if j.joinType == LeftSemi => through(j, j.left)
      case source                            => source -> Nil
    }
    val (fact, joins) = chain(plan)
    if (joins.size < 2) return Left("join_chain")
    if (fact.exists(_.expressions.exists(expression => !expression.deterministic))) return Left("volatile_fact")

    def factKey(node: LogicalPlan, field: Attribute): Option[Attribute] =
      if (node eq fact) fact.output.find(_.exprId == field.exprId)
      else
        node match {
          case p: Project =>
            p.projectList.find(_.exprId == field.exprId).flatMap {
              case a: Attribute           => factKey(p.child, a)
              case Alias(a: Attribute, _) => factKey(p.child, a)
              case _                      => None
            }
          case f: Filter                                   => factKey(f.child, field)
          case a: SubqueryAlias                            => factKey(a.child, field)
          case j: Join if j.left.outputSet.contains(field) => factKey(j.left, field)
          case _                                           => None
        }

    val lookups = joins.flatMap { join =>
      def bind(left: Attribute, right: Attribute): Option[Lookup] =
        if (
          join.left.outputSet.contains(left) && join.right.outputSet.contains(right) &&
          left.dataType == StringType && right.dataType == StringType
        ) factKey(join.left, left).map(Lookup(join, _, right))
        else None

      join.condition.collect { case EqualTo(a: Attribute, b: Attribute) => a -> b }.flatMap { case (a, b) =>
        bind(a, b).orElse(bind(b, a)).filter(_ => join.hint == JoinHint.NONE && join.right.stats.sizeInBytes > budget)
      }
    }
    if (lookups.size < 2) return Left("lookup_keys_or_size")

    val keyColumns = lookups.zipWithIndex.map { case (lookup, n) => Alias(lookup.factKey, s"key_$n")() }
    val tags = keyColumns.zipWithIndex.map { case (key, n) =>
      struct(lit(n).as("role"), col(key.name).as("value"))
    }
    val maxWidth   = NestedLeftJoinAffectedKeys.MaxStringKeyBytes
    val entryBytes = 32
    val maxRows    = budget / entryBytes
    val keyRows = StreamingDatasetAccess
      .ofRows(spark, Project(keyColumns, fact))
      .select(explode(array(tags: _*)).as("key"))
      .select("key.*")
      .where(col("value").isNotNull)
      .withColumn("bytes", length(col("value").cast("binary")))
      // Discard the oversized payload before grouping, but keep a witness to reject the whole probe.
      .withColumn("value", when(col("bytes") <= maxWidth, col("value").cast("binary")))
      .distinct()
      .limit(maxRows + 1)
      .agg(
        count("*").as("count"),
        sum(col("bytes").cast("long") + entryBytes).as("bytes"),
        collect_list(struct(col("role"), col("value"))).as("entries")
      )
      .where(col("count") <= maxRows && (col("bytes").isNull || col("bytes") <= budget))
      .select("entries")
      .take(1)
      .headOption
      .getOrElse(return Left("key_budget"))
      .getSeq[org.apache.spark.sql.Row](0)
    if (keyRows.exists(_.isNullAt(1))) return Left("key_width")

    val domains = keyRows.groupBy(_.getInt(0))
    val predicates = lookups.zipWithIndex.map { case (lookup, n) =>
      val values: Set[Any] =
        domains.getOrElse(n, Seq.empty).map(row => UTF8String.fromBytes(row.getAs[Array[Byte]](1)): Any).toSet
      lookup.join -> (if (values.isEmpty) Literal(false) else InSet(lookup.lookupKey, values))
    }.toMap
    val pruned = plan.transformDown {
      case join: Join if predicates.contains(join) =>
        join.copy(right = Filter(predicates(join), join.right))
    }
    Right(StreamingDatasetAccess.ofRows(spark, pruned) -> lookups.size)
  }
}
