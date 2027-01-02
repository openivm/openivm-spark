package org.openivm.spark.commands

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.expressions.{Alias, SubqueryExpression}
import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.catalyst.plans.logical.{
  Aggregate,
  Filter,
  Join,
  LogicalPlan,
  Project,
  SubqueryAlias,
  Window
}
import org.apache.spark.sql.openivm.StreamingDatasetAccess

private[commands] object OwnedInnerAggregate {
  final class Split private[OwnedInnerAggregate] (
      val innerSql: String,
      val source: CdfCreateSnapshots.Source,
      val inner: Aggregate,
      original: LogicalPlan,
      unbound: LogicalPlan,
      sources: Seq[String],
      sql: String,
      start: Int,
      end: Int,
      includesSelect: Boolean,
      occurrences: Vector[Aggregate]
  ) {
    def childProperties: Map[String, String] = {
      val required = inner.output.filterNot(_.nullable).map(_.name).toArray
      if (required.isEmpty) Map.empty
      else Map(MvColumnContract.Property -> new ObjectMapper().writeValueAsString(required))
    }

    def outerSql(child: TableIdentifier): String = {
      val columns    = inner.output.map(a => "`" + a.name.replace("`", "``") + "`").mkString(", ")
      val projection = s"$columns FROM ${MvCommandHelper.sqlIdent(child)}"
      sql.substring(0, start) + (if (includesSelect) "SELECT " else "") + projection + sql.substring(end)
    }

    def admitsOuter(spark: SparkSession, child: TableIdentifier): Boolean = {
      val preview = unbound.transformDown {
        case aggregate: Aggregate if occurrences.exists { candidate =>
              candidate.origin.startIndex == aggregate.origin.startIndex &&
              candidate.origin.stopIndex == aggregate.origin.stopIndex
            } =>
          val input = OwnedInnerInput(child, aggregate.output.map(_.newInstance()))
          Project(
            input.output.zip(aggregate.output).map { case (column, expected) =>
              Alias(column, expected.name)(
                exprId = expected.exprId,
                qualifier = expected.qualifier,
                explicitMetadata = Some(expected.metadata)
              )
            },
            input
          )
      }
      ClockedCdf
        .prepare(
          spark,
          outerSql(child),
          preview,
          sources.filterNot(_ == source.name) :+ MvCommandHelper.metaName(child),
          sourceLocal = true
        )
        .nonEmpty
    }

    def bind(spark: SparkSession, rows: DataFrame): DataFrame = {
      val stored =
        rows.select(inner.output.map(a => col("`" + a.name.replace("`", "``") + "`")): _*).queryExecution.analyzed
      require(
        stored.output.map(a => (a.name, a.dataType, a.nullable)) ==
          inner.output.map(a => (a.name, a.dataType, a.nullable)),
        "Owned inner aggregate schema differs from its definition"
      )
      val replaced = original.transformDown {
        case aggregate: Aggregate if occurrences.exists(_ eq aggregate) =>
          val aligned = stored.output.zip(aggregate.output).map { case (column, expected) =>
            Alias(column, expected.name)(
              exprId = expected.exprId,
              qualifier = expected.qualifier,
              explicitMetadata = Some(expected.metadata)
            )
          }
          Project(aligned, stored)
      }
      require(replaced.output == original.output, "Owned inner aggregate changed the public output")
      StreamingDatasetAccess.ofRows(spark, replaced)
    }
  }

  def analyze(
      spark: SparkSession,
      sql: String,
      analyzed: LogicalPlan,
      cut: CdfCreateSnapshots.Captured
  ): Option[Split] = {
    if (
      !analyzed.resolved || !cut.sources.forall(_.tracked) || EvaluationClock.dependsOn(analyzed) ||
      analyzed.exists(p => p.expressions.exists(e => !e.deterministic || SubqueryExpression.hasSubquery(e)))
    ) return None

    val sources = new java.util.IdentityHashMap[LogicalPlan, CdfCreateSnapshots.Source]
    val unbound = InlineCTE(alwaysInline = true)(analyzed)
    val original = cut.bind(
      spark,
      unbound,
      (node, source) => {
        sources.put(node, source)
        ()
      }
    )
    def direct(node: LogicalPlan): Option[CdfCreateSnapshots.Source] =
      Option(sources.get(node)).orElse {
        node match {
          case alias: SubqueryAlias => direct(alias.child)
          case project: Project     => direct(project.child)
          case filter: Filter       => direct(filter.child)
          case _                    => None
        }
      }
    def nested(node: LogicalPlan, belowConsumer: Boolean): Vector[(Aggregate, CdfCreateSnapshots.Source)] = {
      val here = node match {
        case aggregate: Aggregate if belowConsumer && aggregate.groupingExpressions.nonEmpty =>
          direct(aggregate.child).map(aggregate -> _).toVector
        case _ => Vector.empty
      }
      val consumer = belowConsumer || node.isInstanceOf[Aggregate] || node.isInstanceOf[Join] ||
        node.isInstanceOf[Window]
      here ++ node.children.toVector.flatMap(nested(_, consumer))
    }
    val candidates = nested(original, belowConsumer = false)
    if (candidates.isEmpty) return None
    val (inner, source) = candidates.head
    if (!candidates.forall { case (other, input) => input == source && other.sameResult(inner) }) return None
    if (
      !candidates.forall { case (other, _) =>
        other.origin.startIndex == inner.origin.startIndex && other.origin.stopIndex == inner.origin.stopIndex
      }
    ) return None
    val names = inner.output.map(a =>
      if (spark.sessionState.conf.caseSensitiveAnalysis) a.name else a.name.toLowerCase(java.util.Locale.ROOT)
    )
    if (names.distinct.size != names.size) return None

    def parsedAggregates(plan: LogicalPlan): Seq[Aggregate] =
      (plan match {
        case aggregate: Aggregate => Seq(aggregate)
        case _                    => Nil
      }) ++ (plan.children ++ plan.innerChildren.collect { case child: LogicalPlan => child })
        .flatMap(parsedAggregates)

    val parsed = parsedAggregates(spark.sessionState.sqlParser.parsePlan(sql)).find { aggregate =>
      aggregate.origin.startIndex == inner.origin.startIndex &&
      aggregate.origin.stopIndex == inner.origin.stopIndex
    }
    for {
      aggregate <- parsed
      spans = aggregate
        .collect { case node =>
          (node.origin.startIndex -> node.origin.stopIndex) +:
            node.expressions.flatMap(_.collect { case expression =>
              expression.origin.startIndex -> expression.origin.stopIndex
            })
        }
        .flatten
        .collect { case (Some(start), Some(stop)) => start -> stop }
      if spans.nonEmpty
      start = spans.map(_._1).min
      stop  = spans.map(_._2).max
      if start >= 0 && stop >= start && stop < sql.length
      body           = sql.substring(start, stop + 1)
      includesSelect = "(?i)^SELECT\\b".r.findPrefixOf(body).nonEmpty
      text           = if (includesSelect) body else s"SELECT $body"
      definition     = spark.sql(text).queryExecution.analyzed
      reparsed       = cut.bind(spark, definition, (_, _) => ())
      if reparsed.sameResult(inner)
      if ClockedCdf
        .prepare(spark, text, definition, Seq(source.name), sourceLocal = true)
        .nonEmpty
    } yield new Split(
      text,
      source,
      inner,
      original,
      unbound,
      cut.sources.map(_.name),
      sql,
      start,
      stop + 1,
      includesSelect,
      candidates.map(_._1)
    )
  }
}
