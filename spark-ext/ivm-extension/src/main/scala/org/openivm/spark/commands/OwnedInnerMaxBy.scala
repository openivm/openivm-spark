package org.openivm.spark.commands

import org.apache.spark.sql.{AnalysisException, DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.expressions.{
  Alias,
  Attribute,
  AttributeReference,
  CreateNamedStruct,
  Expression,
  If,
  Literal,
  NamedExpression,
  SubqueryExpression
}
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, Complete, MaxBy}
import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, LogicalPlan, Project}
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.openivm.spark.common.RefreshTypeCode

/** Splits one grouped `MAX_BY(value, STRUCT(...))` into the row that wins each group and its reader.
  *
  * The child keeps every field of the order as its own column, so the stored winner can be compared with a new row
  * exactly as Spark compares the structs. The value reads only those fields: rows that tie hold equal values.
  */
private[commands] object OwnedInnerMaxBy {
  private val Rank                 = "ivm_owned_rank"
  private def quote(name: String)  = "`" + name.replace("`", "``") + "`"
  private def sql(e: Expression)   = e.transform { case a: AttributeReference => a.withQualifier(Nil) }.sql
  private def list(s: Seq[String]) = s.mkString(", ")

  /** The winner of each group of `aggregate`: the `stored` columns over its input, those that partition them, those
    * that order them, and the aggregate's own output over the stored columns.
    */
  private final class Winner(
      val stored: Seq[NamedExpression],
      val keys: Seq[NamedExpression],
      val order: Seq[NamedExpression],
      outputs: Seq[NamedExpression]
  ) {
    def read(rows: Seq[Attribute]): Seq[NamedExpression] = {
      val columns = stored.map(_.exprId).zip(rows).toMap
      outputs
        .map(_.transform { case a: Attribute if columns.contains(a.exprId) => columns(a.exprId) })
        .map(_.asInstanceOf[NamedExpression])
    }
  }

  private def winner(aggregate: Aggregate): Option[Winner] = {
    val calls = aggregate.aggregateExpressions.flatMap(_.collect { case a: AggregateExpression => a })
    val picked = calls match {
      case Seq(AggregateExpression(MaxBy(value, order: CreateNamedStruct), Complete, false, None, _)) =>
        Some(value -> order.valExprs)
      case _ => None
    }
    for {
      (value, terms) <- picked
      if aggregate.groupingExpressions.nonEmpty && terms.forall(_.isInstanceOf[Attribute])
      order = terms.map(_.asInstanceOf[Attribute]).foldLeft(Vector.empty[Attribute]) { (kept, a) =>
        if (kept.exists(_.exprId == a.exprId)) kept else kept :+ a
      }
      if value.references.subsetOf(aggregate.child.outputSet.filter(a => order.exists(_.exprId == a.exprId)))
    } yield {
      val keys = aggregate.groupingExpressions.zipWithIndex.map {
        case (a: Attribute, _) if order.exists(_.exprId == a.exprId) => order.find(_.exprId == a.exprId).get
        case (e, i)                                                  => Alias(e, s"ivm_owned_key_$i")()
      }
      // MAX_BY may return NULL wherever its type allows, also where the value cannot.
      val visible = if (value.nullable) value else If(Literal.FalseLiteral, Literal.create(null, value.dataType), value)
      val outputs = aggregate.aggregateExpressions.map { column =>
        column
          .transformDown {
            case _: AggregateExpression => visible
            case e if aggregate.groupingExpressions.exists(_.semanticEquals(e)) =>
              keys(aggregate.groupingExpressions.indexWhere(_.semanticEquals(e))).toAttribute
          }
          .asInstanceOf[NamedExpression]
      }
      new Winner(order ++ keys.collect { case a: Alias => a }, keys, order, outputs)
    }
  }

  final class Split private[OwnedInnerMaxBy] (
      val innerSql: String,
      val source: CdfCreateSnapshots.Source,
      val inner: LogicalPlan,
      original: LogicalPlan,
      unbound: LogicalPlan,
      columns: String,
      before: String,
      after: String
  ) extends OwnedInnerPlan {
    def outerSql(child: TableIdentifier): String =
      s"${before}SELECT $columns FROM ${MvCommandHelper.sqlIdent(child)}$after"

    def outerPlan(child: TableIdentifier): LogicalPlan =
      replaced(unbound, OwnedInnerInput(child, inner.output.map(_.newInstance())))

    def bind(spark: SparkSession, rows: DataFrame): DataFrame =
      StreamingDatasetAccess.ofRows(spark, replaced(original, rows.queryExecution.analyzed))

    private def replaced(plan: LogicalPlan, rows: LogicalPlan): LogicalPlan = {
      def shape(p: LogicalPlan) = p.output.map(a => (a.name, a.dataType, a.nullable))
      require(shape(rows) == shape(inner), "Owned MAX_BY winner schema differs from its definition")
      val result = plan.transformDown {
        case a: Aggregate if winner(a).nonEmpty =>
          val read = winner(a).get.read(rows.output)
          Project(
            read.zip(a.output).map { case (column, expected) =>
              val value = column match {
                case alias: Alias => alias.child
                case other        => other
              }
              Alias(value, expected.name)(
                exprId = expected.exprId,
                qualifier = expected.qualifier,
                explicitMetadata = Some(expected.metadata)
              )
            },
            rows
          )
      }
      require(result.output == plan.output, "Owned MAX_BY winner changed the public output")
      result
    }
  }

  def analyze(
      spark: SparkSession,
      text: String,
      analyzed: LogicalPlan,
      cut: CdfCreateSnapshots.Captured
  ): Option[Split] = {
    if (
      !analyzed.resolved || !cut.sources.forall(_.tracked) || EvaluationClock.dependsOn(analyzed) ||
      analyzed.exists(_.expressions.exists(e => !e.deterministic || SubqueryExpression.hasSubquery(e)))
    ) return None
    val unbound  = InlineCTE(alwaysInline = true)(analyzed)
    val original = cut.bind(spark, unbound, (_, _) => ())
    // One definition, however often the query reads it.
    val found = original.collect { case a: Aggregate if winner(a).nonEmpty => a }
    val inner = found.headOption.getOrElse(return None)
    if (!found.forall(a => a.sameResult(inner) && a.origin == inner.origin)) return None
    val picked   = winner(inner).get
    val resolves = spark.sessionState.conf.resolver
    val names    = picked.stored.map(_.name) :+ Rank
    if (names.indices.exists(i => names.take(i).exists(resolves(_, names(i))))) return None

    val (start, selected, grouped, end) = span(spark, text, inner).getOrElse(return None)
    val from = "(?is)^(\\s*FROM\\b.*\\S)\\s+GROUP\\s+BY\\s*$".r
      .findFirstMatchIn(text.substring(selected, grouped))
      .map(_.group(1).trim)
      .getOrElse(return None)
    val input = s"SELECT ${list(picked.stored.map {
        case a: Alias => s"${sql(a.child)} AS ${quote(a.name)}"
        case a        => quote(a.name)
      })} $from"
    val columns = list(picked.stored.map(a => quote(a.name)))
    val fields  = list(picked.order.map(a => s"${Literal(a.name).sql}, ${quote(a.name)}"))
    val child =
      s"""SELECT $columns FROM (
         |SELECT $columns, ROW_NUMBER() OVER (PARTITION BY ${list(picked.keys.map(a => quote(a.name)))}
         |  ORDER BY named_struct($fields) DESC NULLS LAST) AS ${quote(Rank)}
         |FROM ($input) ivm_rank_input) ivm_ranked_input WHERE ${quote(Rank)} = 1""".stripMargin
    val (rows, winners) =
      try spark.sql(input).queryExecution.analyzed -> spark.sql(child).queryExecution.analyzed
      catch { case _: AnalysisException => return None }
    val optimizer         = spark.sessionState.optimizer
    val (names0, _, _, _) = MvCommandHelper.collectSourceSchemas(winners)
    for {
      source <- names0 match {
        case Seq(name) => cut.sources.find(_.name == name)
        case _         => None
      }
      if optimizer
        .execute(cut.bind(spark, rows, (_, _) => ()))
        .sameResult(optimizer.execute(Project(picked.stored, inner.child)))
      if AppendState.admitsRank(spark, winners, source.name)
      if TieOrder.findings(spark, analyzed).isEmpty && TieOrder.findings(spark, winners).isEmpty
      if ClockedCdf
        .prepare(spark, child, winners, Seq(source.name), sourceLocal = true)
        .exists(_.plan.refreshType == RefreshTypeCode.WindowPartition)
      shown = picked.read(picked.stored.map(_.toAttribute))
    } yield new Split(
      child,
      source,
      winners,
      original,
      unbound,
      list(shown.map {
        case a: Alias => s"${sql(a.child)} AS ${quote(a.name)}"
        case a        => quote(a.name)
      }),
      text.substring(0, start),
      text.substring(end)
    )
  }

  // Where the aggregate's statement starts, its select list and its grouping begin and end.
  private def span(spark: SparkSession, text: String, inner: Aggregate): Option[(Int, Int, Int, Int)] = {
    def aggregates(plan: LogicalPlan): Seq[Aggregate] =
      (plan match {
        case a: Aggregate => Seq(a)
        case _            => Nil
      }) ++ (plan.children ++ plan.innerChildren.collect { case p: LogicalPlan => p }).flatMap(aggregates)
    def ends(es: Seq[Expression]) =
      es.flatMap(_.collect { case e => e.origin.startIndex -> e.origin.stopIndex })
        .collect { case (Some(a), Some(b)) => a -> (b + 1) }
    aggregates(spark.sessionState.sqlParser.parsePlan(text)).find(_.origin == inner.origin).flatMap { parsed =>
      val (select, group) = (ends(parsed.aggregateExpressions), ends(parsed.groupingExpressions))
      if (select.isEmpty || group.isEmpty) None
      else {
        val list  = select.map(_._1).min
        val start = "(?is)\\bSELECT\\s*$".r.findFirstMatchIn(text.substring(0, list)).map(_.start)
        start.map((_, select.map(_._2).max, group.map(_._1).min, group.map(_._2).max))
      }
    }
  }
}
