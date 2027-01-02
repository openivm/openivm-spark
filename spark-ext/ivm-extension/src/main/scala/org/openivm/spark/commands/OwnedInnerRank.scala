package org.openivm.spark.commands

import org.apache.spark.sql.{AnalysisException, DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.analysis.{UnresolvedAttribute, UnresolvedFunction}
import org.apache.spark.sql.catalyst.expressions.{
  Alias,
  And,
  Attribute,
  EqualTo,
  Expression,
  Literal,
  NamedExpression,
  Not,
  RowNumber,
  SubqueryExpression,
  WindowExpression,
  WindowSpecDefinition
}
import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.apache.spark.sql.catalyst.plans.logical.{Filter, LogicalPlan, Project, SubqueryAlias, UnresolvedWith, Window}
import org.apache.spark.sql.catalyst.trees.Origin
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.apache.spark.sql.types.IntegerType
import org.openivm.spark.common.RefreshTypeCode

private[commands] object OwnedInnerRank {
  private final class Sql(
      val childSql: String,
      val rank: String,
      columns: String,
      visible: String
  ) {
    def outerSql(child: String): String = s"SELECT $columns FROM $child WHERE $visible"
  }

  private def quote(name: String): String = "`" + name.replace("`", "``") + "`"

  private def schema(plan: LogicalPlan) = plan.output.map(a => (a.name, a.dataType, a.nullable))

  private def rankedInput(plan: LogicalPlan): Option[(LogicalPlan, Int, Seq[(String, String)])] = {
    def descend(
        node: LogicalPlan,
        values: Seq[Attribute],
        selected: Option[Expression]
    ): Option[(LogicalPlan, Int, Seq[(String, String)])] = node match {
      case p: Project =>
        val preserved = p.projectList.collect {
          case alias @ Alias(a: Attribute, _) => alias.exprId -> a
          case a: Attribute                   => a.exprId     -> a
        }.toMap
        val rebound = values.flatMap(a => preserved.get(a.exprId))
        if (rebound.size == values.size) descend(p.child, rebound, selected) else None
      case a: SubqueryAlias              => descend(a.child, values, selected)
      case f: Filter if selected.isEmpty => descend(f.child, values, Some(f.condition))
      case w: Window if values.forall(w.child.outputSet.contains) =>
        w.windowExpressions match {
          case Seq(rank @ Alias(WindowExpression(_: RowNumber, _), _))
              if selected.exists(AppendState.firstRow(_, rank.toAttribute)) =>
            val terms = values ++ w.partitionSpec ++ w.orderSpec.map(_.child)
            val rows  = Project(terms.zipWithIndex.map { case (e, i) => Alias(e, s"column_$i")() }, w.child)
            Some((rows, w.partitionSpec.size, w.orderSpec.map(o => o.direction.sql -> o.nullOrdering.sql)))
          case _ => None
        }
      case _ => None
    }
    descend(plan, plan.output, None)
  }

  final class Split private[OwnedInnerRank] (
      sql: Sql,
      val source: CdfCreateSnapshots.Source,
      val inner: LogicalPlan,
      public: Project,
      visibility: Expression,
      required: Seq[Attribute]
  ) extends OwnedInnerPlan {
    def innerSql: String                         = sql.childSql
    def outerSql(child: TableIdentifier): String = sql.outerSql(MvCommandHelper.sqlIdent(child))
    def outerPlan(child: TableIdentifier): LogicalPlan =
      rebind(OwnedInnerInput(child, inner.output.map(_.newInstance())))

    def bind(spark: SparkSession, rows: DataFrame): DataFrame =
      StreamingDatasetAccess.ofRows(spark, rebind(rows.queryExecution.analyzed))

    private def rebind(rows: LogicalPlan): LogicalPlan = {
      require(schema(rows) == schema(inner), "Owned rank winner schema differs from its definition")
      val stored = rows.output.map(a => a.name -> a).toMap
      val aligned = required.map { expected =>
        Alias(stored(expected.name), expected.name)(
          exprId = expected.exprId,
          qualifier = expected.qualifier,
          explicitMetadata = Some(expected.metadata)
        )
      }
      val result = Project(public.projectList, Filter(visibility, Project(aligned, rows)))
      require(result.output == public.output, "Owned rank winner changed the public output")
      result
    }
  }

  def analyze(
      spark: SparkSession,
      sql: String,
      analyzed: LogicalPlan,
      cut: CdfCreateSnapshots.Captured
  ): Option[Split] = {
    if (
      !analyzed.resolved || cut.sources.size != 1 || !cut.sources.head.tracked ||
      EvaluationClock.dependsOn(analyzed) ||
      analyzed.exists(_.expressions.exists(e => !e.deterministic || SubqueryExpression.hasSubquery(e)))
    ) return None
    val text     = lowerSql(spark, sql).getOrElse(return None)
    val resolves = spark.sessionState.conf.resolver
    def rankTest(e: Expression): Boolean = e match {
      case EqualTo(a: Attribute, Literal(1, IntegerType)) => resolves(a.name, text.rank)
      case EqualTo(Literal(1, IntegerType), a: Attribute) => resolves(a.name, text.rank)
      case _                                              => false
    }
    val original = InlineCTE(alwaysInline = true)(analyzed)
    val (public, rank, visible, input) = original match {
      case p @ Project(_, Filter(And(r, v @ Not(_: Attribute)), child)) if rankTest(r) => (p, r, v, child)
      case p @ Project(_, Filter(And(v @ Not(_: Attribute), r), child)) if rankTest(r) => (p, r, v, child)
      case _                                                                           => return None
    }
    val source = cut.sources.head
    val child =
      try spark.sql(text.childSql).queryExecution.analyzed
      catch { case _: AnalysisException => return None }
    if (!AppendState.admitsRank(spark, child, source.name) || TieOrder.findings(spark, child).nonEmpty) return None
    val references = public.references ++ visible.references
    val fields     = input.output.filter(references.contains)
    val saved      = child.output.map(a => a.name -> a).toMap
    if (!fields.forall(a => saved.get(a.name).exists(b => a.dataType == b.dataType && a.nullable == b.nullable)))
      return None
    def frozen(plan: LogicalPlan): LogicalPlan = cut.bind(spark, InlineCTE(alwaysInline = true)(plan), (_, _) => ())
    val optimizer                              = spark.sessionState.optimizer
    for {
      (before, keys, order)      <- rankedInput(frozen(Project(fields, Filter(rank, input))))
      (after, newKeys, newOrder) <- rankedInput(frozen(Project(fields.map(a => saved(a.name)), child)))
      if keys == newKeys && order == newOrder && optimizer.execute(before).sameResult(optimizer.execute(after))
      if ClockedCdf
        .prepare(spark, text.childSql, child, Seq(source.name), sourceLocal = true)
        .exists(_.plan.refreshType == RefreshTypeCode.WindowPartition)
    } yield new Split(text, source, child, public, visible, fields)
  }

  private def lowerSql(spark: SparkSession, sql: String): Option[Sql] = {
    val parsed = spark.sessionState.sqlParser.parsePlan(sql)
    val query = parsed match {
      case ctes: UnresolvedWith => ctes.child
      case other                => other
    }
    val (outer, condition, ranked) = query match {
      case p @ Project(_, Filter(test: And, SubqueryAlias(_, rank: Project))) => (p, test, rank)
      case _                                                                  => return None
    }
    val windows = ranked.projectList.collect {
      case alias @ Alias(WindowExpression(f: UnresolvedFunction, spec: WindowSpecDefinition), _)
          if f.nameParts.size == 1 && f.nameParts.head.equalsIgnoreCase("row_number") && f.children.isEmpty =>
        alias.name -> spec
    }
    val (rank, spec) = windows match {
      case Seq((name, window)) if window.partitionSpec.nonEmpty && window.orderSpec.nonEmpty => name -> window
      case _                                                                                 => return None
    }
    val resolves = spark.sessionState.conf.resolver
    def rankOutput(a: UnresolvedAttribute): Boolean =
      a.nameParts.size == 1 && resolves(a.nameParts.head, rank)
    def first(condition: Expression): Boolean = condition match {
      case EqualTo(a: UnresolvedAttribute, Literal(1, IntegerType)) => rankOutput(a)
      case EqualTo(Literal(1, IntegerType), a: UnresolvedAttribute) => rankOutput(a)
      case _                                                        => false
    }
    val visible = condition match {
      case And(test, n @ Not(a: UnresolvedAttribute)) if first(test) && !rankOutput(a) && a.nameParts.size == 1 => n
      case And(n @ Not(a: UnresolvedAttribute), test) if first(test) && !rankOutput(a) && a.nameParts.size == 1 => n
      case _ => return None
    }
    def name(expression: NamedExpression): Option[String] = expression match {
      case a: UnresolvedAttribute => a.nameParts.lastOption
      case a: Alias               => Some(a.name)
      case _                      => None
    }
    def publicColumn(expression: NamedExpression): Boolean = expression match {
      case a: UnresolvedAttribute           => a.nameParts.size == 1 && !rankOutput(a)
      case Alias(a: UnresolvedAttribute, _) => a.nameParts.size == 1 && !rankOutput(a)
      case _                                => false
    }
    val fields = ranked.projectList.flatMap(name)
    if (
      fields.size != ranked.projectList.size || fields.indices
        .exists(i => fields.take(i).exists(resolves(_, fields(i)))) || !outer.projectList.forall(publicColumn)
    ) return None

    def bounds(origin: Origin): Option[(Int, Int)] =
      for {
        start <- origin.startIndex
        stop  <- origin.stopIndex
        if start >= 0 && stop >= start && stop < sql.length
      } yield (start, stop + 1)
    def text(origin: Origin): Option[String] = bounds(origin).map { case (s, e) => sql.substring(s, e) }
    val terms                                = spec.partitionSpec ++ spec.orderSpec.map(_.child)
    val termSql                              = terms.flatMap(e => text(e.origin))
    val columns                              = outer.projectList.flatMap(e => text(e.origin))
    val observed = (outer.projectList :+ visible).flatMap(_.collect { case a: UnresolvedAttribute =>
      a.nameParts.head
    })
    val projected    = ranked.projectList.filter(e => name(e).exists(n => observed.exists(resolves(_, n))))
    val inputColumns = projected.flatMap(e => text(e.origin))
    val saved        = terms.indices.map(i => s"ivm_owned_rank_$i")
    if (
      termSql.size != terms.size || columns.size != outer.projectList.size ||
      inputColumns.size != projected.size ||
      saved.exists(column => fields.exists(resolves(_, column)))
    ) return None

    for {
      (outerStart, _) <- bounds(outer.origin)
      (start, end)    <- bounds(ranked.origin)
      (_, last)       <- bounds(ranked.projectList.last.origin)
      visibility      <- text(visible.origin)
      if outerStart < start && start < last && last < end
      if sql.regionMatches(true, start, "SELECT", 0, 6) && sql.regionMatches(true, outerStart, "SELECT", 0, 6)
    } yield {
      val extra              = termSql.zip(saved).map { case (term, column) => s"$term AS ${quote(column)}" }
      val (partition, order) = saved.map(quote).splitAt(spec.partitionSpec.size)
      val sort = order.zip(spec.orderSpec).map { case (term, sort) =>
        s"$term ${sort.direction.sql} ${sort.nullOrdering.sql}"
      }
      val rowNumber =
        s"ROW_NUMBER() OVER (PARTITION BY ${partition.mkString(", ")} ORDER BY ${sort.mkString(", ")})"
      val kept  = (projected.flatMap(name) ++ saved).map(quote).mkString(", ")
      val input = (inputColumns ++ extra).mkString("SELECT ", ", ", " ") + sql.substring(last, end)
      val child = sql.substring(0, outerStart) +
        s"SELECT $kept FROM (SELECT $kept, $rowNumber AS ${quote(rank)} FROM (\n$input\n) ivm_rank_input" +
        s") ivm_ranked_input WHERE ${quote(rank)} = 1"
      new Sql(child, rank, columns.mkString(", "), visibility)
    }
  }
}
