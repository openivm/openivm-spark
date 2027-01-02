package org.openivm.spark.commands

import org.apache.spark.sql.{AnalysisException, SparkSession}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.catalog.HiveTableRelation
import org.apache.spark.sql.catalyst.expressions.{
  Attribute,
  CaseWhen,
  Cast,
  Expression,
  If,
  RowNumber,
  SubqueryExpression,
  WindowExpression
}
import org.apache.spark.sql.catalyst.expressions.aggregate.AggregateExpression
import org.apache.spark.sql.catalyst.plans.logical.{
  Aggregate,
  Distinct,
  Filter,
  Join,
  LeafNode,
  LogicalPlan,
  Sample,
  SetOperation,
  Sort,
  Union,
  Window
}
import org.apache.spark.sql.execution.datasources.{HadoopFsRelation, LogicalRelation}
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.types.{DataType, DateType, LongType, StringType, StructType, TimestampType}
import org.openivm.spark.common.{
  ChangePropagation,
  FeatureGate,
  NestedDistinctMembership,
  NestedGroupChanges,
  RefreshPolicy,
  RefreshTypeCode,
  SparkRefreshRewriter
}
import org.openivm.spark.compiler.OpenIvmCompiler

import scala.util.Try

/** Reasons a definition cannot be refreshed incrementally under a policy, in the form both
  * `EXPLAIN CREATE MATERIALIZED VIEW` and a refused CREATE report them: one `CODE: message` per reason.
  */
private[spark] object Incrementalization {
  val ExpressionCode = "NONDETERMINISTIC_EXPRESSION"
  val SampleCode     = "NONDETERMINISTIC_SAMPLE"
  val OperatorCode   = "OPERATOR_NOT_INCREMENTALIZABLE"
  val InputCode      = "INPUT_NOT_IN_DELTA"

  // What a clock reason says the clock does; [[boundedClock]] keeps a reason up to and including it.
  private val ClockMoves = " changes the view's rows as time passes"
  private val ClockReads = " reads the clock"

  private val olderEngine = new ThreadLocal[java.lang.Boolean] {
    override def initialValue(): java.lang.Boolean = java.lang.Boolean.FALSE
  }

  /** Runs `body` with CREATE accepting what an engine without the INCREMENTAL STRICT determinism checks accepted, so
    * tests can cover the views such an engine created, which keep refreshing under their registered policy.
    */
  private[spark] def asOlderEngine[T](body: => T): T = {
    olderEngine.set(java.lang.Boolean.TRUE)
    try body
    finally olderEngine.set(java.lang.Boolean.FALSE)
  }

  private[commands] def checksDeterminism: Boolean = !olderEngine.get()

  /** Sources that are not Delta tables. Incremental refresh reads changes from a Delta log. */
  def inputs(analyzed: LogicalPlan): Seq[Finding] = {
    def delta(relation: LogicalRelation): Boolean =
      relation.catalogTable.flatMap(_.provider).exists(_.equalsIgnoreCase("delta")) ||
        DryRunMvRegistry.isStub(relation.catalogTable) || (relation.relation match {
          case files: HadoopFsRelation => files.location.getClass.getName.contains("Tahoe")
          case _                       => false
        })
    val tables = analyzed
      .collectWithSubqueries {
        case hive: HiveTableRelation => Some(hive.tableMeta.identifier.unquotedString)
        case relation: LogicalRelation if !delta(relation) =>
          Some(relation.catalogTable.fold(relation.relation.toString)(_.identifier.unquotedString))
        case relation: DataSourceV2Relation
            if !relation.table.getClass.getName.toLowerCase(java.util.Locale.ROOT).contains("delta") =>
          Some(relation.table.name())
      }
      .flatten
      .distinct
    if (tables.isEmpty) Nil
    else
      Seq(
        Finding(
          InputCode,
          s"Tables ${tables.mkString(", ")} are not in Delta format, so their changes cannot be read. Create them " +
            "as Delta tables (USING DELTA; for a dbt seed, set file_format: delta)."
        )
      )
  }

  /** Why `analyzed` is not deterministic: the random or unbound clock expressions in `varying`, samples and
    * results that depend on how ties break. A clock outside WHERE is named with where it sits.
    */
  def determinism(
      spark: SparkSession,
      analyzed: LogicalPlan,
      varying: Seq[Expression],
      memo: UniqueKeys.Memo = new UniqueKeys.Memo
  ): Seq[Finding] = {
    val placed = clockPlaces(analyzed)
    varying.flatMap { e =>
      if (MvDeterminism.isTimeDependent(e))
        placed.collect { case (name, place) if name == e.prettyName => placedClock(name, place) } match {
          case Nil      => Seq(expression(e))
          case findings => findings
        }
      else Seq(expression(e))
    }.distinct ++ sample(analyzed) ++ TieOrder.findings(spark, analyzed, memo)
  }

  private def expression(e: Expression): Finding = {
    val described = MvDeterminism.describe(e)
    if (MvDeterminism.isTimeDependent(e))
      Finding(
        ExpressionCode,
        s"$described$ClockReads, and the engine cannot bind it to one instant for this view, so maintained " +
          "rows drift from a recompute. Compare against a timestamp stored in a source column instead.",
        clock = true
      )
    else
      Finding(
        ExpressionCode,
        s"$described returns a different value each time the query runs, and incremental maintenance evaluates " +
          "it only for the rows a refresh touches. Remove it, or store its value in a source column."
      )
  }

  private def sample(plan: LogicalPlan): Seq[Finding] =
    if (plan.collectWithSubqueries { case s: Sample => s }.isEmpty) Nil
    else
      Seq(
        Finding(
          SampleCode,
          "TABLESAMPLE reads a different sample each time the query runs. Remove it, or filter on a stored " +
            "column, such as a hash of a key, to keep a stable subset."
        )
      )

  /** The reason a definition compiles only to a full recompute. A clock outside WHERE, and an input read with
    * change-feed options that no keyed shape maintains, are named with their fix; other reasons are reported as is.
    */
  def fullRecompute(
      reason: String,
      analyzed: LogicalPlan,
      sources: Seq[String],
      allowMultipleAntiJoins: Boolean = false
  ): Seq[Finding] = {
    val clocks     = clockPlaces(analyzed).map { case (name, place) => placedClock(name, place) }
    val aggregates = unmaintained(analyzed)
    val formats    = if (reason == "compile_failed") perRowFormats(analyzed) else Nil
    val shared     = if (reason == "compile_failed") sharedTableNames(sources) else Nil
    val types      = if (reason == "compile_failed") unregistrableColumns(analyzed) else Nil
    if (reason == MvDryCompile.NoSignedInputPlanReason) Seq(noInputPlan(analyzed, sources))
    else if (shared.nonEmpty) shared
    else if (types.nonEmpty) types
    else if (formats.nonEmpty) formats
    else if (clocks.nonEmpty && RecomputeReasons(reason)) clocks
    else if (aggregates.nonEmpty && RecomputeReasons(reason))
      Seq(
        Finding(
          OperatorCode,
          s"${aggregates.mkString(", ")} in this query has no incremental plan, so every refresh would recompute the " +
            "whole view. Compute it in the query that reads the view, or use REFRESH POLICY AUTO or FULL."
        )
      )
    else if (reason == MvCommandHelper.WholeAggregateOperatorReason) clocks :+ wholeAggregateOperator
    // Native serialization can refuse the plan before it returns SIMPLE_PROJECTION.
    // Keep the actionable diagnosis for the same unsupported outer-join pattern.
    else if (
      reason == MvCommandHelper.SeveralAntiJoinsReason ||
      (reason == "compile_failed" && !allowMultipleAntiJoins && SemiJoins.antiJoins(analyzed) > 1)
    )
      clocks :+ severalAntiJoins(SemiJoins.antiJoins(analyzed))
    else {
      val specific =
        if (reason == MvCommandHelper.OuterJoinNullTestReason)
          SemiJoins.nullTestedOuterColumn(analyzed).map(outerJoinNullTest).toSeq
        else if (RecomputeReasons(reason) || reason == "compile_failed")
          SemiJoins.findings(analyzed, allowMultipleAntiJoins)
        else Nil
      if (specific.nonEmpty) clocks ++ specific
      else
        clocks :+ Finding(
          OperatorCode,
          s"The query compiles only to a full recompute (reason: $reason). Rewrite it into an incrementally " +
            "maintainable shape, or use REFRESH POLICY AUTO or FULL."
        )
    }
  }

  /** Inputs that share a table name across databases. The native compiler names each input by its table name, so a
    * definition over them compiles only to a full recompute.
    */
  private def sharedTableNames(sources: Seq[String]): Seq[Finding] =
    sources.distinct
      .groupBy(_.split('.').last.toLowerCase(java.util.Locale.ROOT))
      .toSeq
      .sortBy(_._1)
      .collect {
        case (table, names) if names.size > 1 =>
          Finding(
            OperatorCode,
            s"${names.sorted.mkString(" and ")} share the table name $table, and the incremental compiler names each " +
              "input by its table name, so it can't tell their columns apart. Rename one of the tables, or use " +
              "REFRESH POLICY AUTO or FULL."
          )
      }

  /** Source columns the definition reads whose type the incremental compiler can't register, such as a VARIANT or a
    * TIMESTAMP_NTZ (#568). The compiler registers the columns a definition doesn't read without their type, so only
    * the read ones are named.
    */
  private def unregistrableColumns(analyzed: LogicalPlan): Seq[Finding] = {
    val read = analyzed.output.map(_.exprId).toSet ++ analyzed
      .collectWithSubqueries {
        case union: Union                         => union.children.flatMap(_.output)
        case distinct: Distinct                   => distinct.child.output
        case operation: SetOperation              => operation.left.output ++ operation.right.output
        case node if !node.isInstanceOf[LeafNode] => node.expressions.flatMap(_.references)
      }
      .flatten
      .map(_.exprId)
    val columns = analyzed
      .collectWithSubqueries { case leaf: LeafNode =>
        // A relation's own columns carry no qualifier, so name them by its table.
        val table = leaf match {
          case relation: LogicalRelation      => relation.catalogTable.map(_.identifier.table)
          case relation: DataSourceV2Relation => relation.identifier.map(_.name())
          case relation: HiveTableRelation    => Some(relation.tableMeta.identifier.table)
          case _                              => None
        }
        leaf.output.map(column => (table.orElse(column.qualifier.lastOption), column))
      }
      .flatten
      .collect {
        case (table, column) if read(column.exprId) && !OpenIvmCompiler.registrable(column.dataType) =>
          s"${table.fold("")(_ + ".")}${column.name} (${column.dataType.typeName})"
      }
      .distinct
    if (columns.isEmpty) Nil
    else
      Seq(
        Finding(
          OperatorCode,
          s"The query reads ${columns.mkString(", ")}, whose type the incremental compiler can't register, so every " +
            "refresh would recompute the whole view. Leave the column out of the query, or use REFRESH POLICY AUTO " +
            "or FULL."
        )
      )
  }

  /** Tracks maintaining the LEFT JOIN NULL tests the row-level program gets wrong. */
  private[spark] val LeftJoinIssue = "https://github.com/openivm/openivm-spark/issues/383"

  /** Tracks the changes a DML-log refresh misses in an anti-join that compares more than one column. */
  private[spark] val MultiColumnAntiJoinIssue = "https://github.com/openivm/openivm-spark/issues/392"

  /** Tracks maintaining a NOT IN that compares several columns that can be NULL. */
  private[spark] val NullableNotInIssue = "https://github.com/openivm/openivm-spark/issues/423"

  /** Tracks maintaining a count over a join to a deduplicated lookup. */
  private[spark] val DeduplicatedLookupIssue = "https://github.com/openivm/openivm-spark/issues/444"
  private[spark] val NestedGroupIssue        = "https://github.com/openivm/openivm-spark/issues/495"

  /** Tracks maintaining an anti-join in intercept mode that compares a column its lookup computes. */
  private[spark] val ComputedLookupIssue = "https://github.com/openivm/openivm-spark/issues/443"

  private[commands] def outerJoinNullTest(tested: (String, String)): Finding = {
    val (column, side) = tested
    Finding(
      OperatorCode,
      s"$side.$column IS NULL tests a column that the LEFT JOIN to $side doesn't compare, over rows that side " +
        s"deduplicates or groups, and the incremental plan misses how changes to $side change that test " +
        s"($LeftJoinIssue), so every refresh would recompute the whole view. Test a column the join compares " +
        "instead, or use REFRESH POLICY AUTO or FULL."
    )
  }

  private def severalAntiJoins(count: Int): Finding =
    Finding(
      OperatorCode,
      s"The query tests the right sides of $count LEFT JOINs for NULL without DISTINCT or GROUP BY above them, and " +
        s"the incremental plan maintains such rows through only one ($LeftJoinIssue), so every refresh would " +
        "recompute the whole view. Keep one of them in this view and apply the others in a view that reads it, " +
        "deduplicate the rows with DISTINCT, or use REFRESH POLICY AUTO or FULL."
    )

  private val wholeAggregateOperator = Finding(
    OperatorCode,
    "WHERE, HAVING or UNION ALL over an aggregate without GROUP BY decides whether its one row is output, and the " +
      "incremental plan maintains only the aggregate's values, so every refresh would recompute the whole view. " +
      "Output the aggregate as it is, and filter or combine it in the query that reads the view, or use REFRESH " +
      "POLICY AUTO or FULL."
  )

  private val RecomputeReasons = Set("signed_delta_recompute_verified", "no_real_delta")

  // Aggregates without an incremental combine, which the compiler maintains only by recomputing the view (#359).
  private val UnmaintainedAggregates =
    Set("Percentile", "ApproximatePercentile", "PercentileCont", "PercentileDisc", "Median", "Mode")

  private def unmaintained(analyzed: LogicalPlan): Seq[String] =
    analyzed
      .collectWithSubqueries { case aggregate: Aggregate =>
        aggregate.aggregateExpressions.flatMap(_.collect {
          case call: AggregateExpression if UnmaintainedAggregates(call.aggregateFunction.getClass.getSimpleName) =>
            s"${call.aggregateFunction.prettyName}(...)"
        })
      }
      .flatten
      .distinct

  // Datetime functions that take a format. The incremental compiler parses and formats a constant format natively,
  // and evaluates a call that reads its format from each row in Spark, at the call's type.
  private val FormattedFunctions = Set(
    "ParseToTimestamp",
    "ParseToDate",
    "GetTimestamp",
    "DateFormatClass",
    "UnixTimestamp",
    "ToUnixTimestamp",
    "FromUnixTime"
  )

  // The types a datetime call that Spark evaluates with each row takes in the compiled program.
  private val PerRowFormatTypes: Set[DataType] = Set(TimestampType, DateType, StringType, LongType)

  /** Datetime calls that read their format from each row in a form incremental refresh can't evaluate with each row,
    * with the rewrite that gives each call a constant format.
    */
  private def perRowFormats(analyzed: LogicalPlan): Seq[Finding] =
    analyzed
      .collectWithSubqueries { case node =>
        node.expressions.flatMap(_.collect {
          case call
              if FormattedFunctions(call.getClass.getSimpleName) && call.children.lift(1).exists(!_.foldable) &&
                (!PerRowFormatTypes(call.dataType) || call.exists(_.isInstanceOf[SubqueryExpression])) =>
            call
        })
      }
      .flatten
      .distinct
      .map { call =>
        // Spell the call as the query wrote it, such as try_to_timestamp, which Spark analyzes as to_timestamp. A
        // resolved column keeps the origin of its table, so a column is spelled by name.
        def written(e: Expression): String = e match {
          case a: Attribute =>
            (if (a.qualifier.size == 1) a.qualifier.head + "." else "") + a.name
          case _ =>
            (for {
              text  <- e.origin.sqlText
              start <- e.origin.startIndex
              stop  <- e.origin.stopIndex
            } yield text.substring(start, stop + 1)).getOrElse(e.sql)
        }
        def bare(e: Expression): Expression = e match {
          case cast: Cast => bare(cast.child)
          case other      => other
        }
        val name   = Some(written(call).takeWhile(_ != '(').trim).filter(_.nonEmpty).getOrElse(call.prettyName)
        val input  = written(call.children.head)
        val format = bare(call.children(1))
        def at(f: Expression): String = s"$name($input, ${written(bare(f))})"
        val fix = format match {
          case CaseWhen(branches, otherwise) if (branches.map(_._2) ++ otherwise).forall(_.foldable) =>
            "Choose among constant formats instead: CASE " +
              branches.map { case (when, f) => s"WHEN ${written(when)} THEN ${at(f)}" }.mkString(" ") +
              otherwise.fold("")(f => s" ELSE ${at(f)}") + " END."
          case If(when, yes, no) if yes.foldable && no.foldable =>
            s"Choose among constant formats instead: CASE WHEN ${written(when)} THEN ${at(yes)} ELSE ${at(no)} END."
          case _ =>
            s"Give each call a constant format. To choose among known formats, branch on them with CASE, for " +
              s"example CASE ${written(format)} WHEN 'yyyy-MM-dd' THEN $name($input, 'yyyy-MM-dd') ... END."
        }
        val reason =
          if (call.exists(_.isInstanceOf[SubqueryExpression]))
            "through a subquery, which incremental refresh doesn't evaluate with each row"
          else
            s"into ${call.dataType.sql}, which incremental refresh evaluates with each row only as a TIMESTAMP, DATE, " +
              "STRING or BIGINT"
        Finding(OperatorCode, s"$name(...) reads its format from each row (${written(format)}) $reason. $fix")
      }

  /** A window over all rows in a view that also has a partitioned window. The STRICT refresh of an ordinary change
    * feed cut, without a clock binding or a Delta source subscription, repairs such a view by its changed window
    * partitions, and refuses a window over all rows it can't take out first.
    */
  def windowOverWindow(
      analyzed: LogicalPlan,
      policy: RefreshPolicy,
      refreshType: Int,
      propagation: ChangePropagation,
      ordinaryCut: Boolean,
      prefix: OrdinalSuffix.Prefix
  ): Seq[Finding] = {
    val scoped = scopedWindowRefresh(policy, refreshType, propagation, ordinaryCut)
    val window = if (scoped) WindowPartitionKeys.unscopedWindow(analyzed, prefix) else None
    window.fold(unrecordedWindow(analyzed, policy, refreshType, propagation, ordinaryCut, prefix)) { w =>
      val calls = w.windowExpressions.flatMap(_.collect { case e: WindowExpression => e.windowFunction })
      val call  = windowCall(w)
      val supported =
        if (calls.nonEmpty && calls.forall(_.isInstanceOf[RowNumber]))
          "It renumbers rows over all rows only for a ROW_NUMBER() the view outputs as is, ordered by columns the " +
            "view also outputs, of type STRING, INT, BIGINT, DATE or TIMESTAMP, or by a struct(...) of such " +
            "columns. Sort keys after a key the engine proves unique, such as an appended struct(*), are left out. " +
            "Order it that way, or split the view in two: "
        else if (calls.nonEmpty && calls.forall(_.isInstanceOf[AggregateExpression]))
          "Beside one ranking, it keeps only MIN, MAX, COUNT or SUM of a column, or AVG of a DECIMAL column, over " +
            "all rows and output as is, when the result isn't FLOAT or DOUBLE. Split the view in two: "
        else
          "A scoped repair can maintain a projected ROW_NUMBER, RANK or DENSE_RANK, or a one-row LAG or LEAD " +
            "of a retained column in a proven unique order. This window has no such repair. Split the view in two: "
      Seq(
        Finding(
          OperatorCode,
          s"$call over all rows sits in a view with a partitioned window, and INCREMENTAL STRICT refreshes such a " +
            s"view by its changed window partitions. $supported" + splitView(call)
        )
      )
    }
  }

  /** A query that keeps the rows a grouped lookup ([[LeftJoinAffectedKeys.groupedLookupTest]]) doesn't match where a
    * refresh can't find the rows a change to that lookup moves: it compares the lookup with an expression, not a
    * column, or, in intercept mode, the lookup is the left side of a RIGHT JOIN. INCREMENTAL STRICT would refuse every
    * refresh after the lookup changes, so CREATE, ALTER and EXPLAIN refuse it instead.
    */
  def untracedLookup(
      analyzed: LogicalPlan,
      policy: RefreshPolicy,
      refreshType: Int,
      propagation: ChangePropagation
  ): Seq[Finding] =
    if (policy != RefreshPolicy.IncrementalStrict || refreshType != RefreshTypeCode.SimpleProjection) Nil
    else {
      val lookups = LeftJoinAffectedKeys.groupedLookups(analyzed)
      val refused = s"(${MvCommandHelper.GroupedLookupReason}), so INCREMENTAL STRICT would refuse every refresh " +
        "after the subquery's rows change."
      val computed = lookups.flatMap(_.keys).find(!_.isInstanceOf[Attribute]).map { key =>
        Finding(
          OperatorCode,
          "The query keeps the rows that a subquery or DISTINCT lookup doesn't match, as NOT EXISTS, LEFT ANTI JOIN " +
            s"or a LEFT JOIN tested for NULL do, and compares ${key.sql}, which isn't a column, with it. A refresh " +
            "finds the rows a change to the subquery moves only through compared columns when it compares several, " +
            s"or one whose value its rows don't keep unique $refused Compare columns, for example by computing the " +
            "expression as a column of a view that this one reads, or use REFRESH POLICY AUTO or FULL."
        )
      }
      lazy val mirrored = lookups.find(_.mirrored).filter(_ => propagation.requiresDmlInterception).map { _ =>
        Finding(
          OperatorCode,
          "The query keeps the rows that a DISTINCT lookup on the left of a RIGHT JOIN doesn't match. In intercept " +
            "mode a refresh finds the rows a change to such a lookup moves only when a LEFT JOIN has it on its right " +
            s"$refused Write it as a LEFT JOIN with the lookup on the right, or use REFRESH POLICY AUTO or FULL."
        )
      }
      computed.orElse(mirrored).toSeq
    }

  /** A view over a join to a deduplicated lookup whose changes its program applies wrongly ([[DeduplicatedLookups]]).
    * A refresh recomputes it after the lookup changes, which INCREMENTAL STRICT would refuse, so CREATE, ALTER and
    * EXPLAIN refuse it instead. `proof` is that of the program the view refreshes with, when it is known.
    */
  def deduplicatedLookup(
      spark: SparkSession,
      analyzed: LogicalPlan,
      policy: RefreshPolicy,
      refreshType: Int,
      propagation: ChangePropagation,
      proof: Option[NestedDistinctMembership.Proof] = None
  ): Seq[Finding] =
    if (policy != RefreshPolicy.IncrementalStrict) Nil
    else
      DeduplicatedLookups.refused(spark, analyzed, refreshType, propagation, proof).headOption.toSeq.map { lookup =>
        val tables = DeduplicatedLookups.tables(lookup)
        lookup.computed.fold(
          Finding(
            OperatorCode,
            s"The query deduplicates its rows, as SELECT DISTINCT does, over a join to the distinct rows of $tables: " +
              "a DISTINCT subquery, one grouped by its columns alone, or an IN or EXISTS subquery written as one. " +
              "A refresh counts how a change moves those rows only when the lookup reads one table or view row by " +
              "row, through filters and projections. Over a join, a union, a window or another DISTINCT, its " +
              "incremental program keeps a count for each row and takes a change in how many rows of the lookup " +
              s"share a key for a change in whether the key is there ($DeduplicatedLookupIssue), so INCREMENTAL " +
              s"STRICT would refuse every refresh after the lookup changes (${MvCommandHelper.DeduplicatedLookupReason})." +
              " Deduplicate the lookup in a materialized view of its own and join that view, or use REFRESH POLICY " +
              "AUTO, which recomputes the view after the lookup changes, or FULL."
          )
        ) { key =>
          val column = DeduplicatedLookups.written(key)
          Finding(
            OperatorCode,
            s"The query keeps the rows that the distinct values of $column from $tables don't match, as NOT EXISTS, " +
              "LEFT ANTI JOIN or a LEFT JOIN tested for NULL do. In intercept mode a refresh finds the rows a change " +
              "to a lookup that computes the column it is compared on moves only when the query LEFT JOINs one table " +
              "or view to lookups on the right, each reading one table or view row by row, by equalities only, the " +
              s"first comparing a column the query outputs as it is ($ComputedLookupIssue), so INCREMENTAL STRICT " +
              s"would refuse every refresh after the lookup changes (${MvCommandHelper.ComputedLookupReason}). Write " +
              s"it that way, compute $column as a column of a materialized view that this one reads and compare " +
              "that column, or use REFRESH POLICY AUTO, which recomputes the view after the lookup changes, or FULL."
          )
        }
      }

  /** A view that aggregates the groups of another aggregate, whose changes its program adds to it wrongly
    * ([[NestedGroups]]). A refresh recomputes it after a change, which INCREMENTAL STRICT would refuse, so CREATE,
    * ALTER and EXPLAIN refuse it instead. `proof` is that of the program the view refreshes with, when it is known.
    */
  def nestedGroups(
      analyzed: LogicalPlan,
      policy: RefreshPolicy,
      refreshType: Int,
      proof: Option[NestedGroupChanges.Proof]
  ): Seq[Finding] =
    if (policy != RefreshPolicy.IncrementalStrict) Nil
    else
      proof.toSeq.map(NestedGroups.unmaintained(analyzed, refreshType, _)).filter(_.nonEmpty).map { inputs =>
        val tables = inputs.mkString(", ")
        Finding(
          OperatorCode,
          s"The query aggregates the groups of another aggregate over $tables, as a COUNT(*) over a grouped subquery " +
            "does. A refresh rewrites how a change moves those groups only when the inner aggregate reads one table " +
            "or view row by row, through filters and projections, and the query keeps all of its groups. Through a " +
            "HAVING or a filter on its groups, or over another aggregate, a join or a union, its incremental program " +
            s"takes the groups a change touches for the groups it adds or removes ($NestedGroupIssue), so INCREMENTAL " +
            s"STRICT would refuse every refresh after a change (${MvCommandHelper.NestedGroupReason}). Aggregate the " +
            "inner groups in a materialized view of its own and aggregate that view, or use REFRESH POLICY AUTO, " +
            "which recomputes the view after a change, or FULL."
        )
      }

  /** A window over all rows that CREATE takes out with the unique prefix of its ordering it proves, but that REFRESH
    * can't take out of the plan it runs, `refreshed` (by default the definition), with the columns CREATE records for
    * that prefix. REFRESH never proves the prefix again, so accepting such a view would leave it unable to refresh.
    */
  def unrecordedWindow(
      analyzed: LogicalPlan,
      policy: RefreshPolicy,
      refreshType: Int,
      propagation: ChangePropagation,
      ordinaryCut: Boolean,
      prefix: OrdinalSuffix.Prefix,
      refreshed: Option[LogicalPlan] = None
  ): Seq[Finding] =
    (if (scopedWindowRefresh(policy, refreshType, propagation, ordinaryCut))
       WindowPartitionKeys.unrecordedWindow(analyzed, prefix, refreshed)
     else None).toSeq.map { case (w, columns) =>
      val call  = windowCall(w)
      val named = if (columns.isEmpty) "none" else columns.mkString(", ")
      Finding(
        OperatorCode,
        s"$call over all rows sits in a view with a partitioned window, and INCREMENTAL STRICT refreshes such a " +
          "view by its changed window partitions. The engine proves the start of its ORDER BY unique and leaves the " +
          "sort keys after it out, but a refresh finds that start only by the output columns it names " +
          s"($named), and can't in the query it runs. Order it by columns the view outputs, up to a key the engine " +
          "proves unique, or split the view in two: " + splitView(call)
      )
    }

  private[commands] def scopedWindowRefresh(
      policy: RefreshPolicy,
      refreshType: Int,
      propagation: ChangePropagation,
      ordinaryCut: Boolean
  ): Boolean =
    ordinaryCut && policy == RefreshPolicy.IncrementalStrict && refreshType == RefreshTypeCode.WindowPartition &&
      propagation.requiresMvCdf && !propagation.requiresDmlInterception

  /** A partitioned window that the STRICT refresh of its program repairs through the window partitions a change reaches,
    * but that can't trace a change to one of its inputs there (see [[WindowPartitionKeys.untraced]]). The first refresh
    * after such a change would refuse and leave the view stale, so CREATE, EXPLAIN and ALTER to INCREMENTAL STRICT refuse
    * it with the same reason. `program` is built only for such a window.
    */
  def untracedWindow(
      spark: SparkSession,
      analyzed: LogicalPlan,
      policy: RefreshPolicy,
      refreshType: Int,
      propagation: ChangePropagation,
      ordinaryCut: Boolean,
      view: TableIdentifier,
      program: => Seq[String],
      sources: Seq[String],
      schemas: Map[String, StructType],
      prefix: Seq[String],
      groupedPlan: => Boolean
  ): Seq[Finding] =
    if (
      !scopedWindowRefresh(policy, refreshType, propagation, ordinaryCut) ||
      !WindowPartitionKeys.partitioned(analyzed) || !scopedProgram(view, program)
    ) Nil
    else {
      // A joined or unioned window can also be repaired from a keyed change feed, which picks its own owners. One that
      // no repair can follow is computed instead where its load takes long enough (see RepairLimit.Costs.computable).
      val fixedOwners = !analyzed.exists(n => n.isInstanceOf[Join] || n.isInstanceOf[Union])
      Try(
        WindowPartitionKeys.untraced(spark, analyzed, refreshType, sources, schemas, prefix, fixedOwners)
      ).toOption.flatten.toSeq
        // The flag alone does not bypass this trace: REFRESH needs an actual grouped program (#460).
        .filterNot(_ => FeatureGate.groupedWindowStateEnabled(spark) && groupedPlan)
        .map { case (inputs, reason) =>
          val change =
            if (inputs.size == 1) s"a change to ${inputs.head}" else s"changes to ${inputs.mkString(", ")} together"
          Finding(
            OperatorCode,
            s"INCREMENTAL STRICT refreshes this view by the window partitions a change reaches, and can't trace " +
              s"$change to them: $reason. Its first refresh after such a change would refuse and leave the view " +
              "stale. Rewrite that part of the query, or use REFRESH POLICY AUTO, which recomputes what it can't trace."
          )
        }
    }

  /** A grouped join that the STRICT refresh of its program recomputes by the groups a change reaches (see
    * [[WindowPartitionKeys.joinedGroup]]), but can't key that recompute for. Either its groups pass through a HAVING,
    * whose table behind the view that refresh can't replace groups in, or a change to one of its inputs can't be traced
    * to the groups it reaches (see [[WindowPartitionKeys.untraced]]). The first refresh after such a change would
    * refuse and leave the view stale, so CREATE, EXPLAIN and ALTER to INCREMENTAL STRICT refuse it with the same reason
    * (#498). `definition` decides the refresh's path, as the refresh does, and `traced` is the plan the refresh traces.
    */
  def untracedGroup(
      spark: SparkSession,
      definition: LogicalPlan,
      traced: => LogicalPlan,
      policy: RefreshPolicy,
      refreshType: Int,
      propagation: ChangePropagation,
      ordinaryCut: Boolean,
      having: Boolean,
      view: TableIdentifier,
      program: => Seq[String],
      sources: Seq[String],
      schemas: Map[String, StructType]
  ): Seq[Finding] = {
    val scoped = ordinaryCut && policy == RefreshPolicy.IncrementalStrict &&
      refreshType == RefreshTypeCode.GroupRecompute && propagation.requiresMvCdf &&
      !propagation.requiresDmlInterception && definition.exists(_.isInstanceOf[Join]) &&
      WindowPartitionKeys.joinedGroup(definition) && scopedGroupProgram(view, program)
    val refusal =
      "Its first refresh after a change would refuse and leave the view stale. Rewrite that part of the query, or use " +
        "REFRESH POLICY AUTO, which recomputes those groups."
    if (!scoped) Nil
    else if (having)
      Seq(
        Finding(
          OperatorCode,
          "INCREMENTAL STRICT refreshes this view by the groups of its join that a change reaches, and can't " +
            s"replace them in the table that stores them before its HAVING filters them. $refusal"
        )
      )
    else
      Try(
        WindowPartitionKeys.untraced(spark, traced, refreshType, sources, schemas, Nil, fixedOwners = false)
      ).toOption.flatten.toSeq
        .map { case (inputs, reason) =>
          val change =
            if (inputs.size == 1) s"a change to ${inputs.head}" else s"changes to ${inputs.mkString(", ")} together"
          Finding(
            OperatorCode,
            s"INCREMENTAL STRICT refreshes this view by the groups of its join that a change reaches, and can't " +
              s"trace $change to them: $reason. $refusal"
          )
        }
  }

  // The refresh keys a STRICT grouped join's recompute when its program diffs a current snapshot by the groups a change
  // affects, as MaterializedViewCommands' scoped group refresh checks.
  private def scopedGroupProgram(view: TableIdentifier, program: Seq[String]): Boolean = {
    val statements = program.map(SparkRefreshRewriter.stripExecutionMarker)
    SparkRefreshRewriter
      .currentDiffStages(statements, view.table, SparkRefreshRewriter.nativeRefreshSnapshots(statements))
      .nonEmpty
  }

  /** The error of a STRICT refresh, of type `refreshType`, that refuses the changes to `inputs`, such as a change an
    * earlier release's CREATE accepted although the refresh can't trace it. `refusal` is the planner's own error, with
    * `reason`. The refresh writes nothing (#460).
    */
  def refusedRefresh(
      view: String,
      refreshType: Int,
      inputs: Seq[String],
      reason: String,
      refusal: Throwable
  ): AnalysisException = {
    val repaired = refreshType match {
      case RefreshTypeCode.GroupRecompute   => "groups"
      case RefreshTypeCode.SimpleProjection => "rows"
      case _                                => "window partitions"
    }
    val changes = inputs match {
      case Seq()      => "this refresh"
      case Seq(input) => s"the change to $input"
      case _          => s"the changes to ${inputs.mkString(", ")}"
    }
    new AnalysisException(
      "_LEGACY_ERROR_TEMP_2273",
      Map(
        "message" ->
          (s"MATERIALIZED_VIEW_NOT_INCREMENTALIZABLE: $view cannot refresh under INCREMENTAL STRICT: $OperatorCode" +
            lines(
              Seq(
                Finding(
                  OperatorCode,
                  s"INCREMENTAL STRICT refreshes this view by the $repaired a change reaches, and refused $changes: " +
                    s"$reason. This refresh wrote nothing, and the view keeps its last refreshed rows. Rewrite that " +
                    s"part of the query, or run ALTER MATERIALIZED VIEW $view SET REFRESH POLICY AUTO, which " +
                    "recomputes what it can't trace, or SET REFRESH POLICY FULL, which recomputes every refresh."
                )
              )
            ))
      ),
      Some(refusal)
    )
  }

  // The refresh traces a STRICT window's changed partitions when its program would delete the whole window or diff the
  // whole result, and keeps no running window state of its own, unless grouped window state maintains the view.
  private def scopedProgram(view: TableIdentifier, program: Seq[String]): Boolean = {
    // CREATE's dry rewrite materializes the old snapshot that a refresh reads as a view pinned to the target's version.
    val materialized = """(?is)^\s*CREATE\s+TABLE\s+(`?openivm_old_[A-Za-z0-9_]+`?)\s+USING\s+DELTA\s+AS\s+(.*)$""".r
    val statements = program.map(SparkRefreshRewriter.stripExecutionMarker).map {
      case materialized(snapshot, body) => s"CREATE OR REPLACE TEMPORARY VIEW $snapshot AS $body"
      case other                        => other
    }
    val running = """(?is)\s*CREATE\s+OR\s+REPLACE\s+TEMPORARY\s+VIEW\s+`?openivm_run_.*""".r.pattern
    val targets = Seq(view, MvCommandHelper.dataTableId(view)).map(MvCommandHelper.sqlIdent)
    !statements.exists(running.matcher(_).matches()) &&
    targets.exists { target =>
      statements.exists(_.trim.stripSuffix(";").trim.equalsIgnoreCase(s"DELETE FROM $target")) ||
      WindowResultDiffProgram.affectedSnapshot(statements, view.table, target).nonEmpty
    }
  }

  private def windowCall(w: Window): String = {
    def named(f: Expression): String = f match {
      case aggregate: AggregateExpression => aggregate.aggregateFunction.prettyName
      case other                          => other.prettyName
    }
    w.windowExpressions
      .flatMap(_.collect { case e: WindowExpression => e.windowFunction })
      .headOption
      .fold("A window")(f => s"${named(f)}()")
  }

  private def splitView(call: String): String =
    "a materialized view with the partitioned window, such as the latest row per key, and one that computes " +
      s"$call over all rows from it."

  /** Clock calls outside WHERE, by function name, with where each sits. */
  private def clockPlaces(analyzed: LogicalPlan): Seq[(String, String)] =
    analyzed
      .collectWithSubqueries {
        case _: Filter => Nil
        case node =>
          val grouping = node match {
            case aggregate: Aggregate => aggregate.groupingExpressions
            case _                    => Nil
          }
          node.expressions.flatMap { top =>
            val place = node match {
              case _ if grouping.exists(_.fastEquals(top)) => "GROUP BY"
              case _: Join                                 => "a join condition"
              case _: Window                               => "a window"
              case _: Sort                                 => "ORDER BY"
              case _                                       => "the SELECT list"
            }
            top.collect { case e if MvDeterminism.isTimeDependent(e) => e.prettyName -> place }
          }
      }
      .flatten
      .distinct

  /** A clock outside WHERE changes the view's rows as time passes, so every refresh recomputes it. */
  private def placedClock(name: String, place: String): Finding =
    Finding(
      ExpressionCode,
      s"$name() in $place$ClockMoves, so every refresh recomputes the whole view. " +
        "Compute it in the query that reads the view instead. A clock in WHERE, such as a lookback like " +
        "t >= date_sub(current_date(), 7), is allowed.",
      clock = true
    )

  /** A clock reason for a view that CLOCK_WINDOW_RECOMPUTE would maintain but for the size of the input its reason
    * `code` names: what the clock does, and that it can stay where it is, instead of where to move it.
    */
  def boundedClock(finding: Finding, code: String): Finding =
    if (!finding.clock || finding.code != ExpressionCode) finding
    else
      Seq(ClockMoves, ClockReads)
        .map(effect => effect -> finding.message.indexOf(effect))
        .collectFirst { case (effect, at) if at >= 0 => finding.message.take(at) + effect }
        .fold(finding) { subject =>
          finding.copy(message =
            s"$subject. ${RefreshTypeCode.ClockWindowRecomputeName} handles that by recomputing the view at each " +
              s"refresh's instant; it refuses this view only for the size of the input that $code names, so the " +
              "clock can stay where it is."
          )
        }

  /** Why no plan maintains a query over inputs read with change-feed options (`WITH ('changeFeedMode' = ...)`). */
  private[commands] def hasUnpartitionedWindow(analyzed: LogicalPlan): Boolean =
    analyzed.collectWithSubqueries { case w: Window if w.partitionSpec.isEmpty => w }.nonEmpty

  def noInputPlan(analyzed: LogicalPlan, sources: Seq[String]): Finding = {
    val global = hasUnpartitionedWindow(analyzed)
    val unsupported =
      if (global)
        "Operators that need every current row of the input, such as this query's window over all rows, " +
          "are not supported."
      else "This query isn't one of those shapes."
    val input = sources.headOption.getOrElse("the input")
    Finding(
      OperatorCode,
      "OpenIVM maintains inputs read with change-feed options (WITH ('changeFeedMode' = ...)) only in keyed shapes: " +
        s"projections, filters, GROUP BY aggregates and latest rows per key. $unsupported Create a materialized " +
        s"view over the read first, for example AS SELECT * FROM $input WITH (...), and query that view instead."
    )
  }

  def lines(findings: Seq[Finding]): String = findings.map(f => s"\n- ${f.code}: ${f.message}").mkString

  /** The error for a CREATE whose policy its definition cannot meet. The first line names the first reason. */
  def refusal(view: String, policy: RefreshPolicy, headline: String, findings: Seq[Finding]): AnalysisException =
    new AnalysisException(
      "_LEGACY_ERROR_TEMP_2273",
      Map(
        "message" ->
          (s"MATERIALIZED_VIEW_NOT_INCREMENTALIZABLE: $view cannot use ${policy.sql}: $headline" + lines(findings))
      )
    )

  /** `EXPLAIN` output in Databricks' format. `warnings` don't block this policy, but INCREMENTAL STRICT refuses them. */
  def explainText(blockers: Seq[Finding], warnings: Seq[Finding]): String = {
    val verdict =
      if (blockers.isEmpty) "The Materialized View can be incrementally refreshed."
      else "The Materialized View cannot be incrementally refreshed."
    val details =
      if (blockers.isEmpty && warnings.isEmpty) "No issues detected."
      else
        (blockers.map(f => s"- ${f.code}: ${f.message}") ++
          warnings.map(f => s"- ${f.code}: ${f.message} INCREMENTAL STRICT refuses this definition.")).mkString("\n")
    s"== Incremental Update Eligibility ==\n$verdict\n\n== Detailed Incrementalization Info ==\n$details"
  }
}
