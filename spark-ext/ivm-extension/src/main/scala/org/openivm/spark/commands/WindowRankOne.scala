package org.openivm.spark.commands

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{
  Alias,
  Ascending,
  NullsFirst,
  Attribute,
  Cast,
  DenseRank,
  EqualTo,
  ExprId,
  Expression,
  Literal,
  NamedExpression,
  RowNumber,
  SubqueryExpression,
  UnsafeRow,
  WindowExpression
}
import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.apache.spark.sql.catalyst.plans.logical.{Filter, LeafNode, LogicalPlan, Project, SubqueryAlias, View, Window}
import org.apache.spark.sql.execution.LogicalRDD
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.apache.spark.sql.types._
import org.apache.spark.storage.StorageLevel
import org.openivm.spark.common.StatementSnapshots

import java.util.Locale

import scala.annotation.tailrec
import scala.util.control.NonFatal

private[commands] object WindowRankOne {
  final case class Order(column: String, ascending: Boolean, nullsFirst: Boolean) {
    def sql: String =
      s"${quote(column)} ${if (ascending) "ASC" else "DESC"} NULLS ${if (nullsFirst) "FIRST" else "LAST"}"
  }

  /** `hiddenOrder`: the window orders by more columns after `orderBy`, which the view does not output. `orderBy` then
    * ranks two rows only where it tells them apart.
    */
  final case class Shape(keys: Seq[String], orderBy: Seq[Order], stableInput: Boolean, hiddenOrder: Boolean = false)

  private val sessionExpressions = Set(
    "current_date",
    "current_timestamp",
    "localtimestamp",
    "now",
    "current_timezone",
    "current_user",
    "session_user",
    "current_database",
    "current_catalog"
  )

  def recognize(spark: SparkSession, query: String, hiddenOrder: Boolean = false): Option[Shape] =
    try
      recognize(
        InlineCTE(alwaysInline = true)(StatementSnapshots.plan(spark, query)),
        hiddenOrder
      )
        .map(_._2)
    catch { case NonFatal(_) => None }

  /** The rank-one shape of the analyzed query `plan`, with `plan` rewritten to keep every tied first row: DENSE_RANK in
    * place of its ROW_NUMBER. Any valid result of `plan` is a subset of the rewrite's rows.
    */
  def withTies(plan: LogicalPlan): Option[(Shape, LogicalPlan)] =
    try {
      val inlined = InlineCTE(alwaysInline = true)(plan)
      recognize(inlined).map { case (window, shape) => shape -> keepTies(inlined, window) }
    } catch { case NonFatal(_) => None }

  /** The order of a ranked lookup can change without changing its exposed
    * payload. A closed key has the same cardinality on both sides when the
    * signs cancel. If every current row and every change image for that key
    * exposes the same tuple, then either winner yields that tuple.
    */
  def unchangedLookup(plan: LogicalPlan, current: DataFrame, changes: => DataFrame): Boolean = try {
    import org.apache.spark.sql.functions.{col, countDistinct, lit, raise_error, struct, sum, when}
    val (prefix, window, key) = rankedInput(plan).getOrElse(return false)
    @tailrec def base(node: LogicalPlan): LogicalPlan = node match {
      case p: Project if p.projectList.forall(_.isInstanceOf[Attribute]) => base(p.child)
      case a: SubqueryAlias                                              => base(a.child)
      case t                                                             => t
    }
    val raw = base(window.child)
    require(WindowRefreshSources.identifier(raw).nonEmpty && !raw.isInstanceOf[View])
    val values = plan.output.map(x => atWindow(x, prefix).get)
    if (values.isEmpty) return false
    val fields = (key ++ values).distinct
    require(fields.forall(a => raw.outputSet.contains(a) && CdfNetChangeGrouping.lossless(a.dataType)))
    require(fields.forall(a => current.schema.fields.count(f => f.name == a.name && f.dataType == a.dataType) == 1))
    val group = struct(key.map(a => col(quote(a.name))): _*).as("k")
    val value = struct(values.map(a => col(quote(a.name))): _*).as("v")
    val kind  = col("_change_type")
    val sign = when(kind.isin("insert", "update_postimage"), lit(1L))
      .when(kind.isin("delete", "update_preimage"), lit(-1L))
      .otherwise(raise_error(lit("Unexpected CDF kind")))
    current
      .select(group, value, lit(0L).as("w"))
      .union(changes.select(group, value, sign.as("w")))
      .groupBy("k")
      .agg(sum("w").as("net"), countDistinct("v").as("kinds"))
      .where("net IS NULL OR net <> 0 OR kinds <> 1")
      .isEmpty
  } catch { case NonFatal(_) => false }

  def outputOnlyRankFields(plan: LogicalPlan): Boolean = {
    val inlined = InlineCTE(alwaysInline = true)(plan)
    recognize(inlined).exists { case (_, shape) =>
      shape.stableInput && inlined.output.forall { column =>
        CdfNetChangeGrouping.lossless(column.dataType) &&
        (shape.keys.contains(column.name) || shape.orderBy.exists(_.column == column.name))
      }
    }
  }

  def uniqueOn(plan: LogicalPlan, keys: Seq[Attribute], allowNested: Boolean = false): Boolean =
    rankedInput(plan, allowNested).exists { case (prefix, _, partition) =>
      val matched = keys.filter(plan.outputSet.contains).flatMap(atWindow(_, prefix)).map(_.exprId).toSet
      partition.forall(k => matched.contains(k.exprId))
    }

  private[commands] def exposedOwners(plan: LogicalPlan): Option[(Window, Seq[String])] =
    rankedInput(plan, allowNested = true).flatMap { case (prefix, window, partition) =>
      val names = partition.flatMap { key =>
        plan.output.filter(a => atWindow(a, prefix).exists(_.semanticEquals(key))) match {
          case Seq(a) if CdfNetChangeGrouping.lossless(a.dataType) => Some(a.name)
          case _                                                   => None
        }
      }
      if (names.size == partition.size && names.distinct.size == names.size) Some(window -> names) else None
    }

  private def rankedInput(
      plan: LogicalPlan,
      allowNested: Boolean = false
  ): Option[(List[LogicalPlan], Window, Seq[Attribute])] = {
    val (prefix, window) = findWindow(plan, Nil).getOrElse(return None)
    if (!allowNested && window.child.exists(_.isInstanceOf[Window])) return None
    val rank = window.windowExpressions match {
      case Seq(alias @ Alias(WindowExpression(_: RowNumber, _), _)) => alias
      case _                                                        => return None
    }
    val partitionKeys = window.partitionSpec match {
      case spec if spec.nonEmpty && spec.forall(_.isInstanceOf[Attribute]) => spec.map(_.asInstanceOf[Attribute])
      case _                                                               => return None
    }
    prefix.zipWithIndex.collect { case (filter: Filter, index) => (filter, index) } match {
      case Seq((Filter(condition, _), index)) =>
        val rankRef = oneRankAttribute(condition).getOrElse(return None)
        if (!atWindow(rankRef, prefix.drop(index + 1)).exists(_.exprId == rank.exprId)) return None
      case _ => return None
    }

    Some((prefix, window, partitionKeys))
  }

  private def recognize(plan: LogicalPlan): Option[(Window, Shape)] = recognize(plan, hiddenOrder = false)

  private def recognize(plan: LogicalPlan, hiddenOrder: Boolean): Option[(Window, Shape)] = {
    val (prefix, window, partitionKeys) = rankedInput(plan).getOrElse(return None)

    // Spark places a select-list rename such as `k AS k` below the window, which then
    // partitions and orders on the source attribute while the query exposes the alias.
    val inputAliases = window.child match {
      case project: Project =>
        project.projectList.collect { case alias @ Alias(ref: Attribute, _) => alias.exprId -> ref }.toMap
      case _ => Map.empty[ExprId, Attribute]
    }
    def exposed(attribute: Attribute): Option[String] = {
      val matches = plan.output.filter { output =>
        atWindow(output, prefix).exists { atRank =>
          atRank.exprId == attribute.exprId || inputAliases.get(atRank.exprId).exists(_.exprId == attribute.exprId)
        }
      }
      if (matches.size == 1) Some(matches.head.name) else None
    }
    val outputKeys = partitionKeys.map(key => exposed(key).getOrElse(return None))
    if (outputKeys.map(_.toLowerCase(Locale.ROOT)).distinct.size != outputKeys.size) return None
    val orders = window.orderSpec
      .map { sort =>
        sort.child match {
          case attribute: Attribute =>
            exposed(attribute).map(column =>
              Order(column, sort.direction == Ascending, sort.nullOrdering == NullsFirst)
            )
          case _ => None
        }
      }
      .takeWhile(_.isDefined)
      .flatten
    val hidden = orders.size != window.orderSpec.size
    val stableInput = !plan.exists(
      _.expressions.exists(expr =>
        !expr.deterministic || expr.exists(child =>
          child.isInstanceOf[SubqueryExpression] || sessionExpressions.contains(child.prettyName)
        )
      )
    )
    if (orders.isEmpty || (hidden && !hiddenOrder)) None
    else Some(window -> Shape(outputKeys, orders, stableInput, hidden))
  }

  def oneRankAttribute(condition: Expression): Option[Attribute] =
    condition match {
      case EqualTo(left, right) =>
        (withoutRankWidening(left), withoutRankWidening(right)) match {
          case (attr: Attribute, Literal(1, IntegerType)) => Some(attr)
          case (Literal(1, IntegerType), attr: Attribute) => Some(attr)
          case (attr: Attribute, Literal(1L, LongType))   => Some(attr)
          case (Literal(1L, LongType), attr: Attribute)   => Some(attr)
          case _                                          => None
        }
      case _ => None
    }

  // The compiler renders ROW_NUMBER bounds as BIGINT. Spark widens its INT rank
  // for that comparison, which preserves equality to one.
  private def withoutRankWidening(expression: Expression): Expression = expression match {
    case cast: Cast if cast.child.dataType == IntegerType && cast.dataType == LongType => cast.child
    case other                                                                         => other
  }

  /** Keep every tied first row from the signed delta query. The caller has proved
    * the source batches contain only insertions. */
  def deltaWinners(spark: SparkSession, query: String, expected: Shape): Option[DataFrame] =
    try {
      val plan = InlineCTE(alwaysInline = true)(StatementSnapshots.plan(spark, query))
      if (!expected.stableInput) return None
      recognize(plan).collect { case (window, `expected`) =>
        StreamingDatasetAccess.ofRows(spark, keepTies(plan, window))
      }
    } catch { case NonFatal(_) => None }

  /** Use Spark lineage when the compiler emits a full result diff for the affected keys. */
  def appendedInputWinners(
      spark: SparkSession,
      query: String,
      expected: Shape,
      sources: Seq[String]
  ): Option[DataFrame] =
    try {
      val plan = InlineCTE(alwaysInline = true)(StatementSnapshots.plan(spark, query))
      if (!expected.stableInput) return None
      val window = recognize(plan).collect { case (node, `expected`) => node }.getOrElse(return None)
      AppendOnlyProjection.stagedInput(spark, window.child, sources, appendOnly = true).map { input =>
        val ranked = keepTies(plan, window).transformUp {
          case node if node eq window.child => input
        }
        StreamingDatasetAccess.ofRows(spark, ranked)
      }
    } catch { case NonFatal(_) => None }

  /** Every tied first row of the MV query evaluated over `appended` alone, which holds the
    * rows a change feed proved were only inserted into the MV's single source. Rank-one
    * winners are monotone under insertion: a key's new winner is either its stored winner
    * or one of these rows. Only row-local projections and filters may sit between the
    * source and the window, so evaluating them over the appended rows is exact.
    * Rejection reasons are retained in the refresh profile.
    */
  def explainAppendedWinners(
      spark: SparkSession,
      query: String,
      expected: Shape,
      appended: DataFrame
  ): Either[String, DataFrame] =
    try {
      val plan = InlineCTE(alwaysInline = true)(StatementSnapshots.plan(spark, query))
      if (!expected.stableInput) return Left("unstable_input")
      val window = recognize(plan, expected.hiddenOrder)
        .collect { case (node, `expected`) => node }
        .getOrElse(return Left("shape_changed"))
      val leaves = plan.collectLeaves().size
      if (leaves != 1) return Left(s"leaves=$leaves")
      val source =
        rowLocalSource(window.child).getOrElse(return Left(s"not_row_local=${window.child.nodeName}"))
      val rows   = appended.queryExecution.analyzed
      val byName = rows.output.map(attribute => attribute.name.toLowerCase(Locale.ROOT) -> attribute).toMap
      if (byName.size != rows.output.size) return Left("duplicate_delta_columns")
      val projections = source.output.map { attribute =>
        val replacement =
          byName.getOrElse(attribute.name.toLowerCase(Locale.ROOT), return Left(s"missing_column=${attribute.name}"))
        if (replacement.dataType != attribute.dataType)
          return Left(
            s"column_type=${attribute.name}:${replacement.dataType.simpleString}!=${attribute.dataType.simpleString}"
          )
        Alias(replacement, attribute.name)(exprId = attribute.exprId, qualifier = attribute.qualifier)
      }
      val withTies = keepTies(plan, window)
      val substituted = withTies.transformUp {
        case node if node eq source => Project(projections, rows)
      }
      if (substituted eq withTies) return Left("source_not_substituted")
      Right(StreamingDatasetAccess.ofRows(spark, substituted))
    } catch { case NonFatal(e) => Left(s"error=${e.getClass.getSimpleName}") }

  @tailrec
  private def rowLocalSource(plan: LogicalPlan): Option[LogicalPlan] = plan match {
    case alias @ SubqueryAlias(_, _: View | _: LeafNode) => Some(alias)
    case view: View                                      => Some(view)
    case leaf: LeafNode                                  => Some(leaf)
    case project: Project
        if project.projectList.forall(expr => expr.deterministic && !expr.exists(_.isInstanceOf[SubqueryExpression])) =>
      rowLocalSource(project.child)
    case filter: Filter
        if filter.condition.deterministic && !filter.condition.exists(_.isInstanceOf[SubqueryExpression]) =>
      rowLocalSource(filter.child)
    case alias: SubqueryAlias => rowLocalSource(alias.child)
    case _                    => None
  }

  /** Replace the rank-one ROW_NUMBER with DENSE_RANK so every tied first row survives. */
  private def keepTies(plan: LogicalPlan, window: Window): LogicalPlan = {
    val aliases = window.windowExpressions.map {
      case alias @ Alias(expression: WindowExpression, _) =>
        alias
          .withNewChildren(
            Seq(
              expression.copy(
                windowFunction = DenseRank(window.orderSpec.map(_.child))
              )
            )
          )
          .asInstanceOf[NamedExpression]
      case other => other
    }
    plan.transformUp {
      case node: Window if node eq window =>
        node.copy(windowExpressions = aliases)
    }
  }

  def bestCandidatesSql(
      shape: Shape,
      columns: Seq[String],
      stored: String,
      changes: String,
      storedColumn: String
  ): String = {
    val projection = columns.map(quote).mkString(", ")
    val rankName = quote(
      Iterator
        .iterate("__openivm_tied_rank")(_ + "_")
        .find(name => !columns.exists(_.equalsIgnoreCase(name)))
        .get
    )
    s"""|SELECT $projection, MAX($storedColumn) AS $storedColumn FROM (
        |  SELECT $projection, $storedColumn, DENSE_RANK() OVER (
        |    PARTITION BY ${shape.keys.map(quote).mkString(", ")} ORDER BY ${shape.orderBy.map(_.sql).mkString(", ")}
        |  ) AS $rankName
        |  FROM (
        |    SELECT $projection, true AS $storedColumn FROM ${quote(stored)}
        |    UNION ALL SELECT $projection, false AS $storedColumn FROM ${quote(changes)}
        |  ) AS candidates
        |) AS ranked WHERE $rankName = 1
        |GROUP BY $projection""".stripMargin
  }

  // Plan the incoming ranks separately. Propagating every projected expression
  // through the winner join can expand constraints exponentially on wide views.
  def plannedCandidates(rows: DataFrame): DataFrame =
    StreamingDatasetAccess.fromInternalRows(rows.sparkSession, rows.queryExecution.toRdd, rows.schema)

  // A normal SQL cache references the target and is invalidated as soon as the
  // write commits. Keep only the changed rows for the tie check and the write.
  def withStagedChanges[A](
      rows: DataFrame,
      keyBudget: Long = 0L,
      shuffleInputBytes: Option[BigInt] = None
  )(use: DataFrame => A): A = {
    def sized[T](body: => T): T = shuffleInputBytes match {
      case Some(bytes) => ShuffleSizing.withSized(rows.sparkSession, bytes)(body)
      case None        => body
    }
    // Rows that depend on a floating-point sum are kept as first computed, so every read returns them or fails. Spark
    // computes other rows again where a block is lost, and they come out the same (#842).
    val detach = StableGrouping.varies(rows)
    val staged = sized {
      val data = WideConstraints.planning(rows)(rows.queryExecution.toRdd).map(_.copy())
      if (detach) DetachedRows.mark(data)
      else DetachedRows.repeats(data.persist(org.apache.spark.storage.StorageLevel.MEMORY_AND_DISK))
    }
    try {
      val held = StreamingDatasetAccess.fromInternalRows(rows.sparkSession, staged, rows.schema)
      if (keyBudget <= 0L && !detach) use(held)
      else {
        val (count, bytes) = sized(WindowPartitionKeys.stagedSize(staged, keyBudget))
        if (detach) DetachedRows.verify(staged)
        use(if (keyBudget <= 0L) held else WindowPartitionKeys.measuredKeys(held, count, bytes, keyBudget))
      }
    } finally staged.unpersist()
  }

  def rowBytes(row: InternalRow): Long = row match {
    case r: UnsafeRow => r.getSizeInBytes.toLong
    case _            => 0L
  }

  // Keep the full null-safe comparison below. A false positive can only
  // admit an extra stored row to the join, never an extra winner.
  def filterStored(stored: DataFrame, incoming: DataFrame, shape: Shape): DataFrame = {
    val current                 = stored.queryExecution.analyzed
    val batch                   = incoming.queryExecution.analyzed
    def keys(plan: LogicalPlan) = shape.keys.flatMap(k => plan.output.filter(_.name == k))
    val sourceKeys              = keys(batch)
    val targetKeys              = keys(current)
    if (
      shape.keys.isEmpty || sourceKeys.size != shape.keys.size || targetKeys.size != shape.keys.size ||
      sourceKeys.map(_.dataType) != targetKeys.map(_.dataType)
    ) return stored
    // The filter is OpenIVM's own expression, built and evaluated in the JVM, never partly in a native engine. It is
    // built from the staged changes, which the join later reads too: a lost block of them is computed again from the
    // refresh's own staging table, which no other writer changes during the refresh. Unstaged changes are not read
    // three times (count, filter, check): leave their stored rows unfiltered.
    val staged = batch.collectLeaves().forall {
      case leaf: LogicalRDD => leaf.rdd.getStorageLevel != StorageLevel.NONE
      case _                => false
    }
    val unfit =
      if (!staged) Some("uncached")
      else if (!sourceKeys.zip(targetKeys).forall { case (source, target) => KeyFilter.matches(target, source) })
        Some("types")
      else if (!KeyFilter.keepsValues(current)) Some("values")
      else None
    lazy val count = incoming.count()
    unfit.orElse(Some(s"keys=$count").filter(_ => count == 0L || count > KeyFilter.MaxKeys)) match {
      case Some(reason) =>
        KeyFilter.skipped("rank_stored", reason)
        stored
      case None =>
        val held = KeyFilter.of(stored.sparkSession, batch, sourceKeys, count, "rank_stored")
        StreamingDatasetAccess.ofRows(stored.sparkSession, Filter(KeyFilter(held, targetKeys), current))
    }
  }

  // The change input already contains only the top rows of each incoming partition, including ties.
  // Compare each against its single stored winner. A new key can append (0), a better row needs
  // an upsert (1), and an equal sort tuple with different payload needs the original program (2).
  // Under a hidden order the incoming row is the best by the whole order, so it wins or loses wherever the
  // stored columns of the order differ, and an equal row leaves the stored one in place.
  def changedWinnersSql(shape: Shape, columns: Seq[String], target: String, delta: String, flag: String): String = {
    def equal(c: String) = s"d.${quote(c)} <=> v.${quote(c)}"
    val same             = columns.map(equal).mkString(" AND ")
    val keys             = shape.keys.map(equal).mkString(" AND ")
    val compare = shape.orderBy
      .map { order =>
        val key = quote(order.column)
        val op  = if (order.ascending) "<" else ">"
        s"""|WHEN NOT (${equal(order.column)}) THEN
          |  CASE WHEN d.$key IS NULL THEN ${if (order.nullsFirst) 1 else -1}
          |       WHEN v.$key IS NULL THEN ${if (order.nullsFirst) -1 else 1}
          |       WHEN d.$key $op v.$key THEN 1 ELSE -1 END""".stripMargin
      }
      .mkString(" ")
    s"""|SELECT DISTINCT * FROM (
        |  SELECT d.*, CASE WHEN v.$flag IS NULL THEN 0 $compare
        |    WHEN $same THEN -1 ELSE 2 END AS $flag
        |  FROM ${quote(delta)} d
        |  LEFT JOIN (SELECT *, true AS $flag FROM $target) v ON $keys
        |) changes WHERE $flag >= 0""".stripMargin
  }

  /** `stored`: a predicate over `v` that holds for every stored row of an incoming key. Delta applies it to the
    * target before its joins, which otherwise shuffle every stored row.
    */
  def appendMergeSql(
      target: String,
      cols: Seq[String],
      shape: Shape,
      incoming: String,
      stored: Option[String] = None
  ): String = {
    val columns = cols.map(quote)
    val on      = (shape.keys.map(quote).map(key => s"v.$key <=> d.$key") ++ stored.map(p => s"($p)")).mkString(" AND ")
    s"""|MERGE INTO $target AS v
        |USING ${quote(incoming)} AS d ON $on
        |${upsertActions(columns, "")}""".stripMargin
  }

  @tailrec
  private def findWindow(plan: LogicalPlan, path: List[LogicalPlan]): Option[(List[LogicalPlan], Window)] =
    plan match {
      case window: Window => Some(path.reverse -> window)
      case project: Project
          if project.projectList
            .forall(expr => expr.deterministic && !expr.exists(_.isInstanceOf[SubqueryExpression])) =>
        findWindow(project.child, project :: path)
      case filter: Filter       => findWindow(filter.child, filter :: path)
      case alias: SubqueryAlias => findWindow(alias.child, alias :: path)
      case _                    => None
    }

  private[commands] def atWindow(attribute: Attribute, path: List[LogicalPlan]): Option[Attribute] =
    path.foldLeft(Option(attribute)) {
      case (current, project: Project) =>
        current.flatMap { attr =>
          project.projectList.find(_.exprId == attr.exprId).flatMap {
            case ref: Attribute           => Some(ref)
            case Alias(ref: Attribute, _) => Some(ref)
            case _                        => None
          }
        }
      case (current, _) => current
    }

  def mergeSql(target: String, schema: StructType, shape: Shape, older: String, newer: String): Option[String] = {
    val present   = "__openivm_rank_one_present"
    val mergeKeys = shape.keys.indices.map(i => s"__openivm_rank_one_key_$i")
    if (
      schema.isEmpty || !shape.keys.forall(schema.fieldNames.contains) ||
      schema.fieldNames
        .exists(column => column.equalsIgnoreCase(present) || mergeKeys.exists(_.equalsIgnoreCase(column))) ||
      !schema.forall(field => exactEquality(field.dataType))
    ) return None
    val keys         = shape.keys.map(quote)
    val columns      = schema.fieldNames.toSeq.map(quote)
    val joinedValues = columns.map(column => s"n.$column")
    val same         = columns.map(column => s"n.$column <=> o.$column").mkString(" AND ")
    val coalesced    = keys.zip(mergeKeys).map { case (key, alias) => s"COALESCE(n.$key, o.$key) AS $alias" }
    val joined       = keys.map(key => s"n.$key <=> o.$key").mkString(" AND ")
    val on           = keys.zip(mergeKeys).map { case (key, alias) => s"v.$key <=> d.$alias" }.mkString(" AND ")
    Some(s"""|MERGE INTO $target AS v
             |USING (
             |  SELECT ${joinedValues.mkString(", ")},
             |         n.$present IS NOT NULL AS $present, ${coalesced.mkString(", ")}
             |  FROM (SELECT *, true AS $present FROM ${quote(newer)}) AS n
             |  FULL OUTER JOIN (SELECT *, true AS $present FROM ${quote(older)}) AS o
             |    ON $joined
             |  WHERE n.$present IS NULL OR o.$present IS NULL OR NOT ($same)
             |) AS d ON $on
             |WHEN MATCHED AND NOT d.$present THEN DELETE
             |${upsertActions(columns, s" AND d.$present")}""".stripMargin)
  }

  /** Whether a keyed MERGE on `shape`'s partition keys reproduces the target exactly. */
  def mergeableSchema(schema: StructType, shape: Shape): Boolean =
    schema.nonEmpty && shape.keys.forall(schema.fieldNames.contains) && schema.forall(field =>
      exactEquality(field.dataType)
    )

  private def upsertActions(columns: Seq[String], insertCondition: String): String =
    s"""|WHEN MATCHED THEN UPDATE SET ${columns.map(c => s"$c = d.$c").mkString(", ")}
        |WHEN NOT MATCHED$insertCondition THEN INSERT (${columns.mkString(", ")})
        |  VALUES (${columns.map(c => s"d.$c").mkString(", ")})""".stripMargin

  private def exactEquality(dataType: DataType): Boolean =
    dataType match {
      case BooleanType | ByteType | ShortType | IntegerType | LongType | DateType | TimestampType | TimestampNTZType |
          StringType =>
        true
      case _: DecimalType => true
      case _              => false
    }

  private def quote(name: String): String = "`" + name.replace("`", "``") + "`"
}
