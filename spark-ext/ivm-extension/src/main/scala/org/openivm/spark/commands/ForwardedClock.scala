package org.openivm.spark.commands

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, CollectSet, Count, Max, Min}
import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.functions.{lit, when}
import org.apache.spark.sql.types.TimestampType
import org.openivm.spark.common.{CdfChangeBatch, DeltaTableVersion, MvCatalog, MvMetadata, StatementSnapshots}

/** A direct clock rewrite keeps the old bag, replacing just one uniform non-null
  * timestamp. A consumer can carry this substitution through aliases, MAX/MIN
  * and ordering by the bare attribute. Nulls introduced by outer joins stay null.
  * Mixing clocks or testing one against a predicate requires the normal refresh.
  */
private[commands] object ForwardedClock {
  val Property = "_ivm_clock_rewrite"

  private def token(id: String, from: Long, to: Long): String = s"$id:$from:$to:"

  final case class Stamp(column: String, micros: Option[Long] = None)

  def marker(meta: MvMetadata, version: Long, stamp: Stamp): Option[(String, String)] =
    meta.properties
      .get(MvMetadata.TargetDeltaTableIdKey)
      .filter(_ => version == meta.lastVersion + 1L)
      .map { id =>
        val prefix = token(id, meta.lastVersion, version)
        // Keep the exact literal from the writer under the same one-commit proof. An
        // older reader declines the new prefix and still understands legacy markers.
        Property -> stamp.micros.fold(prefix + stamp.column)(t => s"v2:$prefix$t:${stamp.column}")
      }

  private[commands] def decode(value: String, id: String, from: Long, to: Long): Stamp = {
    val prefix = token(id, from, to)
    if (value.startsWith(prefix)) Stamp(value.substring(prefix.length))
    else {
      require(value.startsWith("v2:" + prefix))
      val rest = value.substring(3 + prefix.length)
      val end  = rest.indexOf(':')
      require(end > 0)
      Stamp(rest.substring(end + 1), Some(rest.substring(0, end).toLong))
    }
  }

  private def projected(expressions: Seq[NamedExpression], input: Map[ExprId, String]): Map[ExprId, String] =
    expressions.flatMap { e =>
      val body = e match {
        case a: Alias => a.child
        case v        => v
      }
      if (!body.references.exists(a => input.contains(a.exprId))) None
      else {
        val attr = body match {
          case a: Attribute => a
          case a: AggregateExpression if a.filter.isEmpty =>
            a.aggregateFunction match {
              case Max(v: Attribute) => v
              case Min(v: Attribute) => v
              case _                 => throw new IllegalArgumentException("Unproven aggregate on a clock")
            }
          case _ => throw new IllegalArgumentException("Derived expression on a clock")
        }
        Some(e.exprId -> input(attr.exprId))
      }
    }.toMap

  // Keep the output of unordered aggregates off this path. E.g. even a
  // payload-only rewrite can change the order of a floating-point sum.
  def safeAggregate(a: Aggregate): Boolean = {
    def safe(e: Expression): Boolean = e match {
      case SortArray(a: AggregateExpression, _: Literal) if a.aggregateFunction.isInstanceOf[CollectSet] => true
      case ae: AggregateExpression =>
        ae.aggregateFunction match {
          case _: Max | _: Min | _: Count => true
          case _                          => false
        }
      case _ => e.children.forall(safe)
    }
    a.aggregateExpressions.forall(safe)
  }

  private[commands] def trace(
      plan: LogicalPlan,
      sourceOf: LogicalPlan => Option[String],
      columns: Map[String, String]
  ): Map[String, String] = {
    val seen = scala.collection.mutable.Set.empty[String]
    // A lexicographic sort of bare columns keeps the same order when a uniform timestamp moves.
    // The tuple itself changes, so reject any use except a bare window order key.
    val sortTuples = scala.collection.mutable.Set.empty[ExprId]
    def walk(p: LogicalPlan): Map[ExprId, String] = sourceOf(p) match {
      case Some(source) =>
        columns.get(source) match {
          case None => Map.empty
          case Some(name) =>
            val a = p.output.filter(_.name == name)
            require(a.size == 1 && a.head.dataType == TimestampType)
            seen += source
            Map(a.head.exprId -> source)
        }
      case None =>
        val children = p.children.map(walk)
        val input    = children.flatten.toMap
        require(input.size == children.map(_.size).sum)
        def stable(e: Expression): Boolean = !e.references.exists(a => input.contains(a.exprId) || sortTuples(a.exprId))
        if (sortTuples.nonEmpty && !p.isInstanceOf[Window])
          p.expressions.foreach {
            case _: Attribute if p.isInstanceOf[Project] =>
            case e => require(!e.references.exists(a => sortTuples(a.exprId)), "Clock tuple read outside window order")
          }
        p match {
          case pr: Project =>
            val fields = pr.projectList.filterNot {
              case a @ Alias(s: CreateNamedStruct, _) if !stable(s) && s.valExprs.forall(_.isInstanceOf[Attribute]) =>
                sortTuples += a.exprId
                true
              case _ => false
            }
            projected(fields, input)
          case a: Aggregate if a.groupingExpressions.forall(stable) && safeAggregate(a) =>
            projected(a.aggregateExpressions, input)
          case _: SubqueryAlias                      => input
          case f: Filter if stable(f.condition)      => input
          case j: Join if j.condition.forall(stable) => input.filter { case (id, _) => j.output.exists(_.exprId == id) }
          case s: Sort if !s.global && s.order.forall(stable) => input
          case w: Window
              if w.partitionSpec.forall(stable) && w.orderSpec
                .forall(o => stable(o) || o.child.isInstanceOf[Attribute]) &&
                w.windowExpressions.forall {
                  case Alias(WindowExpression(_: RowNumber | _: DenseRank, _), _) => true
                  case _                                                          => false
                } =>
            input
          case _ => throw new IllegalArgumentException("Unproven clock lineage")
        }
    }
    val clocks = walk(plan)
    require(!plan.output.exists(a => sortTuples(a.exprId)), "A clock tuple is returned")
    require(seen.toSet == columns.keySet)
    require(plan.output.map(_.name.toLowerCase(java.util.Locale.ROOT)).distinct.size == plan.output.size)
    plan.output.flatMap(a => clocks.get(a.exprId).map(a.name -> _)).toMap
  }

  def apply(
      spark: SparkSession,
      meta: MvMetadata,
      proof: StatementClockProjection.Proof,
      batches: Seq[CdfChangeBatch],
      old: DataFrame
  ): DataFrame = {
    val changed = batches.map(b => b.baseTable -> b).toMap
    val current = proof.snapshot.sources
    require(
      proof.day.exists(_.stillToday) && batches.nonEmpty && changed.size == batches.size && changed.keySet.subsetOf(
        current.map(_.name).toSet
      )
    )
    val previous = current.map(s => changed.get(s.name).fold(s)(b => s.copy(version = b.startVersionExclusive)))
    require(
      meta.properties
        .get(StatementClockProjection.Property)
        .exists(proof.snapshot.copy(sources = previous).encodings(meta.lastVersion).contains)
    )
    lazy val plan = InlineCTE(alwaysInline = true)(StatementSnapshots.analysis(spark, meta.querySql))
    propagate(spark, meta, current, changed, old, plan)
  }

  // ClockedCdf already checked the consumed versions and the pinned Delta
  // identities. Still require one certified clock-only commit per input.
  def onPinned(input: ClockedCdf.Inputs, plan: LogicalPlan): Option[DataFrame] = scala.util.Try {
    val current = input.pinned.sources.map(s => FullSourceSnapshot.Source(s.name, s.dataPath, s.tableId, s.version))
    val changed = input.batches.map(b => b.baseTable -> b).toMap
    require(
      changed.nonEmpty && changed.size == input.batches.size && changed.keySet.subsetOf(current.map(_.name).toSet)
    )
    propagate(
      input.spark,
      input.meta,
      current,
      changed,
      StatementClockProjection.previousRows(input.spark, input.meta),
      plan
    )
  }.toOption

  private def propagate(
      spark: SparkSession,
      meta: MvMetadata,
      current: Seq[FullSourceSnapshot.Source],
      changed: Map[String, CdfChangeBatch],
      old: => DataFrame,
      plan: => LogicalPlan
  ): DataFrame = {
    val stamps = current.flatMap { source =>
      changed.get(source.name).map { b =>
        require(
          b.hasBaseline && b.endVersionInclusive == source.version && b.startVersionExclusive + 1L == source.version
        )
        val m = MvCatalog.lookupRelation(spark, spark.sessionState.sqlParser.parseTableIdentifier(source.name)).get
        require(
          m.lastVersion == source.version && m.properties.get(MvMetadata.TargetDeltaTableIdKey).contains(source.tableId)
        )
        val log = DeltaTableVersion.deltaLogOption(spark, m.location).get
        CdfCreateSnapshots.verifyChanges(log, source.tableId, b.startVersionExclusive, source.version)
        source.name -> decode(m.properties(Property), source.tableId, b.startVersionExclusive, source.version)
      }
    }.toMap
    val sourceOf  = WindowRefreshSources.resolve(spark, meta.sourceTables).get
    val forwarded = trace(plan, sourceOf, stamps.map { case (name, stamp) => name -> stamp.column })
    val times = forwarded.values.toSet.toSeq.map { name: String =>
      val s = current.find(_.name == name).get
      val rows = spark.read
        .format("delta")
        .option("ignoreMissingFiles", "false")
        .option("ignoreCorruptFiles", "false")
        .option("versionAsOf", s.version)
        .load(s.path)
      CdfCreateSnapshots.verifyRead(rows, name, s.path, s.tableId, s.version)
      val stamp = stamps(name)
      val field = rows.col("`" + stamp.column.replace("`", "``") + "`")
      name -> (stamp.micros match {
        case Some(micros) =>
          require(rows.select(field).schema.head.dataType == TimestampType)
          org.apache.spark.sql.functions.expr(s"timestamp_micros($micros)")
        case None =>
          val row = LockedDeltaScan.pinned(rows, s.version).select(field).head()
          require(!row.isNullAt(0))
          lit(row.get(0))
      })
    }.toMap
    forwarded.foldLeft(old) { case (frame, (out, source)) =>
      val field = frame.col("`" + out.replace("`", "``") + "`")
      frame.withColumn(out, when(field.isNotNull, times(source)).otherwise(field))
    }
  }
}
