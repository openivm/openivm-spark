package org.openivm.spark.commands

import org.apache.spark.internal.Logging
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.analysis.UnresolvedAttribute
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.apache.spark.sql.catalyst.plans.LeftOuter
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.execution.datasources.LogicalRelation
import org.openivm.spark.common.{MvProjectionSource, SparkRefreshRewriter, StagingDeltaView}

import scala.util.control.NonFatal

private[commands] object LeftJoinAffectedKeys extends PredicateHelper with Logging {
  val EnabledKey = "spark.openivm.refresh.leftJoinAffectedKeys.enabled"

  /** A left-deep chain of lookups independent of one another can change only
    * when the preserved row changes or a signed lookup row joins it.
    */
  def query(
      spark: SparkSession,
      querySql: String,
      sources: Seq[String],
      active: Set[String],
      compiled: SparkRefreshRewriter.LeftJoinRepairSource
  ): Option[String] = try {
    val parser   = spark.sessionState.sqlParser
    val resolver = spark.sessionState.conf.resolver
    val ids      = sources.map(source => source -> parser.parseTableIdentifier(source))
    if (ids.map(_._2.table.toLowerCase(java.util.Locale.ROOT)).distinct.size != ids.size) return None

    def known(id: TableIdentifier): Option[String] =
      ids.collectFirst {
        case (source, candidate) if resolver(candidate.table, id.table) && candidate.database == id.database => source
      }
    def sourceOf(node: LogicalPlan): Option[String] = node match {
      case view: View if MvProjectionSource.isProjection(view) => known(view.desc.identifier)
      case relation: LogicalRelation => relation.catalogTable.flatMap(t => known(t.identifier))
      case _                         => None
    }
    def safe(node: LogicalPlan): Boolean = node.expressions.forall { expression =>
      expression.deterministic && !SubqueryExpression.hasSubquery(expression) &&
      !expression.exists(e => Set("current_date", "current_timestamp", "localtimestamp", "now").contains(e.prettyName))
    }
    final case class Input(source: String, columns: AttributeMap[Attribute])
    def projected(columns: Seq[NamedExpression], in: Input): Input =
      in.copy(columns = AttributeMap(columns.flatMap {
        case a: Attribute               => in.columns.get(a).map(a -> _)
        case a @ Alias(b: Attribute, _) => in.columns.get(b).map(a.toAttribute -> _)
        case _                          => None
      }))
    def input(node: LogicalPlan): Option[Input] = sourceOf(node)
      .map { source =>
        Input(source, AttributeMap(node.output.map(a => a -> a)))
      }
      .orElse {
        if (!safe(node)) None
        else
          node match {
            case Project(columns, child) => input(child).map(projected(columns, _))
            case Filter(_, child)        => input(child)
            case Distinct(child)         => input(child)
            case alias: SubqueryAlias    => input(alias.child)
            case _                       => None
          }
      }

    def root(node: LogicalPlan): LogicalPlan = node match {
      case Project(_, child) if safe(node) => root(child)
      case Filter(_, child) if safe(node)  => root(child)
      case alias: SubqueryAlias            => root(alias.child)
      case _                               => node
    }
    def joins(node: LogicalPlan): (LogicalPlan, Seq[Join]) = node match {
      case join: Join =>
        val (left, chain) = joins(join.left)
        (left, chain :+ join)
      case other => (other, Seq.empty)
    }

    val analyzed        = InlineCTE(alwaysInline = true)(spark.sql(querySql).queryExecution.analyzed)
    val (left, lookups) = joins(root(analyzed))
    if (lookups.isEmpty) return None
    val base       = input(left).getOrElse(return None)
    val baseId     = ids.find(_._1 == base.source).get._2
    val compiledId = parser.parseTableIdentifier(compiled.relation)
    val sameBase   = resolver(compiledId.table, baseId.table) && compiledId.database == baseId.database
    val pinnedBase =
      compiledId.database.isEmpty && resolver(compiledId.table, s"openivm_source_snapshot_${baseId.table}")
    if (!sameBase && !pinnedBase) return None
    val key = parser.parseExpression(compiled.column) match {
      case attr: UnresolvedAttribute if attr.nameParts.size == 1 => attr.nameParts.head
      case _                                                     => return None
    }
    if (!base.columns.values.exists(a => resolver(a.name, key))) return None
    val right = lookups.map { join =>
      if (join.joinType != LeftOuter || join.hint != JoinHint.NONE || !safe(join)) return None
      val lookup = input(join.right).getOrElse(return None)
      def qualify(a: Attribute, b: Attribute): Option[(Expression, Expression)] =
        for {
          leftColumn  <- base.columns.get(a)
          rightColumn <- lookup.columns.get(b)
        } yield (
          UnresolvedAttribute(Seq("openivm_key_base", leftColumn.name)),
          UnresolvedAttribute(Seq("openivm_key_delta", rightColumn.name))
        )
      val terms = splitConjunctivePredicates(join.condition.getOrElse(return None)).map {
        case equal: BinaryComparison =>
          val pair = (equal.left, equal.right) match {
            case (a: Attribute, b: Attribute) => qualify(a, b).orElse(qualify(b, a))
            case _                            => None
          }
          (equal, pair) match {
            case (_: EqualTo, Some((a, b)))       => EqualTo(a, b).sql
            case (_: EqualNullSafe, Some((a, b))) => EqualNullSafe(a, b).sql
            case _                                => return None
          }
        case _ => return None
      }
      lookup.source -> terms.mkString(" AND ")
    }
    val observed = base.source +: right.map(_._1)
    if (observed.distinct.size != observed.size || observed.toSet != sources.toSet) return None

    def quote(s: String): String      = "`" + s.replace("`", "``") + "`"
    def delta(source: String): String = quote(StagingDeltaView.deltaViewName(source))
    val direct =
      if (active(base.source))
        Seq(s"SELECT ${quote(key)} AS openivm_left_key FROM ${delta(base.source)}")
      else Seq.empty
    val dependent = right.collect {
      case (source, predicate) if active(source) =>
        s"""SELECT openivm_key_base.${quote(key)} AS openivm_left_key
           |FROM ${compiled.relation} AS openivm_key_base
           |LEFT SEMI JOIN ${delta(source)} AS openivm_key_delta ON $predicate""".stripMargin
    }
    val arms = direct ++ dependent
    if (arms.isEmpty) None
    else Some(s"SELECT DISTINCT openivm_left_key FROM (${arms.mkString("\nUNION ALL\n")}) openivm_affected_rows")
  } catch {
    case NonFatal(error) =>
      logDebug("Retaining native delta calculation for an unsupported outer join", error)
      None
  }
}
