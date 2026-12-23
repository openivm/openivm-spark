package org.openivm.spark.common

import java.util.Locale

import org.apache.spark.sql.catalyst.analysis.{UnresolvedAlias, UnresolvedAttribute, UnresolvedRelation}
import org.apache.spark.sql.catalyst.expressions.{And, EqualNullSafe, Exists, Expression, Literal}
import org.apache.spark.sql.catalyst.parser.ParserInterface
import org.apache.spark.sql.catalyst.plans.logical.{Filter, MergeIntoTable, Project, SubqueryAlias, UpdateAction}
import org.apache.spark.sql.types.{BooleanType, IntegerType}

import scala.util.Try

/** The repair a refresh program runs after it applies a floating-point SUM or AVG to its target.
  *
  * Adding signed changes in another order changes a floating-point sum, so the program recomputes from the sources
  * every group the refresh changed ([[SparkRefreshRewriter.repairChangedFloatingGroups]]), in three statements:
  * {{{
  *   CREATE OR REPLACE TEMP VIEW openivm_repair_rows_<h> AS
  *     WITH openivm_repair_scope AS (
  *       SELECT openivm_bad.<k>, ... FROM <target> openivm_bad
  *       WHERE true AND EXISTS (SELECT 1 FROM <changes> openivm_changed WHERE openivm_bad.<k> <=> openivm_changed.<c> ...))
  *     <every group of the scope, recomputed from the sources>
  *   MERGE INTO <target> openivm_target USING openivm_repair_rows_<h> openivm_repaired ON <keys>
  *     WHEN MATCHED THEN UPDATE SET <column> = openivm_repaired.<column>, ...
  *   DROP VIEW IF EXISTS openivm_repair_rows_<h>
  * }}}
  * A scalar aggregate has one group: its scope selects 1 when anything changed, and the MERGE matches on true.
  */
private[spark] object FloatingRepair {

  /** @param changed the relation that holds the refresh's changes, as its name parts
    * @param keys    each target key column the scope selects, with the column of `changed` it matches
    * @param matches each target key column the MERGE matches, with the repaired column it matches it to
    * @param sets    each target column the MERGE sets, with the repaired column it sets it to
    * @param rows    the view's query with a scope of the distinct keys of `changed`, which does not read the target.
    *                Once the refresh has written a row for every key of `changed`, the two scopes hold the same
    *                groups, and the query uses its scope only to test whether a group, or any group, is in it.
    */
  final case class Block(
      changed: Seq[String],
      keys: Seq[(String, String)],
      matches: Seq[(String, String)],
      sets: Seq[(String, String)],
      rows: String
  )

  private val View  = """(?s)^CREATE OR REPLACE TEMP VIEW (openivm_repair_rows_[0-9a-f]{16}) AS (.+)$""".r
  private val Scope = "WITH openivm_repair_scope AS "
  private val Uses  = """(?i)\bopenivm_repair_scope\b""".r
  private val Tests = """(?i)\bEXISTS\s*\(\s*SELECT\s+1\s+FROM\s+openivm_repair_scope\b""".r

  /** The repair `statements` run, when they are its three statements over a target that `isTarget` accepts. */
  def block(parser: ParserInterface, statements: Seq[String], isTarget: Seq[String] => Boolean): Option[Block] = {
    val (view, rows, merge) =
      statements.map(SparkRefreshRewriter.stripExecutionMarker(_).stripSuffix(";").trim) match {
        case Seq(View(view, rows), merge, drop) if drop == s"DROP VIEW IF EXISTS $view" => (view, rows, merge)
        case _                                                                          => return None
      }
    val m = Try(parser.parsePlan(merge)).toOption.collect { case m: MergeIntoTable => m }.getOrElse(return None)
    val (target, repaired) = (m.targetTable, m.sourceTable) match {
      case (t @ SubqueryAlias(_, tr: UnresolvedRelation), r @ SubqueryAlias(_, rr: UnresolvedRelation))
          if isTarget(tr.multipartIdentifier) && rr.multipartIdentifier == Seq(view) =>
        t.alias -> r.alias
      case _ => return None
    }
    val assignments = (m.matchedActions, m.notMatchedActions, m.notMatchedBySourceActions) match {
      case (Seq(u: UpdateAction), Seq(), Seq()) if u.condition.isEmpty => u.assignments
      case _                                                           => return None
    }
    val sets = assignments.map { a =>
      val column = a.key match {
        case UnresolvedAttribute(Seq(c))                                  => c
        case UnresolvedAttribute(Seq(q, c)) if q.equalsIgnoreCase(target) => c
        case _                                                            => return None
      }
      column -> qualified(a.value, repaired).getOrElse(return None)
    }
    val matches = pairs(m.mergeCondition, target, repaired).getOrElse(return None)

    if (!rows.startsWith(s"$Scope(")) return None
    val open  = Scope.length
    val close = SparkRefreshRewriter.findMatchingCloseParen(rows, open)
    if (close < 0) return None
    val (selected, changed, correlation) = Try(parser.parsePlan(rows.substring(open + 1, close))).toOption match {
      case Some(Project(selected, Filter(And(Literal(true, BooleanType), exists: Exists), bad: SubqueryAlias)))
          if bad.alias == "openivm_bad" && relation(bad).exists(isTarget) =>
        exists.plan match {
          case Project(Seq(one), Filter(condition, changes: SubqueryAlias))
              if changes.alias == "openivm_changed" && isOne(one) =>
            (selected, relation(changes).getOrElse(return None), condition)
          case _ => return None
        }
      case _ => return None
    }
    val keys = pairs(correlation, "openivm_bad", "openivm_changed").getOrElse(return None)
    def lower(columns: Seq[(String, String)]): Seq[String] = columns.map(_._1.toLowerCase(Locale.ROOT)).sorted
    val scope =
      if (keys.isEmpty && matches.isEmpty && selected.size == 1 && isOne(selected.head)) "1"
      else if (
        keys.nonEmpty && selected.map(qualified(_, "openivm_bad")) == keys.map(k => Some(k._1)) &&
        lower(matches) == lower(keys)
      ) keys.map { case (k, c) => s"openivm_changed.${quote(c)} AS ${quote(k)}" }.mkString(", ")
      else return None
    // The rest of the query only tests whether its scope, or a row of it, exists.
    val rest = rows.substring(close + 1)
    val uses = Uses.findAllMatchIn(rest).size
    if (uses == 0 || uses != Tests.findAllMatchIn(rest).size) return None
    val query = s"$Scope(SELECT DISTINCT $scope FROM ${changed.map(quote).mkString(".")} openivm_changed)$rest"
    if (Try(parser.parsePlan(query)).isFailure) None
    else Some(Block(changed, keys, matches, sets, query))
  }

  private def quote(name: String): String = s"`${name.replace("`", "``")}`"

  private def relation(alias: SubqueryAlias): Option[Seq[String]] = alias.child match {
    case r: UnresolvedRelation => Some(r.multipartIdentifier)
    case _                     => None
  }

  private def isOne(e: Expression): Boolean = e match {
    case UnresolvedAlias(Literal(1, IntegerType), _) => true
    case Literal(1, IntegerType)                     => true
    case _                                           => false
  }

  private def qualified(e: Expression, alias: String): Option[String] = e match {
    case UnresolvedAttribute(Seq(q, c)) if q.equalsIgnoreCase(alias) => Some(c)
    case _                                                           => None
  }

  /** The column pairs of `left` and `right` that `condition` matches null-safely; none when it is `true`. */
  private def pairs(condition: Expression, left: String, right: String): Option[Seq[(String, String)]] =
    condition match {
      case Literal(true, BooleanType) => Some(Seq.empty)
      case _ =>
        val matched = conjuncts(condition).map {
          case EqualNullSafe(l, r) =>
            (for (a <- qualified(l, left); b <- qualified(r, right)) yield a -> b)
              .orElse(for (a <- qualified(r, left); b <- qualified(l, right)) yield a -> b)
          case _ => None
        }
        if (matched.forall(_.isDefined)) Some(matched.flatten) else None
    }

  private def conjuncts(e: Expression): Seq[Expression] = e match {
    case And(l, r) => conjuncts(l) ++ conjuncts(r)
    case other     => Seq(other)
  }
}
