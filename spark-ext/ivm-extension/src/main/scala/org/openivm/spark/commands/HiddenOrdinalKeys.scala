package org.openivm.spark.commands

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.analysis.{
  UnresolvedAlias,
  UnresolvedFunction,
  UnresolvedRelation,
  UnresolvedStar,
  UnresolvedSubqueryColumnAliases
}
import org.apache.spark.sql.catalyst.expressions.{
  Alias,
  Attribute,
  EqualNullSafe,
  EqualTo,
  Expression,
  PredicateHelper,
  RowNumber,
  SpecialFrameBoundary,
  WindowExpression,
  WindowFrame,
  WindowSpecDefinition
}
import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.apache.spark.sql.catalyst.parser.CatalystSqlParser
import org.apache.spark.sql.catalyst.plans.logical.{
  Aggregate,
  Filter,
  Join,
  LogicalPlan,
  Project,
  Sort,
  SubqueryAlias,
  UnresolvedHint,
  UnresolvedWith,
  Window,
  WithWindowDefinition
}

import java.util.Locale
import java.util.regex.Pattern
import scala.util.Try

/** A global ROW_NUMBER whose ordering needs columns the view doesn't output, up to the prefix CREATE proves unique,
  * keeps them as hidden columns of the view's backing table (#374). The physical load that CREATE stores, and every
  * refresh runs, carries each one from the SELECT that numbers the rows up to its output, and the public view leaves
  * them out. The ordinal suffix then renumbers the stored rows by them. A load this can't rewrite exactly keeps its
  * refusal.
  *
  * A view of the first row of each partition of one input keeps the partition keys it doesn't output unchanged the same
  * way. A stored row then names its partition, so rows added to the input are ranked against the stored rows alone.
  */
private[commands] object HiddenOrdinalKeys extends PredicateHelper {

  /** The hidden columns a view keeps for its ordinal or its partitions, by physical name, as a JSON array. */
  val Property = "_ivm_ordinal_hidden_keys"

  private val Name          = "openivm_ordinal_key_"
  private val PartitionName = "openivm_partition_key_"

  /** `sql` is the physical load and `plan` its analyzed plan, whose output ends with the hidden `columns`. */
  final case class Carried(sql: String, plan: LogicalPlan, columns: Seq[String])

  private val json = new com.fasterxml.jackson.databind.ObjectMapper()

  def encode(columns: Seq[String]): String = json.writeValueAsString(columns.toArray)

  def decode(properties: Map[String, String]): Seq[String] =
    properties
      .get(Property)
      .flatMap(value => Try(json.readValue(value, classOf[Array[String]]).toSeq).toOption)
      .getOrElse(Nil)

  /** The load to carry the keys in. The compiled load renames every column and spells STRUCT(*) as its fields, so
    * when it outputs the definition's columns and no others, the keys are carried in the definition, which then becomes
    * the load CREATE stores and every refresh runs, with the definition's own types.
    */
  def source(spark: SparkSession, definition: String, load: String, analyzed: LogicalPlan): String = {
    def names(plan: LogicalPlan) = plan.output.map(_.name.toLowerCase(Locale.ROOT))
    if (load == definition) definition
    else
      Try(spark.sql(load).queryExecution.analyzed)
        .filter(names(_) == names(analyzed))
        .map(_ => definition)
        .getOrElse(load)
  }

  /** The physical load `body` with the hidden sort keys of its ordinal carried to its output, when it needs any. */
  def carry(spark: SparkSession, body: => String, proven: OrdinalSuffix.Prefix): Option[Carried] =
    carry(spark, body, Name, partitioned = false)(WindowPartitionKeys.hiddenOrdinalKeys(_, proven))

  /** The physical load `body` with the partition keys that the view of `analyzed` hides carried to its output, when a
    * refresh can then rank added rows against the stored ones.
    */
  def carryPartition(spark: SparkSession, analyzed: LogicalPlan, body: => String): Option[Carried] =
    if (WindowRankOne.hiddenKeys(analyzed).isEmpty) None
    else
      carry(spark, body, PartitionName, partitioned = true)(WindowRankOne.hiddenKeys).filter { carried =>
        WindowRankOne.withTies(carried.plan, hiddenOrder = true).exists { case (shape, _) =>
          shape.stableInput && WindowRankOne.mergeableSchema(carried.plan.schema, shape)
        }
      }

  private def carry(spark: SparkSession, body: => String, name: String, partitioned: Boolean)(
      keys: LogicalPlan => Seq[Attribute]
  ): Option[Carried] =
    Try {
      val load     = body
      val analyzed = spark.sql(load).queryExecution.analyzed
      val hidden   = keys(analyzed)
      val taken    = analyzed.output.map(_.name.toLowerCase(Locale.ROOT)).toSet
      val columns  = hidden.indices.map(i => s"$name$i")
      val expected = (analyzed.output.map(a => a.name -> a.dataType) ++ columns.zip(hidden.map(_.dataType))).map {
        case (name, dataType) => name.toLowerCase(Locale.ROOT) -> dataType
      }
      if (hidden.isEmpty || columns.exists(taken.contains) || !anchored(analyzed)) None
      else
        // A qualified name finds the key when the window reads two relations that share it; a CTE chain needs none.
        Seq(true, false).iterator
          .map { qualified =>
            rewrite(load, hidden.map(spell(_, qualified)), columns, partitioned).flatMap { sql =>
              Try(spark.sql(sql).queryExecution.analyzed).toOption
                .filter(_.output.map(a => a.name.toLowerCase(Locale.ROOT) -> a.dataType) == expected)
                .map(Carried(sql, _, columns))
            }
          }
          .collectFirst { case Some(carried) => carried }
    }.toOption.flatten

  // A refresh traces each join below the ordinal by an equality between its sides, so a view whose ordinal reads a join
  // without one, such as a cross join to several rows of bounds, keeps its refusal. A CTE's joins count where it's read.
  private def anchored(plan: LogicalPlan): Boolean =
    InlineCTE(alwaysInline = true)(plan)
      .collect { case w: Window if w.partitionSpec.isEmpty => w }
      .forall(_.child.collect { case j: Join => j }.forall { j =>
        j.condition.exists(splitConjunctivePredicates(_).exists {
          case EqualTo(l, r)       => across(j, l, r)
          case EqualNullSafe(l, r) => across(j, l, r)
          case _                   => false
        })
      })

  private def across(j: Join, l: Expression, r: Expression): Boolean =
    l.references.nonEmpty && r.references.nonEmpty &&
      ((l.references.subsetOf(j.left.outputSet) && r.references.subsetOf(j.right.outputSet)) ||
        (l.references.subsetOf(j.right.outputSet) && r.references.subsetOf(j.left.outputSet)))

  private def quote(name: String): String = s"`${name.replace("`", "``")}`"

  private def spell(key: Attribute, qualified: Boolean): String =
    ((if (qualified) key.qualifier.lastOption.toSeq else Nil) :+ key.name).map(quote).mkString(".")

  /** A SELECT on the way from the output down to the window, with the CTE it defines when that names its columns. */
  private final case class Select(list: Seq[Expression], cte: Option[String])

  private def rewrite(sql: String, keys: Seq[String], columns: Seq[String], partitioned: Boolean): Option[String] =
    numbering(sql, partitioned).flatMap { selects =>
      val edits = selects.zipWithIndex.map { case (select, i) =>
        val items =
          if (i == selects.size - 1) keys.zip(columns).map { case (key, column) => s"$key AS ${quote(column)}" }
          else if (select.list.exists(_.isInstanceOf[UnresolvedStar])) Nil
          else columns.map(quote)
        for {
          list <- if (items.isEmpty) Some(Nil) else end(select.list.last).map(at => Seq(at + 1 -> listed(items)))
          cte <- select.cte
            .fold(Option(Seq.empty[(Int, String)]))(columnList(sql, _).map(at => Seq(at -> listed(columns.map(quote)))))
        } yield list ++ cte
      }
      if (edits.exists(_.isEmpty)) None
      else
        Some(edits.flatten.flatten.sortBy(-_._1).foldLeft(sql) { case (text, (at, inserted)) =>
          text.substring(0, at) + inserted + text.substring(at)
        })
    }

  private def listed(items: Seq[String]): String = items.mkString(", ", ", ", "")

  // The SELECTs from the output down to the one that numbers the rows, all of them or those of each partition.
  private def numbering(sql: String, partitioned: Boolean): Option[List[Select]] =
    Try(CatalystSqlParser.parsePlan(sql)).toOption
      .flatMap(path(_, Map.empty, None, Set.empty))
      .map(selects => selects.take(selects.indexWhere(_.list.exists(numbers(_, partitioned))) + 1))
      .filter(_.nonEmpty)

  // The SELECTs from the output down. Only a filter, a sort or a reference to a CTE, each read once, may sit between
  // them; anything else can't pass a column through unchanged.
  private def path(
      plan: LogicalPlan,
      ctes: Map[String, LogicalPlan],
      cte: Option[String],
      read: Set[String]
  ): Option[List[Select]] = plan match {
    case w: UnresolvedWith =>
      // Spark 4 adds a field to each CTE relation; its name and plan come first on every line.
      val defined = w.cteRelations.map(r => r._1.toLowerCase(Locale.ROOT) -> (r._2: LogicalPlan))
      path(w.child, ctes ++ defined, cte, read)
    case alias: SubqueryAlias =>
      alias.child match {
        case columns: UnresolvedSubqueryColumnAliases => path(columns.child, ctes, Some(alias.alias), read)
        case child                                    => path(child, ctes, None, read)
      }
    case r: UnresolvedRelation if r.multipartIdentifier.size == 1 =>
      val name = r.multipartIdentifier.head.toLowerCase(Locale.ROOT)
      if (read.contains(name)) None else ctes.get(name).flatMap(path(_, ctes, None, read + name))
    case f: Filter               => path(f.child, ctes, cte, read)
    case s: Sort                 => path(s.child, ctes, cte, read)
    case h: UnresolvedHint       => path(h.child, ctes, cte, read)
    case w: WithWindowDefinition => path(w.child, ctes, cte, read)
    case p: Project              => Some(Select(p.projectList, cte) :: path(p.child, ctes, None, read).getOrElse(Nil))
    case a: Aggregate            => Some(List(Select(a.aggregateExpressions, cte)))
    case _                       => None
  }

  private def numbers(e: Expression, partitioned: Boolean): Boolean = e.exists {
    case WindowExpression(function, spec: WindowSpecDefinition) if spec.partitionSpec.nonEmpty == partitioned =>
      function match {
        case f: UnresolvedFunction => f.nameParts.lastOption.exists(_.equalsIgnoreCase("row_number"))
        case _: RowNumber          => true
        case _                     => false
      }
    case _ => false
  }

  // Where a SELECT item ends in the text: its alias, when it has one, ends the item. The parser gives an item without
  // an alias the origin of its whole SELECT, so such an item ends where its expression does. Every statement shares the
  // objects for an unwritten frame and its bounds, which keep the origin of the first statement that used them.
  private def end(item: Expression): Option[Int] = item match {
    case unnamed: UnresolvedAlias => end(unnamed.child)
    case named: Alias             => named.origin.stopIndex
    case _ =>
      val stops = item.collect {
        case e if !e.isInstanceOf[WindowFrame] && !e.isInstanceOf[SpecialFrameBoundary] => e.origin.stopIndex
      }.flatten
      if (stops.isEmpty) None else Some(stops.max)
  }

  // Where the column list of the CTE `name (a, b, ...) AS (` closes, when the text defines it exactly once.
  private def columnList(sql: String, name: String): Option[Int] = {
    val named = s"(?:`${Pattern.quote(name.replace("`", "``"))}`|${Pattern.quote(name)})"
    s"(?is)(?<![\\w`])$named\\s*\\(([^()]*)\\)\\s*AS\\s*\\(".r.findAllMatchIn(sql).toList match {
      case Seq(m) => Some(m.end(1))
      case _      => None
    }
  }
}
