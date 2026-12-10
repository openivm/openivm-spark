package org.openivm.spark.commands

import java.util.Locale

import org.apache.spark.sql.catalyst.analysis.UnresolvedFunction
import org.apache.spark.sql.catalyst.parser.CatalystSqlParser
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, UnresolvedWith}

private[commands] object TemporalEligibility {
  final case class Binding(eligibilitySql: String, visibleSql: String)

  private val Daily           = "(?im),\\s*(daily_winners\\s+AS\\s*\\()".r
  private val EligibilityRead = "(?im)^(\\s*FROM\\s+)change_candidates(?=\\s*$)".r
  private val Branch = ("(?im)^( +FROM (?:`[^`]+`\\.)+`[^`]+` +AS ([sd]))[ \\t]*\\r?\\n" +
    "( +)WHERE ([^\\r\\n]+)").r
  private val DateCall   = "(?i)\\bCURRENT_DATE\\(\\)".r
  private val Identifier = "[a-z_][a-z0-9_]*"
  private val ClockAlias = "openivm_temporal_clock"

  private def currentDateCalls(plan: LogicalPlan): Int = {
    def expressionCount(expression: org.apache.spark.sql.catalyst.expressions.Expression): Int =
      expression.collect {
        case f: UnresolvedFunction if f.nameParts.map(_.toLowerCase(Locale.ROOT)) == Seq("current_date") => 1
      }.sum
    def count(node: LogicalPlan): Int = node match {
      case w: UnresolvedWith => count(w.child) + w.cteRelations.map(r => count(r._2)).sum
      case other =>
        other.expressions.map(expressionCount).sum + other.children.map(count).sum +
          other.subqueries.map(count).sum
    }
    count(plan)
  }

  private def eligibilityPredicate(alias: String, predicate: String): Boolean = {
    val literals = "'[^']*'".r.findAllIn(predicate).toList
    if (literals != List("'^[0-9]{6}$'", "'yyyyMM'", "'yyyyMM'", "'yyyyMM'")) return false
    val normalized = predicate.toLowerCase(Locale.ROOT).replace("`", "").replaceAll("\\s+", "")
    val month      = s"$alias.($Identifier)"
    val isoMonth   = "'yyyymm'"
    val expected = List(
      "(true)and(cast(",
      month,
      "asstring)rlike'^[0-9]{6}$'andcast(",
      s"$alias.",
      "\\1",
      "asstring)>=date_format(add_months(current_date(),-5),",
      isoMonth,
      ")andcast(",
      s"$alias.",
      "\\1",
      "asstring)<=date_format(current_date(),",
      isoMonth,
      "))and(",
      s"$alias.",
      "\\1",
      ">=date_format(date_sub(current_date(),179),",
      isoMonth,
      ")and",
      s"$alias.eventtime",
      ">=cast(date_sub(current_date(),179)astimestamp)and",
      s"$alias.eventtime",
      "<cast(date_add(current_date(),1)astimestamp))"
    )
    val pattern = expected.zipWithIndex.map {
      case (text, 1)  => s"${java.util.regex.Pattern.quote(s"$alias.")}($Identifier)"
      case ("\\1", _) => "\\1"
      case (text, _)  => java.util.regex.Pattern.quote(text)
    }.mkString
    normalized.matches(pattern)
  }

  def bind(sql: String, clockIdent: String, helperIdent: String): Option[Binding] = {
    if (
      !sql.toLowerCase(Locale.ROOT).contains("current_date") ||
      sql.toLowerCase(Locale.ROOT).contains(ClockAlias)
    ) return None
    val parsed = CatalystSqlParser.parsePlan(sql)
    val ctes = parsed match {
      case withCte: UnresolvedWith => withCte.cteRelations.map(_._1.toLowerCase(Locale.ROOT))
      case _                       => return None
    }
    val head  = Seq("source_rows", "upsert_payload_rows", "upsert_candidates")
    val split = Seq("change_candidates", "daily_winners")
    if (
      !ctes.startsWith(head ++ split) &&
      !ctes.startsWith(head ++ Seq("raw_delete_candidates", "delete_candidates") ++ split)
    ) return None
    val splits = Daily.findAllMatchIn(sql).toVector
    if (splits.size != 1 || currentDateCalls(parsed) != 10) return None
    val cut      = splits.head
    val prefix   = sql.take(cut.start)
    val tail     = "WITH " + sql.drop(cut.start(1))
    val branches = Branch.findAllMatchIn(prefix).filter(m => DateCall.findFirstIn(m.group(4)).nonEmpty).toVector
    if (
      branches.map(_.group(2).toLowerCase(Locale.ROOT)) != Vector("s", "d") ||
      !branches.forall(m => eligibilityPredicate(m.group(2).toLowerCase(Locale.ROOT), m.group(4))) ||
      DateCall.findAllIn(prefix).size != 10 || DateCall.findFirstIn(tail).nonEmpty
    ) return None
    val references = EligibilityRead.findAllMatchIn(tail).toVector
    if (
      references.size != 1 || !tail.toLowerCase(Locale.ROOT).contains("max_by(") ||
      !tail.toLowerCase(Locale.ROOT).contains("window(")
    ) return None
    val helper = branches.reverse.foldLeft(prefix) { (body, branch) =>
      val predicate = DateCall.replaceAllIn(branch.group(4), s"$ClockAlias.day_value")
      val replacement =
        s"${branch.group(1)}\n${branch.group(3)}JOIN $clockIdent AS $ClockAlias ON $predicate\n${branch.group(3)}WHERE TRUE"
      body.patch(branch.start, replacement, branch.end - branch.start)
    } + "\nSELECT * FROM change_candidates"
    val reference = references.head
    val visible   = tail.patch(reference.start, reference.group(1) + helperIdent, reference.end - reference.start)
    Some(Binding(helper, visible))
  }
}
