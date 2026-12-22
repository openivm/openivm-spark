package org.openivm.spark.common

import java.util.Locale

/** Recognises an aggregate refresh program that already deletes its emptied groups.
  *
  * OpenIVM ends an aggregate program with
  * `DELETE FROM <data> WHERE COALESCE(<c1>, 0) = 0 AND COALESCE(<c2>, 0) = 0 ...` over the view's
  * COUNT-type columns. Each of them counts a subset of the rows that the group's COUNT(*) column
  * counts, so when that COUNT(*) column is one of the conjuncts the statement removes every row
  * whose COUNT(*) is zero. If no later statement writes the target, a second
  * `DELETE ... WHERE <count> = 0` scans the target and finds nothing to remove.
  */
private[spark] object EmptyGroupDelete {

  private val Ident        = """(?:`(?:``|[^`])+`|[A-Za-z_][A-Za-z0-9_]*)"""
  private val QualifiedRef = s"""($Ident(?:\\s*\\.\\s*$Ident)*)"""
  private val DeleteRe     = s"""(?is)^\\s*DELETE\\s+FROM\\s+$QualifiedRef\\s+WHERE\\s+(.+?)\\s*;?\\s*$$""".r
  private val WriteRe =
    s"""(?is)\\b(?:MERGE\\s+INTO|INSERT\\s+INTO|INSERT\\s+OVERWRITE(?:\\s+TABLE)?|UPDATE|DELETE\\s+FROM)\\s+$QualifiedRef""".r
  private val ConjunctRe = s"""(?is)^\\(?\\s*COALESCE\\s*\\(\\s*($Ident)\\s*,\\s*0\\s*\\)\\s*=\\s*0\\s*\\)?$$""".r
  private val AndRe      = """(?i)\s+AND\s+""".r

  private val Column     = """(?:[A-Za-z_][A-Za-z0-9_]*|`[A-Za-z_][A-Za-z0-9_]*`)"""
  private val ColumnList = s"$Column(?:, $Column)*"
  private val GroupKeys  = s" group by ($ColumnList)\\) MERGE INTO ".r
  private val InsertCols = s" WHEN NOT MATCHED THEN INSERT \\(($ColumnList)\\) VALUES ".r

  /** Fold only the native signed, grouped upsert and its exact cleanup. The scratch CTAS
    * and optional cascade companion still run in order. Unmatched source rows can net to
    * zero too; the target-only arm retains the original whole-table cleanup.
    *
    * @return the index of the folded upsert, the MERGE that replaces it and the group keys
    */
  def atomicMerge(
      sql: Seq[String],
      target: String,
      viewDeltaPath: String,
      countColumn: String,
      countAliases: Set[String]
  ): Option[(Int, String, Seq[String])] = {
    val stage = s"delta.`${viewDeltaPath.replace("`", "``")}`"
    if (sql.headOption.flatMap(SparkRefreshRewriter.extractViewDeltaCtasBody(_, viewDeltaPath)).isEmpty) return None
    val index = if (sql.lift(1).exists(_.startsWith(s"INSERT INTO $stage ("))) 2 else 1
    val cleanup = sql.drop(index) match {
      case Seq(_) => None
      case Seq(_, DeleteRe(ref, where)) if ref == target =>
        if (AndRe.split(where).exists(c => c.trim.startsWith("(") != c.trim.endsWith(")"))) return None
        Some(countColumns(where))
      case _ => return None
    }
    val merge = sql(index).trim
      .stripSuffix(";")
      .replaceAll("\\s+", " ")
      .replaceFirst("^WITH refresh_cte AS \\( ", "WITH refresh_cte AS (")
    def columns(re: scala.util.matching.Regex): Seq[String] =
      re.findFirstMatchIn(merge).map(_.group(1).split(", ").toVector).getOrElse(Nil)
    val keys     = columns(GroupKeys)
    val all      = columns(InsertCols)
    val measures = all.drop(keys.size)
    if (keys.isEmpty || !all.startsWith(keys) || all.map(normalize).distinct.size != all.size) return None
    val count = measures.find(c => unquote(c) == countColumn).getOrElse(return None)

    val sums     = measures.map(c => s"sum(openivm_multiplicity * $c) as $c")
    val by       = keys.mkString(", ")
    val equality = if (merge.contains(" IS NOT DISTINCT FROM ")) "IS NOT DISTINCT FROM" else "<=>"
    val on       = keys.map(k => s"v.$k $equality d.$k").mkString(" AND ")
    val head = s"WITH refresh_cte AS (select $by, ${sums.mkString(", ")} from $stage group by $by) " +
      s"MERGE INTO $target v USING refresh_cte d ON $on"
    def added(c: String): String = s"COALESCE(v.$c + d.$c, v.$c, d.$c)"
    val measureNames             = measures.map(unquote).toSet
    val nonNullCounts = all.zipWithIndex.collect {
      case (c, i) if measureNames(s"openivm_nonnull_sum_count_$i") => c -> s"openivm_nonnull_sum_count_$i"
    }.toMap
    def value(c: String, expr: String => String): String =
      nonNullCounts.get(c).fold(expr(c))(n => s"CASE WHEN ${expr(n)} = 0 THEN NULL ELSE ${expr(c)} END")
    val updates = measures.map(c => s"$c = ${value(c, added)}").mkString(", ")
    val values  = all.map(c => value(c, name => s"d.$name")).mkString(", ")
    val update  = s"WHEN MATCHED THEN UPDATE SET $updates"
    val insert  = s"INSERT (${all.mkString(", ")}) VALUES ($values)"
    if (merge != s"$head $update WHEN NOT MATCHED THEN $insert" || nonNullCounts.contains(count)) return None

    val counts = (countAliases ++ nonNullCounts.values + countColumn).intersect(measureNames)
    if (cleanup.exists(cols => !cols(countColumn) || !cols.subsetOf(counts))) return None
    // The compiler uses COALESCE; the supplementary DELETE uses plain equality.
    def empty(expr: String): String = if (cleanup.isDefined) s"COALESCE($expr, 0) = 0" else s"$expr <=> 0"
    val write = s"""$head
                   |WHEN MATCHED AND ${empty(added(count))} THEN DELETE
                   |$update
                   |WHEN NOT MATCHED AND NOT (${empty(s"d.$count")}) THEN $insert
                   |WHEN NOT MATCHED BY SOURCE AND ${empty(s"v.$count")} THEN DELETE""".stripMargin
    Some((index, write, keys.map(unquote)))
  }

  /** True when the last statement of `statements` that writes `targetTable` is an emptied-group
    * delete whose conjuncts include `countColumn`.
    *
    * @param statements  rewritten refresh program, in execution order
    * @param targetTable unqualified name of the table the program maintains
    * @param countColumn column holding the group's COUNT(*)
    */
  def programDeletesEmptyGroups(statements: Seq[String], targetTable: String, countColumn: String): Boolean = {
    val target = normalize(targetTable)
    statements
      .map(SparkRefreshRewriter.stripExecutionMarker)
      .filter(sql => WriteRe.findAllMatchIn(sql).exists(m => lastPart(m.group(1)) == target))
      .lastOption
      .exists {
        case DeleteRe(ref, where) if lastPart(ref) == target =>
          countColumns(where).exists(_.toLowerCase(Locale.ROOT) == normalize(countColumn))
        case _ => false
      }
  }

  private def countColumns(where: String): Set[String] = {
    val columns = AndRe.split(where.trim).toSeq.map(c => ConjunctRe.findFirstMatchIn(c.trim).map(_.group(1)))
    if (columns.forall(_.isDefined)) columns.flatten.map(unquote).toSet else Set.empty
  }

  private def lastPart(ref: String): String =
    normalize(ref.split("""\s*\.\s*(?=(?:[^`]*`[^`]*`)*[^`]*$)""").last)

  private def normalize(ident: String): String = unquote(ident).toLowerCase(Locale.ROOT)

  private def unquote(ident: String): String = {
    val trimmed = ident.trim
    if (trimmed.length >= 2 && trimmed.startsWith("`") && trimmed.endsWith("`"))
      trimmed.substring(1, trimmed.length - 1).replace("``", "`")
    else trimmed
  }
}
