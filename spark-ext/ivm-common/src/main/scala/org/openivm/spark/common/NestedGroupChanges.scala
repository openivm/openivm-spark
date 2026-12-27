package org.openivm.spark.common

import scala.collection.mutable

/** The native compiler maintains an aggregate below another, such as the groups a COUNT(*) over a grouped subquery
  * counts, as the same aggregate over its input's change rows, grouped by their multiplicity as well. Each group a
  * change touches becomes one row for each sign, holding the aggregate of the touched rows alone, and the aggregate
  * above takes those rows for the change in the groups. So it counts the groups a change touches, not those it adds or
  * removes: a row inserted into an existing group adds a group (#495). A sum of the touched values comes out right, but
  * a count, and the count of non-null values that decides when a sum is NULL, do not.
  *
  * This pass replaces each such change with the change in the groups' rows: -1 with each touched group's aggregates
  * before the refresh, +1 with those after it. A copy of the aggregate's own input chain reads a touched group's rows
  * after the refresh from its source's current state, as [[NestedDistinctMembership]] counts a DISTINCT's rows. The
  * rows it had before are those, less the change's inserted rows, plus its deleted ones. So every aggregate of the
  * group is exact, and the refresh keeps no new state. The rewrite is proven only for an input chain that reads one
  * source row by row; [[proof]] reports the inputs of any other aggregate below another.
  */
private[spark] object NestedGroupChanges {
  import NestedDistinctMembership.{
    chain,
    cteNamed,
    currentCopies,
    lower,
    norm,
    query,
    quote,
    reads,
    sources,
    Chain,
    Query
  }
  import SparkRefreshRewriter.{
    findTopLevelSqlKeyword,
    parseLeadingCtes,
    parsedCteColumns,
    replaceSqlRanges,
    splitStatements,
    stripBackticks,
    ParsedCte
  }

  private val Prefix      = "openivm_group_change"
  private val CountColumn = "openivm_distinct_count"
  private val Grouping    = "(?i)\\bGROUP\\s+BY\\b".r
  private val Reference   = "(?is)\\b(?:FROM|JOIN)\\s+(`(?:``|[^`])+`|[A-Za-z_][A-Za-z0-9_]*)".r
  // A statement that adds a change to the view's stored rows, rather than recomputing them.
  private val Applied = "(?i)\\b(?:UPDATE|MERGE\\s+INTO)\\s+openivm_data_".r

  /** An aggregate below another, grouped by its input's multiplicity, with the chain it reads its input's changes by. */
  private final case class Site(cte: ParsedCte, query: Query, input: ParsedCte, weight: String, chain: Chain)

  private final case class Analysis(sites: Seq[Site], sources: Seq[String], unproven: Seq[String])

  /** What the pass finds in a program: whether it adds changes to the view's stored rows, the inputs of the aggregates
    * it reads below another aggregate, and the inputs of those whose change the pass can't rewrite.
    */
  final case class Proof(applied: Boolean, sources: Seq[String], unproven: Seq[String])

  /** `statement` with the change of every aggregate it reads below another replaced by the change in its rows. */
  def rewrite(statement: String): String = {
    val sites = analyze(statement).sites
    if (sites.isEmpty) return statement
    var next = 0
    def prefix(): String = {
      while (statement.contains(s"${Prefix}_${next}_")) next += 1
      next += 1
      s"${Prefix}_${next - 1}"
    }
    replaceSqlRanges(
      statement,
      sites.sortBy(_.cte.start).flatMap { site =>
        val (definitions, body) = rows(site, prefix())
        Seq(
          (site.cte.start, site.cte.start, definitions.mkString("", ",\n", ",\n")),
          (site.cte.bodyStart, site.cte.bodyEnd, body)
        )
      }
    )
  }

  /** The [[Proof]] of every statement of `program`. */
  def proof(program: String): Proof = {
    val analyses = splitStatements(program).map(analyze)
    Proof(
      Applied.findFirstIn(program).nonEmpty,
      analyses.flatMap(_.sources).distinct.sorted,
      analyses.flatMap(_.unproven).distinct.sorted
    )
  }

  private def analyze(statement: String): Analysis = {
    if (Grouping.findAllIn(statement).size < 2) return Analysis(Nil, Nil, Nil)
    val ctes   = parseLeadingCtes(statement)
    val byName = ctes.map(c => lower(c.name) -> c).toMap
    if (ctes.isEmpty || byName.size != ctes.size) return Analysis(Nil, Nil, Nil)
    val refs = ctes.map { c =>
      lower(c.name) -> Reference
        .findAllMatchIn(c.body)
        .map(m => lower(stripBackticks(m.group(1))))
        .filter(byName.contains)
        .toSet
    }.toMap
    def below(name: String): Set[String] = {
      val seen = mutable.Set.empty[String]
      var todo = refs.getOrElse(name, Set.empty[String]).toList
      while (todo.nonEmpty) {
        val next = todo.head
        todo = todo.tail
        if (seen.add(next)) todo = refs.getOrElse(next, Set.empty[String]).toList ++ todo
      }
      seen.toSet
    }
    val aggregates = ctes.filter(c => findTopLevelSqlKeyword(c.body, 0, c.body.length, "GROUP").nonEmpty)
    val nested = ctes.filter { cte =>
      keyed(byName, cte).nonEmpty && aggregates.exists(a =>
        (a ne cte) && below(lower(a.name)).contains(lower(cte.name))
      )
    }
    val planned = nested.map(cte => plan(byName, cte).toRight(cte))
    Analysis(
      planned.collect { case Right(site) => site },
      nested.flatMap(sources(byName, _)).distinct,
      planned.collect { case Left(cte) => sources(byName, cte) }.flatten.distinct
    )
  }

  // An aggregate grouped by its input's multiplicity, the last column of every change CTE, other than a native
  // DISTINCT's change, which [[NestedDistinctMembership]] counts, or one this pass wrote.
  private def keyed(byName: Map[String, ParsedCte], cte: ParsedCte): Option[(Query, ParsedCte, String)] =
    for {
      q      <- query(cte.body)
      groups <- q.groups
      if !cte.body.contains(Prefix) && !parsedCteColumns(cte).lastOption.exists(c => lower(c).endsWith(CountColumn))
      input  <- cteNamed(byName, q.relation, cte)
      weight <- parsedCteColumns(input).lastOption
      if groups.exists(g => norm(g) == norm(weight)) && q.items.exists(i => norm(i) == norm(weight))
    } yield (q, input, weight)

  // The rewrite reads the groups' rows by the input's own columns, so it needs an input chain that reads one source row
  // by row, groups that are columns of it, and outputs that read the multiplicity only as the column itself.
  private def plan(byName: Map[String, ParsedCte], cte: ParsedCte): Option[Site] =
    keyed(byName, cte).flatMap { case (q, input, weight) =>
      val groups  = q.groups.getOrElse(Nil).filterNot(g => norm(g) == norm(weight))
      val columns = parsedCteColumns(input).map(norm).toSet
      if (
        q.where.isEmpty && q.alias.isEmpty && groups.nonEmpty && groups.forall(g => columns.contains(norm(g))) &&
        q.items.forall(i => norm(i) == norm(weight) || !reads(i, weight))
      ) chain(byName, input).map(Site(cte, q, input, weight, _))
      else None
    }

  /** The CTEs that read each touched group's rows before and after the refresh, and the aggregate's body over them. */
  private def rows(site: Site, prefix: String): (Seq[String], String) = {
    val (copies, current) = currentCopies(site.chain, prefix)
    val columns           = parsedCteColumns(site.input).map(quote)
    val weight            = columns.last
    val values            = columns.init
    val groups            = site.query.groups.getOrElse(Nil).filterNot(g => norm(g) == norm(site.weight))
    val keys              = groups.map(g => columns.find(c => norm(c) == norm(g)).getOrElse(g))
    val input             = site.input.name
    val touched           = s"${prefix}_keys"
    val after             = s"${prefix}_after"
    val net               = s"${prefix}_net"
    val before            = s"${prefix}_before"
    val on                = keys.map(k => s"openivm_current.$k <=> openivm_touched.$k").mkString(" AND ")
    val definitions = copies ++ Seq(
      s"$touched (${keys.mkString(", ")}) AS (SELECT DISTINCT ${keys.mkString(", ")} FROM $input)",
      s"$after (${columns.mkString(", ")}) AS (SELECT ${columns.map(c => s"openivm_current.$c").mkString(", ")} " +
        s"FROM $current AS openivm_current LEFT SEMI JOIN $touched AS openivm_touched ON $on)",
      // A row's count before the refresh: its count after it, less its net change.
      s"$net (${values.mkString(", ")}, openivm_rows) AS (SELECT ${values.mkString(", ")}, SUM(openivm_weight) FROM (" +
        s"SELECT ${values.mkString(", ")}, CAST($weight AS BIGINT) AS openivm_weight FROM $after UNION ALL " +
        s"SELECT ${values.mkString(", ")}, -CAST($weight AS BIGINT) FROM $input) AS openivm_counted " +
        s"GROUP BY ${values.mkString(", ")})",
      s"$before (${columns.mkString(", ")}) AS (SELECT ${values.map(v => s"openivm_kept.$v").mkString(", ")}, " +
        "CAST(1 AS INTEGER) FROM (SELECT " + values.mkString(", ") + ", CASE WHEN openivm_rows < 0 THEN " +
        "raise_error('Invalid row count in the change of an aggregate the view aggregates again') ELSE openivm_rows " +
        s"END AS openivm_rows FROM $net WHERE openivm_rows <> 0) AS openivm_kept " +
        "LATERAL VIEW explode(sequence(1, CAST(openivm_kept.openivm_rows AS INT))) openivm_copies AS openivm_copy)"
    )
    def select(sign: Int, from: String): String = {
      val items = site.query.items.map(i => if (norm(i) == norm(site.weight)) s"CAST($sign AS INTEGER)" else i)
      s"SELECT ${items.mkString(", ")} FROM $from GROUP BY ${groups.mkString(", ")}"
    }
    (definitions, s"${select(1, after)}\nUNION ALL\n${select(-1, before)}")
  }
}
