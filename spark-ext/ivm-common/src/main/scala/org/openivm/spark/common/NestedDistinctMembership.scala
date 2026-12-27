package org.openivm.spark.common

import java.util.Locale

import scala.collection.mutable

/** The native compiler maintains a DISTINCT below a view's root, such as the deduplicated lookup a join compares, as
  * DISTINCT over its input's change rows: it groups them by value and multiplicity, with a count nothing reads. Each
  * value then carries its net change in input rows, not in the DISTINCT's rows. Deleting one of two rows that hold a
  * value takes the value out of the join although the other row keeps it in the DISTINCT, and deleting both takes it
  * out twice.
  *
  * This pass replaces each such change with the value's change in membership: +1 when its input rows go from none to
  * some, -1 when they go from some to none, and nothing otherwise. The rows a value has after the refresh are counted
  * by a copy of the DISTINCT's own input chain that reads its source's current state, in the form the program reads
  * any current input, so the count binds to the same pinned snapshot, live table or upstream view. The rows it had
  * before are those minus its net change. The count is proven only for a chain that reads one source row by row:
  * scans, filters, projections and the compaction of the change rows. A DISTINCT over anything else, such as a join or
  * another DISTINCT, keeps the native change, which [[proof]] reports so a refresh that adds the change to counts can
  * recompute instead.
  */
private[spark] object NestedDistinctMembership {
  import SparkRefreshRewriter.{
    findMatchingCloseParen,
    findTopLevelSqlKeyword,
    parseLeadingCtes,
    parsedCteColumns,
    replaceSqlRanges,
    splitStatements,
    splitTopLevelAnd,
    splitTopLevelCsv,
    startsWithSqlKeyword,
    stripBackticks,
    stripTimestampPredicate,
    ParsedCte
  }

  private val CountColumn  = "openivm_distinct_count"
  private val CountName    = s"(?i)$CountColumn".r
  private val Multiplicity = "openivm_multiplicity"
  private val Prefix       = "openivm_membership"
  private val Ident        = "(?:`(?:``|[^`])+`|[A-Za-z_][A-Za-z0-9_]*)"
  private val Relation     = s"(?is)^($Ident(?:\\s*\\.\\s*$Ident)*)(?:\\s+(?:AS\\s+)?($Ident))?$$".r
  private val Part         = Ident.r
  private val DeltaName    = "(?i)openivm_delta_(.+)".r
  private val Internal     = "(?i)openivm_".r
  private val Clauses = Seq(
    "JOIN",
    "UNION",
    "INTERSECT",
    "EXCEPT",
    "MINUS",
    "HAVING",
    "ORDER",
    "LIMIT",
    "OFFSET",
    "QUALIFY",
    "WINDOW",
    "LATERAL",
    "PIVOT",
    "UNPIVOT",
    "TABLESAMPLE",
    "USING"
  )
  // A subquery, a window or a value that changes between reads.
  private val Opaque = ("(?i)(?<![A-Za-z0-9_])(?:select|over|current_date|current_timestamp|current_time|" +
    "localtimestamp|localtime|now|today|rand|random|uuid|gen_random_uuid|unix_timestamp)(?![A-Za-z0-9_])").r

  private[common] final case class Query(
      items: Seq[String],
      relation: Seq[String],
      alias: Option[String],
      where: Option[String],
      groups: Option[Seq[String]]
  )

  /** One CTE of the chain that feeds a DISTINCT, read from its source's change rows up. */
  private[common] final case class Link(cte: ParsedCte, query: Query, columns: Seq[String])

  private[common] final case class Chain(source: String, links: Seq[Link])

  private final case class Site(cte: ParsedCte, keys: Seq[String], multiplicity: String, input: ParsedCte, chain: Chain)

  /** The DISTINCTs a statement reads below its output: those whose membership changes this pass counts, and the
    * inputs of those it can't.
    */
  private final case class Analysis(sites: Seq[Site], unproven: Seq[String])

  /** `statement` with the change of every DISTINCT it reads below its output replaced by the change in its rows. */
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
        val (definitions, body) = membership(site, prefix())
        Seq(
          (site.cte.start, site.cte.start, definitions.mkString("", ",\n", ",\n")),
          (site.cte.bodyStart, site.cte.bodyEnd, body)
        )
      }
    )
  }

  /** What the pass proves of a program's DISTINCTs below its output: the most whose membership it counts in one
    * statement, and the inputs of those it can't count.
    */
  final case class Proof(counted: Int, unproven: Seq[String]) {

    /** Whether the pass counts the membership of every such DISTINCT, and of at least `lookups` in one statement. */
    def covers(lookups: Int): Boolean = unproven.isEmpty && counted >= lookups
  }

  /** The [[Proof]] of every statement of `program`. */
  def proof(program: String): Proof =
    if (CountName.findFirstIn(program).isEmpty) Proof(0, Nil)
    else {
      val analyses = splitStatements(program).map(analyze)
      Proof(analyses.map(_.sites.size).foldLeft(0)(_ max _), analyses.flatMap(_.unproven).distinct.sorted)
    }

  private def analyze(statement: String): Analysis = {
    if (CountName.findFirstIn(statement).isEmpty) return Analysis(Nil, Nil)
    val ctes   = parseLeadingCtes(statement)
    val byName = ctes.map(c => lower(c.name) -> c).toMap
    if (byName.size != ctes.size) return Analysis(Nil, Nil)
    val planned = candidates(statement, ctes).map(cte => plan(byName, cte).toRight(cte))
    Analysis(
      planned.collect { case Right(site) => site },
      planned.collect { case Left(cte) => sources(byName, cte) }.flatten.distinct
    )
  }

  // The native DISTINCT's change is the only aggregate whose last column is the DISTINCT's row count. Below the view's
  // output nothing reads that count; the view's own DISTINCT stores it. A rewritten one reads this pass's CTEs.
  private def candidates(statement: String, ctes: Seq[ParsedCte]): Seq[ParsedCte] =
    ctes.filter { cte =>
      parsedCteColumns(cte).lastOption.exists { count =>
        lower(count).endsWith(CountColumn) && !cte.body.contains(s"${Prefix}_") &&
        !reads(statement.substring(0, cte.start) + statement.substring(cte.bodyStart), count)
      }
    }

  private def plan(byName: Map[String, ParsedCte], cte: ParsedCte): Option[Site] =
    for {
      q      <- query(cte.body)
      groups <- q.groups
      if q.where.isEmpty && q.alias.isEmpty && q.items.size >= 3 && parsedCteColumns(cte).size == q.items.size &&
        Seq("count(*)", "count_star()").contains(norm(q.items.last)) && groups.map(norm) == q.items.init.map(norm)
      input <- cteNamed(byName, q.relation, cte)
      columns = parsedCteColumns(input)
      if columns.map(norm) == groups.map(norm)
      chain <- chain(byName, input)
    } yield Site(cte, columns.init, columns.last, input, chain)

  private[common] def chain(byName: Map[String, ParsedCte], top: ParsedCte): Option[Chain] = {
    val links = mutable.ListBuffer.empty[Link]
    var cte   = top
    while (true) {
      if (links.exists(_.cte eq cte)) return None
      val q       = query(cte.body).getOrElse(return None)
      val columns = parsedCteColumns(cte)
      if (columns.size != q.items.size || q.items.isEmpty) return None
      links.prepend(Link(cte, q, columns))
      delta(q.relation) match {
        case Some(source) => return checked(Chain(source, links.toVector))
        case None         => cte = cteNamed(byName, q.relation, cte).getOrElse(return None)
      }
    }
    None
  }

  // The scan selects the change rows' multiplicity last; every later link carries the previous one's last column
  // as its multiplicity, summed only by the compaction that groups on all the other columns, and tests it only for
  // being nonzero. No other column or filter reads it, so the chain's values are a function of each input row alone.
  private def checked(chain: Chain): Option[Chain] = {
    val scan = scanned(chain.links.head).getOrElse(return None)
    val ok = chain.links.sliding(2).forall {
      case Seq(previous, link) =>
        val q        = link.query
        val weight   = previous.columns.last
        val values   = q.items.init
        val relation = previous.cte.name
        values.forall(v => !reads(v, weight) && plain(v) && !qualifies(v, relation)) &&
        q.alias.isEmpty && q.where.forall { where =>
          q.groups.isEmpty && !qualifies(where, relation) && splitTopLevelAnd(where).forall { term =>
            if (reads(term, weight)) nonZero(term, weight) else plain(term)
          }
        } && (multiplicity(q.items.last, weight) match {
          case Some("sum") => q.groups.exists(_.map(norm) == values.map(norm))
          case Some(_)     => q.groups.isEmpty
          case None        => false
        })
      case _ => true
    }
    if (ok) Some(chain.copy(links = scan +: chain.links.tail)) else None
  }

  // The scan of the change rows, with the bound on their commit time a read of the current state has no use for.
  private def scanned(link: Link): Option[Link] = {
    val body = stripTimestampPredicate(link.cte.body)
    for {
      q <- query(body)
      if q.groups.isEmpty && norm(q.items.last) == Multiplicity &&
        q.items.init.forall(v => plain(v) && Internal.findFirstIn(v).isEmpty) &&
        q.where.forall(w => plain(w) && Internal.findFirstIn(w).isEmpty)
    } yield link.copy(cte = link.cte.copy(body = body), query = q)
  }

  /** Copies of `chain`'s links, each named after its link with `prefix`, that read its source's current state in the
    * form the program reads any current input, every current row with multiplicity 1. The name returned is that of the
    * copy of the chain's last link.
    */
  private[common] def currentCopies(chain: Chain, prefix: String): (Seq[String], String) = {
    val links  = chain.links
    val copies = links.map(link => link.cte.name -> s"${prefix}_${link.cte.name}").toMap
    val current = links.zipWithIndex.map { case (link, i) =>
      val q     = link.query
      val alias = q.alias.fold("")(a => s" AS ${quote(a)}")
      val where = q.where.fold("")(w => s" WHERE $w")
      val body =
        if (i == 0)
          s"SELECT ${q.items.init.mkString(", ")}, CAST(1 AS INTEGER) FROM `memory`.`main`.`${chain.source}`" +
            s"$alias$where"
        else {
          val from = copies(links(i - 1).cte.name)
          // Each current row has multiplicity 1, so the compaction keeps its rows rather than sum them.
          val weight =
            if (multiplicity(q.items.last, links(i - 1).columns.last).contains("sum")) quote(links(i - 1).columns.last)
            else q.items.last
          s"SELECT ${(q.items.init :+ weight).mkString(", ")} FROM $from$where"
        }
      s"${copies(link.cte.name)} (${link.cte.columns}) AS ($body)"
    }
    (current, copies(links.last.cte.name))
  }

  /** The CTEs that count each changed value's current rows, and the DISTINCT's body that turns them into membership. */
  private def membership(site: Site, prefix: String): (Seq[String], String) = {
    val (current, top)                  = currentCopies(site.chain, prefix)
    val keys                            = site.keys.map(quote)
    val change                          = s"${prefix}_change"
    val rows                            = s"${prefix}_rows"
    def on(left: String, right: String) = keys.map(k => s"$left.$k <=> $right.$k").mkString(" AND ")
    def columns(relation: String)       = keys.map(k => s"$relation.$k").mkString(", ")
    val changed =
      s"$change (${keys.mkString(", ")}, openivm_row_change) AS (SELECT ${keys.mkString(", ")}, " +
        s"SUM(CAST(${quote(site.multiplicity)} AS BIGINT)) FROM ${site.input.name} GROUP BY ${keys.mkString(", ")})"
    val counted =
      s"$rows (${keys.mkString(", ")}, openivm_rows) AS (SELECT ${columns("openivm_current")}, COUNT(*) " +
        s"FROM $top AS openivm_current LEFT SEMI JOIN $change AS openivm_changed " +
        s"ON ${on("openivm_current", "openivm_changed")} GROUP BY ${columns("openivm_current")})"
    // A value had rows before the refresh when it has more rows after it than its net change.
    val after = "COALESCE(openivm_current.openivm_rows, 0)"
    val net   = "openivm_changed.openivm_row_change"
    val body =
      s"""SELECT ${columns("openivm_membership")}, CAST(openivm_membership.openivm_change AS INTEGER), CAST(1 AS BIGINT)
         |FROM (
         |  SELECT ${keys.map(k => s"openivm_changed.$k AS $k").mkString(", ")},
         |    CASE WHEN $after < $net
         |      THEN raise_error('Invalid row count in the change of a DISTINCT the view reads')
         |      ELSE CASE WHEN $after > 0 THEN 1 ELSE 0 END - CASE WHEN $after > $net THEN 1 ELSE 0 END
         |    END AS openivm_change
         |  FROM $change AS openivm_changed LEFT JOIN $rows AS openivm_current
         |    ON ${on("openivm_changed", "openivm_current")}
         |) AS openivm_membership
         |WHERE openivm_membership.openivm_change <> 0""".stripMargin
    (current :+ changed :+ counted, body)
  }

  private[common] def query(body: String): Option[Query] = {
    val text = body.trim
    if (!startsWithSqlKeyword(text, 0, "SELECT")) return None
    def at(keyword: String, from: Int): Option[Int] = findTopLevelSqlKeyword(text, from, text.length, keyword)
    if (Clauses.exists(at(_, 0).nonEmpty)) return None
    val from  = at("FROM", 6).getOrElse(return None)
    val where = at("WHERE", from)
    val group = at("GROUP", from)
    val items = text.substring(6, from).trim
    if (startsWithSqlKeyword(items, 0, "DISTINCT") || group.exists(g => where.exists(_ > g))) return None
    val groups = group.map { g =>
      val rest = text.substring(g + 5).trim
      if (!startsWithSqlKeyword(rest, 0, "BY")) return None
      splitTopLevelCsv(rest.substring(2))
    }
    val relationEnd = (where.toSeq ++ group).reduceOption(_ min _).getOrElse(text.length)
    val filter      = where.map(w => text.substring(w + 5, group.getOrElse(text.length)).trim)
    text.substring(from + 4, relationEnd).trim match {
      case Relation(name, alias) =>
        Some(
          Query(
            splitTopLevelCsv(items),
            Part.findAllIn(name).map(stripBackticks).toVector,
            Option(alias).map(stripBackticks),
            filter,
            groups
          )
        )
      case _ => None
    }
  }

  private def delta(relation: Seq[String]): Option[String] = (relation match {
    case Seq(DeltaName(source))                                                                     => Some(source)
    case Seq(memory, main, DeltaName(source)) if lower(memory) == "memory" && lower(main) == "main" => Some(source)
    case _                                                                                          => None
  }).filter(_.matches("[A-Za-z0-9_]+"))

  // A CTE defined before `reader`, the only order Spark resolves.
  private[common] def cteNamed(
      byName: Map[String, ParsedCte],
      relation: Seq[String],
      reader: ParsedCte
  ): Option[ParsedCte] =
    relation match {
      case Seq(name) => byName.get(lower(name)).filter(_.start < reader.start)
      case _         => None
    }

  // The inputs a CTE reads, through the CTEs it reads, to name them.
  private[common] def sources(byName: Map[String, ParsedCte], cte: ParsedCte): Seq[String] = {
    val references = s"(?is)\\b(?:FROM|JOIN)\\s+($Ident(?:\\s*\\.\\s*$Ident)*)".r
    val seen       = mutable.Set.empty[String]
    val found      = mutable.LinkedHashSet.empty[String]
    def visit(c: ParsedCte): Unit =
      if (seen.add(lower(c.name)))
        references.findAllMatchIn(c.body).foreach { m =>
          val parts = Part.findAllIn(m.group(1)).map(stripBackticks).toVector
          delta(parts) match {
            case Some(source) => found += source
            case None =>
              parts match {
                case Seq(name) if byName.contains(lower(name)) => visit(byName(lower(name)))
                case Seq(memory, main, name) if lower(memory) == "memory" && lower(main) == "main" => found += name
                case _                                                                             =>
              }
          }
        }
    visit(cte)
    if (found.isEmpty) Seq(cte.name) else found.toVector
  }

  private def multiplicity(item: String, previous: String): Option[String] = {
    val value  = norm(item)
    val weight = norm(previous)
    if (value == weight) Some("pass")
    else if (value == s"sum($weight)") Some("sum")
    else if (Seq("int", "integer", "bigint").exists(t => value == s"cast(${weight}as$t)")) Some("cast")
    else None
  }

  private def nonZero(term: String, weight: String): Boolean = {
    val compact = term.replaceAll("[()`\\s]", "").toLowerCase(Locale.ROOT)
    val w       = lower(weight)
    compact == s"$w!=0" || compact == s"$w<>0"
  }

  private def plain(expression: String): Boolean = Opaque.findFirstIn(expression).isEmpty

  private def qualifies(expression: String, relation: String): Boolean =
    s"(?i)(?<![A-Za-z0-9_])`?${java.util.regex.Pattern.quote(relation)}`?\\s*\\.".r
      .findFirstIn(expression)
      .nonEmpty

  private[common] def reads(expression: String, column: String): Boolean =
    s"(?i)(?<![A-Za-z0-9_])${java.util.regex.Pattern.quote(column)}(?![A-Za-z0-9_])".r
      .findFirstIn(expression.replace("`", ""))
      .nonEmpty

  private[common] def norm(expression: String): String = {
    var text = expression.trim
    while (text.startsWith("(") && findMatchingCloseParen(text, 0) == text.length - 1)
      text = text.substring(1, text.length - 1).trim
    text.replace("`", "").replaceAll("\\s+", "").toLowerCase(Locale.ROOT)
  }

  private[common] def quote(name: String): String =
    if (name.matches("[A-Za-z_][A-Za-z0-9_]*")) name else s"`${name.replace("`", "``")}`"

  private[common] def lower(name: String): String = name.toLowerCase(Locale.ROOT)
}
