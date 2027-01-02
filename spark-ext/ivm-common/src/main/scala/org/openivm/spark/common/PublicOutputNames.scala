package org.openivm.spark.common

import java.util.Locale

import scala.util.Try

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.spark.sql.{AnalysisException, SparkSession}
import org.apache.spark.sql.catalyst.analysis.{UnresolvedAttribute, UnresolvedHaving, UnresolvedStar}
import org.apache.spark.sql.catalyst.expressions.{Alias, Attribute, Expression, NamedExpression}
import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.apache.spark.sql.catalyst.parser.CatalystSqlParser
import org.apache.spark.sql.catalyst.plans.logical._

/** Public output names of an MV whose user aliases fall in native OpenIVM's reserved `openivm_` namespace, or whose
  * outputs native OpenIVM would spell differently.
  *
  * Native OpenIVM rejects explicit output aliases starting with `openivm_` (openivm/openivm#193) because its
  * column hider owns that namespace, and its compiled program spells every output name as letters and digits joined
  * by single underscores, so it renames `Order-Id` to `Order_Id` and `_rn` to `rn`. Spark MVs keep accepting such
  * user names: the compiled query and backing table use distinct physical names, and the public view projects every
  * physical column back to its user name. A single star whose columns include such a name is written out as the list
  * of columns it reads. Pairs are `(public, physical)`.
  */
final case class PublicOutputNames(pairs: Seq[(String, String)]) {
  def isEmpty: Boolean  = pairs.isEmpty
  def nonEmpty: Boolean = pairs.nonEmpty

  def physical(public: String): String =
    pairs.collectFirst { case (p, phys) if p.equalsIgnoreCase(public) => phys }.getOrElse(public)

  def publicName(physical: String): String =
    pairs.collectFirst { case (p, phys) if phys.equalsIgnoreCase(physical) => p }.getOrElse(physical)

  def physicalFor(public: String): Option[String] =
    pairs.collectFirst { case (p, phys) if p.equalsIgnoreCase(public) => phys }

  def properties: Map[String, String] =
    if (isEmpty) Map.empty
    else Map(PublicOutputNames.CatalogProperty -> PublicOutputNames.encode(pairs))
}

object PublicOutputNames {
  val CatalogProperty: String  = "_ivm_public_output_names_v1"
  val Empty: PublicOutputNames = PublicOutputNames(Nil)

  private val ReservedPrefix  = "openivm_"
  private val PhysicalPrefix  = "ivm_alias_"
  private val NativeAppended  = Set("openivm_multiplicity", "openivm_timestamp")
  private val Json            = new ObjectMapper()
  private val VerifyAttempts  = 3
  private val IdentifierToken = "[A-Za-z0-9_]+".r
  // A name the compiled program spells as written: no leading, trailing or repeated underscore.
  private val NativeIdentifier = "[A-Za-z][A-Za-z0-9]*(?:_[A-Za-z0-9]+)*"

  final case class Plan(physicalSql: String, names: PublicOutputNames)

  /** The columns Delta adds to every read of a table's change data feed. */
  val ChangeFeedNames: Seq[String] = Seq("_change_type", "_commit_version", "_commit_timestamp")

  /** An explicit alias or a named input column cannot expand to a different CDF column name.
    * Stars, generated names and other query forms still resolve their actual outputs.
    */
  def explicitNonCdfOutputs(plan: LogicalPlan): Boolean = plan match {
    case w: UnresolvedWith => explicitNonCdfOutputs(w.child)
    case p: Project =>
      p.projectList.nonEmpty && p.projectList.forall {
        case a: Alias               => !ChangeFeedNames.exists(_.equalsIgnoreCase(a.name))
        case a: UnresolvedAttribute => !ChangeFeedNames.exists(_.equalsIgnoreCase(a.nameParts.last))
        case _                      => false
      }
    case _ => false
  }

  /** Refuses a definition with an output named as one of [[ChangeFeedNames]]: Delta refuses to write such a column to a
    * table whose change data feed is on, and a read of such a feed would carry two columns of that name (#434). It reads
    * the statement's one analysis of `sql`, which classifying the definition reuses, so it lists no input's log again.
    */
  def requireNoChangeFeedOutputs(spark: SparkSession, view: String, sql: String): Unit = {
    val clashes = Try(StatementSnapshots.analyzed(spark, sql).output.map(_.name)).getOrElse(Nil).filter { name =>
      ChangeFeedNames.exists(_.equalsIgnoreCase(name))
    }
    if (clashes.nonEmpty) {
      val names = clashes.map(name => s"`${name.replace("`", "``")}`").mkString(", ")
      val it    = if (clashes.size == 1) "it" else "them"
      throw new AnalysisException(
        "_LEGACY_ERROR_TEMP_2273",
        Map(
          "message" ->
            (s"MATERIALIZED_VIEW_RESERVED_COLUMN_NAME: $view outputs $names, which Delta reserves for the columns " +
              s"it adds to a read of a change data feed. Rename $it in the definition, for example " +
              "`_change_type AS change_type`.")
        )
      )
    }
  }

  def of(properties: Map[String, String]): PublicOutputNames =
    properties.get(CatalogProperty).fold(Empty)(decode)

  private def encode(pairs: Seq[(String, String)]): String = {
    val array = Json.createArrayNode()
    pairs.foreach { case (public, physical) => array.addArray().add(public).add(physical) }
    Json.writeValueAsString(array)
  }

  private def decode(text: String): PublicOutputNames = {
    val node = Json.readTree(text)
    require(node.isArray, s"Malformed $CatalogProperty")
    PublicOutputNames((0 until node.size()).map { i =>
      val pair = node.get(i)
      require(pair.isArray && pair.size() == 2, s"Malformed $CatalogProperty entry")
      pair.get(0).asText() -> pair.get(1).asText()
    })
  }

  private def reserved(name: String): Boolean = {
    val lower = name.toLowerCase(Locale.ROOT)
    lower.startsWith(ReservedPrefix) && !NativeAppended(lower)
  }

  /** An output name the compiled program and backing table cannot carry as written. */
  private def mapped(name: String): Boolean = reserved(name) || !name.matches(NativeIdentifier)

  /** The name an output of the parsed plan gets: an alias's, or the last part of a column read as written. */
  private def outputName(output: NamedExpression): String = output match {
    case attribute: UnresolvedAttribute => attribute.nameParts.last
    case named                          => named.name
  }

  private def outputs(plan: LogicalPlan): Seq[NamedExpression] = plan match {
    case p: Project              => p.projectList
    case a: Aggregate            => a.aggregateExpressions
    case u: Union if u.byName    => u.children.flatMap(outputs)
    case u: Union                => u.children.headOption.toSeq.flatMap(outputs)
    case e: Except               => outputs(e.left)
    case i: Intersect            => outputs(i.left)
    case w: UnresolvedWith       => outputs(w.child)
    case s: Sort                 => outputs(s.child)
    case d: Distinct             => outputs(d.child)
    case l: GlobalLimit          => outputs(l.child)
    case l: LocalLimit           => outputs(l.child)
    case o: Offset               => outputs(o.child)
    case f: Filter               => outputs(f.child)
    case h: UnresolvedHaving     => outputs(h.child)
    case w: WithWindowDefinition => outputs(w.child)
    case _                       => Nil
  }

  /** Top-level ORDER BY, HAVING and GROUP BY references that may name an output alias. */
  private def aliasReferences(plan: LogicalPlan): Seq[Expression] = plan match {
    case s: Sort                 => s.order ++ aliasReferences(s.child)
    case h: UnresolvedHaving     => h.havingCondition +: aliasReferences(h.child)
    case a: Aggregate            => a.groupingExpressions
    case w: UnresolvedWith       => aliasReferences(w.child)
    case d: Distinct             => aliasReferences(d.child)
    case l: GlobalLimit          => aliasReferences(l.child)
    case l: LocalLimit           => aliasReferences(l.child)
    case o: Offset               => aliasReferences(o.child)
    case f: Filter               => aliasReferences(f.child)
    case w: WithWindowDefinition => aliasReferences(w.child)
    case _                       => Nil
  }

  private def identifierPart(c: Char): Boolean = Character.isLetterOrDigit(c) || c == '_'

  /** Span `[begin, end)` of `name` ending an expression whose origin is `[start, stop]`, quoted or bare. */
  private def nameSpan(sql: String, name: String, start: Option[Int], stop: Option[Int]): Option[(Int, Int)] =
    (start, stop) match {
      case (Some(s), Some(e)) if s >= 0 && s <= e && e < sql.length =>
        val quoted = "`" + name + "`"
        Seq(e, e + 1)
          .collectFirst {
            case close
                if close < sql.length && sql.charAt(close) == '`' && close + 1 - quoted.length >= s &&
                  sql.startsWith(quoted, close + 1 - quoted.length) =>
              (close + 1 - quoted.length, close + 1)
          }
          .orElse(
            Some(e + 1 - name.length)
              .filter { begin =>
                begin >= s && sql.startsWith(name, begin) &&
                (begin == 0 || !identifierPart(sql.charAt(begin - 1))) &&
                (e + 1 == sql.length || !identifierPart(sql.charAt(e + 1)))
              }
              .map(begin => (begin, e + 1))
          )
      case _ => None
    }

  private def physicalName(ordinal: Int, public: String, taken: String => Boolean): String = {
    val rest = (if (reserved(public)) public.drop(ReservedPrefix.length) else public)
      .toLowerCase(Locale.ROOT)
      .replaceAll("[^a-z0-9]+", "_")
      .stripPrefix("_")
      .stripSuffix("_")
    val base =
      if (rest.isEmpty || rest.contains("openivm")) s"$PhysicalPrefix$ordinal" else s"$PhysicalPrefix${ordinal}_$rest"
    Iterator.from(1).map(n => if (n == 1) base else s"${base}_$n").find(candidate => !taken(candidate)).get
  }

  /** Physical compile text and public-name map for `sql`, or `None` when no output needs mapping or the
    * rewrite cannot be proven to change only output names (the native rejection then applies unchanged).
    */
  def plan(spark: SparkSession, sql: String): Option[Plan] = {
    val parsed = Try(CatalystSqlParser.parsePlan(sql)).toOption
    parsed.flatMap { tree =>
      val listed = outputs(tree)
      val named = listed.collect {
        case alias: Alias if mapped(alias.name)                                 => alias
        case attribute: UnresolvedAttribute if mapped(attribute.nameParts.last) => attribute
      }
      if (named.isEmpty && !listed.exists(_.isInstanceOf[UnresolvedStar])) None
      else Try(build(spark, sql, tree, listed, named)).toOption.flatten
    }
  }

  private def quoted(part: String): String = "`" + part.replace("`", "``") + "`"

  /** The span of the output list's only star and the columns of `original` it covers. */
  private def star(
      sql: String,
      listed: Seq[NamedExpression],
      original: LogicalPlan
  ): Option[((Int, Int), Seq[Attribute])] = {
    val at    = listed.indexWhere(_.isInstanceOf[UnresolvedStar])
    val count = original.output.size - (listed.size - 1)
    if (at < 0 || listed.count(_.isInstanceOf[UnresolvedStar]) > 1 || count < 1) None
    else
      (listed(at).origin.startIndex, listed(at).origin.stopIndex) match {
        case (Some(s), Some(e)) if s >= 0 && s <= e && e < sql.length && sql.charAt(e) == '*' =>
          Some((s, e + 1) -> original.output.slice(at, at + count))
        case _ => None
      }
  }

  private def build(
      spark: SparkSession,
      sql: String,
      tree: LogicalPlan,
      listed: Seq[NamedExpression],
      named: Seq[NamedExpression]
  ): Option[Plan] = {
    val original    = StatementSnapshots.analysis(spark, sql)
    val outputNames = original.output.map(_.name)
    val duplicateOutputs =
      outputNames.groupBy(_.toLowerCase(Locale.ROOT)).exists(_._2.size > 1)
    if (duplicateOutputs) return None
    // A star's columns, listed by the relation names they're read from and renamed by `as`.
    def listing(span: (Int, Int), columns: Seq[Attribute], as: Attribute => Option[String]) =
      span -> columns
        .map { column =>
          val reference = (column.qualifier.lastOption.toSeq :+ column.name).map(quoted).mkString(".")
          as(column).fold(reference)(name => s"$reference AS $name")
        }
        .mkString(", ")
    // A star covering a name to map is written out only if the list reads exactly the columns the star read.
    val starred = star(sql, listed, original).filter { case (span, columns) =>
      columns.exists(column => mapped(column.name)) &&
      rewrite(sql, Seq(listing(span, columns, _ => None))).exists { text =>
        Try {
          val written = StatementSnapshots.analysis(spark, text)
          written.output.map(_.name) == outputNames && sameResult(written, original)
        }.getOrElse(false)
      }
    }
    val starNames = starred.toSeq.flatMap(_._2.map(_.name)).filter(mapped)
    if (named.isEmpty && starNames.isEmpty) return None
    val knownNames: Set[String] =
      (IdentifierToken.findAllIn(sql).toSeq ++
        original.collectWithSubqueries { case node => node.output.map(_.name) }.flatten)
        .map(_.toLowerCase(Locale.ROOT))
        .toSet
    val assigned = scala.collection.mutable.LinkedHashMap.empty[String, (String, String)]
    (named.map(outputName) ++ starNames).foreach { name =>
      val key = name.toLowerCase(Locale.ROOT)
      if (!assigned.contains(key)) {
        val ordinal = outputNames.indexWhere(_.equalsIgnoreCase(name)) + 1
        val taken = (candidate: String) =>
          knownNames(candidate) || assigned.valuesIterator.exists(_._2.equalsIgnoreCase(candidate))
        assigned(key) = name -> physicalName(math.max(ordinal, 1), name, taken)
      }
    }
    val physicalOf                           = assigned.map { case (key, (_, physical)) => key -> physical }.toMap
    def physicalFor(output: NamedExpression) = physicalOf(outputName(output).toLowerCase(Locale.ROOT))
    def starAs(as: String => String) = starred.toSeq.map { case (span, columns) =>
      listing(span, columns, column => Some(column.name).filter(mapped).map(as))
    }
    // A column read as written gains an alias after it. The baseline gives it its own name, which changes nothing,
    // so its plan differs from the rewrite only in names.
    def appended(output: NamedExpression, alias: String) =
      output.origin.stopIndex.filter(stop => stop >= 0 && stop < sql.length).map(stop => ((stop + 1, stop + 1), alias))
    val aliasEdits = named.map {
      case alias: Alias =>
        nameSpan(sql, alias.name, alias.origin.startIndex, alias.origin.stopIndex).map(span =>
          (span, physicalFor(alias))
        )
      case column => appended(column, s" AS ${physicalFor(column)}")
    }
    if (aliasEdits.exists(_.isEmpty)) return None
    val selfAliases = named.collect { case column: UnresolvedAttribute =>
      appended(column, s" AS `${outputName(column).replace("`", "``")}`")
    }
    if (selfAliases.exists(_.isEmpty)) return None
    val selfEdits = selfAliases.flatten ++ starAs(quoted)
    val baseline =
      if (selfEdits.isEmpty) Some(sql)
      else
        rewrite(sql, selfEdits).filter { self =>
          Try(StatementSnapshots.analysis(spark, self).output.map(_.name) == outputNames).getOrElse(false)
        }
    if (baseline.isEmpty) return None
    val referenceEdits = aliasReferences(tree).flatMap { expression =>
      val found = scala.collection.mutable.ArrayBuffer.empty[Option[((Int, Int), String)]]
      expression.foreach {
        case attr: UnresolvedAttribute if attr.nameParts.size == 1 =>
          physicalOf.get(attr.nameParts.head.toLowerCase(Locale.ROOT)).foreach { physical =>
            found += nameSpan(sql, attr.nameParts.head, attr.origin.startIndex, attr.origin.stopIndex)
              .map(_ -> physical)
          }
        case _ =>
      }
      found
    }
    if (referenceEdits.exists(_.isEmpty)) return None
    val expected = outputNames.map(name => physicalOf.getOrElse(name.toLowerCase(Locale.ROOT), name))
    val names    = PublicOutputNames(assigned.values.toSeq)
    val renamed  = aliasEdits.flatten ++ starAs(name => physicalOf(name.toLowerCase(Locale.ROOT)))
    Seq(renamed ++ referenceEdits.flatten, renamed).distinct.iterator
      .map(edits => rewrite(sql, edits))
      .collectFirst {
        case Some(rewritten) if verified(spark, baseline.get, rewritten, expected) => Plan(rewritten, names)
      }
  }

  private def rewrite(sql: String, edits: Seq[((Int, Int), String)]): Option[String] = {
    val ordered  = edits.distinct.sortBy(-_._1._1)
    val overlaps = ordered.zip(ordered.drop(1)).exists { case (later, earlier) => earlier._1._2 > later._1._1 }
    if (overlaps) None
    else {
      val builder = new StringBuilder(sql)
      ordered.foreach { case ((begin, end), physical) => builder.replace(begin, end, physical) }
      Some(builder.toString)
    }
  }

  /** Canonicalized plans erase alias and attribute names, so equality proves only names changed. Each analysis numbers
    * its CTEs apart, so plans compare with their CTEs inlined.
    */
  private def verified(spark: SparkSession, sql: String, rewritten: String, expected: Seq[String]): Boolean =
    (1 to VerifyAttempts).exists { _ =>
      Try {
        val before = StatementSnapshots.analysis(spark, sql)
        val after  = StatementSnapshots.analysis(spark, rewritten)
        after.output.map(_.name) == expected &&
        after.output.map(_.dataType) == before.output.map(_.dataType) &&
        sameResult(after, before)
      }.getOrElse(false)
    }

  private def sameResult(a: LogicalPlan, b: LogicalPlan): Boolean =
    InlineCTE(alwaysInline = true)(a).sameResult(InlineCTE(alwaysInline = true)(b))
}
