package org.openivm.spark.streaming

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import com.fasterxml.jackson.databind.node.ObjectNode
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.analysis.UnresolvedRelation
import org.apache.spark.sql.catalyst.catalog.{CatalogStorageFormat, CatalogTable, CatalogTableType}
import org.apache.spark.sql.catalyst.expressions.SubqueryExpression
import org.apache.spark.sql.catalyst.plans.logical.{SubqueryAlias, View}
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.openivm.spark.commands.{CreateStreamingTableCommand, DbtNodeStatementCommand}

import scala.collection.mutable.ArrayBuffer
import scala.jdk.CollectionConverters._
import scala.util.Try

/** Recognizes definition drift that cannot change what a streaming table writes, so reconciliation
  * resumes the owned checkpoint instead of rebuilding the target and replaying every source snapshot.
  *
  * A persisted definition fingerprints each source's full schema, so a column added upstream changes
  * the fingerprint even when the declaration never reads it. Telemetry sources evolve this way, and a
  * rebuild replays sources whose oldest files may already have expired from storage.
  */
private[streaming] object StreamingDefinitionDrift {

  /** Opt-in: an unchanged, view-free declaration keeps its checkpoint when only the analyzer's plan
    * encoding differs, for example after a Spark runtime patch. Off by default because session
    * settings such as ANSI mode or the time zone surface only in the analyzed plan.
    */
  val IgnoreAnalyzedPlanDriftKey: String = "spark.openivm.streaming.definition.ignoreAnalyzedPlanDrift"

  private val Mapper        = new ObjectMapper()
  private val OutputMarker  = "output=["
  private val PrunedOutput  = "output=<relation-output>"
  private val SchemaField   = "schema"
  private val OptionsField  = "options"
  private val AnalyzedField = "analyzedPlan"
  private val SourcesField  = "sources"
  private val OutputField   = "outputSchema"
  private val MarksField    = "watermarks"
  // Semantic fields a read signature covers on the columns a stream reads, without comments.
  private val ReadCovered    = Set(AnalyzedField, OutputField, MarksField)
  private val QuotedContexts = Set('"', '`')

  /** Whether analyzer encoding drift of an unchanged declaration resumes the owned checkpoint.
    *
    * @param spark session whose configuration applies
    */
  def ignoreAnalyzedPlanDrift(spark: SparkSession): Boolean =
    spark.conf.getOption(IgnoreAnalyzedPlanDriftKey).exists(_.trim.equalsIgnoreCase("true"))

  /** Prove a single DataFrame temporary-view TEXT source was only rewritten as a direct path.
    * Reconstruct the old representation in memory and require its entire semantic definition to
    * match, rather than deleting view wrappers or ignoring analyzed expressions in the saved plan.
    */
  def equivalentTextPath(
      spark: SparkSession,
      manifest: StreamingTableManifest,
      spec: StreamingTableSpec,
      requested: StreamingTableDefinition
  ): Boolean = {
    val stored     = Mapper.readTree(manifest.semanticJson)
    val next       = Mapper.readTree(requested.semanticJson)
    val oldSources = Option(stored.get(SourcesField)).filter(node => node.isArray && node.size() == 1)
    val newSources = Option(next.get(SourcesField)).filter(node => node.isArray && node.size() == 1)
    val sameSource = for {
      before <- oldSources.map(_.get(0))
      after  <- newSources.map(_.get(0))
      if textField(before, "provider").contains("text") && textField(after, "provider").contains("text")
      if fieldNames(before, after).filterNot(_ == OptionsField).forall(field => before.get(field) == after.get(field))
      previous <- textOptions(before.get(OptionsField))
      current  <- textOptions(after.get(OptionsField))
      if qualifiedTextOptions(spark, previous) == qualifiedTextOptions(spark, current)
    } yield previous
    if (sameSource.isEmpty) return false

    val direct = spec.query.collect { case relation: UnresolvedRelation => relation }
    if (
      direct.size != 1 || !direct.head.isStreaming ||
      !direct.head.multipartIdentifier.headOption.exists(_.equalsIgnoreCase("text")) ||
      direct.head.multipartIdentifier.size != 2 ||
      !new org.apache.hadoop.fs.Path(direct.head.multipartIdentifier(1)).isAbsolute ||
      spec.query.exists(_.expressions.exists(SubqueryExpression.hasSubquery))
    ) return false

    val query = textField(Mapper.readTree(manifest.diagnosticJson), "normalizedQuery")
    if (query.isEmpty) return false
    // Spark 3.5's bare parseQuery bypasses the DDL body's STREAM/WITH adapter.
    val previousQuery = spark.sessionState.sqlParser.parsePlan(
      s"CREATE STREAMING TABLE ${StreamingTableMetadata.quoteMultipart(spec.name)} AS ${query.get}"
    ) match {
      case command: CreateStreamingTableCommand                             => command.spec.query
      case DbtNodeStatementCommand(_, command: CreateStreamingTableCommand) => command.spec.query
      case _                                                                => return false
    }
    val previous = previousQuery.collect { case relation: UnresolvedRelation => relation }
    if (
      previous.size != 1 || previous.head.isStreaming || previous.head.multipartIdentifier.size != 1 ||
      !previous.head.options.asCaseSensitiveMap().isEmpty
    ) return false

    val options = sameSource.get
    val path    = options.get("path")
    if (path.isEmpty) return false
    val source   = spark.readStream.format("text").options(options - "path").load(path.get)
    val viewName = previous.head.multipartIdentifier.head
    val descriptor = CatalogTable(
      identifier = TableIdentifier(viewName),
      tableType = CatalogTableType.VIEW,
      storage = CatalogStorageFormat.empty,
      schema = source.schema,
      properties = Map(CatalogTable.VIEW_STORING_ANALYZED_PLAN -> "true")
    )
    val view = SubqueryAlias(viewName, View(descriptor, isTempView = true, child = source.queryExecution.analyzed))
    val declaration = spec.query.transformUp { case _: UnresolvedRelation => previous.head }
    val rebound     = declaration.transformUp { case _: UnresolvedRelation => view }
    val frame       = StreamingDatasetAccess.ofRows(spark, rebound)
    val reconstructed = StreamingTableDefinition.build(
      spark,
      spec.copy(query = declaration),
      frame.queryExecution.analyzed,
      StreamingTableMetadata.canonicalIdentity(spark, spec.name),
      StreamingRuntimeOptions.parse(spec.options)
    )
    StreamingTableDefinition.semanticallyEquivalent(manifest.semanticJson, reconstructed.semanticJson)
  }

  private def textOptions(node: JsonNode): Option[Map[String, String]] =
    Option(node).filter(_.isObject).filter(_.elements().asScala.forall(_.isTextual)).map { options =>
      options.fieldNames().asScala.map(key => key -> options.get(key).asText()).toMap
    }

  private def qualifiedTextOptions(spark: SparkSession, options: Map[String, String]): Map[String, String] =
    options.map {
      case (key @ ("path" | "sourcearchivedir"), value) =>
        key -> StreamingTableMetadata.normalizePath(spark, value)
      case other => other
    }

  /** Whether a stored definition and a requested one describe the same stream although their
    * fingerprints differ.
    *
    * When both definitions carry matching read signatures (#297), the plan, output schema, watermarks and source
    * schemas agree on the source columns the query reads, without column comments, and a source Delta reads natively
    * keeps every column it had. The signature digests the expanded plan, so with every other semantic field equal the
    * stream resumes, even when its declaration expands a view or binds a raw Delta source. A stream with a retained
    * lookup does not: that state is bound to its exact admission scope, which drift changes.
    *
    * Otherwise the original rules apply, and a source Delta reads natively must still keep every column it had when
    * both definitions carry read signatures. Every semantic field except the analyzed plan and source schemas must be
    * equal. Each stored source column must still exist unchanged, which admits only added columns. The analyzed plans
    * must match once relation output lists are ignored, so an added column cannot reach the query;
    * `ignoreAnalyzedPlan` skips that comparison. Expanded declarations are never resumable by these rules, because a
    * redefined view leaves the declaration unchanged.
    *
    * @param storedSemanticJson  semantic JSON persisted in the owned target's manifest
    * @param requested           freshly analyzed definition for the submitted declaration
    * @param expandsViews        whether resolving the submitted declaration expanded a view or bound a raw Delta source
    * @param ignoreAnalyzedPlan  whether analyzer encoding drift of an unchanged declaration is accepted
    * @param storedReadSignature read signature persisted in the owned target's manifest
    */
  def resumable(
      storedSemanticJson: String,
      requested: StreamingTableDefinition,
      expandsViews: Boolean,
      ignoreAnalyzedPlan: Boolean,
      storedReadSignature: Option[String] = None
  ): Boolean = {
    val stored = Mapper.readTree(StreamingTableDefinition.normalizeSemanticJson(storedSemanticJson))
    val next   = Mapper.readTree(StreamingTableDefinition.normalizeSemanticJson(requested.semanticJson))
    val signatures = for {
      before <- storedReadSignature.flatMap(readSignature)
      after  <- requested.readSignature.flatMap(readSignature)
    } yield (before, after)
    // Delta restarts a stream it reads natively only while that source keeps every column it had.
    val keepsNatives = signatures.forall { case (before, after) => keepsNativeColumns(before, after) }
    // A retained lookup is keyed by the exact admission scope, which drift changes.
    val reads = requested.lookupVersions.isEmpty && keepsNatives &&
      signatures.exists { case (before, after) => before.digest == after.digest } &&
      fieldNames(stored, next).forall {
        case SourcesField =>
          sourcesResumable(stored.get(SourcesField), next.get(SourcesField), requested, (_, _) => true)
        case field if ReadCovered(field) => true
        case field                       => stored.get(field) == next.get(field)
      }
    reads || keepsNatives && !expandsViews && fieldNames(stored, next).forall {
      case SourcesField =>
        sourcesResumable(stored.get(SourcesField), next.get(SourcesField), requested, addedColumnsOnly)
      case AnalyzedField =>
        ignoreAnalyzedPlan || {
          val before = textField(stored, AnalyzedField).flatMap(withoutRelationOutputs)
          before.nonEmpty && before == textField(next, AnalyzedField).flatMap(withoutRelationOutputs)
        }
      case field => stored.get(field) == next.get(field)
    }
  }

  /** What drift resumable by its read signature leaves unchanged in `definition` (#297): that signature and every
    * semantic field it does not cover, without source schemas. None without a read signature.
    */
  def readIdentity(definition: StreamingTableDefinition): Option[String] =
    for {
      signature <- definition.readSignature.flatMap(readSignature)
      semantic <- Some(Mapper.readTree(StreamingTableDefinition.normalizeSemanticJson(definition.semanticJson)))
        .collect { case node: ObjectNode => node }
    } yield {
      ReadCovered.foreach(field => semantic.remove(field))
      semantic.path(SourcesField).elements().asScala.foreach {
        case source: ObjectNode => source.remove(SchemaField)
        case _                  => ()
      }
      StreamingTableDefinition.sha256(s"${Mapper.writeValueAsString(semantic)}\n${signature.digest}")
    }

  /** Whether a manifest lacks the read signature this extension version records. */
  def recordsReads(stored: Option[String], requested: StreamingTableDefinition): Boolean =
    requested.readSignature.flatMap(readSignature).nonEmpty && stored.flatMap(readSignature).isEmpty

  private final case class ReadSignature(digest: String, columns: Map[String, Map[String, String]])

  private def readSignature(json: String): Option[ReadSignature] =
    Try {
      val root = Mapper.readTree(json)
      require(root.path("v").asInt() == 1 && root.path("digest").isTextual)
      val natives = root.path("columns")
      val columns = natives.fieldNames().asScala.toSeq.map { occurrence =>
        val node = natives.get(occurrence)
        occurrence -> node.fieldNames().asScala.toSeq.map(name => name -> node.get(name).asText()).toMap
      }
      ReadSignature(root.get("digest").asText(), columns.toMap)
    }.toOption

  private def keepsNativeColumns(before: ReadSignature, after: ReadSignature): Boolean =
    before.columns.forall { case (occurrence, columns) =>
      after.columns.get(occurrence).exists(now => columns.forall { case (name, id) => now.get(name).contains(id) })
    }

  private def addedColumnsOnly(before: JsonNode, after: JsonNode): Boolean =
    (for {
      previous <- textField(before, SchemaField).flatMap(topLevelElements)
      current  <- textField(after, SchemaField).flatMap(topLevelElements)
    } yield previous.toSet.subsetOf(current.toSet)).getOrElse(false)

  /** Split a bracketed signature list into its top-level elements, honouring JSON strings, backtick
    * identifiers and nested `[]`, `()` and `<>`.
    *
    * @param list signature list such as a persisted source schema
    * @return the elements, or None when the text is not a well-formed list
    */
  def topLevelElements(list: String): Option[Seq[String]] =
    if (!list.startsWith("[") || !list.endsWith("]")) None
    else {
      val body     = list.substring(1, list.length - 1)
      val elements = ArrayBuffer.empty[String]
      val current  = new StringBuilder
      if (
        !scan(body) { (char, depth, quoted) =>
          if (char == ',' && depth == 0 && !quoted) {
            elements += current.toString
            current.clear()
          } else current.append(char)
          true
        }
      ) None
      else {
        if (current.nonEmpty || elements.nonEmpty) elements += current.toString
        Some(elements.toSeq)
      }
    }

  /** Replace every relation `output=[...]` list of an encoded plan with a fixed token.
    *
    * @param plan structural plan text persisted in a definition
    * @return the plan without relation output lists, or None when the text is malformed
    */
  def withoutRelationOutputs(plan: String): Option[String] = {
    val out   = new StringBuilder
    var index = 0
    var valid = true
    while (valid && index < plan.length) {
      nextUnquoted(plan, index) match {
        case None =>
          out.append(plan.substring(index))
          index = plan.length
        case Some(marker) =>
          out.append(plan.substring(index, marker)).append(PrunedOutput)
          closingBracket(plan, marker + OutputMarker.length - 1) match {
            case Some(end) => index = end + 1
            case None      => valid = false
          }
      }
    }
    if (valid) Some(out.toString) else None
  }

  private def sourcesResumable(
      stored: JsonNode,
      requested: JsonNode,
      definition: StreamingTableDefinition,
      schemas: (JsonNode, JsonNode) => Boolean
  ): Boolean =
    stored != null && requested != null && stored.isArray && requested.isArray &&
      stored.size() == requested.size() &&
      stored.elements().asScala.zip(requested.elements().asScala).zipWithIndex.forall { case ((before, after), index) =>
        val operational = definition.sources.lift(index).map(_.operationalOptions.keySet).getOrElse(Set.empty)
        fieldNames(before, after).forall {
          case SchemaField => schemas(before, after)
          case OptionsField =>
            semanticOptions(before.get(OptionsField), operational) ==
              semanticOptions(after.get(OptionsField), operational)
          case field => before.get(field) == after.get(field)
        }
      }

  private def semanticOptions(node: JsonNode, operational: Set[String]): Map[String, JsonNode] =
    Option(node)
      .filter(_.isObject)
      .map(options => options.fieldNames().asScala.map(key => key -> options.get(key)).toMap)
      .getOrElse(Map.empty[String, JsonNode])
      .filterNot { case (key, _) => operational.contains(key) }

  private def fieldNames(left: JsonNode, right: JsonNode): Set[String] =
    (left.fieldNames().asScala ++ right.fieldNames().asScala).toSet

  private def textField(node: JsonNode, field: String): Option[String] =
    Option(node.get(field)).filter(_.isTextual).map(_.asText())

  private def nextUnquoted(text: String, from: Int): Option[Int] = {
    var found  = Option.empty[Int]
    var offset = from
    scan(text.substring(from)) { (_, _, quoted) =>
      if (!quoted && text.startsWith(OutputMarker, offset)) found = Some(offset)
      offset += 1
      found.isEmpty
    }
    found
  }

  private def closingBracket(text: String, open: Int): Option[Int] = {
    var end    = Option.empty[Int]
    var offset = open
    scan(text.substring(open)) { (char, depth, quoted) =>
      if (!quoted && char == ']' && depth == 0 && offset > open) end = Some(offset)
      offset += 1
      end.isEmpty
    }
    end
  }

  /** Visit characters until `visit` returns false, passing the bracket depth (after a closing and
    * before an opening bracket) and whether the character lies inside a JSON string or backtick
    * identifier. Returns whether a completed scan ended balanced.
    */
  private def scan(text: String)(visit: (Char, Int, Boolean) => Boolean): Boolean = {
    var depth    = 0
    var quote    = Option.empty[Char]
    var escaped  = false
    var balanced = true
    var index    = 0
    var going    = true
    while (going && index < text.length) {
      val char = text.charAt(index)
      quote match {
        case Some(open) =>
          if (escaped) escaped = false
          else if (open == '"' && char == '\\') escaped = true
          else if (char == open) quote = None
          going = visit(char, depth, true)
        case None if QuotedContexts.contains(char) =>
          quote = Some(char)
          going = visit(char, depth, true)
        case None if char == '[' || char == '(' || char == '<' =>
          going = visit(char, depth, false)
          depth += 1
        case None if char == ']' || char == ')' || char == '>' =>
          depth -= 1
          if (depth < 0) balanced = false
          going = visit(char, depth, false)
        case None =>
          going = visit(char, depth, false)
      }
      index += 1
    }
    !going || (balanced && depth == 0 && quote.isEmpty)
  }
}
