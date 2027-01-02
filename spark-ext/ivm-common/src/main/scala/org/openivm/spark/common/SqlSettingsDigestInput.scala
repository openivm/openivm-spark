package org.openivm.spark.common

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.CatalystTypeConverters
import org.apache.spark.sql.catalyst.catalog.HiveTableRelation
import org.apache.spark.sql.catalyst.expressions.{ApplyFunctionExpression, Expression, SparkVersion}
import org.apache.spark.sql.catalyst.expressions.objects.{Invoke, StaticInvoke}
import org.apache.spark.sql.catalyst.plans.logical.{
  CTERelationRef,
  LeafNode,
  LocalRelation,
  LogicalPlan,
  OneRowRelation,
  Range,
  SubqueryAlias,
  View
}
import org.apache.spark.sql.connector.catalog.functions.BoundFunction
import org.apache.spark.sql.execution.datasources.LogicalRelation
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.internal.openivm.SqlConfAccess
import org.apache.spark.sql.types.ObjectType

import java.util.Locale

/** Semantic SQL settings, and the historical inputs needed to verify older persisted digests. */
private[spark] object SqlSettingsDigestInput {

  // Spark marks a SQLConf loaded before it finishes registering optional Hive defaults.
  // Complete registration on a private instance during object initialization, without caching values.
  new SQLConf().getAllDefinedConfs

  private val Unset     = "unset"
  private val SetPrefix = "set:"

  // The warehouse only places tables that a statement creates. A view's rows come from the tables it reads, whose
  // identities and versions the view checks on its own.
  private val Placement      = "spark.sql.warehouse.dir"
  private val CatalogPrefix  = "spark.sql.catalog."
  private val SessionCatalog = "spark_catalog"

  private def raw(spark: SparkSession): Map[String, String] = {
    val state = spark.sessionState
    // Building the analyzer runs the session extensions, and Delta's enable Parquet field-id reads.
    // Build it first, so a session reports the same settings before and after its first query.
    require(state.analyzer != null)
    val conf    = state.conf
    val defined = conf.getAllDefinedConfs.map(entry => entry._1 -> entry._2).toMap
    // OpenIVM marks the session clones it runs its own work on for the text scan guard; that is no setting of a view.
    (defined ++ conf.getAllConfs) - FeatureGate.TextScanGuardScopeKey
  }

  /** How [[apply]] sees the projection-candidate limit right now: absent from the digest input, or its
    * value. The limit is an internal Spark setting, so it is absent until a caller sets it.
    */
  def limitMarker(spark: SparkSession): String =
    raw(spark).get(FeatureGate.ProjectionCandidateLimitSparkKey).fold(Unset)(SetPrefix + _)

  /** A [[limitMarker]] as a plain value for telemetry: the inherited value, or `unset`. */
  def markerValue(marker: String): String = marker.stripPrefix(SetPrefix)

  /** [[complete]] without the warehouse location and the `ignored` keys, which [[unusedCatalogOptions]] names. */
  def apply(spark: SparkSession, ignored: Set[String] = Set.empty): Map[String, String] =
    complete(spark) -- ignored - Placement

  /** Restore the inherited projection cap before reading typed defaults and their fallbacks. */
  def effective(
      spark: SparkSession,
      ignored: Set[String],
      defaults: Option[String => Boolean] = None
  ): Map[String, String] = {
    val inherited = complete(spark)
    val conf      = spark.sessionState.conf
    val settings = inherited.get(FeatureGate.ProjectionCandidateLimitInheritedKey).fold(conf) { _ =>
      val copy = conf.clone()
      val key  = FeatureGate.ProjectionCandidateLimitSparkKey
      inherited.get(key).fold(copy.unsetConf(key))(copy.setConfString(key, _))
      copy
    }
    SqlConfAccess.effective(settings, defaults) -- ignored - Placement - FeatureGate.TextScanGuardScopeKey
  }

  // Named Apache flags only: a vendor may lazily register unrelated flags in these same namespaces.
  private val SemanticDefaults = Set(
    "ansi.enabled",
    "ansi.doubleQuotedIdentifiers",
    "ansi.enforceReservedKeywords",
    "ansi.relationPrecedence",
    "ansi.strictIndexOperator",
    "collation.allowInMapKeys",
    "collation.objectLevel.enabled",
    "collation.schemaLevel.enabled",
    "collation.trim.enabled",
    "datetime.java8API.enabled",
    "decimalOperations.allowPrecisionLoss",
    "allowNamedFunctionArguments",
    "analyzer.allowSubqueryExpressionsInLambdasOrHigherOrderFunctions",
    "analyzer.failAmbiguousSelfJoin",
    "analyzer.preferColumnOverLcaInArrayIndex",
    "analyzer.scalarSubqueryAllowGroupByColumnEqualToConstant",
    "analyzer.sqlFunctionResolution.applyConfOverrides",
    "assumeAnsiFalseIfNotPersisted.enabled",
    "chunkBase64String.enabled",
    "columnNameOfCorruptRecord",
    "defaultColumn.enabled",
    "defaultColumn.useNullsForMissingDefaultValues",
    "enforceTypeCoercionBeforeUnionDeduplication.enabled",
    "fromJsonForceNullableSchema",
    "function.concatBinaryAsString",
    "function.eltOutputAsString",
    "icu.caseMappings.enabled",
    "mapZipWithUsesJavaCollections",
    "mergeNestedTypeCoercion.enabled",
    "preserveCharVarcharTypeInfo",
    "prioritizeOrdinalResolutionInSort.enabled",
    "retainGroupColumns",
    "runCollationTypeCastsBeforeAliasAssignment.enabled",
    "runSQLOnFiles",
    "selfJoinAutoResolveAmbiguity",
    "stableDerivedColumnAlias.enabled",
    "timeTravelTimestampKey",
    "timeTravelVersionKey",
    "timeType.enabled",
    "variant.allowDuplicateKeys",
    "variant.allowReadingShredded",
    "parser.eagerEvalOfUnresolvedInlineTable",
    "parser.escapedStringLiterals",
    "parser.quotedRegexColumnNames",
    "legacy.addSingleFileInAddFile",
    "legacy.allowAutoGeneratedAliasForView",
    "legacy.allowHashOnMapType",
    "legacy.allowNegativeScaleOfDecimal",
    "legacy.allowNullComparisonResultInArraySort",
    "legacy.allowParameterlessCount",
    "legacy.allowSessionVariableInPersistedView",
    "legacy.allowStarWithSingleTableIdentifierInCount",
    "legacy.allowTempViewCreationWithMultipleNameparts",
    "legacy.allowUntypedScalaUDF",
    "legacy.allowZeroIndexInFormatString",
    "legacy.avro.allowIncompatibleSchema",
    "legacy.avro.datetimeRebaseModeInRead",
    "legacy.bangEqualsNot",
    "legacy.blockCreateTempTableUsingProvider",
    "legacy.bucketedTableScan.outputOrdering",
    "legacy.castComplexTypesToString.enabled",
    "legacy.charVarcharAsString",
    "legacy.codingErrorAction",
    "legacy.collationAwareHashFunctions",
    "legacy.compareDateTimestampInTimestamp",
    "legacy.consecutiveStringLiterals.enabled",
    "legacy.createEmptyCollectionUsingStringType",
    "legacy.csv.enableDateTimeParsingFallback",
    "legacy.ctePrecedencePolicy",
    "legacy.dataset.nameNonStructGroupingKeyAsValue",
    "legacy.decimal.retainFractionDigitsOnTruncate",
    "legacy.disableMapKeyNormalization",
    "legacy.doLooseUpcast",
    "legacy.duplicateBetweenInput",
    "legacy.earlyEvalCurrentTime",
    "legacy.execution.pandas.groupedMap.assignColumnsByName",
    "legacy.execution.pythonUDF.pandas.conversion.enabled",
    "legacy.execution.pythonUDTF.pandas.conversion.enabled",
    "legacy.exponentLiteralAsDecimal.enabled",
    "legacy.extraOptionsBehavior.enabled",
    "legacy.followThreeValuedLogicInArrayExists",
    "legacy.fromDayTimeString.enabled",
    "legacy.groupingIdWithAppendedUserGroupBy",
    "legacy.histogramNumericPropagateInputType",
    "legacy.identifierClause",
    "legacy.inlineCTEInCommands",
    "legacy.inSubqueryNullability",
    "legacy.integerGroupingId",
    "legacy.interval.enabled",
    "legacy.javaCharsets",
    "legacy.json.allowEmptyString.enabled",
    "legacy.json.enableDateTimeParsingFallback",
    "legacy.keepPartitionSpecAsStringLiteral",
    "legacy.literal.pickMinimumPrecision",
    "legacy.lpadRpadAlwaysReturnString",
    "legacy.negativeIndexInArrayInsert",
    "legacy.noCharPaddingInPredicate",
    "legacy.notReserveProperties",
    "legacy.nullInEmptyListBehavior",
    "legacy.nullValueWrittenAsQuotedEmptyStringCsv",
    "legacy.parameterSubstitution.constantsOnly",
    "legacy.parquet.datetimeRebaseModeInRead",
    "legacy.parquet.int96RebaseModeInRead",
    "legacy.parquet.nanosAsLong",
    "legacy.parquet.returnNullStructIfAllFieldsMissing",
    "legacy.parseNullPartitionSpecAsStringLiteral",
    "legacy.parseQueryWithoutEof",
    "legacy.parser.havingWithoutGroupByAsWhere",
    "legacy.pathOptionBehavior.enabled",
    "legacy.percentileDiscCalculation",
    "legacy.raiseErrorWithoutErrorClass",
    "legacy.readFileSourceTableCacheIgnoreOptions",
    "legacy.respectNullabilityInTextDatasetConversion",
    "legacy.scalarSubqueryAllowGroupByNonEqualityCorrelatedPredicate",
    "legacy.scalarSubqueryCountBugBehavior",
    "legacy.setopsPrecedence.enabled",
    "legacy.sizeOfNull",
    "legacy.statisticalAggregate",
    "legacy.timeParserPolicy",
    "legacy.storeAnalyzedPlanForView",
    "legacy.truncateForEmptyRegexSplit",
    "legacy.typeCoercion.datetimeToString.enabled",
    "legacy.useCurrentConfigsForView",
    "legacy.useLegacyXMLParser",
    "legacy.v1IdentifierNoCatalog",
    "legacy.viewSchemaBindingMode",
    "legacy.viewSchemaCompensation",
    "session.timeZone",
    "caseSensitive",
    "storeAssignmentPolicy",
    "mapKeyDedupPolicy",
    "defaultCatalog",
    "defaultCollation",
    "timestampType",
    "binaryOutputStyle",
    "files.ignoreCorruptFiles",
    "files.ignoreMissingFiles",
    "parquet.binaryAsString",
    "parquet.outputTimestampType",
    "parquet.int96AsTimestamp",
    "parquet.int96TimestampConversion",
    "parquet.int64AsTimestampMillis",
    "parquet.int96RebaseModeInRead",
    "parquet.datetimeRebaseModeInRead",
    "parquet.inferTimestampNTZ.enabled",
    "parquet.fieldId.read.enabled",
    "parquet.fieldId.read.ignoreMissing",
    "parquet.ignoreVariantAnnotation",
    "parquet.mergeSchema",
    "parquet.respectSummaryFiles",
    "avro.datetimeRebaseModeInRead",
    "csv.parser.columnPruning.enabled",
    "json.enablePartialResults",
    "json.enableExactStringParsing",
    "jsonGenerator.ignoreNullFields",
    "jsonGenerator.writeNullIfWithDefaultValue",
    "readSideCharPadding",
    "groupByAliases",
    "groupByOrdinal",
    "orderByOrdinal",
    "variable.substitute",
    "lateralColumnAlias.enableImplicitResolution"
  ).map("spark.sql." + _)

  // Recorded only when they differ from Spark's default: digests of this format were taken before they counted. The
  // optimizer flags are the ones that change a query's rows, not only its plan or whether it runs.
  private val CountedWhenChanged = Map(
    "files.supportSecondOffsetFormat"                                         -> "true",
    "optimizer.decorrelateExistsSubqueryLegacyIncorrectCountHandling.enabled" -> "false",
    "optimizer.decorrelateInnerQuery.enabled"                                 -> "true",
    "optimizer.decorrelateSubqueryLegacyIncorrectCountHandling.enabled"       -> "false",
    "optimizer.decorrelateSubqueryPreventConstantHoldingForCountBug.enabled"  -> "true",
    "optimizer.decorrelateUnionOrSetOpUnderLimit.enabled"                     -> "true",
    "optimizer.enableJsonExpressionOptimization"                              -> "true",
    "optimizer.excludedRules"                                                 -> "",
    "optimizer.metadataOnly"                                                  -> "false",
    "optimizer.nestedSchemaPruning.enabled"                                   -> "true"
  ).map { case (key, default) => s"spark.sql.$key" -> default }

  /** The exact Spark version, for `plans` that read it: a patch release changes their rows. Spark 3.5 evaluates VALUES
    * as it analyzes them, which leaves only the version's text.
    */
  def readVersion(spark: SparkSession, plans: Seq[LogicalPlan]): Map[String, String] = {
    lazy val release = """^\d+\.\d+\.\d+""".r.findFirstIn(spark.version).getOrElse(spark.version)
    if (
      plans.exists(_.collectWithSubqueries {
        case node if node.expressions.exists(_.exists(_.isInstanceOf[SparkVersion])) => node
        case values: LocalRelation
            if values.data.exists(CatalystTypeConverters.convertToScala(_, values.schema).toString.contains(release)) =>
          values
      }.nonEmpty)
    ) Map("spark.sql.version()" -> spark.version)
    else Map.empty
  }

  /** Named semantic keys use effective values; catalog options remain scoped to the query's inputs. */
  def semantic(spark: SparkSession, ignored: Set[String] = Set.empty): Map[String, String] = {
    def include(key: String): Boolean =
      SemanticDefaults(key) || CountedWhenChanged.contains(key) || key.startsWith(CatalogPrefix)
    val input = effective(spark, ignored, Some(include))
      .filter { case (key, value) => include(key) && !CountedWhenChanged.get(key).contains(value) }
      .map {
        // Both encodings preserve microseconds; TIMESTAMP_MILLIS truncates persisted Delta values.
        case (key @ "spark.sql.parquet.outputTimestampType", "INT96" | "TIMESTAMP_MICROS") =>
          key -> "MICROSECOND_PRECISION"
        case entry => entry
      }
    SemanticLazyDefaults.foldLeft(input) { case (all, (line, key, default)) =>
      if (spark.version.startsWith(line) && !ignored(key) && !all.contains(key)) all.updated(key, default) else all
    }
  }

  /** The settings of `spark`, with the projection-candidate cap a REFRESH clone injected replaced by the
    * state it inherited (see [[limitMarker]]), so a digest taken under the cap equals the one taken without it.
    * Grouped-distinct state hashes all of them, so an earlier version still reads the identity it writes.
    */
  def complete(spark: SparkSession): Map[String, String] = {
    val all = raw(spark)
    val key = FeatureGate.ProjectionCandidateLimitSparkKey
    all.get(FeatureGate.ProjectionCandidateLimitInheritedKey) match {
      case Some(Unset)                        => all - key
      case Some(m) if m.startsWith(SetPrefix) => all.updated(key, m.stripPrefix(SetPrefix))
      case _                                  => all
    }
  }

  def hasCatalogOptions(spark: SparkSession): Boolean =
    spark.sessionState.conf.getAllConfs.keysIterator.exists(_.startsWith(CatalogPrefix))

  /** Registrations and options of the catalogs that none of `plans` reads: each `spark.sql.catalog.<name>` setting
    * other than the session catalog that resolves no table in the plans. None when a plan calls a function a catalog
    * provides, which could read its catalog's options, or reads a table no catalog can be named for.
    */
  def unusedCatalogOptions(spark: SparkSession, plans: Seq[LogicalPlan]): Set[String] = {
    def lower(name: String) = name.toLowerCase(Locale.ROOT)
    def catalogFunction(expression: Expression): Boolean = expression.exists {
      case _: ApplyFunctionExpression                                        => true
      case aggregate if aggregate.getClass.getName.endsWith(".V2Aggregator") => true
      case invoke: StaticInvoke => classOf[BoundFunction].isAssignableFrom(invoke.staticObject)
      case invoke: Invoke =>
        invoke.targetObject.dataType match {
          case ObjectType(cls) => classOf[BoundFunction].isAssignableFrom(cls)
          case _               => false
        }
      case _ => false
    }
    val callsCatalogFunction = plans.exists(_.collectWithSubqueries {
      case node if node.expressions.exists(catalogFunction) => true
    }.nonEmpty)
    val read = plans.foldLeft(Option(Set.empty[String])) { (found, plan) =>
      for (catalogs <- found; more <- readCatalogs(plan, None)) yield catalogs ++ more.map(lower)
    }
    read.filterNot(_ => callsCatalogFunction).fold(Set.empty[String]) { catalogs =>
      val settings = raw(spark)
      val registered = settings.keySet.collect {
        case key if key.startsWith(CatalogPrefix) && !key.stripPrefix(CatalogPrefix).contains('.') =>
          key.stripPrefix(CatalogPrefix)
      }
      val unused = registered.filterNot { name =>
        lower(name) == SessionCatalog || catalogs(lower(name))
      }
      settings.keySet.filter(key =>
        unused.exists(name => key == s"$CatalogPrefix$name" || key.startsWith(s"$CatalogPrefix$name."))
      )
    }
  }

  // The catalogs that resolve the tables `plan` reads: a relation's own catalog and the first part of the alias the
  // analyzer gives a table it resolves, `<catalog>.<namespace>.<table>`, which remains when Delta reads a catalog's
  // table as files. None when a table relation names no catalog, or for a leaf this does not know.
  private def readCatalogs(plan: LogicalPlan, alias: Option[String]): Option[Set[String]] = {
    val scope = plan match {
      case named: SubqueryAlias if named.identifier.qualifier.nonEmpty => named.identifier.qualifier.headOption
      case _: View                                                     => None
      case _                                                           => alias
    }
    def named(catalogs: Iterable[String]): Option[Set[String]] = Some(catalogs.toSet).filter(_.nonEmpty)
    val own = plan match {
      case relation: DataSourceV2Relation => named(relation.catalog.map(_.name()) ++ scope)
      case relation: LogicalRelation      => named(relation.catalogTable.flatMap(_.identifier.catalog) ++ scope)
      case relation: HiveTableRelation    => named(relation.tableMeta.identifier.catalog ++ scope)
      case _: LocalRelation | _: OneRowRelation | _: Range | _: CTERelationRef => Some(Set.empty[String])
      case _: LeafNode                                                         => None
      case _                                                                   => Some(Set.empty[String])
    }
    (plan.children ++ plan.subqueries).foldLeft(own) { (found, next) =>
      for (catalogs <- found; more <- readCatalogs(next, scope)) yield catalogs ++ more
    }
  }

  // Public settings a Spark line declares lazily, with their defaults. Spark 4.1 registers the map-key
  // collation default on first use, e.g. on a session's first ALTER TABLE ADD COLUMNS.
  private val LazyDefaults = Seq(("4.1.", "spark.sql.collation.allowInMapKeys", "false"))
  private val SemanticLazyDefaults = LazyDefaults ++ Seq(
    ("4.1.", "spark.sql.collation.objectLevel.enabled", "true"),
    ("4.1.", "spark.sql.collation.schemaLevel.enabled", "false"),
    ("4.1.", "spark.sql.collation.trim.enabled", "true"),
    ("4.1.", "spark.sql.legacy.collationAwareHashFunctions", "false")
  )

  /** `input` as a digest should record it, then as one captured before Spark registered a lazily declared
    * default may have: without that default. Each is followed by the form an earlier version recorded, which also
    * hashed the warehouse location and the options of catalogs the view does not read.
    */
  def registrations(spark: SparkSession, input: Map[String, String]): List[Map[String, String]] = {
    val current = LazyDefaults.foldLeft(List(input)) { case (inputs, (line, key, default)) =>
      if (spark.version.startsWith(line) && input.get(key).forall(_ == default))
        inputs.map(_.updated(key, default)) ++ inputs.map(_ - key)
      else inputs
    }
    val all = raw(spark)
    val catalogRegistrations = all.filter { case (key, _) =>
      !input.contains(key) && key.startsWith(CatalogPrefix) && !key.stripPrefix(CatalogPrefix).contains('.')
    }
    val withRegistrations = (current ++ current.map(_ ++ catalogRegistrations)).distinct
    val restored = all.filter { case (key, _) =>
      !input.contains(key) &&
      (key == Placement || (key.startsWith(CatalogPrefix) && key.stripPrefix(CatalogPrefix).contains('.')))
    }
    if (restored.isEmpty) withRegistrations else (withRegistrations ++ withRegistrations.map(_ ++ restored)).distinct
  }
}
