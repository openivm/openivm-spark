package org.openivm.spark.commands

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions.{
  Alias,
  Attribute,
  Cast,
  CurrentCatalog,
  CurrentDatabase,
  CurrentUser,
  Encode,
  Expression,
  Md5,
  Sha2,
  SortOrder,
  UserDefinedExpression,
  WindowFrame,
  WindowSpecDefinition
}
import org.apache.spark.sql.catalyst.plans.logical.{
  CTERelationRef,
  LeafNode,
  LocalRelation,
  LogicalPlan,
  OneRowRelation,
  Sample,
  View,
  Window
}
import org.apache.spark.sql.delta.files.{TahoeFileIndex, TahoeLogFileIndex}
import org.apache.spark.sql.execution.datasources.{HadoopFsRelation, LogicalRelation}
import org.apache.spark.sql.types.{ArrayType, BinaryType, DataType, MapType, StringType, StructType, UserDefinedType}
import org.openivm.spark.common.{
  DeltaTableVersion,
  MvMetadata,
  SparkRelease,
  SqlSettingsDigestInput,
  StatementSnapshots
}

import java.security.MessageDigest
import scala.util.control.NonFatal

/** Proof that a `REFRESH POLICY FULL` recompute would reproduce the view's rows: the physical
  * Delta identity and version of every table its query read, and a digest of the session settings
  * its rows can depend on, recorded after each recompute.
  */
private[commands] object FullSourceSnapshot {
  val Key                          = "_ivm_full_source_snapshot"
  val StaticSettingsKey            = "_ivm_static_settings"
  val StaticIgnoresBinaryStyleKey  = "_ivm_static_ignores_binary_style"
  private val BinaryOutputStyleKey = "spark.sql.binaryOutputStyle"
  private val json                 = new ObjectMapper()

  final case class Source(name: String, path: String, tableId: String, version: Long)

  /** `settings` is the settings digest a refresh records. `earlier` holds the digests another refresh may have
    * recorded for the same settings (see [[settingsCandidates]]), and no encoding includes them.
    */
  final case class Snapshot(settings: String, sources: Seq[Source], earlier: Seq[String] = Nil) {

    /** Whether `recorded` names these sources under these settings. */
    def reproduces(recorded: Snapshot): Boolean =
      recorded.sources == sources && (settings +: earlier).contains(recorded.settings)

    /** Every way a refresh may have encoded this snapshot at `mvVersion`, the current one first. */
    def encodings(mvVersion: Long): Seq[String] =
      (settings +: earlier).distinct.map(digest => encode(mvVersion, Snapshot(digest, sources)))
  }

  // Execution tuning, which OpenIVM overrides inside a refresh, cannot change a query's rows.
  private val tuningPrefixes =
    Seq("spark.sql.adaptive.", "spark.sql.autoBroadcastJoinThreshold", "spark.sql.optimizer.runtime")
  private val partitionSizing = Set(
    "spark.sql.files.openCostInBytes",
    "spark.sql.files.maxPartitionBytes",
    "spark.sql.files.minPartitionNum",
    "spark.sql.files.maxPartitionNum",
    "spark.sql.shuffle.partitions"
  )

  /** Digest of every SQL setting, defaulted or set, that a recompute's rows can depend on (the
    * session time zone, ANSI mode, parser and datetime policies, ...), so changing any of them
    * forces a recompute. With the query's `plans`, the options of catalogs it does not read are left
    * out (see [[SqlSettingsDigestInput.unusedCatalogOptions]]).
    */
  def settings(
      spark: SparkSession,
      ignoreBinaryOutputStyle: Boolean = false,
      ignorePartitionSizing: Boolean = false,
      plans: Seq[LogicalPlan] = Nil
  ): String =
    settingsDigest(
      s"${SparkRelease(spark.version)}:semantic",
      SqlSettingsDigestInput.semantic(spark, ignoredBy(spark, plans)) ++ SqlSettingsDigestInput
        .readVersion(spark, plans),
      ignoreBinaryOutputStyle,
      ignorePartitionSizing
    )

  /** [[settings]], then each digest the same settings have in a JVM that has, or has not, registered a lazily
    * declared default (see [[SqlSettingsDigestInput.registrations]]), which another refresh may have recorded.
    */
  def settingsCandidates(
      spark: SparkSession,
      ignoreBinaryOutputStyle: Boolean = false,
      ignorePartitionSizing: Boolean = false,
      plans: Seq[LogicalPlan] = Nil
  ): List[String] = {
    val input = SqlSettingsDigestInput(spark, ignoredBy(spark, plans))
    (settings(spark, ignoreBinaryOutputStyle, ignorePartitionSizing, plans) ::
      (input :: SqlSettingsDigestInput.registrations(spark, input))
        .map(settingsDigest(spark.version, _, ignoreBinaryOutputStyle, ignorePartitionSizing))).distinct
  }

  private def ignoredBy(spark: SparkSession, plans: Seq[LogicalPlan]): Set[String] =
    if (plans.isEmpty) Set.empty else SqlSettingsDigestInput.unusedCatalogOptions(spark, plans)

  def restatementSettingsMatch(spark: SparkSession, stored: String, plans: Seq[LogicalPlan] = Nil): Boolean = {
    val input = SqlSettingsDigestInput(spark, ignoredBy(spark, plans))
    def matches(settings: Map[String, String]): Boolean =
      settingsDigest(spark.version, settings, ignoreBinaryOutputStyle = false, ignorePartitionSizing = false) == stored
    stored == settings(spark, plans = plans) || matches(input) || SqlSettingsDigestInput
      .registrations(spark, input)
      .exists(settings => settings != input && matches(settings))
  }

  def settingsDigest(
      version: String,
      input: Map[String, String],
      ignoreBinaryOutputStyle: Boolean,
      ignorePartitionSizing: Boolean
  ): String = {
    val sql = input.toVector
      .filter { case (key, _) =>
        key.startsWith("spark.sql.") && !tuningPrefixes.exists(key.startsWith) &&
        (!ignoreBinaryOutputStyle || key != BinaryOutputStyleKey) && (!ignorePartitionSizing || !partitionSizing(key))
      }
      .sortBy(_._1)
    val encoded = json.writeValueAsBytes(sql.map { case (key, value) => Array(key, value) }.toArray)
    version + ":" + MessageDigest.getInstance("SHA-256").digest(encoded).map(b => f"${b & 255}%02x").mkString
  }

  // Older SQLConf digests contain the original spelling of SET, including mixed-case false.
  private val readFlags = {
    val common = Vector("false", "true", "FALSE", "TRUE", "False", "True")
    val variants = Vector("false", "true").flatMap { word =>
      word.foldLeft(Vector("")) { (prefixes, c) => prefixes.flatMap(p => Vector(p + c, p + c.toUpper)) }
    }
    (common ++ variants).distinct
  }

  // The clock sees expanded views; the subscription scope sees the original query. Both digests
  // must describe the same SQL settings. Never install candidate values on a session or a reader.
  def clockSettings(
      spark: SparkSession,
      clockPlan: LogicalPlan,
      scopePlan: LogicalPlan,
      legacy: Boolean,
      semantic: Boolean = false
  ): Iterator[(String, String, Boolean, (Boolean, Boolean))] = {
    val conf    = spark.sessionState.conf
    val ignored = ignoredBy(spark, Seq(clockPlan, scopePlan))
    val raw =
      if (semantic)
        SqlSettingsDigestInput.semantic(spark, ignored) ++
          SqlSettingsDigestInput.readVersion(spark, Seq(clockPlan, scopePlan))
      else if (legacy) SqlSettingsDigestInput(spark, ignored)
      else SqlSettingsDigestInput.effective(spark, ignored)
    val version =
      if (semantic) s"${SparkRelease(spark.version)}:semantic:effective"
      else if (legacy) spark.version
      else s"${spark.version}:effective"
    val flags                       = if (legacy) readFlags else Vector("false", "true")
    val corrupt                     = "spark.sql.files.ignoreCorruptFiles"
    val missing                     = "spark.sql.files.ignoreMissingFiles"
    val lenient                     = conf.ignoreCorruptFiles || conf.ignoreMissingFiles
    def reads(c: String, m: String) = raw.updated(corrupt, c).updated(missing, m)

    val live = reads(conf.ignoreCorruptFiles.toString, conf.ignoreMissingFiles.toString)
    val prior =
      if (lenient) Iterator.empty
      else
        for {
          c <- flags.iterator
          m <- flags.iterator
          input = reads(c, m)
          if input != live && input != raw
        } yield input -> (c.toBoolean || m.toBoolean)
    val ignoreClockStyle = !usesBinary(clockPlan)
    val ignoreScopeStyle = if (clockPlan eq scopePlan) ignoreClockStyle else !usesBinary(scopePlan)
    val current          = (Iterator.single(live) ++ Iterator.single(raw).filterNot(_ == live)).map(_ -> lenient)
    (current ++ prior)
      .flatMap { case (input, wasLenient) =>
        (if (semantic) List(input) else SqlSettingsDigestInput.registrations(spark, input)).iterator
          .map(_ -> wasLenient)
      }
      .map { case (input, wasLenient) =>
        def digest(ignoreStyle: Boolean) =
          settingsDigest(version, input, ignoreStyle, ignorePartitionSizing = false)
        val clock = digest(ignoreClockStyle)
        val flags = (
          input.get(corrupt).fold(conf.ignoreCorruptFiles)(_.equalsIgnoreCase("true")),
          input.get(missing).fold(conf.ignoreMissingFiles)(_.equalsIgnoreCase("true"))
        )
        (clock, if (ignoreScopeStyle == ignoreClockStyle) clock else digest(ignoreScopeStyle), wasLenient, flags)
      }
  }

  // The Spark SQL CLI lazily sets this display knob, but CSV/XML expressions can use it to produce rows.
  def usesBinary(plan: LogicalPlan): Boolean = {
    def containsBinary(dataType: DataType): Boolean = dataType match {
      case BinaryType              => true
      case ArrayType(element, _)   => containsBinary(element)
      case MapType(key, value, _)  => containsBinary(key) || containsBinary(value)
      case struct: StructType      => struct.fields.exists(field => containsBinary(field.dataType))
      case udt: UserDefinedType[_] => containsBinary(udt.sqlType)
      case _                       => false
    }
    // Hashes consume the UTF-8 bytes of a string. Only strip that input
    // conversion and keep checking the expression that produced the string.
    def hashInput(input: Expression): Expression = input match {
      case cast: Cast if cast.dataType == BinaryType && cast.child.dataType == StringType => cast.child
      case other                                                                          => other
    }
    // Spark projects ENCODE(text, charset) into temporary columns below a
    // window. Comparing those bytes never formats them for display. Only
    // exempt their pass-through attributes and direct ORDER BY references.
    // Spark can stack several window specs on a shared input Project.
    // Follow only intervening windows. Their expressions (including any
    // use of the encoded value as a payload) are still checked below.
    @scala.annotation.tailrec
    def windowInput(node: LogicalPlan): LogicalPlan = node match {
      case w: Window => windowInput(w.child)
      case _         => node
    }
    lazy val encodedOrder = plan
      .collectWithSubqueries { case w: Window =>
        val keys = w.orderSpec.collect { case SortOrder(a: Attribute, _, _, _) => a.exprId }.toSet
        windowInput(w.child).expressions.collect {
          case a: Alias if a.child.isInstanceOf[Encode] && keys(a.exprId) => a.exprId
        }
      }
      .flatten
      .toSet
    def encoded(a: Attribute): Boolean = a.dataType == BinaryType && encodedOrder(a.exprId)
    def binaryExpression(expr: Expression): Boolean = expr match {
      case SortOrder(a: Attribute, _, _, same) if encoded(a) => same.exists(binaryExpression)
      case hash: Md5                                         => binaryExpression(hashInput(hash.child))
      case hash: Sha2 => binaryExpression(hashInput(hash.left)) || binaryExpression(hash.right)
      case _: WindowSpecDefinition | _: WindowFrame =>
        expr.children.exists(binaryExpression)
      case other =>
        (other.resolved && containsBinary(other.dataType)) || other.children.exists(binaryExpression)
    }
    def binaryUse(e: Expression): Boolean = e match {
      case a: Attribute if encoded(a) => false
      case a: Alias if a.child.isInstanceOf[Encode] && encodedOrder(a.exprId) =>
        a.child.children.exists(binaryExpression)
      case _ => binaryExpression(e)
    }
    plan.output.exists(a => containsBinary(a.dataType)) || plan.collectWithSubqueries {
      case node
          if node.output.exists(attr => containsBinary(attr.dataType) && !encoded(attr)) ||
            node.expressions.exists(binaryUse) =>
        node
    }.nonEmpty
  }

  /** A user-defined function, or a value Spark reads from the session rather than from a source: its
    * current catalog, namespace or user, or a session variable (`VariableReference`, Spark 4 only).
    */
  def changesWithoutCommit(expression: Expression): Boolean = expression match {
    case _: UserDefinedExpression | _: CurrentCatalog | _: CurrentDatabase | _: CurrentUser => true
    case other => other.getClass.getSimpleName == "VariableReference"
  }

  private def literalLeaf(leaf: LeafNode): Boolean = leaf match {
    case _: LocalRelation | _: OneRowRelation | _: CTERelationRef => true
    case _                                                        => false
  }

  private def hasVaryingInputs(plan: LogicalPlan): Boolean =
    MvDeterminism.varyingExpressions(plan).nonEmpty || plan.collectWithSubqueries {
      case node @ (_: View | _: Sample)                                           => node
      case node if node.expressions.exists(_.find(changesWithoutCommit).nonEmpty) => node
    }.nonEmpty

  def isConstant(plan: LogicalPlan): Boolean =
    plan.collectWithSubqueries { case leaf: LeafNode => leaf }.forall(literalLeaf) && !hasVaryingInputs(plan)

  private def normalize(path: String): String = new Path(path).toUri.normalize().toString.stripSuffix("/")

  private def deltaScan(leaf: LogicalPlan): Option[TahoeFileIndex] = leaf match {
    case relation: LogicalRelation =>
      relation.relation match {
        case fs: HadoopFsRelation =>
          fs.location match {
            case index: TahoeFileIndex => Some(index)
            case _                     => None
          }
        case _ => None
      }
    case _ => None
  }

  /** Every Delta table the `analyzed` query reads, at the version it reads, with the session's
    * settings digest, or None when the query reads anything else or its rows can change without a
    * source commit. Taken before the recompute reads its sources, so a concurrent commit leaves the
    * snapshot behind the rows rather than ahead.
    */
  def capture(spark: SparkSession, sourceNames: Seq[String], analyzed: => LogicalPlan): Option[Snapshot] =
    try {
      val plan   = analyzed
      val leaves = plan.collectWithSubqueries { case leaf: LeafNode => leaf }
      val opaque = leaves.exists(leaf => !literalLeaf(leaf) && deltaScan(leaf).isEmpty)
      if (opaque || hasVaryingInputs(plan)) None
      else {
        val tracked = sourceNames.distinct.map { name =>
          val log = DeltaTableVersion
            .deltaLogOption(spark, name)
            .getOrElse(throw new IllegalStateException(s"$name is not a Delta table"))
          normalize(log.dataPath.toString) -> name
        }.toMap
        val scans = leaves.flatMap(deltaScan).groupBy(index => normalize(index.deltaLog.dataPath.toString))
        if (!tracked.keySet.subsetOf(scans.keySet)) None
        else {
          val sources = scans.toSeq.sortBy(_._1).map { case (path, indexes) =>
            val snapshot = StatementSnapshots.latest(indexes.head.deltaLog)
            val versions = indexes.map {
              case pinned: TahoeLogFileIndex => pinned.versionToUse.getOrElse(snapshot.version)
              case _                         => snapshot.version
            }.distinct
            require(snapshot.version >= 0L && versions.size == 1, s"$path has no single snapshot")
            require(indexes.forall(_.metadata.id == snapshot.metadata.id), s"$path changed Delta identity")
            Source(tracked.getOrElse(path, path), path, snapshot.metadata.id, versions.head)
          }
          val digests = settingsCandidates(spark, plans = Seq(plan))
          Some(Snapshot(digests.head, sources, digests.tail))
        }
      }
    } catch { case NonFatal(_) => None }

  def encode(mvVersion: Long, snapshot: Snapshot): String = {
    val root = json.createObjectNode()
    root.put("v", 2)
    root.put("mv_version", mvVersion)
    root.put("settings", snapshot.settings)
    val array = root.putArray("sources")
    snapshot.sources.foreach { source =>
      val node = array.addObject()
      node.put("name", source.name)
      node.put("path", source.path)
      node.put("table_id", source.tableId)
      node.put("version", source.version)
    }
    json.writeValueAsString(root)
  }

  def decode(encoded: String): (Long, Snapshot) = {
    val root    = json.readTree(encoded)
    val sources = root.get("sources")
    require(root.get("v").asInt() == 2 && sources.isArray, "invalid FULL source snapshot")
    val recorded = Snapshot(
      root.get("settings").asText(),
      (0 until sources.size()).map(i => sources.get(i)).map { node =>
        Source(
          node.get("name").asText(),
          node.get("path").asText(),
          node.get("table_id").asText(),
          node.get("version").asLong()
        )
      }
    )
    root.get("mv_version").asLong() -> recorded
  }

  /** True only when the view still holds the rows of its last recompute and `query` would read
    * exactly the Delta tables, identities and versions that recompute read, under the same settings.
    */
  def unchanged(spark: SparkSession, meta: MvMetadata, query: => String): Boolean =
    try {
      meta.properties.get(Key).exists { encoded =>
        val (mvVersion, recorded) = decode(encoded)
        mvVersion == meta.lastVersion && DeltaTableVersion.requireLatest(spark, meta.location) == mvVersion &&
        capture(spark, meta.sourceTables, spark.sql(query).queryExecution.analyzed).exists(_.reproduces(recorded))
      }
    } catch { case NonFatal(_) => false }

  /** True only when the Delta table at `location` holds exactly the rows `query` gives under the session's settings:
    * the same column names in the same order, the same types up to nullability, and the same rows as a multiset.
    * False when `query` fails, as it does when a setting such as ANSI mode makes it raise, or when its rows cannot be
    * compared, as rows with a map cannot.
    */
  def holdsRows(spark: SparkSession, location: String, query: String): Boolean =
    try {
      val held = spark.read.format("delta").load(location)
      val rows = spark.sql(query)
      held.schema.fieldNames.toSeq == rows.schema.fieldNames.toSeq &&
      DataType.equalsIgnoreNullability(held.schema, rows.schema) &&
      WideConstraints.planning(rows)(held.exceptAll(rows).isEmpty && rows.exceptAll(held).isEmpty)
    } catch { case NonFatal(_) => false }
}
