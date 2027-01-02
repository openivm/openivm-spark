package org.openivm.spark.commands

import java.nio.file.Paths
import java.util.{Locale, UUID, WeakHashMap}
import java.util.concurrent.TimeUnit

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.node.ObjectNode
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.delta.{DeltaLog, Snapshot}
import org.apache.spark.sql.delta.files.TahoeFileIndex
import org.apache.spark.sql.execution.datasources.{HadoopFsRelation, LogicalRelation}
import org.apache.spark.sql.openivm.SparkSessionAccess
import org.apache.spark.sql.types.StructType
import org.openivm.spark.common._
import org.openivm.spark.common.rocksdb.OpenIvmStateSync
import org.openivm.spark.compiler.SparkTimeTravelSql
import org.openivm.spark.streaming.StreamingTableManager

import scala.collection.mutable
import scala.jdk.CollectionConverters._
import scala.util.Try

/** A statement under `spark.openivm.retention.requireScope` that reads a Delta input without an approved scope, or reads
  * one in a way no scope describes.
  */
final class DeltaInputScopeRequiredException(message: String) extends IllegalArgumentException(message)

/** Read-only inspection and statement admission for clients that cannot change the submitted SQL.
  * Only fingerprints and physical cuts, never rows or predicates, survive the inspection call.
  */
object DeltaInputPlan {
  import RewriteLineage.sha256Utf8

  val RequireScope = "spark.openivm.retention.requireScope"
  private val json = new ObjectMapper()

  /** Per input, the physical identity a view's scope keeps hashing once whole-table replacements gave the input
    * another table ID, physical schema, protocol or partitioning: the one it had when the view subscribed. A refresh
    * records it when it proves the first replacement; each refresh proves the replacements in its own interval.
    */
  private[commands] val ReplacedProperty = "_ivm_delta_input_replaced_v1"

  /** Beside a digest an earlier build bound to where its driver kept state, the digest the same subscription has
    * wherever state lives. A refresh records it once a driver reproduced the earlier digest, after which a driver with
    * any `spark.openivm.statePath` or state-sync destination keeps the view (#484, #511).
    */
  private[spark] val PortableProperty = "_ivm_delta_input_portable_v1"
  private val LocalRootProperty       = "_ivm_delta_input_local_root_v1"

  // The facets of an input's physical table that a scope hashes.
  private final case class Identity(tableId: String, read: String, whole: String, protocol: String, partitions: String)

  private def schemaHash(schema: StructType, whole: Boolean, legacy: Boolean): String =
    sha256Utf8(
      (if (!legacy) SourceColumns.withIdentityOnly(schema)
       else if (whole) schema
       else SourceColumns.withoutComments(schema)).json
    )

  private object Identity {
    def of(snapshot: Snapshot, read: Option[Set[String]], legacy: Boolean): Identity =
      Identity(
        snapshot.metadata.id,
        schemaHash(SourceColumns.readOnly(snapshot.metadata.schema, read), whole = false, legacy = legacy),
        schemaHash(snapshot.metadata.schema, whole = true, legacy = legacy),
        sha256Utf8(snapshot.protocol.json),
        sha256Utf8(json.writeValueAsString(snapshot.metadata.partitionColumns.toArray))
      )

    def decode(encoded: String): Map[String, Identity] = {
      val root = json.readTree(encoded)
      root
        .fieldNames()
        .asScala
        .map { name =>
          val node              = root.get(name)
          def text(key: String) = node.get(key).asText()
          name -> Identity(text("table_id"), text("read"), text("whole"), text("protocol"), text("partitions"))
        }
        .toMap
    }

    def encode(identities: Map[String, Identity]): Map[String, String] =
      if (identities.isEmpty) Map.empty
      else {
        val node = json.createObjectNode()
        identities.toSeq.sortBy(_._1).foreach { case (name, identity) =>
          node
            .putObject(name)
            .put("table_id", identity.tableId)
            .put("read", identity.read)
            .put("whole", identity.whole)
            .put("protocol", identity.protocol)
            .put("partitions", identity.partitions)
        }
        Map(ReplacedProperty -> json.writeValueAsString(node))
      }
  }

  private[spark] final case class Source(
      name: String,
      path: String,
      tableId: String,
      version: Long,
      role: String,
      policy: DeltaSourcePolicy,
      managed: Boolean,
      schema: StructType,
      retained: Option[RetainedProjection],
      operationalSkip: Boolean = false,
      read: Option[Set[String]] = None
  ) {
    val pin: Pin = Pin(path, tableId, version, policy, managed)
  }

  private[spark] final case class Pin(
      path: String,
      tableId: String,
      version: Long,
      policy: DeltaSourcePolicy,
      managed: Boolean
  ) {
    def verifyAdvance(log: DeltaLog, end: Long): Unit = {
      val changes = DeltaSourceChanges.plan(log, tableId, version, end, policy.mode, skip = false, managed = managed)
      require(
        changes.overwrites.isEmpty && (changes.accepted.isEmpty || changes.insertOnly),
        "Only proved appends or maintenance may follow Delta input approval"
      )
    }
  }

  private[spark] final class Scope private[DeltaInputPlan] (
      private[DeltaInputPlan] val report: ObjectNode,
      private[DeltaInputPlan] val pins: Vector[Pin],
      private[DeltaInputPlan] val targetId: Option[String],
      private[DeltaInputPlan] val reads: Option[(Boolean, Boolean)],
      val digest: String,
      binding: OpenIvmStateSync.PublicationBinding,
      private[commands] val replaced: Map[String, String] = Map.empty,
      // The digest this subscription has wherever state lives, which `digest` is unless an earlier build bound it.
      val portable: String = "",
      private[commands] val normalizedClockAndScope: Option[(String, String)] = None
  ) {
    def verifyRoots(spark: SparkSession): Unit =
      require(OpenIvmStateSync.publicationBinding(spark) == binding, "Delta input state ownership changed")
  }

  private[commands] def mvKey(spark: SparkSession, name: TableIdentifier): String = {
    val full  = MvCatalog.qualifiedName(spark, name)
    val parts = Seq(full.catalog.getOrElse(spark.catalog.currentCatalog()), full.database.get, full.table)
    val key   = parts.map(DistinctPresence.quote).mkString(".")
    if (spark.sessionState.conf.caseSensitiveAnalysis) key else key.toLowerCase(Locale.ROOT)
  }

  // A view's scope, and a streaming table's read scope, hash only the input columns they read, without comments; a view
  // scope recorded before that, and a streaming table's admission scope, hash the whole schemas (`whole`). An input in
  // `identities` keeps the physical identity recorded there. A scope hashes where the driver keeps its local state only
  // relative to the state root, and not its state-sync destination, so a driver keeps a view or a stream wherever its
  // state lives (#484, #511). A digest an earlier build recorded (`recorded`) hashed this driver's absolute state paths
  // and its destination: the scope keeps it while this driver reproduces it, or while its location-free digest is the
  // one recorded beside it (`portable`).
  private def scope(
      spark: SparkSession,
      kind: String,
      target: String,
      owner: String,
      checkpoint: Option[String],
      targetId: Option[String],
      definition: String,
      inputs: Seq[Source],
      reads: Option[(Boolean, Boolean)] = None,
      whole: Boolean = true,
      identities: Map[String, Identity] = Map.empty,
      recorded: Option[String] = None,
      portable: Option[String] = None,
      recordedRoot: Option[String] = None,
      legacyIdentities: Option[Map[String, Identity]] = None,
      normalizedDefinition: Option[(String, String)] = None
  ): Scope = {
    val binding = OpenIvmStateSync.publicationBinding(spark)
    val state   = RetainedDeltaRows.statePath(spark, owner)
    val node    = json.createObjectNode()
    node.put("v", 1)
    node.put("requires_scope", true)
    node.put("kind", kind)
    node.put("target", target)
    node.put("owner", owner)
    node.put("definition_sha256", sha256Utf8(definition))
    node.putNull("state_root")
    node.putNull("state_sync_uri")
    node.putNull("guarded_state_sync_uri")
    node.put("checkpoint_root", checkpoint.orNull)
    node.put("catalog_backend", FeatureGate.catalogBackend(spark))
    node.putNull("catalog_state_path")
    val sources = node.putArray("sources")
    val entries = inputs.toVector.sortBy(s => (s.name, s.role, s.path)).map { input =>
      val entry    = sources.addObject()
      val snapshot = StatementSnapshots.latest(DeltaLog.forTable(spark, new Path(input.path)))
      require(
        snapshot.metadata.id == input.tableId && input.version >= 0 && snapshot.version >= input.version,
        s"Delta input ${input.name} changed physical identity"
      )
      entry.put("name", input.name)
      entry.put("role", input.role)
      entry.put("path", input.path)
      // Reserve the original field order: older digests hash the serialized object.
      Seq("table_id", "schema_sha256", "physical_schema_sha256", "protocol_sha256", "partitions_sha256")
        .foreach(entry.putNull)
      entry.put("change_feed_mode", input.policy.mode)
      // Native skip is pinned for this dispatch, but not part of the checkpoint's semantic identity.
      entry.put("skip_change_commits", input.policy.skip && !input.operationalSkip)
      entry.put("managed", input.managed)
      val filter = input.retained.flatMap(_.filterSql)
      entry.put("static_filter_sql", filter.orNull)
      entry.put("static_filter_sha256", filter.map(sha256Utf8).orNull)
      entry.putNull("state_path")
      val columns = entry.putArray("retained_columns")
      input.retained.foreach(_.columns.foreach(columns.add(_)))
      (entry, input, snapshot)
    }
    def fingerprints(legacy: Boolean): Unit = {
      val kept = if (legacy) legacyIdentities.getOrElse(identities) else identities
      entries.foreach { case (entry, input, snapshot) =>
        val identity = kept.getOrElse(input.name, Identity.of(snapshot, input.read, legacy))
        val schema   = if (whole) input.schema else SourceColumns.readOnly(input.schema, input.read)
        entry.put("table_id", identity.tableId)
        entry.put("schema_sha256", schemaHash(schema, whole, legacy))
        entry.put("physical_schema_sha256", if (whole) identity.whole else identity.read)
        entry.put("protocol_sha256", identity.protocol)
        entry.put("partitions_sha256", identity.partitions)
      }
    }
    // The digest with this driver's state placed as a build hashed it: not at all, with only its destination (#484's
    // views), or with its absolute state root, paths and destination (every earlier scope).
    def placed(root: Option[String], destination: Boolean): String = {
      val path = root match {
        case None                                      => relative(binding.localRoot, state)
        case Some(value) if value == binding.localRoot => state
        case Some(value) => Paths.get(value).resolve(relative(binding.localRoot, state)).toString
      }
      node.put("state_root", root.orNull)
      node.put("state_sync_uri", binding.destination.filter(_ => destination && !binding.guarded).orNull)
      node.put("guarded_state_sync_uri", binding.destination.filter(_ => destination && binding.guarded).orNull)
      if (kind == "mv") node.put("catalog_state_path", path)
      entries.foreach { case (entry, input, _) => entry.put("state_path", input.retained.map(_ => path).orNull) }
      sha256Utf8(json.writeValueAsString(node))
    }
    fingerprints(legacy = earlierSchemaHashForTesting)
    val free = placed(None, destination = false)
    def matches(digest: String, unbound: String): Boolean =
      digest == unbound || portable.contains(unbound) ||
        (Iterator(None, Some(binding.localRoot)) ++ recordedRoot.iterator.map(Some(_)))
          .exists(root => placed(root, destination = true) == digest)
    val digest =
      if (earlierBuildForTesting) placed(Some(binding.localRoot), destination = true)
      // A reversible V3 root keeps the old reader's identity from admission; changing it on export would
      // invalidate dependencies. Current readers also persist the portable equivalent in the same cut.
      else if (
        kind == "mv" && recorded.isEmpty && binding.destination.isDefined &&
        FeatureGate.stateSyncIncrementalEnabled(spark) && !FeatureGate.stateSyncIncrementalOneWay(spark)
      )
        placed(Some(binding.localRoot), destination = true)
      else
        recorded
          .filter { earlier =>
            matches(earlier, free) || {
              fingerprints(legacy = true)
              val legacyFree = placed(None, destination = false)
              val matched    = matches(earlier, legacyFree)
              fingerprints(legacy = earlierSchemaHashForTesting)
              matched
            }
          }
          .getOrElse(free)
    val unbound = if (earlierBuildForTesting) digest else free
    // The physical Delta target and dependents keep the CREATE identity. Re-sign its portable alias
    // against exactly the same inputs, before the report adds versions and display-only paths.
    val normalized = normalizedDefinition.filter(_ => recorded.contains(digest)).map { case (clock, modern) =>
      node.put("definition_sha256", sha256Utf8(modern))
      val updated = placed(None, destination = false)
      node.put("definition_sha256", sha256Utf8(definition))
      clock -> updated
    }
    node.put("scope_sha256", digest)
    // The report names this driver's state paths and destination, which a digest does not hold.
    node.put("state_root", binding.localRoot)
    node.put("state_sync_uri", binding.destination.filter(_ => !binding.guarded).orNull)
    node.put("guarded_state_sync_uri", binding.destination.filter(_ => binding.guarded).orNull)
    if (kind == "mv") node.put("catalog_state_path", state)
    // A floor freezes when its input is captured, so it stays out of the digest that identifies the view.
    entries.foreach { case (entry, input, _) =>
      entry.put("table_id", input.pin.tableId)
      entry.put("skip_change_commits", input.pin.policy.skip)
      entry.put("version", input.pin.version)
      entry.put("state_path", input.retained.map(_ => state).orNull)
      DeltaInputs.floorReport(input.retained).foreach(entry.set[ObjectNode]("retained_floor", _))
    }
    val alias = if (kind == "mv" && digest != unbound) Map(PortableProperty -> unbound) else Map.empty[String, String]
    new Scope(
      node,
      entries.map(_._2.pin),
      targetId,
      reads,
      digest,
      binding,
      Identity.encode(identities) ++ alias,
      unbound,
      normalized
    )
  }

  // Tests stand in for an earlier build with this: every scope then hashes this driver's state paths and destination.
  @volatile private[spark] var earlierBuildForTesting: Boolean      = false
  @volatile private[spark] var earlierSchemaHashForTesting: Boolean = false

  // `path` relative to the state root `root`, or `path` itself outside it.
  private def relative(root: String, path: String): String = {
    val (base, full) = (Paths.get(root), Paths.get(path))
    if (full.startsWith(base) && full != base) base.relativize(full).toString else path
  }

  /** A streaming table's scope. A stream's checkpoint manifest and retained lookups are keyed on its digest, so one an
    * earlier build recorded (`recorded`, with `portable` recorded beside it) stays its digest (#511).
    */
  private[spark] def streaming(
      spark: SparkSession,
      target: String,
      checkpoint: String,
      definition: String,
      inputs: Seq[Source],
      targetId: Option[String],
      whole: Boolean = true,
      recorded: Option[String] = None,
      portable: Option[String] = None
  ): Scope = scope(
    spark,
    "streaming_table",
    target,
    RetainedDeltaRows.streamOwner(target),
    Some(checkpoint),
    targetId,
    definition,
    inputs,
    whole = whole,
    recorded = recorded,
    portable = portable
  )

  private[commands] def batch(
      spark: SparkSession,
      name: TableIdentifier,
      sql: String,
      query: LogicalPlan,
      cut: CdfCreateSnapshots.Captured,
      rules: Map[String, DeltaInputs.Rule],
      registered: Option[Map[String, String]] = None,
      unpublishedCreateId: Option[String] = None
  ): Scope = {
    val views = RefreshEvidence
      .viewDefinitions(query)
      .getOrElse(throw new IllegalArgumentException("Delta inputs require replayable view definitions"))
    // A registered view's scope covers the input columns it recorded it reads (#319).
    val recordedRead =
      registered.flatMap(SourceReadColumns.recorded(_, cut.sources.map(_.name))).map(_.read).getOrElse(Map.empty)
    val inputs = cut.sources.map { s =>
      require(s.tracked, "Untracked Delta input")
      val rule = rules(s.name)
      Source(
        s.name,
        s.dataPath,
        s.tableId,
        s.version,
        "mv",
        rule.policy,
        rule.managed,
        s.schema,
        rule.projection,
        read = recordedRead.get(s.name).orElse(rule.read)
      )
    }
    val clockPlan = if (registered.isEmpty) query else DeltaInputs.expanded(query)
    val settings =
      MvCommandHelper.withPreciseTimestampWrites(spark)(ClockedCdf.settings(_, sql, clockPlan, query, registered))
    registered.foreach(settings.previous)
    // A prepared CREATE may have a per-view directory but no published metadata. Adoption binds its original
    // generation; rebuilding an unpublished reservation is a fresh CREATE with no approved target ID.
    val targetId = unpublishedCreateId match {
      case Some(id) =>
        val bound = registered.map(_(MvMetadata.TargetDeltaTableIdKey))
        require(
          bound.forall(_ == id) && MvCatalog.lookup(spark, name).isEmpty,
          "Bounded CREATE recovery target changed"
        )
        bound
      case None =>
        DeltaInputs
          .lifecycleRegistration(spark, name)
          .flatMap(_.properties.get(MvMetadata.TargetDeltaTableIdKey))
          .orElse(registered.flatMap(_.get(MvMetadata.TargetDeltaTableIdKey)))
    }
    val kept     = registered.flatMap(_.get(ReplacedProperty)).fold(Map.empty[String, Identity])(Identity.decode)
    val recorded = registered.flatMap(properties => Try(DeltaInputs.definition(properties)).toOption)
    def scoped(
        whole: Boolean,
        identities: Map[String, Identity] = kept,
        legacyIdentities: Option[Map[String, Identity]] = None
    ): Scope = scope(
      spark,
      "mv",
      mvKey(spark, name),
      MvCommandHelper.metaName(name),
      None,
      targetId,
      s"${sha256Utf8(sql)}:$views:${settings.scope}",
      inputs,
      Some(fileReads(spark)),
      whole,
      identities,
      recorded,
      registered.flatMap(_.get(PortableProperty)),
      registered.flatMap(_.get(LocalRootProperty)),
      legacyIdentities,
      settings.normalized.map { case (clock, modern) => clock -> s"${sha256Utf8(sql)}:$views:$modern" }
    )
    val current = scoped(whole = false)
    // The digest is the view's identity, so one recorded over whole input schemas stays valid while they do, and so
    // does one recorded before a whole-table replacement gave an input another physical identity.
    if (recorded.forall(_ == current.digest)) current
    else {
      lazy val historical = subscribed(spark, registered.get, inputs.filterNot(input => kept.contains(input.name)))
      lazy val replaced   = kept ++ historical.collect { case (name, (old, now, _, _)) if old != now => name -> old }
      lazy val legacyReplaced = kept ++ historical.collect {
        case (name, (_, _, old, now)) if old != now => name -> old
      }
      (Iterator(true).map(scoped(_)) ++
        Iterator(false, true)
          .filter(_ => replaced.size != kept.size || legacyReplaced.size != kept.size)
          .map(whole => scoped(whole, replaced, Some(legacyReplaced))))
        .find(scope => recorded.contains(scope.digest))
        .getOrElse(current)
    }
  }

  // Each input's physical identity at the version the view last recorded for it, where that differs from its current
  // one. Only the input's history can prove what changed it since.
  private def subscribed(
      spark: SparkSession,
      properties: Map[String, String],
      inputs: Seq[Source]
  ): Map[String, (Identity, Identity, Identity, Identity)] = {
    val recorded = properties
      .get(DeltaSourcePolicy.Property)
      .flatMap(encoded => Try(json.readTree(encoded).get("sources").elements().asScala.toVector).toOption)
      .getOrElse(Vector.empty)
      .map(node => node.path("name").asText() -> node)
      .toMap
    inputs.flatMap { input =>
      recorded.get(input.name).flatMap { node =>
        Try {
          val log  = DeltaLog.forTable(spark, new Path(input.path))
          val last = StatementSnapshots.version(log, node.path("version").asLong())
          require(last.metadata.id == node.path("table_id").asText())
          val head = log.update()
          (
            Identity.of(last, input.read, legacy = false),
            Identity.of(head, input.read, legacy = false),
            Identity.of(last, input.read, legacy = true),
            Identity.of(head, input.read, legacy = true)
          )
        }.toOption.map(input.name -> _)
      }
    }.toMap
  }

  // A registration can accept a saved lenient pair from a strict session, so the scope digest
  // cannot reveal a switch after approval. Bind each live flag; lenient reads can skip a file.
  private def fileReads(spark: SparkSession): (Boolean, Boolean) = {
    val conf = spark.sessionState.conf
    (conf.ignoreMissingFiles, conf.ignoreCorruptFiles)
  }

  // A retry can precede catalog publication. Inspect only a committed CREATE stamp, never
  // reclaim a pending target or infer a different subscription from the current session.
  // Either layout's path can hold another view's target, so a stamp is this CREATE's
  // evidence only when its recorded subscription was signed for this view.
  private def createScope(spark: SparkSession, name: TableIdentifier)(
      scoped: Option[Map[String, String]] => Scope
  ): Scope = {
    import MvCommandHelper._
    DeltaInputs.lifecycleRegistration(spark, name) match {
      case Some(meta) => scoped(Some(meta.properties).filter(_.contains(DeltaSourcePolicy.Property)))
      case None =>
        val recovered = Seq(name, dataTableId(name)).flatMap { id =>
          deltaIdentityAt(spark, mvLocation(spark, id)).collect {
            case (Some(table), props)
                if props.get(CreateRecoveryWatermarksMarker).contains("true") &&
                  props.contains(DeltaSourcePolicy.Property) =>
              props.updated(MvMetadata.TargetDeltaTableIdKey, table)
          }
        }
        val owned = recovered.flatMap { props =>
          Try(scoped(Some(props))).toOption.filter(s => Try(DeltaInputs.definition(props)).toOption.contains(s.digest))
        }
        require(owned.size <= 1, "Ambiguous Delta input CREATE recovery")
        owned.headOption.getOrElse(scoped(None))
    }
  }

  private[commands] def inspect(spark: SparkSession, command: LogicalPlan): Option[Scope] = command match {
    case create: CreateMaterializedViewCommand =>
      LakehouseRoots.bind(spark, create.name, "Materialized view")
      val c = create.withCompletedWindowOrder(spark)
      val options =
        if (c.sourceOptions.isEmpty) {
          if (c.inputDefaults) DeltaInputs.implicitDeclarations(spark, c) else Nil
        } else if (
          DeltaInputs.pinsKeepUsualPath(
            spark,
            c.name,
            c.originalQueryText,
            c.refreshPolicy,
            c.sourceOptions,
            c.properties
          )
        ) Nil
        else c.sourceOptions
      if (options.isEmpty) {
        if (!required(spark)) None
        else
          plainCreate(spark, c, DeltaInputs.lifecycleRegistration(spark, c.name).map(_.properties))
      } else {
        val declared = options
        val sql      = PublicOutputNames.plan(spark, c.originalQueryText).fold(c.originalQueryText)(_.physicalSql)
        val query    = StatementSnapshots.analysis(spark, sql)
        val (sources, schemas, _, _) = MvCommandHelper.collectSourceSchemas(query)
        val kept                     = DeltaInputs.kept(spark, c)
        val recorded                 = kept.fold(Map.empty[String, DeltaSourcePolicy])(DeltaInputs.recordedPolicies)
        val rules = DeltaInputs.resolve(spark, query, declared, sources, Some(c.name), recorded, kept.isEmpty)
        val cut   = CdfCreateSnapshots.capture(spark, sources, schemas, Nil, query)
        Some(createScope(spark, c.name)(batch(spark, c.name, sql, query, cut, rules, _)))
      }
    case c: RefreshMaterializedViewCommand =>
      LakehouseRoots.bind(spark, c.name, "Materialized view")
      // The refresh claims its approval under the name it publishes the view with, which keeps the catalog the
      // statement names, while the catalog row of a view without input options keeps only its db.table (#475).
      val published = MvCatalog.publishedName(spark, c.name)
      MvCatalog.lookupReadOnly(spark, published).flatMap { meta =>
        lazy val query = StatementSnapshots.analysis(spark, meta.querySql)
        if (meta.properties.contains(DeltaSourcePolicy.Property)) {
          val (sources, schemas, _, _) = MvCommandHelper.collectSourceSchemas(query)
          val cut                      = CdfCreateSnapshots.capture(spark, sources, schemas, Nil, query)
          Some(DeltaInputs.currentScope(spark, meta, query, cut))
        } else if (required(spark))
          plain(
            spark,
            meta.name,
            meta.querySql,
            query,
            c.policyChange.getOrElse(meta.refreshPolicy),
            Some(meta.properties),
            Some(published)
          )
        else None
      }
    // A policy switch, a source advance or a REFRESH ... FULL is the refresh it runs, approved for its own SQL.
    case c: AlterMaterializedViewSetRefreshPolicyCommand =>
      inspect(
        spark,
        RefreshMaterializedViewCommand(c.name, policyChange = Some(c.refreshPolicy), statementHash = c.statementHash)
      )
    case c: RefreshMaterializedViewFullCommand =>
      inspect(spark, RefreshMaterializedViewCommand(c.name, statementHash = c.statementHash, full = true))
    case c: AdvanceMaterializedViewSourceVersionsCommand =>
      inspect(
        spark,
        RefreshMaterializedViewCommand(
          c.name,
          Some(SourceVersionAdvanceRequest(c.versionsBySource)),
          statementHash = c.statementHash
        )
      )
    case c: CreateStreamingTableCommand =>
      LakehouseRoots.bind(spark, c.spec.name, "Streaming table")
      StreamingTableManager.inputPlan(spark, c.spec)
    case _ => None
  }

  private final case class Permit(
      target: String,
      targetId: Option[String],
      sql: String,
      digest: String,
      pins: Vector[Pin],
      reads: Option[(Boolean, Boolean)],
      created: Long
  )
  private[commands] final case class Publication(
      version: Long,
      cut: String,
      outcome: String,
      reason: Option[String],
      recovered: Boolean
  )
  private final class Ticket(val id: String, val permit: Permit) {
    var active                           = false
    var completed                        = false
    var touched: Long                    = System.nanoTime()
    var targetId: Option[String]         = permit.targetId
    var publication: Option[Publication] = None
  }
  private final class Session {
    val proposals = mutable.Map.empty[String, Permit]
    val tickets   = mutable.Map.empty[String, Ticket]
  }
  private val sessions = new WeakHashMap[SparkSession, Session]()
  private val running  = mutable.Map.empty[String, Ticket]
  private val expiry   = TimeUnit.MINUTES.toNanos(15)

  private def session(spark: SparkSession): Session = {
    val state = sessions.computeIfAbsent(spark, _ => new Session)
    val now   = System.nanoTime()
    state.proposals.keysIterator
      .filter(k => now - state.proposals(k).created > expiry)
      .toList
      .foreach(state.proposals.remove)
    state.tickets.valuesIterator
      .filter(t => !t.active && now - t.touched > expiry)
      .toList
      .foreach(t => state.tickets.remove(t.id))
    state
  }

  /** Return a pre-write description. Calling this method alone never authorizes execution. */
  def explain(spark: SparkSession, sql: String): String = {
    // Catalyst captures cast and arithmetic modes from the thread's SQLConf during parsing. An inspection writes
    // nothing, so it decides no application's home (#487).
    val inspected = SparkSessionAccess.withActiveSession(spark) {
      LakehouseRoots.command(spark, dryRun = true)(inspect(spark, spark.sessionState.sqlParser.parsePlan(sql)))
    }
    val result = inspected match {
      case None => json.createObjectNode().put("v", 1).put("requires_scope", false)
      case Some(plan) =>
        val statement = sha256Utf8(sql)
        val target    = plan.report.get("target").asText()
        val nonce     = UUID.randomUUID().toString
        val approval  = sha256Utf8(s"$statement:${plan.digest}:$nonce")
        sessions.synchronized {
          val proposed = session(spark).proposals
          require(proposed.size < 1024, "Too many unclaimed Delta input proposals")
          proposed.update(
            approval,
            Permit(target, plan.targetId, statement, plan.digest, plan.pins, plan.reads, System.nanoTime())
          )
        }
        plan.report.put("statement_sha256", statement).put("approval_sha256", approval)
    }
    json.writeValueAsString(result)
  }

  /** Reserve exactly one adapter dispatch, including its failed attempts, on this Spark session. */
  def approve(spark: SparkSession, sql: String, approval: String): String = sessions.synchronized {
    val state = session(spark)
    val permit = state.proposals
      .remove(approval)
      .getOrElse(throw new IllegalStateException("Unknown or expired Delta input proposal"))
    require(permit.sql == sha256Utf8(sql), "Delta input statement bytes changed")
    require(
      !state.tickets.valuesIterator.exists(t => t.permit.target == permit.target || t.permit.sql == permit.sql),
      "Delta input statement or target already reserved"
    )
    val id = UUID.randomUUID().toString
    state.tickets.update(id, new Ticket(id, permit))
    id
  }

  def release(spark: SparkSession, handle: String): Boolean = sessions.synchronized {
    val state = session(spark)
    require(!state.tickets.get(handle).exists(_.active), "Delta input dispatch is still active")
    state.tickets.remove(handle).isDefined
  }

  private[commands] def withApproval[A](spark: SparkSession, sqlHash: String, target: => String)(
      body: Option[String] => A
  ): A = {
    if (validated.get.contains(target)) return body(None)
    val ticket = sessions.synchronized {
      Option(sessions.get(spark)).flatMap { _ =>
        val state    = session(spark)
        lazy val key = target
        state.tickets.valuesIterator.find(t => t.permit.sql == sqlHash || t.permit.target == key).map { t =>
          require(
            !t.active && !t.completed && t.permit.sql == sqlHash && t.permit.target == key,
            "Delta input dispatch is active, completed or was substituted"
          )
          t.active = true
          running.update(t.id, t)
          t
        }
      }
    }
    var success = false
    try {
      val value = body(ticket.map(_.id))
      success = true
      value
    } finally
      ticket.foreach { t =>
        sessions.synchronized {
          t.active = false
          t.completed = success
          t.touched = System.nanoTime()
          running.remove(t.id)
        }
      }
  }

  // The target whose dispatch the running statement validated, for the statements it runs on that target itself. Not
  // inheritable: a thread started meanwhile, a pooled one included, must not keep acting under that validation.
  private val validated = new ThreadLocal[Option[String]] {
    override def initialValue(): Option[String] = None
  }

  /** Runs `body`, statements an approved statement runs on its own `target`, under the approval that statement
    * validated: an unchanged CREATE OR REPLACE switches the view's policy and may recover its refresh, and an IF NOT
    * EXISTS that declares a unique key may recover it.
    */
  private[commands] def within[A](target: String)(body: => A): A = {
    val outer = validated.get
    validated.set(Some(target))
    try body
    finally validated.set(outer)
  }

  // A blank value leaves the setting unset. Any other value but true or false is refused by every statement it governs.
  private def flag(value: String): Boolean = value.trim.toLowerCase(Locale.ROOT) match {
    case "" | "false" => false
    case "true"       => true
    case _            => throw new IllegalArgumentException(s"$RequireScope must be true or false, not '$value'")
  }

  private[spark] def required(spark: SparkSession): Boolean =
    spark.sparkContext.getConf.getOption(RequireScope).exists(flag) || spark.conf.getOption(RequireScope).exists(flag)

  private[commands] def requireApproval(spark: SparkSession, expected: Option[String]): Unit =
    if (expected.isEmpty && required(spark))
      throw new DeltaInputScopeRequiredException(
        s"Missing Delta input scope approval: with $RequireScope=true, a statement that reads a Delta input runs " +
          "only under an approval of the scope DeltaInputPlan.explain reports for its exact SQL."
      )

  // Every scan of a Delta table in `query`, its subqueries included.
  private def deltaScans(query: LogicalPlan): Seq[TahoeFileIndex] =
    query
      .collectWithSubqueries {
        case scan: LogicalRelation if scan.relation.isInstanceOf[HadoopFsRelation] =>
          scan.relation.asInstanceOf[HadoopFsRelation].location
      }
      .collect { case index: TahoeFileIndex => index }

  private[commands] def plainCreate(
      spark: SparkSession,
      command: CreateMaterializedViewCommand,
      registered: Option[Map[String, String]]
  ): Option[Scope] = {
    val body =
      if (command.windowOrder.isEmpty) command.originalQueryText
      else command.withPhysicalOutputNames(spark).originalQueryText
    plain(spark, command.name, body, spark.sql(body).queryExecution.analyzed, command.refreshPolicy, registered)
  }

  /** Under [[RequireScope]], the scope of a view named `name`, defined by `sql` and analyzed as `query`, whose inputs
    * take no relation-local options: every Delta input it reads, as the session reads it, with no change commits
    * skipped (#429). None when it reads no Delta input. A view whose reads no scope describes is refused, naming each
    * input, why and what to do: one kept by write interception or by REFRESH POLICY FULL, one read at a pinned
    * version, through a view whose definition cannot be replayed, or by a path no table name resolves to. Its target
    * is the one `claimed` names, the name a statement claims its approval under, else `name`; its owner is `name`.
    */
  private[commands] def plain(
      spark: SparkSession,
      name: TableIdentifier,
      sql: String,
      query: LogicalPlan,
      policy: RefreshPolicy,
      registered: Option[Map[String, String]],
      claimed: Option[TableIdentifier] = None
  ): Option[Scope] = {
    val scans = deltaScans(query)
    if (scans.isEmpty) return None
    val (sources, schemas, _, _) = MvCommandHelper.collectSourceSchemas(query)
    val named                    = sources.filter(DeltaTableVersion.deltaLogOption(spark, _).isDefined)
    def refuse(inputs: Seq[String], why: String, remedy: String): Nothing =
      throw new DeltaInputScopeRequiredException(
        s"Delta input scope unavailable: with $RequireScope=true every Delta input a view reads needs an approved " +
          s"scope, but ${MvCommandHelper.sqlIdent(name)} reads ${inputs.distinct.mkString(", ")} $why. $remedy, or " +
          s"unset $RequireScope."
      )
    lazy val described = if (named.nonEmpty) named else scans.map(_.deltaLog.dataPath.toString)
    if (policy == RefreshPolicy.Full)
      refuse(
        described,
        "under REFRESH POLICY FULL, which recomputes from snapshots no scope describes",
        "Use an incremental policy"
      )
    if (ChangePropagationFactory.forSession(spark).requiresDmlInterception)
      refuse(
        described,
        "through write interception, whose staged changes no scope describes",
        s"Set ${FeatureGate.ChangeFeedModeKey}=cdf"
      )
    if (SparkTimeTravelSql.hasSnapshotPin(sql)) refuse(described, "at a pinned version", "Read its current version")
    val views = RefreshEvidence
      .viewDefinitions(query)
      .getOrElse(refuse(described, "through a view whose definition cannot be replayed", "Read its tables directly"))
    val cut       = CdfCreateSnapshots.capture(spark, named, schemas, Nil, query)
    val untracked = cut.sources.filterNot(_.tracked)
    if (untracked.nonEmpty)
      refuse(untracked.map(_.dataPath), "by a path no table name resolves to", "Read it by its table name or path")
    lazy val maintained = DeltaSourcePolicy.managedTargets(spark)
    val columns         = Try(SourceReadColumns.of(query)).getOrElse(Map.empty[String, Set[String]])
    val inputs = cut.sources.map { s =>
      val snapshot = StatementSnapshots.latest(DeltaLog.forTable(spark, new Path(s.dataPath)))
      Source(
        s.name,
        s.dataPath,
        s.tableId,
        s.version,
        "mv",
        DeltaSourcePolicy("cdf", skip = false),
        DeltaSourcePolicy.isManaged(snapshot.metadata, s.tableId, maintained),
        s.schema,
        None,
        read = columns.get(s.name)
      )
    }
    val settings = MvCommandHelper.withPreciseTimestampWrites(spark)(ClockedCdf.settings(_, sql, query, query, None))
    val targetId = DeltaInputs
      .lifecycleRegistration(spark, name)
      .flatMap(_.properties.get(MvMetadata.TargetDeltaTableIdKey))
      .orElse(registered.flatMap(_.get(MvMetadata.TargetDeltaTableIdKey)))
    Some(
      scope(
        spark,
        "mv",
        mvKey(spark, claimed.getOrElse(name)),
        MvCommandHelper.metaName(name),
        None,
        targetId,
        s"${sha256Utf8(sql)}:$views:${settings.scope}",
        inputs,
        Some(fileReads(spark)),
        whole = false
      )
    )
  }

  /** Binds the running dispatch to the table its statement wrote: the table it was approved for, or the one that
    * replaces `replaced`, the generation it was approved for (#429).
    */
  private[spark] def bindTarget(handle: Option[String], target: String, replaced: Option[String] = None): Unit =
    sessions.synchronized {
      handle.foreach { id =>
        val ticket = running(id)
        require(
          ticket.targetId.forall(approved => approved == target || replaced.contains(approved)),
          "Delta input target was substituted"
        )
        ticket.targetId = Some(target)
      }
    }

  private[commands] def remember(
      handle: Option[String],
      meta: MvMetadata,
      outcome: String,
      reason: Option[String],
      recovered: Boolean
  ): Unit =
    sessions.synchronized {
      handle.foreach(id =>
        running(id).publication = Some(
          Publication(
            meta.lastVersion,
            sha256Utf8(meta.properties(DeltaSourcePolicy.Property)),
            outcome,
            reason,
            recovered
          )
        )
      )
    }

  // The adapter may retry after Delta and the cursor committed but synchronous state publication failed.
  // Re-publish that exact cut. If it was an intermediate recovered cut, the dispatch still owes its second pass.
  private[commands] def publication(handle: Option[String], meta: MvMetadata): Option[Publication] =
    sessions.synchronized {
      handle.flatMap(id => running(id).publication).map { published =>
        require(
          published.version == meta.lastVersion && published.cut == sha256Utf8(
            meta.properties(DeltaSourcePolicy.Property)
          ),
          "Delta input publication changed before retry"
        )
        published
      }
    }

  /** Drops the publication the running dispatch remembered when its statement goes on to refresh from that state, so
    * that a retry republishes the cut of the refresh that followed rather than stopping at the one it continued from.
    */
  private[commands] def forget(handle: Option[String]): Unit =
    sessions.synchronized(handle.foreach(id => running(id).publication = None))

  private[spark] def validate(spark: SparkSession, expected: Option[String], actual: Option[Scope]): Unit = {
    if (actual.exists(scope => validated.get.contains(scope.report.get("target").asText()))) return
    if (actual.nonEmpty) requireApproval(spark, expected)
    expected.foreach { handle =>
      val ticket = sessions
        .synchronized(running.get(handle))
        .getOrElse(throw new IllegalStateException("Inactive Delta input approval"))
      val permit = ticket.permit
      val plan   = actual.getOrElse(throw new IllegalStateException("Approved Delta input disappeared"))
      require(ticket.targetId == plan.targetId, "Delta input target changed since approval")
      require(permit.reads == plan.reads, "Delta input file-read settings changed since approval")
      require(permit.digest == plan.digest && permit.pins.size == plan.pins.size, "Delta input scope changed")
      permit.pins.zip(plan.pins).foreach { case (from, to) =>
        require(from.copy(version = to.version) == to && from.version <= to.version, "Delta input was substituted")
        if (from.version < to.version) from.verifyAdvance(DeltaLog.forTable(spark, new Path(to.path)), to.version)
      }
      plan.verifyRoots(spark)
    }
  }
}
