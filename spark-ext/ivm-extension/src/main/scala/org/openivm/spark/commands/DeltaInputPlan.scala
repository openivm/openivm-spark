package org.openivm.spark.commands

import java.util.{Locale, UUID, WeakHashMap}
import java.util.concurrent.TimeUnit

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.node.ObjectNode
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.delta.{DeltaLog, Snapshot}
import org.apache.spark.sql.openivm.SparkSessionAccess
import org.apache.spark.sql.types.StructType
import org.openivm.spark.common._
import org.openivm.spark.common.rocksdb.OpenIvmStateSync
import org.openivm.spark.streaming.StreamingTableManager

import scala.collection.mutable
import scala.jdk.CollectionConverters._
import scala.util.Try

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

  // The facets of an input's physical table that a scope hashes.
  private final case class Identity(tableId: String, read: String, whole: String, protocol: String, partitions: String)

  private object Identity {
    def of(snapshot: Snapshot, read: Option[Set[String]]): Identity =
      Identity(
        snapshot.metadata.id,
        sha256Utf8(SourceColumns.withoutComments(SourceColumns.readOnly(snapshot.metadata.schema, read)).json),
        sha256Utf8(snapshot.metadata.schema.json),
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
      private[commands] val replaced: Map[String, String] = Map.empty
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
  // `identities` keeps the physical identity recorded there.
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
      identities: Map[String, Identity] = Map.empty
  ): Scope = {
    val binding = OpenIvmStateSync.publicationBinding(spark)
    val node    = json.createObjectNode()
    node.put("v", 1)
    node.put("requires_scope", true)
    node.put("kind", kind)
    node.put("target", target)
    node.put("owner", owner)
    node.put("definition_sha256", sha256Utf8(definition))
    node.put("state_root", binding.localRoot)
    node.put("state_sync_uri", binding.destination.filter(_ => !binding.guarded).orNull)
    node.put("guarded_state_sync_uri", binding.destination.filter(_ => binding.guarded).orNull)
    node.put("checkpoint_root", checkpoint.orNull)
    node.put("catalog_backend", FeatureGate.catalogBackend(spark))
    val state = RetainedDeltaRows.statePath(spark, owner)
    if (kind == "mv") node.put("catalog_state_path", state) else node.putNull("catalog_state_path")
    val sources = node.putArray("sources")
    val entries = inputs.toVector.sortBy(s => (s.name, s.role, s.path)).map { input =>
      val entry    = sources.addObject()
      val snapshot = StatementSnapshots.latest(DeltaLog.forTable(spark, new Path(input.path)))
      require(
        snapshot.metadata.id == input.tableId && input.version >= 0 && snapshot.version >= input.version,
        s"Delta input ${input.name} changed physical identity"
      )
      def hashed(schema: StructType) =
        if (whole) schema else SourceColumns.withoutComments(SourceColumns.readOnly(schema, input.read))
      val identity = identities.getOrElse(input.name, Identity.of(snapshot, input.read))
      entry.put("name", input.name)
      entry.put("role", input.role)
      entry.put("path", input.path)
      entry.put("table_id", identity.tableId)
      entry.put("schema_sha256", sha256Utf8(hashed(input.schema).json))
      entry.put("physical_schema_sha256", if (whole) identity.whole else identity.read)
      entry.put("protocol_sha256", identity.protocol)
      entry.put("partitions_sha256", identity.partitions)
      entry.put("change_feed_mode", input.policy.mode)
      // Native skip is pinned for this dispatch, but not part of the checkpoint's semantic identity.
      entry.put("skip_change_commits", input.policy.skip && !input.operationalSkip)
      entry.put("managed", input.managed)
      val filter = input.retained.flatMap(_.filterSql)
      entry.put("static_filter_sql", filter.orNull)
      entry.put("static_filter_sha256", filter.map(sha256Utf8).orNull)
      entry.put("state_path", input.retained.map(_ => state).orNull)
      val columns = entry.putArray("retained_columns")
      input.retained.foreach(_.columns.foreach(columns.add(_)))
      entry -> input
    }
    val digest = sha256Utf8(json.writeValueAsString(node))
    node.put("scope_sha256", digest)
    // A floor freezes when its input is captured, so it stays out of the digest that identifies the view.
    entries.foreach { case (entry, input) =>
      entry.put("table_id", input.pin.tableId)
      entry.put("skip_change_commits", input.pin.policy.skip)
      entry.put("version", input.pin.version)
      DeltaInputs.floorReport(input.retained).foreach(entry.set[ObjectNode]("retained_floor", _))
    }
    new Scope(node, entries.map(_._2.pin), targetId, reads, digest, binding, Identity.encode(identities))
  }

  private[spark] def streaming(
      spark: SparkSession,
      target: String,
      checkpoint: String,
      definition: String,
      inputs: Seq[Source],
      targetId: Option[String],
      whole: Boolean = true
  ): Scope = scope(
    spark,
    "streaming_table",
    target,
    RetainedDeltaRows.streamOwner(target),
    Some(checkpoint),
    targetId,
    definition,
    inputs,
    whole = whole
  )

  private[commands] def batch(
      spark: SparkSession,
      name: TableIdentifier,
      sql: String,
      query: LogicalPlan,
      cut: CdfCreateSnapshots.Captured,
      rules: Map[String, DeltaInputs.Rule],
      registered: Option[Map[String, String]] = None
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
    val settings  = ClockedCdf.settings(spark, sql, clockPlan, query, registered)
    registered.foreach(settings.previous)
    val targetId = MvCatalog
      .lookupReadOnly(spark, name)
      .flatMap(_.properties.get(MvMetadata.TargetDeltaTableIdKey))
      .orElse(registered.flatMap(_.get(MvMetadata.TargetDeltaTableIdKey)))
    val kept = registered.flatMap(_.get(ReplacedProperty)).fold(Map.empty[String, Identity])(Identity.decode)
    def scoped(whole: Boolean, identities: Map[String, Identity] = kept): Scope = scope(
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
      identities
    )
    val current = scoped(whole = false)
    // The digest is the view's identity, so one recorded over whole input schemas stays valid while they do.
    registered
      .flatMap(properties => Try(DeltaInputs.definition(properties)).toOption.map(properties -> _))
      .filter(_._2 != current.digest)
      .flatMap { case (properties, recorded) =>
        Some(scoped(whole = true)).filter(_.digest == recorded).orElse {
          // So does one recorded before a whole-table replacement gave an input another physical identity.
          val replaced = kept ++ subscribed(spark, properties, inputs).filter { case (input, _) =>
            !kept.contains(input)
          }
          if (replaced.size == kept.size) None
          else Seq(false, true).iterator.map(scoped(_, replaced)).find(_.digest == recorded)
        }
      }
      .getOrElse(current)
  }

  // Each input's physical identity at the version the view last recorded for it, where that differs from its current
  // one. Only the input's history can prove what changed it since.
  private def subscribed(
      spark: SparkSession,
      properties: Map[String, String],
      inputs: Seq[Source]
  ): Map[String, Identity] = {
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
          val last = log.getSnapshotAt(node.path("version").asLong())
          require(last.metadata.id == node.path("table_id").asText())
          (Identity.of(last, input.read), Identity.of(log.update(), input.read))
        }.toOption.collect { case (identity, now) if identity != now => input.name -> identity }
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
    MvCatalog.lookupReadOnly(spark, name) match {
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

  private def inspect(spark: SparkSession, command: LogicalPlan): Option[Scope] = command match {
    case c: CreateMaterializedViewCommand =>
      LakehouseRoots.bind(spark, c.name, "Materialized view")
      val options =
        if (c.sourceOptions.isEmpty) {
          if (c.inputDefaults) DeltaInputs.implicitDeclarations(spark, c) else Nil
        } else if (
          DeltaInputs.pinsKeepUsualPath(spark, c.originalQueryText, c.refreshPolicy, c.sourceOptions, c.properties)
        ) Nil
        else c.sourceOptions
      Option(options).filter(_.nonEmpty).map { declared =>
        val sql   = PublicOutputNames.plan(spark, c.originalQueryText).fold(c.originalQueryText)(_.physicalSql)
        val query = spark.sql(sql).queryExecution.analyzed
        val (sources, schemas, _, _) = MvCommandHelper.collectSourceSchemas(query)
        val recorded =
          DeltaInputs.kept(spark, c).fold(Map.empty[String, DeltaSourcePolicy])(DeltaInputs.recordedPolicies)
        val rules = DeltaInputs.resolve(spark, query, declared, sources, Some(c.name), recorded)
        val cut   = CdfCreateSnapshots.capture(spark, sources, schemas, Nil, query)
        createScope(spark, c.name)(batch(spark, c.name, sql, query, cut, rules, _))
      }
    case c: RefreshMaterializedViewCommand =>
      LakehouseRoots.bind(spark, c.name, "Materialized view")
      MvCatalog.lookupReadOnly(spark, c.name).filter(_.properties.contains(DeltaSourcePolicy.Property)).map { meta =>
        val query                    = spark.sql(meta.querySql).queryExecution.analyzed
        val (sources, schemas, _, _) = MvCommandHelper.collectSourceSchemas(query)
        val cut                      = CdfCreateSnapshots.capture(spark, sources, schemas, Nil, query)
        DeltaInputs.currentScope(spark, meta, query, cut)
      }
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
  private final case class Publication(version: Long, cut: String, outcome: String, reason: Option[String])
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
    // Catalyst captures cast and arithmetic modes from the thread's SQLConf during parsing.
    val inspected = SparkSessionAccess.withActiveSession(spark) {
      inspect(spark, spark.sessionState.sqlParser.parsePlan(sql))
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

  private[spark] def required(spark: SparkSession): Boolean =
    spark.sparkContext.getConf.getBoolean(RequireScope, false) || spark.conf.getOption(RequireScope).exists(_.toBoolean)

  private[commands] def requireApproval(spark: SparkSession, expected: Option[String]): Unit =
    if (required(spark))
      require(expected.nonEmpty, "Missing Delta input scope approval")

  private[spark] def bindTarget(handle: Option[String], target: String): Unit = sessions.synchronized {
    handle.foreach { id =>
      val ticket = running(id)
      require(ticket.targetId.forall(_ == target), "Delta input target was substituted")
      ticket.targetId = Some(target)
    }
  }

  private[commands] def remember(
      handle: Option[String],
      meta: MvMetadata,
      outcome: String,
      reason: Option[String]
  ): Unit =
    sessions.synchronized {
      handle.foreach(id =>
        running(id).publication =
          Some(Publication(meta.lastVersion, sha256Utf8(meta.properties(DeltaSourcePolicy.Property)), outcome, reason))
      )
    }

  // The adapter may retry after Delta and the cursor committed but synchronous state publication failed.
  // Re-publish that exact cut, rather than treating the retry as a new refresh of a later source version.
  private[commands] def publication(handle: Option[String], meta: MvMetadata): Option[(String, Option[String])] =
    sessions.synchronized {
      handle.flatMap(id => running(id).publication).map { published =>
        require(
          published.version == meta.lastVersion && published.cut == sha256Utf8(
            meta.properties(DeltaSourcePolicy.Property)
          ),
          "Delta input publication changed before retry"
        )
        published.outcome -> published.reason
      }
    }

  private[spark] def validate(spark: SparkSession, expected: Option[String], actual: Option[Scope]): Unit = {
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
