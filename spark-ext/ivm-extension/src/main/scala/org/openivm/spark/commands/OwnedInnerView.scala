package org.openivm.spark.commands

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import com.fasterxml.jackson.databind.node.ObjectNode
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{
  ChangeWatermark,
  DeltaSourcePolicy,
  DeltaTableVersion,
  MvCatalog,
  MvMetadata,
  RefreshPolicy,
  RewriteLineage,
  StatementSnapshots
}

import java.util.{Base64, UUID}

private[commands] object OwnedInnerView {
  val Property      = "_ivm_owned_inner_v1"
  val OwnerProperty = "_ivm_owned_inner_owner_v1"
  // The Delta table of an owned view names the generation of its child, and nothing that users would read there.
  val GenerationProperty = "_ivm_owned_inner_generation_v1"
  val FeatureLevel       = 2
  val EnabledKey         = "spark.openivm.ownedInner.enabled"
  private val json       = new ObjectMapper()

  def enabled(spark: SparkSession): Boolean = spark.conf.get(EnabledKey, "false").toBoolean

  final case class Owner(name: TableIdentifier, generation: String) {
    require(generation.nonEmpty, "Owned inner generation is empty")
    // Encoded, as the SQL that writes a table's properties does not escape what a name can contain.
    def properties: Map[String, String] =
      Map(OwnerProperty -> Base64.getUrlEncoder.encodeToString(json.writeValueAsBytes(ownerNode(this))))
  }

  final case class Binding(
      owner: Owner,
      child: TableIdentifier,
      childTableId: String,
      childLocation: String,
      childQueryHash: String,
      originalSql: String,
      rewrittenSql: String
  ) {
    require(
      Seq(childTableId, childLocation, childQueryHash, originalSql, rewrittenSql).forall(_.nonEmpty),
      "Owned inner binding is incomplete"
    )

    def tableProperties: Map[String, String] = Map(GenerationProperty -> owner.generation)

    def properties: Map[String, String] = {
      val node = json.createObjectNode()
      node.set[JsonNode]("owner", ownerNode(owner))
      putIdentifier(node.putObject("child"), child)
      node.put("childTableId", childTableId)
      node.put("childLocation", childLocation)
      node.put("childQueryHash", childQueryHash)
      node.put("originalSql", originalSql)
      node.put("rewrittenSql", rewrittenSql)
      Map(Property -> json.writeValueAsString(node))
    }
  }

  /** Whether the SQL of `meta` subscribes to Delta inputs. An owned view does so only inside, and retains nothing. */
  def subscribes(meta: MvMetadata): Boolean =
    meta.properties.contains(DeltaSourcePolicy.Property) && binding(meta).isEmpty

  def owner(meta: MvMetadata): Option[Owner] = owner(meta.properties)

  def owner(properties: Map[String, String]): Option[Owner] =
    properties.get(OwnerProperty).map(value => readOwner(json.readTree(Base64.getUrlDecoder.decode(value))))

  def binding(meta: MvMetadata): Option[Binding] =
    meta.properties.get(Property).map { value =>
      val node = json.readTree(value)
      require(node != null && node.isObject, "Invalid owned inner binding")
      Binding(
        readOwner(node.path("owner")),
        identifier(node.path("child")),
        text(node, "childTableId"),
        text(node, "childLocation"),
        text(node, "childQueryHash"),
        text(node, "originalSql"),
        text(node, "rewrittenSql")
      )
    }

  def requireChild(spark: SparkSession, parent: MvMetadata, recorded: Binding): MvMetadata = {
    require(
      MvCatalog.qualifiedName(spark, parent.name) == recorded.owner.name,
      "Owned inner parent identity changed"
    )
    val child = MvCatalog.lookup(spark, recorded.child).getOrElse {
      throw new IllegalStateException("Owned inner child metadata is missing")
    }
    require(
      owner(child).contains(recorded.owner) &&
        child.properties.get(MvMetadata.TargetDeltaTableIdKey).contains(recorded.childTableId) &&
        RewriteLineage.sha256Utf8(child.querySql) == recorded.childQueryHash &&
        MvCommandHelper.normalizeDeltaPath(new Path(child.location)) ==
        MvCommandHelper.normalizeDeltaPath(new Path(recorded.childLocation)),
      "Owned inner child binding changed"
    )
    val log = DeltaTableVersion.deltaLogOption(spark, MvCommandHelper.sqlIdent(recorded.child)).getOrElse {
      throw new IllegalStateException("Owned inner child no longer resolves to Delta")
    }
    require(
      MvCommandHelper.normalizeDeltaPath(log.dataPath) ==
        MvCommandHelper.normalizeDeltaPath(new Path(recorded.childLocation)) &&
        log.update().metadata.id == recorded.childTableId,
      "Owned inner child physical identity changed"
    )
    child
  }

  def prepareCreate(
      spark: SparkSession,
      command: CreateMaterializedViewCommand,
      plan: OwnedInnerPlan,
      cut: CdfCreateSnapshots.Captured
  ): Option[CreateMaterializedViewCommand] = {
    require(
      command.refreshPolicy == RefreshPolicy.IncrementalStrict &&
        command.sourceOptions.forall(input => input.defaulted && !input.policy.skip) &&
        command.ownedOwner.isEmpty && command.ownedBinding.isEmpty,
      "Owned inner creation requires an unsplit exact STRICT definition"
    )
    val owner = Owner(MvCatalog.qualifiedName(spark, command.name), UUID.randomUUID().toString)
    val child = OwnedInnerLifecycle.childName(owner.name, owner.generation)
    if (!plan.admitsOuter(spark, child)) return None
    cut.verify(spark)
    val stored = OwnedInnerLifecycle.internally {
      plan.createChild(spark, child, cut, Some(owner), command.properties)
    }
    val rewritten = plan.outerSql(child)
    val rows      = spark.read.format("delta").option("versionAsOf", stored.lastVersion).load(stored.location)
    require(
      spark.sql(rewritten).schema == plan.bind(spark, rows).schema,
      "Owned inner rewrite changed the public output schema"
    )
    val recorded = Binding(
      owner,
      child,
      stored.properties(MvMetadata.TargetDeltaTableIdKey),
      stored.location,
      RewriteLineage.sha256Utf8(stored.querySql),
      command.authoredQueryText.getOrElse(command.originalQueryText),
      rewritten
    )
    Some(
      command.copy(
        query = spark.sessionState.sqlParser.parsePlan(rewritten),
        originalQueryText = rewritten,
        authoredQueryText = Some(recorded.originalSql),
        ifNotExists = false,
        sourceOptions = Nil,
        inputDefaults = false,
        ownedInputCut = Some(outerCut(spark, stored, rewritten, cut)),
        ownedBinding = Some(recorded)
      )
    )
  }

  def prepareRefresh(
      spark: SparkSession,
      command: RefreshMaterializedViewCommand,
      parent: MvMetadata,
      recorded: Binding
  ): CdfCreateSnapshots.Captured = {
    requireRefresh(command, parent)
    val child = requireChild(spark, parent, recorded)
    def freeze(): CdfCreateSnapshots.Captured = StatementSnapshots.scanningLatest {
      val analyzed               = spark.sql(recorded.originalSql).queryExecution.analyzed
      val (names, schemas, _, _) = MvCommandHelper.collectSourceSchemas(analyzed)
      DeltaInputRefresh.aligned(CdfCreateSnapshots.capture(spark, names, schemas, Nil, analyzed))
    }
    def behind(cut: CdfCreateSnapshots.Captured): Boolean = {
      val ids = DeltaInputRefresh.tableIds(child.properties(DeltaSourcePolicy.Property))
      cut.sources.exists(source =>
        ids.get(source.name).contains(source.tableId) &&
          child.changeWatermarks.get(source.name).exists {
            case ChangeWatermark.DeltaVersion(version) => version > source.version
            case _                                     => false
          }
      )
    }
    val first = freeze()
    val raw   = if (behind(first)) freeze() else first
    require(!behind(raw), "Owned inner child is ahead of the current source cut")
    val childCut = raw.snapshotsFor(child.sourceTables.toSet)
    OwnedInnerLifecycle.internally {
      RefreshMaterializedViewCommand(child.name, ownedInputCut = Some(childCut)).run(spark)
    }
    val completed = requireChild(spark, parent, recorded)
    require(
      completed.changeWatermarks == childCut.versions.map { case (name, version) =>
        name -> ChangeWatermark.DeltaVersion(version)
      } &&
        DeltaInputRefresh.tableIds(completed.properties(DeltaSourcePolicy.Property)) ==
        childCut.sources.map(source => source.name -> source.tableId).toMap,
      "Owned inner child did not publish the frozen input cut"
    )
    OwnedPairFaults.afterChildCommit()
    outerCut(spark, completed, parent.querySql, raw)
  }

  def requireRefresh(command: RefreshMaterializedViewCommand, parent: MvMetadata): Unit =
    require(
      parent.refreshPolicy == RefreshPolicy.IncrementalStrict && !command.full && !command.resumeInputs &&
        !command.explicitResume && command.policyChange.isEmpty && command.sourceVersionAdvance.isEmpty &&
        command.reconciled.isEmpty,
      "Owned inner views require an ordinary STRICT refresh"
    )

  private def outerCut(
      spark: SparkSession,
      child: MvMetadata,
      query: String,
      raw: CdfCreateSnapshots.Captured
  ): CdfCreateSnapshots.Captured = {
    val analyzed                 = spark.sql(query).queryExecution.analyzed
    val (sources, schemas, _, _) = MvCommandHelper.collectSourceSchemas(analyzed)
    val name                     = MvCommandHelper.metaName(child.name)
    require(sources.contains(name), "Owned outer query lost its child input")
    val source = CdfCreateSnapshots.Source(
      name,
      child.location,
      child.properties(MvMetadata.TargetDeltaTableIdKey),
      child.lastVersion,
      schemas(name),
      tracked = true
    )
    val cut = raw.withSnapshot(source).snapshotsFor(sources.toSet)
    cut.verify(spark)
    cut
  }

  private def ownerNode(owner: Owner): ObjectNode = {
    val node = json.createObjectNode()
    putIdentifier(node.putObject("name"), owner.name)
    node.put("generation", owner.generation)
    node
  }

  private def readOwner(node: JsonNode): Owner = {
    require(node != null && node.isObject, "Invalid owned inner owner")
    Owner(identifier(node.path("name")), text(node, "generation"))
  }

  private def putIdentifier(node: ObjectNode, name: TableIdentifier): Unit = {
    node.put("table", name.table)
    name.database.foreach(node.put("database", _))
    name.catalog.foreach(node.put("catalog", _))
  }

  private def identifier(node: JsonNode): TableIdentifier = {
    require(node != null && node.isObject, "Invalid owned inner identifier")
    def optional(key: String): Option[String] =
      if (node.has(key)) Some(text(node, key)) else None
    TableIdentifier(text(node, "table"), optional("database"), optional("catalog"))
  }

  private def text(node: JsonNode, key: String): String = {
    val value = node.path(key)
    require(value.isTextual && value.asText().nonEmpty, s"Invalid owned inner $key")
    value.asText()
  }
}
