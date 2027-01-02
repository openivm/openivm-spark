package org.openivm.spark.commands

import com.fasterxml.jackson.databind.{ObjectMapper, SerializationFeature}
import org.apache.commons.codec.binary.Hex
import org.apache.commons.codec.digest.DigestUtils
import org.apache.hadoop.fs.{FileAlreadyExistsException, Path}
import org.apache.spark.sql.{DataFrame, SaveMode, SparkSession}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.catalog.{CatalogTable, CatalogTableType}
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.delta.{
  DeltaLog,
  DeltaOperations,
  OpenIvmPrecommitTransaction,
  OptimisticTransaction,
  Snapshot
}
import org.apache.spark.sql.delta.actions.{Action, CommitInfo, DomainMetadata, Metadata, Protocol}
import org.openivm.spark.analyzer.DeltaWriteTransactions
import org.openivm.spark.common.{
  DeltaTableVersion,
  FeatureGate,
  LakehouseRoots,
  MvCatalog,
  MvProjectionSource,
  OpenIvmCreateNotAdoptedException,
  OpenIvmCreateProofConflictException,
  RewriteLineage,
  SessionCatalogLookup,
  StreamingDependencyCatalog
}
import org.openivm.spark.common.rocksdb.OpenIvmStateSync
import org.openivm.spark.streaming.{StreamingDependencyWitness, StreamingTableCascadeTarget, StreamingTableMetadata}

import java.io.{OutputStream, OutputStreamWriter}
import java.nio.charset.StandardCharsets.{US_ASCII, UTF_8}
import java.security.DigestOutputStream
import scala.util.Try

/** A failed first publication can leave a named Delta table without its MV catalog row.
  * The client hash and source watermarks alone do not say which query produced those rows.
  */
private[commands] final class CreateRecoveryProof(
    spark: SparkSession,
    command: CreateMaterializedViewCommand,
    plan: LogicalPlan,
    fingerprint: String,
    location: String,
    backed: Boolean
) {
  import CreateRecoveryProof._

  private val path = finalPath(location, backed)
  private val fs   = path.getFileSystem(spark.sessionState.newHadoopConf())

  private def settingsCandidates: List[String] =
    FullSourceSnapshot.settingsCandidates(
      spark,
      ignoreBinaryOutputStyle = !FullSourceSnapshot.usesBinary(plan),
      plans = Seq(plan)
    )

  private def settings: String = settingsCandidates.head

  private def refuse(mismatch: String, message: String): Nothing =
    throw new OpenIvmCreateNotAdoptedException(MvCommandHelper.sqlIdent(command.name), location, mismatch, message)

  private def digest(target: Snapshot, views: String, sqlSettings: String = settings): Array[Byte] = {
    definitionDigest(
      target.deltaLog.dataPath.toString,
      target.metadata.id,
      target.version,
      target.metadata.configuration,
      views,
      sqlSettings
    )
  }

  def reservation(scope: String, windowBinding: Boolean = true): String = {
    val views =
      RefreshEvidence.viewDefinitions(plan).getOrElse(throw new IllegalStateException("Unverifiable CREATE definition"))
    val root  = OpenIvmStateSync.publicationBinding(spark)
    val owner = root.destination.getOrElse(root.localRoot)
    val fields =
      Map("scope" -> scope, "owner" -> owner, "guarded" -> root.guarded.toString, "backed" -> backed.toString) ++
        (if (windowBinding) command.windowOrderRecoveryProperties else Map.empty[String, String])
    new String(
      definitionDigest(StreamingTableMetadata.normalizePath(spark, location), "reservation-v1", -1L, fields, views),
      US_ASCII
    )
  }

  def incomplete: Boolean = fs.exists(path) && {
    val status = fs.getFileStatus(path)
    status.isFile && status.getLen < DigestLength
  }

  def recorded: Boolean = fs.exists(path) && !incomplete

  def writing[A](writeLocation: String, token: String)(body: => A): A = {
    val target = DeltaLog.forTable(spark, new Path(writeLocation)).dataPath
    DeltaWriteTransactions.preparing { txn =>
      if (txn.deltaLog.dataPath != target) txn
      else
        new OpenIvmPrecommitTransaction(txn.deltaLog, txn.catalogTable, txn.snapshot) {
          override protected def stageCommit(version: Long, actions: Seq[Action]): Unit = {
            // A stopped declared load is recoverable only at v0 or v1, not after a post-append OPTIMIZE.
            if (metadata.configuration.get(MvCommandHelper.CreateRecoveryWatermarksMarker).contains("pending"))
              suppressAutoCompaction()
            stage(this, actions, token, version)
          }
        }
    }(body)
  }

  /** Install a fresh schema-only v0. An abandoned rename temporary is never read, promoted or removed. */
  def declareEmpty(
      template: Snapshot,
      token: String,
      allowFirstCommitTemps: Boolean,
      allowManagedConversion: Boolean
  ): Unit = {
    require(template.version == 0L && template.metadata.configuration.get(CreateCommitReceipt.TokenKey).contains(token))
    val actions = template.deltaLog.getChanges(0L, failOnDataLoss = true).take(1).toList match {
      case List((0L, entries)) => entries
      case _                   => throw new IllegalStateException("Missing private schema declaration")
    }
    require(
      actions.forall {
        case _: CommitInfo | _: Metadata | _: Protocol => true
        case d: DomainMetadata                         => d.domain == "delta.clustering"
        case _                                         => false
      },
      "Unexpected action in a private schema declaration"
    )
    val log  = DeltaLog.forTable(spark, new Path(location))
    val base = log.update()
    def remainsEmpty(path: Path): Boolean =
      ReservedCreate.firstCommitTemps(spark, path, allowManagedConversion).exists { temps =>
        if (allowFirstCommitTemps) CreateRecoveryProof.onlyFirstDeclarations(spark, location, temps)
        else temps == 0
      }
    require(base.version == -1L && remainsEmpty(log.dataPath), "Declared CREATE target was claimed")
    val txn = new OpenIvmPrecommitTransaction(log, None, base) {
      override protected def stageCommit(version: Long, changes: Seq[Action]): Unit = {
        require(version == 0L && remainsEmpty(deltaLog.dataPath), "Declared CREATE target was claimed")
        stage(this, changes, token, version)
      }
    }
    // A table-specific commit coordinator cannot be transplanted from the private declaration.
    require(
      !template.metadata.configuration.keys
        .exists(_.toLowerCase(java.util.Locale.ROOT).startsWith("delta.coordinatedcommits.")) &&
        !template.protocol.writerFeatures.exists(
          _.exists(f =>
            Set("catalogmanaged", "catalogowned", "coordinatedcommits")(f.toLowerCase(java.util.Locale.ROOT))
          )
        ),
      "Cannot initialize a coordinated Delta declaration in an occupied directory"
    )
    txn.updateMetadataForNewTable(template.metadata.copy(id = java.util.UUID.randomUUID().toString))
    txn.updateProtocol(template.protocol)
    txn.commit(
      actions.collect { case d: DomainMetadata => d },
      DeltaOperations.CreateTable(txn.metadata, isManaged = false)
    )
  }

  def finishDeclaredLoad(target: Snapshot, replay: Option[DataFrame]): CreateCommitReceipt = {
    val log    = target.deltaLog
    val marker = MvCommandHelper.CreateRecoveryWatermarksMarker
    val props  = target.metadata.configuration
    val token  = props(CreateCommitReceipt.TokenKey)
    val next   = target.version + 1L
    require(props.get(marker).contains("pending"), "Expected pending declared load")
    verifyStaged(target)
    if (replay.isDefined)
      require(target.version == 0L && target.allFiles.isEmpty, s"Declared CREATE is not empty at $location")
    else {
      val append = target.version == 1L && log.getChanges(1L, failOnDataLoss = true).take(1).exists { case (v, a) =>
        v == 1L && a.collect { case i: CommitInfo => i }.exists { i =>
          i.operation == "WRITE" && i.operationParameters.get("mode").exists(m => m == "Append" || m == "\"Append\"")
        }
      }
      require(append, s"Missing original declared CREATE append at $location")
    }
    val txn = new OpenIvmPrecommitTransaction(log, None, target) {
      override protected def stageCommit(version: Long, actions: Seq[Action]): Unit = {
        require(version == next, s"Declared CREATE changed before sealing at $location")
        // The receipt covers this one commit, not an immediate second OPTIMIZE by its own writeFiles hook.
        suppressAutoCompaction()
        stage(this, actions, token, version, sealing = true)
      }
    }
    txn.updateMetadata(target.metadata.copy(configuration = props.updated(marker, "true")))
    replay match {
      case Some(rows) => txn.commit(txn.writeFiles(rows), DeltaOperations.Write(SaveMode.Append))
      case None       => txn.commit(Nil, DeltaOperations.SetTableProperties(Map(marker -> "true")))
    }
    val sealedLoad = log.update()
    require(sealedLoad.version == next && sealedLoad.metadata.id == target.metadata.id, "Declared CREATE seal changed")
    verifyStaged(sealedLoad)
  }

  // A stopped seal can already have staged its proof without committing. Leave that attempt
  // intact; only the transaction ID in the winning Delta commit selects a recovery seal.
  private def sealPath(marker: Path, txnId: String): Path =
    marker.suffix(".seal." + RewriteLineage.sha256Utf8(txnId))

  def stage(
      txn: OptimisticTransaction,
      actions: Seq[Action],
      token: String,
      version: Long,
      sealing: Boolean = false
  ): Unit =
    RefreshEvidence.viewDefinitions(plan).foreach { views =>
      require(txn.metadata.configuration.get(CreateCommitReceipt.TokenKey).contains(token), "CREATE token changed")
      val preceding = txn.deltaLog.update()
      // Let Delta retry an occupied commit version; never stage evidence for its other transaction.
      if (preceding.version >= version)
        throw new java.nio.file.FileAlreadyExistsException(
          location,
          null,
          s"CREATE commit version $version already exists"
        )
      val previous =
        if (version == 0L) Vector.empty[String]
        else {
          if (
            preceding.version != version - 1L || preceding.metadata.id != txn.metadata.id ||
            !preceding.metadata.configuration.get(CreateCommitReceipt.TokenKey).contains(token)
          )
            refuse(
              "commit_history",
              "CREATE history changed before proof; refusing to certify another statement's commit"
            )
          verifyStaged(preceding, bindInputs = true, readLocation = txn.deltaLog.dataPath.toString).commits
        }
      if (StreamingDependencyWitness.configured(spark))
        StreamingDependencyWitness.pendingMaterializedReceipt(spark, location).foreach { witness =>
          val owner = ownershipPath(spark, location, token, version)
          val digest = ownershipDigest(
            spark,
            command.name,
            location,
            txn.metadata,
            version,
            token,
            txn.txnId,
            previous,
            actions,
            witness
          )
          write(
            spark,
            if (sealing) sealPath(owner, txn.txnId) else owner,
            witness.getBytes(US_ASCII) ++ Array('\n'.toByte) ++ digest
          )
        }
      Seq(true, false).foreach { bindInputs =>
        val marker = stagedPath(spark, location, token, version, declaration = !bindInputs)
        write(
          spark,
          if (sealing) sealPath(marker, txn.txnId) else marker,
          stagedDigest(txn.metadata, version, token, txn.txnId, previous, actions, views, bindInputs = bindInputs)
        )
      }
    }

  private def stagedDigest(
      metadata: Metadata,
      version: Long,
      token: String,
      txnId: String,
      previous: Vector[String],
      actions: Seq[Action],
      views: String,
      sqlSettings: String = settings,
      bindInputs: Boolean = true
  ): Array[Byte] = {
    val definition = definitionDigest(
      fs.makeQualified(new Path(location)).toString,
      metadata.id,
      version,
      metadata.configuration,
      views,
      sqlSettings,
      bindInputs
    )
    val encoded = json.writeValueAsString(
      Array(new String(definition, US_ASCII), token, txnId, previous.mkString(","), actionDigest(actions))
    )
    RewriteLineage.sha256Utf8(encoded).getBytes(US_ASCII)
  }

  def verifyStaged(target: Snapshot): CreateCommitReceipt =
    verifyStaged(target, bindInputs = true, readLocation = location)

  def verifyDeclaration(target: Snapshot): CreateCommitReceipt =
    verifyStaged(target, bindInputs = false, readLocation = location)

  private def verifyStaged(target: Snapshot, bindInputs: Boolean, readLocation: String): CreateCommitReceipt = {
    def reject(message: String): Nothing =
      refuse("staged_proof", s"$message. ${OpenIvmCreateNotAdoptedException.Remedy}")
    requireQueryHash(command, location, target.metadata.configuration)
    val token   = target.metadata.configuration.getOrElse(CreateCommitReceipt.TokenKey, reject("Missing CREATE token"))
    val views   = RefreshEvidence.viewDefinitions(plan).getOrElse(reject("Unverifiable CREATE view definition"))
    val receipt = CreateCommitReceipt.read(spark, readLocation, token)
    if (receipt.tableId != target.metadata.id || receipt.commits.size.toLong != target.version + 1)
      reject("CREATE generation changed")
    val changes = target.deltaLog.getChanges(target.version, failOnDataLoss = true).take(1).toList
    val actions = changes match {
      case List((version, entries)) if version == target.version => entries
      case _                                                     => reject("Missing CREATE commit")
    }
    val transactions = actions.collect { case info: CommitInfo => info.txnId }.flatten
    if (transactions.size != 1) reject("Missing original CREATE transaction")
    val marker = stagedPath(spark, location, token, target.version, declaration = !bindInputs)
    val verified = settingsCandidates.exists { sqlSettings =>
      val expected = stagedDigest(
        target.metadata,
        target.version,
        token,
        transactions.head,
        receipt.commits.dropRight(1),
        actions,
        views,
        sqlSettings,
        bindInputs
      )
      matches(spark, marker, expected) || ((target.version == 1L || target.version == 2L) &&
        target.metadata.configuration.get(MvCommandHelper.CreateRecoveryWatermarksMarker).contains("true") &&
        matches(spark, sealPath(marker, transactions.head), expected))
    }
    if (!verified)
      reject(
        if (bindInputs) "Missing original CREATE precommit proof, or its definition, cut or committed load differs"
        else "Missing original CREATE declaration proof, or its declaration or committed load differs"
      )
    receipt
  }

  private def definitionDigest(
      dataPath: String,
      tableId: String,
      version: Long,
      properties: Map[String, String],
      views: String,
      sqlSettings: String = settings,
      bindInputs: Boolean = true
  ): Array[Byte] = {
    val sync =
      if (StreamingDependencyWitness.configured(spark)) Some(OpenIvmStateSync.publicationBinding(spark))
      else None
    val declarationProperties =
      if (bindInputs) command.properties else command.properties ++ MvCreationNamespace.properties(spark)
    val windowBinding =
      if (properties.contains(StrictWindowBinding.Property)) command.windowOrderRecoveryProperties
      else Map.empty[String, String]
    val definition = Array(
      Array(
        DeltaInputPlan.mvKey(spark, command.name),
        sync.flatMap(_.destination).getOrElse(""),
        sync.exists(_.guarded).toString,
        FeatureGate.catalogBackend(spark),
        dataPath,
        tableId,
        version.toString,
        command.originalQueryText,
        command.refreshPolicy.sql,
        command.provider.getOrElse("delta"),
        if (bindInputs) fingerprint else "",
        if (bindInputs) views else "",
        sqlSettings
      ),
      sorted(command.publicOutputs.properties),
      command.clusterColumns.toArray,
      command.partitionColumns.toArray,
      sorted(
        declarationProperties ++ windowBinding ++ properties.get(MaterializedViewReplacement.AuthoredQueryKey).flatMap {
          _ =>
            command.authoredQueryText.map(MaterializedViewReplacement.AuthoredQueryKey -> _)
        }
      ),
      sorted(properties)
    )
    RewriteLineage
      .sha256Utf8(json.writeValueAsString(definition))
      .getBytes(US_ASCII)
  }

  // An input view without replayable SQL cannot authorize a future recovery.
  def record(target: Snapshot, receipt: CreateCommitReceipt): Unit =
    RefreshEvidence.viewDefinitions(plan).foreach { views =>
      if (receipt.tableId != target.metadata.id || receipt.commits.size - 1L != target.version)
        throw new CreateCommitReceipt.Unverified(location, new IllegalStateException("CREATE changed before proof"))
      write(spark, path, bindHistory(digest(target, views), receipt))
    }

  private def bindHistory(definition: Array[Byte], receipt: CreateCommitReceipt): Array[Byte] =
    RewriteLineage
      .sha256Utf8(s"create-history-v2:${new String(definition, US_ASCII)}:${receipt.commits.mkString(",")}")
      .getBytes(US_ASCII)

  def verify(target: Snapshot, registered: Boolean): Option[CreateCommitReceipt] = {
    requireQueryHash(command, location, target.metadata.configuration)

    if (!recorded) {
      if (target.metadata.configuration.contains(PrecommitProperty)) return Some(verifyStaged(target))
      // An unmarked legacy load can identify its declaration only through a matching client hash.
      if (
        command.properties.exists { case (key, value) =>
          key.equalsIgnoreCase(MaterializedViewLifecycle.QueryHashKey) && value.trim.nonEmpty
        } && !fs.exists(path) && !target.metadata.configuration.contains(RequiredProperty) && !registered &&
        !target.metadata.configuration.contains(StrictWindowBinding.Property) &&
        !MvCatalog.relationExists(spark, MvCommandHelper.sqlIdent(command.name))
      ) return None
      refuse(
        "proof",
        s"Missing the original CREATE proof for the Delta data at $location. If no other relation uses that " +
          "location, drop any table registered there, remove the location and run CREATE again"
      )
    }
    val views = RefreshEvidence
      .viewDefinitions(plan)
      .getOrElse(
        refuse("view_definition", s"Unverifiable CREATE view definition. ${OpenIvmCreateNotAdoptedException.Remedy}")
      )
    val definitions = settingsCandidates.map(sqlSettings => digest(target, views, sqlSettings))
    val token = target.metadata.configuration.getOrElse(
      CreateCommitReceipt.TokenKey,
      refuse("commit_history", s"Missing original CREATE write token. ${OpenIvmCreateNotAdoptedException.Remedy}")
    )
    val receipt = CreateCommitReceipt.read(spark, location, token)
    if (
      receipt.tableId == target.metadata.id && receipt.commits.size - 1L == target.version &&
      definitions.exists(d => matches(spark, path, bindHistory(d, receipt)))
    ) Some(receipt)
    // An older final marker covered the definition but not the commits. Its staged evidence must still prove the load.
    else if (target.metadata.configuration.contains(PrecommitProperty) && definitions.exists(matches(spark, path, _)))
      Some(verifyStaged(target))
    else
      refuse(
        "definition",
        s"CREATE definition, target or committed history differs from the original load at $location. " +
          OpenIvmCreateNotAdoptedException.Remedy
      )
  }
}

private[commands] object CreateRecoveryProof {
  import MvCommandHelper._

  val Generation           = "_ivm_wrapper_generation_v1"
  val RequiredProperty     = "_ivm_create_proof_v1"
  val PrecommitProperty    = "_ivm_create_precommit_v1"
  private val DigestLength = 64
  private val json         = new ObjectMapper().configure(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS, true)
  private def sorted(props: Map[String, String]) = props.toArray.sorted.flatMap { case (k, v) => Array(k, v) }

  @volatile private var publicationHook: (Path, Boolean) => Unit = null

  private[commands] def withPublicationHook[A](hook: (Path, Boolean) => Unit)(body: => A): A = synchronized {
    val previous = publicationHook
    publicationHook = hook
    try body
    finally publicationHook = previous
  }

  private def finalPath(location: String, backed: Boolean): Path =
    new Path(location, if (backed) "_openivm-backed-create-v1" else "_openivm-direct-create-v1")

  private def stagedRoot(spark: SparkSession, location: String): Path = {
    val target = RewriteLineage.sha256Utf8(StreamingTableMetadata.normalizePath(spark, location))
    new Path(LakehouseRoots.workRoot(spark), s"_ivm/create-proofs/$target")
  }

  private def ownershipPath(spark: SparkSession, location: String, token: String, version: Long): Path = {
    require(java.util.UUID.fromString(token).toString == token, "Invalid CREATE ownership token")
    val target = RewriteLineage.sha256Utf8(StreamingTableMetadata.normalizePath(spark, location))
    new Path(LakehouseRoots.workRoot(spark), f"_ivm/create-ownership/$target/$token/$version%020d")
  }

  private def ownershipDigest(
      spark: SparkSession,
      name: TableIdentifier,
      location: String,
      metadata: Metadata,
      version: Long,
      token: String,
      txnId: String,
      previous: Vector[String],
      actions: Seq[Action],
      witness: String
  ): Array[Byte] = {
    val scope = OpenIvmStateSync.publicationBinding(spark)
    val fields = Array(
      "create-ownership-v1",
      DeltaInputPlan.mvKey(spark, name),
      scope.destination.getOrElse(scope.localRoot),
      scope.guarded.toString,
      FeatureGate.catalogBackend(spark),
      StreamingTableMetadata.normalizePath(spark, location),
      metadata.id,
      version.toString,
      token,
      txnId,
      previous.mkString(","),
      actionDigest(actions),
      witness
    )
    RewriteLineage.sha256Utf8(json.writeValueAsString(fields)).getBytes(US_ASCII)
  }

  def ownsGeneration(spark: SparkSession, name: TableIdentifier, location: String, target: Snapshot): Boolean = {
    if (
      !StreamingDependencyWitness.configured(spark) || target.version < 0L ||
      !Set("pending", "true")(
        target.metadata.configuration.getOrElse(MvCommandHelper.CreateRecoveryWatermarksMarker, "")
      )
    )
      return false
    val token   = target.metadata.configuration.get(CreateCommitReceipt.TokenKey).getOrElse(return false)
    val owner   = ownershipPath(spark, location, token, target.version)
    val conf    = spark.sessionState.newHadoopConf()
    val fs      = owner.getFileSystem(conf)
    val entries = target.deltaLog.getChanges(target.version, failOnDataLoss = true).take(1).toList
    val actions = entries match {
      case List((version, changes)) if version == target.version => changes
      case _                                                     => return false
    }
    val transactions = actions.collect { case info: CommitInfo => info.txnId }.flatten
    if (transactions.size != 1) return false
    val candidate = Seq(owner, owner.suffix(".seal." + RewriteLineage.sha256Utf8(transactions.head)))
      .find(fs.exists)
      .getOrElse(return false)
    val status = fs.getFileLinkStatus(candidate)
    if (!status.isFile || status.isSymlink || status.getLen != 2 * DigestLength + 1) return false
    val bytes = new Array[Byte](2 * DigestLength + 1)
    val in    = fs.open(candidate)
    try { in.readFully(bytes); if (in.read() != -1) return false }
    finally in.close()
    if (bytes(DigestLength) != '\n'.toByte) return false
    val witness = new String(bytes.take(DigestLength), US_ASCII)
    val pending = StreamingDependencyWitness.pendingMaterializedReceipt(spark, location).getOrElse(return false)
    if (pending != witness && pending != RewriteLineage.sha256Utf8(s"$witness\n${target.metadata.id}")) return false
    val receipt = CreateCommitReceipt.read(spark, target.deltaLog.dataPath.toString, token)
    receipt.tableId == target.metadata.id && receipt.commits.size.toLong == target.version + 1L &&
    java.util.Arrays.equals(
      bytes.drop(DigestLength + 1),
      ownershipDigest(
        spark,
        name,
        location,
        target.metadata,
        target.version,
        token,
        transactions.head,
        receipt.commits.dropRight(1),
        actions,
        witness
      )
    )
  }

  def stageWrapper(
      spark: SparkSession,
      name: TableIdentifier,
      location: String,
      target: Snapshot,
      view: MaterializedViewReplacement.SavedView
  ): Unit = {
    if (!ownsGeneration(spark, name, location, target)) return
    val node = json.createObjectNode()
    node
      .put("name", DeltaInputPlan.mvKey(spark, name))
      .put("table", target.metadata.id)
      .put("version", target.version)
      .put("text", view.text)
    val properties = node.putObject("properties")
    view.properties.toSeq.sorted.foreach { case (key, value) => properties.put(key, value) }
    val namespace = node.putArray("namespace")
    view.namespace.foreach(value => namespace.add(value))
    val encoded = json.writeValueAsString(node)
    node.put("digest", RewriteLineage.sha256Utf8(encoded))
    write(spark, new Path(location, "_openivm-create-wrapper-intent-v1"), json.writeValueAsBytes(node))
  }

  def ownsWrapper(
      spark: SparkSession,
      name: TableIdentifier,
      data: TableIdentifier,
      location: String,
      target: Snapshot,
      desc: CatalogTable
  ): Boolean = {
    import scala.jdk.CollectionConverters._
    val path = new Path(location, "_openivm-create-wrapper-intent-v1")
    val fs   = path.getFileSystem(spark.sessionState.newHadoopConf())
    if (!fs.exists(path)) return false
    val status = fs.getFileLinkStatus(path)
    if (!status.isFile || status.isSymlink || status.getLen > 1024 * 1024) return false
    val in = fs.open(path)
    val node =
      try json.readTree(in)
      finally in.close()
    if (!node.isObject) return false
    val digest  = node.path("digest").asText()
    val payload = node.deepCopy[com.fasterxml.jackson.databind.node.ObjectNode]()
    payload.remove("digest")
    if (
      digest != RewriteLineage.sha256Utf8(json.writeValueAsString(payload)) ||
      node.path("name").asText() != DeltaInputPlan.mvKey(spark, name) ||
      node.path("table").asText() != target.metadata.id || node.path("version").asLong(-1L) != target.version
    )
      return false
    val propertiesNode = node.path("properties")
    val properties     = propertiesNode.fieldNames().asScala.map(key => key -> propertiesNode.get(key).asText()).toMap
    val namespace      = node.path("namespace").elements().asScala.map(_.asText()).toVector
    val view           = MaterializedViewReplacement.SavedView(name, node.path("text").asText(), properties, namespace)
    ownsGeneration(spark, name, location, target) &&
    MaterializedViewReplacement.matchesCreateWrapper(spark, name, data, location, view, desc, recovering = true)
  }

  def retireStaged(spark: SparkSession, location: String, target: Snapshot): Unit =
    target.metadata.configuration.get(CreateCommitReceipt.TokenKey).foreach { token =>
      Seq(stagedPath(spark, location, token, 0L).getParent, ownershipPath(spark, location, token, 0L).getParent)
        .foreach { path =>
          val fs = path.getFileSystem(spark.sessionState.newHadoopConf())
          if (fs.exists(path) && !fs.delete(path, true) && fs.exists(path))
            throw new java.io.IOException(s"Cannot retire CREATE evidence at $path")
        }
    }

  def retire(spark: SparkSession, location: String, targetId: String): Unit = {
    val target = DeltaLog.forTable(spark, new Path(location)).update()
    require(
      target.version >= 0 && target.metadata.id == targetId,
      s"CREATE proof retirement target changed at $location"
    )
    val finals = Seq(false, true).map(backed => finalPath(location, backed) -> false)
    val staged = target.metadata.configuration
      .get(CreateCommitReceipt.TokenKey)
      .toSeq
      .map(token => stagedPath(spark, location, token, 0L).getParent -> true)
    val conf = spark.sessionState.newHadoopConf()
    (finals ++ staged).foreach { case (path, recursive) =>
      val fs = path.getFileSystem(conf)
      if (fs.exists(path) && !fs.delete(path, recursive) && fs.exists(path))
        throw new java.io.IOException(s"Could not retire CREATE proof at $path")
    }
  }

  private val firstProofTemp =
    """\.0{20}(?:\.declaration)?\.[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}\.tmp""".r.pattern

  def onlyFirstDeclarations(spark: SparkSession, location: String, minimumComplete: Int): Boolean = {
    val root = stagedRoot(spark, location)
    val fs   = root.getFileSystem(spark.sessionState.newHadoopConf())
    def directory(p: Path): Boolean = {
      val status = fs.getFileLinkStatus(p)
      status.isDirectory && !status.isSymlink
    }
    if (!fs.exists(root)) minimumComplete == 0
    else {
      val first    = Set("00000000000000000000", "00000000000000000000.declaration")
      var complete = 0
      val valid = directory(root) && fs.listStatus(root).forall { attempt =>
        val dir  = attempt.getPath
        val name = dir.getName
        scala.util.Try(java.util.UUID.fromString(name).toString).toOption.contains(name) && directory(dir) && {
          val proofs   = fs.listStatus(dir).map(entry => fs.getFileLinkStatus(entry.getPath))
          val finished = proofs.filter(_.getLen == DigestLength).map(_.getPath.getName).toSet
          if (first.subsetOf(finished)) complete += 1
          proofs.forall { proof =>
            val name = proof.getPath.getName
            proof.isFile && !proof.isSymlink && proof.getLen <= DigestLength &&
            (first(name) || firstProofTemp.matcher(name).matches())
          }
        }
      }
      valid && complete >= minimumComplete
    }
  }

  def hasAttempt(spark: SparkSession, location: String): Boolean = {
    val conf     = spark.sessionState.newHadoopConf()
    val path     = new Path(location)
    val fs       = path.getFileSystem(conf)
    val staged   = stagedRoot(spark, location)
    val stagedFs = staged.getFileSystem(conf)
    fs.exists(path) && (
      Seq(false, true).exists(backed => fs.exists(finalPath(location, backed))) ||
        (stagedFs.exists(staged) && stagedFs.listFiles(staged, true).hasNext && fs.listFiles(path, true).hasNext)
    )
  }

  private[commands] def stagedPath(
      spark: SparkSession,
      location: String,
      token: String,
      version: Long,
      declaration: Boolean = false
  ): Path = {
    require(java.util.UUID.fromString(token).toString == token, "Invalid CREATE write token")
    val path = new Path(stagedRoot(spark, location), f"$token/$version%020d")
    if (declaration) new Path(path.getParent, path.getName + ".declaration") else path
  }

  private[commands] def actionDigest(actions: Seq[Action]): String = {
    val canonical = actions.iterator
      .filterNot(_.isInstanceOf[CommitInfo])
      .map { action =>
        // Match Delta's persisted representation, including defaults materialized by its reader.
        json.writeValueAsString(json.readValue(Action.fromJson(action.json).json, classOf[Object]))
      }
      .toArray
    // Jackson's byte generator can escape surrogate pairs differently from the original character generator.
    val digest = DigestUtils.getSha256Digest
    val sink   = new DigestOutputStream(OutputStream.nullOutputStream(), digest)
    json.writeValue(new OutputStreamWriter(sink, UTF_8), canonical.sorted)
    Hex.encodeHexString(digest.digest())
  }

  private[commands] def write(
      spark: SparkSession,
      path: Path,
      bytes: Array[Byte],
      overwrite: Boolean = false
  ): Unit = {
    val conf   = spark.sessionState.newHadoopConf()
    val fs     = path.getFileSystem(conf)
    val parent = path.getParent
    require(parent != null, s"CREATE proof requires a parent directory: $path")
    if (!fs.exists(parent) && !fs.mkdirs(parent) && !fs.exists(parent))
      throw new java.io.IOException(s"Cannot create CREATE proof directory $parent")
    val temporary = new Path(parent, s".${path.getName}.${java.util.UUID.randomUUID()}.tmp")
    var published = false
    try {
      val out = fs.create(temporary, false)
      try {
        out.write(bytes)
        out.hflush()
      } finally out.close()
      val hook = publicationHook
      if (hook != null) hook(path, false)
      try {
        org.apache.hadoop.fs.FileContext
          .getFileContext(fs.getUri, conf)
          .rename(
            fs.makeQualified(temporary),
            fs.makeQualified(path),
            if (overwrite) org.apache.hadoop.fs.Options.Rename.OVERWRITE else org.apache.hadoop.fs.Options.Rename.NONE
          )
        published = true
      } catch {
        case _: FileAlreadyExistsException if !overwrite =>
          if (!matches(spark, path, bytes)) throw new OpenIvmCreateProofConflictException(path.toString)
      }
      if (hook != null) hook(path, true)
    } finally {
      if (!published && fs.exists(temporary) && !fs.delete(temporary, false))
        throw new java.io.IOException(s"Cannot remove unpublished CREATE proof $temporary")
    }
  }

  /** Committed CREATE data whose client query hash differs from the statement's, or that records none for a
    * statement that carries one, is not the statement's: a client hashes its exact compiled SQL. It is refused,
    * whatever else matches, before anything is written.
    */
  def requireQueryHash(
      command: CreateMaterializedViewCommand,
      location: String,
      committed: Map[String, String]
  ): Unit = {
    def hashes(props: Map[String, String]) =
      props.filter(_._1.equalsIgnoreCase(MaterializedViewLifecycle.QueryHashKey))
    if (hashes(committed) != hashes(command.properties)) {
      def show(props: Map[String, String]) =
        if (props.isEmpty) "no query hash" else s"query hash ${props.values.mkString(", ")}"
      throw new OpenIvmCreateNotAdoptedException(
        sqlIdent(command.name),
        location,
        "query_hash",
        s"CREATE query hash differs from the committed data at $location: it records ${show(hashes(committed))}, " +
          s"the statement ${show(hashes(command.properties))}. ${OpenIvmCreateNotAdoptedException.Remedy}"
      )
    }
  }

  private def matches(spark: SparkSession, path: Path, expected: Array[Byte]): Boolean = {
    val fs = path.getFileSystem(spark.sessionState.newHadoopConf())
    if (!fs.exists(path)) return false
    val status = fs.getFileStatus(path)
    if (!status.isFile || status.getLen != expected.length) return false
    val bytes = new Array[Byte](expected.length)
    val in    = fs.open(path)
    try {
      in.readFully(bytes)
      in.read() == -1 && java.util.Arrays.equals(bytes, expected)
    } finally in.close()
  }

  private def sessionCatalog(spark: SparkSession, name: TableIdentifier): Boolean =
    spark.catalog.currentCatalog() == "spark_catalog" && name.catalog.forall(_ == "spark_catalog")

  def supportsWrapper(spark: SparkSession, name: TableIdentifier): Boolean =
    sessionCatalog(spark, name) && !FeatureGate
      .deltaCatalogEnabled(spark) && FeatureGate.stateSyncUri(spark).nonEmpty &&
      LakehouseRoots.managedTablesRoot(spark, name.database).isEmpty

  def wrapperLocks(spark: SparkSession, name: TableIdentifier): Seq[String] =
    if (!supportsWrapper(spark, name)) Nil
    else {
      val full = MvCatalog.qualifiedName(spark, name)
      Seq(full, TableIdentifier(name.table)).flatMap { id =>
        val data = dataTableId(id)
        Seq(
          StreamingDependencyCatalog.materializedIdentity(metaName(id)),
          metaName(data),
          deltaPathLockKey(normalizeDeltaPath(new Path(mvLocation(spark, data))))
        )
      }
    }

  private def receipt(target: Snapshot): Path = new Path(target.deltaLog.dataPath, "_openivm-wrapper-v1")

  // A CREATE records its wrapper among the first versions of its Delta table.
  private val CreateVersionSearch = 32L

  /** The wrapper digest that its CREATE recorded at an earlier version of `target`'s Delta table, if `recorded`
    * accepts it there and every later commit only changed rows, as the refreshes before a lost publication do. A
    * metadata or protocol change since then, or a commit that can no longer be read, proves nothing.
    */
  private[commands] def refreshedWrapperDigest(
      spark: SparkSession,
      name: TableIdentifier,
      view: CatalogTable,
      backing: CatalogTable,
      target: Snapshot
  )(recorded: Array[Byte] => Boolean): Option[Array[Byte]] =
    (0L until math.min(target.version, CreateVersionSearch)).iterator
      .map(version => version -> wrapperDigest(spark, name, view, backing, target, version))
      .collectFirst { case (version, digest) if recorded(digest) && rowsOnlyAfter(target, version) => digest }

  private def rowsOnlyAfter(target: Snapshot, version: Long): Boolean =
    Try {
      val commits = target.deltaLog.getChanges(version + 1L, failOnDataLoss = true).takeWhile(_._1 <= target.version)
      commits.map { case (commit, actions) =>
        commit -> actions.forall {
          case _: Metadata | _: Protocol => false
          case _                         => true
        }
      }.toSeq == (version + 1L to target.version).map(_ -> true)
    }.getOrElse(false)

  // Bind the live catalog descriptors, not just their user-settable hash or projection flag.
  private[commands] def wrapperDigest(
      spark: SparkSession,
      name: TableIdentifier,
      view: CatalogTable,
      backing: CatalogTable,
      target: Snapshot
  ): Array[Byte] = wrapperDigest(spark, name, view, backing, target, target.version)

  private def wrapperDigest(
      spark: SparkSession,
      name: TableIdentifier,
      view: CatalogTable,
      backing: CatalogTable,
      target: Snapshot,
      version: Long
  ): Array[Byte] = {
    val fields = Array(
      Array(
        DeltaInputPlan.mvKey(spark, name),
        OpenIvmStateSync.publicationBinding(spark).destination.get,
        target.deltaLog.dataPath.toString,
        target.metadata.id,
        version.toString,
        backing.identifier.unquotedString,
        backing.owner,
        backing.createTime.toString,
        view.owner,
        view.createTime.toString,
        view.viewText.get,
        view.viewOriginalText.getOrElse(""),
        view.schema.json
      ),
      sorted(view.properties),
      sorted(backing.properties),
      sorted(target.metadata.configuration)
    )
    RewriteLineage.sha256Utf8(json.writeValueAsString(fields)).getBytes(java.nio.charset.StandardCharsets.US_ASCII)
  }

  def recordWrapper(
      spark: SparkSession,
      name: TableIdentifier,
      location: String,
      id: String,
      select: String,
      generation: String
  ): Unit = {
    val view    = SessionCatalogLookup.getTableMetadata(spark, name)
    val backing = SessionCatalogLookup.getTableMetadata(spark, dataTableId(name))
    val target  = DeltaTableVersion.requireSnapshot(spark, location)
    require(
      view.tableType == CatalogTableType.VIEW && view.viewText.contains(select) &&
        view.properties.get(Generation).contains(generation) && target.metadata.id == id &&
        target.metadata.configuration.get(Generation).contains(generation),
      "Public view changed during CREATE"
    )
    // A receipt left by a wrapper that was dropped outside OpenIVM cannot match the new public view.
    if (backing.tableType == CatalogTableType.EXTERNAL)
      write(spark, receipt(target), wrapperDigest(spark, name, view, backing, target), overwrite = true)
  }

  /** Only an original wrapper with no surviving reader can be removed on a catalog miss. Its descriptors and Delta
    * metadata must be unchanged since CREATE; the refreshes before a lost publication may only have changed its rows.
    * A view that CREATE marked is refused, rather than ignored, wherever that cannot be proved.
    */
  def dropWrapper(spark: SparkSession, requested: TableIdentifier): Boolean = {
    if (!sessionCatalog(spark, requested)) return false
    val name    = MvCatalog.qualifiedName(spark, requested).copy(catalog = None)
    val data    = dataTableId(name)
    val catalog = spark.sessionState.catalog
    // The names a statement spells, which a managed lakehouse refuses in a direct lookup (#430).
    def describe(id: TableIdentifier): CatalogTable = SessionCatalogLookup.getTableMetadata(spark, id)
    if (requested.database.isEmpty && catalog.getTempView(requested.table).nonEmpty) return false
    if (!SessionCatalogLookup.tableExists(spark, name)) return false
    val view = describe(name)
    if (view.tableType != CatalogTableType.VIEW) return false
    def check(ok: Boolean): Unit = if (!ok) {
      val published = MvCatalog.publishedName(spark, requested)
      throw new IllegalStateException(
        // A name a managed lakehouse spells under its internal database is no unregistered wrapper.
        if (published != requested)
          s"${sqlIdent(requested)} names the materialized view ${sqlIdent(published)}, which OpenIVM registers " +
            s"under that name. Nothing was modified. Address it as ${sqlIdent(published)}"
        else
          s"Cannot prove ownership of unregistered CREATE wrapper ${sqlIdent(name)}. If it is the view your " +
            "CREATE made, remove it with DROP VIEW and run that CREATE again; it reuses stored rows only for " +
            "the same declaration"
      )
    }
    if (!view.properties.contains(Generation) || !supportsWrapper(spark, requested)) {
      check(!view.properties.contains(Generation) && !view.properties.contains(MvProjectionSource.CatalogProperty))
      return false
    }
    check(view.viewText.nonEmpty && SessionCatalogLookup.tableExists(spark, data))
    val backing = describe(data)
    check(backing.tableType == CatalogTableType.EXTERNAL && backing.provider.exists(_.equalsIgnoreCase("delta")))
    val path = new Path(backing.location)
    check(!StreamingDependencyWitness.archivedPath(spark, StreamingTableMetadata.normalizePath(spark, path)))
    val conf               = spark.sessionState.newHadoopConf()
    def qualified(p: Path) = p.getFileSystem(conf).makeQualified(p).toUri.normalize()
    val location           = qualified(path)
    check(Seq(data, TableIdentifier(data.table)).exists(id => qualified(new Path(mvLocation(spark, id))) == location))
    val target = DeltaTableVersion.requireSnapshot(spark, path.toString)
    val id     = target.metadata.id
    check(
      target.metadata.configuration.get(CreateRecoveryWatermarksMarker).contains("true") &&
        target.metadata.configuration.contains(CdfCreateSnapshots.Property) &&
        target.metadata.configuration.get(Generation) == view.properties.get(Generation) && {
          val receipted = matches(spark, receipt(target), _: Array[Byte])
          receipted(wrapperDigest(spark, name, view, backing, target)) ||
          refreshedWrapperDigest(spark, name, view, backing, target)(receipted).isDefined
        }
    )
    val plan = spark.table(sqlIdent(name)).queryExecution.analyzed
    check(readDeltaPaths(plan).contains(Set(normalizeDeltaPath(target.deltaLog.dataPath))))
    val parent = StreamingTableCascadeTarget(
      "materialized",
      Seq(name.database.get, name.table),
      StreamingDependencyCatalog.materializedIdentity(metaName(name)),
      path.toString,
      id,
      view.properties(Generation),
      Nil
    )
    StreamingDependencyWitness.verify(spark, parent, Nil, Nil)
    check(
      Seq(parent.identity, StreamingDependencyCatalog.materializedIdentity(name.table)).forall(identity =>
        StreamingDependencyCatalog.directChildren(spark, identity).isEmpty
      ) &&
        new MaterializedCascadeSources(spark).childrenOf(parent, unlinked = false).isEmpty
    )
    val external = spark.sharedState.externalCatalog
    check(
      !MvCatalog.list(spark).exists(m => qualified(new Path(m.location)) == location) &&
        !external.listDatabases().exists { db =>
          external.listTables(db).exists { table =>
            !(db == backing.identifier.database.get && table == backing.identifier.table) &&
            external.getTable(db, table).storage.locationUri.exists(uri => qualified(new Path(uri)) == location)
          }
        }
    )
    def unchanged(): Boolean = {
      val now = DeltaTableVersion.requireSnapshot(spark, path.toString)
      now.metadata.id == id && now.version == target.version
    }
    check(
      MvCatalog.lookupForRelation(spark, name).isEmpty && describe(name) == view &&
        describe(data) == backing && unchanged()
    )
    spark.sql(s"DROP VIEW ${sqlIdent(name)}")
    check(describe(data) == backing && unchanged())
    spark.sql(s"DROP TABLE ${sqlIdent(data)}")
    check(unchanged() && path.getFileSystem(conf).delete(path, true))
    DeltaLog.invalidateCache(spark, path)
    true
  }
}
