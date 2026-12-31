package org.openivm.spark.commands

import java.nio.charset.StandardCharsets.UTF_8
import java.util.UUID

import com.fasterxml.jackson.core.JsonToken
import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.{DataFrame, SaveMode, SparkSession}
import org.apache.spark.sql.connector.expressions.Expressions
import org.apache.spark.sql.delta.{
  DeltaConfigs,
  DeltaLog,
  DeltaOperations,
  DeltaOptions,
  OptimisticTransaction,
  Snapshot
}
import org.apache.spark.sql.delta.actions.{Action, AddFile, CommitInfo, Metadata, RemoveFile}
import org.apache.spark.sql.delta.commands.WriteIntoDelta
import org.apache.spark.sql.delta.skipping.clustering.ClusteredTableUtils
import org.apache.spark.sql.delta.skipping.clustering.temp.ClusterBySpec
import org.apache.spark.sql.types.StructType
import org.openivm.spark.common.{DeltaCommitClassifier, FeatureGate, LakehouseRoots, RewriteLineage}
import org.openivm.spark.common.rocksdb.OpenIvmStateSync
import org.openivm.spark.streaming.{StreamingDependencyWitness, StreamingTableMetadata}

/** The declaration and the actual version-zero transaction are reserved before Delta writes any files.
  * The receipt lives outside the target and outside the driver's local catalog. It can authorize rebuilding,
  * never publishing the existing rows.
  */
private[commands] object ReservedCreate {
  val Key                  = "openivm.create.reservedGeneration"
  val PairKey              = "openivm.create.reservedPair"
  val ConsumedKey          = "openivm.hiddenCore.consumed"
  private val MaxPairBytes = 65536
  private val PairIntent   = "_openivm-pair-create-v1"

  final case class Member(path: String, tableId: String, writeToken: String)
  final case class Pair(token: String, binding: String, parent: Member, child: Member)
  final case class PairInput(
      operation: String,
      parentVersion: Long,
      childVersion: Long,
      sourceCut: String,
      schemas: Map[String, String],
      clockMicros: Long
  )

  private def inputPath(spark: SparkSession, pair: Pair, operation: String): Path = {
    require(operation.matches("[0-9a-f]{64}"), "Invalid pair operation")
    val root = pairPath(spark, pair.token)
    require(matches(spark, root, pairBytes(spark, pair)), "Missing CREATE pair reservation")
    new Path(root.getParent, s"${pair.token}.inputs/$operation")
  }

  private def inputBytes(pair: Pair, input: PairInput): Array[Byte] = {
    require(input.parentVersion >= -1L && input.childVersion >= -1L, "Invalid pair input baseline")
    val bytes = json.writeValueAsBytes(
      Array(
        Array(
          "input-v1",
          pair.token,
          input.operation,
          input.parentVersion.toString,
          input.childVersion.toString,
          input.clockMicros.toString,
          input.sourceCut
        ),
        input.schemas.toArray.sortBy(_._1).flatMap { case (name, schema) => Array(name, schema) }
      )
    )
    require(bytes.length <= 262144, "Oversized pair input journal")
    CdfCreateSnapshots.fromJournal(input.sourceCut, input.schemas)
    bytes
  }

  /** The operation key is the parent's prior state binding, so a retry discovers its cut before reading inputs. */
  def recordInput(spark: SparkSession, pair: Pair, input: PairInput): Unit = {
    val path  = inputPath(spark, pair, input.operation)
    val bytes = inputBytes(pair, input)
    val fs    = path.getFileSystem(spark.sessionState.newHadoopConf())
    if (!fs.exists(path)) {
      Seq(pair.parent -> input.parentVersion, pair.child -> input.childVersion).foreach { case (member, version) =>
        val snapshot = DeltaLog.forTable(spark, new Path(member.path)).update()
        require(
          snapshot.version == version && (version == -1L ||
            (snapshot.metadata.id == member.tableId && snapshot.metadata.configuration
              .get(PairKey)
              .contains(pair.token))),
          "Pair changed before its input cut was journaled"
        )
      }
      StreamingTableMetadata.writeNewAtomically(fs, path, bytes)
    }
    require(matches(spark, path, bytes), "Pair operation already reserved a different input cut")
  }

  def recoverInput(spark: SparkSession, pair: Pair, operation: String): Option[PairInput] = {
    val path = inputPath(spark, pair, operation)
    val fs   = path.getFileSystem(spark.sessionState.newHadoopConf())
    if (!fs.exists(path)) return None
    require(fs.getFileStatus(path).getLen <= 262144, "Oversized pair input journal")
    val in = json.getFactory.createParser(fs.open(path): java.io.InputStream)
    val node =
      try {
        val value = json.readTree[JsonNode](in)
        require(in.nextToken() == null, "Trailing pair input journal content")
        value
      } finally in.close()
    require(
      node != null && node.isArray && node.size() == 2 &&
        node.get(0).isArray && node.get(0).size() == 7 && (0 until 7).forall(i => node.get(0).get(i).isTextual) &&
        node.get(1).isArray && node.get(1).size() % 2 == 0 &&
        (0 until node.get(1).size()).forall(i => node.get(1).get(i).isTextual),
      "Invalid pair input journal"
    )
    val header = node.get(0)
    require(
      header.get(0).asText() == "input-v1" && header.get(1).asText() == pair.token &&
        header.get(2).asText() == operation,
      "Pair input journal binding changed"
    )
    val schemas = (0 until node.get(1).size() by 2).map { i =>
      node.get(1).get(i).asText() -> node.get(1).get(i + 1).asText()
    }
    require(schemas.map(_._1).distinct.size == schemas.size, "Duplicate pair input schema")
    val input = PairInput(
      operation,
      header.get(3).asText().toLong,
      header.get(4).asText().toLong,
      header.get(6).asText(),
      schemas.toMap,
      header.get(5).asText().toLong
    )
    require(matches(spark, path, inputBytes(pair, input)), "Pair input journal changed")
    Some(input)
  }

  final case class Consumption(
      pair: String,
      input: String,
      childVersion: Long,
      childState: String
  )

  private def consumptionBytes(value: Consumption): Array[Byte] = {
    require(UUID.fromString(value.pair).toString == value.pair, "Invalid consumed pair")
    require(value.childVersion >= 0L && value.childState.matches("[0-9a-f]{64}"), "Invalid consumed child state")
    require(value.input.matches("[0-9a-f]{64}"), "Missing consumed input operation")
    val bytes = json.writeValueAsBytes(
      Array(
        "consumed-v1",
        value.pair,
        value.input,
        value.childVersion.toString,
        value.childState
      )
    )
    require(bytes.length <= MaxPairBytes, "Oversized consumed child receipt")
    bytes
  }

  def consumptionToken(value: Consumption): String =
    RewriteLineage.sha256Utf8(new String(consumptionBytes(value), UTF_8))

  private def consumptionPath(spark: SparkSession, pair: Pair, token: String): Path = {
    require(token.matches("[0-9a-f]{64}"), "Invalid consumed child token")
    val root = pairPath(spark, pair.token)
    require(matches(spark, root, pairBytes(spark, pair)), "Missing CREATE pair reservation")
    new Path(root.getParent, s"${pair.token}.consumed/$token")
  }

  private def verifyConsumption(spark: SparkSession, pair: Pair, value: Consumption): Unit = {
    require(value.pair == pair.token, "Consumed child belongs to another pair")
    val input = recoverInput(spark, pair, value.input).getOrElse {
      throw new IllegalStateException("Consumed child has no input journal")
    }
    require(value.childVersion >= input.childVersion, "Consumed child precedes its input operation")
    val log  = DeltaLog.forTable(spark, new Path(pair.child.path))
    val head = log.update()
    require(
      head.version >= value.childVersion && head.metadata.id == pair.child.tableId,
      "Consumed child changed identity"
    )
    val snapshot = log.getSnapshotAt(value.childVersion)
    require(
      snapshot.metadata.id == pair.child.tableId &&
        snapshot.metadata.configuration.get(PairKey).contains(pair.token),
      "Consumed child version is not owned by this pair"
    )
  }

  /** Seal the exact published child state before a parent write. The parent commits the returned token with its rows. */
  def recordConsumption(spark: SparkSession, pair: Pair, value: Consumption): String = {
    val bytes = consumptionBytes(value)
    val token = consumptionToken(value)
    val path  = consumptionPath(spark, pair, token)
    verifyConsumption(spark, pair, value)
    val fs = path.getFileSystem(spark.sessionState.newHadoopConf())
    if (!fs.exists(path)) StreamingTableMetadata.writeNewAtomically(fs, path, bytes)
    require(matches(spark, path, bytes), "Consumed child receipt differs")
    token
  }

  def recoverConsumption(
      spark: SparkSession,
      pair: Pair,
      token: String,
      checkRetention: Long => Unit = _ => ()
  ): Consumption = {
    val path = consumptionPath(spark, pair, token)
    val fs   = path.getFileSystem(spark.sessionState.newHadoopConf())
    require(fs.getFileStatus(path).getLen <= MaxPairBytes, "Oversized consumed child receipt")
    val in = json.getFactory.createParser(fs.open(path): java.io.InputStream)
    val node =
      try {
        val value = json.readTree[JsonNode](in)
        require(in.nextToken() == null, "Trailing consumed child receipt content")
        value
      } finally in.close()
    require(
      node != null && node.isArray && node.size() == 5 && (0 until 5).forall(i => node.get(i).isTextual) &&
        node.get(0).asText() == "consumed-v1",
      "Invalid consumed child receipt"
    )
    val value = Consumption(
      node.get(1).asText(),
      node.get(2).asText(),
      node.get(3).asText().toLong,
      node.get(4).asText()
    )
    require(
      consumptionToken(value) == token && matches(spark, path, consumptionBytes(value)),
      "Consumed child receipt changed"
    )
    checkRetention(value.childVersion)
    verifyConsumption(spark, pair, value)
    value
  }

  /** Replace only the clock layer, committing its exact child receipt with the row actions. */
  def refreshParent(spark: SparkSession, pair: Pair, token: String, rows: DataFrame): Long = {
    val consumed = recoverConsumption(spark, pair, token)
    val input    = recoverInput(spark, pair, consumed.input).get
    require(input.parentVersion >= 0L, "Parent refresh has no committed baseline")
    val log  = DeltaLog.forTable(spark, new Path(pair.parent.path))
    val head = log.update()
    require(
      head.metadata.id == pair.parent.tableId && head.metadata.configuration.get(PairKey).contains(pair.token),
      "Parent refresh changed generation"
    )
    if (head.version > input.parentVersion) {
      val committed = log.getSnapshotAt(input.parentVersion + 1L)
      require(
        committed.metadata.id == pair.parent.tableId && committed.metadata.configuration
          .get(ConsumedKey)
          .contains(token) &&
          DeltaInputRefresh.provesMaintenance(log, committed.version, head),
        "Parent advanced without this child receipt"
      )
      return committed.version
    }
    val version = log.withNewTransaction(None) { txn =>
      require(
        txn.snapshot.version == input.parentVersion && txn.metadata == head.metadata,
        "Parent changed before write"
      )
      txn.readWholeTable()
      txn.updateMetadata(txn.metadata.copy(configuration = txn.metadata.configuration.updated(ConsumedKey, token)))
      val options = new DeltaOptions(
        Map(
          "replaceWhere" -> "true",
          "userMetadata" -> DeltaCommitClassifier.tagged(spark, DeltaCommitClassifier.WindowCdfCommit)
        ),
        spark.sessionState.conf
      )
      val data = WriteIntoDelta(log, SaveMode.Overwrite, options, Nil, Map.empty, rows)
        .writeAndReturnCommitData(txn, spark)
      require(txn.metadata.configuration.get(ConsumedKey).contains(token), "Parent write discarded its child receipt")
      txn.commit(
        data.actions,
        DeltaOperations
          .Write(SaveMode.Overwrite, Some(txn.metadata.partitionColumns), Some("true"), options.userMetadata),
        data.stringTags
      )
    }
    require(version == input.parentVersion + 1L, "Parent committed outside its reserved version")
    spark.catalog.refreshByPath(pair.parent.path)
    version
  }

  private def pairPath(spark: SparkSession, token: String): Path = {
    require(UUID.fromString(token).toString == token, "Invalid CREATE pair token")
    new Path(LakehouseRoots.workRoot(spark), s"_ivm/create-reservations/pairs/$token")
  }

  private def pairBytes(spark: SparkSession, pair: Pair): Array[Byte] = {
    val owner   = OpenIvmStateSync.publicationBinding(spark)
    val members = Seq(pair.parent, pair.child)
    require(pair.binding.nonEmpty, "Missing CREATE pair binding")
    members.foreach { member =>
      require(
        member.path == StreamingTableMetadata.normalizePath(spark, member.path) &&
          UUID.fromString(member.tableId).toString == member.tableId &&
          UUID.fromString(member.writeToken).toString == member.writeToken,
        "Invalid CREATE pair member"
      )
    }
    require(
      members.map(_.tableId).distinct.size == 2 && members.map(_.writeToken).distinct.size == 2 &&
        pair.parent.path != pair.child.path &&
        !pair.parent.path.startsWith(pair.child.path.stripSuffix("/") + "/") &&
        !pair.child.path.startsWith(pair.parent.path.stripSuffix("/") + "/"),
      "CREATE pair members must have disjoint paths and identities"
    )
    val bytes = json.writeValueAsBytes(
      Array(
        Array(
          "pair-v1",
          pair.token,
          pair.binding,
          FeatureGate.catalogBackend(spark),
          owner.destination.getOrElse(owner.localRoot),
          owner.guarded.toString
        ),
        Array(pair.parent.path, pair.parent.tableId, pair.parent.writeToken),
        Array(pair.child.path, pair.child.tableId, pair.child.writeToken)
      )
    )
    require(bytes.length <= MaxPairBytes, "Oversized CREATE pair reservation")
    bytes
  }

  /** Reserves both physical identities before either member writes. The caller must journal the returned token;
    * recovery loads that reservation instead of allocating a new child for an already written parent.
    */
  def reservePair(
      spark: SparkSession,
      binding: String,
      parentPath: String,
      childPath: String,
      beforePersist: Pair => Unit = _ => ()
  ): Pair = {
    def member(path: String): Member =
      Member(StreamingTableMetadata.normalizePath(spark, path), UUID.randomUUID().toString, UUID.randomUUID().toString)
    val pair  = Pair(UUID.randomUUID().toString, binding, member(parentPath), member(childPath))
    val bytes = pairBytes(spark, pair)
    Seq(pair.parent, pair.child).foreach { member =>
      val log = DeltaLog.forTable(spark, new Path(member.path))
      require(log.update().version == -1L && emptyTarget(spark, log.dataPath), "CREATE pair requires empty targets")
    }
    beforePersist(pair)
    val path = pairPath(spark, pair.token)
    StreamingTableMetadata.writeNewAtomically(path.getFileSystem(spark.sessionState.newHadoopConf()), path, bytes)
    pair
  }

  def pairReservationMatches(spark: SparkSession, pair: Pair): Boolean = {
    val path = pairPath(spark, pair.token)
    val fs   = path.getFileSystem(spark.sessionState.newHadoopConf())
    if (!fs.exists(path)) false
    else {
      require(matches(spark, path, pairBytes(spark, pair)), "CREATE pair reservation changed")
      true
    }
  }

  def recoverPair(
      spark: SparkSession,
      token: String,
      binding: String,
      parentPath: String,
      childPath: String
  ): Pair = {
    val pair = readPair(spark, pairPath(spark, token), binding, parentPath, childPath)
    require(pair.token == token, "CREATE pair token changed")
    pair
  }

  def managedStagingRoot(spark: SparkSession, database: Option[String], parentPath: String): Option[Path] =
    LakehouseRoots.managedTablesRoot(spark, database).flatMap { root =>
      val tables = new Path(StreamingTableMetadata.normalizePath(spark, root))
      val parent = new Path(StreamingTableMetadata.normalizePath(spark, parentPath))
      val fs     = tables.getFileSystem(spark.sessionState.newHadoopConf())
      val inTables = Iterator
        .iterate(parent.getParent)(p => if (p == null) null else p.getParent)
        .takeWhile(_ != null)
        .contains(tables)
      if (
        tables.getName == "Tables" && tables.getParent != null && inTables &&
        Set("file", "abfs", "abfss")(fs.getScheme)
      ) Some(new Path(tables.getParent, "Files/_ivm-create-staging"))
      else None
    }

  private def discoveryPath(spark: SparkSession, parentPath: String, managedRoot: Option[Path]): Path =
    managedRoot.fold(new Path(parentPath, PairIntent)) { root =>
      val key = RewriteLineage.sha256Utf8(StreamingTableMetadata.normalizePath(spark, parentPath))
      new Path(root, s"_pairs/$key")
    }

  private def retirementDiscoveryPath(spark: SparkSession, parentPath: String): Path = {
    val key = RewriteLineage.sha256Utf8(StreamingTableMetadata.normalizePath(spark, parentPath))
    new Path(LakehouseRoots.workRoot(spark), s"_ivm/create-reservations/retiring/$key")
  }

  def retainRetirementDiscovery(spark: SparkSession, pair: Pair, database: Option[String]): Unit =
    if (managedStagingRoot(spark, database, pair.parent.path).isEmpty)
      RefreshMutex.withLock("hidden-pair:" + pair.parent.path) {
        require(
          recoverPair(spark, pair.token, pair.binding, pair.parent.path, pair.child.path) == pair &&
            loadUnmanagedDiscovery(spark, pair.parent.path).forall(_ == pair),
          "Unmanaged CREATE discovery belongs to another generation"
        )
        val path  = retirementDiscoveryPath(spark, pair.parent.path)
        val fs    = path.getFileSystem(spark.sessionState.newHadoopConf())
        val bytes = pairBytes(spark, pair)
        if (!fs.exists(path)) StreamingTableMetadata.writeNewAtomically(fs, path, bytes)
        require(
          loadDiscoveryAt(spark, pair.parent.path, path).contains(pair),
          "Unmanaged retirement discovery changed generation"
        )
      }

  def releaseEmptyParentDiscovery(spark: SparkSession, pair: Pair, database: Option[String]): Unit =
    if (managedStagingRoot(spark, database, pair.parent.path).isEmpty)
      RefreshMutex.withLock("hidden-pair:" + pair.parent.path) {
        require(
          emptyParentTarget(spark, pair) &&
            loadDiscoveryAt(spark, pair.parent.path, retirementDiscoveryPath(spark, pair.parent.path)).contains(pair),
          "Empty parent retirement requires authenticated retained discovery"
        )
        val path = new Path(pair.parent.path, PairIntent)
        val fs   = path.getFileSystem(spark.sessionState.newHadoopConf())
        if (fs.exists(path)) {
          require(
            loadDiscoveryAt(spark, pair.parent.path, path).contains(pair),
            "Unmanaged CREATE discovery belongs to another generation"
          )
          if (!fs.delete(path, false))
            throw new java.io.IOException(s"Cannot retire empty parent discovery at $path")
        }
      }

  def releaseRetirementDiscovery(spark: SparkSession, pair: Pair, database: Option[String]): Unit = {
    releaseManagedDiscovery(spark, pair, database)
    if (managedStagingRoot(spark, database, pair.parent.path).isEmpty)
      RefreshMutex.withLock("hidden-pair:" + pair.parent.path) {
        val path = retirementDiscoveryPath(spark, pair.parent.path)
        val fs   = path.getFileSystem(spark.sessionState.newHadoopConf())
        if (fs.exists(path)) {
          require(
            loadDiscoveryAt(spark, pair.parent.path, path).contains(pair),
            "Unmanaged retirement discovery changed generation"
          )
          if (!fs.delete(path, false))
            throw new java.io.IOException(s"Cannot retire unmanaged CREATE discovery at $path")
        }
      }
  }

  /** The lifecycle caller must prove retirement and hold the owner fence before releasing the name. */
  def releaseManagedDiscovery(spark: SparkSession, pair: Pair, database: Option[String]): Unit =
    RefreshMutex.withLock("hidden-pair:" + pair.parent.path) {
      managedStagingRoot(spark, database, pair.parent.path).foreach { root =>
        val path = discoveryPath(spark, pair.parent.path, Some(root))
        val fs   = path.getFileSystem(spark.sessionState.newHadoopConf())
        if (fs.exists(path)) {
          require(
            loadManagedDiscovery(spark, pair.parent.path, root).contains(pair),
            "Managed CREATE discovery belongs to another generation"
          )
          if (!fs.delete(path, false))
            throw new java.io.IOException(s"Cannot retire managed CREATE discovery at $path")
        }
      }
    }

  private def managedAttempt(root: Path, pair: Pair, attempt: String): Path = {
    require(UUID.fromString(attempt).toString == attempt, "Invalid managed CREATE attempt")
    new Path(root, s"${pair.parent.writeToken}-$attempt")
  }

  def newManagedAttempt(root: Path, pair: Pair): Path = managedAttempt(root, pair, UUID.randomUUID().toString)

  /** Publish discovery before either member writes. A managed parent must not create its final directory
    * until an atomic, no-overwrite promotion, so its discovery record lives outside Tables.
    */
  def reserveDiscoverablePair(
      spark: SparkSession,
      binding: String,
      parentPath: String,
      childPath: String,
      managedRoot: Option[Path] = None,
      beforePersist: Pair => Unit = _ => ()
  ): Pair =
    RefreshMutex.withLock("hidden-pair:" + StreamingTableMetadata.normalizePath(spark, parentPath)) {
      discoverPair(spark, binding, parentPath, childPath, managedRoot) match {
        case Some(pair) =>
          beforePersist(pair)
          pair
        case None =>
          val pair = reservePair(spark, binding, parentPath, childPath, beforePersist)
          val path = discoveryPath(spark, pair.parent.path, managedRoot)
          StreamingTableMetadata.writeNewAtomically(
            path.getFileSystem(spark.sessionState.newHadoopConf()),
            path,
            pairBytes(spark, pair)
          )
          pair
      }
    }

  def discoverPair(
      spark: SparkSession,
      binding: String,
      parentPath: String,
      childPath: String,
      managedRoot: Option[Path] = None
  ): Option[Pair] =
    managedRoot
      .fold(loadUnmanagedDiscovery(spark, parentPath))(root => loadManagedDiscovery(spark, parentPath, root))
      .map { pair =>
        require(
          pair.binding == binding &&
            pair.child.path == StreamingTableMetadata.normalizePath(spark, childPath),
          "CREATE pair declaration or owner changed"
        )
        pair
      }

  def loadManagedDiscovery(spark: SparkSession, parentPath: String, root: Path): Option[Pair] =
    loadDiscovery(spark, parentPath, Some(root))

  def loadUnmanagedDiscovery(spark: SparkSession, parentPath: String): Option[Pair] = {
    val local    = loadDiscovery(spark, parentPath, None)
    val retained = loadDiscoveryAt(spark, parentPath, retirementDiscoveryPath(spark, parentPath))
    require(local.isEmpty || retained.isEmpty || local == retained, "Unmanaged CREATE discovery changed generation")
    local.orElse(retained)
  }

  private def loadDiscovery(spark: SparkSession, parentPath: String, managedRoot: Option[Path]): Option[Pair] =
    loadDiscoveryAt(spark, parentPath, discoveryPath(spark, parentPath, managedRoot))

  private def loadDiscoveryAt(spark: SparkSession, parentPath: String, path: Path): Option[Pair] = {
    val fs = path.getFileSystem(spark.sessionState.newHadoopConf())
    if (!fs.exists(path)) None
    else {
      val pair = readPairFile(spark, path)
      require(
        pair.parent.path == StreamingTableMetadata.normalizePath(spark, parentPath) &&
          matches(spark, pairPath(spark, pair.token), pairBytes(spark, pair)),
        "Missing or different discoverable CREATE pair reservation"
      )
      Some(pair)
    }
  }

  private def readPair(
      spark: SparkSession,
      path: Path,
      binding: String,
      parentPath: String,
      childPath: String
  ): Pair = {
    val pair = readPairFile(spark, path)
    require(
      pair.binding == binding &&
        pair.parent.path == StreamingTableMetadata.normalizePath(spark, parentPath) &&
        pair.child.path == StreamingTableMetadata.normalizePath(spark, childPath),
      "CREATE pair declaration or owner changed"
    )
    pair
  }

  private def readPairFile(spark: SparkSession, path: Path): Pair = {
    val fs   = path.getFileSystem(spark.sessionState.newHadoopConf())
    val file = fs.getFileLinkStatus(path)
    require(file.isFile && !file.isSymlink && file.getLen <= MaxPairBytes, "Invalid CREATE pair reservation file")
    val in = json.getFactory.createParser(fs.open(path): java.io.InputStream)
    val saved =
      try {
        val node = json.readTree[JsonNode](in)
        require(in.nextToken() == null, "Trailing CREATE pair reservation content")
        node
      } finally in.close()
    require(
      saved != null && saved.isArray && saved.size() == 3 &&
        (0 until 3).forall(i => saved.get(i).isArray && saved.get(i).size() == (if (i == 0) 6 else 3)) &&
        (0 until 3).forall(i => (0 until saved.get(i).size()).forall(j => saved.get(i).get(j).isTextual)),
      "Invalid CREATE pair reservation"
    )
    def member(index: Int): Member =
      Member(saved.get(index).get(0).asText(), saved.get(index).get(1).asText(), saved.get(index).get(2).asText())
    val pair = Pair(saved.get(0).get(1).asText(), saved.get(0).get(2).asText(), member(1), member(2))
    require(matches(spark, path, pairBytes(spark, pair)), "CREATE pair declaration or owner changed")
    pair
  }

  private def receipt(spark: SparkSession, path: String, token: String): Path = {
    require(UUID.fromString(token).toString == token, "Invalid CREATE write token")
    val target = RewriteLineage.sha256Utf8(StreamingTableMetadata.normalizePath(spark, path))
    new Path(LakehouseRoots.workRoot(spark), s"_ivm/create-reservations/$target/$token")
  }

  private def seal(
      spark: SparkSession,
      binding: String,
      id: String,
      token: String,
      txnId: String,
      witness: Option[String]
  ): Array[Byte] = {
    val owner = OpenIvmStateSync.publicationBinding(spark)
    val fields = Seq(
      binding,
      id,
      token,
      txnId,
      witness.getOrElse(""),
      FeatureGate.catalogBackend(spark),
      owner.destination.getOrElse(owner.localRoot),
      owner.guarded.toString
    )
    RewriteLineage.sha256Utf8(fields.map(s => s"${s.length}:$s").mkString).getBytes(UTF_8)
  }

  private def filesPath(marker: Path) = new Path(marker.getParent, marker.getName + ".files")

  private val json = new ObjectMapper()

  // Bind the files that retirement may unlink. Delta may assign row IDs, default commit versions or tags when
  // committing. None identify a path, and this receipt must never authorize adoption of rows.
  private def filesDigest(actions: Seq[Action]): Array[Byte] = {
    require(!actions.exists(_.isInstanceOf[RemoveFile]), "Reserved CREATE cannot remove files")
    val hashes = actions.collect { case add: AddFile =>
      require(add.deletionVector == null && add.dataChange, "Unexpected reserved CREATE file action")
      val fields = Array(
        Array(add.path, add.size.toString, add.modificationTime.toString, add.stats),
        add.partitionValues.toArray.sortBy(_._1).flatMap { case (k, v) => Array(k, v) }
      )
      RewriteLineage.sha256Utf8(json.writeValueAsString(fields))
    }
    RewriteLineage.sha256Utf8(hashes.sorted.mkString).getBytes(UTF_8)
  }

  /** A failed Delta write can create its log directories before producing even one file. Reuse only those
    * empty directories; the next transaction creates version zero without removing anything there.
    */
  def emptyTarget(spark: SparkSession, root: Path): Boolean = {
    emptyTarget(spark, root, Map.empty)
  }

  def emptyParentTarget(spark: SparkSession, pair: Pair): Boolean = {
    require(matches(spark, pairPath(spark, pair.token), pairBytes(spark, pair)), "Missing CREATE pair reservation")
    emptyTarget(spark, new Path(pair.parent.path), Map(PairIntent -> pairBytes(spark, pair)))
  }

  private def emptyTarget(spark: SparkSession, root: Path, allowed: Map[String, Array[Byte]]): Boolean = {
    val fs                       = root.getFileSystem(spark.sessionState.newHadoopConf())
    def dir(path: Path): Boolean = fs.getFileLinkStatus(path).isDirectory && !fs.getFileLinkStatus(path).isSymlink
    !fs.exists(root) || (dir(root) && fs.listStatus(root).forall { entry =>
      val log = entry.getPath
      val marker = allowed.get(log.getName).exists { bytes =>
        val file = fs.getFileLinkStatus(log)
        file.isFile && !file.isSymlink && matches(spark, log, bytes)
      }
      marker || (log.getName == "_delta_log" && dir(log) && fs.listStatus(log).forall { child =>
        val path = child.getPath
        Set("_commits", "_staged_commits")(path.getName) && dir(path) && fs.listStatus(path).isEmpty
      })
    })
  }

  private def matches(spark: SparkSession, marker: Path, expected: Array[Byte]): Boolean = {
    val fs = marker.getFileSystem(spark.sessionState.newHadoopConf())
    if (!fs.exists(marker) || fs.getFileStatus(marker).getLen != expected.length) false
    else {
      val in = fs.open(marker)
      try {
        val content = new Array[Byte](expected.length)
        in.readFully(content)
        in.read() == -1 && java.util.Arrays.equals(content, expected)
      } finally in.close()
    }
  }

  def write(
      spark: SparkSession,
      path: String,
      rows: DataFrame,
      properties: Map[String, String],
      partitions: Seq[String],
      clusters: Seq[String],
      required: Set[String],
      binding: String,
      witnessBinding: String,
      pair: Option[Pair] = None,
      consumed: Option[String] = None,
      managedRoot: Option[Path] = None
  ): DataFrame = {
    val log   = DeltaLog.forTable(spark, new Path(path))
    val base  = log.update()
    val token = properties(CreateCommitReceipt.TokenKey)
    managedRoot.foreach { root =>
      val group  = pair.getOrElse(throw new IllegalArgumentException("Managed staging requires a reserved pair"))
      val prefix = group.parent.writeToken + "-"
      val name   = log.dataPath.getName
      require(name.startsWith(prefix), "Invalid managed CREATE staging path")
      val id = name.stripPrefix(prefix)
      require(
        StreamingTableMetadata.normalizePath(spark, managedAttempt(root, group, id).toString) ==
          StreamingTableMetadata.normalizePath(spark, path) &&
          discoverPair(spark, group.binding, group.parent.path, group.child.path, Some(root)).contains(group),
        "Missing managed CREATE discovery or invalid staging path"
      )
    }
    val reserved = pair.map { group =>
      require(group.binding == binding, "CREATE pair binding differs")
      require(matches(spark, pairPath(spark, group.token), pairBytes(spark, group)), "Missing CREATE pair reservation")
      val normalized = StreamingTableMetadata.normalizePath(spark, path)
      val member =
        if (managedRoot.nonEmpty) group.parent
        else
          Seq(group.parent, group.child)
            .find(_.path == normalized)
            .getOrElse(throw new IllegalArgumentException("Target is not a CREATE pair member"))
      require(member.writeToken == token, "CREATE pair write token differs")
      member
    }
    val allowed = pair
      .filter(group => managedRoot.isEmpty && reserved.contains(group.parent))
      .map(group => Map(PairIntent -> pairBytes(spark, group)))
      .getOrElse(Map.empty[String, Array[Byte]])
    require(
      base.version == -1L && emptyTarget(spark, log.dataPath, allowed),
      "Reserved CREATE requires an empty target"
    )
    require(
      !properties.contains(PairKey) && !properties.contains(ConsumedKey),
      "Reserved CREATE pair property"
    )
    consumed.foreach { token =>
      val group = pair.getOrElse(throw new IllegalArgumentException("Consumed child requires a reserved pair"))
      require(reserved.contains(group.parent), "Only the parent can consume a hidden child")
      recoverConsumption(spark, group, token)
    }
    val id       = reserved.map(_.tableId).getOrElse(UUID.randomUUID().toString)
    val intent   = receipt(spark, path, token)
    val intentFs = intent.getFileSystem(spark.sessionState.newHadoopConf())
    val witness = properties
      .get(StreamingDependencyWitness.CreateKey)
      .map(nonce => RewriteLineage.sha256Utf8(s"$witnessBinding\n$nonce"))
    val witnessPath = if (managedRoot.nonEmpty) pair.get.parent.path else path
    require(
      StreamingDependencyWitness.pendingMaterializedReceipt(spark, witnessPath) == witness,
      "Reserved CREATE witness differs"
    )
    val session = spark
    val txn = new OptimisticTransaction(log, None, base) {
      override def updateMetadata(proposedNewMetadata: Metadata, ignoreDefaultProperties: Boolean): Unit = {
        val schema = StructType(
          proposedNewMetadata.schema.fields.map(f => if (required(f.name)) f.copy(nullable = false) else f)
        )
        super.updateMetadata(proposedNewMetadata.copy(id = id, schemaString = schema.json), ignoreDefaultProperties)
        require(
          metadata.id == id && metadata.configuration.get(Key).contains(binding),
          "Delta did not reserve CREATE generation"
        )
        StreamingTableMetadata.writeNewAtomically(
          intentFs,
          intent,
          seal(session, binding, id, token, txnId, witness)
        )
      }
    }
    if (partitions.nonEmpty || clusters.nonEmpty)
      StreamingTableMetadata.validateDestinationLayout(rows.schema, partitions, clusters.map(Seq(_)), properties, spark)
    val spec =
      if (clusters.isEmpty) None
      else Some(ClusterBySpec(clusters.map(c => Expressions.column(s"`${c.replace("`", "``")}`"))))
    val configured = DeltaConfigs.validateConfigurations(
      properties.updated(Key, binding) ++ pair.map(group => PairKey -> group.token) ++ consumed.map(ConsumedKey -> _)
    )
    val props =
      if (spec.nonEmpty) configured ++ ClusteredTableUtils.getTableFeatureProperties(configured) else configured
    val mode    = SaveMode.ErrorIfExists
    val options = new DeltaOptions(Map.empty[String, String], spark.sessionState.conf)
    val writer  = WriteIntoDelta(log, mode, options, partitions, props, rows)
    val data    = writer.writeAndReturnCommitData(txn, spark, spec)
    require(txn.metadata.id == id && txn.readVersion == -1L, "Reserved CREATE lost its transaction")
    val planned = filesPath(receipt(spark, path, token))
    StreamingTableMetadata.writeNewAtomically(
      planned.getFileSystem(spark.sessionState.newHadoopConf()),
      planned,
      filesDigest(data.actions)
    )
    val version = txn.commit(
      data.actions,
      DeltaOperations.CreateTable(txn.metadata, isManaged = false, asSelect = true),
      data.stringTags
    )
    require(version == 0L, "Reserved CREATE did not initialize its own Delta generation")
    rows
  }

  private def checksumOwned(spark: SparkSession, path: Path, id: String, txnId: String): Boolean = {
    val fs = path.getFileSystem(spark.sessionState.newHadoopConf())
    if (!fs.exists(path)) return true
    val in = json.getFactory.createParser(fs.open(path): java.io.InputStream)
    try {
      var metadataId  = Option.empty[String]
      var transaction = Option.empty[String]
      require(in.nextToken() == JsonToken.START_OBJECT, "Unrecognized version-zero Delta checksum")
      while (in.nextToken() == JsonToken.FIELD_NAME) {
        val field = in.currentName()
        in.nextToken()
        field match {
          case "metadata" => metadataId = Some(json.readTree[JsonNode](in).path("id").asText())
          case "txnId"    => transaction = Option(in.getValueAsString)
          case _          => in.skipChildren()
        }
      }
      metadataId.contains(id) && transaction.forall(_ == txnId) && in.nextToken() == null
    } finally in.close()
  }

  def remove(
      spark: SparkSession,
      path: String,
      target: Snapshot,
      binding: String,
      preservePairIntent: Option[Pair] = None
  ): Unit = {
    val properties = target.metadata.configuration
    require(target.version == 0L && properties.contains(Key), "Reserved CREATE generation changed")
    val token    = properties(CreateCommitReceipt.TokenKey)
    val original = CreateCommitReceipt.read(spark, path, token)
    require(original.tableId == target.metadata.id && original.commits.size == 1, "Reserved CREATE log changed")
    val (version, actions) = target.deltaLog.getChanges(0L, failOnDataLoss = true).next()
    require(version == 0L, "Missing reserved CREATE commit")
    val txns = actions.collect { case info: CommitInfo => info.txnId }.flatten
    require(txns.size == 1, "Missing reserved CREATE transaction identity")
    val marker  = receipt(spark, path, token)
    val witness = StreamingDependencyWitness.pendingMaterializedReceipt(spark, path)
    require(
      properties.get(Key).contains(binding) && matches(
        spark,
        marker,
        seal(spark, binding, original.tableId, token, txns.head, witness)
      ),
      "Missing reserved CREATE intent, or its declaration or generation differs"
    )
    require(matches(spark, filesPath(marker), filesDigest(actions)), "Reserved CREATE files changed")
    val root = target.deltaLog.dataPath
    val fs   = root.getFileSystem(spark.sessionState.newHadoopConf())
    require(!fs.getFileLinkStatus(root).isSymlink, "Reserved CREATE path is a symlink")
    val preserved = preservePairIntent.map { pair =>
      val bytes  = pairBytes(spark, pair)
      val intent = new Path(root, PairIntent)
      require(
        pair.binding == binding && pair.parent.path == StreamingTableMetadata.normalizePath(spark, path) &&
          pair.parent.tableId == target.metadata.id && pair.parent.writeToken == token &&
          properties.get(PairKey).contains(pair.token) &&
          matches(spark, pairPath(spark, pair.token), bytes) && matches(spark, intent, bytes),
        "Reserved parent CREATE intent changed"
      )
      intent -> bytes
    }.toMap
    val log = new Path(root, "_delta_log")
    val files = actions.collect { case add: AddFile =>
      val relative = new Path(new java.net.URI(add.path))
      require(
        !relative.isAbsolute && relative.toUri.getScheme == null && !relative.toUri.getPath.split("/").contains(".."),
        "Reserved CREATE has a non-local data file"
      )
      new Path(root, relative) -> add
    }.toMap
    val crc = new Path(log, "00000000000000000000.crc")
    require(checksumOwned(spark, crc, original.tableId, txns.head), "Foreign version-zero Delta checksum")
    val known = files.keySet ++ Set(new Path(log, "00000000000000000000.json"), crc) ++ preserved.keySet
    val dirs =
      known.flatMap(file => Iterator.iterate(file.getParent)(_.getParent).takeWhile(p => p != null && p != root)) ++
        Set(new Path(log, "_commits"), new Path(log, "_staged_commits"))
    def verifyDirectory(dir: Path): Unit = fs.listStatus(dir).foreach { status =>
      val child = status.getPath
      require(
        !fs.getFileLinkStatus(child).isSymlink && (if (status.isDirectory) dirs(child)
                                                   else status.isFile && known(child)),
        s"Unmarked file or directory at $child; keeping reserved CREATE"
      )
      require(
        files.get(child).forall(add => add.size == status.getLen && add.modificationTime == status.getModificationTime),
        s"Reserved CREATE data file changed at $child"
      )
      if (status.isDirectory) verifyDirectory(child)
    }
    verifyDirectory(root)
    CreateCommitReceipt.verify(spark, path, token, original)
    require(preserved.forall { case (file, bytes) => matches(spark, file, bytes) }, "Reserved parent intent changed")
    // Never recursively remove a directory: an unrelated file arriving after inventory is not part of this CREATE.
    def unlink(file: Path): Unit = if (fs.exists(file) && !fs.delete(file, false))
      throw new java.io.IOException(s"Could not retire reserved CREATE file $file")
    val first = new Path(log, "00000000000000000000.json")
    (known -- preserved.keySet - first).foreach(unlink)
    dirs.filterNot(_ == log).toSeq.sortBy(dir => -dir.depth()).foreach(unlink)
    CreateCommitReceipt.verify(spark, path, token, original)
    unlink(first)
    unlink(log)
    if (preserved.isEmpty) unlink(root)
    DeltaLog.invalidateCache(spark, root)
    if (witness.nonEmpty) {
      require(
        StreamingDependencyWitness.pendingMaterializedReceipt(spark, path) == witness,
        "Reserved CREATE witness changed"
      )
      StreamingDependencyWitness.discardMaterializedCreate(spark, path)
    }
    retire(spark, path, token)
  }

  def retire(spark: SparkSession, path: String, token: String): Unit = {
    val file = receipt(spark, path, token)
    val fs   = file.getFileSystem(spark.sessionState.newHadoopConf())
    Seq(filesPath(file), file).foreach { entry =>
      if (fs.exists(entry) && !fs.delete(entry, false))
        throw new java.io.IOException(s"Cannot retire CREATE reservation at $entry")
    }
  }
}
