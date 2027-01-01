package org.openivm.spark.commands

import java.nio.charset.StandardCharsets.UTF_8
import java.util.UUID

import com.fasterxml.jackson.core.JsonToken
import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.{DataFrame, SaveMode, SparkSession}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.connector.expressions.Expressions
import org.apache.spark.sql.delta.{
  DeltaConfigs,
  DeltaLog,
  DeltaOperations,
  DeltaOptions,
  OpenIvmPrecommitTransaction,
  Snapshot
}
import org.apache.spark.sql.delta.actions.{Action, AddFile, CommitInfo, Metadata, RemoveFile}
import org.apache.spark.sql.delta.commands.WriteIntoDelta
import org.apache.spark.sql.delta.skipping.clustering.ClusteredTableUtils
import org.apache.spark.sql.delta.skipping.clustering.temp.ClusterBySpec
import org.apache.spark.sql.types.StructType
import org.openivm.spark.common.{FeatureGate, LakehouseRoots, RewriteLineage}
import org.openivm.spark.common.rocksdb.OpenIvmStateSync
import org.openivm.spark.streaming.{StreamingDependencyWitness, StreamingTableMetadata}

/** The declaration and the actual version-zero transaction are reserved before Delta writes any files.
  * The receipt lives outside the target and outside the driver's local catalog. It can authorize rebuilding,
  * never publishing the existing rows.
  */
private[commands] object ReservedCreate {
  val Key = "openivm.create.reservedGeneration"
  private val PreviousFiles = "openivm.create.unloggedInventory"

  private def directory(spark: SparkSession, path: String): Path = {
    val target = RewriteLineage.sha256Utf8(StreamingTableMetadata.normalizePath(spark, path))
    new Path(LakehouseRoots.workRoot(spark), s"_ivm/create-reservations/$target")
  }

  private def receipt(spark: SparkSession, path: String, token: String): Path = {
    require(UUID.fromString(token).toString == token, "Invalid CREATE write token")
    new Path(directory(spark, path), token)
  }

  private def attempt(spark: SparkSession, name: TableIdentifier, path: String): Path = {
    val owner = OpenIvmStateSync.publicationBinding(spark)
    val key = Array(
      DeltaInputPlan.mvKey(spark, name),
      FeatureGate.catalogBackend(spark),
      owner.destination.getOrElse(owner.localRoot),
      owner.guarded.toString
    )
    new Path(directory(spark, path), "first-" + RewriteLineage.sha256Utf8(json.writeValueAsString(key)))
  }

  def forgetAttempt(spark: SparkSession, name: TableIdentifier, path: String): Unit = {
    val marker = attempt(spark, name, path)
    val fs     = marker.getFileSystem(spark.sessionState.newHadoopConf())
    if (fs.exists(marker) && !fs.delete(marker, false))
      throw new java.io.IOException(s"Could not retire CREATE attempt at $marker")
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
  private def emptyScaffold(spark: SparkSession, root: Path, allowData: Boolean): Boolean = {
    val fs                       = root.getFileSystem(spark.sessionState.newHadoopConf())
    def dir(path: Path): Boolean = fs.getFileLinkStatus(path).isDirectory && !fs.getFileLinkStatus(path).isSymlink
    !fs.exists(root) || (dir(root) && fs.listStatus(root).forall { entry =>
      val log = entry.getPath
      if (log.getName != "_delta_log") allowData
      else dir(log) && fs.listStatus(log).forall { child =>
        val path = child.getPath
        Set("_commits", "_staged_commits")(path.getName) && dir(path) && fs.listStatus(path).isEmpty
      }
    })
  }

  // Only file metadata is inventoried. No uncommitted rows are read, adopted, moved or deleted.
  private def looseFiles(spark: SparkSession, root: Path, owned: Set[Path]): Map[Path, Array[String]] = {
    val fs = root.getFileSystem(spark.sessionState.newHadoopConf())
    def scan(dir: Path): Seq[(Path, Array[String])] = fs.listStatus(dir).toSeq.flatMap { entry =>
      val p = entry.getPath
      if (dir == root && p.getName == "_delta_log") Nil
      else {
        require(!fs.getFileLinkStatus(p).isSymlink, s"Unmarked skipped-input CREATE symlink: $p")
        if (entry.isDirectory) {
          require(!p.getName.startsWith("_") || p.getName.contains("="), s"Unmarked CREATE directory: $p")
          scan(p)
        } else if (owned(p)) Nil
        else {
          require(entry.isFile && p.getName.endsWith(".parquet"), s"Unmarked skipped-input CREATE file: $p")
          Seq(p -> Array(p.toString, entry.getLen.toString, entry.getModificationTime.toString))
        }
      }
    }
    scan(root).toMap
  }

  private def inventory(files: Map[Path, Array[String]]): String =
    RewriteLineage.sha256Utf8(json.writeValueAsString(files.values.toArray.sortBy(_(0))))

  def admissible(spark: SparkSession, name: TableIdentifier, path: String, declaration: => String): Boolean = {
    val root   = new Path(path)
    val marker = attempt(spark, name, path)
    val fs     = marker.getFileSystem(spark.sessionState.newHadoopConf())
    if (!fs.exists(marker)) emptyScaffold(spark, root, allowData = false)
    else matches(spark, marker, declaration.getBytes(UTF_8)) && emptyScaffold(spark, root, allowData = true)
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
      name: TableIdentifier,
      path: String,
      rows: DataFrame,
      properties: Map[String, String],
      partitions: Seq[String],
      clusters: Seq[String],
      required: Set[String],
      declaration: String,
      binding: String,
      witnessBinding: String,
      proof: Option[CreateRecoveryProof]
  ): DataFrame = {
    val log  = DeltaLog.forTable(spark, new Path(path))
    val base = log.update()
    require(
      base.version == -1L && admissible(spark, name, path, declaration),
      s"Unmarked skipped-input CREATE location: $path"
    )
    val marker   = attempt(spark, name, path)
    val markerFs = marker.getFileSystem(spark.sessionState.newHadoopConf())
    val retry    = markerFs.exists(marker)
    val previous =
      if (retry && !emptyScaffold(spark, log.dataPath, allowData = false))
        Some(inventory(looseFiles(spark, log.dataPath, Set.empty)))
      else None
    if (!retry) StreamingTableMetadata.writeNewAtomically(markerFs, marker, declaration.getBytes(UTF_8))
    val token    = properties(CreateCommitReceipt.TokenKey)
    val id       = UUID.randomUUID().toString
    val intent   = receipt(spark, path, token)
    val intentFs = intent.getFileSystem(spark.sessionState.newHadoopConf())
    val witness = properties
      .get(StreamingDependencyWitness.CreateKey)
      .map(nonce => RewriteLineage.sha256Utf8(s"$witnessBinding\n$nonce"))
    require(
      StreamingDependencyWitness.pendingMaterializedReceipt(spark, path) == witness,
      "Reserved CREATE witness differs"
    )
    val session = spark
    val txn = new OpenIvmPrecommitTransaction(log, None, base) {
      override protected def stageCommit(version: Long, actions: Seq[Action]): Unit =
        proof.foreach(_.stage(this, actions, token, version))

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
      properties.filterNot(_._1.equalsIgnoreCase(PreviousFiles)).updated(Key, binding) ++ previous.map(PreviousFiles -> _)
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

  def remove(spark: SparkSession, path: String, target: Snapshot, binding: String): Unit = {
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
    val preserved = properties.get(PreviousFiles).toSeq.flatMap { expected =>
      val loose = looseFiles(spark, root, files.keySet)
      require(inventory(loose) == expected, s"Unlogged files changed at $root; keeping reserved CREATE")
      loose.keys
    }.toSet
    val keepDirs = preserved.flatMap(file =>
      Iterator.iterate(file.getParent)(_.getParent).takeWhile(p => p != null && p != root))
    val known = files.keySet ++ Set(new Path(log, "00000000000000000000.json"), crc)
    val dirs =
      known.flatMap(file => Iterator.iterate(file.getParent)(_.getParent).takeWhile(p => p != null && p != root)) ++
        Set(new Path(log, "_commits"), new Path(log, "_staged_commits"))
    def verifyDirectory(dir: Path): Unit = fs.listStatus(dir).foreach { status =>
      val child = status.getPath
      require(
        !fs.getFileLinkStatus(child).isSymlink && (if (status.isDirectory) dirs(child) || keepDirs(child)
                                                   else status.isFile && (known(child) || preserved(child))),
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
    CreateRecoveryProof.retire(spark, path, original.tableId)
    // Never recursively remove a directory: an unrelated file arriving after inventory is not part of this CREATE.
    def unlink(file: Path): Unit = if (fs.exists(file) && !fs.delete(file, false))
      throw new java.io.IOException(s"Could not retire reserved CREATE file $file")
    val first = new Path(log, "00000000000000000000.json")
    (known - first).foreach(unlink)
    dirs.filterNot(dir => dir == log || keepDirs(dir)).toSeq.sortBy(dir => -dir.depth()).foreach(unlink)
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
