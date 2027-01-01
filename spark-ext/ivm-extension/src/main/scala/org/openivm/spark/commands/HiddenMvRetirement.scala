package org.openivm.spark.commands

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{
  LakehouseRoots,
  LifecycleDeadline,
  LifecycleDeadlineContext,
  MvCatalog,
  MvMetadata,
  SessionCatalogLookup
}
import org.openivm.spark.streaming.{StreamingLifecycleSettings, StreamingTableMetadata}

/** Retires the child first, retaining the parent row as the recovery anchor until both member cleanups finish. */
private[commands] object HiddenMvRetirement {
  private val json                               = new ObjectMapper()
  private val cleaning                           = new ThreadLocal[HiddenMvTarget.Target]
  @volatile private var boundary: String => Unit = null

  def withBoundary[A](hook: String => Unit)(body: => A): A = synchronized {
    val previous = boundary
    boundary = hook
    try body
    finally boundary = previous
  }

  private def step(value: String): Unit = {
    val hook = boundary
    if (hook != null) hook(value)
  }

  def permitsRetired(target: HiddenMvTarget.Target): Boolean =
    Option(cleaning.get()).exists(t => t.owner == target.owner && t.name == target.name && t.pair == target.pair)

  def target(spark: SparkSession, meta: MvMetadata): HiddenMvTarget.Target = {
    require(!meta.properties.contains(HiddenMvTarget.OwnerKey), "Nested hidden pairs cannot be retired")
    val child = spark.sessionState.sqlParser.parseTableIdentifier(meta.properties(HiddenMvParent.ChildKey))
    val pair = ReservedCreate.recoverPair(
      spark,
      meta.properties(HiddenMvParent.PairKey),
      meta.properties(HiddenMvParent.BindingKey),
      meta.location,
      meta.properties(HiddenMvParent.ChildPathKey)
    )
    require(
      child.database.nonEmpty && child != meta.name &&
        meta.properties.get(MvMetadata.TargetDeltaTableIdKey).contains(pair.parent.tableId),
      "Hidden parent retirement changed its reserved identity"
    )
    HiddenMvTarget.Target(meta.name, child, pair)
  }

  private def path(spark: SparkSession, pair: ReservedCreate.Pair): Path =
    new Path(LakehouseRoots.workRoot(spark), s"_ivm/create-reservations/pairs/${pair.token}.retired")

  private def read(spark: SparkSession, pair: ReservedCreate.Pair): Option[Vector[String]] = {
    val marker = path(spark, pair)
    val fs     = marker.getFileSystem(spark.sessionState.newHadoopConf())
    if (!fs.exists(marker)) return None
    val status = fs.getFileLinkStatus(marker)
    require(status.isFile && !status.isSymlink && status.getLen <= 65536, "Invalid hidden pair retirement")
    val parser = json.getFactory.createParser(fs.open(marker): java.io.InputStream)
    val node =
      try {
        val value = json.readTree[JsonNode](parser)
        require(parser.nextToken() == null, "Trailing hidden pair retirement content")
        value
      } finally parser.close()
    require(
      node != null && node.isArray && node.size() == 8 && (0 until 8).forall(i => node.get(i).isTextual),
      "Invalid hidden pair retirement"
    )
    val fields = (0 until 8).map(i => node.get(i).asText()).toVector
    require(
      fields(1) == pair.token && fields(4).nonEmpty &&
        (if (fields(0) == "reserved-v1") fields(2).isEmpty && fields(3).isEmpty && fields(5).isEmpty
         else fields(0) == "retired-v1" && fields(2).nonEmpty && fields(3).nonEmpty && fields(5).nonEmpty) &&
        fields(6) == pair.parent.tableId && fields(7) == pair.child.tableId,
      "Hidden pair retirement changed its reserved identities"
    )
    Some(fields)
  }

  def requireLive(spark: SparkSession, pair: ReservedCreate.Pair): Unit =
    require(read(spark, pair).isEmpty, "Hidden pair is retired; retry DROP before creating a new generation")

  private def validateChild(spark: SparkSession, target: HiddenMvTarget.Target, meta: MvMetadata): Unit = {
    require(
      meta.name == target.name && !meta.properties.contains(HiddenMvParent.PairKey) &&
        target.properties.forall { case (key, value) => meta.properties.get(key).contains(value) } &&
        StreamingTableMetadata.normalizePath(spark, meta.location) == target.pair.child.path &&
        meta.properties.get(MvMetadata.TargetDeltaTableIdKey).contains(target.pair.child.tableId),
      "Hidden child retirement changed its reserved identity"
    )
    val head = DeltaLog.forTable(spark, new Path(meta.location)).update()
    require(
      head.version < 0L || (head.metadata.id == target.pair.child.tableId &&
        head.metadata.configuration.get(ReservedCreate.PairKey).contains(target.pair.token)),
      "Hidden child was replaced before retirement"
    )
  }

  private def memberMatches(
      spark: SparkSession,
      member: ReservedCreate.Member,
      pair: ReservedCreate.Pair,
      reserved: Boolean
  ): Boolean = {
    val path = new Path(member.path)
    val log  = DeltaLog.forTable(spark, path)
    val head = log.update()
    if (head.version < 0L) {
      reserved || ReservedCreate.emptyTarget(spark, path)
    } else
      reserved && head.metadata.id == member.tableId &&
      head.metadata.configuration.get(ReservedCreate.PairKey).contains(pair.token)
  }

  /** Removes an unpublished replacement pair while its owning replacement journal remains the recovery anchor. */
  def discardStagedReplacement(spark: SparkSession, generation: MaterializedViewReplacement.PairGeneration): Unit = {
    val pair     = generation.pair
    val target   = HiddenMvTarget.Target(generation.owner, generation.name, pair)
    val reserved = ReservedCreate.pairReservationMatches(spark, pair)
    require(
      memberMatches(spark, pair.parent, pair, reserved) && memberMatches(spark, pair.child, pair, reserved),
      "Staged hidden pair changed its reserved identities"
    )
    val child = MvCatalog.lookupStored(spark, target.name)
    child.foreach(validateChild(spark, target, _))
    child match {
      case Some(meta) =>
        withChild(spark, target, pair.token) {
          MaterializedViewLifecycle.dropOne(spark, target.name, meta, pair.token)
        }
      case None =>
        require(
          !SessionCatalogLookup.tableExists(spark, target.name),
          "Unpublished hidden child has an unjournaled catalog registration"
        )
    }
    require(
      MvCatalog.lookupStored(spark, target.name).isEmpty && absent(spark, pair.child.path),
      "Staged hidden child cleanup is incomplete"
    )
    ReservedCreate.releaseManagedDiscovery(spark, pair, generation.owner.database)
  }

  private def beginReplacement(
      spark: SparkSession,
      target: HiddenMvTarget.Target,
      generation: MaterializedViewReplacement.PairGeneration
  ): Unit = {
    val saved = read(spark, target.pair)
    val child = MvCatalog.lookupStored(spark, target.name)
    child.foreach(validateChild(spark, target, _))
    val childIdentity = child.map(MvCatalog.mvIdentity).orElse(saved.map(_(3))).getOrElse(generation.childIdentity)
    require(childIdentity == generation.childIdentity, "Replaced hidden child identity changed")
    val fields = Vector(
      "retired-v1",
      target.pair.token,
      generation.ownerIdentity,
      childIdentity,
      target.owner.quotedString,
      target.name.quotedString,
      target.pair.parent.tableId,
      target.pair.child.tableId
    )
    ReservedCreate.retainRetirementDiscovery(spark, target.pair, target.owner.database)
    if (saved.isEmpty) {
      val marker = path(spark, target.pair)
      StreamingTableMetadata.writeNewAtomically(
        marker.getFileSystem(spark.sessionState.newHadoopConf()),
        marker,
        json.writeValueAsBytes(fields.toArray)
      )
    }
    require(read(spark, target.pair).contains(fields), "Replaced hidden pair retirement changed generation")
  }

  /** Retires the old child after the replacement metadata has committed and generic parent data cleanup has run. */
  def retireReplacedPair(
      spark: SparkSession,
      generation: MaterializedViewReplacement.PairGeneration,
      currentOwner: MvMetadata
  ): Unit = {
    val target = HiddenMvTarget.Target(generation.owner, generation.name, generation.pair)
    require(
      MvCatalog.qualifiedName(spark, currentOwner.name) == MvCatalog.qualifiedName(spark, target.owner) &&
        MvCatalog.mvIdentity(currentOwner) != generation.ownerIdentity &&
        MvCommandHelper.mvLockKeys(spark, target.owner, None).exists(RefreshMutex.writeHeldByCurrentThread),
      "Replaced hidden pair retirement requires the committed owner lock"
    )
    ReservedCreate.recoverPair(
      spark,
      target.pair.token,
      target.pair.binding,
      target.pair.parent.path,
      target.pair.child.path
    )
    RefreshMutex.withLock("hidden-pair:" + target.pair.token) {
      beginReplacement(spark, target, generation)
      withChild(spark, target, target.pair.token) {
        MvCatalog.lookupStored(spark, target.name).foreach { child =>
          MaterializedViewLifecycle.dropOne(spark, target.name, child, target.pair.token)
        }
      }
      require(
        MvCatalog.lookupStored(spark, target.name).isEmpty && absent(spark, target.pair.parent.path) &&
          absent(spark, target.pair.child.path),
        "Replaced hidden pair retirement is incomplete"
      )
      requireRetired(spark, target.pair)
      ReservedCreate.releaseRetirementDiscovery(spark, target.pair, target.owner.database)
    }
  }

  private def begin(spark: SparkSession, target: HiddenMvTarget.Target, parent: MvMetadata): Unit = {
    val saved = read(spark, target.pair)
    val child = MvCatalog.lookupStored(spark, target.name)
    child.foreach(validateChild(spark, target, _))
    val childIdentity = child.map(MvCatalog.mvIdentity).orElse(saved.map(_(3))).getOrElse {
      throw new IllegalStateException("Hidden child disappeared before pair retirement")
    }
    val fields = Vector(
      "retired-v1",
      target.pair.token,
      MvCatalog.mvIdentity(parent),
      childIdentity,
      target.owner.quotedString,
      target.name.quotedString,
      target.pair.parent.tableId,
      target.pair.child.tableId
    )
    ReservedCreate.retainRetirementDiscovery(spark, target.pair, target.owner.database)
    if (saved.isEmpty) {
      val marker = path(spark, target.pair)
      StreamingTableMetadata.writeNewAtomically(
        marker.getFileSystem(spark.sessionState.newHadoopConf()),
        marker,
        json.writeValueAsBytes(fields.toArray)
      )
    }
    require(read(spark, target.pair).contains(fields), "Hidden pair retirement changed catalog generations")
    step("journal")
  }

  private def withGuard[A](spark: SparkSession, owned: HiddenMvTarget.Target, parent: MvMetadata)(body: => A): A = {
    require(HiddenMvTarget.owner(owned.owner).isEmpty, "Cannot retire a hidden pair during its own publication")
    require(
      MvCommandHelper.mvLockKeys(spark, owned.owner, Some(parent)).exists(RefreshMutex.writeHeldByCurrentThread),
      "Hidden pair retirement requires its owner lock"
    )
    RefreshMutex.withLock("hidden-pair:" + owned.pair.token)(body)
  }

  private def withChild[A](spark: SparkSession, owned: HiddenMvTarget.Target, operationId: String)(body: => A): A = {
    val deadline = LifecycleDeadline.start(
      StreamingLifecycleSettings.fromSpark(spark).lifecycleAdmissionTimeout,
      context = LifecycleDeadlineContext(
        phase = "hidden_child_retirement",
        operationId = Some(operationId),
        command = Some("drop"),
        targetRelation = Some(owned.name.quotedString)
      )
    )
    RefreshMutex.withLocks(
      MvCommandHelper.mvLockKeys(spark, owned.name, MvCatalog.lookupStored(spark, owned.name)),
      deadline
    ) {
      require(cleaning.get() == null, "Nested hidden pair retirement")
      cleaning.set(owned)
      try HiddenMvTarget(spark, owned)(body)
      finally cleaning.remove()
    }
  }

  private def absent(spark: SparkSession, location: String): Boolean = {
    val value = new Path(location)
    !value.getFileSystem(spark.sessionState.newHadoopConf()).exists(value)
  }

  private def discovery(spark: SparkSession, name: TableIdentifier): Option[ReservedCreate.Pair] = {
    val parentPath = MvCommandHelper.mvLocation(spark, name)
    ReservedCreate
      .managedStagingRoot(spark, name.database, parentPath)
      .fold(
        ReservedCreate.loadUnmanagedDiscovery(spark, parentPath)
      )(root => ReservedCreate.loadManagedDiscovery(spark, parentPath, root))
  }

  def requireDropAdmission(spark: SparkSession, name: TableIdentifier): Unit =
    discovery(spark, name).foreach { pair =>
      require(
        HiddenMvNames.read(spark, pair).isEmpty || read(spark, pair).nonEmpty ||
          MvCatalog.lookupStored(spark, name).exists(_.properties.get(HiddenMvParent.PairKey).contains(pair.token)),
        "HIDDEN_MATERIALIZED_VIEW_PENDING_CREATE: retry its original CREATE before DROP"
      )
    }

  def requireRetired(spark: SparkSession, pair: ReservedCreate.Pair): Unit = {
    ReservedCreate.recoverPair(spark, pair.token, pair.binding, pair.parent.path, pair.child.path)
    val fields = read(spark, pair).getOrElse(throw new IllegalStateException("Hidden pair has no retirement journal"))
    val owner  = spark.sessionState.sqlParser.parseTableIdentifier(fields(4))
    val registrationsGone =
      if (fields(0) == "reserved-v1")
        MvCatalog.lookupStored(spark, owner).isEmpty && HiddenMvNames.read(spark, pair).isEmpty
      else {
        val child = spark.sessionState.sqlParser.parseTableIdentifier(fields(5))
        MvCatalog.lookupStored(spark, owner).forall(m => MvCatalog.mvIdentity(m) != fields(2)) &&
        MvCatalog.lookupStored(spark, child).forall(m => MvCatalog.mvIdentity(m) != fields(3))
      }
    require(
      registrationsGone && absent(spark, pair.parent.path) && absent(spark, pair.child.path),
      "Hidden pair retirement is incomplete"
    )
  }

  private def requireUnexecuted(spark: SparkSession, pair: ReservedCreate.Pair, name: TableIdentifier): Unit = {
    require(
      HiddenMvNames.read(spark, pair).isEmpty &&
        MvCatalog.lookupStored(spark, name).isEmpty &&
        !MvCatalog.relationExists(spark, name.quotedString) &&
        !MvCatalog.relationExists(spark, MvCommandHelper.dataTableId(name).quotedString) &&
        ReservedCreate.emptyParentTarget(spark, pair) &&
        ReservedCreate.emptyTarget(spark, new Path(pair.child.path)),
      "Hidden pair has started member execution; retry its original declaration before DROP"
    )
  }

  private def removeEmptyMember(spark: SparkSession, member: ReservedCreate.Member): Unit = {
    val root = new Path(member.path)
    val fs   = root.getFileSystem(spark.sessionState.newHadoopConf())
    Seq(
      new Path(root, "_delta_log/_commits"),
      new Path(root, "_delta_log/_staged_commits"),
      new Path(root, "_delta_log"),
      root
    )
      .foreach { entry =>
        if (fs.exists(entry)) {
          val status = fs.getFileLinkStatus(entry)
          require(
            status.isDirectory && !status.isSymlink && fs.listStatus(entry).isEmpty,
            "Reserved member is not empty"
          )
          if (!fs.delete(entry, false))
            throw new java.io.IOException(s"Cannot retire empty reserved directory $entry")
        }
      }
    DeltaLog.invalidateCache(spark, root)
  }

  def releaseRetiredDiscovery(spark: SparkSession, name: TableIdentifier): Boolean = {
    discovery(spark, name).exists { reserved =>
      require(
        MvCommandHelper.mvLockKeys(spark, name, None).exists(RefreshMutex.writeHeldByCurrentThread),
        "Hidden pair discovery retirement requires its owner lock"
      )
      RefreshMutex.withLock("hidden-pair:" + reserved.token) {
        val fields = read(spark, reserved).getOrElse {
          requireUnexecuted(spark, reserved, name)
          ReservedCreate.retainRetirementDiscovery(spark, reserved, name.database)
          step("discovery-retained")
          val marker = path(spark, reserved)
          val value = Vector(
            "reserved-v1",
            reserved.token,
            "",
            "",
            name.quotedString,
            "",
            reserved.parent.tableId,
            reserved.child.tableId
          )
          StreamingTableMetadata.writeNewAtomically(
            marker.getFileSystem(spark.sessionState.newHadoopConf()),
            marker,
            json.writeValueAsBytes(value.toArray)
          )
          require(read(spark, reserved).contains(value), "Empty pair retirement changed generation")
          value
        }
        val owner = spark.sessionState.sqlParser.parseTableIdentifier(fields(4))
        require(
          MvCatalog.qualifiedName(spark, owner) == MvCatalog.qualifiedName(spark, name),
          "Hidden pair discovery belongs to a different owner"
        )
        if (fields(0) == "reserved-v1") {
          requireUnexecuted(spark, reserved, name)
          step("journal")
          removeEmptyMember(spark, reserved.child)
          step("child")
          ReservedCreate.releaseEmptyParentDiscovery(spark, reserved, name.database)
          step("parent-discovery")
          removeEmptyMember(spark, reserved.parent)
          step("parent")
        }
        requireRetired(spark, reserved)
        ReservedCreate.releaseRetirementDiscovery(spark, reserved, name.database)
        step("discovery")
        true
      }
    }
  }

  def drop(
      spark: SparkSession,
      name: TableIdentifier,
      meta: MvMetadata,
      operationId: String
  )(body: => Unit): Unit = {
    if (meta.properties.contains(HiddenMvParent.PairKey)) {
      val owned = target(spark, meta)
      withGuard(spark, owned, meta) {
        MvCatalog.withLifecycle(spark, name) {
          begin(spark, owned, meta)
          withChild(spark, owned, operationId) {
            MvCatalog.lookupStored(spark, owned.name).foreach { child =>
              MaterializedViewLifecycle.dropOne(spark, owned.name, child, operationId)
            }
          }
          require(
            MvCatalog.lookupStored(spark, owned.name).isEmpty && absent(spark, owned.pair.child.path),
            "Hidden child retirement is incomplete"
          )
          step("child")
          body
          step("parent")
          requireRetired(spark, owned.pair)
          ReservedCreate.releaseRetirementDiscovery(spark, owned.pair, owned.owner.database)
          step("discovery")
        }
      }
    } else if (meta.properties.contains(HiddenMvTarget.OwnerKey) && !HiddenMvTarget.bound(spark, name, meta)) {
      val owner = spark.sessionState.sqlParser.parseTableIdentifier(meta.properties(HiddenMvTarget.OwnerKey))
      val parent = MvCatalog.lookupStored(spark, owner).getOrElse {
        throw new IllegalStateException("Hidden child retirement lost its owning parent")
      }
      val owned = target(spark, parent)
      require(owned.name == meta.name, "Hidden child belongs to a different pair")
      withGuard(spark, owned, parent) {
        begin(spark, owned, parent)
        withChild(spark, owned, operationId)(body)
        step("child")
      }
    } else body
  }
}
