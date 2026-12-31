package org.openivm.spark.commands

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.analysis.UnresolvedRelation
import org.apache.spark.sql.catalyst.expressions.SubqueryExpression
import org.apache.spark.sql.delta.{DeltaLog, Snapshot}
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.openivm.spark.common.{
  CdfWatermarkCatalog,
  ChangeFeedMode,
  ChangeWatermark,
  FeatureGate,
  MvCatalog,
  MvMetadata
}
import org.openivm.spark.streaming.StreamingTableMetadata

/** An internal execution target has an OpenIVM state shard, but never a Spark catalog relation. */
private[commands] object HiddenMvTarget {
  val OwnerKey   = "_ivm_hidden_owner_v1"
  val PairKey    = "_ivm_hidden_pair_v1"
  val ReadSqlKey = "_ivm_hidden_read_sql_v1"

  final case class Target(
      owner: TableIdentifier,
      name: TableIdentifier,
      pair: ReservedCreate.Pair,
      inputCut: Option[CdfCreateSnapshots.Captured] = None,
      inputOperation: Option[String] = None,
      clockMicros: Option[Long] = None
  ) {
    def properties: Map[String, String] = Map(OwnerKey -> owner.unquotedString, PairKey -> pair.token)
  }

  private val scope      = new ThreadLocal[Target]
  private val ownerScope = new ThreadLocal[Target]

  private def same(a: TableIdentifier, b: TableIdentifier): Boolean =
    a.table == b.table && a.database == b.database && a.catalog == b.catalog

  def active(name: TableIdentifier): Option[Target] = Option(scope.get()).filter { target =>
    same(target.name, name) || same(MvCommandHelper.dataTableId(target.name), name)
  }

  def path(name: TableIdentifier): Option[String] = active(name).map(_.pair.child.path)

  def identifier(name: TableIdentifier): TableIdentifier =
    path(name).fold(name)(location => TableIdentifier(location, Some("delta")))

  def sql(name: TableIdentifier): Option[String] =
    path(name).map(location => s"`delta`.`${location.replace("`", "``")}`")

  def inputSnapshots(spark: SparkSession, sources: Seq[String]): Map[String, Snapshot] =
    Option(scope.get())
      .orElse(Option(ownerScope.get()))
      .flatMap(_.inputCut)
      .map { cut =>
        require(sources.forall(cut.versions.contains), "Hidden core reads outside its reserved input cut")
        cut.verify(spark)
        cut.sources
          .filter(source => sources.contains(source.name))
          .map { source =>
            val log      = DeltaLog.forTable(spark, new Path(source.dataPath))
            val snapshot = log.getSnapshotAt(source.version)
            require(snapshot.metadata.id == source.tableId, "Hidden core input changed generation")
            source.name -> snapshot
          }
          .toMap
      }
      .getOrElse(Map.empty)

  def requireAccess(
      spark: SparkSession,
      name: TableIdentifier,
      retiring: Boolean = false,
      automaticRefresh: Boolean = false
  ): Unit =
    MvCatalog.lookupForRelation(spark, name).foreach { meta =>
      val replacingCore = !retiring && !automaticRefresh &&
        active(name).exists(target => MaterializedViewReplacement.authorizesStagedCoreReplacement(spark, target, meta))
      if (meta.properties.contains(OwnerKey))
        require(
          bound(spark, name, meta) || replacingCore,
          "HIDDEN_MATERIALIZED_VIEW: operate on the owning materialized view"
        )
      meta.properties.get(HiddenMvParent.PairKey).foreach { pair =>
        if (retiring) HiddenMvRetirement.target(spark, meta)
        else
          require(
            HiddenMvParent.active(name).exists(_.target.pair.token == pair) ||
              (automaticRefresh && HiddenMvAdmission.automatic(meta)) || replacingCore,
            "HIDDEN_MATERIALIZED_VIEW_PAIR: lifecycle operation requires the owning pair protocol"
          )
      }
    }

  def requireProperties(name: TableIdentifier, properties: Map[String, String]): Unit = {
    val hidden = properties.filter { case (key, _) =>
      key.equalsIgnoreCase(OwnerKey) || key.equalsIgnoreCase(PairKey) || key.equalsIgnoreCase(ReadSqlKey)
    }
    require(
      hidden.isEmpty || active(name).exists(_.properties == hidden),
      "Reserved hidden materialized view properties"
    )
  }

  def bound(spark: SparkSession, name: TableIdentifier, meta: MvMetadata): Boolean =
    active(name).exists { target =>
      val child = target.pair.child
      target.properties.forall { case (key, value) => meta.properties.get(key).contains(value) } &&
      StreamingTableMetadata.normalizePath(spark, meta.location) == child.path &&
      meta.properties.get(MvMetadata.TargetDeltaTableIdKey).contains(child.tableId)
    }

  def owns(spark: SparkSession, name: TableIdentifier, meta: MvMetadata): Boolean =
    bound(spark, name, meta) && active(name).exists { target =>
      val child    = target.pair.child
      val snapshot = DeltaLog.forTable(spark, new Path(child.path)).update()
      snapshot.version >= 0L && snapshot.metadata.id == child.tableId &&
      snapshot.metadata.configuration.get(ReservedCreate.PairKey).contains(target.pair.token)
    }

  def rows(spark: SparkSession, name: TableIdentifier, version: Long): DataFrame = {
    val meta = MvCatalog.lookupStored(spark, name).getOrElse {
      throw new IllegalStateException("Hidden materialized view has no published state")
    }
    require(owns(spark, name, meta), "Hidden materialized view ownership changed")
    require(version >= 0L && version <= meta.lastVersion, "Hidden materialized view version is not published")
    snapshotRows(spark, active(name).get, meta, version)
  }

  /** Reads the child projection at an already-proven consumption version, without entering either execution scope. */
  def verificationRows(spark: SparkSession, target: Target, version: Long): DataFrame = {
    val meta = MvCatalog.lookupReadOnly(spark, target.name).getOrElse {
      throw new IllegalStateException("Hidden materialized view has no published output projection")
    }
    require(
      target.properties.forall { case (key, value) => meta.properties.get(key).contains(value) } &&
        StreamingTableMetadata.normalizePath(spark, meta.location) == target.pair.child.path &&
        meta.properties.get(MvMetadata.TargetDeltaTableIdKey).contains(target.pair.child.tableId),
      "Hidden materialized view output projection changed ownership"
    )
    snapshotRows(spark, target, meta, version)
  }

  private def snapshotRows(spark: SparkSession, target: Target, meta: MvMetadata, version: Long): DataFrame = {
    val raw = spark.read.format("delta").option("versionAsOf", version).load(target.pair.child.path)
    CdfCreateSnapshots.verifyRead(
      raw,
      target.name.unquotedString,
      target.pair.child.path,
      target.pair.child.tableId,
      version
    )
    meta.properties.get(ReadSqlKey) match {
      case None =>
        require(!meta.usesBackingDataTable, "Hidden materialized view has no recorded output projection")
        raw.select(
          raw.columns.toIndexedSeq.filterNot(_.startsWith("openivm_")).map(org.apache.spark.sql.functions.col): _*
        )
      case Some(text) =>
        val parsed = spark.sessionState.sqlParser.parseQuery(text)
        require(
          !parsed.exists(_.expressions.exists(SubqueryExpression.hasSubquery)),
          "Hidden materialized view output projection contains a subquery"
        )
        val relations = parsed.collect { case relation: UnresolvedRelation => relation }
        require(
          relations.size == 1 &&
            relations.head.multipartIdentifier == Seq("delta", target.pair.child.path),
          "Hidden materialized view output projection changed target"
        )
        StreamingDatasetAccess.ofRows(
          spark,
          parsed.transformDown { case _: UnresolvedRelation => raw.queryExecution.analyzed }
        )
    }
  }

  def consumption(spark: SparkSession, name: TableIdentifier, clockMicros: Long): String = {
    val target    = active(name).getOrElse(throw new IllegalStateException("No active hidden materialized view"))
    val cut       = target.inputCut.getOrElse(throw new IllegalStateException("Hidden core has no reserved input cut"))
    val operation = target.inputOperation.getOrElse(throw new IllegalStateException("Hidden core has no input journal"))
    val input = ReservedCreate.recoverInput(spark, target.pair, operation).getOrElse {
      throw new IllegalStateException("Hidden core input journal disappeared")
    }
    require(input.clockMicros == clockMicros, "Hidden parent clock differs from its journal")
    val meta = MvCatalog.lookupStored(spark, name).getOrElse {
      throw new IllegalStateException("Hidden materialized view has no published state")
    }
    require(owns(spark, name, meta), "Hidden materialized view ownership changed")
    val cursors = CdfWatermarkCatalog.getAll(spark, MvCommandHelper.metaName(name), meta.sourceTables)
    // CREATE publishes the authoritative vector in metadata; secondary CDF cursors can remain lazy or lag behind.
    require(
      meta.sourceTables.toSet == cut.versions.keySet &&
        cursors.forall { case (source, version) => version >= 0L && cut.versions.get(source).exists(_ >= version) } &&
        meta.changeWatermarks == cut.versions.map { case (source, version) =>
          source -> ChangeWatermark.DeltaVersion(version)
        },
      "Hidden core did not publish the reserved input cut"
    )
    ReservedCreate.recordConsumption(
      spark,
      target.pair,
      ReservedCreate.Consumption(
        target.pair.token,
        operation,
        meta.lastVersion,
        RefreshCommitEvidence.binding(meta, cursors)
      )
    )
  }

  def parentRows(spark: SparkSession, name: TableIdentifier, split: ClockFreeCore.Split, token: String): DataFrame = {
    val target   = active(name).getOrElse(throw new IllegalStateException("No active hidden materialized view"))
    val consumed = ReservedCreate.recoverConsumption(spark, target.pair, token)
    val input    = ReservedCreate.recoverInput(spark, target.pair, consumed.input).get
    val bound = split.bind(rows(spark, name, consumed.childVersion).queryExecution.analyzed).getOrElse {
      throw new IllegalStateException("Hidden core output no longer matches the parent")
    }
    val frozen = ClockWindow.freeze(spark, bound, input.clockMicros).getOrElse {
      throw new IllegalStateException("Hidden core parent has no replayable clock")
    }
    StreamingDatasetAccess.ofRows(spark, frozen)
  }

  def owner(name: TableIdentifier): Option[Target] =
    Option(ownerScope.get()).filter(target => same(target.owner, name))

  /** Shares only the frozen input and clock with the public command; it grants no access to its private child. */
  def withOwner[A](spark: SparkSession, target: Target, micros: Long)(body: => A): A = {
    require(
      scope.get() == null && ownerScope.get() == null,
      "HIDDEN_MATERIALIZED_VIEW_DEPTH: nested hidden owners are not supported"
    )
    require(target.clockMicros.forall(_ == micros), "Hidden owner clock changed")
    val ownerLocks = MvCommandHelper.mvLockKeys(spark, target.owner, MvCatalog.lookupStored(spark, target.owner))
    RefreshMutex.withLocks(ownerLocks) {
      RefreshMutex.withLock("hidden-pair:" + target.pair.token) {
        val effective = validated(spark, target.copy(clockMicros = Some(micros)))
        require(effective.inputCut.nonEmpty, "Hidden owner requires its reserved input cut")
        effective.inputOperation.foreach { operation =>
          val input = ReservedCreate.recoverInput(spark, target.pair, operation).get
          val log   = DeltaLog.forTable(spark, new Path(target.pair.parent.path))
          val head  = log.update()
          require(
            head.version >= input.parentVersion &&
              (head.version < 0L || (head.metadata.id == target.pair.parent.tableId &&
                head.metadata.configuration.get(ReservedCreate.PairKey).contains(target.pair.token))),
            "Hidden parent changed its reserved generation"
          )
          if (head.version > input.parentVersion) {
            val written = log.getSnapshotAt(input.parentVersion + 1L)
            require(
              written.metadata.configuration
                .get(ReservedCreate.ConsumedKey)
                .exists(token =>
                  ReservedCreate.recoverConsumption(spark, target.pair, token).input == input.operation
                ) && DeltaInputRefresh.provesMaintenance(log, written.version, head),
              "Hidden parent already published a different operation"
            )
          }
        }
        ownerScope.set(effective)
        try EvaluationClock.replaying(micros)(body)
        finally ownerScope.remove()
      }
    }
  }

  private def validated(spark: SparkSession, target: Target): Target = {
    val effective = target.inputOperation.fold(target) { operation =>
      val input = ReservedCreate.recoverInput(spark, target.pair, operation).getOrElse {
        throw new IllegalStateException("Hidden core has no journaled input operation")
      }
      require(
        target.inputCut.forall(c =>
          c.properties(CdfCreateSnapshots.Property) == input.sourceCut &&
            c.sources.map(s => s.name -> s.schema.json).toMap == input.schemas
        ) && target.clockMicros.forall(_ == input.clockMicros),
        "Hidden core input cut differs from its journal"
      )
      target.copy(
        inputCut = Some(CdfCreateSnapshots.fromJournal(input.sourceCut, input.schemas)),
        clockMicros = Some(input.clockMicros)
      )
    }
    require(
      effective.inputCut.isEmpty || FeatureGate.changeFeedMode(spark) == ChangeFeedMode.Cdf,
      "Hidden materialized view input cuts require CDF"
    )
    require(target.name.database.nonEmpty && target.name != target.owner, "Invalid hidden materialized view name")
    require(
      ReservedCreate.recoverPair(
        spark,
        target.pair.token,
        target.pair.binding,
        target.pair.parent.path,
        target.pair.child.path
      ) == target.pair,
      "Hidden materialized view reservation changed"
    )
    if (!HiddenMvRetirement.permitsRetired(effective)) HiddenMvRetirement.requireLive(spark, effective.pair)
    Seq(target.name, MvCommandHelper.dataTableId(target.name)).foreach { name =>
      require(
        !MvCatalog.relationExists(spark, name.quotedString),
        "Hidden materialized view name has a public registration"
      )
    }
    HiddenMvNames.record(spark, effective)
    effective
  }

  def apply[A](spark: SparkSession, target: Target)(body: => A): A = {
    require(scope.get() == null, "HIDDEN_MATERIALIZED_VIEW_DEPTH: nested hidden targets are not supported")
    val effective = validated(spark, target)
    Option(ownerScope.get()).foreach { parent =>
      require(
        effective.owner == parent.owner && effective.name == parent.name && effective.pair == parent.pair &&
          effective.clockMicros.forall(parent.clockMicros.contains) &&
          effective.inputCut.map(_.properties(CdfCreateSnapshots.Property)) ==
          parent.inputCut.map(_.properties(CdfCreateSnapshots.Property)) &&
          effective.inputCut.map(_.sources.map(s => s.name -> s.schema.json).toMap) ==
          parent.inputCut.map(_.sources.map(s => s.name -> s.schema.json).toMap),
        "Hidden child differs from the owning operation"
      )
    }
    scope.set(effective)
    try body
    finally scope.remove()
  }
}
