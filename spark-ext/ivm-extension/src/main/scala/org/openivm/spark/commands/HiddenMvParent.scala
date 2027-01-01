package org.openivm.spark.commands

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.catalyst.util.DateTimeUtils
import org.apache.spark.sql.delta.{DeltaLog, Snapshot}
import org.openivm.spark.common.{
  CreateCatalogPublicationAdmission,
  LakehouseRoots,
  MvCatalog,
  MvMetadata,
  RefreshPolicy,
  RefreshTypeCode
}
import org.openivm.spark.streaming.StreamingTableMetadata

private[commands] object HiddenMvParent {
  val PairKey      = "_ivm_hidden_core_pair_v1"
  val BindingKey   = "_ivm_hidden_core_binding_v1"
  val ChildKey     = "_ivm_hidden_core_name_v1"
  val ChildPathKey = "_ivm_hidden_core_path_v1"

  final class Publication private[HiddenMvParent] (
      val target: HiddenMvTarget.Target,
      querySql: String,
      split: ClockFreeCore.Split,
      val consumed: String,
      val isCreate: Boolean
  ) {
    def properties: Map[String, String] = Map(
      PairKey                    -> target.pair.token,
      BindingKey                 -> target.pair.binding,
      ChildKey                   -> target.name.unquotedString,
      ChildPathKey               -> target.pair.child.path,
      ReservedCreate.ConsumedKey -> consumed
    )

    private def managedStaging(spark: SparkSession, path: String): Option[Path] =
      LakehouseRoots.managedTablesRoot(spark, target.owner.database).map { _ =>
        val root = ReservedCreate.managedStagingRoot(spark, target.owner.database, path).filter { staging =>
          ReservedCreate
            .discoverPair(spark, target.pair.binding, path, target.pair.child.path, Some(staging))
            .contains(target.pair)
        }
        root.getOrElse(
          throw new IllegalArgumentException("Hidden parent CREATE requires pair-aware managed-table staging")
        )
      }

    def validate(spark: SparkSession, sql: String, path: String, backed: Boolean): Option[Path] = {
      require(
        querySql == sql && !backed &&
          StreamingTableMetadata.normalizePath(spark, path) == target.pair.parent.path,
        "Hidden parent changed its definition or physical layout"
      )
      managedStaging(spark, path)
    }

    def rows(spark: SparkSession, expected: DataFrame): DataFrame =
      HiddenMvTarget(spark, target) {
        val result                   = HiddenMvTarget.parentRows(spark, target.name, split, consumed)
        def layout(frame: DataFrame) = frame.schema.fields.toSeq.map(f => f.name -> f.dataType)
        require(
          ClockedCdf.sameColumns(layout(result), layout(expected)),
          "Hidden parent output differs from its published layout"
        )
        result
      }

    def verifyCommit(spark: SparkSession, path: String): Unit = {
      val snapshot = DeltaLog.forTable(spark, new Path(path)).update()
      require(
        snapshot.version >= 0L && snapshot.metadata.id == target.pair.parent.tableId &&
          snapshot.metadata.configuration.get(ReservedCreate.PairKey).contains(target.pair.token) &&
          snapshot.metadata.configuration.get(ReservedCreate.ConsumedKey).contains(consumed),
        "Hidden parent commit does not match its consumed child generation"
      )
    }

    def restoreRegistration(spark: SparkSession, meta: MvMetadata): Unit = {
      validate(spark, meta.querySql, meta.location, meta.usesBackingDataTable)
      require(
        (properties - ReservedCreate.ConsumedKey).forall { case (key, value) =>
          meta.properties.get(key).contains(value)
        } &&
          meta.properties.get(MvMetadata.TargetDeltaTableIdKey).contains(target.pair.parent.tableId),
        "Hidden parent registration differs from its pair publication"
      )
      val published = meta.properties(ReservedCreate.ConsumedKey)
      ReservedCreate.recoverConsumption(spark, target.pair, published)
      val log       = DeltaLog.forTable(spark, new Path(meta.location))
      val head      = log.update()
      val committed = log.getSnapshotAt(meta.lastVersion)
      require(
        Seq(committed, head).forall(snapshot =>
          snapshot.metadata.id == target.pair.parent.tableId &&
            snapshot.metadata.configuration.get(ReservedCreate.PairKey).contains(target.pair.token)
        ) &&
          committed.metadata.configuration.get(ReservedCreate.ConsumedKey).contains(published) &&
          head.metadata.configuration.get(ReservedCreate.ConsumedKey).exists(Set(published, consumed)),
        "Hidden parent catalog recovery lost its published generation"
      )
      if (isCreate) {
        require(published == consumed, "Hidden parent CREATE changed its published child")
        verifyCommit(spark, meta.location)
      }
      CreateCatalogPublicationAdmission.withPermit(spark) {
        val present = MvCommandHelper.validateCatalogRegistration(
          spark,
          target.owner,
          meta.location,
          requireExists = false,
          Some(target.pair.parent.tableId)
        )
        if (!present)
          spark.sql(MvCommandHelper.createCatalogRegistrationSql(target.owner, meta.location))
        MvCommandHelper.validateCatalogRegistration(
          spark,
          target.owner,
          meta.location,
          requireExists = true,
          Some(target.pair.parent.tableId)
        )
      }
    }

    def adoptedProperties(
        spark: SparkSession,
        meta: MvMetadata,
        proven: RefreshCommitEvidence.Adoptable,
        head: Snapshot
    ): Map[String, String] = {
      val receipt   = ReservedCreate.recoverConsumption(spark, target.pair, consumed)
      val input     = ReservedCreate.recoverInput(spark, target.pair, receipt.input).get
      val cut       = CdfCreateSnapshots.fromJournal(input.sourceCut, input.schemas)
      val written   = input.parentVersion + 1L
      val committed = head.deltaLog.getSnapshotAt(written)
      val previous  = meta.properties(ClockedCdf.Property)
      val at        = DateTimeUtils.microsToInstant(input.clockMicros)
      require(
        !isCreate && target.inputOperation.contains(receipt.input) &&
          input.parentVersion >= meta.lastVersion && proven.runs == 1 &&
          proven.state.lastVersion == head.version && proven.cursors == cut.versions &&
          proven.state.changeWatermarks == cut.versions.map { case (source, version) =>
            source -> org.openivm.spark.common.ChangeWatermark.DeltaVersion(version)
          } &&
          committed.metadata.id == target.pair.parent.tableId &&
          committed.metadata.configuration.get(ReservedCreate.PairKey).contains(target.pair.token) &&
          committed.metadata.configuration.get(ReservedCreate.ConsumedKey).contains(consumed) &&
          DeltaInputRefresh.provesMaintenance(head.deltaLog, written, head) &&
          previous.contains('|') && ClockedCdf.recordedInstant(meta).exists(p => !at.isBefore(p)),
        "Hidden parent publication does not prove its consumed cut and clock"
      )
      cut.verify(spark)
      properties ++ Map(
        ClockedCdf.Property       -> (at.toString + previous.dropWhile(_ != '|')),
        EvaluationClock.LastBound -> input.clockMicros.toString
      )
    }

    def plan(spark: SparkSession, sql: String, analyzed: LogicalPlan): ClockedCdf.Plan = {
      require(querySql == sql, "Hidden parent clock program changed definition")
      val pinned = ClockWindow.freeze(spark, analyzed, target.clockMicros.get).getOrElse {
        throw new IllegalStateException("Hidden parent has no replayable clock")
      }
      new ClockedCdf.Plan {
        val frozen                    = pinned
        val reason                    = "clock_free_core"
        val refreshType               = RefreshTypeCode.ClockWindowRecompute
        val refreshTypeName           = RefreshTypeCode.ClockWindowRecomputeName
        override val readsPriorInputs = false

        def changes(input: ClockedCdf.Inputs): Option[ClockedCdf.Result] = {
          require(!isCreate, "Hidden parent REFRESH cannot reuse a CREATE operation")
          validate(input.spark, input.meta.querySql, input.meta.location, input.meta.usesBackingDataTable)
          require(
            input.meta.properties.get(PairKey).contains(target.pair.token) &&
              input.meta.properties.get(MvMetadata.TargetDeltaTableIdKey).contains(target.pair.parent.tableId) &&
              input.pinned.versions == target.inputCut.get.versions,
            "Hidden parent REFRESH changed its pair or input cut"
          )
          Some(
            ClockedCdf.Update(
              reason,
              () => {
                val expected = input.spark.table(MvCommandHelper.sqlIdent(input.meta.name))
                RefreshCommitEvidence.finalWrite(input.spark) {
                  ReservedCreate.refreshParent(input.spark, target.pair, consumed, rows(input.spark, expected))
                }
                verifyCommit(input.spark, input.meta.location)
              }
            )
          )
        }
      }
    }
  }

  private val scope = new ThreadLocal[Publication]

  def active(name: TableIdentifier): Option[Publication] =
    Option(scope.get()).filter(_.target.owner == name)

  def activeCreate(name: TableIdentifier): Option[Publication] = active(name).filter(_.isCreate)

  def plan(spark: SparkSession, sql: String, analyzed: LogicalPlan): Option[ClockedCdf.Plan] =
    Option(scope.get()).map(_.plan(spark, sql, analyzed))

  def refreshProperties: Map[String, String] =
    Option(scope.get()).filterNot(_.isCreate).fold(Map.empty[String, String])(_.properties)

  def requireProperties(properties: Map[String, String]): Unit = {
    val reserved = Set(PairKey, BindingKey, ChildKey, ChildPathKey, ReservedCreate.ConsumedKey)
      .map(_.toLowerCase(java.util.Locale.ROOT))
    require(
      !properties.keys.exists(key => reserved(key.toLowerCase(java.util.Locale.ROOT))),
      "Reserved hidden parent properties"
    )
  }

  def publishCreate[A](
      spark: SparkSession,
      name: TableIdentifier,
      querySql: String,
      split: ClockFreeCore.Split,
      consumed: String
  )(body: => A): A = publish(spark, name, querySql, split, consumed, isCreate = true)(body)

  def publishRefresh[A](
      spark: SparkSession,
      name: TableIdentifier,
      querySql: String,
      split: ClockFreeCore.Split,
      consumed: String
  )(body: => A): A = publish(spark, name, querySql, split, consumed, isCreate = false)(body)

  private def publish[A](
      spark: SparkSession,
      name: TableIdentifier,
      querySql: String,
      split: ClockFreeCore.Split,
      consumed: String,
      isCreate: Boolean
  )(body: => A): A = {
    require(scope.get() == null, "Nested hidden parent publication")
    val target = HiddenMvTarget.owner(name).getOrElse {
      throw new IllegalStateException("Hidden parent publication requires its owning input scope")
    }
    val receipt = ReservedCreate.recoverConsumption(spark, target.pair, consumed)
    require(target.inputOperation.contains(receipt.input), "Hidden parent consumption changed input operation")
    val input = ReservedCreate.recoverInput(spark, target.pair, receipt.input).get
    require((input.parentVersion == -1L) == isCreate, "Hidden parent operation changed publication phase")
    HiddenMvTarget(spark, target) {
      val core = MvCatalog.lookupStored(spark, target.name).get
      require(
        HiddenMvTarget.owns(spark, target.name, core) && core.querySql == split.coreSql &&
          core.refreshPolicy == RefreshPolicy.IncrementalStrict && core.refreshType != RefreshTypeCode.FullRefresh,
        "Hidden parent requires its exact STRICT core"
      )
    }
    scope.set(new Publication(target, querySql, split, consumed, isCreate))
    try body
    finally scope.remove()
  }
}
