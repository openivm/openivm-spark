package org.openivm.spark.commands

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.delta.{DeltaLog, Snapshot}
import org.openivm.spark.common.{
  LakehouseRoots,
  MvCatalog,
  MvMetadata,
  RefreshPolicy,
  RewriteLineage,
  StatementSnapshots
}
import org.openivm.spark.streaming.StreamingTableMetadata

private[commands] object HiddenMvAdmission {
  private val Prefix = "auto-hidden-core-v1:"

  def automatic(meta: MvMetadata): Boolean =
    meta.properties.contains(HiddenMvParent.PairKey) &&
      meta.properties.get(HiddenMvParent.BindingKey).exists(_.startsWith(Prefix))

  private def binding(sql: String): String = Prefix + RewriteLineage.sha256Utf8(sql)

  private def operation(baseline: Long): String = RewriteLineage.sha256Utf8(s"$Prefix$baseline")

  private def capture(spark: SparkSession, analyzed: LogicalPlan): CdfCreateSnapshots.Captured = {
    val (names, schemas, _, _) = MvCommandHelper.collectSourceSchemas(analyzed)
    val cut                    = CdfCreateSnapshots.capture(spark, names, schemas, Nil, analyzed)
    require(cut.sources.nonEmpty && cut.sources.forall(_.tracked), "Hidden core requires tracked Delta sources")
    cut
  }

  private def pinnedSplit(
      spark: SparkSession,
      sql: String,
      cut: CdfCreateSnapshots.Captured
  ): Option[ClockFreeCore.Split] = {
    val sources = cut.sources.map(source => source.name -> CdfCreateSnapshots.readSnapshot(spark, source)).toMap
    def analyze(text: String): Option[LogicalPlan] =
      AppendOnlyProjection.analyzeWithResolvedSources(spark, text, sources, exact = true)
    analyze(sql).flatMap(ClockFreeCore.split(spark, sql, _, analyze))
  }

  private def input(
      key: String,
      parent: Long,
      child: Long,
      cut: CdfCreateSnapshots.Captured
  ): ReservedCreate.PairInput =
    ReservedCreate.PairInput(
      key,
      parent,
      child,
      cut.properties(CdfCreateSnapshots.Property),
      cut.sources.map(source => source.name -> source.schema.json).toMap,
      EvaluationClock.now()
    )

  def create[A](
      spark: SparkSession,
      name: TableIdentifier,
      sql: String,
      analyzed: LogicalPlan,
      parentScope: Option[DeltaInputPlan.Scope],
      approval: Option[String],
      eligible: => Boolean,
      parentPathOverride: Option[String] = None,
      replacement: Option[MaterializedViewReplacement.Journal] = None
  )(publish: Option[MaterializedViewReplacement.Journal] => A): Option[A] = {
    val parentPath = parentPathOverride.getOrElse(MvCommandHelper.mvLocation(spark, name))
    val root       = ReservedCreate.managedStagingRoot(spark, name.database, parentPath)
    val identity   = StreamingTableMetadata.normalizePath(spark, parentPath)
    val suffix     = RewriteLineage.sha256Utf8(identity + binding(sql))
    val child = TableIdentifier(
      s"__openivm_core_$suffix",
      Some(name.database.getOrElse(spark.catalog.currentDatabase)),
      name.catalog
    )
    val childPath = new Path(LakehouseRoots.workRoot(spark), s"_ivm/hidden-cores/$suffix").toString
    val key       = operation(-1L)
    val discovery = root.fold(ReservedCreate.loadUnmanagedDiscovery(spark, parentPath))(staging =>
      ReservedCreate.loadManagedDiscovery(spark, parentPath, staging)
    )
    if (discovery.exists(!_.binding.startsWith(Prefix)) || (discovery.isEmpty && !eligible)) return None
    val prior = ReservedCreate.discoverPair(spark, binding(sql), parentPath, childPath, root)
    val saved = prior.flatMap { pair =>
      val journal = ReservedCreate.recoverInput(spark, pair, key)
      require(journal.nonEmpty || HiddenMvNames.read(spark, pair).isEmpty, "A started hidden CREATE has no input cut")
      journal
    }
    lazy val cut = saved.fold(capture(spark, analyzed))(v => CdfCreateSnapshots.fromJournal(v.sourceCut, v.schemas))
    val split =
      if (saved.isDefined) pinnedSplit(spark, sql, cut)
      else
        HiddenMvDefinition.admit(spark, child, sql, analyzed, Nil).flatMap(_ => pinnedSplit(spark, sql, cut))
    require(prior.isEmpty || split.nonEmpty, "Reserved hidden CREATE no longer binds its exact core")
    split.map { program =>
      val childScope = scope(spark, child, program, parentScope, None)
      preflight(spark, parentScope, childScope, approval)
      val journal           = saved.getOrElse(input(key, -1L, -1L, cut))
      var stagedReplacement = replacement
      def recordStaged(pair: ReservedCreate.Pair): Unit = {
        val target = HiddenMvTarget.Target(name, child, pair, inputOperation = Some(key))
        stagedReplacement = stagedReplacement.map(MaterializedViewReplacement.recordStagedPair(spark, _, target))
      }
      val pair = prior.getOrElse(
        ReservedCreate.reserveDiscoverablePair(
          spark,
          binding(sql),
          parentPath,
          childPath,
          root,
          recordStaged
        )
      )
      if (prior.nonEmpty) recordStaged(pair)
      // No member can write until both the discoverable pair and its replacement journal are durable.
      ReservedCreate.recordInput(spark, pair, journal)
      val target = HiddenMvTarget.Target(name, child, pair, inputOperation = Some(key))
      execute(spark, target, journal, sql, program, parentScope, childScope, approval) {
        publish(stagedReplacement)
      }
    }
  }

  def refresh[A](
      spark: SparkSession,
      meta: MvMetadata,
      parentHead: Snapshot,
      parentScope: Option[DeltaInputPlan.Scope],
      approval: Option[String]
  )(publish: => A): A = {
    val target = HiddenMvRetirement.target(spark, meta)
    require(target.pair.binding == binding(meta.querySql), "Automatic hidden pair changed its definition")
    HiddenMvRetirement.requireLive(spark, target.pair)
    require(HiddenMvNames.read(spark, target.pair).contains(target), "Hidden pair changed its recorded names")
    require(
      parentHead.metadata.id == target.pair.parent.tableId &&
        parentHead.metadata.configuration.get(ReservedCreate.PairKey).contains(target.pair.token),
      "Hidden parent changed its recorded generation"
    )
    val key   = operation(meta.lastVersion)
    val saved = ReservedCreate.recoverInput(spark, target.pair, key)
    lazy val cut = saved.fold(capture(spark, StatementSnapshots.analyzed(spark, meta.querySql))) { v =>
      CdfCreateSnapshots.fromJournal(v.sourceCut, v.schemas)
    }
    val program = pinnedSplit(spark, meta.querySql, cut).getOrElse {
      throw new IllegalStateException("Reserved hidden REFRESH no longer binds its exact core")
    }
    val child = MvCatalog.lookupStored(spark, target.name).getOrElse {
      throw new IllegalStateException("Hidden core has no published registration")
    }
    require(child.querySql == program.coreSql, "Hidden core changed its definition")
    val childScope = scope(spark, target.name, program, parentScope, Some(child.properties))
    preflight(spark, parentScope, childScope, approval)
    val journal = saved.getOrElse {
      val parentLog = DeltaLog.forTable(spark, new Path(target.pair.parent.path))
      val childLog  = DeltaLog.forTable(spark, new Path(target.pair.child.path))
      val childHead = childLog.update()
      require(
        childHead.metadata.id == target.pair.child.tableId &&
          childHead.metadata.configuration.get(ReservedCreate.PairKey).contains(target.pair.token) &&
          target.properties.forall { case (key, value) => child.properties.get(key).contains(value) },
        "Hidden core changed its recorded generation"
      )
      require(
        DeltaInputRefresh.provesMaintenance(parentLog, meta.lastVersion, parentHead) &&
          DeltaInputRefresh.provesMaintenance(childLog, child.lastVersion, childHead),
        "Hidden pair has unacknowledged data outside its reserved refresh"
      )
      val captured = input(key, parentHead.version, childHead.version, cut)
      ReservedCreate.recordInput(spark, target.pair, captured)
      captured
    }
    execute(
      spark,
      target.copy(inputOperation = Some(key)),
      journal,
      meta.querySql,
      program,
      parentScope,
      childScope,
      approval
    )(publish)
  }

  private def scope(
      spark: SparkSession,
      child: TableIdentifier,
      program: ClockFreeCore.Split,
      parentScope: Option[DeltaInputPlan.Scope],
      registered: Option[Map[String, String]]
  ): Option[DeltaInputPlan.Scope] = parentScope.map { _ =>
    DeltaInputPlan
      .plain(
        spark,
        child,
        program.coreSql,
        StatementSnapshots.analyzed(spark, program.coreSql),
        RefreshPolicy.IncrementalStrict,
        registered
      )
      .getOrElse {
        throw new IllegalStateException("Hidden core approval has no Delta input scope")
      }
  }

  private def preflight(
      spark: SparkSession,
      parent: Option[DeltaInputPlan.Scope],
      child: Option[DeltaInputPlan.Scope],
      approval: Option[String]
  ): Unit = parent.zip(child).foreach { case (owner, core) =>
    DeltaInputPlan.verifyHiddenCoreInputs(spark, approval, owner, core)
  }

  private def execute[A](
      spark: SparkSession,
      target: HiddenMvTarget.Target,
      journal: ReservedCreate.PairInput,
      sql: String,
      program: ClockFreeCore.Split,
      parentScope: Option[DeltaInputPlan.Scope],
      childScope: Option[DeltaInputPlan.Scope],
      approval: Option[String]
  )(publish: => A): A = HiddenMvTarget.withOwner(spark, target, journal.clockMicros) {
    val consumed = HiddenMvTarget(spark, target) {
      val parent = DeltaLog.forTable(spark, new Path(target.pair.parent.path)).update()
      if (parent.version > journal.parentVersion) parent.metadata.configuration(ReservedCreate.ConsumedKey)
      else {
        def maintain(hash: String): Unit = {
          if (journal.parentVersion < 0L)
            CreateMaterializedViewCommand(
              target.name,
              spark.sessionState.sqlParser.parseQuery(program.coreSql),
              target.properties,
              ifNotExists = true,
              Some("delta"),
              program.coreSql,
              refreshPolicy = RefreshPolicy.IncrementalStrict,
              statementHash = hash,
              inputDefaults = false
            ).run(spark)
          else RefreshMaterializedViewCommand(target.name, statementHash = hash).run(spark)
        }
        parentScope.zip(childScope).headOption match {
          case Some((owner, core)) => DeltaInputPlan.withHiddenCore(spark, approval, owner, core, target.name)(maintain)
          case None                => maintain("")
        }
        HiddenMvTarget.consumption(spark, target.name, journal.clockMicros)
      }
    }
    if (journal.parentVersion < 0L) HiddenMvParent.publishCreate(spark, target.owner, sql, program, consumed)(publish)
    else HiddenMvParent.publishRefresh(spark, target.owner, sql, program, consumed)(publish)
  }
}
