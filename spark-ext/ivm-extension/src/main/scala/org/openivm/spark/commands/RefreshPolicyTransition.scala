package org.openivm.spark.commands

import java.util.UUID

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.{AnalysisException, DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.expressions.Cast
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.delta.{DeltaLog, Snapshot}
import org.apache.spark.sql.types.StructType
import org.openivm.spark.common._
import org.openivm.spark.compiler.{
  CompileRequest,
  CompiledRefresh,
  OpenIvmCompileException,
  SparkExpressionPrepass,
  SparkTimeTravelSql
}

import scala.util.Try
import scala.util.control.NonFatal

private[commands] object RefreshPolicyTransition {
  import MvCommandHelper._

  val LayoutVersionKey = "_ivm_policy_layout_version"

  /** Latest backing version at which a policy transition changed the public view's filter or limit. */
  val WrapperVersionKey = "_ivm_policy_wrapper_version"

  /** A CDF range that the source's own change feed cannot describe: it crosses a policy transition of a
    * projected upstream, or it is read through `wrapped`'s filtered or limited public view.
    */
  final case class LayoutBatch(
      batch: CdfChangeBatch,
      wrapped: Option[MvMetadata],
      projectedVersion: Option[Long] = None
  )

  private def crosses(b: CdfChangeBatch, version: Long): Boolean =
    b.startVersionExclusive < version && version <= b.endVersionInclusive

  private def wrapperCrossed(upstream: MvMetadata, b: CdfChangeBatch): Boolean =
    upstream.properties.get(WrapperVersionKey).exists(v => crosses(b, v.toLong))

  def isWrapped(upstream: MvMetadata): Boolean =
    upstream.usesBackingDataTable && wrapper(upstream) != ((None, None))

  private def feeds(spark: SparkSession, b: CdfChangeBatch, upstream: MvMetadata): Boolean =
    mvBackingIdentity(spark, upstream).exists(id => deltaPhysicalIdentity(spark, b.baseTable).contains(id))

  private def readsPublicView(spark: SparkSession, b: CdfChangeBatch, upstream: MvMetadata): Boolean =
    b.baseTable.split("\\.").last.equalsIgnoreCase(upstream.name.table) && feeds(spark, b, upstream)

  def layoutBoundaries(
      spark: SparkSession,
      sources: Seq[CdfChangeBatch],
      inventory: => Seq[MvMetadata]
  ): Map[String, LayoutBatch] = {
    if (sources.isEmpty) return Map.empty
    val changed = inventory.flatMap(m => m.properties.get(LayoutVersionKey).map(version => m -> version.toLong))
    val wrapped = inventory.filter(isWrapped)
    if (changed.isEmpty && wrapped.isEmpty) return Map.empty
    sources
      .filter(_.hasBaseline)
      .flatMap { b =>
        val projected = changed.collectFirst {
          case (upstream, version)
              if crosses(b, version) && !wrapperCrossed(upstream, b) &&
                (!upstream.usesBackingDataTable || MvProjectionSource.isProjection(spark, b.baseTable)) &&
                feeds(spark, b, upstream) =>
            b.baseTable -> LayoutBatch(b, None, Some(version))
        }
        projected.orElse {
          wrapped
            .find(upstream => !wrapperCrossed(upstream, b) && readsPublicView(spark, b, upstream))
            .map(upstream => b.baseTable -> LayoutBatch(b, Some(upstream)))
        }
      }
      .toMap
  }

  /** Sources whose range crosses a change of an upstream's public filter or limit, which only a recompute
    * absorbs: neither side of that range can be read through the other side's view.
    */
  def wrapperResets(spark: SparkSession, sources: Seq[CdfChangeBatch], inventory: => Seq[MvMetadata]): Set[String] =
    if (sources.isEmpty) Set.empty
    else {
      val changed = inventory.filter(_.properties.contains(WrapperVersionKey))
      sources
        .filter(b => changed.exists(upstream => wrapperCrossed(upstream, b) && readsPublicView(spark, b, upstream)))
        .map(_.baseTable)
        .toSet
    }

  def requireSignedColumns(schema: StructType): Unit =
    require(
      !schema.fieldNames.exists(c =>
        c.equalsIgnoreCase("openivm_multiplicity") || c.equalsIgnoreCase("openivm_timestamp")
      ),
      "Public source columns conflict with reserved signed-delta metadata"
    )

  def signedRows(oldRows: DataFrame, newRows: DataFrame): DataFrame = {
    require(
      oldRows.schema.length == newRows.schema.length &&
        oldRows.schema.fields.zip(newRows.schema.fields).forall { case (older, newer) => older.name == newer.name },
      "Public materialized-view schema changed across a policy transition"
    )
    // A rebuild that adopts its sources' new types changes a column's type, never its name or position. The earlier rows
    // take the new types: a view that reads such a column refuses before it reads them, and one that reads only the
    // others reads the change of its rows (#476, #492).
    val aligned = oldRows.select(
      oldRows.schema.fields
        .zip(newRows.schema.fields)
        .map { case (older, newer) =>
          val column = s"`${older.name.replace("`", "``")}`"
          val value =
            if (org.apache.spark.sql.types.DataType.equalsIgnoreNullability(older.dataType, newer.dataType))
              oldRows.col(column)
            else if (Cast.canUpCast(older.dataType, newer.dataType)) oldRows.col(column).cast(newer.dataType)
            else org.apache.spark.sql.functions.expr(s"try_cast($column AS ${newer.dataType.sql})")
          value.as(newer.name)
        }
        .toSeq: _*
    )
    requireSignedColumns(newRows.schema)
    val exact   = supportsExactDiffCascade(newRows.schema)
    val removed = if (exact) FloatingPointBits.exceptAll(aligned, newRows) else aligned
    val added   = if (exact) FloatingPointBits.exceptAll(newRows, aligned) else newRows
    import org.apache.spark.sql.functions.lit
    removed.withColumn("openivm_multiplicity", lit(-1)).unionByName(added.withColumn("openivm_multiplicity", lit(1)))
  }

  private def deltaLog(spark: SparkSession, layout: LayoutBatch): DeltaLog = layout.wrapped match {
    case Some(upstream) => DeltaTableVersion.requireSnapshot(spark, upstream.location).deltaLog
    case None =>
      val source = layout.batch.baseTable
      DeltaTableVersion
        .deltaLogFromPlan(spark.table(source).queryExecution.analyzed)
        .getOrElse(throw new IllegalStateException(s"Source '$source' has no committed Delta backing"))
  }

  /** Why the rows at either end of `layout`'s range can no longer be read, or `None` when they can: log cleanup no
    * longer rebuilds that version, or VACUUM removed a file it holds. Age alone is no loss, since
    * [[registerLayoutDelta]] reads each version's snapshot without Delta's time-travel retention check (#347).
    */
  def unavailableReason(spark: SparkSession, layout: LayoutBatch): Option[String] = {
    val b      = layout.batch
    val log    = deltaLog(spark, layout)
    val latest = log.update().version
    val (code, route) = layout.wrapped match {
      case None    => ("policy_layout_unavailable", "across that view's refresh-policy change")
      case Some(_) => ("public_view_history_unavailable", "through that view's HAVING or LIMIT filter")
    }
    Seq(b.startVersionExclusive, b.endVersionInclusive).distinct.iterator
      .flatMap { version =>
        val gap =
          try {
            log.getSnapshotAt(version)
            val (missing, retired) = RefreshStartHeads.missingRetired(log, version, latest)
            missing.headOption.map(file =>
              s"VACUUM removed ${missing.size} of the $retired files later commits retired, e.g. $file"
            )
          } catch {
            case NonFatal(error) if CdfChangeAvailability.isChangeDataUnavailable(error) =>
              val detail = Option(error.getMessage).getOrElse("").split('\n').headOption.getOrElse("")
              Some(s"the Delta log no longer rebuilds it: ${error.getClass.getSimpleName}: $detail")
          }
        gap.map(why => s"$code (${b.baseTable} at version $version, which this view reads $route: $why)")
      }
      .toSeq
      .headOption
  }

  /** Whether the start of `layout`'s range is older than `delta.deletedFileRetentionDuration`. Delta 4.2 refuses time
    * travel to such a version, and VACUUM may remove its files during the refresh.
    */
  def aged(spark: SparkSession, layout: LayoutBatch): Boolean = {
    val log = deltaLog(spark, layout)
    try CollectedChangeFeed.pastRetention(log.update(), layout.batch.startVersionExclusive)
    catch { case NonFatal(error) if CdfChangeAvailability.isChangeDataUnavailable(error) => true }
  }

  /** `detach` materializes the delta before the refresh writes, for a range whose start [[aged]]. */
  def registerLayoutDelta(
      spark: SparkSession,
      layout: LayoutBatch,
      schema: StructType,
      detach: DataFrame => DataFrame
  ): CdfChangePropagation.RegisteredDeltaView = {
    val b   = layout.batch
    val log = deltaLog(spark, layout)
    def snapshot(version: Long) = {
      val rows = RefreshStartHeads.read(spark, log.getSnapshotAt(version))
      layout.wrapped.fold(MvProjectionSource.projectRows(spark, b.baseTable, rows))(publicRows(spark, _, schema, rows))
    }
    val name = StagingDeltaView.deltaViewName(b.baseTable)
    detach(signedRows(snapshot(b.startVersionExclusive), snapshot(b.endVersionInclusive)))
      .withColumn("openivm_timestamp", org.apache.spark.sql.functions.current_timestamp())
      .createOrReplaceTempView(name)
    CdfChangePropagation.RegisteredDeltaView(b, name, schema)
  }

  def consumers(spark: SparkSession, meta: MvMetadata, views: Seq[MvMetadata]): Set[String] = {
    val key      = metaName(meta.name)
    val identity = mvBackingIdentity(spark, meta).getOrElse(mvDependencyMapFailClosed(key, "missing backing table"))
    views
      .filterNot(m => metaName(m.name) == key || m.refreshPolicy == RefreshPolicy.Full)
      .flatMap { other =>
        readMvDependencyMap(other.properties) match {
          case Left(reason) => mvDependencyMapFailClosed(metaName(other.name), reason)
          case Right(deps) if deps.exists(_.key == key) =>
            val matching = other.sourceTables.filter(s => deltaPhysicalIdentity(spark, s).contains(identity))
            if (matching.isEmpty)
              mvDependencyMapFailClosed(key, s"consumer ${metaName(other.name)} no longer resolves to this MV")
            matching
          case _ => Nil
        }
      }
      .toSet
  }

  final case class Baseline(rows: DataFrame, capture: CdfCreateSnapshots.Captured, properties: Map[String, String])

  def baseline(
      spark: SparkSession,
      meta: MvMetadata,
      schemas: Map[String, StructType],
      pins: Seq[SparkTimeTravelSql.ResolvedSnapshotPin],
      plan: LogicalPlan,
      resolved: Map[String, DataFrame] = Map.empty
  ): Baseline = {
    val propagation = ChangePropagationFactory.forSession(spark)
    val capture     = CdfCreateSnapshots.capture(spark, meta.sourceTables, schemas, pins, plan)
    val watermarks = if (propagation.requiresDmlInterception) {
      val pinned  = SparkTimeTravelSql.resolvedVersionPins(pins)
      val tracked = meta.sourceTables.filterNot(s => pins.exists(_.emitsResolved == s))
      // A managed lakehouse records an upstream view under the internal database it reports, which the view's row does
      // not spell. The catalog entry both names resolve to binds it, as it does for a refresh (#376).
      val views =
        try MvCatalog.list(spark)
        catch { case NonFatal(_) => Seq.empty[MvMetadata] }
      val named           = upstreamMvsByQualifiedSource(spark, tracked, views)
      val upstreamSources = (named ++ entryBoundUpstreams(spark, tracked, views, named)).keySet
      capture.sources.filter(s => tracked.contains(s.name) && !upstreamSources.contains(s.name)).foreach { source =>
        require(
          StagingCatalog.ledger(spark, source.name).contains(SourceLedgerEntry(source.tableId, source.version)),
          s"Source ${source.name} changed while capturing its policy baseline; retry ALTER"
        )
      }
      propagation.currentWatermarks(spark, tracked) ++ pinned.map { case (src, v) =>
        src -> ChangeWatermark.DeltaVersion(v)
      }
    } else capture.versions.map { case (src, version) => src -> ChangeWatermark.DeltaVersion(version) }
    Baseline(
      capture.initialRows(spark, plan, resolved),
      capture,
      MvMetadata.changeWatermarkProperties(watermarks) ++
        (if (propagation.mode == ChangeFeedMode.Cdf) capture.properties else Map.empty[String, String])
    )
  }

  /** `bind` rewrites the generated read, for example to a snapshot the refresh recorded. */
  def publicSnapshot(
      spark: SparkSession,
      meta: MvMetadata,
      schema: StructType,
      names: PublicOutputNames,
      version: Long,
      bind: String => String = identity
  ): DataFrame =
    publicView(spark, meta, schema, names, s"delta.`${meta.location.replace("`", "``")}` VERSION AS OF $version", bind)

  /** `meta`'s public view over `rows`, the rows of its backing table at one version. */
  private def publicRows(spark: SparkSession, meta: MvMetadata, schema: StructType, rows: DataFrame): DataFrame = {
    val view = s"openivm_layout_rows_${UUID.randomUUID().toString.replace("-", "")}"
    rows.createOrReplaceTempView(view)
    // The returned plan is analyzed, so it no longer looks the view up by name.
    try publicView(spark, meta, schema, PublicOutputNames.of(meta.properties), s"`$view`", identity)
    finally spark.catalog.dropTempView(view)
  }

  private def publicView(
      spark: SparkSession,
      meta: MvMetadata,
      schema: StructType,
      names: PublicOutputNames,
      relation: String,
      bind: String => String
  ): DataFrame = {
    val filter = meta.properties.get("_ivm_having_pred").map(p => s" WHERE ($p)").getOrElse("")
    val suffix = meta.backingViewSuffix.getOrElse("")
    val raw    = spark.sql(bind(s"SELECT * FROM $relation$filter $suffix"))
    MvProjectionSource.project(raw, schema, names = names)
  }

  /** Journaled backing version that the public view was pinned to while its filter or limit changes. */
  val ViewPinVersionKey = "_ivm_policy_view_pin_version"

  /** Journaled schema of the public view when it was pinned, which recovery publishes it with again: a rebuild that
    * retypes the backing table publishes the view with other types only after the write (#476).
    */
  val ViewPinSchemaKey = "_ivm_policy_view_pin_schema"

  /** Marks a restore journal of a rebuild that adopts its sources' new types. Until the view publishes it or the next
    * refresh restores its table, a view that reads it refuses, naming that rebuild (#494).
    */
  val RetypeJournalKey = "_ivm_policy_retype_journal"

  /** The refusal of a refresh of `reader`, which reads `upstream` while a rebuild of `upstream` that adopted its sources'
    * new types has stopped before it published, so its table can hold rows its view doesn't (#494).
    */
  def interruptedRetype(reader: String, upstream: String): AnalysisException =
    new AnalysisException(
      "_LEGACY_ERROR_TEMP_2273",
      Map(
        "message" -> (s"MATERIALIZED_VIEW_UPSTREAM_REBUILD_INTERRUPTED: $reader reads $upstream, whose rebuild with " +
          "its sources' current column types stopped before it published. Run REFRESH MATERIALIZED VIEW " +
          s"$upstream FULL, then refresh $reader. Neither view changed.")
      )
    )

  /** Whether a RESTORE of the view's own table at `location` to `version` returns every file that version holds: log
    * cleanup removes the version and VACUUM the files it re-adds (#337).
    */
  def restorable(spark: SparkSession, location: String, version: Long): Boolean =
    scala.util
      .Try {
        val log = DeltaLog.forTable(spark, new Path(location))
        RefreshCommitEvidence.restorable(spark, log.getSnapshotAt(version), log.update())
      }
      .getOrElse(false)

  /** The version a stopped switch pinned the public view to, once no RESTORE returns to it. The switch can never
    * finish, and only DROP and CREATE, or CREATE OR REPLACE, rebuild the view (#344).
    */
  def wedgedPin(spark: SparkSession, meta: MvMetadata): Option[Long] =
    meta.properties
      .get(ViewPinVersionKey)
      .flatMap(raw => scala.util.Try(raw.toLong).toOption)
      .filterNot(restorable(spark, meta.location, _))

  /** What rebuilds a view whose interrupted switch can never finish, as its refused reads and refreshes name it
    * (#379): DROP, which also drops the views and streaming tables that read it, and CREATE.
    */
  def wedgedRecovery(spark: SparkSession, view: String, meta: MvMetadata): String =
    dropAndCreate(view, readers(spark, meta))

  /** What rebuilds a view that no refresh can rebuild in place: CREATE OR REPLACE, where a replacement accepts the
    * view, otherwise DROP, which also drops the views and streaming tables that read it, and CREATE, naming why the
    * replacement refuses it (#451).
    */
  def redefinitionRecovery(spark: SparkSession, view: String, meta: MvMetadata): String = {
    val read = readers(spark, meta)
    scala.util.Try(MaterializedViewReplacement.refusal(spark, meta.name, meta)) match {
      case scala.util.Success(None) =>
        s"Restate it with CREATE OR REPLACE MATERIALIZED VIEW, or ${dropAndCreate(view, read)}"
      case scala.util.Success(Some(reason)) => s"CREATE OR REPLACE refuses it, as $reason: ${dropAndCreate(view, read)}"
      case _                                => dropAndCreate(view, read)
    }
  }

  private def readers(spark: SparkSession, meta: MvMetadata): Boolean =
    scala.util.Try(MaterializedViewReplacement.readBy(spark, meta)).getOrElse(true)

  private[commands] def dropAndCreate(view: String, read: Boolean): String =
    if (read)
      s"DROP MATERIALIZED VIEW $view, which also drops the views and streaming tables that read it, and CREATE " +
        "them again"
    else s"DROP MATERIALIZED VIEW $view and CREATE it again"

  private val JournalKeys =
    Seq(MvMetadata.SourceVersionAdvancePreMvVersionKey, MvMetadata.SourceVersionAdvanceCascadePathKey)

  /** `meta` without the journal of an interrupted apply whose journaled version no RESTORE returns to, as
    * [[releaseJournal]] leaves it.
    */
  def withoutStaleJournal(spark: SparkSession, meta: MvMetadata): MvMetadata = {
    val journaled = meta.properties.get(JournalKeys.head).flatMap(raw => scala.util.Try(raw.toLong).toOption)
    if (journaled.forall(restorable(spark, meta.location, _))) meta
    else meta.copy(properties = meta.properties -- JournalKeys)
  }

  /** Clears the journal of an interrupted apply whose journaled version no RESTORE returns to, as recovery does, so
    * that DROP and CREATE OR REPLACE do not wait on it. A pin stays, as the marker that the public view cannot return
    * to its committed layout. Returns the registration as it is now.
    */
  def releaseJournal(spark: SparkSession, meta: MvMetadata): MvMetadata = {
    val released = withoutStaleJournal(spark, meta)
    if (released eq meta) return meta
    meta.properties.get(JournalKeys(1)).foreach { path =>
      StagingCatalog.removeStagingPathEverywhere(spark, path)
      val staged = new Path(path)
      val fs     = staged.getFileSystem(spark.sessionState.newHadoopConf())
      if (fs.exists(staged)) fs.delete(staged, /* recursive = */ true)
    }
    MvCatalog.upsert(spark, released)
    released
  }

  /** A switch journals, and for a HAVING or Top-K view pins its public view to, the latest version of the view's own
    * table, and reads that version again after it rewrites the table. Once that version's log is older than the
    * table's log retention, cleanup at the checkpoint of the rewrite's commit removes it and wedges the view (#344).
    * Such a table first gets a commit that changes nothing, re-setting OpenIVM's own marker, and a checkpoint at that
    * commit, so the version the switch pins stays readable until the retention passes again. That checkpoint can let
    * cleanup remove the version the view records, so when the rows at the head were proven to be the recorded rows
    * before it, the view records the new commit instead. Returns the registration as it is now.
    */
  def anchor(spark: SparkSession, meta: MvMetadata): MvMetadata = {
    val log    = DeltaLog.forTable(spark, new Path(meta.location))
    val head   = log.update()
    val marker = head.metadata.configuration.get(CreateRecoveryWatermarksMarker)
    if (head.version < 0L || marker.isEmpty || !RefreshStartHeads.expiring(head)) return meta
    val view = metaName(meta.name)
    // None: no completed-refresh witness to keep. Some(None): a stale witness, which a refresh must handle as a lag.
    val witness =
      if (!interceptWitnessEnabled(spark)) None
      else
        meta.properties.get(StagingCatalog.CompletedRefreshTokenKey).map { token =>
          StagingCatalog
            .completedRefreshWitness(spark, view)
            .filter(w => w.token == token && w.dataVersion == meta.lastVersion)
        }
    val recorded = witness.forall(_.nonEmpty) && (head.version == meta.lastVersion ||
      scala.util.Try(DeltaInputRefresh.provesMaintenance(log, meta.lastVersion, head)).getOrElse(false))
    CommandLocalState.withDmlBypass {
      spark
        .sql(
          s"ALTER TABLE delta.`${meta.location.replace("`", "``")}` SET TBLPROPERTIES " +
            s"('$CreateRecoveryWatermarksMarker' = '${marker.get.replace("'", "\\'")}')"
        )
        .collect()
    }
    val anchored = log.update()
    def checkpointed: Boolean = {
      val fs = log.logPath.getFileSystem(spark.sessionState.newHadoopConf())
      Option(fs.globStatus(new Path(log.logPath, f"${anchored.version}%020d.checkpoint*"))).exists(_.nonEmpty)
    }
    if (!checkpointed) log.checkpoint(anchored)
    if (!checkpointed)
      throw new AnalysisException(
        "_LEGACY_ERROR_TEMP_2273",
        Map(
          "message" ->
            (s"Materialized view ${sqlIdent(meta.name)} cannot change its refresh policy: the log of its Delta table " +
              s"is older than its log retention and checkpointing version ${anchored.version} failed, so log cleanup " +
              "could remove the version the change pins. Nothing was rewritten; retry the change")
        )
      )
    if (!recorded) return meta
    // Recorded before the witness, so a stop in between leaves a stale witness, which a refresh handles as a lag.
    val acknowledged = meta.copy(lastVersion = anchored.version)
    MvCatalog.upsert(spark, acknowledged)
    witness.flatten.foreach(w =>
      StagingCatalog.recordCompletedRefresh(spark, view, w.token, anchored.version, w.tableId)
    )
    acknowledged
  }

  /** The read-time HAVING filter and Top-K suffix that the public view applies over the backing table. */
  def wrapper(meta: MvMetadata): (Option[String], Option[String]) =
    (meta.properties.get("_ivm_having_pred"), meta.backingViewSuffix)

  private def viewSql(
      spark: SparkSession,
      name: TableIdentifier,
      meta: MvMetadata,
      schema: StructType,
      version: Option[Long]
  ): String = {
    val backing = sqlIdent(dataTableId(MvCatalog.qualifiedName(spark, name)))
    val reader  = spark.read.format("delta")
    val data    = version.fold(reader)(v => reader.option("versionAsOf", v.toString)).load(meta.location).schema
    val names   = PublicOutputNames.of(meta.properties)
    val columns = schema.fields.map { column =>
      val matches = data.fields.filter(_.name.equalsIgnoreCase(names.physical(column.name)))
      require(matches.length == 1, s"Public column ${column.name} does not resolve uniquely on $backing")
      val physical = s"`${matches.head.name.replace("`", "``")}`"
      val value =
        if (matches.head.dataType == column.dataType) physical else s"CAST($physical AS ${column.dataType.sql})"
      s"$value AS `${column.name.replace("`", "``")}`"
    }
    val (having, suffix) = wrapper(meta)
    having.foreach { p =>
      require(havingPredicateIsSafe(p, data.fieldNames.toSet), s"HAVING predicate of ${sqlIdent(name)} is unsafe")
    }
    s"SELECT ${columns.mkString(", ")} FROM $backing" + version.fold("")(v => s" VERSION AS OF $v") +
      having.fold("")(p => s" WHERE ($p)") + suffix.fold("")(s => s" $s")
  }

  /** A quiet HAVING/Top-K source supplies no change rows, but its name must still be the wrapper
    * `upstream` renders over the whole live backing table collected at `end`. Neither a substituted
    * body nor a projection marker stands in for that definition.
    */
  def verifyQuietWrapper(
      spark: SparkSession,
      name: String,
      rows: DataFrame,
      end: Snapshot,
      upstream: MvMetadata
  ): Unit = {
    val identity = (normalizeDeltaPath(end.deltaLog.dataPath), end.metadata.id)
    val bound = isWrapped(upstream) &&
      upstream.properties.get(MvMetadata.TargetDeltaTableIdKey).contains(end.metadata.id) &&
      mvBackingIdentity(spark, upstream).contains(identity) &&
      scala.util
        .Try(spark.sql(viewSql(spark, upstream.name, upstream, rows.schema, None)))
        .toOption
        .exists(expected => CdfCreateSnapshots.sameWrapper(rows, expected, end))
    require(bound, s"CDF source '$name' must be the registered HAVING/Top-K view over its whole Delta backing table")
  }

  /** Freezes the public view in `meta`'s shape over the backing table at `version`, so readers keep the
    * committed result while the backing table and the view's filter or limit change. */
  def pinView(spark: SparkSession, name: TableIdentifier, meta: MvMetadata, schema: StructType, version: Long): Unit = {
    spark.sql(s"ALTER VIEW ${sqlIdent(name)} UNSET TBLPROPERTIES IF EXISTS ('${MvProjectionSource.CatalogProperty}')")
    spark.sql(s"ALTER VIEW ${sqlIdent(name)} AS ${viewSql(spark, name, meta, schema, Some(version))}")
  }

  /** Points the public view at the live backing table in `meta`'s shape, matching CREATE's layout. */
  def publishView(spark: SparkSession, name: TableIdentifier, meta: MvMetadata, schema: StructType): Unit = {
    spark.catalog.refreshTable(sqlIdent(dataTableId(name)))
    spark.sql(s"ALTER VIEW ${sqlIdent(name)} AS ${viewSql(spark, name, meta, schema, None)}")
    if (wrapper(meta) == ((None, None)))
      spark.sql(s"ALTER VIEW ${sqlIdent(name)} SET TBLPROPERTIES ('${MvProjectionSource.CatalogProperty}' = 'true')")
  }

  /** The error class of a refresh or ALTER that a Delta subscription refuses. */
  val SubscriptionErrorClass = "MATERIALIZED_VIEW_SUBSCRIPTION_CHANGE_REFUSED"

  /** The reason and error with which the Delta subscription `meta`, a view that reads relation-local Delta inputs,
    * refuses this refresh or ALTER, if it does. It isn't repaired from the witness of a refresh its recorded state
    * doesn't describe, pins no source versions to advance, and has no FULL form: neither a switch to FULL nor REFRESH
    * ... FULL recomputes it, and only DROP and CREATE rebuild it. A switch among AUTO, INCREMENTAL and INCREMENTAL
    * STRICT writes nothing: every refresh proves its inputs and its own table under each of them, and only AUTO
    * rebuilds the view when that proof fails. So a switch to INCREMENTAL or INCREMENTAL STRICT needs its own table to
    * hold the rows its last refresh recorded, and a switch to AUTO, the remedy the others name, needs nothing.
    *
    * @param view        the view, as its errors name it
    * @param policy      the policy an ALTER sets
    * @param advance     whether the ALTER advances source versions
    * @param unpublished whether the view's recorded state differs from the witness of its last completed refresh
    * @param full        whether the statement is REFRESH ... FULL
    */
  def subscriptionRefusal(
      spark: SparkSession,
      view: String,
      meta: MvMetadata,
      policy: Option[RefreshPolicy],
      advance: Boolean,
      unpublished: Boolean,
      full: Boolean = false
  ): Option[(String, AnalysisException)] = {
    def refusal(reason: String, message: String) =
      Some(
        reason -> new AnalysisException(
          "_LEGACY_ERROR_TEMP_2273",
          Map("message" -> s"$SubscriptionErrorClass: $message The view keeps its policy, rows and cursors.")
        )
      )
    val rebuild = s"ALTER MATERIALIZED VIEW $view SET REFRESH POLICY AUTO lets its next refresh rebuild it from its " +
      "inputs' current snapshots when its own table or an input's history can't be proven"
    if (unpublished)
      refusal(
        "unpublished_refresh",
        s"$view reads relation-local Delta inputs, and its recorded state differs from the witness of its last " +
          "completed refresh, as an interrupted refresh leaves them. Such a view isn't repaired from that witness. " +
          s"DROP MATERIALIZED VIEW $view and CREATE it again."
      )
    else if (advance)
      refusal(
        "source_version_advance",
        s"Cannot advance the source versions of $view: it reads relation-local Delta inputs, which pin no VERSION AS " +
          s"OF snapshot, and its cursors on them advance only through REFRESH MATERIALIZED VIEW $view."
      )
    else if (full)
      refusal(
        "refresh_full",
        s"REFRESH MATERIALIZED VIEW $view FULL cannot recompute $view: it reads relation-local Delta inputs, and a " +
          s"recompute reads their snapshots without reading their changes. ${wedgedRecovery(spark, view, meta)}."
      )
    else
      policy.filter(_ != meta.refreshPolicy).flatMap {
        case RefreshPolicy.Full =>
          refusal(
            "policy_full",
            s"Cannot set REFRESH POLICY FULL on $view: it reads relation-local Delta inputs, and FULL recomputes a view " +
              s"from its inputs' snapshots without reading their changes. Keep its policy; $rebuild. Or DROP " +
              s"MATERIALIZED VIEW $view and CREATE it again with REFRESH POLICY FULL and no WITH options."
          )
        case RefreshPolicy.Auto => None
        case maintained =>
          val head = DeltaTableVersion.requireSnapshot(spark, meta.location)
          MvStateLag.detect(spark, meta, head).flatMap { lag =>
            val auto =
              if (meta.refreshPolicy == RefreshPolicy.Auto) ""
              else s"ALTER MATERIALIZED VIEW $view SET REFRESH POLICY AUTO, then "
            refusal(
              lag.reason,
              s"Cannot set REFRESH POLICY ${maintained.sql} on $view: its own Delta table is at version " +
                s"${lag.liveVersion}, whose rows aren't proven to be those of version ${meta.lastVersion}, which its " +
                s"last refresh recorded (${lag.reason}), and ${maintained.sql} never rebuilds a view that reads " +
                s"relation-local Delta inputs. Run ${auto}REFRESH MATERIALIZED VIEW $view, which rebuilds it under " +
                s"AUTO, and set ${maintained.sql} again. Or DROP MATERIALIZED VIEW $view and CREATE it again."
            )
          }
      }
  }

  private def reject(meta: MvMetadata, policy: RefreshPolicy, detail: String): Nothing =
    throw new AnalysisException(
      "_LEGACY_ERROR_TEMP_2273",
      Map(
        "message" ->
          s"Cannot set REFRESH POLICY ${policy.sql} on ${sqlIdent(meta.name)}: $detail"
      )
    )

  /** What a refresh of type `refreshType` can't scope in the definition `plan` or in `restored`, the load a backed
    * view's refresh runs: a window over all rows beside a partitioned one, a lookup whose changes it can't trace, or
    * the groups of another aggregate whose changes it can't rewrite. A view whose hidden ordinal keys `carried` takes
    * the window out of the restored load alone, which carries them. A deduplicated lookup is judged in the definition,
    * as CREATE, EXPLAIN and the refresh judge it.
    */
  private def unscopedFindings(
      spark: SparkSession,
      meta: MvMetadata,
      policy: RefreshPolicy,
      plan: LogicalPlan,
      refreshType: Int,
      restored: Option[LogicalPlan],
      carried: Boolean,
      bound: Boolean,
      distinctProof: => Option[NestedDistinctMembership.Proof],
      groupProof: => Option[NestedGroupChanges.Proof]
  ): Seq[Finding] = {
    val propagation = ChangePropagationFactory.forSession(spark)
    (((if (carried) Nil else Seq(plan)) ++ restored.toSeq).flatMap { refreshed =>
      Incrementalization.windowOverWindow(
        refreshed,
        policy,
        refreshType,
        propagation,
        ordinaryCut = !bound,
        prefix = WindowPartitionKeys.recordedPrefix(meta.properties)
      ) ++ Incrementalization.untracedLookup(refreshed, policy, refreshType, propagation) ++
        Incrementalization.nestedGroups(refreshed, policy, refreshType, groupProof)
    } ++ Incrementalization.deduplicatedLookup(spark, plan, policy, refreshType, propagation, distinctProof)).distinct
  }

  /** Refuses the switch when a refresh of type `refreshType`, running `program` over `restored` (or the definition
    * `plan`), can't trace a change to the window partitions or groups it repairs, as CREATE and EXPLAIN refuse such a
    * view.
    */
  private def refuseUntraced(
      spark: SparkSession,
      meta: MvMetadata,
      policy: RefreshPolicy,
      plan: LogicalPlan,
      refreshType: Int,
      restored: Option[LogicalPlan],
      bound: Boolean,
      program: => Seq[String]
  ): Unit = {
    val (sources, schemas, _, _) = collectSourceSchemas(plan)
    val propagation              = ChangePropagationFactory.forSession(spark)
    val untraced = Incrementalization.untracedWindow(
      spark,
      restored.getOrElse(plan),
      policy,
      refreshType,
      propagation,
      ordinaryCut = !bound,
      meta.name,
      program,
      sources,
      schemas,
      meta.properties.get(OrdinalSuffix.UniquePrefixKey).fold(Seq.empty[String])(OrdinalSuffix.decodePrefix)
    )
    if (untraced.nonEmpty) reject(meta, policy, untraced.head.code + Incrementalization.lines(untraced))
    // So do they a grouped join whose STRICT refresh can't key the groups it recomputes (#498).
    val untracedGroups = Incrementalization.untracedGroup(
      spark,
      plan,
      restored.getOrElse(plan),
      policy,
      refreshType,
      propagation,
      ordinaryCut = !bound,
      having =
        meta.usesBackingDataTable && !MvProjectionSource.isProjection(spark, MvCommandHelper.sqlIdent(meta.name)),
      meta.name,
      program,
      sources,
      schemas
    )
    if (untracedGroups.nonEmpty)
      reject(meta, policy, untracedGroups.head.code + Incrementalization.lines(untracedGroups))
  }

  /** Whether switching `meta`'s view to `policy` rebuilds its rows from its definition rather than only recording the
    * policy. A switch to or from FULL does, and so does one to INCREMENTAL or INCREMENTAL STRICT that first binds a
    * FULL_REFRESH view to a clock ([[prepare]]). This also counts such a switch that [[prepare]] then refuses, before
    * any write.
    */
  def rebuilds(meta: MvMetadata, policy: RefreshPolicy): Boolean =
    policy != meta.refreshPolicy && (policy == RefreshPolicy.Full || meta.refreshPolicy == RefreshPolicy.Full ||
      meta.refreshType == RefreshTypeCode.FullRefresh && !meta.properties.contains(ClockedCdf.Property) &&
      (policy == RefreshPolicy.Incremental || policy == RefreshPolicy.IncrementalStrict))

  /** Puts back the policy `live` held once a same-definition CREATE OR REPLACE that switched its view to AUTO to
    * recompute it fails before the statement's policy applies (#453). It writes the view's registration once and
    * directly, undoing only that switch: an ALTER would check again the ownership and pins the switch checked, wait on
    * the recovery a failed refresh leaves, and revalidate a policy the view already held, and any of those can refuse
    * it. A restore that fails is kept on `failure`, the error the statement raises.
    */
  def restorePolicy(spark: SparkSession, name: TableIdentifier, live: MvMetadata, failure: Throwable): Unit =
    if (live.refreshPolicy != RefreshPolicy.Auto)
      try
        MvCatalog.lookupForRelation(spark, name).filter(_.refreshPolicy == RefreshPolicy.Auto).foreach { switched =>
          val restored =
            if (live.refreshPolicy == RefreshPolicy.Full) prepare(spark, switched, RefreshPolicy.Full)
            else
              switched.copy(properties = switched.properties ++ MvMetadata.refreshPolicyProperties(live.refreshPolicy))
          MvCatalog.upsert(spark, restored)
        }
      catch {
        case restore: Throwable if NonFatal(restore) || restore.isInstanceOf[InterruptedException] =>
          if (restore.isInstanceOf[InterruptedException]) Thread.currentThread().interrupt()
          failure.addSuppressed(restore)
      }

  def prepare(spark: SparkSession, meta: MvMetadata, policy: RefreshPolicy): MvMetadata = {
    val requested        = MvMetadata.refreshPolicyProperties(policy)
    val needsIncremental = policy == RefreshPolicy.Incremental || policy == RefreshPolicy.IncrementalStrict
    lazy val plan        = spark.sql(meta.querySql).queryExecution.analyzed
    lazy val sourceFreeClassification =
      if (meta.refreshType != RefreshTypeCode.FullRefresh || meta.sourceTables.nonEmpty) None
      else if (FullSourceSnapshot.isConstant(plan)) Some(StaticClassification)
      else if (hasSparkGenerator(plan))
        Some(authoritativeFullRefreshClassification(RefreshTypeCode.FullRefreshName, "no_real_delta"))
      else None
    val clocked =
      if (meta.refreshType == RefreshTypeCode.FullRefresh && needsIncremental)
        ClockedCdf.admit(spark, policy, meta.querySql, plan, meta.sourceTables, meta.properties)
      else None
    if (policy == RefreshPolicy.IncrementalStrict) {
      // A registered view keeps the clock binding CREATE gave it, so only an unbound clock counts.
      val bound = clocked.nonEmpty || meta.properties.contains(ClockedCdf.Property) ||
        meta.properties.contains(DeltaSourcePolicy.Property)
      val varying = MvDeterminism
        .varyingExpressions(clocked.fold(plan)(_.plan.frozen))
        .filterNot(e => bound && MvDeterminism.isTimeDependent(e))
      val memo = new UniqueKeys.Memo
      // REFRESH of a backed view runs its restored initial load, not the definition, so its window must be taken out
      // of both. One that keeps hidden ordinal keys takes it out of the restored load alone, which carries them.
      val restored = meta.properties
        .get(SparkExpressionPrepass.RestoredInitialLoadProperty)
        .filter(_ => meta.usesBackingDataTable)
        .flatMap(sql => scala.util.Try(spark.sql(sql).queryExecution.analyzed).toOption)
      val carried = restored.nonEmpty && HiddenOrdinalKeys.decode(meta.properties).nonEmpty
      // Which DISTINCT lookups a refresh counts, and which window changes it traces, are properties of the program it
      // runs, which ALTER compiles only for a view that needs one of those checks.
      lazy val dry = scala.util
        .Try(MvDryCompile.dryCompile(spark, meta.name, meta.querySql, policy = policy, properties = meta.properties))
        .toOption
      lazy val distinctProof =
        if (DeduplicatedLookups.unmaintained(plan, meta.refreshType).isEmpty)
          None
        else dry.map(result => NestedDistinctMembership.proof(result.compiled.sql))
      // So is whether it rewrites the change of an aggregate below another, for a view that aggregates another
      // aggregate's groups.
      lazy val groupProof =
        if (!NestedGroups.nested(plan)) None
        else dry.map(result => NestedGroupChanges.proof(result.compiled.sql))
      val findings = Incrementalization.determinism(spark, plan, varying, memo) ++
        unscopedFindings(
          spark,
          meta,
          policy,
          plan,
          meta.refreshType,
          restored,
          carried,
          bound,
          distinctProof,
          groupProof
        )
      if (findings.nonEmpty) reject(meta, policy, findings.head.code + Incrementalization.lines(findings))
      // As CREATE and EXPLAIN do, trace a change to each input to the window partitions or groups the refresh repairs,
      // in the plan it runs, and refuse with the refresh's reason a change it couldn't trace (#458, #498).
      refuseUntraced(
        spark,
        meta,
        policy,
        plan,
        meta.refreshType,
        restored,
        bound,
        dry.fold(Seq.empty[String])(_.rewrittenStatements)
      )
    }
    if (policy == RefreshPolicy.Full) {
      val obsolete = Set(
        MvMetadata.CompiledInitialLoadSqlKey,
        SparkExpressionPrepass.RestoredInitialLoadProperty,
        HiddenOrdinalKeys.Property,
        MvMetadata.LastCostModelHintKey,
        CdfCreateSnapshots.Property,
        ClockedCdf.Property,
        ClockedCdf.UnionPushdownProperty,
        ClockWindow.Property,
        "_ivm_grouped_window_input_v1",
        "_ivm_group_keys",
        "_ivm_count_col",
        "_ivm_having_pred",
        MvMetadata.BackingViewSuffixKey
      )
      val retained = meta.properties.filterNot { case (key, _) =>
        obsolete.contains(key) || key.startsWith("_ivm_compile_cache")
      }
      val backing =
        if (meta.usesBackingDataTable) Map(MvMetadata.BackingDataTableKey -> "true") else Map.empty[String, String]
      meta.copy(
        refreshType = RefreshTypeCode.FullRefresh,
        refreshTypeName = RefreshTypeCode.FullRefreshName,
        properties = retained ++ backing ++ requested ++ MvMetadata.cascadeViewDeltaProperties(true) ++
          MvMetadata.refreshClassificationProperties(RefreshTypeCode.FullRefreshName, "policy_full")
      )
    } else if (clocked.nonEmpty) {
      val program = clocked.get
      ChangePropagationFactory
        .forSession(spark)
        .validateSources(spark, meta.sourceTables.filterNot(LogInputs.recorded(meta.properties).contains))
      val c = program.classification
      // A full refresh never ran the load its compile stored, which can still name the compile bridge's stand-ins for
      // Spark-only expressions (#447). A clocked program, as CREATE gives one, has no compiled load; a restored load
      // stays only to carry hidden ordinal keys.
      val compiledLoad = meta.properties.keySet.filter { key =>
        key == MvMetadata.CompiledInitialLoadSqlKey || key.startsWith("_ivm_compile_cache") ||
        key == SparkExpressionPrepass.RestoredInitialLoadProperty &&
        !meta.properties.contains(HiddenOrdinalKeys.Property)
      }
      meta.copy(
        refreshType = c.refreshType,
        refreshTypeName = c.refreshTypeName,
        properties = meta.properties -- compiledLoad -- Seq(ClockedCdf.UnionPushdownProperty, ClockWindow.Property) ++
          requested ++ program.state ++ MvMetadata.cascadeViewDeltaProperties(c.emitsCascadeViewDelta) ++
          MvMetadata.refreshClassificationProperties(c.compileRefreshTypeName, c.reason)
      )
    } else if (sourceFreeClassification.nonEmpty) {
      val classification = sourceFreeClassification.get
      if (needsIncremental && classification.refreshType == RefreshTypeCode.FullRefresh)
        reject(meta, policy, classification.reason)
      val staticSettingsProperties =
        if (classification.refreshType == RefreshTypeCode.Static)
          Map(FullSourceSnapshot.StaticIgnoresBinaryStyleKey -> (!FullSourceSnapshot.usesBinary(plan)).toString)
        else Map.empty[String, String]
      meta.copy(
        refreshType = classification.refreshType,
        refreshTypeName = classification.refreshTypeName,
        properties = meta.properties -- Seq(
          MvMetadata.CompiledInitialLoadSqlKey,
          SparkExpressionPrepass.RestoredInitialLoadProperty
        ) ++ requested ++ staticSettingsProperties ++ MvMetadata.cascadeViewDeltaProperties(
          classification.emitsCascadeViewDelta
        ) ++
          MvMetadata.refreshClassificationProperties(classification.compileRefreshTypeName, classification.reason)
      )
    } else if (meta.refreshPolicy != RefreshPolicy.Full) {
      if (needsIncremental && meta.refreshType == RefreshTypeCode.FullRefresh)
        reject(
          meta,
          policy,
          meta.properties.getOrElse(MvMetadata.RefreshReasonKey, "definition is not incrementally maintainable")
        )
      meta.copy(properties = meta.properties ++ requested)
    } else {
      val (sources, schemas, compileSchemas, shortToQual) = collectSourceSchemas(plan)
      require(sources.toSet == meta.sourceTables.toSet, "Source bindings changed since CREATE")
      requireDistinctCdfSourceNames(spark, sources)
      // A view switched to an incremental policy reads its sources without a change data feed from their logs.
      val propagation = ChangePropagationFactory.forSession(spark)
      val logInputs =
        (LogInputs.recorded(meta.properties) ++
          (if (propagation.mode == ChangeFeedMode.Cdf) LogInputs.eligible(spark, sources) else Nil)).distinct
      propagation.validateSources(spark, sources.filterNot(logInputs.contains))
      val binding = requirePinBinding(
        spark,
        SparkTimeTravelSql.PinIdentityOperation.Refresh,
        meta.name,
        meta.querySql,
        sources,
        shortToQual,
        meta.properties
      )
      val facts = WorkloadFactsRegistry
        .forRefresh()
        .discover(
          spark,
          sources,
          resolvedSourceSchemas = schemas -- binding.resolvedPins.map(_.operationalSource.alias)
        )
      val compiler = OpenIvmCompilers.forSession(spark)
      val request = CompileRequest(
        viewName = meta.name.table,
        viewSql = meta.querySql,
        sources = compileSchemas,
        sourceQualifiedNames = binding.friendlyByShort,
        sourceSnapshotPinnedPaths = pinnedPathByShort(binding),
        facts = WorkloadFacts(
          fkRelations = facts.fkRelations,
          uniqueKeys = facts.uniqueKeys
        )
      )
      val bridge = SparkExpressionPrepass.prepare(
        meta.querySql,
        spark.sessionState.conf.caseSensitiveAnalysis,
        Some(compiler.compileCacheTier(request).split(":").last),
        Some(plan)
      )
      var overrideClass = Option.empty[EffectiveClassification]
      val compiled =
        try compiler.compile(request.copy(viewSql = bridge.nativeSql))
        catch {
          case _: OpenIvmCompileException =>
            overrideClass = Some(authoritativeFullRefreshClassification("COMPILE_FAILED", "compile_failed"))
            CompiledRefresh(RefreshTypeCode.FullRefresh, RefreshTypeCode.FullRefreshName, "", "")
        }
      // A table an earlier build created keeps each column a ranking function feeds at the type it stores.
      lazy val sparkInitialLoadSql =
        restoreSparkInitialLoad(
          compiled,
          bridge,
          request,
          ExactDecimalAverage.definitionColumns(plan),
          RankingCasts.storedAsDefined(
            RankingCasts.definitionColumns(plan),
            Try(DeltaLog.forTable(spark, new Path(meta.location)).update().metadata.schema).getOrElse(new StructType())
          )
        )
      val topK =
        validateTopKViewSpec(
          spark,
          extractTopKViewSpec(spark, meta.querySql),
          sparkInitialLoadSql,
          plan.output.map(_.name)
        )
      val publicationHaving = publicationHavingPredicate(spark, compiled.refreshType, bridge, plan, sparkInitialLoadSql)
      val having            = publicationHaving.toOption.flatten
      val classification = classifyEffectiveRefreshType(
        compiled,
        meta.name.table,
        topK,
        computeSimpleProjectionHasDataApply(
          spark,
          compiled,
          meta.name,
          meta.location,
          schemas,
          binding.friendlyByShort,
          pinnedClauseByShort(binding),
          pinnedPathByShort(binding)
        ),
        computeUpstreamSnapshotTriggerDetail(computeUpstreamMvByQual(spark, sources)),
        having,
        computeAggregateHavingDataColumns(spark, compiled, meta.querySql, sparkInitialLoadSql),
        overrideClass,
        publicationHaving.swap.toOption,
        unmaintained(plan)
      )
      if (needsIncremental && classification.refreshType == RefreshTypeCode.FullRefresh)
        reject(meta, policy, classificationReason(classification, publicationHaving.swap.toOption))
      val incremental = classification.refreshType != RefreshTypeCode.FullRefresh
      // Spark cannot run every program the compiler emits. One it cannot run is handled as at CREATE.
      val (verdict, refreshProgram) =
        if (!incremental) (classification, Seq.empty[String])
        else {
          val (validated, statements, _) = MvDryCompile
            .validatedProgram(
              spark,
              meta.name,
              classification,
              refuse = if (needsIncremental) Some((detail: String) => reject(meta, policy, detail)) else None,
              program = candidate =>
                MvDryCompile.dryRewrite(
                  spark,
                  meta.name,
                  meta.location,
                  compiled,
                  candidate,
                  topK,
                  meta.querySql,
                  schemas,
                  binding.friendlyByShort,
                  binding.resolvedPins,
                  bridge,
                  pathBindUserFullQuery(meta.name, meta.querySql, binding, sources, binding.resolvedPins)
                )
            )
          (validated, statements)
        }
      val maintained = verdict.refreshType != RefreshTypeCode.FullRefresh
      if (maintained && MvDeterminism.varyingExpressions(plan).nonEmpty && !FeatureGate.allowNonDeterministic(spark))
        reject(meta, policy, "definition contains random or time-dependent expressions")
      // The STRICT checks above judged the full recompute this view held. Judge the program this switch compiled, over
      // the load its refresh then runs from the view's backing table, before anything is written (#458).
      if (policy == RefreshPolicy.IncrementalStrict && maintained) {
        val restored =
          if (!meta.usesBackingDataTable || compiled.initialLoadSql.isEmpty) None
          else Try(spark.sql(sparkInitialLoadSql).queryExecution.analyzed).toOption
        val bound =
          meta.properties.contains(ClockedCdf.Property) || meta.properties.contains(DeltaSourcePolicy.Property)
        lazy val proof = NestedDistinctMembership.proof(compiled.sql)
        lazy val groups =
          if (!NestedGroups.nested(plan)) None else Some(NestedGroupChanges.proof(compiled.sql))
        val findings =
          unscopedFindings(
            spark,
            meta,
            policy,
            plan,
            verdict.refreshType,
            restored,
            carried = false,
            bound,
            Some(proof),
            groups
          )
        if (findings.nonEmpty) reject(meta, policy, findings.head.code + Incrementalization.lines(findings))
        refuseUntraced(spark, meta, policy, plan, verdict.refreshType, restored, bound, refreshProgram)
      }
      val havingPred = having.filter(_ => maintained)
      val suffix     = topK.suffixSql.filter(_ => maintained)
      if ((suffix.nonEmpty || havingPred.nonEmpty) && !meta.usesBackingDataTable)
        reject(meta, policy, "this incremental strategy requires a public view over a backing table")
      val initial = if (maintained && compiled.initialLoadSql.nonEmpty) {
        Map(
          MvMetadata.CompiledInitialLoadSqlKey               -> compiled.initialLoadSql,
          SparkExpressionPrepass.RestoredInitialLoadProperty -> sparkInitialLoadSql
        )
      } else Map.empty[String, String]
      val properties = meta.properties ++ requested ++ initial ++
        MvMetadata.cascadeViewDeltaProperties(verdict.emitsCascadeViewDelta) ++
        MvMetadata.refreshClassificationProperties(verdict.compileRefreshTypeName, verdict.reason) ++
        Map("_ivm_group_keys" -> extractGroupKeys(plan).mkString(",")) ++
        extractCountStarAlias(plan).map("_ivm_count_col" -> _) ++ havingPred.map("_ivm_having_pred" -> _) ++
        suffix.map(MvMetadata.BackingViewSuffixKey -> _) ++ LogInputs.record(spark, logInputs)
      meta.copy(
        refreshType = verdict.refreshType,
        refreshTypeName = verdict.refreshTypeName,
        properties = properties
      )
    }
  }
}
