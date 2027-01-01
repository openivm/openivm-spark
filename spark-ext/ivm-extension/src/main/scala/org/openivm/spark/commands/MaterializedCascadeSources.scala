package org.openivm.spark.commands

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.{AnalysisException, SparkSession}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.{DeltaLog, Snapshot}
import org.openivm.spark.common.{
  DeltaTableVersion,
  MvCatalog,
  MvMetadata,
  PathInputs,
  SourceLedgerEntry,
  StagingCatalog,
  StagingDelta,
  SessionCatalogLookup,
  StreamingDependencyCatalog
}
import org.openivm.spark.compiler.SparkTimeTravelSql
import org.openivm.spark.streaming.{StreamingDependencyWitness, StreamingTableCascadeTarget, StreamingTableMetadata}

import java.util.Locale
import scala.collection.mutable
import scala.util.control.NonFatal

/** One discovery pass only. Admission must observe the catalog and all physical bindings again under lock.
  *
  * A pass reads the relations a view's sources name only for the views [[childrenOf]] cannot rule out from their
  * records, never for every view in the lakehouse: each read lists a Delta log, which an object store makes slow. A
  * pass that verifies a plan under the DROP's guards reuses what the planning pass read of every relation that reads
  * none of the plan's targets ([[MaterializedCascadeSources.Observed]]).
  */
private[spark] final class MaterializedCascadeSources(
    spark: SparkSession,
    observed: MaterializedCascadeSources.Observed = MaterializedCascadeSources.Observed.Empty
) {
  import CdfCreateSnapshots.Recorded
  import MaterializedCascadeSources.Relation
  import MvCommandHelper._

  private lazy val views = MvCatalog.list(spark).zipWithIndex.map { case (meta, order) => new Inputs(meta, order) }
  private lazy val readerIndex = new ReaderIndex
  private val logs             = mutable.Map.empty[String, DeltaLog]
  private val prefetched       = mutable.Set.empty[String]
  private val resolved         = mutable.Map.empty[String, Option[Relation]]
  private val ledgers          = mutable.Map.empty[String, Option[SourceLedgerEntry]]
  private val matches          = spark.sessionState.conf.resolver
  private lazy val hconf       = spark.sessionState.newHadoopConf()

  /** Opens together the Delta logs of the session-catalog tables among `sources` that this pass has not read yet. */
  private def prefetch(sources: Seq[String]): Unit = {
    val pending = sources.distinct.filterNot { source =>
      prefetched(source) || resolved.contains(source) || observed.reusable(source).nonEmpty
    }
    prefetched ++= pending
    if (pending.nonEmpty && spark.catalog.currentCatalog() == "spark_catalog")
      logs ++= DeltaTableVersion.catalogLogs(spark, pending)
  }

  private def relation(source: String): Option[Relation] =
    resolved.getOrElseUpdate(source, observed.reusable(source).orElse(read(source)))

  private def read(source: String): Option[Relation] =
    try {
      logs.get(source) match {
        case Some(log) => Some(new Relation(Set(normalizeDeltaPath(log.dataPath)), Some(log.update())))
        case None =>
          val plan  = spark.table(source).queryExecution.analyzed
          val paths = analyzedDeltaPaths(plan)
          // A view containing several leaves is not a registration for its first leaf.
          val log = readDeltaPaths(plan).filter(_.size == 1).flatMap(_ => DeltaTableVersion.deltaLogFromPlan(plan))
          Some(new Relation(paths, log.map(_.update())))
      }
    } catch {
      case e: AnalysisException
          if SparkCommandCompat.errorCondition(e).exists(Set("TABLE_OR_VIEW_NOT_FOUND", "SCHEMA_NOT_FOUND")) =>
        None
      case e: AnalysisException => Some(wedged(source).getOrElse(throw e))
    }

  /** What this pass read of the relations its views' sources name, for the pass that verifies, under the DROP's
    * guards, the plan of `targets` it found.
    */
  def observations(targets: Seq[StreamingTableCascadeTarget]): MaterializedCascadeSources.Observed =
    new MaterializedCascadeSources.Observed(
      resolved.collect { case (source, Some(relation)) => source -> relation }.toMap,
      targets.map(target => normalizeDeltaPath(new Path(target.dataPath)) -> target.deltaTableId)
    )

  /** The public view of a HAVING or Top-K view whose stopped switch pinned a version that no RESTORE returns to
    * resolves nothing, but it reads that view's backing table (#344). A source may name the view by the database a
    * managed lakehouse reports for it, rather than the one its row was published in.
    */
  private def wedged(source: String): Option[Relation] =
    scala.util
      .Try {
        val name = spark.sessionState.sqlParser.parseMultipartIdentifier(source) match {
          case Seq(catalog, database, table) => TableIdentifier(table, Some(database), Some(catalog))
          case Seq(database, table)          => TableIdentifier(table, Some(database))
          case Seq(table)                    => TableIdentifier(table)
        }
        MvCatalog.lookupForRelation(spark, MvCatalog.publishedName(spark, name))
      }
      .toOption
      .flatten
      .filter(meta => meta.usesBackingDataTable && RefreshPolicyTransition.wedgedPin(spark, meta).nonEmpty)
      .map { meta =>
        val log = DeltaLog.forTable(spark, new Path(meta.location))
        new Relation(Set(normalizeDeltaPath(log.dataPath)), Some(log.update()))
      }

  private def ledger(source: String): Option[SourceLedgerEntry] =
    ledgers.getOrElseUpdate(source, StagingCatalog.ledger(spark, source))

  private def registrationPredates(parts: Seq[String], created: Long): Boolean =
    parts match {
      case Seq(db, table) if spark.catalog.currentCatalog() == "spark_catalog" =>
        val registered = SessionCatalogLookup.getTableMetadata(spark, TableIdentifier(table, Some(db)))
        registered.createTime > 0L && registered.createTime <= created
      case _ => false
    }

  private def nameKey(parts: Seq[String]): Seq[String] =
    StreamingTableMetadata.qualifiedNameParts(spark, parts).map(_.toLowerCase(Locale.ROOT))

  private final class Inputs(val meta: MvMetadata, val order: Int) {
    val key                  = metaName(meta.name)
    val deps                 = readMvDependencyMap(meta.properties)
    private val replacements = mutable.Map.empty[String, Boolean]

    def pendingReplacement(source: String): Boolean =
      replacements.getOrElseUpdate(
        source,
        StagingCatalog
          .collectForView(spark, key, Seq(source), meta.changeWatermarks)
          .exists(_.opType == StagingDelta.OpTypes.Overwrite)
      )

    def refuse(reason: String): Nothing =
      throw new AnalysisException(
        "_LEGACY_ERROR_TEMP_2273",
        Map("message" -> s"Cannot prove materialized cascade for '$key': $reason; verify the source registrations")
      )

    lazy val recorded: Seq[Recorded] =
      try {
        val captured = meta.properties.get(CdfCreateSnapshots.Property).toSeq.flatMap(CdfCreateSnapshots.decode)
        if (meta.properties.contains(CdfCreateSnapshots.Property)) {
          val names = captured.filter(_.tracked).map(_.name)
          if (captured.map(_.name).distinct.size != captured.size || names.toSet != meta.sourceTables.toSet)
            refuse("ambiguous CREATE source vector")
        }
        val full = meta.properties.get(FullSourceSnapshot.Key).toSeq.flatMap { encoded =>
          FullSourceSnapshot
            .decode(encoded)
            ._2
            .sources
            .map(s => Recorded(s.name, s.path, s.tableId, s.version, meta.sourceTables.contains(s.name)))
        }
        val rows = captured ++ full
        if (
          rows.exists(r =>
            r.version < 0L || r.tableId.isEmpty || r.dataPath.isEmpty || (!r.tracked && r.name != r.dataPath)
          )
        )
          refuse("invalid source snapshot")
        rows
      } catch {
        case e: AnalysisException => throw e
        case NonFatal(_)          => refuse("invalid stored source identities")
      }

    lazy val stored =
      try StreamingDependencyWitness.storedSources(meta)
      catch {
        case e: AnalysisException => throw e
        case NonFatal(_)          => refuse("invalid managed parent generations")
      }

    lazy val pins = meta.properties.get(SparkTimeTravelSql.PinnedSourceIdentitiesPropertyKey).toSeq.flatMap { _ =>
      persistedPinnedSources(meta.properties, meta.sourceTables).getOrElse(refuse("invalid source pins"))
    }
  }

  // For diagnostics when the live graph cannot be verified. A recorded edge alone
  // never admits a target to the DROP plan.
  private[commands] def recordedDependents(root: String, failure: Throwable): Seq[String] = {
    val found = mutable.LinkedHashMap.empty[String, String]
    def visit(parent: String): Unit = {
      def add(identity: String, name: Seq[String]): Unit =
        if (identity != root && !found.contains(identity)) {
          found.update(identity, StreamingTableMetadata.qualifiedNameParts(spark, name).mkString("."))
          visit(identity)
        }
      views.foreach { view =>
        if (
          view.deps.exists(_.exists(d => StreamingDependencyCatalog.materializedIdentity(d.key) == parent)) ||
          view.stored.exists(_.exists(_.parentIdentity == parent))
        ) add(StreamingDependencyCatalog.materializedIdentity(view.key), view.meta.name.nameParts)
      }
      StreamingDependencyCatalog.directChildren(spark, parent).foreach(c => add(c.identity, c.name))
    }
    try visit(root)
    catch {
      case NonFatal(error) => if (error ne failure) failure.addSuppressed(error)
    }
    found.values.toVector
  }

  private final class ReaderIndex {
    private type Readers = mutable.ArrayBuffer[Inputs]
    private val identities = mutable.Map.empty[String, Readers]
    private val paths      = mutable.Map.empty[String, Readers]
    private val ids        = mutable.Map.empty[String, Readers]
    private val names      = mutable.Map.empty[Seq[String], Readers]
    private val leaves =
      if (spark.sessionState.conf.caseSensitiveAnalysis) new java.util.TreeMap[String, Readers]()
      else new java.util.TreeMap[String, Readers](String.CASE_INSENSITIVE_ORDER)
    val fallback = mutable.ArrayBuffer.empty[Inputs]

    private def add[K](index: mutable.Map[K, Readers], key: K, view: Inputs): Unit =
      index.getOrElseUpdate(key, mutable.ArrayBuffer.empty) += view

    views.foreach { view =>
      try {
        if (view.deps.isLeft || view.stored.isEmpty) fallback += view
        else {
          val direct = view.deps.toOption.toSeq.flatten
          val stored = view.stored.toSeq.flatten
          val locations =
            direct.map(d => normalizeDeltaPath(normalizedDeltaPath(d.deltaLogDataPath)) -> d.deltaTableMetadataId) ++
              stored.map(e => normalizeDeltaPath(new Path(e.parentPath)) -> e.parentDeltaTableId) ++
              view.recorded.map(s => normalizeDeltaPath(new Path(s.dataPath)) -> s.tableId) ++
              view.pins.map { p =>
                val source = p.operationalSource
                normalizeDeltaPath(normalizedDeltaPath(source.deltaLogDataPath)) -> source.deltaTableMetadataId
              }
          val parts      = view.meta.sourceTables.map(spark.sessionState.sqlParser.parseMultipartIdentifier)
          val pathInputs = parts.flatMap(parts => PathInputs.pathOf(parts)).map(p => deltaDataPath(hconf, p.toString))
          direct.foreach(d => add(identities, StreamingDependencyCatalog.materializedIdentity(d.key), view))
          stored.foreach(e => add(identities, e.parentIdentity, view))
          locations.foreach { case (path, id) =>
            add(paths, path, view)
            if (id.nonEmpty) add(ids, id, view)
          }
          pathInputs.foreach(add(paths, _, view))
          parts.foreach { p =>
            add(names, nameKey(p), view)
            leaves.computeIfAbsent(p.last, _ => mutable.ArrayBuffer.empty) += view
          }
        }
      } catch {
        // Keep the original per-parent validation and refusal for records we could not index.
        case NonFatal(_) => fallback += view
      }
    }

    def initial(parent: StreamingTableCascadeTarget, path: String): Iterator[Inputs] =
      identities.get(parent.identity).iterator.flatten ++ paths.get(path).iterator.flatten ++
        ids.get(parent.deltaTableId).iterator.flatten ++ Option(leaves.get(parent.name.last)).iterator.flatten

    def named(name: Seq[String]): Iterator[Inputs] = names.get(name).iterator.flatten
  }

  def childrenOf(parent: StreamingTableCascadeTarget, unlinked: Boolean): Seq[MvMetadata] = {
    val path      = normalizeDeltaPath(new Path(parent.dataPath))
    val id        = parent.deltaTableId
    val isView    = parent.kind == "materialized"
    val key       = parent.identity.stripPrefix("materialized:")
    val qualified = StreamingTableMetadata.qualifiedNameParts(spark, parent.name)
    val fullName  = qualified.takeRight(2).mkString(".")
    def touches(location: String, tableId: String): Boolean =
      normalizeDeltaPath(new Path(location)) == path || (id.nonEmpty && tableId == id)
    def exact(location: String, tableId: String): Boolean =
      id.nonEmpty && tableId == id && normalizeDeltaPath(new Path(location)) == path
    // Dependency maps and pins record a location as normalizeDeltaPath gives it: a URI, in which a space is %20 (#463).
    def touchesRecorded(normalized: String, tableId: String): Boolean =
      touches(normalizedDeltaPath(normalized).toString, tableId)
    def exactRecorded(normalized: String, tableId: String): Boolean =
      exact(normalizedDeltaPath(normalized).toString, tableId)

    lazy val original = relation(StreamingTableMetadata.quoteMultipart(parent.name)).flatMap(_.snapshot).filter { s =>
      exact(s.deltaLog.dataPath.toString, s.metadata.id)
    }

    // Names that a reader's relation binds to this parent now. Every view that reads one of them reads this parent.
    val boundNames = mutable.Set.empty[Seq[String]]

    // A view's records name every managed parent it read at CREATE: an MV in its dependency map, an MV or a streaming
    // table in its stored generations, a table in its recorded snapshots and pins. Only a view whose records, or the
    // names its sources read, leave room for an edge to this parent has those relations read for it. Reading them for
    // every view would list the Delta log of every source in the lakehouse. A view without those records is read.
    def candidate(view: Inputs): Boolean =
      view.deps.isLeft || view.stored.isEmpty ||
        view.deps.exists(
          _.exists(d => (isView && d.key == key) || touchesRecorded(d.deltaLogDataPath, d.deltaTableMetadataId))
        ) ||
        view.stored.exists(
          _.exists(e => e.parentIdentity == parent.identity || touches(e.parentPath, e.parentDeltaTableId))
        ) ||
        view.recorded.exists(s => touches(s.dataPath, s.tableId)) ||
        view.pins.exists(p =>
          touchesRecorded(p.operationalSource.deltaLogDataPath, p.operationalSource.deltaTableMetadataId)
        ) ||
        view.meta.sourceTables.exists { source =>
          val parts = spark.sessionState.sqlParser.parseMultipartIdentifier(source)
          matches(parts.last, parent.name.last) || boundNames(nameKey(parts)) ||
          PathInputs.pathOf(parts).exists(p => deltaDataPath(hconf, p.toString) == path)
        }

    def child(view: Inputs): Boolean = {
      val meta = view.meta
      val direct = view.deps.toOption.toSeq.flatten.filter(d =>
        (isView && d.key == key) || touchesRecorded(d.deltaLogDataPath, d.deltaTableMetadataId)
      )
      if (
        direct.nonEmpty && !(isView && direct.size == 1 && direct.head.key == key &&
          exactRecorded(direct.head.deltaLogDataPath, direct.head.deltaTableMetadataId))
      )
        view.refuse(s"stale managed dependency on '${parent.identity}'")

      // A CREATE-time managed-parent generation proves the edge only when it binds this exact generation.
      val storedEdges = view.stored.toSeq.flatten.filter(_.parentIdentity == parent.identity)
      val storedExact = storedEdges.nonEmpty && storedEdges.forall(e =>
        exact(e.parentPath, e.parentDeltaTableId) && e.parentTableId == parent.tableId
      )

      val byPath = view.recorded.filterNot(_.tracked).filter(s => touches(s.dataPath, s.tableId))
      if (byPath.exists(s => !exact(s.dataPath, s.tableId) || (!unlinked && original.forall(_.version < s.version))))
        view.refuse(s"stale physical input for '${parent.identity}'")

      val named = meta.sourceTables.map { source =>
        val parts = spark.sessionState.sqlParser.parseMultipartIdentifier(source)
        val same =
          parts.size > 1 && StreamingTableMetadata.qualifiedNameParts(spark, parts).corresponds(qualified)(matches)
        val leaf   = matches(parts.last, parent.name.last)
        val live   = relation(source)
        val saved  = view.recorded.filter(s => s.tracked && s.name == source)
        val pins   = view.pins.filter(_.emitsResolved == source).map(_.operationalSource)
        val staged = if (isView || saved.nonEmpty || pins.nonEmpty) None else ledger(source)
        val claimed = saved.exists(s => touches(s.dataPath, s.tableId)) ||
          pins.exists(p => touchesRecorded(p.deltaLogDataPath, p.deltaTableMetadataId)) ||
          staged.exists(_.tableId == id)
        val reads = live.exists(r => r.paths.contains(path) || r.snapshot.exists(_.metadata.id == id))
        if (reads) boundNames += nameKey(parts)
        val created = meta.createdAt.getTime
        val newer   = live.flatMap(_.snapshot).flatMap(_.metadata.createdTime).exists(_ > created)
        // An MV source bound at CREATE to an unrelated generation was never this parent.
        val boundElsewhere = !same && !reads && !claimed && view.deps.toOption.exists(_.exists { d =>
          StreamingTableMetadata
            .qualifiedNameParts(spark, spark.sessionState.sqlParser.parseMultipartIdentifier(d.key))
            .corresponds(StreamingTableMetadata.qualifiedNameParts(spark, parts))(matches) &&
          !touchesRecorded(d.deltaLogDataPath, d.deltaTableMetadataId)
        })
        lazy val leafDependencies = view.deps.toOption.toSeq.flatten.filter { d =>
          matches(spark.sessionState.sqlParser.parseMultipartIdentifier(d.key).last, parts.last)
        }
        // CTAS or a second reader can advance the shared ledger to a different registration,
        // including an older Delta table. Timestamps can veto an edge, never establish one.
        if (
          staged.nonEmpty && (reads || claimed || original.flatMap(_.metadata.createdTime).forall(_ <= created)) &&
          !boundElsewhere && view.pendingReplacement(source) &&
          (reads || claimed || newer || live.isEmpty || !registrationPredates(parts, created))
        ) view.refuse(s"source '$source' has an unconsumed replacement")
        // A restored edge can outlive both relations. For an unlinked parent the caller
        // also requires an archive event binding BOTH generations before retiring the row.
        if (boundElsewhere) false
        else if (
          ((isView && direct.nonEmpty && original.isEmpty && live.isEmpty) || (unlinked && live.isEmpty)) &&
          (same || claimed) && staged.forall(_.tableId == id) &&
          saved.forall(s => exact(s.dataPath, s.tableId)) &&
          pins.forall(p => exactRecorded(p.deltaLogDataPath, p.deltaTableMetadataId))
        ) true
        // The parent's own name now holds an unowned replacement at the registered location; the
        // exact dependency still binds the child to the retired generation.
        else if (
          isView && direct.nonEmpty && same && original.isEmpty && live.exists(_.paths == Set(path)) &&
          saved.forall(s => exact(s.dataPath, s.tableId)) &&
          pins.forall(p => exactRecorded(p.deltaLogDataPath, p.deltaTableMetadataId))
        ) true
        else if (same || claimed || reads) {
          // A pre-generation MV records no stored parents. Its qualified name may follow the exact live
          // generation only when that registration and table predate it and no replacement is pending.
          lazy val legacy = view.stored.isEmpty && same && staged.isEmpty && !newer &&
            !view.pendingReplacement(source) && registrationPredates(parts, created)
          val current = live.flatMap(_.snapshot).getOrElse(view.refuse(s"ambiguous or missing source '$source'"))
          if (
            !exact(current.deltaLog.dataPath.toString, current.metadata.id) ||
            saved.exists(s => !exact(s.dataPath, s.tableId) || s.version > current.version) ||
            pins.exists(p => !exactRecorded(p.deltaLogDataPath, p.deltaTableMetadataId)) ||
            staged.exists(s => s.tableId != id || s.version > current.version) ||
            (!isView && saved.isEmpty && pins.isEmpty && !storedExact && !legacy &&
              (parts.size == 1 || staged.isEmpty || newer))
          ) view.refuse(s"stale or unverified source generation for '$source'")
          true
        } else if (
          isView && leaf && parts.size > 1 && live.isEmpty && saved.isEmpty && pins.isEmpty &&
          leafDependencies.size == 1
        ) {
          // A managed lakehouse records a source under a database name its view's row does not spell, and that name
          // stops resolving once DDL outside OpenIVM drops the view (#377). The exact dependency map still names the
          // one managed view of this leaf the child read: this parent, or another registered view.
          val bound = leafDependencies.head
          touchesRecorded(bound.deltaLogDataPath, bound.deltaTableMetadataId)
        } else if (leaf && parts.size > 1 && live.isEmpty && (saved.nonEmpty || pins.nonEmpty)) {
          // No path or ID touches this parent. Only one consistent, immutable generation rules it out.
          val distinct = (saved.map(s => normalizeDeltaPath(new Path(s.dataPath)) -> s.tableId) ++
            pins.map(p =>
              normalizeDeltaPath(normalizedDeltaPath(p.deltaLogDataPath)) -> p.deltaTableMetadataId
            )).distinct
          if (id.isEmpty || distinct.size != 1) view.refuse(s"ambiguous source '$source'")
          false
        } else if (leaf && (live.flatMap(_.snapshot).isEmpty || parts.size == 1)) {
          // An encoded namespace may be unavailable after restart. A single-source fingerprint
          // can still prove the original qualified name and schema, never the generation by itself.
          if (
            !isView && parts.size == 2 && qualified.size == 3 && matches(
              qualified.head,
              spark.catalog.currentCatalog()
            ) &&
            live.isEmpty && saved.isEmpty && staged.isEmpty && pins.isEmpty && meta.sourceTables.size == 1 &&
            original.exists(s =>
              ledger(fullName).exists(p => p.tableId == id && p.version <= s.version) &&
                !view.pendingReplacement(fullName) && s.metadata.createdTime.exists(_ <= created) &&
                MvCatalog.schemaFingerprintMatches(
                  meta.sourceSchemaFingerprint,
                  Map(fullName -> s.schema),
                  readColumns = SourceReadColumns
                    .recorded(meta)
                    .flatMap(_.read.get(meta.sourceTables.head))
                    .map(read => fullName -> read)
                    .toMap
                )
            )
          ) true
          else view.refuse(s"ambiguous source '$source'")
        } else false
      }
      val found = named.contains(true) || byPath.nonEmpty
      if ((found && view.deps.isLeft) || (isView && found != direct.nonEmpty))
        view.refuse(s"unverified managed dependency on '${parent.identity}'")
      found
    }

    // Expand only the newly bound names; the last analysis of each candidate still decides whether it is a reader.
    val results                          = mutable.Map.empty[Inputs, Boolean]
    def unvisited(view: Inputs): Boolean = !(isView && view.key == key) && !results.contains(view)
    def fallback: Iterator[Inputs]       = readerIndex.fallback.iterator.filter(unvisited).filter(candidate)
    def pending(candidates: Iterator[Inputs]): Seq[Inputs] =
      candidates.filter(unvisited).toSet[Inputs].toVector.sortBy(_.order)
    @scala.annotation.tailrec
    def evaluate(round: Seq[Inputs]): Unit =
      if (round.nonEmpty) {
        prefetch(round.flatMap(_.meta.sourceTables))
        val before = boundNames.toSet
        round.foreach(view => results(view) = child(view))
        evaluate(pending(boundNames.iterator.filterNot(before).flatMap(readerIndex.named) ++ fallback))
      }
    evaluate(pending(readerIndex.initial(parent, path) ++ fallback))
    results.iterator.collect { case (view, true) => view }.toVector.sortBy(_.order).map(_.meta)
  }
}

private[spark] object MaterializedCascadeSources {

  private[commands] final class Relation(val paths: Set[String], val snapshot: Option[Snapshot]) {
    def reads(path: String, tableId: String): Boolean =
      paths.contains(path) || (tableId.nonEmpty && snapshot.exists(_.metadata.id == tableId))
  }

  /** The relations a discovery pass read, and the data paths and Delta table IDs of the plan it found. A pass that
    * verifies that plan under the DROP's guards reads again every relation that reads one of them, which the guards
    * protect, and reuses the others: no guard of the DROP protects them, and reading them again would hold the
    * cascade's guards across a listing of each one's Delta log.
    */
  final class Observed private[commands] (relations: Map[String, Relation], targets: Seq[(String, String)]) {
    private[commands] def reusable(source: String): Option[Relation] =
      relations.get(source).filterNot(relation => targets.exists { case (path, id) => relation.reads(path, id) })
  }

  object Observed {
    val Empty: Observed = new Observed(Map.empty, Nil)
  }
}
