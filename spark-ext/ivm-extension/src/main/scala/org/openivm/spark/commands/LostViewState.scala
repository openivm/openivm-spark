package org.openivm.spark.commands

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.catalog.CatalogTableType
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.actions.{Action, AddCDCFile, AddFile, CommitInfo, Metadata, Protocol, RemoveFile}
import org.openivm.spark.common.{
  DeltaCommitClassifier,
  DeltaTableVersion,
  FeatureGate,
  MvCatalog,
  OpenIvmViewStateLostException,
  SessionCatalogLookup
}
import org.openivm.spark.streaming.{StreamingDependencyWitness, StreamingTableMetadata}

import scala.util.Try

/** What OpenIVM left of a materialized view whose state this application does not have (#486). An application that
  * sets no `spark.openivm.stateSync.uri` keeps the state of a view outside every lakehouse only on its driver, so a new
  * driver finds the view's relations and Delta table, and no registration of it. With state sync, the state the
  * application restored can lack the view too: the view's state is at another state-sync location, as after the
  * setting or the home lakehouse that gives the location changed, it was removed, or it predates the view's CREATE.
  *
  * Only relations OpenIVM provably created count: a Delta table carrying a CREATE's markers at the location a CREATE of
  * that name stores it, behind a public view that reads exactly that table when the view has one, at a location no
  * registration claims. A commit a refresh tagged proves the view was registered and refreshed, which tells lost state
  * apart from a first CREATE that stopped before it registered the view; CREATE adopts that one as before.
  *
  * That shape proves no ownership under state sync, where another application's state-sync location can register the
  * same relations. There, DROP and CREATE OR REPLACE remove a lost view only where what its CREATE recorded at this
  * application's state-sync location proves it (RestoredGeneration, CreateRecoveryProof), and refuse otherwise.
  */
private[commands] object LostViewState {
  import MvCommandHelper._

  /** What is left of the view `name`: its backing table `data` when a public view reads it, its Delta table, whether a
    * refresh committed to it, and the registered views that read it.
    */
  final case class Leftover(
      name: TableIdentifier,
      data: Option[TableIdentifier],
      location: String,
      tableId: String,
      refreshed: Boolean,
      readers: Seq[TableIdentifier]
  )

  private val Window = 64L

  /** What OpenIVM left of the view `name` names, when the state this application has, or restored from its state-sync
    * location, holds no registration of the view. Only a registration it can read, and no row of the view's name, show
    * that: a failed lookup counts as a registration, as does one an interrupted CREATE left without its metadata, or a
    * restored row of a view the name held before, and the statement's own checks then decide as before. A relation at
    * a location that a DROP under state sync archived is left to the recovery of that generation.
    */
  def leftover(spark: SparkSession, name: TableIdentifier): Option[Leftover] =
    if (holdsRegistration(spark, name)) None
    else
      Try(find(spark, name)).toOption.flatten.flatMap { case (found, readers) =>
        Try(MvCatalog.listReadOnly(spark)).toOption.flatMap { registered =>
          val conf     = spark.sessionState.newHadoopConf()
          val resolver = spark.sessionState.conf.resolver
          def qualified(location: String) = {
            val path = new Path(location)
            path.getFileSystem(conf).makeQualified(path).toUri.normalize()
          }
          val at = qualified(found.location)
          if (
            registered.exists { meta =>
              qualified(meta.location) == at || resolver(meta.name.table, found.name.table) &&
              meta.name.database.forall(db => found.name.database.forall(resolver(db, _)))
            } || archived(spark, found.location)
          ) None
          else Some(found.copy(readers = registered.filter(meta => meta.sourceTables.exists(readers)).map(_.name)))
        }
      }

  /** [[leftover]] for a statement that maintains or checks the view, once a refresh committed to it. A table whose
    * CREATE sealed its registration at this state-sync location, and that no restored row registers, keeps the refusal
    * that [[RestoredGeneration]] gives such a lost publication.
    */
  def unmaintainable(spark: SparkSession, name: TableIdentifier): Option[Leftover] =
    leftover(spark, name)
      .filter(_.refreshed)
      .filter(_ => Try(RestoredGeneration.unpublished(spark, name).isEmpty).getOrElse(false))

  private def holdsRegistration(spark: SparkSession, name: TableIdentifier): Boolean =
    Try(MvCatalog.lookupReadOnly(spark, name).nonEmpty).getOrElse(true)

  // The view's relations, and which source names read them, when OpenIVM created them as `name`'s.
  private def find(spark: SparkSession, name: TableIdentifier): Option[(Leftover, String => Boolean)] = {
    if (spark.catalog.currentCatalog() != "spark_catalog" || name.catalog.exists(_ != "spark_catalog")) return None
    val view = MvCatalog.qualifiedName(spark, name).copy(catalog = None)
    if (!SessionCatalogLookup.tableExists(spark, view)) return None
    val relation = SessionCatalogLookup.getTableMetadata(spark, view)
    val backed   = relation.tableType == CatalogTableType.VIEW
    val data     = if (backed) dataTableId(view) else view
    if (backed && !SessionCatalogLookup.tableExists(spark, data)) return None
    val table = if (backed) SessionCatalogLookup.getTableMetadata(spark, data) else relation
    if (table.tableType == CatalogTableType.VIEW || !table.provider.exists(_.equalsIgnoreCase("delta"))) return None
    val conf               = spark.sessionState.newHadoopConf()
    def qualified(p: Path) = p.getFileSystem(conf).makeQualified(p).toUri.normalize()
    val location           = qualified(new Path(table.location))
    if (!Seq(data, TableIdentifier(data.table)).exists(id => qualified(new Path(mvLocation(spark, id))) == location))
      return None
    val snapshot = DeltaTableVersion.requireSnapshot(spark, table.location.toString)
    if (!snapshot.metadata.configuration.get(CreateRecoveryWatermarksMarker).contains("true")) return None
    if (
      backed && !readDeltaPaths(spark.table(sqlIdent(view)).queryExecution.analyzed)
        .contains(Set(normalizeDeltaPath(snapshot.deltaLog.dataPath)))
    ) return None
    val names = Seq(view, data).distinct.map(id => new SourceNames(spark, metaName(id)))
    Some(
      Leftover(
        view,
        if (backed) Some(data) else None,
        table.location.toString,
        snapshot.metadata.id,
        refreshed(snapshot.deltaLog, snapshot.version),
        Nil
      ) -> ((source: String) => names.exists(_(source)))
    )
  }

  // Whether a commit a refresh tagged is in the table's history, newest first.
  private def refreshed(log: DeltaLog, head: Long): Boolean =
    Iterator.iterate(head)(_ - Window).takeWhile(_ >= 0L).exists { end =>
      log
        .getChanges(math.max(0L, end - Window + 1L), failOnDataLoss = false)
        .takeWhile(_._1 <= end)
        .exists { case (_, actions) =>
          actions.exists {
            case info: CommitInfo => info.userMetadata.exists(DeltaCommitClassifier.refreshTagged)
            case _                => false
          }
        }
    }

  /** Whether CREATE IF NOT EXISTS may adopt the table of `left` and rebuild the view's state there: a refresh tagged the
    * newest commit that changed its rows, metadata or protocol, so no write outside OpenIVM changed it since, and it
    * records `queryHash`, the query hash that the statement names.
    */
  def adoptable(spark: SparkSession, left: Leftover, queryHash: Option[String]): Boolean =
    Try {
      val snapshot = DeltaTableVersion.requireSnapshot(spark, left.location)
      val recorded = snapshot.metadata.configuration.collectFirst {
        case (key, hash) if key.equalsIgnoreCase(MaterializedViewLifecycle.QueryHashKey) => hash
      }
      snapshot.metadata.id == left.tableId && recorded == queryHash &&
      refreshedLast(snapshot.deltaLog, snapshot.version)
    }.getOrElse(false)

  // Whether a refresh tagged the newest commit that changes the table's rows, metadata or protocol.
  private def refreshedLast(log: DeltaLog, head: Long): Boolean =
    Iterator
      .iterate(head)(_ - Window)
      .takeWhile(_ >= 0L)
      .map { end =>
        log
          .getChanges(math.max(0L, end - Window + 1L), failOnDataLoss = false)
          .takeWhile(_._1 <= end)
          .toVector
          .reverseIterator
          .collectFirst {
            case (_, actions) if changes(actions) =>
              actions.exists {
                case info: CommitInfo => info.userMetadata.exists(DeltaCommitClassifier.refreshTagged)
                case _                => false
              }
          }
      }
      .collectFirst { case Some(tagged) => tagged }
      .getOrElse(false)

  private def changes(actions: Seq[Action]): Boolean = actions.exists {
    case add: AddFile                              => add.dataChange
    case remove: RemoveFile                        => remove.dataChange
    case _: AddCDCFile | _: Metadata | _: Protocol => true
    case _                                         => false
  }

  // A DROP under state sync archives the generation it retires, which a later CREATE recovers (RestoredGeneration).
  private def archived(spark: SparkSession, location: String): Boolean =
    StreamingDependencyWitness.configured(spark) &&
      Try(
        StreamingDependencyWitness.archivedPath(spark, StreamingTableMetadata.normalizePath(spark, new Path(location)))
      ).getOrElse(true)

  /** The refusal of `statement` on the view whose state was lost: what to run to maintain it again. `skipping` tells
    * whether the view reads an input that skips change commits, when the statement can tell.
    */
  def refusal(
      spark: SparkSession,
      left: Leftover,
      statement: String,
      skipping: Option[Boolean] = None
  ): OpenIvmViewStateLostException = {
    val view = sqlIdent(left.name)
    val cause =
      if (StreamingDependencyWitness.configured(spark))
        "OpenIVM created and refreshed it, but the OpenIVM state this Spark application restored from its " +
          s"state-sync location (${FeatureGate.StateSyncUriKey}, or the location its home lakehouse gives it) has " +
          "none of it: the view's state is at another location, as after that setting or the home lakehouse changed, " +
          "it was removed, or it predates the view's CREATE."
      else
        "OpenIVM created and refreshed it, but this Spark application has none of its OpenIVM state. An application " +
          s"that sets no ${FeatureGate.StateSyncUriKey} keeps the state of a view outside every lakehouse only on " +
          "its driver, so a new driver finds the view and none of its state."
    new OpenIvmViewStateLostException(
      view,
      s"$statement cannot maintain materialized view $view: $cause Nothing was changed. ${remedy(spark, left, skipping)}"
    )
  }

  private def remedy(spark: SparkSession, left: Leftover, skipping: Option[Boolean]): String = {
    val view = sqlIdent(left.name)
    val drop =
      if (left.readers.isEmpty)
        s"run DROP MATERIALIZED VIEW $view, which removes what OpenIVM left of it, then CREATE it again."
      else
        s"run DROP MATERIALIZED VIEW for ${left.readers.map(sqlIdent).mkString(", ")}, which read it, then DROP " +
          s"MATERIALIZED VIEW $view, which removes what OpenIVM left of it, then CREATE them again."
    val restore =
      if (StreamingDependencyWitness.configured(spark))
        s"If the view's state is at another state-sync location, set ${FeatureGate.StateSyncUriKey} back to that " +
          s"location. Otherwise rebuild the view: $drop"
      else
        s"${drop.capitalize} Set ${FeatureGate.StateSyncUriKey} when applications start to keep the state of their " +
          "views across drivers."
    val history = skipping match {
      case Some(false) => ""
      case Some(true) =>
        " Its inputs skip change commits, so a rebuild reads them as they are now and drops the rows that the " +
          "skipped commits deleted or updated."
      case None =>
        " A rebuild reads the view's inputs as they are now, so a view whose inputs skip change commits drops the " +
          "rows that the skipped commits deleted or updated."
    }
    restore + history
  }

  /** Refuses a DROP or CREATE OR REPLACE of the view while registered views read it, before anything changes. */
  def requireUnread(spark: SparkSession, left: Leftover, statement: String): Unit =
    if (left.readers.nonEmpty) {
      val view = sqlIdent(left.name)
      throw new OpenIvmViewStateLostException(
        view,
        s"$statement cannot remove what OpenIVM left of materialized view $view, whose OpenIVM state this Spark " +
          s"application does not have, while ${left.readers.map(sqlIdent).mkString(", ")} read it. Nothing was " +
          s"changed. ${remedy(spark, left, None)}"
      )
    }

  /** Removes what OpenIVM left of the view: its public view, its table and its Delta table's directory. Called under
    * the view's lifecycle locks, after [[requireUnread]], without state sync only (see [[removeProven]]); refuses when
    * the view changed since `left` was found.
    */
  def release(spark: SparkSession, left: Leftover): Unit = {
    val current = leftover(spark, left.name)
    if (!current.exists(found => found.tableId == left.tableId && found.location == left.location))
      throw new IllegalStateException(
        s"Materialized view ${sqlIdent(left.name)} changed while its DROP waited for its locks. Nothing was changed."
      )
    left.data.foreach(_ => spark.sql(s"DROP VIEW ${sqlIdent(left.name)}"))
    spark.sql(s"DROP TABLE IF EXISTS ${sqlIdent(left.data.getOrElse(left.name))}")
    val path = new Path(left.location)
    val fs   = path.getFileSystem(spark.sessionState.newHadoopConf())
    if (fs.exists(path)) {
      val id = DeltaTableVersion.requireSnapshot(spark, left.location).metadata.id
      if (id != left.tableId || !fs.delete(path, true))
        throw new java.io.IOException(s"Could not remove the Delta table of ${sqlIdent(left.name)} at ${left.location}")
    }
    DeltaLog.invalidateCache(spark, path)
  }

  /** [[CreateRecoveryProof.dropWrapper]] for `name`, whose state was lost when `left` is defined. Under state sync, a
    * wrapper of a view whose state was lost that its CREATE's receipt at this location cannot prove refuses typed: the
    * receipt binds the state-sync location the view was created under, so this one cannot tell a wrapper created under
    * another location from one changed, shared or unprovable since CREATE.
    */
  def dropWrapper(spark: SparkSession, name: TableIdentifier, left: Option[Leftover], statement: String): Boolean =
    try CreateRecoveryProof.dropWrapper(spark, name)
    catch {
      case error: IllegalStateException if StreamingDependencyWitness.configured(spark) && left.exists(_.refreshed) =>
        throw unremovable(spark, left.get, statement, Some(error))
    }

  /** Removes, under state sync, what is left of the view `name` whose state was lost (`left`), where what its CREATE
    * recorded at this state-sync location proves it: the sealed registration of a view in its own table, or the receipt
    * of a public view's wrapper. Refuses before anything changes otherwise.
    */
  def removeProven(spark: SparkSession, name: TableIdentifier, left: Leftover, statement: String): Unit = {
    val removed =
      (RestoredGeneration.holdsUnregistered(spark, name) &&
        RefreshMutex.withLocks(RestoredGeneration.unpublishedLocks(spark, name)) {
          MvCatalog.withLifecycle(spark, name)(RestoredGeneration.dropUnregistered(spark, name))
        }) ||
        RefreshMutex.withLocks(mvLockKeys(spark, name, None) ++ CreateRecoveryProof.wrapperLocks(spark, name)) {
          MvCatalog.withLifecycle(spark, name)(dropWrapper(spark, name, Some(left), statement))
        }
    if (!removed) throw unremovable(spark, left, statement)
  }

  /** The refusal of `statement`, which would remove what is left of the view whose state was lost, under state sync
    * where nothing that its CREATE recorded at this application's state-sync location proves the view's relations.
    */
  def unremovable(
      spark: SparkSession,
      left: Leftover,
      statement: String,
      cause: Option[Throwable] = None
  ): OpenIvmViewStateLostException = {
    val view      = sqlIdent(left.name)
    val relations = left.data.fold(s"DROP TABLE $view")(data => s"DROP VIEW $view and DROP TABLE ${sqlIdent(data)}")
    val error = new OpenIvmViewStateLostException(
      view,
      s"$statement cannot remove materialized view $view: the OpenIVM state this Spark application restored from its " +
        s"state-sync location (${FeatureGate.stateSyncUri(spark).getOrElse("")}) has none of it, and nothing that " +
        "its CREATE recorded at that location proves that OpenIVM made its relations, unchanged and used by no other " +
        "relation. Nothing was changed. If the view was created while this application used another state-sync " +
        s"location, set ${FeatureGate.StateSyncUriKey} back to that location and run DROP MATERIALIZED VIEW $view " +
        s"there. Otherwise, if no other relation uses its data, remove it with $relations, delete its data at " +
        s"${left.location}, and run CREATE again."
    )
    cause.foreach(error.initCause)
    error
  }
}
