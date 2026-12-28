package org.openivm.spark.commands

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.catalog.CatalogTableType
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.actions.CommitInfo
import org.openivm.spark.common.{
  DeltaCommitClassifier,
  DeltaTableVersion,
  FeatureGate,
  MvCatalog,
  OpenIvmViewStateLostException,
  SessionCatalogLookup
}
import org.openivm.spark.streaming.StreamingDependencyWitness

import scala.util.Try

/** What OpenIVM left of a materialized view whose state an earlier driver kept (#486). An application that sets no
  * `spark.openivm.stateSync.uri` keeps the state of a view outside every lakehouse only on its driver, so a new driver
  * finds the view's relations and Delta table, and no registration of it.
  *
  * Only relations OpenIVM provably created count: a Delta table carrying a CREATE's markers at the location a CREATE of
  * that name stores it, behind a public view that reads exactly that table when the view has one, at a location no
  * registration claims. A commit a refresh tagged proves the view was registered and refreshed, which tells lost state
  * apart from a first CREATE that stopped before it registered the view; CREATE adopts that one as before.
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

  /** What OpenIVM left of the view `name` names, when this application keeps its state on its driver and has no
    * registration of the view. A failed registration lookup fails the statement rather than count as a missing one.
    */
  def leftover(spark: SparkSession, name: TableIdentifier): Option[Leftover] =
    if (StreamingDependencyWitness.configured(spark) || MvCatalog.lookupReadOnly(spark, name).nonEmpty) None
    else unregistered(spark, name)

  /** The caller established that the view has no registration. */
  def unregistered(spark: SparkSession, name: TableIdentifier): Option[Leftover] =
    if (StreamingDependencyWitness.configured(spark)) None
    else
      Try(find(spark, name)).toOption.flatten.flatMap { case (found, readers) =>
        val registered = MvCatalog.listReadOnly(spark)
        val conf       = spark.sessionState.newHadoopConf()
        def qualified(location: String) = {
          val path = new Path(location)
          path.getFileSystem(conf).makeQualified(path).toUri.normalize()
        }
        val at = qualified(found.location)
        if (registered.exists(meta => qualified(meta.location) == at)) None
        else Some(found.copy(readers = registered.filter(meta => meta.sourceTables.exists(readers)).map(_.name)))
      }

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

  /** The refusal of `statement` on the view whose state was lost: what to run to maintain it again. */
  def refusal(spark: SparkSession, left: Leftover, statement: String): OpenIvmViewStateLostException = {
    val view = sqlIdent(left.name)
    new OpenIvmViewStateLostException(
      view,
      s"$statement cannot maintain materialized view $view: OpenIVM created and refreshed it, but this Spark " +
        s"application has none of its OpenIVM state. An application that sets no ${FeatureGate.StateSyncUriKey} " +
        "keeps the state of a view outside every lakehouse only on its driver, so a new driver finds the view and " +
        s"none of its state. Nothing was changed. ${remedy(left)}"
    )
  }

  private def remedy(left: Leftover): String = {
    val view = sqlIdent(left.name)
    val drop =
      if (left.readers.isEmpty)
        s"Run DROP MATERIALIZED VIEW $view, which removes what OpenIVM left of it, then CREATE it again."
      else
        s"Run DROP MATERIALIZED VIEW for ${left.readers.map(sqlIdent).mkString(", ")}, which read it, then DROP " +
          s"MATERIALIZED VIEW $view, which removes what OpenIVM left of it, then CREATE them again."
    s"$drop Set ${FeatureGate.StateSyncUriKey} when applications start to keep the state of their views across " +
      "drivers."
  }

  /** Refuses a DROP or CREATE OR REPLACE of the view while registered views read it, before anything changes. */
  def requireUnread(spark: SparkSession, left: Leftover, statement: String): Unit =
    if (left.readers.nonEmpty) {
      val view = sqlIdent(left.name)
      throw new OpenIvmViewStateLostException(
        view,
        s"$statement cannot remove what OpenIVM left of materialized view $view, whose OpenIVM state this Spark " +
          s"application does not have, while ${left.readers.map(sqlIdent).mkString(", ")} read it. Nothing was " +
          s"changed. ${remedy(left)}"
      )
    }

  /** Removes what OpenIVM left of the view: its public view, its table and its Delta table's directory. Called under
    * the view's lifecycle locks, after [[requireUnread]]; refuses when the view changed since `left` was found.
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
}
