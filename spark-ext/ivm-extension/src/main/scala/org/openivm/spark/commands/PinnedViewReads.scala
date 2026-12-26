package org.openivm.spark.commands

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.catalog.CatalogTable
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, View}
import org.openivm.spark.common.{
  DeltaTableVersion,
  FeatureGate,
  MvCatalog,
  MvMetadata,
  OpenIvmPinnedVersionRemovedException
}

import scala.util.Try

/** A refresh policy change pins a HAVING or Top-K view's public view to a version of its own Delta table while it
  * rewrites that table, and a change that stops after the rewrite leaves the pin. Once VACUUM removes that version's
  * files the view cannot be read in either layout (#379). Reading such a view refuses typed, before Spark scans a
  * file, instead of failing inside the scan. Reads of any other view, and of a pin whose files remain, are untouched,
  * and so is a command that holds the view's lock: REFRESH, DROP and CREATE OR REPLACE of the view, and the refresh
  * of a view that reads it, each refuse or rebuild it themselves.
  */
private[spark] object PinnedViewReads {
  import MvCommandHelper._

  private val checking = new ThreadLocal[java.lang.Boolean] {
    override def initialValue(): java.lang.Boolean = false
  }

  /** An analyzer check rule: `plan` is analyzed and not yet executed. */
  def check(spark: SparkSession)(plan: LogicalPlan): Unit =
    if (!checking.get() && FeatureGate.enabled(spark)) {
      val pinned = plan
        .collectWithSubqueries { case view: View if !view.isTempView => view }
        .flatMap(view => pin(view.desc).map(view -> _))
      if (pinned.nonEmpty) {
        // The lookups below analyze plans of their own.
        checking.set(true)
        try pinned.foreach { case (view, version) => refuseRemoved(spark, view, version) }
        finally checking.set(false)
      }
    }

  /** The version of its own backing table that a public view's text reads. */
  private def pin(desc: CatalogTable): Option[Long] = {
    val marker = s"${sqlIdent(dataTableId(TableIdentifier(desc.identifier.table)))} VERSION AS OF "
    desc.viewText.flatMap { text =>
      val at = text.indexOf(marker)
      if (at < 0) None else Try(text.substring(at + marker.length).takeWhile(_.isDigit).toLong).toOption
    }
  }

  private def refuseRemoved(spark: SparkSession, view: View, version: Long): Unit = {
    val name = TableIdentifier(view.desc.identifier.table, view.desc.identifier.database)
    def pinnedAt(meta: MvMetadata): Boolean =
      meta.properties.get(RefreshPolicyTransition.ViewPinVersionKey).contains(version.toString)
    // A failed check leaves the read to Spark, as before.
    val removed = Try {
      MvCatalog
        .lookupPublished(spark, name)
        .filter(pinnedAt)
        .orElse {
          // A managed lakehouse can report the view under a database its row was not published in; the table the view
          // reads is the registered one.
          DeltaTableVersion.deltaLogFromPlan(view.child).flatMap { log =>
            val home = normalizeDeltaPath(log.dataPath)
            MvCatalog.list(spark).find(meta => pinnedAt(meta) && normalizeDeltaPath(new Path(meta.location)) == home)
          }
        }
        .filterNot(meta => RefreshMutex.heldByCurrentThread(metaName(meta.name)))
        .filterNot(meta => RefreshPolicyTransition.restorable(spark, meta.location, version))
    }.toOption.flatten
    removed.foreach { meta =>
      val ident = sqlIdent(name)
      throw new OpenIvmPinnedVersionRemovedException(
        ident,
        version,
        s"Materialized view $ident cannot be read: its refresh policy change stopped after rewriting its Delta table " +
          s"and left the view on version $version of that table, whose files VACUUM has since removed. Nothing was " +
          s"read. ${RefreshPolicyTransition.wedgedRecovery(spark, ident, meta)}"
      )
    }
  }
}
