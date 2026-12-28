package org.openivm.spark.commands

import java.nio.file.{Files, LinkOption, Paths}

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{MvCatalog, RetainedDeltaRows, SessionCatalogLookup}
import org.openivm.spark.common.rocksdb.{OpenIvmStateBarrier, OpenIvmStateSync}

/** A CREATE holds the name's lifecycle lease. Its first retained source can open the per-view store
  * long before it prepares a registration or writes the target table.
  */
private[commands] final class RetainedCreateRegistration(spark: SparkSession, name: TableIdentifier) {
  private var window       = Option.empty[OpenIvmStateBarrier.ReplacementWindow]
  private var writingTable = false

  def beforeCapture(): Unit = {
    if (window.isEmpty && Files.notExists(RetainedCreateRegistration.path(spark, name), LinkOption.NOFOLLOW_LINKS))
      window = Some(OpenIvmStateBarrier.openReplacement(spark))
  }

  def beforeTableWrite(): Unit = writingTable = true

  def guard[A](body: => A): A =
    try body
    catch {
      case failure: Throwable =>
        if (window.nonEmpty)
          try
            OpenIvmStateBarrier.withMutation(spark) {
              if (!writingTable || RetainedCreateRegistration.noTarget(spark, name))
                MvCatalog.discardRetainedCreate(spark, name)
            }
          catch { case cleanup: Throwable => failure.addSuppressed(cleanup) }
        throw failure
    } finally window.foreach(_.close())
}

private[commands] object RetainedCreateRegistration {
  private def path(spark: SparkSession, name: TableIdentifier) =
    Paths.get(RetainedDeltaRows.statePath(spark, MvCommandHelper.metaName(name)))

  private def noTarget(spark: SparkSession, name: TableIdentifier): Boolean = {
    val conf = spark.sessionState.newHadoopConf()
    val ids  = Seq(name, MvCommandHelper.dataTableId(name))
    ids.forall { id =>
      val location = new Path(MvCommandHelper.mvLocation(spark, id))
      !MvCatalog.relationExists(spark, MvCommandHelper.sqlIdent(id)) && !location.getFileSystem(conf).exists(location)
    }
  }

  /** No catalog row means there is no stored identity to disambiguate a dotted name or a non-session catalog. */
  def drop(spark: SparkSession, name: TableIdentifier): Option[() => Unit] =
    if (
      name.catalog.exists(!_.equalsIgnoreCase("spark_catalog")) || name.nameParts.exists(_.contains(".")) ||
      !Files.isRegularFile(path(spark, name).resolve("CURRENT"), LinkOption.NOFOLLOW_LINKS)
    ) None
    else
      MvCatalog.withLifecycle(spark, name) {
        OpenIvmStateBarrier.withMutation(spark) {
          val catalog = spark.sessionState.catalog
          val unambiguous = name.database.nonEmpty || !catalog.listDatabases().exists { db =>
            Seq(name, MvCommandHelper.dataTableId(name)).exists(id =>
              SessionCatalogLookup.tableExists(spark, id.copy(database = Some(db)))
            )
          }
          if (MvCatalog.lookupForRelation(spark, name).nonEmpty) None
          else {
            require(unambiguous && noTarget(spark, name), s"Cannot prove ${name.unquotedString} has no target")
            val (recordRemoval, publish) = OpenIvmStateSync.prepareDropBackup(spark)
            val removed                  = MvCatalog.discardRetainedCreate(spark, name)
            require(removed, s"Cannot prove ${name.unquotedString} contains only unpublished retained input")
            recordRemoval()
            Some(publish)
          }
        }
      }
}
