package org.openivm.spark.commands

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{DeltaCommitClassifier, FeatureGate, MvMetadata}
import org.slf4j.LoggerFactory

import java.util.Locale
import scala.util.control.NonFatal

/** Turns Fabric's extended statistics off, once, on the table of a view created before CREATE did so (see
  * [[FeatureGate.mvStatsTblProperties]]), when [[FeatureGate.DeltaExtendedStatsExistingKey]] asks for it: one
  * metadata-only commit after its next REFRESH, or when CREATE IF NOT EXISTS restates it. A property the view names in
  * its own TBLPROPERTIES keeps its value. The properties change no row, so the view's refreshes prove that commit as
  * maintenance and the readers of its changes see none. It never touches another table.
  */
private[commands] object ViewExtendedStats {
  private val log = LoggerFactory.getLogger(getClass)

  private def enabled(spark: SparkSession): Boolean =
    FeatureGate.extendedStatsDisabledOnExistingViews(spark) && FeatureGate.extendedStatsStampable(spark)

  // The properties `view`'s table still lacks, other than one the view names.
  private def missing(spark: SparkSession, view: MvMetadata): Seq[String] = {
    val named    = view.properties.keySet.map(_.toLowerCase(Locale.ROOT))
    val snapshot = DeltaLog.forTable(spark, new Path(view.location)).unsafeVolatileSnapshot
    val current = snapshot.metadata.configuration.map { case (key, value) =>
      key.toLowerCase(Locale.ROOT) -> value.trim
    }
    if (snapshot.version < 0L) Nil
    else
      FeatureGate.ExtendedStatsProperties.filterNot { key =>
        named(key) || current.get(key).exists(_.equalsIgnoreCase("false"))
      }
  }

  /** Whether [[stamp]] would write `view`'s table. CREATE IF NOT EXISTS then restates the view on the path that runs it.
    */
  def pending(spark: SparkSession, view: MvMetadata): Boolean =
    enabled(spark) && scala.util.Try(missing(spark, view).nonEmpty).getOrElse(false)

  /** Stamps `view`'s table where it does not hold the stamp yet, from `spark`, the session of the command that
    * maintains the view, after that command's own writes.
    */
  def stamp(spark: SparkSession, view: MvMetadata): Unit =
    if (enabled(spark))
      try {
        // The command's own commits refreshed the snapshot this reads.
        val stamps = missing(spark, view)
        if (stamps.nonEmpty) {
          // Not one of the command's commits: a refresh proves it as it does the same ALTER by a user.
          val tag = spark.conf.getOption(DeltaCommitClassifier.CommitUserMetadataKey)
          spark.conf.unset(DeltaCommitClassifier.CommitUserMetadataKey)
          try
            spark
              .sql(
                s"ALTER TABLE delta.`${view.location.replace("`", "``")}` SET TBLPROPERTIES (" +
                  stamps.map(key => s"'$key' = 'false'").mkString(", ") + ")"
              )
              .collect()
          finally tag.foreach(spark.conf.set(DeltaCommitClassifier.CommitUserMetadataKey, _))
        }
      } catch {
        case NonFatal(failure) =>
          log.warn(
            s"openivm: the view table at ${view.location} keeps Fabric's extended statistics until a later command " +
              s"turns them off: $failure"
          )
      }
}
