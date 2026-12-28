package org.openivm.spark.commands

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.delta.actions.{AddFile, RemoveFile}
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.apache.spark.sql.delta.stats.AutoCompactPartitionStats
import org.openivm.spark.common.DeltaTableVersion

import scala.collection.mutable
import scala.util.control.NonFatal

/** Keep Delta from rewriting a view's initial load right after writing it.
  *
  * Delta's auto-compaction hook counts the small files each commit adds to a
  * partition and compacts once `autoCompact.minNumFiles` have accumulated. A
  * partition it has not compacted yet in this driver is exempt from that
  * count, so the first commit to a new table compacts whatever it wrote: an
  * initial load of several files under `autoCompact.minFileSize` is read
  * back and written a second time by a handful of tasks.
  *
  * The load therefore commits with the hook off, and the files it wrote are
  * then held in Delta's own counter as already considered. Later commits
  * compact under the table's unchanged policy once enough small files exist.
  * The load fills at most half of that count: a load that reached it alone
  * would only move the rewrite of the whole table into the first refresh.
  */
private[commands] object CreateLoadCompaction {

  private val Property = "delta.autoOptimize.autoCompact"
  private val Enabled  = DeltaSQLConf.DELTA_AUTO_COMPACT_ENABLED.key

  /** Whether this load's own commit would run the hook: the table asks for it
    * and the session leaves the decision to the table. Partitioned and
    * clustered layouts keep Delta's behaviour.
    */
  def applies(spark: SparkSession, tableProperties: Map[String, String], layoutClause: String): Boolean =
    layoutClause.isEmpty && spark.conf.getOption(Enabled).isEmpty &&
      tableProperties.exists { case (k, v) => k.equalsIgnoreCase(Property) && v.equalsIgnoreCase("true") }

  def deferred[A](spark: SparkSession)(load: => A): A =
    MvCommandHelper.withSessionConf(spark, Map(Enabled -> "false"))(load)

  /** Make sure Delta's counter holds the load's small files and mark the table as
    * considered. Returns the number of small files, or None when the counter
    * was left alone and Delta will consider the table on its next commit.
    */
  def seed(spark: SparkSession, location: String): Option[Long] =
    try
      DeltaTableVersion.deltaLogOption(spark, location).flatMap { log =>
        val snapshot = log.update()
        // A declared schema adds a commit before the load and one after it.
        if (snapshot.version < 0L || snapshot.version > 2L || snapshot.metadata.partitionColumns.nonEmpty) None
        else {
          val conf = spark.sessionState.conf
          val limit = conf
            .getConf(DeltaSQLConf.DELTA_AUTO_COMPACT_MIN_FILE_SIZE)
            .getOrElse(conf.getConf(DeltaSQLConf.DELTA_AUTO_COMPACT_MAX_FILE_SIZE) / 2)
          var small = 0L
          log.getChanges(0L, failOnDataLoss = false).filter(_._1 <= snapshot.version).foreach { case (_, actions) =>
            actions.foreach {
              case add: AddFile if add.size <= limit => small += 1L
              case _: RemoveFile                     => return None
              case _                                 => ()
            }
          }
          val unpartitioned = Map.empty[String, String]
          val stats         = AutoCompactPartitionStats.instance(spark)
          val id            = snapshot.metadata.id
          // Delta records a commit's small files even with the hook off, unless
          // `autoCompact.recordPartitionStats.enabled` is false. Counting them again
          // would leave the table that many files ahead of what it holds.
          val counted = small.min(conf.getConf(DeltaSQLConf.DELTA_AUTO_COMPACT_MIN_NUM_FILES).toLong / 2L)
          val missing = counted - stats.maxNumFilesInTable(id)
          if (missing != 0L) stats.merge(id, mutable.LinkedHashMap[Int, Long](unpartitioned.## -> missing))
          stats.markPartitionsAsCompacted(id, Set(unpartitioned))
          Some(small)
        }
      }
    catch { case NonFatal(_) => None }
}
