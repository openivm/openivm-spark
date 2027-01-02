package org.openivm.spark.commands

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.actions.{AddCDCFile, AddFile, RemoveFile}
import org.openivm.spark.common.StatementSnapshots
import org.openivm.spark.common.DeltaCommits._

import scala.collection.mutable
import scala.util.Try

/** How much of an input its commits replaced. */
private[commands] object ReplacedInput {

  /** Whether the commits of `log` after `start`, up to `end`, remove as a change of data every file the table held at
    * `start`, each in a commit without change data files, whose change feed then deletes every row of the files it
    * removes. A commit with change data files lists only the rows it changed. A file that comes back under its path,
    * as a deletion-vector rewrite brings it back, or that maintenance such as `OPTIMIZE` removed without changing data
    * keeps its rows, so it counts as kept.
    */
  def whole(log: DeltaLog, start: Long, end: Long, spark: SparkSession): Boolean =
    covered(log, start, end, spark, whole = true)

  /** At least 90% of the previous snapshot by file bytes, or every previous file. */
  def mostly(log: DeltaLog, start: Long, end: Long, spark: SparkSession): Boolean =
    covered(log, start, end, spark, whole = false)

  private def covered(log: DeltaLog, start: Long, end: Long, spark: SparkSession, whole: Boolean): Boolean =
    start >= 0L && end > start && Try {
      val gone = mutable.Map.empty[String, Option[Long]]
      log.commits(start + 1L, failOnDataLoss = true).takeWhile(_._1 <= end).foreach { case (_, actions) =>
        val listed = !actions.exists(_.isInstanceOf[AddCDCFile])
        gone ++= actions.collect {
          case remove: RemoveFile if remove.dataChange && listed => remove.path -> remove.size
        }
        gone --= actions.collect { case add: AddFile => add.path }
      }
      gone.nonEmpty && {
        val held = StatementSnapshots.at(log, start)
        val maybeCovered = held.checksumOpt.forall { checksum =>
          if (whole) checksum.numFiles <= gone.size
          else if (gone.valuesIterator.exists(_.forall(_ < 0L))) true
          else gone.valuesIterator.flatten.map(BigInt(_)).sum * 10 >= BigInt(checksum.tableSizeBytes) * 9
        }
        maybeCovered && {
          val files = LockedDeltaScan
            .committedFiles(held, spark.sessionState.conf, whole = true)
            .getOrElse(held.allFiles.collect().toSeq)
          val removed = files.filter(file => gone.contains(file.path))
          files.nonEmpty && (removed.size == files.size || (!whole && {
            val bytes = files.iterator.map(f => BigInt(f.size)).sum
            bytes > 0 && removed.iterator.map(f => BigInt(f.size)).sum * 10 >= bytes * 9
          }))
        }
      }
    }.getOrElse(false)
}
