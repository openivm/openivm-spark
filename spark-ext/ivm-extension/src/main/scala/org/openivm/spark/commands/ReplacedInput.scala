package org.openivm.spark.commands

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.actions.{AddCDCFile, AddFile, RemoveFile}
import org.openivm.spark.common.StatementSnapshots

import scala.collection.mutable
import scala.util.Try

/** Whether an input's commits replaced every row it held. */
private[commands] object ReplacedInput {

  /** Whether the commits of `log` after `start`, up to `end`, remove as a change of data every file the table held at
    * `start`, each in a commit without change data files, whose change feed then deletes every row of the files it
    * removes. A commit with change data files lists only the rows it changed. A file that comes back under its path,
    * as a deletion-vector rewrite brings it back, or that maintenance such as `OPTIMIZE` removed without changing data
    * keeps its rows, so it counts as kept.
    */
  def whole(log: DeltaLog, start: Long, end: Long, spark: SparkSession): Boolean =
    start >= 0L && end > start && Try {
      val gone = mutable.Set.empty[String]
      log.getChanges(start + 1L, failOnDataLoss = true).takeWhile(_._1 <= end).foreach { case (_, actions) =>
        val listed = !actions.exists(_.isInstanceOf[AddCDCFile])
        gone ++= actions.collect { case remove: RemoveFile if remove.dataChange && listed => remove.path }
        gone --= actions.collect { case add: AddFile => add.path }
      }
      gone.nonEmpty && {
        val held = StatementSnapshots.at(log, start)
        held.checksumOpt.forall(_.numFiles <= gone.size) && {
          val files = LockedDeltaScan
            .committedFiles(held, spark.sessionState.conf, whole = true)
            .getOrElse(held.allFiles.collect().toSeq)
          files.nonEmpty && files.forall(file => gone.contains(file.path))
        }
      }
    }.getOrElse(false)
}
