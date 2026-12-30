package org.openivm.spark.analyzer

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.delta.OptimisticTransaction
import org.apache.spark.sql.delta.actions.{Action, AddCDCFile}

private[spark] object WindowChangeFiles {
  private case class Feed(tableId: String, version: Long, images: DataFrame)
  private val active = new ThreadLocal[Feed]

  def withImages[A](tableId: String, version: Long, images: DataFrame)(write: => A): A = {
    require(active.get() == null, "Nested calendar feed publication")
    active.set(Feed(tableId, version, images))
    try write
    finally active.remove()
  }

  // The key MERGE still owns every data, DV and transaction action. Its delete-and-reinsert
  // markers describe the replacement algorithm, not the difference a subscriber should read.
  def forCommit(txn: OptimisticTransaction, actions: Seq[Action]): Seq[Action] =
    Option(active.get()).filter(_.tableId == txn.metadata.id).fold(actions) { feed =>
      require(txn.snapshot.version == feed.version, "Calendar target changed before feed publication")
      val files = txn.writeFiles(feed.images)
      require(files.nonEmpty && files.forall(_.isInstanceOf[AddCDCFile]), "Expected explicit calendar change files")
      actions.filterNot(_.isInstanceOf[AddCDCFile]) ++ files
    }
}
