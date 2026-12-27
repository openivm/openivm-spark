package org.apache.spark.sql.delta.openivm

import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.actions.DeletionVectorDescriptor
import org.apache.spark.sql.delta.deletionvectors.{RoaringBitmapArray, RoaringBitmapArrayFormat}
import org.apache.spark.sql.delta.storage.dv.DeletionVectorStore

/** The size of the inline deletion vectors Delta's change-feed reader writes for a file that a commit removed under the
  * stored vector `removed` and added back under `added`, built as Delta 4.2's CDCReader builds them: the rows each
  * vector marks that the other doesn't, serialized in the portable format and encoded as the log encodes an inline
  * vector, in ASCII characters that `writeUTF` takes one byte each.
  */
object InlineVectorSize {

  /** The encoded bytes of the larger of the two inline vectors. */
  def bytes(log: DeltaLog, removed: DeletionVectorDescriptor, added: DeletionVectorDescriptor): Long = {
    val store  = DeletionVectorStore.createInstance(log.newDeltaHadoopConf())
    val before = store.read(removed, log.dataPath)
    val after  = store.read(added, log.dataPath)
    def encoded(rows: RoaringBitmapArray, other: RoaringBitmapArray): Long = {
      val only = rows.copy()
      only.diff(other)
      DeletionVectorDescriptor
        .inlineInLog(only.serializeAsByteArray(RoaringBitmapArrayFormat.Portable), only.cardinality)
        .pathOrInlineDv
        .length
        .toLong
    }
    math.max(encoded(after, before), encoded(before, after))
  }
}
