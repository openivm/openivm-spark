package org.apache.spark.sql.execution.window

import java.io.{File, FileInputStream, FileOutputStream}
import java.nio.file.Files

import scala.collection.mutable

import com.google.common.io.Closer
import org.apache.spark.{SparkEnv, TaskContext}
import org.apache.spark.serializer.SerializationStream
import org.apache.spark.sql.catalyst.expressions.UnsafeRow
import org.apache.spark.sql.execution.UnsafeRowSerializer
import org.apache.spark.sql.execution.metric.SQLMetric
import org.apache.spark.storage.BlockId
import org.apache.spark.util.Utils

/** A window frame may replay a completed partition several times or stop reading it early. Spark's sorter opens a
  * reader for every spill run for each iterator. The input is already sorted: appending to one local block lets each
  * frame read it with one stream regardless of owner size.
  */
private[window] final class RepairRowStore(fields: Int, rowLimit: Int, byteLimit: Long, metric: SQLMetric)
    extends RepairRowStoreBase {
  private val env                         = SparkEnv.get
  private val task                        = TaskContext.get()
  private val codec                       = new UnsafeRowSerializer(fields).newInstance()
  private val small                       = mutable.ArrayBuffer.empty[UnsafeRow]
  private var streams: Closer             = _
  private var used                        = 0L
  private var count                       = 0
  private var file: File                  = _
  private var id: BlockId                 = _
  private var writer: SerializationStream = _
  task.addTaskCompletionListener[Unit](_ => clear())

  override def length: Int      = count
  override def isEmpty: Boolean = count == 0

  override def add(row: UnsafeRow): Unit = {
    if (file == null && count < rowLimit && used + row.getSizeInBytes <= byteLimit) {
      small += row.copy()
      used += row.getSizeInBytes
    } else {
      if (file == null) {
        val block = env.blockManager.diskBlockManager.createTempLocalBlock()
        id = block._1
        file = block._2
        streams = Closer.create()
        val raw = streams.register(new FileOutputStream(file))
        writer = codec.serializeStream(env.serializerManager.wrapStream(id, raw))
        small.foreach(r => writer.writeValue(r))
        small.clear()
        task.taskMetrics().incMemoryBytesSpilled(used)
      }
      writer.writeValue(row)
    }
    count = Math.addExact(count, 1)
  }

  private def finishWrite(): Unit = if (writer != null) {
    val out = writer
    writer = null
    out.close()
    val bytes = file.length()
    metric += bytes
    task.taskMetrics().incDiskBytesSpilled(bytes)
  }

  override def generateIterator(startIndex: Int): Iterator[UnsafeRow] = {
    require(startIndex >= 0 && startIndex <= count)
    if (startIndex == count) Iterator.empty
    else if (file == null) small.iterator.drop(startIndex)
    else {
      finishWrite()
      val raw = streams.register(new FileInputStream(file))
      val in  = streams.register(codec.deserializeStream(env.serializerManager.wrapStream(id, raw)))
      val result = new Iterator[UnsafeRow] {
        private var left              = RepairRowStore.this.count
        override def hasNext: Boolean = left > 0
        override def next(): UnsafeRow = {
          if (!hasNext) throw new NoSuchElementException
          val row = in.readValue[UnsafeRow]()
          left -= 1
          row
        }
      }
      result.drop(startIndex)
    }
  }

  override def clear(): Unit = {
    if (file != null) {
      Utils.tryWithSafeFinally(finishWrite()) {
        Utils.tryWithSafeFinally(streams.close())(Files.deleteIfExists(file.toPath))
      }
      streams = null
      file = null
    }
    small.clear()
    used = 0L
    count = 0
  }
}
