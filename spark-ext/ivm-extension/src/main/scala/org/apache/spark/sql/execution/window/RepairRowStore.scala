package org.apache.spark.sql.execution.window

import java.io.{File, FileInputStream, FileOutputStream}
import java.nio.file.Files

import scala.collection.mutable

import org.apache.spark.{SparkEnv, TaskContext}
import org.apache.spark.serializer.{DeserializationStream, SerializationStream}
import org.apache.spark.sql.catalyst.expressions.UnsafeRow
import org.apache.spark.sql.execution.UnsafeRowSerializer
import org.apache.spark.sql.execution.metric.SQLMetric
import org.apache.spark.storage.BlockId

/** A window frame may replay a completed partition several times or stop reading it early. Spark's sorter opens a
  * reader for every spill run for each iterator. The input is already sorted: appending to one local block lets each
  * frame read it with one stream regardless of owner size.
  */
private[window] final class RepairRowStore(fields: Int, rowLimit: Int, byteLimit: Long, metric: SQLMetric)
    extends RepairRowStoreBase {
  private val env        = SparkEnv.get
  private val task       = TaskContext.get()
  private val codec      = new UnsafeRowSerializer(fields).newInstance()
  private val small      = mutable.ArrayBuffer.empty[UnsafeRow]
  private val readers    = mutable.Set.empty[DeserializationStream]
  private var used       = 0L
  private var count      = 0
  private var file: File = _
  private var id: BlockId = _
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
        writer = codec.serializeStream(env.serializerManager.wrapStream(id, new FileOutputStream(file)))
        small.foreach(r => writer.writeValue(r))
        small.clear()
        task.taskMetrics().incMemoryBytesSpilled(used)
      }
      writer.writeValue(row)
    }
    count = Math.addExact(count, 1)
  }

  private def finishWrite(): Unit = if (writer != null) {
    writer.close()
    writer = null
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
      val in = codec.deserializeStream(env.serializerManager.wrapStream(id, new FileInputStream(file)))
      readers += in
      val result = new Iterator[UnsafeRow] {
        private var left = RepairRowStore.this.count
        override def hasNext: Boolean = left > 0
        override def next(): UnsafeRow = {
          if (!hasNext) throw new NoSuchElementException
          val row = in.readValue[UnsafeRow]()
          left -= 1
          if (left == 0) {
            in.close()
            readers -= in
          }
          row
        }
      }
      result.drop(startIndex)
    }
  }

  override def clear(): Unit = {
    try {
      finishWrite()
      readers.foreach(_.close())
    } finally {
      readers.clear()
      if (file != null) Files.deleteIfExists(file.toPath)
      file = null
      small.clear()
      used = 0L
      count = 0
    }
  }
}
