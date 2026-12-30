package org.openivm.spark.commands

import java.io.{ByteArrayInputStream, ByteArrayOutputStream, DataInputStream, DataOutputStream}
import java.util.Arrays

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{GenericInternalRow, UnsafeProjection, UnsafeRow}
import org.apache.spark.sql.catalyst.util.DateTimeUtils
import org.apache.spark.sql.delta.{DeltaLog, Snapshot}
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.apache.spark.sql.types.{LongType, StringType, StructField, StructType}
import org.apache.spark.unsafe.types.UTF8String
import org.openivm.spark.common.{AppendStateTargetIndexStore, RetainedDeltaRows}

import scala.collection.mutable

/** A versioned, rebuildable lookup from a kept key to its current row and Delta position. */
private[commands] object AppendStateTargetIndex {
  val FileColumn     = "openivm_stored_file"
  val PositionColumn = "openivm_stored_position"
  private val SeedPageSize = 512
  private val MaxKeys      = 250000

  final case class Entry(key: Array[Byte], row: Array[Byte], file: String, position: Long)

  private def indices(schema: StructType, keys: Seq[String]): Option[Seq[Int]] = {
    val result = keys.map(name => schema.fieldIndex(name)).toVector
    if (result.distinct.size != result.size || result.exists(i => i < 0)) None else Some(result)
  }

  private def keyBytes(row: InternalRow, schema: StructType, keyIndices: Seq[Int]): Array[Byte] = {
    val keySchema = StructType(keyIndices.map(schema.fields))
    val values = keyIndices.map(i => row.get(i, schema(i).dataType)).toArray
    UnsafeProjection.create(keySchema)(new GenericInternalRow(values)).getBytes
  }

  private def indexedRows(spark: SparkSession, rows: DataFrame, schema: StructType): DataFrame = {
    val quoted = schema.fieldNames.map(name => col("`" + name.replace("`", "``") + "`"))
    rows.select((quoted ++ Seq(col("_metadata.file_path").as(FileColumn), col("_metadata.row_index").as(PositionColumn))): _*)
  }

  private def manifest(head: Snapshot, schema: StructType, keys: Seq[String]): Array[Byte] = {
    val out = new ByteArrayOutputStream()
    val data = new DataOutputStream(out)
    try {
      data.writeUTF(head.metadata.id)
      data.writeLong(head.version)
      data.writeUTF(schema.json)
      data.writeInt(keys.size)
      keys.foreach(data.writeUTF)
      data.flush()
      out.toByteArray
    } finally data.close()
  }

  private def encode(row: InternalRow, schema: StructType, file: String, position: Long): Array[Byte] = {
    val bytes = UnsafeProjection.create(schema)(row).getBytes
    val out   = new ByteArrayOutputStream(bytes.length + file.length + 16)
    val data  = new DataOutputStream(out)
    try {
      data.writeLong(position)
      data.writeUTF(file)
      data.writeInt(bytes.length)
      data.write(bytes)
      data.flush()
      out.toByteArray
    } finally data.close()
  }

  private def decode(key: Array[Byte], encoded: Array[Byte]): Entry = {
    val data = new DataInputStream(new ByteArrayInputStream(encoded))
    try {
      val position = data.readLong()
      val file     = data.readUTF()
      val size     = data.readInt()
      require(size >= 0 && size <= encoded.length, "Invalid append-state target row")
      val row = new Array[Byte](size)
      data.readFully(row)
      require(data.available() == 0, "Trailing append-state target row bytes")
      Entry(key, row, file, position)
    } finally data.close()
  }

  private def pageUnique(page: Seq[(Array[Byte], Array[Byte])]): Boolean = {
    val seen = mutable.HashSet.empty[Vector[Byte]]
    page.forall { case (key, _) => seen.add(key.toVector) }
  }

  private def seed(
      spark: SparkSession,
      view: String,
      location: String,
      head: Snapshot,
      schema: StructType,
      keys: Seq[String],
      keyIndices: Seq[Int]
  ): Boolean = {
    val target = LocatedReplace.read(spark, location, head)
    if (target.schema != schema) return false
    val read = indexedRows(spark, target, schema)
    val fileIndex = schema.length
    val posIndex  = schema.length + 1
    val projection = UnsafeProjection.create(schema)
    val it = read.queryExecution.toRdd.toLocalIterator
    val page = mutable.ArrayBuffer.empty[(Array[Byte], Array[Byte])]
    def flush(): Boolean = {
      if (page.isEmpty) true
      else {
        val values = page.toVector
        val unique = pageUnique(values) && AppendStateTargetIndexStore.lookup(spark, view, values.map(_._1)).forall(_.isEmpty)
        if (!unique) false
        else {
          AppendStateTargetIndexStore.seedPage(spark, view, values)
          page.clear()
          true
        }
      }
    }
    while (it.hasNext) {
      val row = it.next()
      val key = keyBytes(row, read.schema, keyIndices)
      val file = row.getUTF8String(fileIndex).toString
      val pos  = row.getLong(posIndex)
      page += key -> encode(row, schema, file, pos)
      if (page.size >= SeedPageSize && !flush()) {
        AppendStateTargetIndexStore.clear(spark, view)
        return false
      }
    }
    if (!flush()) {
      AppendStateTargetIndexStore.clear(spark, view)
      false
    } else {
      AppendStateTargetIndexStore.finishSeed(spark, view, manifest(head, schema, keys))
      true
    }
  }

  def loadOrSeed(
      spark: SparkSession,
      view: String,
      location: String,
      head: Snapshot,
      schema: StructType,
      keys: Seq[String]
  ): Boolean = indices(schema, keys).exists { keyIndices =>
    val expected = manifest(head, schema, keys)
    if (AppendStateTargetIndexStore.manifest(spark, view).exists(Arrays.equals(_, expected))) true
    else {
      AppendStateTargetIndexStore.clear(spark, view)
      seed(spark, view, location, head, schema, keys, keyIndices)
    }
  }

  def changedKeys(rows: DataFrame, keys: Seq[String]): Option[Vector[Array[Byte]]] =
    indices(rows.schema, keys).flatMap { keyIndices =>
      val it   = rows.queryExecution.toRdd.toLocalIterator
      val seen = mutable.LinkedHashMap.empty[Vector[Byte], Array[Byte]]
      while (it.hasNext && seen.size <= MaxKeys) {
        val key = keyBytes(it.next(), rows.schema, keyIndices)
        seen.getOrElseUpdate(key.toVector, key)
      }
      if (it.hasNext || seen.size > MaxKeys) None else Some(seen.values.toVector)
    }

  def lookup(spark: SparkSession, view: String, keys: Seq[Array[Byte]]): Vector[Entry] =
    keys.zip(AppendStateTargetIndexStore.lookup(spark, view, keys)).collect {
      case (key, Some(value)) => decode(key, value)
    }.toVector

  def frame(spark: SparkSession, schema: StructType, entries: Seq[Entry]): DataFrame = {
    val output = StructType(schema.fields ++ Seq(
      StructField(FileColumn, StringType, nullable = false),
      StructField(PositionColumn, LongType, nullable = false)
    ))
    val projection = UnsafeProjection.create(output)
    val rows = entries.map { entry =>
      val stored = new UnsafeRow(schema.length)
      stored.pointTo(entry.row, entry.row.length)
      val values = new Array[Any](schema.length + 2)
      schema.indices.foreach(i => values(i) = stored.get(i, schema(i).dataType))
      values(schema.length) = UTF8String.fromString(entry.file)
      values(schema.length + 1) = entry.position
      projection(new GenericInternalRow(values)).copy()
    }
    val partitions = math.min(math.max(1, rows.size), spark.sparkContext.defaultParallelism)
    StreamingDatasetAccess.fromInternalRows(spark, spark.sparkContext.parallelize(rows, partitions), output)
  }

  def update(
      spark: SparkSession,
      view: String,
      location: String,
      head: Snapshot,
      newHead: Snapshot,
      schema: StructType,
      keys: Seq[String],
      changed: Seq[Array[Byte]],
      files: Seq[org.apache.spark.sql.delta.actions.AddFile]
  ): Boolean = {
    val log   = DeltaLog.forTable(spark, new Path(location))
    val fresh = log.update()
    if (fresh.version != newHead.version || fresh.metadata.id != newHead.metadata.id) return false
    val puts = if (files.isEmpty) Vector.empty else {
      val table = LocatedReplace.read(spark, location, newHead)
      val data  = LockedDeltaScan.subset(table, newHead.version, files)
      val indexed = indexedRows(spark, data, schema)
      val keyIndices = indices(schema, keys).getOrElse(return false)
      val fileIndex  = schema.length
      val posIndex   = schema.length + 1
      val values     = Vector.newBuilder[(Array[Byte], Array[Byte])]
      val it         = indexed.queryExecution.toRdd.toLocalIterator
      while (it.hasNext) {
        val row = it.next()
        val key = keyBytes(row, indexed.schema, keyIndices)
        values += key -> encode(row, schema, row.getUTF8String(fileIndex).toString, row.getLong(posIndex))
      }
      val result = values.result()
      if (result.exists { case (key, _) => !changed.exists(Arrays.equals(_, key)) }) return false
      result
    }
    if (files.nonEmpty && puts.isEmpty) return false
    AppendStateTargetIndexStore.update(
      spark,
      view,
      changed,
      puts,
      manifest(newHead, schema, keys)
    )
    head.version < newHead.version
  }
}
