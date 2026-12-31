package org.openivm.spark.commands

import java.io.{ByteArrayInputStream, ByteArrayOutputStream, DataInputStream, DataOutputStream, IOException}
import java.nio.ByteBuffer
import java.util.Arrays

import scala.reflect.ClassTag

import org.apache.hadoop.fs.Path
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{GenericInternalRow, UnsafeProjection, UnsafeRow}
import org.apache.spark.sql.delta.{DeltaLog, Snapshot}
import org.apache.spark.sql.delta.actions.AddFile
import org.apache.spark.sql.functions.{col, floor, lit}
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.apache.spark.storage.StorageLevel
import org.apache.spark.sql.types.{
  DateType,
  LongType,
  StringType,
  StructField,
  StructType,
  TimestampNTZType,
  TimestampType
}
import org.apache.spark.unsafe.types.UTF8String
import org.openivm.spark.common.AppendStateTargetIndexStore

import scala.collection.mutable

/** A versioned, rebuildable lookup from a kept key to its current row and Delta position. */
private[commands] object AppendStateTargetIndex {
  val FileColumn                        = "openivm_stored_file"
  val PositionColumn                    = "openivm_stored_position"
  private val SeedPageSize              = 8192
  private val MaxSeedPageBytes          = 8L * 1024L * 1024L
  private val MaxKeys                   = 250000
  private val MaxIndexedTouchedFraction = 0.05d
  private val MaxRangeEntries           = 250000
  private val MaxRangeBytes             = 64L * 1024L * 1024L
  private val ManifestVersion           = 2

  final case class Entry(key: Array[Byte], row: Array[Byte], file: String, position: Long)
  final class LookupToken private[AppendStateTargetIndex] (
      private[AppendStateTargetIndex] val view: String,
      private[AppendStateTargetIndex] val tableId: String,
      private[AppendStateTargetIndex] val headVersion: Long,
      private[AppendStateTargetIndex] val manifest: Array[Byte],
      private[AppendStateTargetIndex] val requestedKeys: Set[Vector[Byte]],
      private[commands] val entries: Vector[Entry]
  )
  private final case class SeedPage(
      id: Vector[Byte],
      entries: Vector[(Array[Byte], Array[Byte])],
      orderedEntries: Vector[(Array[Byte], Array[Byte])],
      fileCounts: Map[String, Long]
  )
  private final case class UpdatePage(
      entries: Vector[(Array[Byte], Array[Byte])],
      orderedEntries: Vector[(Array[Byte], Array[Byte])]
  )
  private final case class ManifestState(
      view: String,
      tableId: String,
      schemaJson: String,
      keys: Vector[String],
      orderedColumn: Option[String]
  )

  sealed trait OrderedBound
  final case class DateBound(days: Int)         extends OrderedBound
  final case class TimestampBound(micros: Long) extends OrderedBound

  def withMaintenanceLock[A](spark: SparkSession, view: String)(body: => A): A =
    AppendStateTargetIndexStore.withMaintenanceLock(spark, view)(body)

  def compatibleSchema(left: StructType, right: StructType): Boolean =
    left.length == right.length && left.fields.zip(right.fields).forall { case (a, b) =>
      a.name == b.name && a.dataType == b.dataType
    }

  private def indices(schema: StructType, keys: Seq[String]): Option[Seq[Int]] = {
    val result = keys.map(name => schema.fieldIndex(name)).toVector
    if (result.distinct.size != result.size || result.exists(i => i < 0)) None else Some(result)
  }

  private final class KeyEncoder(schema: StructType, keyIndices: Seq[Int]) {
    private val keySchema  = StructType(keyIndices.map(schema.fields))
    private val values     = new Array[Any](keyIndices.size)
    private val row        = new GenericInternalRow(values)
    private val projection = UnsafeProjection.create(keySchema)

    def apply(source: InternalRow): Array[Byte] = {
      var target = 0
      while (target < keyIndices.size) {
        val sourceIndex = keyIndices(target)
        values(target) = source.get(sourceIndex, schema(sourceIndex).dataType)
        target += 1
      }
      projection(row).getBytes.clone()
    }
  }

  private def indexedRows(spark: SparkSession, rows: DataFrame, schema: StructType): DataFrame = {
    val quoted = schema.fieldNames.map(name => col("`" + name.replace("`", "``") + "`"))
    rows.select(
      (quoted.toSeq ++ Seq(
        col("_metadata.file_path").as(FileColumn),
        col("_metadata.row_index").as(PositionColumn)
      )): _*
    )
  }

  private def manifest(
      view: String,
      head: Snapshot,
      schema: StructType,
      keys: Seq[String],
      orderedColumn: Option[String]
  ): Array[Byte] = {
    val out  = new ByteArrayOutputStream()
    val data = new DataOutputStream(out)
    try {
      data.writeInt(ManifestVersion)
      data.writeUTF(view)
      data.writeUTF(head.metadata.id)
      data.writeLong(head.version)
      data.writeUTF(schema.json)
      data.writeInt(keys.size)
      keys.foreach(data.writeUTF)
      data.writeBoolean(orderedColumn.isDefined)
      orderedColumn.foreach(data.writeUTF)
      data.flush()
      out.toByteArray
    } finally data.close()
  }

  private def decodeManifest(bytes: Array[Byte]): Option[ManifestState] = {
    val data = new DataInputStream(new ByteArrayInputStream(bytes))
    try {
      if (data.readInt() != ManifestVersion) return None
      val view    = data.readUTF()
      val tableId = data.readUTF()
      data.readLong()
      val schemaJson = data.readUTF()
      val keyCount   = data.readInt()
      if (keyCount < 0 || keyCount > MaxKeys) return None
      val keys          = Vector.fill(keyCount)(data.readUTF())
      val orderedColumn = if (data.readBoolean()) Some(data.readUTF()) else None
      if (data.available() == 0) Some(ManifestState(view, tableId, schemaJson, keys, orderedColumn)) else None
    } catch {
      case _: IOException => None
    } finally data.close()
  }

  private def effectiveOrderedColumn(
      spark: SparkSession,
      view: String,
      head: Snapshot,
      schema: StructType,
      keys: Seq[String],
      requested: Option[String]
  ): Option[Option[String]] = {
    if (requested.exists(column => orderedIndex(schema, column).isEmpty)) return None
    val existing = AppendStateTargetIndexStore
      .manifest(spark, view)
      .flatMap(decodeManifest)
      .filter(state =>
        state.view == view && state.tableId == head.metadata.id && state.schemaJson == schema.json && state.keys == keys
      )
    existing match {
      case Some(state) if state.orderedColumn.exists(column => requested.exists(_ != column)) => None
      case Some(state) => Some(requested.orElse(state.orderedColumn))
      case None =>
        val temporal = schema.fields.filter { field =>
          field.dataType == DateType || field.dataType == TimestampType || field.dataType == TimestampNTZType
        }
        Some(requested.orElse(if (temporal.size == 1) Some(temporal.head.name) else None))
    }
  }

  private def orderedIndex(schema: StructType, column: String): Option[Int] =
    schema.fields.indices.find { i =>
      val field = schema(i)
      field.name == column && (field.dataType == DateType || field.dataType == TimestampType ||
        field.dataType == TimestampNTZType)
    }

  private def orderedBytes(bound: OrderedBound): Array[Byte] = bound match {
    case DateBound(days)        => ByteBuffer.allocate(4).putInt(days ^ Int.MinValue).array()
    case TimestampBound(micros) => ByteBuffer.allocate(8).putLong(micros ^ Long.MinValue).array()
  }

  private def boundMatches(schema: StructType, column: String, bound: OrderedBound): Boolean =
    orderedIndex(schema, column).exists { index =>
      (schema(index).dataType, bound) match {
        case (DateType, _: DateBound)                              => true
        case (TimestampType | TimestampNTZType, _: TimestampBound) => true
        case _                                                     => false
      }
    }

  private def orderedValue(row: InternalRow, schema: StructType, column: String): Option[OrderedBound] =
    orderedIndex(schema, column).flatMap { index =>
      if (row.isNullAt(index)) None
      else
        schema(index).dataType match {
          case DateType         => Some(DateBound(row.getInt(index)))
          case TimestampType    => Some(TimestampBound(row.getLong(index)))
          case TimestampNTZType => Some(TimestampBound(row.getLong(index)))
          case _                => None
        }
    }

  private def orderedPair(
      key: Array[Byte],
      row: InternalRow,
      schema: StructType,
      column: String
  ): Option[(Array[Byte], Array[Byte])] =
    orderedValue(row, schema, column).map(value => (orderedBytes(value) ++ key) -> key)

  private def orderedPairFromEntry(
      entry: Entry,
      schema: StructType,
      column: String
  ): Option[(Array[Byte], Array[Byte])] = {
    val row = new UnsafeRow(schema.length)
    row.pointTo(entry.row, entry.row.length)
    orderedPair(entry.key, row, schema, column)
  }

  def targetLogicalRows(files: Seq[AddFile]): Option[Long] =
    files.foldLeft(Option(0L)) { (total, file) =>
      for {
        current <- total; count <- file.numLogicalRecords if count >= 0L && Long.MaxValue - current >= count
      } yield current + count
    }

  def belowTouchLimit(head: Snapshot, touchedKeys: Long): Boolean =
    targetLogicalRows(head.allFiles.collect().toVector).exists(belowTouchLimit(_, touchedKeys))

  def belowTouchLimit(targetRows: Long, touchedKeys: Long): Boolean =
    touchedKeys >= 0L && targetRows > 0L &&
      touchedKeys.toDouble / targetRows.toDouble < MaxIndexedTouchedFraction

  private final class RowEncoder(schema: StructType) {
    private val projection = UnsafeProjection.create(schema)

    def apply(row: InternalRow, file: String, position: Long): Array[Byte] = {
      val bytes = projection(row).getBytes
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

  private def seedPageId(file: String, position: Long): Vector[Byte] = {
    val out  = new ByteArrayOutputStream()
    val data = new DataOutputStream(out)
    try {
      data.writeUTF(file)
      data.writeLong(position)
      data.flush()
      out.toByteArray.toVector
    } finally data.close()
  }

  private def seed(
      spark: SparkSession,
      view: String,
      location: String,
      head: Snapshot,
      schema: StructType,
      keys: Seq[String],
      keyIndices: Seq[Int],
      orderedColumn: Option[String]
  ): Boolean = {
    val target = LocatedReplace.read(spark, location, head)
    if (!compatibleSchema(target.schema, schema)) return false
    val current = DeltaLog.forTable(spark, new Path(location)).update()
    if (current.version != head.version || current.metadata.id != head.metadata.id) return false
    val files = head.allFiles.collect().toSeq
    if (files.exists(f => f.deletionVector != null && f.numPhysicalRecords.isEmpty)) return false
    val expectedManifest = manifest(view, head, schema, keys, orderedColumn)
    val completedPages   = AppendStateTargetIndexStore.beginSeed(spark, view, expectedManifest)
    val fileCounts = mutable.Map.empty[String, Long] ++ files.flatMap { file =>
      file.numPhysicalRecords.map(count => new Path(location, file.path).toString -> count)
    }
    val read       = indexedRows(spark, target, schema)
    val readSchema = read.schema
    val fileIndex  = schema.length
    val posIndex   = schema.length + 1
    val orderedRead = read
      .repartition(col(FileColumn), floor(col(PositionColumn) / lit(SeedPageSize)))
      .sortWithinPartitions(col(FileColumn), col(PositionColumn))
    val pages = orderedRead.queryExecution.toRdd
      .mapPartitions { rows =>
        val keyEncoder = new KeyEncoder(readSchema, keyIndices)
        val rowEncoder = new RowEncoder(schema)
        val input      = rows.buffered
        new Iterator[SeedPage] {
          override def hasNext: Boolean = input.hasNext

          override def next(): SeedPage = {
            if (!hasNext) throw new NoSuchElementException("No more append-state seed pages")
            val first      = input.next().copy()
            val pageFile   = first.getUTF8String(fileIndex).toString
            val pageBucket = first.getLong(posIndex) / SeedPageSize
            val pageId     = seedPageId(pageFile, first.getLong(posIndex))
            val entries    = mutable.ArrayBuffer.empty[(Array[Byte], Array[Byte])]
            val ordered    = mutable.ArrayBuffer.empty[(Array[Byte], Array[Byte])]
            val pageFiles  = mutable.Map.empty[String, Long]
            var pageBytes  = 0L

            def add(row: InternalRow): Unit = {
              val key     = keyEncoder(row)
              val file    = row.getUTF8String(fileIndex).toString
              val pos     = row.getLong(posIndex)
              val encoded = rowEncoder(row, file, pos)
              entries += key -> encoded
              pageBytes += key.length.toLong + encoded.length.toLong
              orderedColumn.foreach { column =>
                orderedPair(key, row, schema, column).foreach { entry =>
                  ordered += entry
                  pageBytes += entry._1.length.toLong + entry._2.length.toLong
                }
              }
              pageFiles.update(file, math.max(pageFiles.getOrElse(file, 0L), pos + 1L))
            }

            add(first)
            def sameBucket(row: InternalRow): Boolean =
              row.getUTF8String(fileIndex).toString == pageFile && row.getLong(posIndex) / SeedPageSize == pageBucket
            while (
              input.hasNext && entries.size < SeedPageSize && pageBytes < MaxSeedPageBytes && sameBucket(input.head)
            ) add(input.next().copy())
            val values = entries.toVector.sortWith((left, right) => Arrays.compareUnsigned(left._1, right._1) < 0)
            val sortedOrdered =
              ordered.toVector.sortWith((left, right) => Arrays.compareUnsigned(left._1, right._1) < 0)
            SeedPage(pageId, values, sortedOrdered, pageFiles.toMap)
          }
        }
      }
      .persist(StorageLevel.DISK_ONLY)
    try {
      val duplicate = pages
        .flatMap(_.entries.iterator.map(_._1.toVector))
        .map(key => key -> 1L)
        .reduceByKey(_ + _)
        .filter(_._2 > 1L)
        .take(1)
        .nonEmpty
      if (duplicate) {
        AppendStateTargetIndexStore.clear(spark, view)
        return false
      }
      val pageIterator = pages.toLocalIterator
      while (pageIterator.hasNext) {
        val page = pageIterator.next()
        if (!completedPages.contains(page.id))
          AppendStateTargetIndexStore.seedPage(spark, view, page.id, page.entries, page.orderedEntries)
        page.fileCounts.foreach { case (file, count) =>
          fileCounts.update(file, math.max(fileCounts.getOrElse(file, 0L), count))
        }
      }
      val latest = DeltaLog.forTable(spark, new Path(location)).update()
      if (latest.version != head.version || latest.metadata.id != head.metadata.id) {
        AppendStateTargetIndexStore.clear(spark, view)
        return false
      }
      AppendStateTargetIndexStore.finishSeed(spark, view, fileCounts.toMap, expectedManifest)
      true
    } finally pages.unpersist(blocking = false)
  }

  def isReadyAt(
      spark: SparkSession,
      view: String,
      head: Snapshot,
      schema: StructType,
      keys: Seq[String],
      orderedColumn: Option[String] = None
  ): Boolean = AppendStateTargetIndexStore.withMaintenanceLock(spark, view) {
    val effective = effectiveOrderedColumn(spark, view, head, schema, keys, orderedColumn).getOrElse(return false)
    indices(schema, keys).isDefined &&
    AppendStateTargetIndexStore
      .manifest(spark, view)
      .exists(Arrays.equals(_, manifest(view, head, schema, keys, effective)))
  }

  /** Build an index only as an explicit maintenance operation; refreshes must use isReadyAt instead. */
  def seedForMaintenance(
      spark: SparkSession,
      view: String,
      location: String,
      head: Snapshot,
      schema: StructType,
      keys: Seq[String],
      orderedColumn: Option[String] = None
  ): Boolean = AppendStateTargetIndexStore.withMaintenanceLock(spark, view) {
    val effective = effectiveOrderedColumn(spark, view, head, schema, keys, orderedColumn).getOrElse(return false)
    indices(schema, keys).exists { keyIndices =>
      val expected = manifest(view, head, schema, keys, effective)
      if (AppendStateTargetIndexStore.manifest(spark, view).exists(Arrays.equals(_, expected))) true
      else seed(spark, view, location, head, schema, keys, keyIndices, effective)
    }
  }

  /** The current stored entries in `[lower, upper)`, or None if the ordered index does not match this target version. */
  def range(
      spark: SparkSession,
      view: String,
      location: String,
      head: Snapshot,
      schema: StructType,
      keys: Seq[String],
      orderedColumn: String,
      lower: Option[OrderedBound],
      upper: Option[OrderedBound]
  ): Option[Vector[Entry]] = AppendStateTargetIndexStore.withMaintenanceLock(spark, view) {
    val current = DeltaLog.forTable(spark, new Path(location)).update()
    if (current.version != head.version || current.metadata.id != head.metadata.id) return None
    val effective = effectiveOrderedColumn(spark, view, head, schema, keys, Some(orderedColumn)).getOrElse(return None)
    if (
      effective != Some(orderedColumn) ||
      lower.exists(bound => !boundMatches(schema, orderedColumn, bound)) ||
      upper.exists(bound => !boundMatches(schema, orderedColumn, bound))
    ) return None
    val expected = manifest(view, head, schema, keys, effective)
    if (!AppendStateTargetIndexStore.manifest(spark, view).exists(Arrays.equals(_, expected))) return None
    val orderedKeys = AppendStateTargetIndexStore
      .orderedRange(
        spark,
        view,
        lower.map(orderedBytes),
        upper.map(orderedBytes),
        MaxRangeEntries,
        MaxRangeBytes
      )
      .getOrElse(return None)
    val values = AppendStateTargetIndexStore.lookup(spark, view, orderedKeys)
    if (values.exists(_.isEmpty)) None
    else Some(orderedKeys.zip(values).map { case (key, value) => decode(key, value.get) }.toVector)
  }

  // Inline small partition results in one Spark job. An oversized partition is drained individually from the
  // persisted pages, as with toLocalIterator, without rereading its Delta input or collecting the entire RDD.
  private def withBatchPages[A: ClassTag, B](pages: RDD[A])(bytes: A => Long)(consume: Iterator[A] => B): B = {
    pages.persist(StorageLevel.MEMORY_AND_DISK)
    try {
      val budget = MaxRangeBytes / math.max(1, pages.getNumPartitions)
      val first = pages.context.runJob(
        pages,
        (it: Iterator[A]) => {
          val kept = Vector.newBuilder[A]
          var used = 0L
          while (it.hasNext && used <= budget) {
            val page = it.next()
            used += bytes(page)
            if (used <= budget) kept += page
          }
          if (used <= budget) Some(kept.result()) else None
        }
      )
      consume(first.indices.iterator.flatMap { part =>
        first(part) match {
          case Some(items) => items.iterator
          case None        => pages.context.runJob(pages, (it: Iterator[A]) => it.toArray, Seq(part)).head.iterator
        }
      })
    } finally pages.unpersist(blocking = false)
  }

  def changedKeys(rows: DataFrame, keys: Seq[String]): Option[Vector[Array[Byte]]] =
    indices(rows.schema, keys).flatMap { keyIndices =>
      val rowSchema = rows.schema
      val pages = rows.queryExecution.toRdd.mapPartitions { source =>
        val encoder = new KeyEncoder(rowSchema, keyIndices)
        val input   = source.buffered
        new Iterator[Vector[Array[Byte]]] {
          override def hasNext: Boolean = input.hasNext

          override def next(): Vector[Array[Byte]] = {
            if (!hasNext) throw new NoSuchElementException("No more append-state key pages")
            val page  = Vector.newBuilder[Array[Byte]]
            var rows  = 0
            var bytes = 0L
            while (input.hasNext && rows < SeedPageSize && bytes < MaxSeedPageBytes) {
              val key = encoder(input.next())
              page += key
              rows += 1
              bytes += key.length
            }
            page.result()
          }
        }
      }
      withBatchPages(pages)(page => page.iterator.map(_.length.toLong).sum) { it =>
        val seen = mutable.LinkedHashMap.empty[Vector[Byte], Array[Byte]]
        while (it.hasNext && seen.size <= MaxKeys) {
          it.next().foreach(key => seen.getOrElseUpdate(key.toVector, key))
        }
        if (it.hasNext || seen.size > MaxKeys) None else Some(seen.values.toVector)
      }
    }

  def fileCounts(spark: SparkSession, view: String): Map[String, Long] =
    AppendStateTargetIndexStore.fileCounts(spark, view)

  /** Existing target rows for these keys, fenced by the supplied Delta head and complete index manifest. */
  def lookupTokenAt(
      spark: SparkSession,
      view: String,
      location: String,
      head: Snapshot,
      schema: StructType,
      keys: Seq[String],
      requestedKeys: Seq[Array[Byte]],
      orderedColumn: Option[String] = None
  ): Option[LookupToken] = AppendStateTargetIndexStore.withMaintenanceLock(spark, view) {
    val current = DeltaLog.forTable(spark, new Path(location)).update()
    if (current.version != head.version || current.metadata.id != head.metadata.id) return None
    val effective = effectiveOrderedColumn(spark, view, head, schema, keys, orderedColumn).getOrElse(return None)
    val expected  = manifest(view, head, schema, keys, effective)
    if (!AppendStateTargetIndexStore.manifest(spark, view).exists(Arrays.equals(_, expected))) return None
    val values  = AppendStateTargetIndexStore.lookup(spark, view, requestedKeys)
    val entries = requestedKeys.zip(values).collect { case (key, Some(value)) => decode(key, value) }.toVector
    Some(
      new LookupToken(
        view,
        head.metadata.id,
        head.version,
        expected.clone(),
        requestedKeys.iterator.map(_.toVector).toSet,
        entries
      )
    )
  }

  def lookupAt(
      spark: SparkSession,
      view: String,
      location: String,
      head: Snapshot,
      schema: StructType,
      keys: Seq[String],
      changed: Seq[Array[Byte]],
      orderedColumn: Option[String] = None
  ): Option[Vector[Entry]] =
    lookupTokenAt(spark, view, location, head, schema, keys, changed, orderedColumn).map(_.entries)

  def lookup(spark: SparkSession, view: String, keys: Seq[Array[Byte]]): Vector[Entry] =
    keys
      .zip(AppendStateTargetIndexStore.lookup(spark, view, keys))
      .collect { case (key, Some(value)) =>
        decode(key, value)
      }
      .toVector

  def frame(spark: SparkSession, schema: StructType, entries: Seq[Entry]): DataFrame = {
    val output = StructType(
      schema.fields ++ Seq(
        StructField(FileColumn, StringType, nullable = false),
        StructField(PositionColumn, LongType, nullable = false)
      )
    )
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
    val bytes      = rows.iterator.map(_.getSizeInBytes.toLong).sum
    val partitions = math.min(1L + bytes / MaxSeedPageBytes, spark.sparkContext.defaultParallelism.toLong).toInt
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
      lookupToken: LookupToken,
      receipt: IndexedLocatedReplace.IndexedCommitReceipt,
      orderedColumn: Option[String] = None
  ): Boolean = {
    if (
      newHead.metadata.id != head.metadata.id ||
      receipt.tableId != head.metadata.id ||
      receipt.committedVersion != head.version + 1L ||
      newHead.version != receipt.committedVersion
    ) return false
    val log   = DeltaLog.forTable(spark, new Path(location))
    val fresh = log.update()
    if (fresh.version != newHead.version || fresh.metadata.id != newHead.metadata.id) return false
    val effective = effectiveOrderedColumn(spark, view, head, schema, keys, orderedColumn).getOrElse(return false)
    val expected  = manifest(view, head, schema, keys, effective)
    if (
      lookupToken.view != view ||
      lookupToken.tableId != head.metadata.id ||
      lookupToken.headVersion != head.version ||
      !Arrays.equals(lookupToken.manifest, expected) ||
      !changed.forall(key => lookupToken.requestedKeys.contains(key.toVector)) ||
      !AppendStateTargetIndexStore.manifest(spark, view).exists(Arrays.equals(_, expected))
    )
      return false
    val changedSet         = changed.iterator.map(_.toVector).toSet
    val orderedPutsBuilder = Vector.newBuilder[(Array[Byte], Array[Byte])]
    val puts =
      if (receipt.addedFiles.isEmpty) Vector.empty
      else {
        val table         = LocatedReplace.read(spark, location, newHead)
        val data          = LockedDeltaScan.subset(table, newHead, receipt.addedFiles).getOrElse(return false)
        val indexed       = indexedRows(spark, data, schema)
        val keyIndices    = indices(schema, keys).getOrElse(return false)
        val indexedSchema = indexed.schema
        val pages = indexed.queryExecution.toRdd.mapPartitions { rows =>
          val keyEncoder = new KeyEncoder(indexedSchema, keyIndices)
          val rowEncoder = new RowEncoder(schema)
          val fileIndex  = schema.length
          val posIndex   = schema.length + 1
          val input      = rows.buffered
          new Iterator[UpdatePage] {
            override def hasNext: Boolean = input.hasNext

            override def next(): UpdatePage = {
              if (!hasNext) throw new NoSuchElementException("No more append-state update pages")
              val entries = mutable.ArrayBuffer.empty[(Array[Byte], Array[Byte])]
              val ordered = mutable.ArrayBuffer.empty[(Array[Byte], Array[Byte])]
              var bytes   = 0L
              while (input.hasNext && entries.size < SeedPageSize && bytes < MaxSeedPageBytes) {
                val row   = input.next().copy()
                val key   = keyEncoder(row)
                val value = rowEncoder(row, row.getUTF8String(fileIndex).toString, row.getLong(posIndex))
                entries += key -> value
                bytes += key.length.toLong + value.length.toLong
                effective.foreach { column =>
                  orderedPair(key, row, schema, column).foreach { pair =>
                    ordered += pair
                    bytes += pair._1.length.toLong + pair._2.length.toLong
                  }
                }
              }
              val sortedEntries =
                entries.toVector.sortWith((left, right) => Arrays.compareUnsigned(left._1, right._1) < 0)
              val sortedOrdered =
                ordered.toVector.sortWith((left, right) => Arrays.compareUnsigned(left._1, right._1) < 0)
              UpdatePage(sortedEntries, sortedOrdered)
            }
          }
        }
        val values = Vector.newBuilder[(Array[Byte], Array[Byte])]
        withBatchPages(pages)(page =>
          (page.entries.iterator ++ page.orderedEntries.iterator).map { case (k, v) =>
            k.length.toLong + v.length
          }.sum
        ) { it =>
          it.foreach { page =>
            values ++= page.entries
            orderedPutsBuilder ++= page.orderedEntries
          }
        }
        val result = values.result()
        if (result.exists { case (key, _) => !changedSet.contains(key.toVector) }) return false
        result
      }
    if (receipt.addedFiles.nonEmpty && puts.isEmpty) return false
    val orderedPuts  = orderedPutsBuilder.result()
    val removedFiles = receipt.removedPhysicalPaths.iterator.map(path => new Path(location, path).toString).toVector
    val addedPaths   = receipt.addedFiles.iterator.map(file => new Path(location, file.path).toString).toSet
    val newCounts = puts.map { case (key, value) => decode(key, value) }.groupBy(_.file).map { case (file, entries) =>
      file -> (entries.map(_.position).max + 1L)
    }
    if (!addedPaths.subsetOf(newCounts.keySet)) return false
    val orderedDeletes = effective.toVector.flatMap { column =>
      lookupToken.entries.iterator
        .filter(entry => changedSet.contains(entry.key.toVector))
        .flatMap(entry => orderedPairFromEntry(entry, schema, column).map(_._1))
        .toVector
    }
    AppendStateTargetIndexStore.update(
      spark,
      view,
      changed,
      puts,
      removedFiles,
      addedPaths.map(path => path -> newCounts(path)).toMap,
      manifest(view, newHead, schema, keys, effective),
      orderedDeletes,
      orderedPuts
    )
    true
  }
}
