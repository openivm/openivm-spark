package org.openivm.spark.commands

import com.fasterxml.jackson.databind.JsonNode
import org.apache.spark.paths.SparkPath
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Alias, Attribute, Literal, UnsafeRow}
import org.apache.spark.sql.catalyst.expressions.objects.Invoke
import org.apache.spark.sql.catalyst.planning.PhysicalOperation
import org.apache.spark.sql.catalyst.plans.logical.Project
import org.apache.spark.sql.catalyst.plans.logical.statsEstimation.EstimationUtils
import org.apache.spark.sql.delta.{DeltaColumnMapping, Snapshot}
import org.apache.spark.sql.delta.actions.{AddFile, SetTransaction}
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.apache.spark.sql.delta.util.{DeltaFileOperations, JsonUtils}
import org.apache.spark.sql.execution.datasources.LogicalRelation
import org.apache.spark.sql.functions.{col, lit, udf, when, xxhash64}
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.apache.spark.sql.types._
import org.apache.spark.storage.StorageLevel
import org.apache.spark.unsafe.array.ByteArrayMethods
import org.apache.spark.unsafe.types.UTF8String
import org.apache.spark.util.LongAccumulator
import org.openivm.spark.common.{CdfChangeAvailability, MvMetadata, SourceVersionDelta}

import java.nio.charset.StandardCharsets
import java.time.{Instant, LocalDate, LocalDateTime, OffsetDateTime, ZoneOffset}
import java.time.temporal.ChronoUnit
import scala.collection.mutable.ArrayBuffer
import scala.util.Try
import scala.util.control.NonFatal

/** Replaces every row of a view by writing only the rows that differ from the stored ones.
  *
  * An overwritten input gives the view all of its rows anew, even where few changed, and an overwrite of the view tells
  * its readers that all of them were deleted and inserted. Here the new rows and the stored ones, with their positions,
  * meet in one shuffle. Each partition compares them byte by byte, counting copies, and one commit removes the surplus
  * stored copies by position and appends the missing ones. Without a difference nothing is written.
  *
  * Where most rows changed, an overwrite writes less. The files' statistics prove that before any row is read when a
  * column the view copies has only other values now, as a load time that a nightly reload gives every row.
  *
  * @param head  the view's own table, as the overwrite would replace it
  * @param input the snapshot of the view's only input, where the view reads it as it is
  */
private[commands] final class OverwriteDiff(
    spark: SparkSession,
    meta: MvMetadata,
    head: Snapshot,
    input: => Option[Snapshot]
) {
  import LocatedReplace.{File, Position}
  import OverwriteDiff._

  // How many of the view's next overwrites go uncompared, and how many did after the last comparison in vain.
  private var (left, pause) = meta.properties
    .get(PauseProperty)
    .flatMap(text => Try(text.split('/').map(_.toInt)).toOption)
    .collect { case Array(a, b) => a -> b }
    .getOrElse(0 -> 0)

  /** `next` with how many of the view's next overwrites go uncompared. */
  def remember(next: MvMetadata): MvMetadata =
    next.copy(properties =
      if (pause > 0) next.properties.updated(PauseProperty, s"$left/$pause") else next.properties - PauseProperty
    )

  /** Makes the view's table hold `rows`, or returns false, with nothing written, where the caller must overwrite it. */
  def write(rows: DataFrame, profile: RefreshProfile): Boolean = {
    val started = System.nanoTime()
    val outcome =
      try difference(rows)
      catch {
        case NonFatal(missing) if CdfChangeAvailability.isChangeDataUnavailable(missing) => Left("unreadable_rows")
      }
    profile.appendStep(
      Step,
      outcome.fold("written=overwrite;reason=" + _, "written=" + _),
      (System.nanoTime() - started) / 1000000L
    )
    outcome.isRight
  }

  private def difference(rows: DataFrame): Either[String, String] = {
    val conf = spark.sessionState.conf
    val marker = for {
      id      <- conf.getConf(DeltaSQLConf.DELTA_IDEMPOTENT_DML_TXN_APP_ID)
      version <- conf.getConf(DeltaSQLConf.DELTA_IDEMPOTENT_DML_TXN_VERSION)
    } yield SetTransaction(id, version, Some(System.currentTimeMillis()))
    val located = LocatedReplace.locate(
      LocatedReplace.read(spark, meta.location, head),
      head,
      0L,
      allowDistributed = true,
      marker = marker,
      anySize = true
    )
    located match {
      case Some(stored)
          if head.sizeInBytes <= RepairLimit.MaxComparedBytes && SourceVersionDelta.supportsBagDiff(rows.schema) &&
            DataType.equalsIgnoreNullability(head.metadata.schema, rows.schema) &&
            !rows.columns.exists(c => c.equalsIgnoreCase(At) || c.equalsIgnoreCase(Key)) =>
        if (left > 0) {
          left -= 1
          Left("mostly_changed_before")
        } else {
          val files = head.allFiles.collect().toSeq
          provenDense(rows, files).toLeft(()).flatMap(_ => compare(rows, stored, files, marker))
        }
      case _ => Left("unsupported_table")
    }
  }

  private def provenDense(rows: DataFrame, stored: Seq[AddFile]): Option[String] =
    rows.queryExecution.optimizedPlan match {
      case PhysicalOperation(fields, filters, _: LogicalRelation) =>
        input.filter(LocatedReplace.listable).flatMap { snapshot =>
          val files           = snapshot.allFiles.collect().toSeq
          lazy val (was, now) = (stored.map(statistics), files.map(statistics))
          def moved(name: String, from: String): Boolean = (for {
            (oldest, newest, oldNulls) <- bounds(was, head.metadata.schema(name))
            (least, greatest, nulls)   <- bounds(now, snapshot.metadata.schema(from))
          } yield (least > newest || greatest < oldest) && !(oldNulls && nulls)).getOrElse(false)
          def count(of: Seq[AddFile]) =
            of.foldLeft(Option(BigInt(0)))((sum, file) => for { a <- sum; b <- file.numLogicalRecords } yield a + b)
          fields
            .collectFirst {
              case a: Attribute if moved(a.name, a.name)            => a.name
              case Alias(a: Attribute, name) if moved(name, a.name) => name
            }
            .map(name => s"column_moved;column=$name")
            .orElse((for { a <- count(stored); b <- count(files) if filters.isEmpty } yield a -> b).collect {
              case (a, b) if dense((a - b).abs, a + b) => "row_counts"
            })
        }
      case _ => None
    }

  private def compare(
      rows: DataFrame,
      stored: DataFrame,
      files: Seq[AddFile],
      marker: Option[SetTransaction]
  ): Either[String, String] = {
    val columns = rows.columns.toSeq.map(name => col(DistinctPresence.quote(name)))
    val size    = columns.size
    val root    = head.deltaLog.dataPath.toString
    val unknown = spark.sparkContext.longAccumulator
    val positions = new StoredPositions(
      files.map(f => SparkPath.fromPath(DeltaFileOperations.absolutePath(root, f.path)).urlEncoded).toArray,
      unknown
    )
    val plan       = stored.queryExecution.analyzed
    val (kept, at) = plan.output.splitAt(size)
    val packed     = Alias(Invoke(Literal.fromObject(positions), "pack", LongType, at), At)()
    val compared   = spark.sparkContext.longAccumulator
    val (schema, found) =
      unmatched(rows, StreamingDatasetAccess.ofRows(spark, Project(kept :+ packed, plan)), compared)
    val changes = found.persist(StorageLevel.MEMORY_AND_DISK)
    def count(partitions: Seq[Int]): (Long, Long) =
      spark.sparkContext
        .runJob(
          changes,
          (found: Iterator[InternalRow]) =>
            found.foldLeft((0L, 0L)) { case ((removed, added), row) =>
              if (row.getLong(size) < 0L) (removed, added + 1L) else (removed + 1L, added)
            },
          partitions
        )
        .foldLeft((0L, 0L)) { case ((a, b), (c, d)) => (a + c, b + d) }
    def tooMany(changed: Long): Boolean = dense(changed, compared.sum)
    try {
      // The hash of a row chooses its partition, so the partitions that the first tasks compare are a sample of all rows.
      val (sample, rest)     = changes.partitions.indices.splitAt(spark.sparkContext.defaultParallelism)
      val (removed0, added0) = count(sample)
      val (removed, added) =
        if (tooMany(removed0 + added0)) (removed0, added0)
        else {
          val (r, a) = count(rest)
          (removed0 + r, added0 + a)
        }
      // A partition that is lost and compared again counts twice from here on.
      val total = compared.sum
      if (tooMany(removed + added)) {
        pause = (pause * 2 + 1).min(MaxPause)
        left = pause
        Left(s"mostly_changed;changed=${removed + added};compared=$total")
      } else {
        pause = 0
        if (removed + added == 0L) Right(s"nothing;compared=$total")
        else if (unknown.sum > 0L) Left("unknown_files")
        else {
          val held  = StreamingDatasetAccess.fromInternalRows(spark, changes, schema)
          val file  = udf((at: Long) => positions.file(at))
          val stale = held.where(col(At) >= 0L)
          val fresh = held.where(col(At) < 0L).select(columns: _*)
          val bytes = BigInt(added) * EstimationUtils.getSizePerRow(fresh.queryExecution.analyzed.output)
          LocatedReplace
            .commit(
              head.deltaLog,
              head,
              stale.select(
                columns :+ file(col(At)).as(File) :+ col(At).bitwiseAND(StoredPositions.RowMask).as(Position): _*
              ),
              fresh,
              WriteSizing.writers(spark, bytes),
              marker = marker,
              counts = Some(removed -> added),
              feedWriters = Some(((removed + added) / FeedRows + 1L).min(spark.sparkContext.defaultParallelism).toInt)
            )
            .map(touched => s"difference;removed=$removed;added=$added;compared=$total;files=$touched")
            .toRight("unproven_positions")
        }
      }
    } finally changes.unpersist()
  }
}

private[commands] object OverwriteDiff {

  /** The step that says how an overwritten input reached the view's table, and why where that was an overwrite. */
  val Step = "overwrite_diff"

  /** After an overwrite that changed most rows, comparing pauses, each time about twice as long: how many overwrites
    * are left of the pause, and its length.
    */
  val PauseProperty    = "_ivm_overwrite_diff_pause"
  private val MaxPause = 63

  // Changed rows that one task writes to the change feed in about a second.
  private val FeedRows = 250000L

  private[commands] val At = "openivm_diff_position"

  private val Key = "openivm_diff_key"

  // The difference writes each changed row up to twice more than an overwrite does, once in the change feed. Few
  // changed rows cost nothing either way, and readers gain from the exact ones.
  private def dense(changed: BigInt, compared: BigInt): Boolean = changed > 100000L && changed * 4 > compared

  private def statistics(file: AddFile): JsonNode = JsonUtils.mapper.readTree(Option(file.stats).getOrElse("{}"))

  // The least and the greatest value of a column, and whether it has NULLs, or None where a file does not tell.
  private def bounds(files: Seq[JsonNode], field: StructField): Option[(BigInt, BigInt, Boolean)] = Try {
    val name = DeltaColumnMapping.getPhysicalName(field)
    def count(value: JsonNode): Long = {
      require(value.isIntegralNumber)
      value.longValue
    }
    def nulls(file: JsonNode): Long = count(file.get("nullCount").get(name))
    val held                        = files.filter(file => nulls(file) < count(file.get("numRecords")))
    (
      held.map(file => number(file.get("minValues").get(name), field.dataType, greatest = false)).min,
      held.map(file => number(file.get("maxValues").get(name), field.dataType, greatest = true)).max,
      files.exists(nulls(_) > 0L)
    )
  }.toOption

  private val TextBytes = 256

  // Values in the order of their type. Delta cuts timestamps to milliseconds, and may cut text to its first characters.
  private def number(value: JsonNode, dataType: DataType, greatest: Boolean): BigInt = {
    def micros(at: Instant) = ChronoUnit.MICROS.between(Instant.EPOCH, at) + (if (greatest) 999L else 0L)
    dataType match {
      case ByteType | ShortType | IntegerType | LongType if value.isIntegralNumber => value.longValue
      case DateType         => LocalDate.parse(value.asText).toEpochDay
      case TimestampType    => micros(OffsetDateTime.parse(value.asText).toInstant)
      case TimestampNTZType => micros(LocalDateTime.parse(value.asText).toInstant(ZoneOffset.UTC))
      case StringType if value.isTextual =>
        val text = value.textValue.getBytes(StandardCharsets.UTF_8)
        require(text.length < TextBytes)
        BigInt(1, text.padTo(TextBytes, (if (greatest) -1 else 0).toByte))
    }
  }

  /** The rows of `stored`, whose last column [[At]] is their position, that none of `rows` matches, and those of `rows`
    * that no stored one does, at -1. A lost partition that is compared again must find the same copies of a row
    * surplus, in whatever order the shuffle then delivers them, so they sort by position.
    */
  private[commands] def unmatched(
      rows: DataFrame,
      stored: DataFrame,
      compared: LongAccumulator
  ): (StructType, RDD[InternalRow]) = {
    val spark   = rows.sparkSession
    val columns = rows.columns.toSeq.map(name => col(DistinctPresence.quote(name)))
    val size    = columns.size
    // The new copies of a row sort before the stored ones.
    val key = xxhash64(columns: _*).bitwiseAND(-2L).bitwiseOR(when(col(At) < 0L, 0L).otherwise(1L))
    val sorted = rows
      .select(columns :+ lit(-1L).as(At): _*)
      .union(stored)
      .repartition(columns: _*)
      .withColumn(Key, key)
      .sortWithinPartitions(Key, At)
    sorted.schema -> ShuffleSizing
      .withSized(spark, ShuffleSizing.inputBytes(sorted.queryExecution.analyzed))(sorted.queryExecution.toRdd)
      .mapPartitions[InternalRow](partition => new Changes(partition, size, compared))
  }

  private final class Copies(val row: UnsafeRow) { var missing = 1L }

  /** Of one partition of rows sorted by [[Key]], the stored copies no new one matches and the new copies no stored one
    * matches. Rows are equal where their bytes are, which tells apart signs of zero, NaN payloads and malformed text.
    */
  private final class Changes(rows: Iterator[InternalRow], columns: Int, compared: LongAccumulator)
      extends Iterator[InternalRow] {
    // The bytes of a row around its position and key.
    private val before                       = UnsafeRow.calculateBitSetWidthInBytes(columns + 2) + 8 * columns
    private val after                        = before + 16
    private val fresh                        = ArrayBuffer.empty[Copies]
    private var key                          = 0L
    private var read                         = 0L
    private var ready: Iterator[InternalRow] = Iterator.empty

    override def hasNext: Boolean = {
      while (ready.isEmpty && rows.hasNext) take(rows.next().asInstanceOf[UnsafeRow])
      if (ready.isEmpty) {
        flush()
        compared.add(read)
        read = 0L
      }
      ready.hasNext
    }

    override def next(): InternalRow = if (hasNext) ready.next() else Iterator.empty.next()

    private def take(row: UnsafeRow): Unit = {
      read += 1L
      val current = row.getLong(columns + 1) | 1L
      if (current != key) {
        flush()
        key = current
      }
      val isNew = row.getLong(columns) < 0L
      fresh.find(copies => same(copies.row, row)) match {
        case Some(copies) if isNew               => copies.missing += 1L
        case Some(copies) if copies.missing > 0L => copies.missing -= 1L
        case None if isNew                       => fresh += new Copies(row.copy())
        case _                                   => ready ++= Iterator.single(row.copy())
      }
    }

    private def flush(): Unit = {
      fresh.foreach { copies =>
        if (copies.missing > 0L) ready ++= Iterator.fill(Math.toIntExact(copies.missing))(copies.row)
      }
      fresh.clear()
    }

    private def same(a: UnsafeRow, b: UnsafeRow): Boolean = {
      val bytes = a.getSizeInBytes
      def equal(from: Int, to: Int) = ByteArrayMethods.arrayEquals(
        a.getBaseObject,
        a.getBaseOffset + from,
        b.getBaseObject,
        b.getBaseOffset + from,
        (to - from).toLong
      )
      bytes == b.getSizeInBytes && equal(0, before) && equal(after, bytes)
    }
  }
}

/** Packs the position of a stored row, the path of its file and its index in that file, into one number and back. A
  * file that is not among `paths` counts as `unknown` and has no position.
  */
private[commands] final class StoredPositions(paths: Array[String], unknown: LongAccumulator) extends Serializable {
  import StoredPositions.RowBits

  @transient private lazy val ordinals = {
    val map = new java.util.HashMap[UTF8String, java.lang.Long](paths.length * 2)
    paths.indices.foreach(i => map.put(UTF8String.fromString(paths(i)), i.toLong))
    map
  }
  @transient private var path: UTF8String = _
  @transient private var first            = 0L

  def pack(file: UTF8String, row: Long): Long = {
    if (!file.equals(path)) {
      if (!ordinals.containsKey(file)) unknown.add(1L)
      first = ordinals.getOrDefault(file, 0L) << RowBits
      path = file.copy()
    }
    first | row
  }

  def file(at: Long): String = paths((at >>> RowBits).toInt)
}

private[commands] object StoredPositions {
  private val RowBits = 40
  val RowMask: Long   = (1L << RowBits) - 1L
}
