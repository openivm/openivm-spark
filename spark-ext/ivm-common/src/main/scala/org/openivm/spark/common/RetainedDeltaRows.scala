package org.openivm.spark.common

import java.io.{
  BufferedInputStream,
  BufferedOutputStream,
  ByteArrayInputStream,
  ByteArrayOutputStream,
  DataInputStream,
  DataOutputStream
}
import java.security.MessageDigest
import java.util.UUID
import java.util.zip.{DeflaterOutputStream, InflaterInputStream}

import org.apache.spark.{HashPartitioner, Partition, TaskContext}
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{UnsafeProjection, UnsafeRow}
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.apache.spark.sql.types.StructType
import org.apache.spark.storage.StorageLevel
import org.openivm.spark.common.rocksdb.{
  OpenIvmRocksDB,
  OpenIvmRocksDBBatchOps,
  OpenIvmRocksDBRegistry,
  OpenIvmStateBarrier,
  RocksDBCodec
}
import org.rocksdb.RocksDB

/** Immutable segments of an append subscription's projected input. Only the head published
  * with the MV cursor is visible. A failed write cannot change an older cut or its replay.
  */
private[spark] object RetainedDeltaRows {
  private val Family  = RocksDBCodec.fromUtf8(RocksDB.DEFAULT_COLUMN_FAMILY)
  private val Pending = RocksDBCodec.utf8("accepted_input:pending")
  private val Staged  = RocksDBCodec.utf8("accepted_input:staged:")
  // A segment's seal stays in the default family. The V3 snapshot layout keeps the blocks and checksums of segments
  // written after it in a family of their own, which a store that never used it lacks.
  private val Payloads = Seq(Family, "retained_blocks")

  private[spark] val afterCaptureOpenForTesting = new scala.util.DynamicVariable[() => Unit](() => ())

  final case class Head(id: String, version: Long, digest: String)

  // Only a descriptor lives in the plan. The task serializer fetches its one immutable
  // block; neither the driver nor every executor holds a broadcast of the whole history.
  private final class Block(val index: Int, @transient val load: () => Array[Byte]) extends Partition {
    private def writeReplace(): AnyRef = new Payload(index, load())
  }
  private final class Payload(val index: Int, val bytes: Array[Byte]) extends Partition

  final class InputRDD private[RetainedDeltaRows] (
      spark: SparkSession,
      @transient private val blocks: Array[Partition],
      val proof: String,
      width: Int
  ) extends RDD[InternalRow](spark.sparkContext, Nil) {
    setName(proof)
    override protected def getPartitions: Array[Partition] = blocks
    override def compute(partition: Partition, context: TaskContext): Iterator[InternalRow] =
      partition match {
        case p: Payload => decode(p.bytes, width)
        case b: Block   => decode(b.load(), width)
        case _          => throw new IllegalStateException("Unknown accepted input partition")
      }
  }

  def streamOwner(identity: String): String = "stream-lookup/" + RewriteLineage.sha256Utf8(identity)

  private def isStream(view: String): Boolean = view.matches("stream-lookup/[0-9a-f]{64}")

  private def streamStages(identity: String): Array[Byte] = {
    require(identity.matches("[0-9a-f]{64}"), "Invalid retained lookup identity")
    RocksDBCodec.utf8(s"accepted_input:stream-staged:$identity:")
  }

  def statePath(spark: SparkSession, view: String): String = {
    val path =
      if (isStream(view))
        OpenIvmStatePaths
          .openIvmRoot(spark)
          .resolve("streaming")
          .resolve("lookups")
          .resolve(view.stripPrefix("stream-lookup/"))
          .resolve("rocksdb")
          .toString
      else OpenIvmStatePaths.perMvDbPath(spark, view)
    require(new java.io.File(path).getCanonicalPath == path, "Non-canonical or symbolic input state path")
    path
  }

  private def open(spark: SparkSession, view: String): OpenIvmRocksDB =
    OpenIvmRocksDBRegistry.getOrOpen(spark, statePath(spark, view), OpenIvmStatePaths.PerMvColumnFamilies)

  private def key(id: String, index: Long) = RocksDBCodec.utf8(s"accepted_input:v1:$id:$index")

  private[common] def onlyStagedInput(db: OpenIvmRocksDB): Boolean = {
    val ids = scala.collection.mutable.Set.empty[String]
    def staged(id: String): Boolean =
      ids.contains(id) || (scala.util.Try(UUID.fromString(id).toString).toOption.contains(id) &&
        db.get(Family, Staged ++ RocksDBCodec.utf8(id)).exists(value => RocksDBCodec.fromUtf8(value) == id) &&
        ids.add(id))
    db.withSession {
      db.onlyUserKeys(OpenIvmStatePaths.PerMvColumnFamilies.toSet ++ Payloads) { (family, bytes) =>
        val text = RocksDBCodec.fromUtf8(bytes)
        (family == Family && text.startsWith("accepted_input:staged:") && staged(text.stripPrefix("accepted_input:staged:"))) ||
        (Payloads.contains(family) && text.startsWith("accepted_input:v1:") &&
          staged(text.stripPrefix("accepted_input:v1:").takeWhile(_ != ':')))
      }
    }
  }

  def prepare(spark: SparkSession, view: String, intent: String): Unit = {
    val db = open(spark, view)
    db.withBatch(batch => OpenIvmRocksDBBatchOps.put(db, batch, Family, Pending, RocksDBCodec.utf8(intent)))
    ()
  }

  def pending(spark: SparkSession, view: String): Option[String] =
    open(spark, view).get(Family, Pending).map(RocksDBCodec.fromUtf8)

  private[spark] def committed(spark: SparkSession, view: String): Unit = {
    val db = open(spark, view)
    db.withBatch(batch => committed(db, batch))
  }

  private[common] def committed(db: OpenIvmRocksDB, batch: org.rocksdb.WriteBatch): Unit = {
    OpenIvmRocksDBBatchOps.delete(db, batch, Family, Pending)
    db.foreachPrefix(Family, Staged)((k, _) => OpenIvmRocksDBBatchOps.delete(db, batch, Family, k))
  }

  /** Whether `view` keeps no prepared intent and no staged segment, which committing its view's next cut would clear.
    * It reads the view's store only where that store exists.
    */
  private[spark] def settled(spark: SparkSession, view: String): Boolean =
    !OpenIvmStatePaths.isExistingDb(statePath(spark, view)) || {
      val db     = open(spark, view)
      var staged = false
      db.foreachPrefix(Family, Staged)((_, _) => staged = true)
      db.get(Family, Pending).isEmpty && !staged
    }

  def retire(spark: SparkSession, owner: String): Unit =
    if (OpenIvmStatePaths.isExistingDb(statePath(spark, owner))) {
      val db = open(spark, owner)
      db.withBatch(batch =>
        OpenIvmRocksDBBatchOps.deleteRange(
          db,
          batch,
          Family,
          RocksDBCodec.utf8("accepted_input:"),
          RocksDBCodec.utf8("accepted_input;")
        )
      )
      ()
    }

  /** Only after proving there was no unfinalized target write can these segments be abandoned. */
  def reclaim(spark: SparkSession, view: String, keep: Set[String]): Unit =
    if (OpenIvmStatePaths.isExistingDb(statePath(spark, view))) {
      val db     = open(spark, view)
      val staged = db.prefixScan(Family, Staged).map { case (_, id) => RocksDBCodec.fromUtf8(id) }.toVector
      staged.filterNot(keep).foreach(discard(spark, view, _))
      if (staged.nonEmpty) db.withBatch(batch => committed(db, batch))
    }

  /** Removes every committed segment of `view` that no chain from `heads` reaches, as after an input stops keeping a
    * copy of its rows, then compacts the ranges it removed so the files it synchronizes shrink. `heads` holds each head
    * of the view's recorded cut with its subscription identity, and is read only after proving there was no
    * unfinalized target write. Returns whether it removed any segment.
    */
  def retireUnreachable(spark: SparkSession, view: String, heads: Seq[(Head, String)]): Boolean =
    if (isStream(view) || !OpenIvmStatePaths.isExistingDb(statePath(spark, view))) false
    else {
      val db = open(spark, view)
      db.withSession {
        val kept = heads
          .flatMap { case (head, identity) =>
            Iterator
              .iterate(Option(head))(_.flatMap(current => stamp(db, current, identity)._3))
              .takeWhile(_.nonEmpty)
              .map(_.get.id)
          }
          .distinct
          .sorted
        // Segment keys sort by their fixed-length ids, so the gaps between kept segments hold all the others.
        def at(suffix: String) = RocksDBCodec.utf8(s"accepted_input:v1:$suffix")
        val starts             = at("") +: kept.map(id => at(s"$id;"))
        val ends               = kept.map(id => at(s"$id:")) :+ RocksDBCodec.utf8("accepted_input:v1;")
        val gaps = Payloads.map(family =>
          family -> starts.zip(ends).filter { case (from, until) => db.anyKeyInRange(family, from, until) }
        )
        if (gaps.exists(_._2.nonEmpty)) {
          db.withBatch { batch =>
            gaps.foreach { case (family, ranges) =>
              ranges.foreach { case (from, until) =>
                OpenIvmRocksDBBatchOps.deleteRange(db, batch, family, from, until)
              }
            }
          }
          gaps.foreach { case (family, ranges) => db.reclaimRanges(family, ranges) }
        }
        gaps.exists(_._2.nonEmpty)
      }
    }

  def committedLookup(spark: SparkSession, view: String, identity: String, head: Head): Unit = {
    require(isStream(view), "Expected a retained lookup owner")
    val db     = open(spark, view)
    val marker = streamStages(identity) ++ RocksDBCodec.utf8(head.id)
    db.withBatch(batch => OpenIvmRocksDBBatchOps.delete(db, batch, Family, marker))
    ()
  }

  /** Before backing up a reset, make every segment of the previous chain independently
    * reclaimable. Until the checkpoint switches heads, the old cut still protects all of them.
    */
  def stageLookupReset(spark: SparkSession, view: String, identity: String, previous: Head): Unit = {
    require(isStream(view), "Expected a retained lookup owner")
    val prefix = streamStages(identity)
    val db     = open(spark, view)
    db.withSession {
      val ids  = Vector.newBuilder[Array[Byte]]
      var next = Option(previous)
      while (next.nonEmpty) {
        val current = next.get
        require(UUID.fromString(current.id).toString == current.id, "Invalid retained lookup segment")
        next = verifiedParent(db, current, identity)((_, _) => ())
        ids += RocksDBCodec.utf8(current.id)
      }
      db.withBatch { batch =>
        ids.result().foreach(id => OpenIvmRocksDBBatchOps.put(db, batch, Family, prefix ++ id, id))
      }
    }
    ()
  }

  /** A backup can contain still-staged segments that the checkpoint has since published. Follow
    * the durable cut, not the last in-memory head, before removing anything from this subscription.
    */
  def reclaimLookup(spark: SparkSession, view: String, identity: String, published: Option[Head]): Boolean = {
    require(isStream(view), "Expected a retained lookup owner")
    if (!OpenIvmStatePaths.isExistingDb(statePath(spark, view))) return false
    val db     = open(spark, view)
    val prefix = streamStages(identity)
    db.withSession {
      val staged = db.prefixScan(Family, prefix).toVector
      if (staged.isEmpty) false
      else {
        val abandoned = scala.collection.mutable.Set.empty[String]
        staged.foreach { case (marker, value) =>
          val id = RocksDBCodec.fromUtf8(value)
          require(
            UUID.fromString(id).toString == id && java.util.Arrays.equals(marker, prefix ++ value),
            "Invalid lookup stage"
          )
          db.get(Family, key(id, -1L)).foreach { seal =>
            require(RocksDBCodec.fromUtf8(seal).startsWith(identity + "\n"), "Foreign retained lookup segment")
          }
          abandoned += id
        }
        var next = published
        while (next.nonEmpty && abandoned.nonEmpty) {
          val current = next.get
          abandoned -= current.id
          next = verifiedParent(db, current, identity)((_, _) => ())
        }
        db.withBatch { batch =>
          abandoned.foreach(id => deleteSegment(db, batch, id))
          staged.foreach { case (marker, _) => OpenIvmRocksDBBatchOps.delete(db, batch, Family, marker) }
        }
        abandoned.nonEmpty
      }
    }
  }

  // Rows reach zlib in 64 KB slices through DirectZlib, which never pins them in a JNI critical region.
  private def encode(records: Iterator[InternalRow], schema: StructType): Iterator[Array[Byte]] = {
    val project = UnsafeProjection.create(schema)
    new Iterator[Array[Byte]] {
      override def hasNext: Boolean = records.hasNext
      override def next(): Array[Byte] = DirectZlib.compressing { deflater =>
        val buffer = new ByteArrayOutputStream()
        val output = new DataOutputStream(
          new BufferedOutputStream(
            new DeflaterOutputStream(buffer, deflater, DirectZlib.SliceBytes),
            DirectZlib.SliceBytes
          )
        )
        try {
          while (records.hasNext && output.size() < 1024 * 1024) {
            val bytes = project(records.next()).getBytes
            output.writeInt(bytes.length)
            output.write(bytes)
          }
          output.writeInt(-1)
        } finally output.close()
        buffer.toByteArray
      }
    }
  }

  private def decode(block: Array[Byte], width: Int): Iterator[InternalRow] = DirectZlib.decompressing { inflater =>
    val stream = new DataInputStream(
      new BufferedInputStream(
        new InflaterInputStream(new ByteArrayInputStream(block), inflater, DirectZlib.SliceBytes),
        DirectZlib.SliceBytes
      )
    )
    try {
      val rows   = Vector.newBuilder[InternalRow]
      var length = stream.readInt()
      while (length != -1) {
        val bytes = new Array[Byte](length)
        stream.readFully(bytes)
        val row = new UnsafeRow(width)
        row.pointTo(bytes, bytes.length)
        rows += row
        length = stream.readInt()
      }
      require(stream.read() == -1, "Trailing bytes in accepted input block")
      rows.result().iterator
    } finally stream.close()
  }

  // Encoded bytes one job may return to the driver. Only a single oversized block exceeds it.
  private val PullBytes = 32L << 20
  private val PageSize  = 4

  // Contiguous runs of `items` whose bytes fit one pull. A heavier item travels alone.
  private def pulls(items: IndexedSeq[Int])(bytes: Int => Long)(pull: IndexedSeq[Int] => Unit): Unit = {
    var from = 0
    while (from < items.length) {
      var until = from + 1
      var total = bytes(items(from))
      while (until < items.length && total + bytes(items(until)) <= PullBytes) {
        total += bytes(items(until))
        until += 1
      }
      pull(items.slice(from, until))
      from = until
    }
  }

  private def transfer(blocks: RDD[Array[Byte]])(write: Iterator[Array[Byte]] => Unit): Unit = {
    val sc = blocks.context
    // One job encodes every partition at the cluster's full width, and only it reads the input. A partition
    // within its share of one pull returns its blocks at once; the others report sizes and stay persisted.
    val share = PullBytes / math.max(1, blocks.getNumPartitions)
    val first = sc.runJob(
      blocks,
      (it: Iterator[Array[Byte]]) => {
        val sizes  = Array.newBuilder[Int]
        val kept   = Array.newBuilder[Array[Byte]]
        var total  = 0L
        var inline = true
        it.foreach { block =>
          sizes += block.length
          total += block.length
          if (inline && total > share) {
            inline = false
            kept.clear()
          }
          if (inline) kept += block
        }
        sizes.result() -> (if (inline) Some(kept.result()) else None)
      }
    )
    write(first.iterator.flatMap(_._2.iterator.flatMap(_.iterator)))

    val sizes                  = first.map(_._1)
    def bytes(part: Int): Long = sizes(part).foldLeft(0L)(_ + _)
    val (whole, paged) = sizes.indices
      .filter(first(_)._2.isEmpty)
      .partition(part => sizes(part).length == 1 || bytes(part) <= PullBytes)
    pulls(whole)(bytes) { group =>
      write(sc.runJob(blocks, (it: Iterator[Array[Byte]]) => it.toArray, group).iterator.flatMap(_.iterator))
    }

    // Give each page of a partition larger than one pull a unique shuffle partition.
    if (paged.nonEmpty) {
      val counts = new Array[Int](sizes.length)
      paged.foreach(part => counts(part) = sizes(part).length)
      val starts = counts.scanLeft(0)((start, n) => Math.addExact(start, (n + PageSize - 1) / PageSize))
      val weight = paged.flatMap(part => sizes(part).grouped(PageSize).map(_.foldLeft(0L)(_ + _))).toArray
      val pages = blocks
        .mapPartitionsWithIndex { (part, it) =>
          if (counts(part) == 0) Iterator.empty
          else
            it.grouped(PageSize).zipWithIndex.map { case (page, index) =>
              require(
                page.size == math.min(PageSize, counts(part) - index * PageSize),
                "Retained partition size changed"
              )
              (starts(part) + index) -> page.toArray
            }
        }
        .partitionBy(new HashPartitioner(starts.last))
        .values
      pulls(weight.indices)(weight(_)) { group =>
        val results = sc.runJob(
          pages,
          (it: Iterator[Array[Array[Byte]]]) => {
            require(it.hasNext, "Missing retained page")
            val page = it.next()
            require(!it.hasNext, "Duplicate retained page")
            page
          },
          group
        )
        write(results.iterator.flatMap(_.iterator))
      }
    }
  }

  /** A version 7 UUID, whose leading 48 bits count milliseconds since the epoch: segments then sort by when they were
    * written, so the keys of a chain retired as a whole form few contiguous runs.
    */
  private def timeOrderedId(): String = {
    val random = java.util.concurrent.ThreadLocalRandom.current()
    val most   = (System.currentTimeMillis() << 16) | 0x7000L | (random.nextLong() & 0x0fffL)
    val least  = (random.nextLong() & 0x3fffffffffffffffL) | Long.MinValue
    new UUID(most, least).toString
  }

  def append(
      rows: DataFrame,
      view: String,
      identity: String,
      version: Long,
      parent: Option[Head]
  ): Head = {
    val stream = isStream(view)
    val stage  = if (stream) streamStages(identity) else Staged
    val schema = rows.schema
    val blocks = rows.queryExecution.toRdd.mapPartitions(encode(_, schema)).persist(StorageLevel.DISK_ONLY)
    val db     = open(rows.sparkSession, view)
    afterCaptureOpenForTesting.value()
    val id     = timeOrderedId()
    val marker = stage ++ RocksDBCodec.utf8(id)
    val hash   = MessageDigest.getInstance("SHA-256")
    var count  = 0L
    try {
      db.withBatch(batch => OpenIvmRocksDBBatchOps.put(db, batch, Family, marker, RocksDBCodec.utf8(id)))
      // Run the jobs outside the shard lock. Only the final seal makes these writes addressable.
      transfer(blocks) { chunk =>
        if (chunk.hasNext) db.withBatch { batch =>
          chunk.foreach { block =>
            val checksum = MessageDigest.getInstance("SHA-256").digest(block)
            hash.update(checksum)
            OpenIvmRocksDBBatchOps.put(db, batch, Family, key(id, count), block)
            OpenIvmRocksDBBatchOps.put(db, batch, Family, key(id, -2L - count), checksum)
            count += 1L
          }
        }
      }
      val link       = parent.fold("")(p => s"${p.id}\n${p.version}\n${p.digest}")
      val stampBytes = RocksDBCodec.utf8(s"$identity\n$version\n$count\n$link")
      db.withBatch(batch => OpenIvmRocksDBBatchOps.put(db, batch, Family, key(id, -1), stampBytes))
      Head(id, version, hex(hash.digest(stampBytes)))
    } catch {
      case failure: Throwable =>
        try {
          if (stream)
            db.withBatch { batch =>
              deleteSegment(db, batch, id)
              OpenIvmRocksDBBatchOps.delete(db, batch, Family, marker)
            }
          else discard(rows.sparkSession, view, id)
        } catch { case cleanup: Throwable => failure.addSuppressed(cleanup) }
        throw failure
    } finally blocks.unpersist(blocking = true)
  }

  def discard(spark: SparkSession, view: String, id: String): Unit = {
    val db = open(spark, view)
    db.withBatch(batch => deleteSegment(db, batch, id))
    ()
  }

  private def deleteSegment(db: OpenIvmRocksDB, batch: org.rocksdb.WriteBatch, id: String): Unit = {
    val prefix = s"accepted_input:v1:${UUID.fromString(id)}"
    OpenIvmRocksDBBatchOps.deleteRange(
      db,
      batch,
      Family,
      RocksDBCodec.utf8(prefix + ":"),
      RocksDBCodec.utf8(prefix + ";")
    )
  }

  private def hex(bytes: Array[Byte]): String = bytes.map(b => f"${b & 255}%02x").mkString

  private def stamp(db: OpenIvmRocksDB, head: Head, identity: String): (Array[Byte], Long, Option[Head]) = {
    val bytes =
      db.get(Family, key(head.id, -1)).getOrElse(throw new IllegalStateException("Missing accepted input state"))
    val fields = RocksDBCodec.fromUtf8(bytes).split("\n", -1)
    require(
      (fields.length == 4 || fields.length == 6) && fields.head == identity && fields(1).toLong == head.version,
      "Accepted input state does not match the subscription"
    )
    val count = fields(2).toLong
    require(count >= 0, "Invalid accepted input block count")
    val parent = if (fields.length == 6) Some(Head(fields(3), fields(4).toLong, fields(5))) else None
    require(parent.forall(p => p.version >= 0 && p.version < head.version), "Invalid accepted input version chain")
    (bytes, count, parent)
  }

  def verify(spark: SparkSession, view: String, head: Head, identity: String): Unit = {
    stamp(open(spark, view), head, identity)
    ()
  }

  /** Whether this driver's state holds the retained chain whose head is `head`. Creates no state when it holds none. */
  def holds(spark: SparkSession, view: String, head: Head): Boolean =
    new java.io.File(statePath(spark, view)).isDirectory && open(spark, view).get(Family, key(head.id, -1)).nonEmpty

  /** The subscription identity that the newest segment of the chain at `head` records, unless that segment is gone. */
  def recordedIdentity(spark: SparkSession, view: String, head: Head): Option[String] =
    if (!OpenIvmStatePaths.isExistingDb(statePath(spark, view))) None
    else
      open(spark, view).get(Family, key(head.id, -1L)).map(bytes => RocksDBCodec.fromUtf8(bytes).split("\n", 2).head)

  private def verifiedParent(db: OpenIvmRocksDB, head: Head, identity: String)(
      visit: (Array[Byte], Array[Byte]) => Unit
  ): Option[Head] = {
    val (bytes, count, parent) = stamp(db, head, identity)
    val hash                   = MessageDigest.getInstance("SHA-256")
    var index                  = 0L
    while (index < count) {
      val checksum = db
        .get(Family, key(head.id, -2L - index))
        .getOrElse(throw new IllegalStateException("Missing accepted input checksum"))
      hash.update(checksum)
      visit(key(head.id, index), checksum)
      index += 1L
    }
    require(hex(hash.digest(bytes)) == head.digest, "Accepted input digest mismatch")
    parent
  }

  def read(
      spark: SparkSession,
      view: String,
      head: Head,
      identity: String,
      proof: String,
      schema: StructType
  ): DataFrame = {
    val db     = open(spark, view)
    val path   = statePath(spark, view)
    val blocks = scala.collection.mutable.ArrayBuffer.empty[Partition]
    var next   = Option(head)
    db.withSession {
      while (next.nonEmpty) {
        next = verifiedParent(db, next.get, identity) { (blockKey, checksum) =>
          blocks += new Block(
            blocks.size,
            () =>
              OpenIvmStateBarrier.withInputBlock(path) {
                // Read once per refresh, so kept out of the block cache the other stores read through (#530).
                val block = db
                  .getUncached(Family, blockKey)
                  .getOrElse(throw new IllegalStateException("Missing accepted input block"))
                require(
                  MessageDigest.isEqual(MessageDigest.getInstance("SHA-256").digest(block), checksum),
                  "Accepted input block digest mismatch"
                )
                block
              }
          )
        }
      }
    }
    StreamingDatasetAccess.fromInternalRows(spark, new InputRDD(spark, blocks.toArray, proof, schema.length), schema)
  }
}
