package org.openivm.spark.common

import java.io.{BufferedInputStream, BufferedOutputStream, DataInputStream, DataOutputStream}
import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path, Paths}

import org.apache.spark.sql.SparkSession
import org.openivm.spark.common.rocksdb.{OpenIvmRocksDBBatchOps, OpenIvmRocksDBRegistry}

import scala.collection.mutable
import scala.util.Using

/** Group-presence state for a sum of row counts, a count of groups, and sums of binary predicates.
  * The cursor describes an immutable source snapshot, so publishing it before an MV write is
  * safe: a retry can reuse the same snapshot, and an older one must take the ordinary path.
  */
private[spark] object TwoLevelCountState {
  final case class Cursor(identity: String, version: Long)
  final case class Delta(grain: Array[Byte], group: String, hasNullKey: Boolean, rows: Long, flagged: Long)
  final case class Totals(rows: Long, groups: Long, flagged: Long, nullRows: Long) {
    def +(that: Totals): Totals = Totals(
      Math.addExact(rows, that.rows),
      Math.addExact(groups, that.groups),
      Math.addExact(flagged, that.flagged),
      Math.addExact(nullRows, that.nullRows)
    )
    def bytes: Array[Byte] =
      ByteBuffer.allocate(32).putLong(rows).putLong(groups).putLong(flagged).putLong(nullRows).array()
    def validate(): Unit = require(
      rows >= 0L && groups >= 0L && groups <= rows && flagged >= 0L && flagged <= rows &&
        nullRows >= 0L && nullRows <= rows,
      "inconsistent grouped counts"
    )
  }
  private object Totals {
    def decode(bytes: Array[Byte]): Totals = {
      val buffer = ByteBuffer.wrap(bytes)
      require(bytes.length == 32, "invalid grouped counts")
      Totals(buffer.getLong(), buffer.getLong(), buffer.getLong(), buffer.getLong())
    }
  }
  private val Zero         = Totals(0L, 0L, 0L, 0L)
  private val ColumnFamily = "default"
  private val Header       = "two_level_count:v1:header".getBytes(UTF_8)
  private val Grain        = "two_level_count:v1:grain:".getBytes(UTF_8)
  private val GrainEnd     = "two_level_count:v1:grain;".getBytes(UTF_8)
  private val Group        = "two_level_count:v1:group:".getBytes(UTF_8)
  private val GroupEnd     = "two_level_count:v1:group;".getBytes(UTF_8)

  private final class CapacityExceeded(medium: String)
      extends IllegalStateException(s"Publication count state exceeded its $medium budget")

  private final class Budget(medium: String, bytes: Long) {
    private var remaining = bytes
    def charge(size: Long): Unit = {
      if (size > remaining) throw new CapacityExceeded(medium)
      remaining -= size
    }
  }

  /** Drain Spark's lazy result before taking the RocksDB shard session. Stage one result partition
    * at a time on the same local volume as the shard. A failed collection leaves the last cursor untouched.
    */
  private def withStagedChanges[A](directory: Path, changes: Iterator[Delta])(apply: Iterator[Delta] => A): A = {
    val parent = Files.createDirectories(directory)
    // Leave room for the RocksDB write and for the ordinary refresh if staging is refused.
    val disk  = new Budget("staging disk", Files.getFileStore(parent).getUsableSpace / 2)
    val stage = Files.createTempFile(parent, "openivm-count-deltas-", ".bin")
    try {
      val count = Using.resource(new DataOutputStream(new BufferedOutputStream(Files.newOutputStream(stage)))) {
        output =>
          def bytes(value: Array[Byte]): Unit = {
            output.writeInt(value.length)
            output.write(value)
          }
          changes.foldLeft(0L) { (count, change) =>
            val group = change.group.getBytes(UTF_8)
            disk.charge(change.grain.length.toLong + group.length + 2 * Integer.BYTES + 1 + 2 * java.lang.Long.BYTES)
            bytes(change.grain)
            bytes(group)
            output.writeBoolean(change.hasNullKey)
            output.writeLong(change.rows)
            output.writeLong(change.flagged)
            count + 1L
          }
      }
      Using.resource(new DataInputStream(new BufferedInputStream(Files.newInputStream(stage)))) { input =>
        def bytes(): Array[Byte] = {
          val value = new Array[Byte](input.readInt())
          input.readFully(value)
          value
        }
        apply(Iterator.iterate(0L)(_ + 1L).takeWhile(_ < count).map { _ =>
          Delta(bytes(), new String(bytes(), UTF_8), input.readBoolean(), input.readLong(), input.readLong())
        })
      }
    } finally Files.deleteIfExists(stage)
  }

  final class Store(spark: SparkSession, view: String) {
    private lazy val dbPath = OpenIvmStatePaths.perMvDbPath(spark, view)
    private lazy val groupBudgetBytes = {
      val maxResultBytes = spark.sparkContext.getConf.getSizeAsBytes("spark.driver.maxResultSize", "1g")
      val heapBudget     = Runtime.getRuntime.maxMemory() / 8
      if (maxResultBytes > 0) math.min(maxResultBytes, heapBudget) else heapBudget
    }
    private lazy val db = OpenIvmRocksDBRegistry.getOrOpen(
      spark,
      dbPath,
      OpenIvmStatePaths.PerMvColumnFamilies
    )
    def cursor: Option[Cursor] = db.get(ColumnFamily, Header).map { value =>
      val buffer   = ByteBuffer.wrap(value)
      val version  = buffer.getLong()
      val identity = new String(value, java.lang.Long.BYTES, buffer.remaining(), UTF_8)
      Cursor(identity, version)
    }

    def applyChanges(identity: String, version: Long, previous: Option[Cursor], bootstrap: Boolean)(
        deltas: => Iterator[Delta]
    ): Vector[(String, Totals)] = {
      val current = Cursor(identity, version)
      require(previous.forall(p => p.identity != identity || p.version <= version), "older source snapshot")
      if (previous.contains(current)) applyStagedChanges(current, previous, bootstrap)(Iterator.empty)
      else {
        require(bootstrap || previous.exists(p => p.identity == identity && p.version < version))
        withStagedChanges(Paths.get(dbPath).getParent, deltas)(applyStagedChanges(current, previous, bootstrap))
      }
    }

    private def applyStagedChanges(current: Cursor, previous: Option[Cursor], bootstrap: Boolean)(
        deltas: Iterator[Delta]
    ): Vector[(String, Totals)] = db.withSession {
      require(cursor == previous, "grouped state changed while preparing source changes")
      if (!previous.contains(current)) {
        db.withBatch { batch =>
          import OpenIvmRocksDBBatchOps.{delete, deleteRange, put}
          if (bootstrap) {
            deleteRange(db, batch, ColumnFamily, Grain, GrainEnd)
            deleteRange(db, batch, ColumnFamily, Group, GroupEnd)
          }
          val changes = mutable.Map.empty[String, Totals]
          val groups  = new Budget("driver group", groupBudgetBytes)
          deltas.foreach { delta =>
            val key    = Grain ++ delta.grain
            val before = if (bootstrap) Zero else db.get(ColumnFamily, key).fold(Zero)(Totals.decode)
            val after  = before + Totals(delta.rows, 0L, delta.flagged, 0L)
            after.validate()
            if (after.rows == 0L) delete(db, batch, ColumnFamily, key)
            else put(db, batch, ColumnFamily, key, after.bytes)
            val groupDelta   = java.lang.Boolean.compare(after.rows > 0L, before.rows > 0L).toLong
            val contribution = Totals(delta.rows, groupDelta, delta.flagged, if (delta.hasNullKey) delta.rows else 0L)
            val accumulated = changes.getOrElse(
              delta.group, {
                groups.charge(128L + 2L * delta.group.length)
                Zero
              }
            )
            changes.update(delta.group, accumulated + contribution)
          }
          changes.foreach { case (group, delta) =>
            val key    = Group ++ group.getBytes(UTF_8)
            val before = if (bootstrap) Zero else db.get(ColumnFamily, key).fold(Zero)(Totals.decode)
            val after  = before + delta
            after.validate()
            if (after.rows == 0L) delete(db, batch, ColumnFamily, key)
            else put(db, batch, ColumnFamily, key, after.bytes)
          }
          val signature = current.identity.getBytes(UTF_8)
          val encoded =
            ByteBuffer.allocate(java.lang.Long.BYTES + signature.length).putLong(current.version).put(signature)
          put(db, batch, ColumnFamily, Header, encoded.array())
        }
      }
      val totals = Vector.newBuilder[(String, Totals)]
      val groups = new Budget("driver group", groupBudgetBytes)
      db.foreachPrefix(ColumnFamily, Group) { (key, value) =>
        groups.charge(128L + 2L * key.length)
        totals += new String(key, Group.length, key.length - Group.length, UTF_8) -> Totals.decode(value)
      }
      totals.result()
    }
  }
}
