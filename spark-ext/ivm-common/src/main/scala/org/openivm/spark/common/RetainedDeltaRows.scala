package org.openivm.spark.common

import java.io.{ByteArrayInputStream, ByteArrayOutputStream, DataInputStream, DataOutputStream}
import java.security.MessageDigest
import java.util.UUID
import java.util.zip.{DeflaterOutputStream, InflaterInputStream}

import org.apache.spark.{Partition, TaskContext}
import org.apache.spark.broadcast.Broadcast
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{UnsafeProjection, UnsafeRow}
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.apache.spark.sql.types.StructType
import org.openivm.spark.common.rocksdb.{OpenIvmRocksDB, OpenIvmRocksDBBatchOps, OpenIvmRocksDBRegistry, RocksDBCodec}
import org.rocksdb.RocksDB

/** Immutable segments of an append subscription's projected input. Only the head published
  * with the MV cursor is visible. A failed write cannot change an older cut or its replay.
  */
private[spark] object RetainedDeltaRows {
  private val Family = RocksDBCodec.fromUtf8(RocksDB.DEFAULT_COLUMN_FAMILY)
  private val Pending = RocksDBCodec.utf8("accepted_input:pending")

  final case class Head(id: String, version: Long, digest: String)

  final class InputRDD private[RetainedDeltaRows] (rows: RDD[InternalRow], val proof: String)
      extends RDD[InternalRow](rows) {
    setName(proof)
    override protected def getPartitions: Array[Partition] = firstParent[InternalRow].partitions
    override def compute(partition: Partition, context: TaskContext): Iterator[InternalRow] =
      firstParent[InternalRow].iterator(partition, context)
  }

  private def open(spark: SparkSession, view: String): OpenIvmRocksDB =
    OpenIvmRocksDBRegistry.getOrOpen(spark, OpenIvmStatePaths.perMvDbPath(spark, view), OpenIvmStatePaths.PerMvColumnFamilies)

  private def key(id: String, index: Long) = RocksDBCodec.utf8(s"accepted_input:v1:$id:$index")

  def prepare(spark: SparkSession, view: String, intent: String): Unit = {
    val db = open(spark, view)
    db.withBatch(batch => OpenIvmRocksDBBatchOps.put(db, batch, Family, Pending, RocksDBCodec.utf8(intent)))
    ()
  }

  def pending(spark: SparkSession, view: String): Option[String] =
    open(spark, view).get(Family, Pending).map(RocksDBCodec.fromUtf8)

  private[common] def committed(db: OpenIvmRocksDB, batch: org.rocksdb.WriteBatch): Unit =
    OpenIvmRocksDBBatchOps.delete(db, batch, Family, Pending)

  private def encode(records: Iterator[InternalRow], schema: StructType): Iterator[Array[Byte]] = {
    val project = UnsafeProjection.create(schema)
    new Iterator[Array[Byte]] {
      override def hasNext: Boolean = records.hasNext
      override def next(): Array[Byte] = {
      val buffer = new ByteArrayOutputStream()
      val output = new DataOutputStream(new DeflaterOutputStream(buffer))
      try {
        while (records.hasNext && output.size() < 4 * 1024 * 1024) {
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

  private def decode(block: Array[Byte], width: Int): Iterator[InternalRow] = {
    val stream = new DataInputStream(new InflaterInputStream(new ByteArrayInputStream(block)))
    try {
      val rows = Vector.newBuilder[InternalRow]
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

  def append(
      rows: DataFrame,
      view: String,
      identity: String,
      version: Long,
      parent: Option[Head]
  ): Head = {
    val schema = rows.schema
    val blocks = rows.queryExecution.toRdd.mapPartitions(encode(_, schema)).toLocalIterator
    val db = open(rows.sparkSession, view)
    val id = UUID.randomUUID().toString
    val hash = MessageDigest.getInstance("SHA-256")
    var stampBytes = Array.emptyByteArray
    db.withBatch { batch =>
      var count = 0L
      blocks.foreach { block =>
        hash.update(block)
        OpenIvmRocksDBBatchOps.put(db, batch, Family, key(id, count), block)
        count += 1L
      }
      val link = parent.fold("")(p => s"${p.id}\n${p.version}\n${p.digest}")
      stampBytes = RocksDBCodec.utf8(s"$identity\n$version\n$count\n$link")
      OpenIvmRocksDBBatchOps.put(db, batch, Family, key(id, -1), stampBytes)
    }
    Head(id, version, hex(hash.digest(stampBytes)))
  }

  private def hex(bytes: Array[Byte]): String = bytes.map(b => f"${b & 255}%02x").mkString

  private def stamp(db: OpenIvmRocksDB, head: Head, identity: String): (Array[Byte], Long, Option[Head]) = {
    val bytes = db.get(Family, key(head.id, -1)).getOrElse(throw new IllegalStateException("Missing accepted input state"))
    val fields = RocksDBCodec.fromUtf8(bytes).split("\n", -1)
    require((fields.length == 4 || fields.length == 6) && fields.head == identity && fields(1).toLong == head.version,
      "Accepted input state does not match the subscription")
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

  def read(
      spark: SparkSession,
      view: String,
      head: Head,
      identity: String,
      proof: String,
      schema: StructType
  ): DataFrame = {
    val db = open(spark, view)
    val blocks = Vector.newBuilder[Broadcast[Array[Byte]]]
    var next = Option(head)
    db.withSession {
      while (next.nonEmpty) {
        val current = next.get
        val (bytes, count, parent) = stamp(db, current, identity)
        val hash = MessageDigest.getInstance("SHA-256")
        var index = 0L
        while (index < count) {
          val block = db.get(Family, key(current.id, index)).getOrElse(
            throw new IllegalStateException("Missing accepted input block")
          )
          hash.update(block)
          // Workers never open a driver-local RocksDB. Broadcast blocks can spill to disk.
          blocks += spark.sparkContext.broadcast(block)
          index += 1L
        }
        require(hex(hash.digest(bytes)) == current.digest, "Accepted input digest mismatch")
        next = parent
      }
    }
    val data = blocks.result()
    val width = schema.length
    val slices = math.max(1, math.min(data.size, spark.sparkContext.defaultParallelism))
    val rows = spark.sparkContext.parallelize(data, slices).flatMap(block => decode(block.value, width))
    StreamingDatasetAccess.fromInternalRows(spark, new InputRDD(rows, proof), schema)
  }
}
