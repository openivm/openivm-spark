package org.openivm.spark.common

import java.io.{ByteArrayInputStream, ByteArrayOutputStream, DataInputStream, DataOutputStream}
import java.util.UUID
import java.util.zip.{DeflaterOutputStream, InflaterInputStream}

import org.apache.spark.broadcast.Broadcast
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

  private def open(spark: SparkSession, view: String): OpenIvmRocksDB =
    OpenIvmRocksDBRegistry.getOrOpen(spark, OpenIvmStatePaths.perMvDbPath(spark, view), OpenIvmStatePaths.PerMvColumnFamilies)

  private def key(id: String, index: Long) = RocksDBCodec.utf8(s"accepted_input:v1:$id:$index")

  private def encode(records: Iterator[InternalRow], schema: StructType): Iterator[Array[Byte]] = {
    val project = UnsafeProjection.create(schema)
    records.map(row => project(row).getBytes).grouped(4096).map { rows =>
      val buffer = new ByteArrayOutputStream()
      val output = new DataOutputStream(new DeflaterOutputStream(buffer))
      try {
        output.writeInt(rows.size)
        rows.foreach { bytes =>
          output.writeInt(bytes.length)
          output.write(bytes)
        }
      } finally output.close()
      buffer.toByteArray
    }
  }

  private def decode(block: Array[Byte], width: Int): Iterator[InternalRow] = {
    val stream = new DataInputStream(new InflaterInputStream(new ByteArrayInputStream(block)))
    try {
      val count = stream.readInt()
      require(count > 0 && count <= 4096, "Invalid accepted input block")
      val rows = Vector.fill(count) {
        val bytes = new Array[Byte](stream.readInt())
        stream.readFully(bytes)
        val row = new UnsafeRow(width)
        row.pointTo(bytes, bytes.length)
        row
      }
      require(stream.read() == -1, "Trailing bytes in accepted input block")
      rows.iterator
    } finally stream.close()
  }

  def append(
      rows: DataFrame,
      view: String,
      identity: String,
      version: Long,
      parent: Option[String]
  ): String = {
    val schema = rows.schema
    val blocks = rows.queryExecution.toRdd.mapPartitions(encode(_, schema)).toLocalIterator
    val db = open(rows.sparkSession, view)
    val id = UUID.randomUUID().toString
    db.withBatch { batch =>
      var count = 0L
      blocks.foreach { block =>
        OpenIvmRocksDBBatchOps.put(db, batch, Family, key(id, count), block)
        count += 1L
      }
      val stamp = s"$identity\n$version\n$count\n${parent.getOrElse("")}"
      OpenIvmRocksDBBatchOps.put(db, batch, Family, key(id, -1), RocksDBCodec.utf8(stamp))
    }
    id
  }

  private def stamp(db: OpenIvmRocksDB, id: String, identity: String): (Long, Long, Option[String]) = {
    val bytes = db.get(Family, key(id, -1)).getOrElse(throw new IllegalStateException("Missing accepted input state"))
    val fields = RocksDBCodec.fromUtf8(bytes).split("\n", -1)
    require(fields.length == 4 && fields.head == identity, "Accepted input state does not match the subscription")
    val count = fields(2).toLong
    require(count >= 0, "Invalid accepted input block count")
    (fields(1).toLong, count, Option(fields(3)).filter(_.nonEmpty))
  }

  def verify(spark: SparkSession, view: String, id: String, identity: String, version: Long): Unit =
    require(stamp(open(spark, view), id, identity)._1 == version, "Accepted input version mismatch")

  def read(
      spark: SparkSession,
      view: String,
      id: String,
      identity: String,
      version: Long,
      schema: StructType
  ): DataFrame = {
    val db = open(spark, view)
    val blocks = Vector.newBuilder[Broadcast[Array[Byte]]]
    var next = Option(id)
    var later = version + 1L
    db.withSession {
      while (next.nonEmpty) {
        val current = next.get
        val (at, count, parent) = stamp(db, current, identity)
        require(at >= 0 && at < later && (current != id || at == version), "Invalid accepted input version chain")
        later = at
        var index = 0L
        while (index < count) {
          val block = db.get(Family, key(current, index)).getOrElse(
            throw new IllegalStateException("Missing accepted input block")
          )
          // Workers never open a driver-local RocksDB. Broadcast blocks can spill to disk.
          blocks += spark.sparkContext.broadcast(block)
          index += 1L
        }
        next = parent
      }
    }
    val data = blocks.result()
    val width = schema.length
    val slices = math.max(1, math.min(data.size, spark.sparkContext.defaultParallelism))
    val rows = spark.sparkContext.parallelize(data, slices).flatMap(block => decode(block.value, width))
    StreamingDatasetAccess.fromInternalRows(spark, rows, schema)
  }
}
