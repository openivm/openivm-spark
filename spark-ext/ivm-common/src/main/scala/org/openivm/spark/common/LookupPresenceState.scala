package org.openivm.spark.common

import java.util.concurrent.ConcurrentHashMap

import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.sql.functions.{col, count}
import org.apache.spark.sql.types.{BinaryType, StringType, StructField, StructType}
import org.openivm.spark.common.rocksdb.{
  OpenIvmRocksDB,
  OpenIvmRocksDBBatchOps,
  OpenIvmRocksDBConf,
  OpenIvmRocksDBRegistry,
  RocksDBCodec
}

import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

/** Versioned counts for a DISTINCT lookup, shared by views of the same physical Delta column.
  * Saving counts and the source version in one batch makes retries safe after the view write fails.
  */
private[spark] object LookupPresenceState {
  private val Cf       = "default"
  private val KeyBytes = "key_bytes"
  private val building = ConcurrentHashMap.newKeySet[(String, String, String)]()

  private final case class Index(db: OpenIvmRocksDB, prefix: Array[Byte], identity: (String, String, String)) {
    val header: Array[Byte]                  = prefix ++ Array(0.toByte)
    def key(bytes: Array[Byte]): Array[Byte] = prefix ++ Array(1.toByte) ++ bytes
    def version: Option[Long]                = db.get(Cf, header).map(RocksDBCodec.decodeLongBE)
  }

  private def open(spark: SparkSession, source: String, key: String): Option[Index] =
    DeltaTableVersion.deltaLogOption(spark, source).map { log =>
      val location = log.dataPath.toString
      val id       = log.update().metadata.id
      val path     = OpenIvmStatePaths.baseTableDbPath(spark, source)
      val db       = OpenIvmRocksDBRegistry.getOrOpen(spark, path, OpenIvmStatePaths.BaseTableColumnFamilies)
      val prefix =
        RocksDBCodec.compositeKey(Seq("lookup_distinct_presence_v1", location, id, key).map(RocksDBCodec.utf8))
      Index(db, prefix, (location, id, key))
    }

  private def boundedRows(spark: SparkSession, index: Index, rows: DataFrame): Option[Vector[Row]] = {
    val budget = OpenIvmRocksDBConf.fromSpark(spark).maxWriteBatchBytes
    val result = Vector.newBuilder[Row]
    val input  = rows.toLocalIterator().asScala
    var bytes  = index.header.length.toLong + java.lang.Long.BYTES
    while (input.hasNext) {
      val row = input.next()
      // Include the encoded RocksDB key, count and the two fields in Spark's row.
      bytes += index.prefix.length + 1L + row.getAs[Array[Byte]](0).length + 3L * java.lang.Long.BYTES
      if (bytes > budget) return None
      result += row
    }
    Some(result.result())
  }

  def bootstrap(
      spark: SparkSession,
      source: String,
      key: String,
      dataPath: String,
      tableId: String,
      version: Long
  )(snapshot: => DataFrame): Boolean =
    open(spark, source, key).filter(_.identity == ((dataPath, tableId, key))).exists { index =>
      if (index.version.isDefined || !building.add(index.identity)) false
      else
        try {
          val keys = snapshot
            .select(col("`" + key.replace("`", "``") + "`").cast(BinaryType).as(KeyBytes))
            .filter(col(KeyBytes).isNotNull)
            .groupBy(col(KeyBytes))
            .agg(count("*"))
          boundedRows(spark, index, keys).exists { seed =>
            index.db.withSession {
              if (index.version.isDefined) false
              else {
                index.db.withBatch { batch =>
                  seed.foreach { row =>
                    OpenIvmRocksDBBatchOps.put(
                      index.db,
                      batch,
                      Cf,
                      index.key(row.getAs[Array[Byte]](0)),
                      RocksDBCodec.encodeLongBE(row.getLong(1))
                    )
                  }
                  OpenIvmRocksDBBatchOps.put(index.db, batch, Cf, index.header, RocksDBCodec.encodeLongBE(version))
                }
                true
              }
            }
          }
        } finally {
          building.remove(index.identity)
        }
    }

  def transitions(
      spark: SparkSession,
      batch: CdfChangeBatch,
      signed: DataFrame,
      lookupColumn: String,
      lookupKey: String
  ): Option[DataFrame] = try {
    open(spark, batch.baseTable, lookupKey).flatMap { index =>
      val start = batch.startVersionExclusive
      val end   = batch.endVersionInclusive
      if (!index.version.exists(v => v == start || v == end)) None
      else {
        val changes =
          boundedRows(spark, index, signed.select(col(lookupColumn).cast(BinaryType), col("net")))
            .getOrElse(return None)
        val keys = changes.map(row => index.key(row.getAs[Array[Byte]](0))).toIndexedSeq
        val picked = index.db.withSession {
          index.version.filter(v => v == start || v == end).map { version =>
            val stored = index.db.multiGet(Cf, keys).map(_.fold(0L)(RocksDBCodec.decodeLongBE))
            val counts = changes.indices.map { i =>
              val change = changes(i).getLong(1)
              val before = if (version == start) stored(i) else Math.subtractExact(stored(i), change)
              val after  = if (version == end) stored(i) else Math.addExact(stored(i), change)
              require(before >= 0L && after >= 0L, "lookup count does not match the CDF range")
              before -> after
            }
            if (version == start)
              index.db.withBatch { write =>
                counts.zip(keys).foreach { case ((_, count), key) =>
                  if (count == 0L) OpenIvmRocksDBBatchOps.delete(index.db, write, Cf, key)
                  else OpenIvmRocksDBBatchOps.put(index.db, write, Cf, key, RocksDBCodec.encodeLongBE(count))
                }
                OpenIvmRocksDBBatchOps.put(index.db, write, Cf, index.header, RocksDBCodec.encodeLongBE(end))
              }
            counts.zip(changes).collect {
              case ((before, after), row) if (before == 0L) != (after == 0L) =>
                Row(row.getAs[Array[Byte]](0))
            }
          }
        }
        picked.map { rows =>
          val schema = StructType(Seq(StructField(KeyBytes, BinaryType, nullable = false)))
          spark.createDataFrame(rows.asJava, schema).select(col(KeyBytes).cast(StringType).as(lookupKey))
        }
      }
    }
  } catch {
    case NonFatal(_) => None
  }
}
