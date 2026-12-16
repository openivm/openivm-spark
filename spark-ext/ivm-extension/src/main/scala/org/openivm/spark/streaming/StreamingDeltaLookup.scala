package org.openivm.spark.streaming

import org.apache.hadoop.fs.Path
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{DataFrame, Row, SQLContext}
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.sources.{BaseRelation, TableScan}
import org.apache.spark.sql.types.StructType
import org.openivm.spark.common.{DeltaSourceChanges, DeltaSourcePolicy, RetainedDeltaRows}
import org.openivm.spark.common.RetainedDeltaRows.Head
import org.openivm.spark.common.rocksdb.OpenIvmStateSync

import java.nio.charset.StandardCharsets

/** Keep copied-row subtraction a bounded batch operation, not a stateful streaming EXCEPT ALL. */
private[streaming] final class StreamingDeltaRewrite(
    override val sqlContext: SQLContext,
    override val schema: StructType,
    plan: DeltaSourceChanges.Plan
) extends BaseRelation with TableScan {
  override def buildScan(): RDD[Row] =
    StreamingRawDelta.inserts(plan.read(sqlContext.sparkSession)).rdd
}

/** An exact lookup reads the latest snapshot. A skipping lookup is an independent, retained bag. */
private[streaming] final class StreamingDeltaLookup(
    override val sqlContext: SQLContext,
    override val schema: StructType,
    val path: String,
    val tableId: String,
    val policy: DeltaSourcePolicy,
    val initialVersion: Long
) extends BaseRelation with TableScan {
  val identity: String = s"delta-path:$path|delta:$path#$tableId"
  val subscription: String = StreamingTableDefinition.sha256(
    s"$identity\n${policy.mode}\n${policy.skip}\n${StreamingTableDefinition.schemaSignature(schema)}"
  )
  @volatile private var retained: Option[StreamingDeltaLookup.Retained] = None
  private val fields = schema.fieldNames.toSeq.map(name => col(s"`${name.replace("`", "``")}`"))

  private def snapshotAt(version: Long): DataFrame =
    sqlContext.sparkSession.read.format("delta").option("versionAsOf", version).load(path).select(fields: _*)

  override def buildScan(): RDD[Row] = {
    val log      = DeltaLog.forTable(sqlContext.sparkSession, new Path(path))
    val snapshot = log.update()
    StreamingRawDelta.validate(snapshot, tableId, policy)
    if (!policy.skip) snapshotAt(snapshot.version).rdd
    else retained.getOrElse(StreamingTableErrors.invalid(s"Missing retained lookup for $path")).rows(log, snapshot.version).rdd
  }
}

private[streaming] object StreamingDeltaLookup {
  import StreamingTableDefinition.sha256

  def bind(plan: LogicalPlan, target: StreamingTableTarget, manifest: StreamingTableManifest): Unit = {
    val inputs = StreamingTableDefinition.lookups(plan).filter(_.policy.skip).groupBy(_.subscription)
    if (inputs.keySet != manifest.lookupVersions.keySet)
      StreamingTableErrors.invalid(s"Static Delta lookup subscriptions changed for ${target.sqlIdentifier}")
    inputs.foreach { case (key, occurrences) =>
      val state = new Retained(occurrences.head, target, manifest.lookupVersions(key))
      occurrences.foreach(_.retained = Some(state))
    }
  }

  private final case class Cut(query: String, batch: Long, head: Head)

  /** Publish an immutable RocksDB chain before the batch can write its sink. A retry of the
    * same native query/batch must read the same head even when more lookup rows have arrived.
    */
  private final class Retained(lookup: StreamingDeltaLookup, target: StreamingTableTarget, base: Long) {
    private val spark = lookup.sqlContext.sparkSession
    private val generation = sha256(s"${target.identity}\n${target.tableId}\n${target.deltaTableId}\n${target.dataPath}")
    private val view = s"_openivm_stream_lookup_$generation"
    private val identity = sha256(s"$view\n${lookup.subscription}\n$base")
    private val file = new Path(StreamingTableMetadata.definitionPath(target).getParent, s"lookup-$identity")
    private val fs = file.getFileSystem(spark.sessionState.newHadoopConf())
    private var current = {
      OpenIvmStateSync.maybeRestore(spark)
      if (fs.exists(file)) {
        val cut = decode(StreamingTableMetadata.readText(fs, file))
        if (cut.head.version < base || cut.head.version > lookup.initialVersion)
          StreamingTableErrors.invalid(s"Invalid retained lookup version for ${lookup.path}")
        RetainedDeltaRows.verify(spark, view, cut.head, identity)
        cut
      } else {
        if (fs.exists(new Path(target.checkpointLocation, "metadata")))
          StreamingTableErrors.invalid(s"Missing retained lookup for ${lookup.path}; cannot recreate a live checkpoint")
        val cut = Cut("", -1L, append(lookup.snapshotAt(base), base, None))
        StreamingTableMetadata.writeNewAtomically(fs, file, encode(cut))
        cut
      }
    }

    private def append(rows: DataFrame, version: Long, parent: Option[Head]): Head = {
      val head = RetainedDeltaRows.append(rows, view, identity, version, parent)
      OpenIvmStateSync.backupNow(spark)
      head
    }

    private def encode(cut: Cut): Array[Byte] = {
      val body = s"$identity\n${cut.query}\n${cut.batch}\n${cut.head.id}\n${cut.head.version}\n${cut.head.digest}"
      s"$body\n${sha256(body)}".getBytes(StandardCharsets.UTF_8)
    }

    private def decode(text: String): Cut = text.split("\n", -1) match {
      case Array(`identity`, query, batch, id, version, digest, hash)
          if hash == sha256(text.take(text.lastIndexOf('\n'))) && digest.matches("[0-9a-f]{64}") =>
        val cut = Cut(query, batch.toLong, Head(id, version.toLong, digest))
        require(cut.batch >= -1L && (cut.query.isEmpty == (cut.batch == -1L)), "Invalid retained lookup batch")
        cut
      case _ => StreamingTableErrors.invalid(s"Invalid retained lookup checkpoint for ${lookup.path}")
    }

    def rows(log: DeltaLog, end: Long): DataFrame = synchronized {
      val context = spark.sparkContext
      val query = Option(context.getLocalProperty("sql.streaming.queryId"))
        .getOrElse(StreamingTableErrors.invalid("Missing native lookup query ID"))
      val batch = Option(context.getLocalProperty("streaming.sql.batchId")).map(_.toLong)
        .getOrElse(StreamingTableErrors.invalid("Missing native lookup batch ID"))
      if ((current.query.nonEmpty && query != current.query) || batch < current.batch || end < current.head.version)
        StreamingTableErrors.invalid(s"Cannot rewind a retained Delta lookup for ${lookup.path}")
      if (batch > current.batch) {
        val head = if (end == current.head.version) current.head else {
          val changes = StreamingRawDelta.changes(log, lookup.tableId, current.head.version, end, lookup.policy)
          val accepted = StreamingRawDelta.inserts(changes.read(spark)).select(lookup.fields: _*)
          append(accepted, end, Some(current.head))
        }
        val next = Cut(query, batch, head)
        StreamingTableMetadata.writeReplacingAtomically(spark, file, encode(next))
        current = next
      }
      val proof = "openivm_stream_lookup_v1:" + sha256(s"$identity:$query:$batch:${current.head.digest}")
      RetainedDeltaRows.read(spark, view, current.head, identity, proof, lookup.schema)
    }
  }
}
