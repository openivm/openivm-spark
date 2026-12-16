package org.openivm.spark.streaming

import org.apache.hadoop.fs.Path
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{DataFrame, Row, SQLContext}
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.sources.{BaseRelation, TableScan}
import org.apache.spark.sql.types.StructType
import org.openivm.spark.commands.RetainedProjection
import org.openivm.spark.common.{DeltaSourceChanges, DeltaSourcePolicy, RetainedDeltaRows}
import org.openivm.spark.common.RetainedDeltaRows.Head
import org.openivm.spark.common.rocksdb.OpenIvmStateSync

import java.nio.charset.StandardCharsets

/** Keep copied-row subtraction a bounded batch operation, not a stateful streaming EXCEPT ALL. */
private[streaming] final class StreamingDeltaRewrite(
    override val sqlContext: SQLContext,
    override val schema: StructType,
    plan: DeltaSourceChanges.Plan
) extends BaseRelation
    with TableScan {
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
) extends BaseRelation
    with TableScan {
  val identity: String = s"delta-path:$path|delta:$path#$tableId"
  val subscription: String = StreamingTableDefinition.sha256(
    s"$identity\n${policy.mode}\n${policy.skip}\n${StreamingTableDefinition.schemaSignature(schema)}"
  )
  @volatile private var retained: Option[StreamingDeltaLookup.Retained] = None
  private val fields = schema.fieldNames.toSeq.map(name => col(s"`${name.replace("`", "``")}`"))

  private def snapshotAt(version: Long): DataFrame =
    StreamingRawDelta.snapshotAt(sqlContext.sparkSession, path, tableId, version).select(fields: _*)

  override def buildScan(): RDD[Row] = {
    val log      = DeltaLog.forTable(sqlContext.sparkSession, new Path(path))
    val snapshot = log.update()
    StreamingRawDelta.validate(snapshot, tableId, policy)
    if (!policy.skip) snapshotAt(snapshot.version).rdd
    else
      retained
        .getOrElse(StreamingTableErrors.invalid(s"Missing retained lookup for $path"))
        .rows(log, snapshot.version)
        .rdd
  }
}

private[streaming] object StreamingDeltaLookup {
  import StreamingTableDefinition.sha256

  def bind(
      plan: LogicalPlan,
      target: StreamingTableTarget,
      manifest: StreamingTableManifest,
      approved: StreamingInputScope
  ): Unit = {
    val inputs = StreamingTableDefinition.lookups(plan).filter(_.policy.skip).groupBy(_.subscription)
    if (
      inputs.keySet != manifest.lookupVersions.keySet || inputs.keySet != approved.projections.keySet ||
      !manifest.inputScopeDigest.contains(approved.scope.digest)
    )
      StreamingTableErrors.invalid(s"Static Delta lookup subscriptions changed for ${target.sqlIdentifier}")
    inputs.foreach { case (key, occurrences) =>
      val state =
        new Retained(occurrences.head, target, manifest.lookupVersions(key), approved, approved.projections(key))
      occurrences.foreach(_.retained = Some(state))
    }
  }

  private final case class Cut(query: String, batch: Long, head: Head)

  /** Publish an immutable RocksDB chain before the batch can write its sink. A retry of the
    * same native query/batch must read the same head even when more lookup rows have arrived.
    */
  private final class Retained(
      lookup: StreamingDeltaLookup,
      target: StreamingTableTarget,
      base: Long,
      approved: StreamingInputScope,
      projection: RetainedProjection
  ) {
    private val spark = lookup.sqlContext.sparkSession
    private val generation = sha256(
      s"${target.identity}\n${target.tableId}\n${target.deltaTableId}\n${target.dataPath}"
    )
    private val view         = RetainedDeltaRows.streamOwner(target.identity)
    private val storedSchema = projection.schema(lookup.schema)
    private val shape = sha256(
      StreamingTableDefinition.schemaSignature(storedSchema) + "\n" + projection.filterSql.getOrElse("")
    )
    private val identity = sha256(
      s"$view\n$generation\n${lookup.subscription}\n$base\n${approved.scope.digest}\n$shape"
    )
    private val file = new Path(StreamingTableMetadata.definitionPath(target).getParent, s"lookup-$identity")
    private val fs   = file.getFileSystem(spark.sessionState.newHadoopConf())
    private var current = {
      approved.verifyRetention(spark, target)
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
      val clipped = projection.select(rows)
      if (
        clipped.schema.fields.toSeq.map(f => f.name -> f.dataType) != storedSchema.fields.toSeq
          .map(f => f.name -> f.dataType)
      )
        StreamingTableErrors.invalid("Retained Delta projection differs from its approved schema")
      approved.verifyRetention(spark, target)
      val head = RetainedDeltaRows.append(clipped, view, identity, version, parent)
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
      approved.verifyRetention(spark, target)
      val context = spark.sparkContext
      val query = Option(context.getLocalProperty("sql.streaming.queryId"))
        .getOrElse(StreamingTableErrors.invalid("Missing native lookup query ID"))
      val batch = Option(context.getLocalProperty("streaming.sql.batchId"))
        .map(_.toLong)
        .getOrElse(StreamingTableErrors.invalid("Missing native lookup batch ID"))
      if ((current.query.nonEmpty && query != current.query) || batch < current.batch || end < current.head.version)
        StreamingTableErrors.invalid(s"Cannot rewind a retained Delta lookup for ${lookup.path}")
      if (batch > current.batch) {
        var retired = Option.empty[Head]
        val head =
          if (end == current.head.version) current.head
          else {
            val changes = StreamingRawDelta.changes(
              log,
              lookup.tableId,
              current.head.version,
              end,
              lookup.policy,
              allowReset = true
            )
            val accepted = StreamingRawDelta.inserts(changes.read(spark)).select(lookup.fields: _*)
            changes.overwrites.lastOption match {
              case None => append(accepted, end, Some(current.head))
              case Some(reset) =>
                val baseline = lookup.snapshotAt(reset.version)
                retired = Some(current.head)
                append(baseline.unionByName(accepted), end, None)
            }
          }
        val next = Cut(query, batch, head)
        StreamingTableMetadata.writeReplacingAtomically(spark, file, encode(next))
        current = next
        retired.foreach(old => RetainedDeltaRows.retireChain(spark, view, identity, old))
      }
      val proof   = "openivm_stream_lookup_v1:" + sha256(s"$identity:$query:$batch:${current.head.digest}")
      val clipped = RetainedDeltaRows.read(spark, view, current.head, identity, proof, storedSchema)
      projection.restore(clipped, lookup.schema)
    }
  }
}
