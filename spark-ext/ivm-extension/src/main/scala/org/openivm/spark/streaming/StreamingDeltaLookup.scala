package org.openivm.spark.streaming

import org.apache.hadoop.fs.Path
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{Column, DataFrame, Row, SQLContext}
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.sources.{BaseRelation, PrunedScan, TableScan}
import org.apache.spark.sql.types.StructType
import org.openivm.spark.commands.RetainedProjection
import org.openivm.spark.common.{DeltaSourceChanges, DeltaSourcePolicy, RetainedDeltaRows}
import org.openivm.spark.common.RetainedDeltaRows.Head
import org.openivm.spark.common.rocksdb.OpenIvmStateSync

import java.io.FileNotFoundException
import java.nio.charset.StandardCharsets

/** Keep copied-row subtraction a bounded batch operation, not a stateful streaming EXCEPT ALL. */
private[streaming] final class StreamingDeltaRewrite(
    override val sqlContext: SQLContext,
    override val schema: StructType,
    plan: DeltaSourceChanges.Plan
) extends BaseRelation
    with TableScan {
  override def buildScan(): RDD[Row] =
    StreamingRawDelta.conform(StreamingRawDelta.inserts(plan.read(sqlContext.sparkSession)), schema).rdd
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
    with PrunedScan {
  val identity: String = s"delta-path:$path|delta:$path#$tableId"
  val subscription: String = StreamingTableDefinition.sha256(
    s"$identity\n${policy.mode}\n${policy.skip}\n${StreamingTableDefinition.schemaSignature(schema)}"
  )
  @volatile private var retained: Option[StreamingDeltaLookup.Retained] = None

  private val fields = schema.fieldNames.toSeq.map(column)

  private def column(name: String): Column = col(StreamingTableMetadata.quoteMultipart(Seq(name)))

  private def snapshotAt(version: Long): DataFrame =
    StreamingRawDelta.snapshotAt(sqlContext.sparkSession, path, tableId, version).select(fields: _*)

  override def buildScan(requiredColumns: Array[String]): RDD[Row] = {
    val log      = DeltaLog.forTable(sqlContext.sparkSession, new Path(path))
    val snapshot = log.update()
    StreamingRawDelta.validate(snapshot, tableId, policy)
    val rows = if (!policy.skip) {
      val exact = snapshotAt(snapshot.version)
      // The projection resolves top-level names. Spark decodes nested Rows by position.
      if (exact.schema.fields.toSeq.map(_.dataType) != schema.fields.toSeq.map(_.dataType))
        StreamingTableErrors.invalid("Delta lookup schema changed after analysis; cannot decode its rows safely")
      exact
    } else
      retained
        .getOrElse(StreamingTableErrors.invalid(s"Missing retained lookup for $path"))
        .rows(log, snapshot.version, requiredColumns)

    // Spark encodes the scan before any parent projection. Omitted NOT NULL fields must never be padded.
    rows.select(requiredColumns.toSeq.map(column): _*).rdd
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

  private final case class Cut(query: String, batch: Long, head: Head, consumed: Long)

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
    private val view            = RetainedDeltaRows.streamOwner(target.identity)
    private val storedSchema    = projection.schema(lookup.schema)
    private val approvedColumns = projection.columns.toSet
    private val shape = sha256(
      StreamingTableDefinition.schemaSignature(storedSchema) + "\n" + projection.filterSql.getOrElse("")
    )
    private val identity = sha256(
      s"$view\n$generation\n${lookup.subscription}\n$base\n${approved.scope.digest}\n$shape"
    )
    private val file   = new Path(StreamingTableMetadata.definitionPath(target).getParent, s"lookup-$identity")
    private val fs     = file.getFileSystem(spark.sessionState.newHadoopConf())
    private var reload = false
    private var current = {
      approved.verifyRetention(spark, target)
      OpenIvmStateSync.maybeRestore(spark)
      recover(lookup.initialVersion, allowMissing = true).getOrElse {
        val cut = Cut("", -1L, append(lookup.snapshotAt(base), base, None), base)
        publish(None, cut)
        cut
      }
    }

    private def recover(through: Long, allowMissing: Boolean): Option[Cut] = {
      val durable =
        try Some(decode(StreamingTableMetadata.readText(fs, file)))
        catch {
          case _: FileNotFoundException
              if allowMissing && !fs.exists(file) && !fs.exists(new Path(target.checkpointLocation, "metadata")) =>
            None
          case _: FileNotFoundException =>
            StreamingTableErrors.invalid(
              s"Missing retained lookup for ${lookup.path}; cannot recreate a live checkpoint"
            )
        }
      durable.foreach { cut =>
        if (cut.head.version < base || cut.head.version > cut.consumed || cut.consumed > through)
          StreamingTableErrors.invalid(s"Invalid retained lookup version for ${lookup.path}")
        if (!RetainedDeltaRows.holds(spark, view, cut.head))
          StreamingTableErrors.stateLost(target.sqlIdentifier, lookup.path)
        RetainedDeltaRows.verify(spark, view, cut.head, identity)
      }
      reclaim(durable)
      durable
    }

    private def reclaim(published: Option[Cut]): Unit =
      if (RetainedDeltaRows.reclaimLookup(spark, view, identity, published.map(_.head)))
        OpenIvmStateSync.backupNow(spark)

    private def append(rows: DataFrame, version: Long, parent: Option[Head]): Head = {
      val clipped = projection.select(rows)
      if (
        clipped.schema.fields.toSeq.map(f => f.name -> f.dataType) != storedSchema.fields.toSeq
          .map(f => f.name -> f.dataType)
      )
        StreamingTableErrors.invalid("Retained Delta projection differs from its approved schema")
      approved.verifyRetention(spark, target)
      RetainedDeltaRows.append(clipped, view, identity, version, parent)
    }

    private def publish(previous: Option[Cut], next: Cut, superseded: Option[Head] = None): Unit = {
      val staged = previous.forall(_.head != next.head)
      // A failed close or rename may already have published the new head. Propagate
      // the failure and reload the durable cut before any retry can discard a segment.
      reload = true
      superseded.foreach(head => RetainedDeltaRows.stageLookupReset(spark, view, identity, head))
      if (staged) OpenIvmStateSync.backupNow(spark)
      if (previous.isEmpty) StreamingTableMetadata.writeNewAtomically(fs, file, encode(next))
      else StreamingTableMetadata.writeReplacingAtomically(spark, file, encode(next))
      // Replacement verifies the durable bytes before returning. A restored pre-cut backup
      // goes through the same reachability check in recover, using whichever cut was published.
      if (superseded.nonEmpty) reclaim(Some(next))
      else if (staged) RetainedDeltaRows.committedLookup(spark, view, identity, next.head)
      reload = false
    }

    private def encode(cut: Cut): Array[Byte] = {
      // Preserve the original checkpoint when the retained head is also the consumed version.
      val head = s"$identity\n${cut.query}\n${cut.batch}\n${cut.head.id}\n${cut.head.version}\n${cut.head.digest}"
      val body = if (cut.consumed == cut.head.version) head else s"$head\n${cut.consumed}"
      s"$body\n${sha256(body)}".getBytes(StandardCharsets.UTF_8)
    }

    private def decode(text: String): Cut = text.split("\n", -1) match {
      case Array(`identity`, query, batch, id, version, digest, tail @ _*)
          if (tail.size == 1 || tail.size == 2) && tail.last == sha256(text.take(text.lastIndexOf('\n'))) &&
            digest.matches("[0-9a-f]{64}") =>
        val head     = Head(id, version.toLong, digest)
        val consumed = if (tail.size == 1) head.version else tail.head.toLong
        val cut      = Cut(query, batch.toLong, head, consumed)
        require(cut.batch >= -1L && (cut.query.isEmpty == (cut.batch == -1L)), "Invalid retained lookup batch")
        require(tail.size == 1 || (cut.batch >= 0L && consumed > head.version), "Invalid retained lookup cursor")
        cut
      case _ => StreamingTableErrors.invalid(s"Invalid retained lookup checkpoint for ${lookup.path}")
    }

    def rows(log: DeltaLog, end: Long, requiredColumns: Array[String]): DataFrame = synchronized {
      if (!requiredColumns.forall(approvedColumns))
        StreamingTableErrors.invalid("Requested Delta lookup columns outside the approved retained projection")
      approved.verifyRetention(spark, target)
      if (reload) {
        current = recover(end, allowMissing = false).get
        reload = false
      }
      val context = spark.sparkContext
      val query = Option(context.getLocalProperty("sql.streaming.queryId"))
        .getOrElse(StreamingTableErrors.invalid("Missing native lookup query ID"))
      val batch = Option(context.getLocalProperty("streaming.sql.batchId"))
        .map(_.toLong)
        .getOrElse(StreamingTableErrors.invalid("Missing native lookup batch ID"))
      if ((current.query.nonEmpty && query != current.query) || batch < current.batch || end < current.consumed)
        StreamingTableErrors.invalid(s"Cannot rewind a retained Delta lookup for ${lookup.path}")
      if (batch > current.batch) {
        var superseded = Option.empty[Head]
        val head =
          if (end == current.consumed) current.head
          else {
            val changes = StreamingRawDelta.changes(
              log,
              lookup.tableId,
              current.consumed,
              end,
              lookup.policy,
              allowReset = true
            )
            lazy val accepted = StreamingRawDelta.inserts(changes.read(spark)).select(lookup.fields: _*)
            changes.overwrites.lastOption match {
              case None if changes.accepted.isEmpty =>
                approved.verifyRetention(spark, target)
                current.head
              case None => append(accepted, end, Some(current.head))
              case Some(reset) =>
                val baseline = lookup.snapshotAt(reset.version)
                superseded = Some(current.head)
                append(baseline.unionByName(accepted), end, None)
            }
          }
        val next = Cut(query, batch, head, end)
        publish(Some(current), next, superseded)
        current = next
      }
      val proof = "openivm_stream_lookup_v1:" + sha256(s"$identity:$query:$batch:${current.head.digest}")
      RetainedDeltaRows.read(spark, view, current.head, identity, proof, storedSchema)
    }
  }
}
