package org.openivm.spark.streaming

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.delta.{DeltaConfigs, DeltaLog, Snapshot}
import org.apache.spark.sql.delta.actions.{Action, AddFile, CommitInfo, RemoveFile, SetTransaction}
import org.apache.spark.sql.delta.sources.DeltaSink
import org.openivm.spark.common.DeltaSourceChanges

import java.nio.charset.StandardCharsets
import scala.io.Source
import scala.util.Try

/** Evidence, in a streaming target's Delta log and in its checkpoint, about the commits one query wrote. */
private[streaming] object StreamingSinkProof {
  private val TagPrefix     = "openivm.stream.v1"
  private val UserField     = ";user="
  private val UserConf      = "spark.databricks.delta.commitInfo.userMetadata"
  private val ReceiptPrefix = "openivm.sink.v1"
  private val FileField     = "file="
  private val AdoptedField  = "adopted=true"
  val ReceiptDirectory      = "openivm-sink"

  /** Delta commit userMetadata binding a sink epoch to the checkpoint's end offsets for that batch.
    * Any userMetadata the writer set follows verbatim after the final `;user=` field.
    */
  final case class Tag(
      query: String,
      batch: Long,
      range: String,
      ownership: Option[Ownership] = None,
      user: Option[String] = None
  ) {
    def encode: String =
      s"$TagPrefix;query=$query;batch=$batch;range=$range" + ownership.fold("") {
        case Proven(version, epoch) => s";cut=$version:$epoch"
        case Unowned                => ";cut=unowned"
        case Truncated              => ";cut=truncated"
      } + user.fold("")(UserField + _)
  }

  /** Stored in the checkpoint after the sink commits an epoch. It names that exact commit by its Delta version,
    * writer time and added data files (`size<TAB>path`), so the proof survives Delta log cleanup while the target
    * still holds those files.
    *
    * An adopted receipt instead records an epoch whose commit predates range proofs, adopted under
    * [[org.openivm.spark.common.FeatureGate.StreamingAdoptLegacyCheckpointsKey]]: `version` is the target version
    * whose continuity from that commit adoption checked, and `files` is empty.
    */
  final case class Receipt(
      query: String,
      epoch: Long,
      version: Long,
      updated: Long,
      range: String,
      files: Seq[String],
      adopted: Boolean = false
  ) {
    def encode: String =
      (Seq(
        ReceiptPrefix,
        s"query=$query",
        s"epoch=$epoch",
        s"version=$version",
        s"updated=$updated",
        s"range=$range"
      ) ++ (if (adopted) Seq(AdoptedField) else Nil) ++ files.sorted.map(FileField + _)).mkString("", "\n", "\n")
  }

  object Receipt {
    def decode(text: String): Option[Receipt] = {
      val lines = text.split('\n').toSeq
      if (!lines.headOption.contains(ReceiptPrefix)) None
      else {
        val (entries, rest) = lines.tail.partition(_.startsWith(FileField))
        val files           = entries.map(_.drop(FileField.length))
        val fields          = pairs(rest)
        val adopted         = fields.get("adopted")
        for {
          query   <- fields.get("query")
          epoch   <- fields.get("epoch").flatMap(value => Try(value.toLong).toOption)
          version <- fields.get("version").flatMap(value => Try(value.toLong).toOption)
          updated <- fields.get("updated").flatMap(value => Try(value.toLong).toOption)
          range   <- fields.get("range")
          if files.forall(file => fileEntry(file).nonEmpty)
          if adopted.forall(value => value == "true" && files.isEmpty)
        } yield Receipt(query, epoch, version, updated, range, files, adopted.nonEmpty)
      }
    }
  }

  /** Whether every data change in target versions [0, version] carries this query's increasing epochs. Recorded
    * while that history is retained, so a reset after Delta log cleanup only needs the commits after the cut.
    */
  sealed trait Ownership
  final case class Proven(version: Long, epoch: Long) extends Ownership
  case object Unowned                                 extends Ownership
  case object Truncated                               extends Ownership

  /** `marked` when the commit carries any OpenIVM range tag, even one for another query or batch. */
  final case class Owned(
      version: Long,
      epoch: Long,
      lastUpdated: Option[Long],
      tag: Option[Tag],
      files: Set[String],
      marked: Boolean = false
  )

  private def file(add: AddFile): String = s"${add.size}\t${add.path}"

  private def fileEntry(entry: String): Option[(String, Long)] =
    entry.split("\t", 2) match {
      case Array(size, path) if path.nonEmpty => Try(size.toLong).toOption.map(path -> _)
      case _                                  => None
    }

  private def pairs(parts: Seq[String]): Map[String, String] =
    parts.flatMap { part =>
      val split = part.indexOf('=')
      if (split > 0) Some(part.take(split) -> part.drop(split + 1)) else None
    }.toMap

  def decode(text: String): Option[Tag] = {
    val marker = text.indexOf(UserField)
    val (fields, user) =
      if (marker < 0) (text, None) else (text.take(marker), Some(text.drop(marker + UserField.length)))
    val parts = fields.split(';').toSeq
    if (!parts.headOption.contains(TagPrefix)) None
    else {
      val values = pairs(parts.tail)
      val cut = values.get("cut").map[Option[Ownership]] {
        case "unowned"   => Some(Unowned)
        case "truncated" => Some(Truncated)
        case value =>
          value.split(':') match {
            case Array(version, epoch) =>
              Try(Proven(version.toLong, epoch.toLong)).toOption
            case _ => None
          }
      }
      for {
        query <- values.get("query")
        batch <- values.get("batch").flatMap(value => Try(value.toLong).toOption)
        range <- values.get("range")
        if !cut.contains(None)
      } yield Tag(query, batch, range, cut.flatten, user)
    }
  }

  def range(query: String, batch: Long, ends: Seq[Option[String]]): String =
    StreamingTableDefinition.sha256(
      (Seq(TagPrefix, query, batch.toString) ++ ends.map(_.fold("-")(end => s"${end.length}:$end"))).mkString("\n")
    )

  /** Spark persists a batch's end offsets before it invokes the sink. Delta prefers the userMetadata
    * option over the session conf; the tag carries whichever non-empty value Delta would have written.
    */
  def batchTag(spark: SparkSession, options: Map[String, String], query: String, batch: Long): Option[Tag] = {
    def option(key: String) = options.collectFirst { case (name, value) if name.equalsIgnoreCase(key) => value }
    val user                = option("userMetadata").orElse(spark.conf.getOption(UserConf)).filter(_.nonEmpty)
    if (query == null) None
    else
      option("checkpointLocation").flatMap { checkpoint =>
        new StreamingReplayCheckpointLog.Offsets(spark, new Path(checkpoint, "offsets").toString)
          .get(batch)
          .map(end => Tag(query, batch, range(query, batch, end.offsets.map(_.map(_.json))), user = user))
      }
  }

  def readReceipt(spark: SparkSession, checkpoint: Path, epoch: Long): Option[String] = {
    val file    = new Path(new Path(checkpoint, ReceiptDirectory), epoch.toString)
    val manager = StreamingCheckpointFileManager.create(file.getParent, spark.sessionState.newHadoopConf())
    if (!manager.exists(file)) None
    else {
      val input = manager.open(file)
      try Some(Source.fromInputStream(input, StandardCharsets.UTF_8.name).mkString)
      finally input.close()
    }
  }

  /** Atomically replaces the epoch's receipt and drops receipts no resume can need. A resumable
    * checkpoint is at most two batches ahead of the Delta epoch it reconciles.
    */
  def writeReceipt(spark: SparkSession, checkpoint: Path, receipt: Receipt): Unit = {
    val directory = new Path(checkpoint, ReceiptDirectory)
    val manager   = StreamingCheckpointFileManager.create(directory, spark.sessionState.newHadoopConf())
    if (!manager.exists(directory)) manager.mkdirs(directory)
    val output = manager.createAtomic(new Path(directory, receipt.epoch.toString), overwriteIfPossible = true)
    try {
      output.write(receipt.encode.getBytes(StandardCharsets.UTF_8))
      output.close()
    } catch {
      case error: Throwable =>
        output.cancel()
        throw error
    }
    manager
      .list(directory)
      .map(_.getPath)
      .filter(path => path.getName.nonEmpty && path.getName.forall(_.isDigit))
      .filter(path => Try(path.getName.toLong).toOption.exists(_ < receipt.epoch - 2L))
      .foreach(path => manager.delete(path))
  }

  /** After the sink commits, or skips an epoch it already committed, record the receipt only when
    * the target's newest commit for this query is that epoch's commit tagged with this batch's range.
    */
  def recordReceipt(spark: SparkSession, options: Map[String, String], target: Path, tag: Option[Tag]): Unit =
    for {
      tag        <- tag
      checkpoint <- options.collectFirst { case (name, value) if name.equalsIgnoreCase("checkpointLocation") => value }
    } {
      val log = DeltaLog.forTable(spark, target)
      latestOwned(log, tag.query, log.update().version)
        .filter(owned => owned.epoch == tag.batch && owned.tag.exists(_.range == tag.range))
        .foreach(owned =>
          owned.lastUpdated.foreach(updated =>
            writeReceipt(
              spark,
              new Path(checkpoint),
              Receipt(tag.query, tag.batch, owned.version, updated, tag.range, owned.files.toSeq)
            )
          )
        )
    }

  /** Whether a receipt names the given retained writer commit. */
  def recorded(receipt: Receipt, owned: Owned): Boolean =
    receipt.version == owned.version && owned.lastUpdated.contains(receipt.updated) &&
      receipt.files.toSet == owned.files

  /** Whether Delta still retains a commit file for `version`. */
  def retained(log: DeltaLog, version: Long): Boolean =
    log.getChanges(version, failOnDataLoss = false).take(1).exists(_._1 == version)

  /** The receipt's data files that the snapshot no longer holds with their recorded size. */
  def missingFiles(snapshot: Snapshot, receipt: Receipt): Seq[String] = {
    val expected = receipt.files.flatMap(fileEntry).toMap
    val present = DeltaSourceChanges
      .filesAtPaths(snapshot.allFiles, expected.keys.toSeq)
      .select("path", "size")
      .collect()
      .map(row => row.getString(0) -> row.getLong(1))
      .toMap
    expected.collect { case (path, size) if !present.get(path).contains(size) => path }.toSeq.sorted
  }

  private def owned(version: Long, actions: Seq[Action], query: String): Option[Owned] =
    actions.collectFirst { case txn: SetTransaction if txn.appId == query => txn }.map { txn =>
      val metadata = actions.collectFirst { case info: CommitInfo => info.userMetadata }.flatten
      val tag = metadata
        .flatMap(decode)
        .filter(value => value.query == query && value.batch == txn.version)
      Owned(
        version,
        txn.version,
        txn.lastUpdated,
        tag,
        actions.collect { case add: AddFile => file(add) }.toSet,
        metadata.exists(_.startsWith(TagPrefix))
      )
    }

  /** Newest retained commit carrying the query's SetTransaction, read backwards in growing windows. */
  def latestOwned(log: DeltaLog, query: String, end: Long): Option[Owned] = {
    var upper = end
    var width = 4L
    while (upper >= 0L) {
      val lower = math.max(0L, upper - width + 1L)
      var first = Option.empty[Long]
      var found = Option.empty[Owned]
      log.getChanges(lower, failOnDataLoss = false).takeWhile(_._1 <= upper).foreach { case (version, actions) =>
        if (first.isEmpty) first = Some(version)
        owned(version, actions, query).foreach(value => found = Some(value))
      }
      if (found.nonEmpty || lower == 0L || first.forall(_ > lower)) return found
      upper = lower - 1L
      width *= 8L
    }
    None
  }

  /** Delta drops a SetTransaction whose lastUpdated precedes delta.setTransactionRetentionDuration. */
  def expired(log: DeltaLog, snapshot: Snapshot, owned: Owned): Boolean =
    (for {
      updated <- owned.lastUpdated
      window  <- DeltaConfigs.TRANSACTION_ID_RETENTION_DURATION.fromMetaData(snapshot.metadata)
    } yield updated <= log.clock.getTimeMillis() - DeltaConfigs.getMilliSeconds(window)).getOrElse(false)

  /** Extends the latest tagged cut through `end`, or proves [0, end] when no cut was recorded. Unowned and
    * truncated history stay final because Delta never rewrites or restores committed log entries.
    */
  def ownership(log: DeltaLog, query: String, batch: Long, end: Long, latest: Option[Owned]): Ownership =
    latest.flatMap(_.tag).flatMap(_.ownership) match {
      case Some(Proven(version, epoch)) => scan(log, query, batch, version + 1L, epoch, end)
      case Some(settled)                => settled
      case None                         => scan(log, query, batch, 0L, -1L, end)
    }

  /** Ownership through the target's current version, recorded before the native sink commits the batch. */
  def track(sink: DeltaSink, batch: Long): Ownership = {
    val log = DeltaLog.forTable(sink.sqlContext.sparkSession, sink.path)
    val end = log.update().version
    ownership(log, sink.queryId, batch, end, latestOwned(log, sink.queryId, end))
  }

  private def scan(log: DeltaLog, query: String, batch: Long, from: Long, epoch: Long, end: Long): Ownership = {
    var next    = from
    var last    = epoch
    var result  = Option.empty[Ownership]
    val changes = log.getChanges(from, failOnDataLoss = false).takeWhile(_._1 <= end)
    while (result.isEmpty && changes.hasNext) {
      val (version, actions) = changes.next()
      val changed = actions.exists {
        case file: AddFile    => file.dataChange
        case file: RemoveFile => file.dataChange
        case _                => false
      }
      val owner = actions.collectFirst { case marker: SetTransaction if marker.appId == query => marker.version }
      if (version != next) result = Some(Truncated)
      else if ((changed && owner.isEmpty) || owner.exists(id => id <= last || id > batch)) result = Some(Unowned)
      owner.foreach(id => last = id)
      next += 1L
    }
    result.getOrElse(if (next == end + 1L) Proven(end, last) else Truncated)
  }
}
