package org.openivm.spark.commands

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.node.ObjectNode
import org.apache.hadoop.fs.{FileSystem, Path}
import org.apache.spark.sql.{Column, DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.expressions.{Attribute, Expression}
import org.apache.spark.sql.catalyst.plans.logical.Filter
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.functions.{broadcast, col, lit, xxhash64}
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.apache.spark.sql.types.{
  ArrayType,
  BinaryType,
  BooleanType,
  ByteType,
  DataType,
  DateType,
  DecimalType,
  DoubleType,
  FloatType,
  IntegerType,
  LongType,
  ShortType,
  StringType,
  StructType,
  TimestampNTZType,
  TimestampType
}
import org.openivm.spark.common.{
  FloatingPointBits,
  LakehouseRoots,
  OpenIvmInputRebaselineRequiredException,
  RewriteLineage
}

import java.nio.charset.StandardCharsets
import java.util.UUID
import scala.util.Try
import scala.util.control.NonFatal

/** What the accepted rows of a skipping input and its snapshot differ by: the net of the change commits it skipped
  * since its last reset. A `plus` row (sign 1) is one those commits removed, which its reader still sees; a `minus` row
  * (sign -1) is one they added, which it never sees. A skipping input is read from its snapshot plus this difference,
  * instead of a copy of the input; a clock window or floor keeps a row here only while it can still select it. Each
  * generation is an immutable Delta table in the work area beside the view's other state, outside the synchronized
  * state root, and the view's cut names the one it reads.
  */
private[commands] object SkippedCompensation {
  val Sign = "_openivm_sign"

  /** A written generation: the Delta table at `path`, which holds `rows` signed rows at version 0, in `bytes` of files
    * when the cut that names it recorded them.
    */
  final case class Generation(path: String, tableId: String, rows: Long, bytes: Option[Long] = None) {
    def key: String = s"$path:$tableId:$rows"

    def record(node: ObjectNode): Unit = {
      val saved = node.putObject("compensation").put("path", path).put("table_id", tableId).put("rows", rows)
      bytes.foreach(saved.put("bytes", _))
    }
  }

  /** The generation a cut entry names, if any. */
  def recorded(node: JsonNode): Option[Generation] = {
    val saved = node.path("compensation")
    if (saved.isMissingNode || saved.isNull) None
    else {
      require(
        saved.path("path").isTextual && saved.path("table_id").isTextual && saved.path("rows").isIntegralNumber,
        "Invalid skipped-change compensation"
      )
      Some(
        Generation(
          saved.get("path").asText(),
          saved.get("table_id").asText(),
          saved.get("rows").asLong(),
          Some(saved.path("bytes")).filter(_.isIntegralNumber).map(_.asLong())
        )
      )
    }
  }

  /** Whether set operations compare rows of `schema` exactly. They cannot compare maps or variants. */
  def supports(schema: StructType): Boolean = schema.fields.forall(f => DeltaInputs.setComparable(f.dataType))

  private def root(spark: SparkSession, location: String): Path = {
    val work = LakehouseRoots.workRoot(spark).stripSuffix("/")
    new Path(s"$work/_ivm/skipped_changes/${RewriteLineage.sha256Utf8(location)}")
  }

  /** A compensation table that holds other rows than the generation its view's cut names: a write OpenIVM did not
    * make, or a deleted table. A view never reads such rows.
    */
  private def modified(view: String, generation: Generation, detail: String) =
    new OpenIvmInputRebaselineRequiredException(
      view,
      s"The skipped-change compensation of materialized view $view at ${generation.path} $detail, so the view " +
        s"cannot tell which rows its skipping input accepted. ${OpenIvmInputRebaselineRequiredException.remedy(view)} " +
        "re-cuts its inputs at their current snapshots. No source cursor or target rows were advanced."
    )

  // A commit after the generation's own that only rewrites its files, as OPTIMIZE does, keeps its rows.
  private def rowPreserving(log: DeltaLog, version: Long): Boolean =
    log.getChanges(version, failOnDataLoss = true).take(1).toList match {
      case (at, actions) :: Nil =>
        at == version && actions.forall {
          case add: org.apache.spark.sql.delta.actions.AddFile       => !add.dataChange
          case remove: org.apache.spark.sql.delta.actions.RemoveFile => !remove.dataChange
          case _: org.apache.spark.sql.delta.actions.Metadata        => false
          case _: org.apache.spark.sql.delta.actions.Protocol        => false
          case _: org.apache.spark.sql.delta.actions.AddCDCFile      => false
          case _                                                     => true
        }
      case _ => false
    }

  /** The rows of `generation`, from its own version or a later one that only rewrote its files. */
  def read(spark: SparkSession, generation: Generation, view: String = ""): DataFrame = {
    val log = DeltaLog.forTable(spark, new Path(generation.path))
    val latest =
      try log.update()
      catch { case NonFatal(failure) => throw modified(view, generation, s"is unreadable: $failure") }
    if (latest.version < 0L) throw modified(view, generation, "no longer exists")
    if (latest.metadata.id != generation.tableId)
      throw modified(view, generation, s"is now another table (${latest.metadata.id})")
    if (!(1L to latest.version).forall(version => Try(rowPreserving(log, version)).getOrElse(false)))
      throw modified(view, generation, "was changed after OpenIVM wrote it")
    val rows = spark.read
      .format("delta")
      .option("ignoreMissingFiles", "false")
      .option("ignoreCorruptFiles", "false")
      .option("versionAsOf", latest.version)
      .load(generation.path)
    CdfCreateSnapshots.verifyRead(
      rows,
      "skipped-change compensation",
      generation.path,
      generation.tableId,
      latest.version
    )
    rows
  }

  private def side(rows: DataFrame, sign: Int, columns: Seq[String]): DataFrame =
    rows.where(col(Sign) === sign).select(columns.map(c => col(DistinctPresence.quote(c))): _*)

  // Minus rows a compensation routes its snapshot against by row hash, instead of comparing the whole snapshot.
  private val RoutedMinusRows = 4000000L

  // Types whose equal values Spark's row hash maps to equal hashes, as set operations compare them once floating-point
  // values become their bits. A collated string compares by its collation, not its bytes.
  private def hashable(dataType: DataType): Boolean = dataType match {
    case text: StringType   => text.typeName == "string"
    case ArrayType(e, _)    => hashable(e)
    case struct: StructType => struct.fields.forall(f => hashable(f.dataType))
    case BooleanType | ByteType | ShortType | IntegerType | LongType | FloatType | DoubleType | DateType |
        TimestampType | TimestampNTZType | BinaryType | _: DecimalType =>
      true
    case _ => false
  }

  private def rowHash(rows: DataFrame): Column =
    xxhash64(rows.schema.fields.toSeq.map { f =>
      FloatingPointBits.groupingKey(col(DistinctPresence.quote(f.name)), f.dataType)
    }: _*)

  /** `rows`, an input's projected snapshot, as its reader's accepted rows under `generation`. */
  def applyTo(spark: SparkSession, rows: DataFrame, generation: Generation, view: String = ""): DataFrame = {
    val signed  = read(spark, generation, view)
    val columns = rows.columns.toSeq
    // Compared and hashed as the snapshot's own types.
    val minus = side(signed, -1, columns).select(rows.schema.fields.toSeq.map { f =>
      col(DistinctPresence.quote(f.name)).cast(f.dataType).as(f.name)
    }: _*)
    val removed = minus.count()
    val kept =
      if (removed == 0L) rows
      else if (removed > RoutedMinusRows || !rows.schema.fields.forall(f => hashable(f.dataType)))
        FloatingPointBits.exceptAll(rows, minus)
      else {
        // Only a row equal to a minus row can cancel, and equal rows hash alike: the others skip the comparison.
        val hash       = "_openivm_compensation_hash"
        val hashes     = broadcast(minus.select(rowHash(minus).as(hash)).distinct())
        val routed     = rows.withColumn(hash, rowHash(rows))
        val candidates = routed.join(hashes, Seq(hash), "left_semi").drop(hash)
        val untouched  = routed.join(hashes, Seq(hash), "left_anti").drop(hash)
        FloatingPointBits.exceptAll(candidates, minus).unionByName(untouched)
      }
    kept.unionByName(side(signed, 1, columns))
  }

  /** The plus and minus rows of `generation`. */
  def sides(
      spark: SparkSession,
      generation: Generation,
      columns: Seq[String],
      view: String = ""
  ): (DataFrame, DataFrame) = {
    val signed = read(spark, generation, view)
    side(signed, 1, columns) -> side(signed, -1, columns)
  }

  /** `plus` less `minus`, as signed rows: rows on both sides cancel. */
  def net(plus: DataFrame, minus: DataFrame): DataFrame =
    FloatingPointBits
      .exceptAll(plus, minus)
      .withColumn(Sign, lit(1))
      .unionByName(FloatingPointBits.exceptAll(minus, plus).withColumn(Sign, lit(-1)))

  /** The rows of `rows` that `condition` admits, or all of them when `rows` lacks a column it reads. */
  def where(rows: DataFrame, condition: Expression): DataFrame = {
    val plan = rows.queryExecution.analyzed
    val bound = condition.references.toSeq.map { a =>
      a -> plan.output.filter(x => x.name.equalsIgnoreCase(a.name) && x.dataType == a.dataType)
    }
    if (bound.exists(_._2.size != 1)) rows
    else {
      val mapping = bound.map { case (a, matches) => a.exprId -> matches.head }.toMap
      val rebound = condition.transformUp { case a: Attribute if mapping.contains(a.exprId) => mapping(a.exprId) }
      StreamingDatasetAccess.ofRows(rows.sparkSession, Filter(rebound, plan))
    }
  }

  /** Writes `rows` as the generation `id` of the view at `location`, replacing what a failed attempt left there. */
  def write(spark: SparkSession, location: String, id: UUID, rows: DataFrame): Generation = {
    val path = new Path(root(spark, location), id.toString)
    val fs   = path.getFileSystem(spark.sessionState.newHadoopConf())
    if (fs.exists(path)) fs.delete(path, true)
    DeltaLog.invalidateCache(spark, path)
    rows.write.format("delta").save(path.toString)
    val snapshot = DeltaLog.forTable(spark, path).update()
    require(snapshot.version == 0L, s"Skipped-change compensation at $path has more than one version")
    val written = Generation(path.toString, snapshot.metadata.id, 0L, Some(snapshot.sizeInBytes))
    written.copy(rows = read(spark, written).count())
  }

  /** [[write]], keeping no table for `rows` that are empty. */
  def writeNonEmpty(spark: SparkSession, location: String, id: UUID, rows: DataFrame): Option[Generation] = {
    val written = write(spark, location, id, rows)
    if (written.rows > 0L) Some(written)
    else {
      val path = new Path(written.path)
      path.getFileSystem(spark.sessionState.newHadoopConf()).delete(path, true)
      DeltaLog.invalidateCache(spark, path)
      None
    }
  }

  /** How many generations the work area of the view at `location` holds, and their bytes. */
  def live(spark: SparkSession, location: String): (Int, Long) = {
    val path = root(spark, location)
    val fs   = path.getFileSystem(spark.sessionState.newHadoopConf())
    if (!fs.exists(path)) 0 -> 0L
    else {
      val generations = fs.listStatus(path).filter(_.isDirectory)
      generations.length -> generations.iterator.map(g => fs.getContentSummary(g.getPath).getLength).sum
    }
  }

  /** Removes every generation of the view at `location`. */
  def retire(spark: SparkSession, location: String): Unit =
    try {
      val path = root(spark, location)
      path.getFileSystem(spark.sessionState.newHadoopConf()).delete(path, true)
      ()
    } catch { case NonFatal(_) => () }

  // Marks a generation its view's cut stopped naming, when a refresh first found it so.
  private val Superseded = "_openivm_superseded"
  // Touched just before a refresh of the view requests a state publication, which captures the state after it.
  private val Requested = "_openivm_requested"
  // Holds the storage time of the latest such request whose publication succeeded.
  private val Published = "_openivm_published"

  /** The storage time at which a refresh of the view at `location` requests a state publication, once the view keeps
    * any generation. The publication captures the view's state after this time, even one that completes later.
    */
  def requesting(spark: SparkSession, location: String): Option[Long] =
    try {
      val path = root(spark, location)
      val fs   = path.getFileSystem(spark.sessionState.newHadoopConf())
      if (!fs.exists(path)) None
      else {
        val stamp = new Path(path, Requested)
        fs.create(stamp, true).close()
        Some(fs.getFileStatus(stamp).getModificationTime)
      }
    } catch { case NonFatal(_) => None }

  /** Records that the state publication of the view at `location` requested at storage time `requested` succeeded. */
  def published(spark: SparkSession, location: String, requested: Long): Unit =
    try {
      val path = root(spark, location)
      val fs   = path.getFileSystem(spark.sessionState.newHadoopConf())
      if (fs.exists(path) && publishedAt(fs, path).forall(_ < requested)) {
        val out = fs.create(new Path(path, Published), true)
        try out.write(requested.toString.getBytes(StandardCharsets.UTF_8))
        finally out.close()
      }
    } catch { case NonFatal(_) => () }

  private def publishedAt(fs: FileSystem, root: Path): Option[Long] =
    Try {
      val in = fs.open(new Path(root, Published))
      try new String(in.readAllBytes(), StandardCharsets.UTF_8).trim.toLong
      finally in.close()
    }.toOption

  /** Removes each generation of the view at `location` that its recorded cut does not name in `keep`: those of earlier
    * cuts, and those of refreshes that failed before recording theirs. OpenIVM state restored from before a later cut,
    * as after a lost state publication, names an earlier one and reads it. So a generation goes only `retentionMs`
    * after a refresh first found it unnamed, and only once a state publication of the view requested after that has
    * succeeded; one named again stays. The view's mutation lock keeps out any reader.
    */
  def reclaim(spark: SparkSession, location: String, keep: Set[Generation], retentionMs: Long): Unit =
    try {
      val path      = root(spark, location)
      val fs        = path.getFileSystem(spark.sessionState.newHadoopConf())
      val named     = keep.map(g => new Path(g.path).getName)
      val now       = System.currentTimeMillis()
      val listed    = fs.listStatus(path)
      val published = publishedAt(fs, path)
      listed.iterator.filter(_.isDirectory).map(_.getPath).foreach { generation =>
        val marker = new Path(generation, Superseded)
        if (named.contains(generation.getName)) {
          if (fs.exists(marker)) fs.delete(marker, false)
        } else if (!fs.exists(marker)) fs.create(marker, false).close()
        else {
          val since = fs.getFileStatus(marker).getModificationTime
          if (now - since >= retentionMs && published.exists(_ > since)) {
            fs.delete(generation, true)
            DeltaLog.invalidateCache(spark, generation)
          }
        }
      }
    } catch { case NonFatal(_) => () }
}
