package org.openivm.spark.commands

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.node.ObjectNode
import org.apache.hadoop.fs.{FileSystem, Path}
import org.apache.spark.sql.{Column, DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.expressions.{Attribute, Expression}
import org.apache.spark.sql.catalyst.plans.logical.Filter
import org.apache.spark.sql.delta.{DeltaLog, Snapshot}
import org.apache.spark.sql.functions.{abs, broadcast, col, count, lit, max, min, when, xxhash64}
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
  CdfChangeAvailability,
  FloatingPointBits,
  LakehouseRoots,
  OpenIvmInputRebaselineRequiredException,
  RewriteLineage
}
import org.openivm.spark.common.DeltaCommits._

import java.nio.charset.StandardCharsets
import java.util.UUID
import scala.jdk.CollectionConverters._
import scala.util.{Failure, Success, Try}
import scala.util.control.NonFatal

/** What the accepted rows of a skipping input and its snapshot differ by: the net of the change commits it skipped
  * since its last reset. A `plus` row (sign 1) is one those commits removed, which its reader still sees; a `minus` row
  * (sign -1) is one they added, which it never sees. A skipping input is read from its snapshot plus this difference,
  * instead of a copy of the input; a clock window or floor keeps a row here only while it can still select it. Each
  * generation is an immutable Delta table in the work area beside the view's other state, outside the synchronized
  * state root, and the view's cut names the ones it reads.
  */
private[commands] object SkippedCompensation {
  val Sign = "_openivm_sign"

  final case class Span(column: String, low: Long, high: Long) {
    require(low <= high, "Invalid skipped-change range")
  }

  /** A written generation: the Delta table at `path`, which holds `rows` signed rows at version 0, `minus` of them
    * negative, in `bytes` of files when the cut that names it recorded them.
    */
  final case class Generation(
      path: String,
      tableId: String,
      rows: Long,
      bytes: Option[Long] = None,
      minus: Option[Long] = None,
      span: Option[Span] = None
  ) {
    def key: String = s"$path:$tableId:$rows"

    private[SkippedCompensation] def save(saved: ObjectNode): Unit = {
      saved.put("path", path).put("table_id", tableId).put("rows", rows)
      bytes.foreach(saved.put("bytes", _))
      minus.foreach(saved.put("minus", _))
      span.foreach(r => saved.putObject("range").put("column", r.column).put("low", r.low).put("high", r.high))
    }
  }

  /** The compensation a cut names: generations whose signed rows sum to it. A refresh whose skipped
    * commits change it adds only their rows, as a new generation, instead of rewriting the others (#510). More than one
    * generation can hold signed rows only when disjoint ranges prove no rows can cancel across generations.
    */
  final case class Layers(generations: Vector[Generation]) {
    require(generations.nonEmpty, "A skipped-change compensation names at least one generation")
    require(generations.size == 1 || minusFree || ordered(generations).isDefined, "Overlapping signed compensation")

    def key: String = generations.map(_.key).mkString("+")

    def rows: Long = generations.iterator.map(_.rows).sum

    def minusFree: Boolean = generations.forall(_.minus.contains(0L))

    def record(node: ObjectNode): Unit = {
      val saved = node.putObject("compensation")
      if (generations.size == 1) generations.head.save(saved)
      else {
        // No table at the top: a reader of one generation refuses this entry instead of reading part of it.
        saved.put("rows", rows)
        if (generations.forall(_.bytes.nonEmpty)) saved.put("bytes", generations.iterator.flatMap(_.bytes).sum)
        val listed = saved.putArray("generations")
        generations.foreach(g => g.save(listed.addObject()))
      }
    }
  }

  object Layers {
    def of(generations: Seq[Generation]): Option[Layers] =
      if (generations.isEmpty) None else Some(Layers(generations.toVector))
  }

  /** The compensation a cut entry names, if any. */
  def recorded(node: JsonNode): Option[Layers] = {
    val saved = node.path("compensation")
    if (saved.isMissingNode || saved.isNull) None
    else {
      val listed = saved.path("generations")
      if (listed.isMissingNode) Some(Layers(Vector(generation(saved))))
      else {
        require(listed.isArray && listed.size > 1 && !saved.has("path"), "Invalid skipped-change compensation")
        Some(Layers(listed.elements().asScala.map(generation).toVector))
      }
    }
  }

  private def generation(saved: JsonNode): Generation = {
    require(
      saved.path("path").isTextual && saved.path("table_id").isTextual && saved.path("rows").isIntegralNumber,
      "Invalid skipped-change compensation"
    )
    Generation(
      saved.get("path").asText(),
      saved.get("table_id").asText(),
      saved.get("rows").asLong(),
      Some(saved.path("bytes")).filter(_.isIntegralNumber).map(_.asLong()),
      Some(saved.path("minus")).filter(_.isIntegralNumber).map(_.asLong()),
      Option(saved.get("range")).map { r =>
        require(
          r.path("column").isTextual && Seq("low", "high").forall(k =>
            r.path(k).isIntegralNumber && r.path(k).canConvertToLong
          ),
          "Invalid skipped-change range"
        )
        Span(r.get("column").asText(), r.get("low").asLong(), r.get("high").asLong())
      }
    )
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
        s"cannot tell which rows its skipping input accepted. Restore the missing history or " +
        s"${OpenIvmInputRebaselineRequiredException.remedy(view)}. No source cursor or target rows were advanced."
    )

  // A commit after the generation's own that only rewrites its files, as OPTIMIZE does, keeps its rows.
  private def rowPreserving(log: DeltaLog, version: Long): Boolean =
    log.commits(version, failOnDataLoss = true).take(1).toList match {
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

  /** The latest snapshot of `generation` while it is still the table OpenIVM wrote, changed since only by rewrites that
    * keep its rows, or what happened to it instead.
    */
  private def checked(spark: SparkSession, generation: Generation): Either[String, Snapshot] = {
    val log = DeltaLog.forTable(spark, new Path(generation.path))
    def keepsRows(latest: Snapshot): Boolean =
      (1L to latest.version).forall(version => Try(rowPreserving(log, version)).getOrElse(false))
    Try(log.update()) match {
      case Failure(failure)                       => Left(s"is unreadable: $failure")
      case Success(latest) if latest.version < 0L => Left("no longer exists")
      case Success(latest) if latest.metadata.id != generation.tableId =>
        Left(s"is now another table (${latest.metadata.id})")
      case Success(latest) if !keepsRows(latest) => Left("was changed after OpenIVM wrote it")
      case Success(latest)                       => Right(latest)
    }
  }

  /** The rows of `generation`, from its own version or a later one that only rewrote its files. */
  def read(spark: SparkSession, generation: Generation, view: String = ""): DataFrame = {
    val latest = checked(spark, generation).fold(detail => throw modified(view, generation, detail), identity)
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

  /** Why [[read]] cannot read `generation` as OpenIVM wrote it, if it cannot: what [[read]] refuses, or a file of its
    * latest version that no longer exists. Reads its Delta log and checks its files, not its rows.
    */
  def unavailable(spark: SparkSession, generation: Generation): Option[String] =
    checked(spark, generation) match {
      case Left(detail) => Some(detail)
      case Right(latest) =>
        val files = latest.allFiles.collect().toSeq.flatMap(RefreshCommitEvidence.required(latest.deltaLog.dataPath, _))
        CdfChangeAvailability.missingFiles(files, spark.sessionState.newHadoopConf()) match {
          case Seq()   => None
          case missing => Some(s"lost ${missing.size} file(s) of version ${latest.version}, such as ${missing.head}")
        }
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

  /** `rows`, an input's projected snapshot, as its reader's accepted rows under `layers`. */
  def applyTo(spark: SparkSession, rows: DataFrame, layers: Layers, view: String = ""): DataFrame = {
    val columns          = rows.columns.toSeq
    val (plus, negative) = sides(spark, layers.generations, columns, view)
    val unmatched        = Some(negative).filterNot(_ => layers.minusFree)
    val kept = unmatched.fold(rows) { signed =>
      // Compared and hashed as the snapshot's own types.
      val minus = signed.select(rows.schema.fields.toSeq.map { f =>
        col(DistinctPresence.quote(f.name)).cast(f.dataType).as(f.name)
      }: _*)
      val removed =
        if (layers.generations.forall(_.minus.nonEmpty)) layers.generations.flatMap(_.minus).sum else minus.count()
      if (removed == 0L) rows
      else if (removed > RoutedMinusRows || !rows.schema.fields.forall(f => hashable(f.dataType)))
        FloatingPointBits.exceptAll(rows, minus)
      else {
        // Only a row equal to a minus row can cancel, and equal rows hash alike: the others skip the comparison.
        // The snapshot's hash stays inside the joins: as a column it is a constraint over every column, of which Spark
        // keeps a copy for each subset of the columns that a projection above renames.
        val hash       = "_openivm_compensation_hash"
        val hashes     = broadcast(minus.select(rowHash(minus).as(hash)).distinct())
        val matched    = rowHash(rows) === hashes(hash)
        val candidates = rows.join(hashes, matched, "left_semi")
        val untouched  = rows.join(hashes, matched, "left_anti")
        FloatingPointBits.exceptAll(candidates, minus).unionByName(untouched)
      }
    }
    kept.unionByName(plus)
  }

  /** The plus and minus rows of `generations`, summed. */
  def sides(
      spark: SparkSession,
      generations: Seq[Generation],
      columns: Seq[String],
      view: String
  ): (DataFrame, DataFrame) = {
    val signed            = generations.map(read(spark, _, view))
    def summed(sign: Int) = signed.map(side(_, sign, columns)).reduce(_.unionByName(_))
    summed(1) -> summed(-1)
  }

  /** Whether every generation of `layers` is still the table OpenIVM wrote. */
  def readable(spark: SparkSession, layers: Layers, view: String): Boolean =
    layers.generations.forall(g => Try(read(spark, g, view)).isSuccess)

  /** Refuses, typed, unless every generation of `layers` is still the table OpenIVM wrote: from their Delta logs, without
    * reading their rows.
    */
  def verify(spark: SparkSession, layers: Layers, view: String): Unit =
    layers.generations.foreach(read(spark, _, view))

  /** Whether `kept` admits no row of `generation`, so no evaluation its floor allows can select one. */
  def passed(spark: SparkSession, generation: Generation, kept: DataFrame => DataFrame, view: String): Boolean =
    kept(read(spark, generation, view)).limit(1).count() == 0L

  // Range bounds cover all signed rows, including both images of updates. NULLs or missing legacy
  // bounds cannot prove disjointness. Use exact multiset netting wherever ranges might intersect.
  private def ordered(gs: Vector[Generation]): Option[Vector[Generation]] = {
    val bounds = gs.flatMap(_.span)
    if (bounds.size != gs.size || bounds.map(_.column).distinct.size != 1) None
    else {
      val sorted = gs.sortBy(_.span.get.low)
      Some(sorted).filter(_.zip(sorted.drop(1)).forall { case (a, b) => a.span.get.high < b.span.get.low })
    }
  }

  /** Prior generations that sort strictly before, might cancel, or sort strictly after `added`. */
  def affected(
      prior: Vector[Generation],
      added: Generation
  ): (Vector[Generation], Vector[Generation], Vector[Generation]) =
    (for {
      r      <- added.span
      sorted <- ordered(prior) if sorted.head.span.get.column == r.column
    } yield {
      val (before, rest)   = sorted.span(_.span.get.high < r.low)
      val (overlap, after) = rest.span(_.span.get.low <= r.high)
      (before, overlap, after)
    }).getOrElse((Vector.empty, prior, Vector.empty))

  /** Merge the smallest adjacent pair until the generation count fits. Their rows were already netted:
    * either both hold only plus rows or their ranges are disjoint.
    */
  def capped(
      spark: SparkSession,
      location: String,
      generations: Vector[Generation],
      limit: Int,
      columns: Seq[String],
      kept: DataFrame => DataFrame,
      fresh: Set[String],
      view: String
  ): Vector[Generation] = {
    require(
      generations.size <= 1 || generations.forall(_.minus.contains(0L)) || ordered(generations).contains(generations),
      "Unordered signed compensation"
    )
    var current = generations
    var written = fresh
    while (current.size > math.max(1, limit)) {
      val at   = (0 until current.size - 1).maxBy(i => (-(current(i).rows + current(i + 1).rows), i))
      val pair = current.slice(at, at + 2)
      val rows = pair
        .map(g => kept(read(spark, g, view)).select((columns :+ Sign).map(c => col(DistinctPresence.quote(c))): _*))
        .reduce(_.unionByName(_))
      val merged = writeNonEmpty(spark, location, rows)
      pair.filter(g => written.contains(g.path)).foreach(discard(spark, _))
      written ++= merged.map(_.path)
      current = current.take(at) ++ merged.toVector ++ current.drop(at + 2)
    }
    current
  }

  /** Removes `generation`, which no cut names. */
  def discard(spark: SparkSession, generation: Generation): Unit = {
    val path = new Path(generation.path)
    path.getFileSystem(spark.sessionState.newHadoopConf()).delete(path, true)
    DeltaLog.invalidateCache(spark, path)
  }

  /** `plus` less `minus`, as signed rows: rows on both sides cancel. */
  def net(plus: DataFrame, minus: DataFrame): DataFrame = {
    val fields = plus.schema.fields.toIndexedSeq
    if (
      plus.sparkSession.conf.get("spark.sql.retainGroupColumns", "true").toBoolean &&
      fields.nonEmpty && fields.forall(f => CdfNetChangeGrouping.supports(f.dataType)) &&
      fields.map(f => f.name -> f.dataType) == minus.schema.fields.toIndexedSeq.map(f => f.name -> f.dataType) &&
      !fields.exists(_.name.equalsIgnoreCase(Sign))
    ) {
      // One signed aggregate scans each file image once. Internal positional names keep even user columns named
      // like the weight or raw floating-point keys out of the grouping machinery's namespace.
      val names                               = fields.indices.map(i => s"_c$i")
      val weight                              = DistinctPresence.SignColumn
      def signed(rows: DataFrame, sign: Long) = rows.toDF(names: _*).withColumn(weight, lit(sign))
      val balance  = NetProjection.consolidated(signed(plus, 1L).unionByName(signed(minus, -1L)))
      val data     = names.map(col) :+ when(col(weight) > 0L, lit(1)).otherwise(lit(-1)).as(Sign)
      val expanded = NetProjection.expand(balance.select((data :+ abs(col(weight)).as(weight)): _*))
      expanded.select((names.zip(fields).map { case (n, f) => col(n).as(f.name, f.metadata) } :+ col(Sign)): _*)
    } else
      FloatingPointBits
        .exceptAll(plus, minus)
        .withColumn(Sign, lit(1))
        .unionByName(FloatingPointBits.exceptAll(minus, plus).withColumn(Sign, lit(-1)))
  }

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

  /** Never reuse a path: an earlier publication's deferred cleanup may still own it. */
  def write(spark: SparkSession, location: String, rows: DataFrame): Generation = {
    val path = new Path(root(spark, location), UUID.randomUUID().toString)
    rows.write.format("delta").save(path.toString)
    val snapshot = DeltaLog.forTable(spark, path).update()
    require(snapshot.version == 0L, s"Skipped-change compensation at $path has more than one version")
    val written = Generation(path.toString, snapshot.metadata.id, 0L, Some(snapshot.sizeInBytes))
    // Collect both sign counts and a conservative range in one pass over this generation alone.
    val stored = read(spark, written)
    if (!stored.columns.contains(Sign)) written.copy(rows = stored.count())
    else {
      val key = stored.schema.fields.collectFirst {
        case f if f.name != Sign && Set[DataType](ByteType, ShortType, IntegerType, LongType)(f.dataType) => f.name
      }
      val counts = Seq(count(lit(1)), count(when(col(Sign) === -1, 1)))
      val stats = counts ++ key.toSeq.flatMap { name =>
        val c = col(DistinctPresence.quote(name)).cast(LongType)
        Seq(count(c), min(c), max(c))
      }
      val values = stored.agg(stats.head, stats.tail: _*).head()
      val total  = values.getLong(0)
      val span =
        key.filter(_ => total > 0L && values.getLong(2) == total).map(Span(_, values.getLong(3), values.getLong(4)))
      written.copy(rows = total, minus = Some(values.getLong(1)), span = span)
    }
  }

  /** [[write]], keeping no table for `rows` that are empty. */
  def writeNonEmpty(spark: SparkSession, location: String, rows: DataFrame): Option[Generation] = {
    val written = write(spark, location, rows)
    if (written.rows > 0L) Some(written)
    else {
      discard(spark, written)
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
