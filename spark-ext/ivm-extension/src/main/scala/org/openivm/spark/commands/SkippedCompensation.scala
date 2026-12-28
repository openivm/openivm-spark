package org.openivm.spark.commands

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.node.ObjectNode
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.expressions.{Attribute, Expression}
import org.apache.spark.sql.catalyst.plans.logical.Filter
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.functions.{col, lit}
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.apache.spark.sql.types.{ArrayType, DataType, MapType, StructType}
import org.openivm.spark.common.{FloatingPointBits, LakehouseRoots, RewriteLineage}

import java.util.UUID
import scala.util.control.NonFatal

/** What the accepted rows of a skipping input and its snapshot differ by: the net of the change commits it skipped
  * since its last reset. A `plus` row (sign 1) is one those commits removed, which its reader still sees; a `minus` row
  * (sign -1) is one they added, which it never sees. A clock-window view reads such an input from its snapshot plus
  * this difference, instead of keeping its own copy of the input, and keeps a row here only while its window can
  * still select it. Each generation is an immutable Delta table in the work area beside the view's other state, and
  * the view's cut names the one it reads.
  */
private[commands] object SkippedCompensation {
  val Sign = "_openivm_sign"

  /** A written generation: the Delta table at `path`, which holds `rows` signed rows at version 0. */
  final case class Generation(path: String, tableId: String, rows: Long) {
    def key: String = s"$path:$tableId:$rows"

    def record(node: ObjectNode): Unit =
      node.putObject("compensation").put("path", path).put("table_id", tableId).put("rows", rows)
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
      Some(Generation(saved.get("path").asText(), saved.get("table_id").asText(), saved.get("rows").asLong()))
    }
  }

  /** Whether set operations compare rows of `schema` exactly. They cannot compare maps. */
  def supports(schema: StructType): Boolean = !schema.fields.exists(f => hasMap(f.dataType))

  private def hasMap(dataType: DataType): Boolean = dataType match {
    case _: MapType            => true
    case ArrayType(element, _) => hasMap(element)
    case struct: StructType    => struct.fields.exists(f => hasMap(f.dataType))
    case _                     => false
  }

  private def root(spark: SparkSession, location: String): Path = {
    val work = LakehouseRoots.workRoot(spark).stripSuffix("/")
    new Path(s"$work/_ivm/skipped_changes/${RewriteLineage.sha256Utf8(location)}")
  }

  def read(spark: SparkSession, generation: Generation): DataFrame = {
    val rows = spark.read
      .format("delta")
      .option("ignoreMissingFiles", "false")
      .option("ignoreCorruptFiles", "false")
      .option("versionAsOf", 0L)
      .load(generation.path)
    CdfCreateSnapshots.verifyRead(rows, "skipped-change compensation", generation.path, generation.tableId, 0L)
    rows
  }

  private def side(rows: DataFrame, sign: Int, columns: Seq[String]): DataFrame =
    rows.where(col(Sign) === sign).select(columns.map(c => col(DistinctPresence.quote(c))): _*)

  /** `rows`, an input's projected snapshot, as its reader's accepted rows under `generation`. */
  def applyTo(spark: SparkSession, rows: DataFrame, generation: Generation): DataFrame = {
    val signed  = read(spark, generation)
    val columns = rows.columns.toSeq
    FloatingPointBits.exceptAll(rows, side(signed, -1, columns)).unionByName(side(signed, 1, columns))
  }

  /** The plus and minus rows of `generation`. */
  def sides(spark: SparkSession, generation: Generation, columns: Seq[String]): (DataFrame, DataFrame) = {
    val signed = read(spark, generation)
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

  /** Never reuse a path: an earlier publication's deferred cleanup may still own it. */
  def write(spark: SparkSession, location: String, rows: DataFrame): Generation = {
    val path = new Path(root(spark, location), UUID.randomUUID().toString)
    rows.write.format("delta").save(path.toString)
    val snapshot = DeltaLog.forTable(spark, path).update()
    require(snapshot.version == 0L, s"Skipped-change compensation at $path has more than one version")
    val written = Generation(path.toString, snapshot.metadata.id, 0L)
    written.copy(rows = read(spark, written).count())
  }

  /** Removes every generation of the view at `location`. */
  def retire(spark: SparkSession, location: String): Unit =
    try {
      val path = root(spark, location)
      path.getFileSystem(spark.sessionState.newHadoopConf()).delete(path, true)
      ()
    } catch { case NonFatal(_) => () }

  /** List under the view lock, but delete only after publication. A retry's local cut can be ahead of
    * the published one, and listing in an asynchronous callback could sweep a later refresh's writes.
    */
  def prepareCleanup(spark: SparkSession, location: String, keep: Set[Generation]): Option[() => Unit] =
    try {
      val path  = root(spark, location)
      val fs    = path.getFileSystem(spark.sessionState.newHadoopConf())
      val named = keep.map(g => new Path(g.path).getName)
      val stale = fs.listStatus(path).iterator.map(_.getPath).filterNot(p => named.contains(p.getName)).toVector
      if (stale.isEmpty) None
      else
        Some(() =>
          stale.foreach { generation =>
            try {
              fs.delete(generation, true)
              DeltaLog.invalidateCache(spark, generation)
            } catch { case NonFatal(_) => () }
          }
        )
    } catch { case NonFatal(_) => None }
}
