package org.openivm.spark.common

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.node.ObjectNode
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.functions.{col, lit}

import java.sql.Timestamp
import scala.jdk.CollectionConverters._

/** Delta tables that a view reads from their logs in CDF mode because they have no change data feed. CREATE records
  * each one on its view, with mode `log` and reason `cdf_unavailable`. Every change-feed read of such a table then
  * reads its log instead, so turning its feed on later never changes how it is read. That holds for that view only:
  * another view reading the same table keeps its own contract (see [[scoped]]). The changes of a commit are the rows of
  * the files it removed and added, deletion vectors included, less the rows it copied unchanged.
  */
object LogInputs {
  val Property = "_ivm_log_inputs_v1"
  val Mode     = "log"
  val Reason   = "cdf_unavailable"

  /** A reader that only reads change data feeds, refused for a log input. */
  final class Unsupported private[common] (val source: String, val reader: String)
      extends IllegalStateException(
        s"OPENIVM_LOG_INPUT_UNSUPPORTED: $reader reads only change data feeds, and $source has none, so the view " +
          "reads it from its Delta log (cdf_unavailable). Turn its feed on with ALTER TABLE ... SET TBLPROPERTIES " +
          "('delta.enableChangeDataFeed' = 'true') and create the view again, or use REFRESH POLICY FULL. No source " +
          "cursor or target rows were advanced."
      )

  private val json = new ObjectMapper()

  // The log inputs of the view whose statement runs on this thread, keyed by their Delta tables (see [[scoped]]).
  private val active = new ThreadLocal[Set[String]]

  private def key(log: DeltaLog): String = log.dataPath.toUri.normalize().toString.stripSuffix("/")

  /** The recorded value naming `sources`. */
  def encode(sources: Seq[String]): String = {
    val array = json.createArrayNode()
    sources.distinct.sorted.foreach(source =>
      array.addObject().put("source", source).put("mode", Mode).put("reason", Reason)
    )
    json.writeValueAsString(array)
  }

  /** The sources that the view with `properties` reads from their logs. */
  def recorded(properties: Map[String, String]): Seq[String] =
    properties
      .get(Property)
      .toSeq
      .flatMap(value => json.readTree(value).elements().asScala.map(_.path("source").asText()))

  /** Adds the recorded log inputs of the view with `properties` to `node` as `log_inputs`. */
  def put(node: ObjectNode, properties: Map[String, String]): Unit =
    properties.get(Property).foreach(value => node.set[ObjectNode]("log_inputs", json.readTree(value)))

  /** Runs `body`, one view's statement, reading no input from its log until [[remember]] or [[record]] names that
    * view's own. A table that another view recorded, even one since dropped or one whose CREATE then failed, never
    * changes how this view reads it.
    */
  def scoped[T](body: => T): T = {
    val outer = active.get
    active.set(Set.empty)
    try body
    finally if (outer == null) active.remove() else active.set(outer)
  }

  /** Marks the recorded log inputs of the view with `properties` as the inputs the running statement reads from their
    * logs.
    */
  def remember(spark: SparkSession, properties: Map[String, String]): Unit =
    active.set(recorded(properties).flatMap(source => DeltaTableVersion.deltaLogOption(spark, source)).map(key).toSet)

  /** Whether `log` belongs to a log input of the view whose statement runs on this thread. */
  def isLogInput(log: DeltaLog): Boolean =
    Option(active.get).exists(inputs => inputs.nonEmpty && inputs.contains(key(log)))

  /** Forgets the running statement's log inputs, as a new application starts with none. */
  private[openivm] def forgetForTesting(): Unit = active.remove()

  /** The Delta log of `source` when it is a log input of the view whose statement runs on this thread. */
  def logOf(spark: SparkSession, source: String): Option[DeltaLog] =
    if (Option(active.get).forall(_.isEmpty)) None
    else DeltaTableVersion.deltaLogOption(spark, source).filter(isLogInput)

  /** The sources among `sources` that a CDF-mode view reads from their logs: Delta tables of the session catalog that
    * no view or streaming table maintains, whose change data feed is off, and whose rows Spark can compare as bags.
    */
  def eligible(spark: SparkSession, sources: Seq[String]): Seq[String] = {
    lazy val maintained = DeltaSourcePolicy.managedTargets(spark)
    sources.distinct.filter { source =>
      DeltaTableVersion.catalogTable(spark, source).exists(_.provider.exists(_.equalsIgnoreCase("delta"))) &&
      DeltaTableVersion.deltaLogOption(spark, source).exists { log =>
        val snapshot = StatementSnapshots.latest(log)
        snapshot.version >= 0L && !CdfChangePropagation.logHasCdf(log) &&
        !DeltaSourcePolicy.isManaged(snapshot.metadata, snapshot.metadata.id, maintained) &&
        SourceVersionDelta.supportsBagDiff(snapshot.schema)
      }
    }
  }

  /** Records `sources` as log inputs of a view being created, and marks them. */
  def record(spark: SparkSession, sources: Seq[String]): Map[String, String] =
    if (sources.isEmpty) Map.empty
    else {
      val properties = Map(Property -> encode(sources))
      remember(spark, properties)
      properties
    }

  /** Refuses `reader`, which reads only change data feeds, for a log input. */
  def requireFeed(log: DeltaLog, source: String, reader: String): Unit =
    if (isLogInput(log)) throw new Unsupported(source, reader)

  /** The changes of the Delta table of `log` in `(startExclusive, endInclusive]`, shaped as its change data feed: its
    * columns, `_change_type` (`insert` or `delete`), `_commit_timestamp` and `_commit_version`. An interval with a
    * whole-table overwrite or replacement reads as the exact bag difference of its two snapshots. A change the log
    * cannot replay exactly, such as one that changes the columns it reads, fails typed.
    */
  def changes(spark: SparkSession, log: DeltaLog, startExclusive: Long, endInclusive: Long): DataFrame = {
    val tableId =
      if (startExclusive >= 0L) StatementSnapshots.at(log, startExclusive).metadata.id
      else StatementSnapshots.latest(log).metadata.id
    val plan = DeltaSourceChanges.plan(log, tableId, startExclusive, endInclusive, Mode, skip = false, managed = false)
    if (plan.overwrites.isEmpty) plan.read(spark) else difference(spark, log, startExclusive, endInclusive)
  }

  /** The changes of a log input `log` that Delta's change-feed reader would return for `options`, which name the first
    * and, unless `end` closes the range, the last version.
    */
  def changes(spark: SparkSession, log: DeltaLog, options: Map[String, String], end: Option[Long]): DataFrame = {
    val first = options("startingVersion").toLong
    val last  = options.get("endingVersion").map(_.toLong).orElse(end).getOrElse(StatementSnapshots.latest(log).version)
    changes(spark, log, first - 1L, last)
  }

  private def difference(spark: SparkSession, log: DeltaLog, startExclusive: Long, endInclusive: Long): DataFrame = {
    val end     = StatementSnapshots.at(log, endInclusive)
    val columns = end.schema.fieldNames.toSeq.map(name => col(s"`${name.replace("`", "``")}`"))
    def rows(version: Long): DataFrame =
      spark.read.format("delta").option("versionAsOf", version).load(log.dataPath.toString).select(columns: _*)
    val after  = rows(endInclusive)
    val before = if (startExclusive >= 0L) rows(startExclusive) else after.limit(0)
    def stamp(frame: DataFrame, kind: String): DataFrame =
      frame
        .withColumn("_change_type", lit(kind))
        .withColumn("_commit_timestamp", lit(new Timestamp(end.timestamp)))
        .withColumn("_commit_version", lit(endInclusive))
    stamp(FloatingPointBits.exceptAll(after, before), "insert")
      .union(stamp(FloatingPointBits.exceptAll(before, after), "delete"))
  }
}
