package org.openivm.spark.commands

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SparkSession
import org.openivm.spark.common.DeltaTableVersion

import scala.util.Try

/** The inputs an initial load read: the Delta table each source resolved to, and the view's source fingerprint over
  * the columns it reads and every upstream view's definition. A retried CREATE adopts an interrupted load only while
  * its sources still resolve to those inputs. One that read an input since replaced or redefined reflects none of the
  * inputs the view reads now, and no later change of theirs describes the difference.
  */
private[commands] object CreateLoadInputs {
  val Property = "_ivm_create_inputs_v1"

  /** The reason a CREATE rebuilds or refuses such a load. */
  val Reason = "stale_create_load"

  /** What a failed recovery tells the user: the retry rebuilds a load whose inputs changed, or names what keeps it. */
  val RetryRemedy = "Nothing was published; run CREATE again, which rebuilds a load whose inputs changed"

  private val json = new ObjectMapper()

  /** `input` now resolves to another Delta table (`replaced`) or to none (`missing`), the load read another set of
    * sources (`sources`), or the definition or read columns of the sources changed (`redefined`).
    */
  final case class Change(input: String, kind: String) {
    def detail: String = s"reason=$Reason;input=$input;change=$kind"

    def describe: String = kind match {
      case "replaced" => s"it read $input, which now resolves to another Delta table"
      case "missing"  => s"it read $input, which no longer resolves to a Delta table"
      case "sources"  => s"it read other sources than the view reads now, among them $input"
      case _          => s"the definition or read columns of its sources ($input) changed"
    }
  }

  private final case class Input(source: String, path: String, tableId: String)

  private def normalize(value: String): String =
    if (value.isEmpty) value else new Path(value).toUri.normalize().toString.stripSuffix("/")

  // CREATE has just resolved its sources; a retry compares against their latest snapshot.
  private def resolve(spark: SparkSession, source: String, latest: Boolean): Input =
    Try(DeltaTableVersion.deltaLogOption(spark, source)).toOption.flatten.fold(Input(source, "", "")) { log =>
      val snapshot = if (latest) log.update() else DeltaTableVersion.loadedSnapshot(log)
      Input(source, normalize(log.dataPath.toString), snapshot.metadata.id)
    }

  private def moved(spark: SparkSession, input: Input): Option[Change] = {
    val now = resolve(spark, input.source, latest = true)
    if (now == input) None else Some(Change(input.source, if (now.tableId.isEmpty) "missing" else "replaced"))
  }

  def record(spark: SparkSession, sources: Seq[String], fingerprint: String): Map[String, String] = {
    val node   = json.createObjectNode().put("fingerprint", fingerprint)
    val inputs = node.putArray("inputs")
    sources.distinct.sorted.map(resolve(spark, _, latest = false)).foreach { input =>
      inputs.addObject().put("source", input.source).put("path", input.path).put("tableId", input.tableId)
    }
    Map(Property -> json.writeValueAsString(node))
  }

  /** What makes the load with Delta `properties` stale for a CREATE that reads `sources` with `fingerprint` now. A
    * load written before this record is judged by the source vector of a CDF load; an intercept load by nothing.
    */
  def changed(
      spark: SparkSession,
      properties: Map[String, String],
      sources: Seq[String],
      fingerprint: String
  ): Option[Change] =
    properties.get(Property) match {
      case Some(encoded) =>
        val node    = json.readTree(encoded)
        val entries = node.path("inputs")
        val inputs = (0 until entries.size()).map { i =>
          val entry = entries.get(i)
          Input(entry.path("source").asText(), entry.path("path").asText(), entry.path("tableId").asText())
        }
        val read = inputs.map(_.source)
        val now  = sources.distinct.sorted
        (read.diff(now) ++ now.diff(read)).headOption
          .map(Change(_, "sources"))
          .orElse(inputs.iterator.map(moved(spark, _)).collectFirst { case Some(change) => change })
          .orElse(
            Some(Change(now.mkString(","), "redefined")).filter(_ => node.path("fingerprint").asText() != fingerprint)
          )
      case None =>
        properties.get(CdfCreateSnapshots.Property).flatMap { encoded =>
          CdfCreateSnapshots
            .decode(encoded)
            .iterator
            .map(r => moved(spark, Input(r.name, normalize(r.dataPath), r.tableId)))
            .collectFirst { case Some(change) => change }
        }
    }
}
