package org.openivm.spark.common

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.actions.CommitInfo

import scala.util.control.NonFatal

/** The Delta snapshot inputs used to materialize a row-local projection.
  * Consumers must still prove that their projected result is independent of any statement clock.
  */
private[spark] object FullRefreshInputWitness {
  val Property          = "_ivm_full_refresh_inputs_v1"
  private val Prefix    = DeltaCommitClassifier.FullRecomputeCdfCommit + ":inputs:"
  private val Json      = new ObjectMapper()
  private val MaxLength = 65536

  final case class Source(name: String, path: String, tableId: String, version: Long)
  final case class Snapshot(queryDigest: String, settings: String, sources: Seq[Source]) {
    def encoded: String = {
      val root   = Json.createObjectNode().put("query", queryDigest).put("settings", settings)
      val inputs = root.putArray("inputs")
      sources.sortBy(_.name).foreach { source =>
        inputs
          .addObject()
          .put("name", source.name)
          .put("path", source.path)
          .put("id", source.tableId)
          .put("version", source.version)
      }
      val value = Json.writeValueAsString(root)
      require(value.getBytes(java.nio.charset.StandardCharsets.UTF_8).length <= MaxLength)
      value
    }

    def commitTag: String = Prefix + encoded
  }

  private def decode(encoded: String): Option[Snapshot] = try {
    if (encoded.length > MaxLength) return None
    val parsed = Json.readTree(encoded)
    def text(node: com.fasterxml.jackson.databind.JsonNode, key: String): String = {
      val field = node.path(key)
      require(field.isTextual && field.asText().nonEmpty)
      field.asText()
    }
    val query = text(parsed, "query")
    require(query.matches("[0-9a-f]{64}"))
    val inputs = parsed.path("inputs")
    require(inputs.isArray && inputs.size() > 0)
    val sources = (0 until inputs.size()).map { i =>
      val entry   = inputs.get(i)
      val version = entry.path("version")
      require(version.isIntegralNumber && version.canConvertToLong && version.asLong() >= 0L)
      Source(text(entry, "name"), text(entry, "path"), text(entry, "id"), version.asLong())
    }
    require(sources.map(_.name).distinct.size == sources.size && sources.map(_.path).distinct.size == sources.size)
    Some(Snapshot(query, text(parsed, "settings"), sources.sortBy(_.name)))
  } catch { case NonFatal(_) => None }

  def isRefreshTag(tag: String): Boolean = tag.startsWith(Prefix) && decode(tag.drop(Prefix.length)).isDefined

  def at(log: DeltaLog, version: Long): Option[Snapshot] = try {
    if (version == 0L) log.getSnapshotAt(0L).metadata.configuration.get(Property).flatMap(decode)
    else
      log
        .getChanges(version, failOnDataLoss = true)
        .take(1)
        .toSeq
        .headOption
        .filter(_._1 == version)
        .flatMap(_._2.collectFirst { case info: CommitInfo => info })
        .flatMap(_.userMetadata)
        .filter(_.startsWith(Prefix))
        .flatMap(tag => decode(tag.drop(Prefix.length)))
  } catch { case NonFatal(_) => None }
}
