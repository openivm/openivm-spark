package org.openivm.spark.common

import java.io.FileNotFoundException

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.actions.{Action, AddCDCFile, AddFile, CommitInfo, Metadata, Protocol, RemoveFile}

import scala.util.control.NonFatal

/** The Delta snapshot inputs used to materialize a row-local projection.
  * Consumers must still prove that their projected result is independent of any statement clock.
  */
private[spark] object FullRefreshInputWitness {
  val Property          = "_ivm_full_refresh_inputs_v1"
  private val Prefix    = DeltaCommitClassifier.FullRecomputeCdfCommit + ":inputs:"
  private val Json      = new ObjectMapper()
  private val MaxLength = 65536

  def schemaDigest(metadata: Metadata): String = {
    val schema     = Json.createArrayNode().add(metadata.schemaString).add(metadata.columnMappingMode.toString)
    val partitions = schema.addArray()
    metadata.partitionColumns.foreach(partitions.add(_))
    RewriteLineage.sha256Utf8(Json.writeValueAsString(schema))
  }

  final case class Source(name: String, path: String, tableId: String, version: Long, schemaDigest: Option[String])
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
          .put("schema", source.schemaDigest.orNull)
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
      val schema = Option(entry.get("schema")).filterNot(_.isNull).map { _ =>
        val digest = text(entry, "schema")
        require(digest.matches("[0-9a-f]{64}"))
        digest
      }
      Source(text(entry, "name"), text(entry, "path"), text(entry, "id"), version.asLong(), schema)
    }
    require(sources.map(_.name).distinct.size == sources.size && sources.map(_.path).distinct.size == sources.size)
    Some(Snapshot(query, text(parsed, "settings"), sources.sortBy(_.name)))
  } catch { case NonFatal(_) => None }

  def isRefreshTag(tag: String): Boolean = tag.startsWith(Prefix) && decode(tag.drop(Prefix.length)).isDefined

  def at(log: DeltaLog, version: Long): Option[Snapshot] = try {
    def commit(atVersion: Long): Option[Seq[Action]] = {
      val file = new Path(log.logPath, f"$atVersion%020d.json")
      try Some(log.store.read(file, log.newDeltaHadoopConf()).map(Action.fromJson))
      catch {
        case _: FileNotFoundException =>
          // A coordinated commit may be visible through Delta before its canonical JSON is backfilled.
          log
            .getChanges(atVersion, failOnDataLoss = true)
            .take(1)
            .toSeq
            .headOption
            .filter(_._1 == atVersion)
            .map(_._2)
      }
    }

    def tag(actions: Seq[Action]): Option[Snapshot] = actions
      .collectFirst { case info: CommitInfo => info }
      .filter(info =>
        info.operation == "WRITE" && DeltaCommitClassifier.isReplace(info.operation, info.operationParameters)
      )
      .flatMap(_.userMetadata)
      .filter(_.startsWith(Prefix))
      .flatMap(value => decode(value.drop(Prefix.length)))

    def layoutOnly(actions: Seq[Action]): Boolean =
      !actions.exists {
        case _: AddCDCFile | _: Metadata | _: Protocol => true
        case file: AddFile                             => file.dataChange
        case file: RemoveFile                          => file.dataChange
        case _                                         => false
      } && DeltaCommitClassifier.classifyCommit(actions) == BatchVerdict.Noop

    var candidate = version
    while (candidate > 0L) {
      val actions = commit(candidate).getOrElse(return None)
      val witness = tag(actions)
      if (witness.nonEmpty) return witness
      if (!layoutOnly(actions)) return None
      candidate -= 1L
    }
    if (candidate == 0L)
      commit(0L)
        .filter(_.exists {
          case info: CommitInfo => info.operation == "CREATE TABLE AS SELECT"
          case _                => false
        })
        .flatMap(_.collectFirst { case metadata: Metadata => metadata })
        .flatMap(_.configuration.get(Property))
        .flatMap(decode)
    else None
  } catch { case NonFatal(_) => None }
}
