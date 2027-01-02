package org.openivm.spark.streaming

import org.openivm.spark.common.SparkRelease

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SparkSession
import org.openivm.spark.common.DeltaTableVersion
import org.openivm.spark.insights.OpenIvmInsightsContract

import java.util.{Base64, UUID}
import scala.util.Try

/** The legacy generation digest treats its nonce as opaque. Embed the CREATE writer in that nonce so a cold
  * finisher can recover the original identity from Delta without trusting a filename or process-local state.
  */
private[spark] object MaterializedCreateWriter {
  private val json   = new ObjectMapper()
  private val prefix = "writer1."

  private def identity(spark: SparkSession) = {
    val sc = spark.sparkContext
    val (source, run) = Seq(OpenIvmInsightsContract.RunIdProperty, "spark.jobGroup.id", "spark.sql.execution.id")
      .flatMap(k => Option(sc.getLocalProperty(k)).filter(_.trim.nonEmpty).map(k -> _))
      .headOption
      .getOrElse("operationId" -> UUID.randomUUID().toString)
    json
      .createObjectNode()
      .put("applicationId", sc.applicationId)
      .put("runIdSource", source)
      .put("runId", run)
      .put("sparkVersion", SparkRelease(spark.version))
  }

  def nonce(spark: SparkSession): String = {
    val uuid     = UUID.randomUUID().toString
    val envelope = identity(spark).put("createId", uuid)
    prefix + Base64.getUrlEncoder.withoutPadding.encodeToString(json.writeValueAsBytes(envelope))
  }

  def companion(receipt: Path): Path = new Path(receipt.getParent, s"writer-v1-${receipt.getName}")

  def record(
      spark: SparkSession,
      receipt: Path,
      path: String,
      digest: String,
      nonce: String,
      generation: Option[(String, Long)]
  ): Unit = if (nonce.startsWith(prefix)) {
    val origin = json.readTree(Base64.getUrlDecoder.decode(nonce.substring(prefix.length)))
    val attestation = json
      .createObjectNode()
      .put("formatVersion", 1)
      .put("dataPath", path)
      .put("digest", digest)
      .put("nonce", nonce)
    attestation.set[JsonNode]("creator", origin)
    attestation.set[JsonNode]("publisher", identity(spark))
    generation.foreach { case (id, version) => attestation.put("deltaTableId", id).put("deltaVersion", version) }
    val dest  = companion(receipt)
    val bytes = json.writeValueAsBytes(attestation)
    val fs    = dest.getFileSystem(spark.sessionState.newHadoopConf())
    if (fs.exists(dest)) StreamingTableMetadata.writeReplacingAtomically(spark, dest, bytes)
    else StreamingTableMetadata.writeNewAtomically(fs, dest, bytes)
  }

  /** Read-only, conservative selection: a later Delta version is not the requested generation cut. */
  def publishedBy(
      spark: SparkSession,
      path: String,
      binding: String,
      deltaId: String,
      version: Long,
      applicationId: String,
      runIdSource: String,
      runId: String
  ): Boolean = Try {
    val normalized = StreamingTableMetadata.normalizePath(spark, path)
    val index      = StreamingTableMetadata.resetIndexPath(spark, normalized)
    val receipt    = new Path(index.getParent, s"create-${index.getName}")
    val file       = companion(receipt)
    val fs         = file.getFileSystem(spark.sessionState.newHadoopConf())
    val snapshot   = DeltaTableVersion.requireSnapshot(spark, path)
    val nonce      = snapshot.metadata.configuration(StreamingDependencyWitness.CreateKey)
    val initial    = StreamingTableDefinition.sha256(s"$binding\n$nonce")
    val digest     = StreamingTableDefinition.sha256(s"$initial\n$deltaId")
    snapshot.metadata.id == deltaId && snapshot.version == version && nonce.startsWith(prefix) &&
    fs.getFileStatus(receipt).getLen == 64 && StreamingTableMetadata.readText(fs, receipt) == digest && {
      val proof     = json.readTree(StreamingTableMetadata.readText(fs, file))
      val publisher = proof.path("publisher")
      proof
        .path("formatVersion")
        .isIntegralNumber && proof.path("formatVersion").bigIntegerValue() == java.math.BigInteger.ONE &&
      proof.path("dataPath").textValue() == normalized && proof.path("digest").textValue() == digest &&
      proof.path("nonce").textValue() == nonce && proof.path("deltaTableId").textValue() == deltaId &&
      proof
        .path("deltaVersion")
        .isIntegralNumber && proof.path("deltaVersion").bigIntegerValue() == java.math.BigInteger.valueOf(version) &&
      proof.path("creator") == json.readTree(Base64.getUrlDecoder.decode(nonce.substring(prefix.length))) &&
      Seq("applicationId" -> applicationId, "runIdSource" -> runIdSource, "runId" -> runId).forall {
        case (key, value) =>
          value != null && value.nonEmpty && publisher.path(key).textValue() == value
      }
    }
  }.getOrElse(false)
}
