package org.openivm.spark.commands

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.node.ObjectNode
import org.apache.spark.sql.delta.Snapshot
import org.apache.spark.sql.types.StringType
import org.openivm.spark.common.DeltaSourceChanges

import java.time.LocalDate
import java.time.format.DateTimeFormatter
import scala.collection.JavaConverters._
import scala.util.Try

private[commands] final case class RetainedProjectionDays(
    column: String,
    seed: Long,
    acceptedHigh: String,
    skipped: Set[String],
    unknown: Boolean = false
) {
  import RetainedProjectionDays._

  def advance(change: Option[DeltaSourceChanges.Plan]): Option[RetainedProjectionDays] = change match {
    case None                                   => Some(this)
    case Some(plan) if plan.overwrites.nonEmpty => None
    case Some(plan) =>
      for {
        appends <- plan.acceptedAppendFiles
        days    <- values(appends.map(_.partitionValues), column)
      } yield {
        val touched = plan.skippedPartitions.flatMap(values(_, column))
        val all     = skipped ++ touched.toSeq.flatten
        copy(
          acceptedHigh = (days :+ acceptedHigh).max,
          skipped = if (all.size <= MaxDays) all else Set.empty,
          unknown = unknown || touched.isEmpty || all.size > MaxDays
        )
      }
  }

  def record(node: ObjectNode): Unit = {
    val proof = node.putObject(Property)
    proof.put("column", column)
    proof.put("seed_version", seed)
    proof.put("accepted_high", acceptedHigh)
    proof.put("unknown_skips", unknown)
    val days = proof.putArray("skipped_days")
    skipped.toSeq.sorted.foreach(days.add)
  }
}

private[commands] object RetainedProjectionDays {
  val Property        = "retained_day_proof"
  private val MaxDays = 4096

  private def valid(day: String): Boolean =
    day != null && day.matches("[0-9]{8}") &&
      Try(LocalDate.parse(day, DateTimeFormatter.BASIC_ISO_DATE)).isSuccess

  def values(partitions: Seq[Map[String, String]], column: String): Option[Vector[String]] = {
    val days = partitions.map(_.get(column))
    if (days.forall(_.exists(valid))) Some(days.flatten.toVector) else None
  }

  def capture(snapshot: Snapshot): Option[RetainedProjectionDays] = {
    val fields = snapshot.metadata.partitionSchema.fields
    if (
      fields.length != 1 || fields.head.dataType != StringType ||
      snapshot.metadata.configuration.getOrElse("delta.columnMapping.mode", "none") != "none"
    ) None
    else {
      val files = snapshot.allFiles.take(MaxDays + 1)
      if (files.length > MaxDays) None
      else
        values(files.toSeq.map(_.partitionValues), fields.head.name)
          .map(days => RetainedProjectionDays(fields.head.name, snapshot.version, (days :+ "00000000").max, Set.empty))
    }
  }

  def recorded(node: JsonNode): Option[RetainedProjectionDays] = Option(node.get(Property)).map { proof =>
    require(
      proof.path("column").isTextual && proof.path("seed_version").isIntegralNumber &&
        proof.path("accepted_high").isTextual && proof.path("skipped_days").isArray &&
        proof.path("unknown_skips").isBoolean,
      "Invalid retained day proof"
    )
    val days = proof.get("skipped_days").elements().asScala.map(_.asText()).toSet
    val high = proof.get("accepted_high").asText()
    require(
      days.size <= MaxDays && days.forall(valid) && (high == "00000000" || valid(high)),
      "Invalid retained day domain"
    )
    val seed = proof.get("seed_version").asLong()
    require(
      seed >= node.path("baseline_version").asLong() && seed <= node.path("version").asLong(),
      "Retained day proof predates its input baseline"
    )
    RetainedProjectionDays(proof.get("column").asText(), seed, high, days, proof.get("unknown_skips").asBoolean())
  }
}
