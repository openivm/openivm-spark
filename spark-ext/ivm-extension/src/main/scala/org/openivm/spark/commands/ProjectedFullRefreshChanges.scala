package org.openivm.spark.commands

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.functions.{col, when}
import org.apache.spark.sql.types.{LongType, StructField, StructType}
import org.openivm.spark.common.{
  CdfChangeAvailability,
  DeltaCommitSummaries,
  DeltaTableVersion,
  FullRefreshInputWitness,
  MvProjectionSource,
  RewriteLineage
}

import scala.util.control.NonFatal

private[commands] object ProjectedFullRefreshChanges {
  val Weight = "openivm_multiplicity"

  /** A signed bag on the requested columns, for consumers that ignore all forwarded clocks. */
  def read(
      spark: SparkSession,
      log: DeltaLog,
      originalSql: String,
      sources: Seq[String],
      previousVersion: Long,
      currentVersion: Long,
      requested: Seq[String],
      maxScanBytes: Long = Long.MaxValue
  ): Either[String, DataFrame] = try {
    if (
      previousVersion < 0L || currentVersion <= previousVersion || requested.isEmpty ||
      requested.distinct.size != requested.size || requested.exists(_.equalsIgnoreCase(Weight))
    ) return Left("invalid_range")
    val before = FullRefreshInputWitness.at(log, previousVersion).getOrElse(return Left("previous_witness"))
    val after  = FullRefreshInputWitness.at(log, currentVersion).getOrElse(return Left("current_witness"))
    if (before.sources.exists(_.schemaDigest.isEmpty)) return Left("previous_witness")
    if (after.sources.exists(_.schemaDigest.isEmpty)) return Left("current_witness")
    val hash = RewriteLineage.sha256Utf8(originalSql)
    if (
      before.queryDigest != hash || after.queryDigest != hash || before.settings != after.settings ||
      after.settings != FullSourceSnapshot.settings(spark)
    ) return Left("producer_signature")
    if (before.sources.map(_.name).toSet != sources.toSet || after.sources.map(_.name).toSet != sources.toSet)
      return Left("producer_sources")

    val plan     = spark.sql(originalSql).queryExecution.analyzed
    val resolver = spark.sessionState.conf.resolver
    val sourceOf = WindowRefreshSources.resolve(spark, sources).getOrElse(return Left("producer_sources"))
    // A witness records the snapshots read by the producer. Prove the projection is replayable here.
    val layout = ClockedUnionInputs.analyze(plan, sourceOf).getOrElse(return Left("producer_plan"))
    if (layout.arms.flatMap(_.sources).toSet != sources.toSet) return Left("producer_sources")
    val selected = requested.map { name =>
      val matches = plan.output.zipWithIndex.filter { case (attr, _) => resolver(attr.name, name) }
      if (matches.size != 1 || !CdfNetChangeGrouping.lossless(matches.head._1.dataType)) return Left("projected_column")
      matches.head
    }
    if (
      selected.map(_._2).distinct.size != selected.size ||
      layout.arms.exists(arm => selected.exists { case (_, index) => arm.clocks(index) }) ||
      layout.names.exists(resolver(_, Weight))
    ) return Left("projected_clock_or_weight")

    var scanBytes = BigInt(0)
    val from      = before.sources.map(input => input.name -> input).toMap
    val changes = after.sources.flatMap { end =>
      val start = from(end.name)
      if (start.tableId != end.tableId || start.path != end.path || start.version > end.version)
        return Left("source_identity")
      val logical = spark.table(end.name)
      val sourceLog =
        DeltaTableVersion.deltaLogFromPlan(logical.queryExecution.analyzed).getOrElse(return Left("source_log"))
      if (normalize(sourceLog.dataPath.toString) != normalize(end.path)) return Left("source_identity")
      val current = sourceLog.update()
      if (
        current.metadata.id != end.tableId || current.version < end.version ||
        start.schemaDigest != end.schemaDigest ||
        !end.schemaDigest.contains(FullRefreshInputWitness.schemaDigest(current.metadata))
      ) return Left("source_schema")
      if (start.version == end.version) None
      else {
        val range = DeltaCommitSummaries.range(sourceLog, end.tableId, start.version + 1L, end.version)
        if (range.size.toLong != end.version - start.version || range.exists(_._2.changeFeedBytes.isEmpty))
          return Left("cdf_size_unknown")
        scanBytes += range.iterator.map(entry => BigInt(entry._2.changeFeedBytes.get)).sum
        if (scanBytes > maxScanBytes) return Left("cdf_exceeds_snapshot")
        if (CdfChangeAvailability.unavailableReason(spark, end.path, start.version, end.version).isDefined)
          return Left("cdf_unavailable")
        val options = Map(
          "readChangeFeed"  -> "true",
          "startingVersion" -> (start.version + 1L).toString,
          "endingVersion"   -> end.version.toString
        )
        val sourceRows = MvProjectionSource
          .readProjection(spark, logical, options)
          .getOrElse(spark.read.format("delta").options(options).load(end.path))
        val kind     = col("_change_type")
        val positive = kind.isin("insert", "update_postimage")
        val negative = kind.isin("delete", "update_preimage")
        Some(end.name -> sourceRows.where(positive || negative).withColumn(Weight, when(positive, 1L).otherwise(-1L)))
      }
    }.toMap
    val frames = layout.arms.filter(_.sources.exists(changes.contains)).map { arm =>
      val signed = AppendOnlyProjection
        .signedProjection(
          spark,
          arm.payload,
          arm.sources.toSeq,
          requireLosslessInput = false,
          boundRows = Some(changes)
        )
        .getOrElse(return Left("signed_projection"))
      val named = signed.toDF((layout.names :+ Weight): _*)
      named.select(
        (selected.zip(requested).map { case ((attr, _), output) => named.col(quote(attr.name)).as(output) } :+
          named.col(Weight).cast(LongType).as(Weight)): _*
      )
    }
    val schema = StructType(selected.zip(requested).map { case ((attr, _), output) =>
      StructField(output, attr.dataType, attr.nullable, attr.metadata)
    } :+ StructField(Weight, LongType, nullable = false))
    Right(
      frames.reduceOption(_.unionByName(_)).getOrElse(spark.createDataFrame(spark.sparkContext.emptyRDD[Row], schema))
    )
  } catch { case NonFatal(error) => Left(s"cdf_${error.getClass.getSimpleName}") }

  private def normalize(path: String): String = new Path(path).toUri.normalize().toString.stripSuffix("/")
  private def quote(name: String): String     = s"`${name.replace("`", "``")}`"
}
