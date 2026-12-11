package org.openivm.spark.commands

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.functions.{col, when}
import org.apache.spark.sql.types.{LongType, StructField, StructType}
import org.openivm.spark.common.{
  CdfChangeAvailability,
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
      requested: Seq[String]
  ): Option[DataFrame] = try {
    if (
      previousVersion < 0L || currentVersion <= previousVersion || requested.isEmpty ||
      requested.distinct.size != requested.size || requested.exists(_.equalsIgnoreCase(Weight))
    ) return None
    val before = FullRefreshInputWitness.at(log, previousVersion).getOrElse(return None)
    val after  = FullRefreshInputWitness.at(log, currentVersion).getOrElse(return None)
    val hash   = RewriteLineage.sha256Utf8(originalSql)
    if (
      before.queryDigest != hash || after.queryDigest != hash || before.settings != after.settings ||
      after.settings != FullSourceSnapshot.settings(spark)
    ) return None
    if (before.sources.map(_.name).toSet != sources.toSet || after.sources.map(_.name).toSet != sources.toSet)
      return None

    val plan     = spark.sql(originalSql).queryExecution.analyzed
    val resolver = spark.sessionState.conf.resolver
    val sourceOf = WindowRefreshSources.resolve(spark, sources).getOrElse(return None)
    val layout   = ClockedUnionInputs.analyze(plan, sourceOf).getOrElse(return None)
    if (layout.arms.flatMap(_.sources).toSet != sources.toSet) return None
    val selected = requested.map { name =>
      val matches = plan.output.zipWithIndex.filter { case (attr, _) => resolver(attr.name, name) }
      if (matches.size != 1 || !CdfNetChangeGrouping.lossless(matches.head._1.dataType)) return None
      matches.head
    }
    if (
      selected.map(_._2).distinct.size != selected.size ||
      layout.arms.exists(arm => selected.exists { case (_, index) => arm.clocks(index) }) ||
      layout.names.exists(resolver(_, Weight))
    ) return None

    val from = before.sources.map(input => input.name -> input).toMap
    val changes = after.sources.flatMap { end =>
      val start = from(end.name)
      if (start.tableId != end.tableId || start.path != end.path || start.version > end.version) return None
      if (start.version == end.version) None
      else {
        val logical   = spark.table(end.name)
        val sourceLog = DeltaTableVersion.deltaLogFromPlan(logical.queryExecution.analyzed).getOrElse(return None)
        if (normalize(sourceLog.dataPath.toString) != normalize(end.path)) return None
        val firstMetadata = sourceLog.getSnapshotAt(start.version).metadata
        val lastMetadata  = sourceLog.getSnapshotAt(end.version).metadata
        if (
          firstMetadata.id != end.tableId || lastMetadata.id != end.tableId ||
          firstMetadata.schemaString != lastMetadata.schemaString ||
          CdfChangeAvailability.unavailableReason(spark, end.path, start.version, end.version).isDefined
        ) return None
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
        .getOrElse(return None)
      val named = signed.toDF((layout.names :+ Weight): _*)
      named.select(
        (selected.zip(requested).map { case ((attr, _), output) => named.col(quote(attr.name)).as(output) } :+
          named.col(Weight).cast(LongType).as(Weight)): _*
      )
    }
    val schema = StructType(selected.zip(requested).map { case ((attr, _), output) =>
      StructField(output, attr.dataType, attr.nullable, attr.metadata)
    } :+ StructField(Weight, LongType, nullable = false))
    Some(
      frames.reduceOption(_.unionByName(_)).getOrElse(spark.createDataFrame(spark.sparkContext.emptyRDD[Row], schema))
    )
  } catch { case NonFatal(_) => None }

  private def normalize(path: String): String = new Path(path).toUri.normalize().toString.stripSuffix("/")
  private def quote(name: String): String     = s"`${name.replace("`", "``")}`"
}
