package org.openivm.spark.common

import org.apache.spark.sql.{AnalysisException, SparkSession}
import org.apache.spark.sql.types.StructType

import scala.util.Try
import scala.util.control.NonFatal

/**
 * [[ChangePropagation]] implementation that delegates to the existing
 * [[StagingCatalog]] / [[StagingDeltaView]] machinery written by the DML
 * interceptor.  All semantics of the pre-trait code path are preserved
 * verbatim — this class is a pure forwarding shim.
 */
final class InterceptChangePropagation extends ChangePropagation {

  override def mode: ChangeFeedMode = ChangeFeedMode.Intercept

  override val requiresDmlInterception: Boolean = true
  override val requiresMvCdf: Boolean           = false

  // DML interception sees the writes a session runs on catalog tables, never the writes to a table read by path.
  override def validateSources(spark: SparkSession, sources: Seq[String]): Unit = {
    val byPath = sources.distinct.filter(PathInputs.isName)
    if (byPath.nonEmpty)
      throw new AnalysisException(
        "_LEGACY_ERROR_TEMP_2273",
        Map(
          "message" -> (s"openivm-spark: changeFeed.mode = 'intercept' cannot capture the writes to a Delta table " +
            s"read by path: ${byPath.map(PathInputs.display).mkString(", ")}. Such an input is maintained from its " +
            "own Delta log, which cannot serve this definition. Declare REFRESH POLICY FULL, or set " +
            "spark.openivm.changeFeed.mode = 'cdf' and enable the input's change data feed.")
        )
      )
  }

  override def currentWatermarks(spark: SparkSession, sources: Seq[String]): Map[String, ChangeWatermark] =
    StagingCatalog.currentWatermarks(spark, sources).map { case (src, ts) =>
      src -> ChangeWatermark.TxnTs(ts)
    }

  override def collectChanges(
      spark: SparkSession,
      viewName: String,
      sources: Seq[String],
      persisted: Map[String, ChangeWatermark]
  ): Seq[ChangeBatch] = {
    val deltas = StagingCatalog.collectForView(spark, viewName, sources, persisted)
    deltas
      .groupBy(_.baseTable)
      .toSeq
      .map { case (baseTable, tableDeltas) =>
        val maxTs = tableDeltas.map(_.txnTs.getTime).max
        StagingChangeBatch(
          baseTable = baseTable,
          deltas = tableDeltas,
          endWatermark = ChangeWatermark.TxnTs(new java.sql.Timestamp(maxTs))
        )
      }
  }

  override def buildSourceDeltaViewSql(
      sourceTable: String,
      sourceSchema: StructType,
      batches: Seq[ChangeBatch]
  ): String = StagingDeltaView.buildSourceDeltaViewSql(sourceTable, sourceSchema, stagedDeltas(batches))

  private def stagedDeltas(batches: Seq[ChangeBatch]): Seq[StagingDelta] =
    batches.flatMap {
      case StagingChangeBatch(_, ds, _) => ds
      case other =>
        throw new IllegalStateException(
          s"InterceptChangePropagation cannot render batch of type ${other.getClass.getName}"
        )
    }

  private def stagedColumns(spark: SparkSession, path: String): Option[Set[String]] =
    if (StagingDeltaView.CachedViewDeltaRef.decode(path).nonEmpty) None
    else Try(spark.read.format("delta").load(path).schema.fieldNames.toSet).toOption

  override def registerSourceDeltaView(
      spark: SparkSession,
      sourceTable: String,
      sourceSchema: StructType,
      batches: Seq[ChangeBatch],
      readColumns: Option[Set[String]]
  ): String = {
    val sql =
      try super.registerSourceDeltaView(spark, sourceTable, sourceSchema, batches, readColumns)
      catch {
        // A delta staged before a column was added or renamed lacks it. Only a column the view does not read
        // may read as NULL there; a missing read column still fails.
        case missing: AnalysisException if readColumns.nonEmpty =>
          val aligned = StagingDeltaView.buildSourceDeltaViewSql(
            sourceTable,
            sourceSchema,
            stagedDeltas(batches),
            path =>
              stagedColumns(spark, path).fold(Set.empty[String])(staged =>
                sourceSchema.fieldNames.toSet -- staged -- readColumns.get
              )
          )
          try spark.sql(aligned)
          catch { case NonFatal(retry) => missing.addSuppressed(retry); throw missing }
          aligned
      }
    MvProjectionSource.projectionView(spark, sourceTable).foreach { view =>
      val name = StagingDeltaView.deltaViewName(sourceTable)
      MvProjectionSource
        .project(
          spark.table(name),
          sourceSchema,
          Seq("openivm_multiplicity", "openivm_timestamp"),
          PublicOutputNames.of(view.desc.properties)
        )
        .createOrReplaceTempView(name)
    }
    sql
  }

  override def markConsumed(spark: SparkSession, viewName: String, batches: Seq[ChangeBatch]): Unit =
    StagingCatalog.markConsumed(spark, viewName, InterceptChangePropagation.consumedPaths(batches))

  override def pruneConsumed(spark: SparkSession, viewsByTable: Map[String, Seq[String]]): Unit =
    StagingCatalog.pruneFullyConsumed(spark, viewsByTable)

  override def removeForBaseTable(spark: SparkSession, baseTable: String): Unit =
    StagingCatalog.removeForBaseTable(spark, baseTable)
}

object InterceptChangePropagation {
  private[common] def consumedPaths(batches: Seq[ChangeBatch]): Seq[String] =
    batches.flatMap {
      case StagingChangeBatch(_, ds, _) => ds.map(_.stagingPath)
      case _                            => Seq.empty
    }
}
