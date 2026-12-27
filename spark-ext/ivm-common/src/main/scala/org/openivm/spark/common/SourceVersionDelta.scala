package org.openivm.spark.common

import org.apache.spark.sql.delta.actions.Metadata
import org.apache.spark.sql.functions.{col, current_timestamp, lit, when}
import org.apache.spark.sql.types.{ArrayType, DataType, IntegerType, MapType, StructType, TimestampType}
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.storage.StorageLevel
import org.slf4j.LoggerFactory

import scala.util.control.NonFatal

/** Builds the exact signed source delta between two immutable Delta snapshots. */
object SourceVersionDelta {

  private val log = LoggerFactory.getLogger(getClass)

  /** The schema of `batch.baseTable` at its start version. Both endpoints must give the columns in `read` the
    * structure they have in `expectedSchema`; columns nothing reads and comments may differ. A source whose read
    * columns are unknown must keep the structure of every column. With known read columns, only the columns both
    * endpoints share are returned, so a bag diff or change feed of them reads at either version.
    */
  def validate(
      spark: SparkSession,
      batch: SourceVersionChangeBatch,
      expectedSchema: StructType,
      read: Option[Set[String]] = None,
      startRows: Option[DataFrame] = None
  ): StructType = {
    val latest = DeltaTableVersion.requireLatest(spark, batch.baseTable)
    if (batch.startVersionInclusive < 0L || batch.endVersionInclusive < 0L)
      throw new IllegalArgumentException(s"Delta source versions must be non-negative for '${batch.baseTable}'")
    if (batch.endVersionInclusive < batch.startVersionInclusive)
      throw new IllegalArgumentException(
        s"Delta source '${batch.baseTable}' cannot move backwards from " +
          s"${batch.startVersionInclusive} to ${batch.endVersionInclusive}"
      )
    if (batch.endVersionInclusive > latest)
      throw new IllegalArgumentException(
        s"Delta source '${batch.baseTable}' has latest version $latest, " +
          s"so requested version ${batch.endVersionInclusive} does not exist"
      )

    val oldSchema = startRows.fold(schemaAt(spark, batch.baseTable, batch.startVersionInclusive))(_.schema)
    val newSchema = schemaAt(spark, batch.baseTable, batch.endVersionInclusive)
    if (!MvCatalog.sameReadStructure(oldSchema, newSchema, read))
      throw new IllegalStateException(
        s"Delta source '${batch.baseTable}' changes schema between versions " +
          s"${batch.startVersionInclusive} and ${batch.endVersionInclusive}; " +
          "source repinning requires identical endpoint schemas"
      )
    if (!MvCatalog.sameReadStructure(oldSchema, expectedSchema, read))
      throw new IllegalStateException(
        s"Delta source '${batch.baseTable}' snapshot schema does not match the materialized view's persisted schema"
      )
    if (read.isEmpty) oldSchema
    else StructType(oldSchema.fields.filter(field => newSchema.fieldNames.contains(field.name)))
  }

  /** The schema `source` had at `version`, from its Delta log. A Delta 3.2 time-travel table read keeps the live
    * schema. A public MV projection keeps its own read.
    */
  def schemaAt(spark: SparkSession, source: String, version: Long): StructType =
    DeltaTableVersion
      .registeredDeltaLogOption(spark, source)
      .fold(snapshot(spark, source, version).schema)(log => DeltaTableVersion.schemaAt(spark, log, version))

  /** `startRows`, when given, are the source's rows at the start version, which the caller read itself. */
  def registerSourceDeltaView(
      spark: SparkSession,
      batch: SourceVersionChangeBatch,
      sourceSchema: StructType,
      read: Option[Set[String]] = None,
      startRows: Option[DataFrame] = None
  ): String = {
    validate(spark, batch, sourceSchema, read, startRows)
    // The bounded CDF has no rows for the values a dropped and re-added column now reads. A column no view reads
    // keeps the bounded CDF.
    val remapped = remappedColumns(spark, batch).filter(name => read.forall(_.exists(_.equalsIgnoreCase(name))))
    if (remapped.nonEmpty)
      log.info(
        s"[openivm-mv] '${batch.baseTable}' columns ${remapped.toSeq.sorted.mkString(", ")} changed physical " +
          s"identity in ${batch.startVersionInclusive}->${batch.endVersionInclusive}; using exact EXCEPT ALL bag diff"
      )
    if (remapped.isEmpty && CdfChangePropagation.tableHasCdf(spark, batch.baseTable)) {
      try registerCdfView(spark, batch, sourceSchema)
      catch {
        case NonFatal(cdfError) if supportsBagDiff(sourceSchema) =>
          val detail = Option(cdfError.getMessage).getOrElse("").replace('\n', ' ').replace('\r', ' ')
          log.info(
            s"[openivm-mv] bounded CDF read failed for '${batch.baseTable}' " +
              s"${batch.startVersionInclusive}->${batch.endVersionInclusive}; using exact EXCEPT ALL bag diff " +
              s"(${cdfError.getClass.getSimpleName}: $detail)"
          )
          registerBagDiffView(spark, batch, sourceSchema, startRows)
        case NonFatal(cdfError) =>
          throw new IllegalStateException(
            s"Cannot advance '${batch.baseTable}' from version ${batch.startVersionInclusive} to " +
              s"${batch.endVersionInclusive}: bounded CDF is unavailable and the source schema contains a MAP or VARIANT, " +
              "which Spark cannot compare with EXCEPT ALL for an exact bag diff",
            cdfError
          )
      }
    } else if (supportsBagDiff(sourceSchema)) {
      registerBagDiffView(spark, batch, sourceSchema, startRows)
    } else if (remapped.nonEmpty) {
      throw new IllegalStateException(
        s"Cannot advance '${batch.baseTable}' from version ${batch.startVersionInclusive} to " +
          s"${batch.endVersionInclusive}: columns ${remapped.toSeq.sorted.mkString(", ")} changed physical identity, " +
          "so its bounded CDF does not describe their values, and the source schema contains a MAP or VARIANT, which Spark " +
          "cannot compare with EXCEPT ALL for an exact bag diff"
      )
    } else {
      throw new IllegalStateException(
        s"Cannot advance '${batch.baseTable}' from version ${batch.startVersionInclusive} to " +
          s"${batch.endVersionInclusive}: Delta CDF is disabled and the source schema contains a MAP or VARIANT, " +
          "which Spark cannot compare with EXCEPT ALL for an exact bag diff"
      )
    }
  }

  // Only a metadata commit can change a column's physical identity. An unreadable log keeps the CDF read and
  // its exact bag-diff fallback.
  private def remappedColumns(spark: SparkSession, batch: SourceVersionChangeBatch): Set[String] =
    if (batch.startVersionInclusive >= batch.endVersionInclusive) Set.empty
    else
      DeltaTableVersion.deltaLogOption(spark, batch.baseTable).fold(Set.empty[String]) { deltaLog =>
        try {
          val changes = deltaLog
            .getChanges(batch.startVersionInclusive + 1L, failOnDataLoss = false)
            .takeWhile(_._1 <= batch.endVersionInclusive)
            .flatMap(_._2.collect { case metadata: Metadata => metadata })
            .toVector
          if (changes.isEmpty) Set.empty
          else
            SourceColumnIdentity.changed(
              deltaLog.getSnapshotAt(batch.startVersionInclusive).metadata.schema,
              changes.last.schema
            )
        } catch { case NonFatal(_) => Set.empty }
      }

  def buildBagDiffSql(batch: SourceVersionChangeBatch, sourceSchema: StructType): String = {
    val source    = quoteMultipart(batch.baseTable)
    val viewName  = quoteIdent(StagingDeltaView.deltaViewName(batch.baseTable))
    val columns   = sourceSchema.fieldNames.map(quoteIdent)
    val colList   = columns.mkString(", ")
    val oldRows   = s"SELECT $colList FROM $source VERSION AS OF ${batch.startVersionInclusive}"
    val newRows   = s"SELECT $colList FROM $source VERSION AS OF ${batch.endVersionInclusive}"
    val retracted = s"$oldRows\nEXCEPT ALL\n$newRows"
    val added     = s"$newRows\nEXCEPT ALL\n$oldRows"
    s"""CREATE OR REPLACE TEMP VIEW $viewName AS
       |SELECT $colList,
       |       CURRENT_TIMESTAMP() AS `openivm_timestamp`,
       |       CAST(-1 AS INT) AS `openivm_multiplicity`
       |FROM ($retracted) `openivm_repin_old`
       |UNION ALL
       |SELECT $colList,
       |       CURRENT_TIMESTAMP() AS `openivm_timestamp`,
       |       CAST(1 AS INT) AS `openivm_multiplicity`
       |FROM ($added) `openivm_repin_new`""".stripMargin
  }

  /** Whether Spark's set operations, such as `EXCEPT ALL`, can compare values of `dataType`: they reject maps and
    * variants at any depth.
    */
  def setComparable(dataType: DataType): Boolean = dataType match {
    case _: MapType         => false
    case array: ArrayType   => setComparable(array.elementType)
    case struct: StructType => struct.fields.forall(field => setComparable(field.dataType))
    case other              => other.typeName != "variant"
  }

  def supportsBagDiff(schema: StructType): Boolean = schema.fields.forall(field => setComparable(field.dataType))

  private def registerCdfView(
      spark: SparkSession,
      batch: SourceVersionChangeBatch,
      sourceSchema: StructType
  ): String = {
    val from = batch.startVersionInclusive + 1L
    val raw = MvProjectionSource
      .read(
        spark,
        batch.baseTable,
        Map(
          "readChangeFeed"  -> "true",
          "startingVersion" -> from.toString,
          "endingVersion"   -> batch.endVersionInclusive.toString
        )
      )
      .filter(col("_change_type").isin("insert", "delete", "update_preimage", "update_postimage"))

    val sourceColumns = sourceSchema.fieldNames.map(name => col(quoteIdent(name)))
    val outputColumns = sourceColumns ++ Seq(
      col("_commit_timestamp").cast(TimestampType).as("openivm_timestamp"),
      when(col("_change_type").isin("insert", "update_postimage"), lit(1))
        .otherwise(lit(-1))
        .cast(IntegerType)
        .as("openivm_multiplicity")
    )
    val viewName = StagingDeltaView.deltaViewName(batch.baseTable)
    raw.select(outputColumns.toIndexedSeq: _*).createOrReplaceTempView(viewName)
    try {
      spark.catalog.cacheTable(viewName, StorageLevel.DISK_ONLY)
      val rows = spark.table(viewName).count()
      s"/* materialized bounded Delta CDF ${batch.baseTable} versions " +
        s"$from..${batch.endVersionInclusive}, rows=$rows */"
    } catch {
      case NonFatal(error) =>
        try spark.catalog.uncacheTable(viewName)
        catch { case _: Throwable => () }
        try spark.catalog.dropTempView(viewName)
        catch { case _: Throwable => () }
        throw error
    }
  }

  private def registerBagDiffView(
      spark: SparkSession,
      batch: SourceVersionChangeBatch,
      sourceSchema: StructType,
      startRows: Option[DataFrame]
  ): String = {
    if (startRows.nonEmpty || MvProjectionSource.isProjection(spark, batch.baseTable)) {
      val oldRows = startRows.getOrElse(snapshot(spark, batch.baseTable, batch.startVersionInclusive))
      val newRows = snapshot(spark, batch.baseTable, batch.endVersionInclusive)
      def signed(rows: DataFrame, sign: Int): DataFrame =
        rows
          .withColumn("openivm_timestamp", current_timestamp())
          .withColumn("openivm_multiplicity", lit(sign).cast(IntegerType))
      signed(oldRows.exceptAll(newRows), -1)
        .unionAll(signed(newRows.exceptAll(oldRows), 1))
        .createOrReplaceTempView(StagingDeltaView.deltaViewName(batch.baseTable))
      return s"/* exact public-projection bag diff ${batch.baseTable} " +
        s"${batch.startVersionInclusive}..${batch.endVersionInclusive} */"
    }
    val sql = buildBagDiffSql(batch, sourceSchema)
    TempViewSql.execute(spark, sql)
    sql
  }

  private def snapshot(spark: SparkSession, source: String, version: Long): DataFrame =
    MvProjectionSource.read(spark, source, Map("versionAsOf" -> version.toString))

  private def quoteMultipart(name: String): String =
    name.split("\\.").map(quoteIdent).mkString(".")

  private def quoteIdent(name: String): String =
    s"`${name.replace("`", "``")}`"
}
