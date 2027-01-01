package org.openivm.spark.common

import io.delta.tables.DeltaTable
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.parser.CatalystSqlParser
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.functions.{
  array,
  array_contains,
  coalesce,
  col,
  concat,
  greatest,
  lit,
  map_concat,
  map_filter,
  map_from_arrays,
  not,
  substring,
  when
}
import org.apache.spark.sql.types._
import org.apache.spark.sql.{Column, DataFrame, Row, SparkSession}
import org.openivm.spark.telemetry.metrics.OpenIvmMetrics

import scala.jdk.CollectionConverters._

/** Delta-backed authoritative MV catalog for multi-driver deployments. */
private[common] object DeltaMvCatalogBackend extends MvCatalogBackend with DeltaRetrySupport {

  override def withDeltaRetry[T](operation: => T): T =
    RetryPolicy.DeltaCatalogConflicts.executeWithRetryCallback((_, _) =>
      OpenIvmMetrics.recordCatalogRetry("mv_catalog")
    )(operation)

  private val Name                    = "name"
  private val QuerySql                = "query_sql"
  private val RefreshType             = "refresh_type"
  private val RefreshTypeName         = "refresh_type_name"
  private val LastVersion             = "last_version"
  private val SourceTables            = "source_tables"
  private val SourceSchemaFingerprint = "source_schema_fingerprint"
  private val Location                = "location"
  private val CreatedAt               = "created_at"
  private val Properties              = "properties"

  private val schema = StructType(
    Seq(
      StructField(Name, StringType, nullable = false),
      StructField(QuerySql, StringType, nullable = false),
      StructField(RefreshType, IntegerType, nullable = false),
      StructField(RefreshTypeName, StringType, nullable = false),
      StructField(LastVersion, LongType, nullable = false),
      StructField(SourceTables, ArrayType(StringType, containsNull = false), nullable = false),
      StructField(SourceSchemaFingerprint, StringType, nullable = false),
      StructField(Location, StringType, nullable = false),
      StructField(CreatedAt, TimestampType, nullable = false),
      StructField(Properties, MapType(StringType, StringType, valueContainsNull = false), nullable = false)
    )
  )

  private def path(spark: SparkSession): String = FeatureGate.catalogPath(spark).stripSuffix("/") + "/mv_metadata"

  /** The catalog's rows at its latest committed version, read from that version's files under the session's file
    * settings. Each read gets a relation of its own, so Spark never answers it with rows another query cached: a
    * lenient read may have cached them without a view.
    */
  private[common] def committedRows(spark: SparkSession): DataFrame = {
    val log      = DeltaLog.forTable(spark, new org.apache.hadoop.fs.Path(path(spark)))
    val snapshot = log.update()
    // A path without a committed version has no rows to cache; keep Delta's own error for it.
    if (snapshot.version < 0L) spark.read.format("delta").load(path(spark))
    else log.createDataFrame(snapshot, snapshot.allFiles.collect().toList, isStreaming = false)
  }

  private def serializedName(id: TableIdentifier): String =
    id.database.fold(id.identifier)(db => s"$db.${id.identifier}")

  private def singleRow(spark: SparkSession, meta: MvMetadata) = {
    val row = Row(
      serializedName(meta.name),
      meta.querySql,
      meta.refreshType,
      meta.refreshTypeName,
      meta.lastVersion,
      meta.sourceTables,
      meta.sourceSchemaFingerprint,
      meta.location,
      meta.createdAt,
      meta.properties
    )
    spark.createDataFrame(spark.sparkContext.parallelize(Seq(row), 1), schema)
  }

  private def decode(row: Row): MvMetadata =
    MvMetadata(
      name = CatalystSqlParser.parseTableIdentifier(row.getAs[String](Name)),
      querySql = row.getAs[String](QuerySql),
      refreshType = row.getAs[Int](RefreshType),
      refreshTypeName = row.getAs[String](RefreshTypeName),
      lastVersion = row.getAs[Long](LastVersion),
      sourceTables = row.getSeq[String](row.fieldIndex(SourceTables)).toSeq,
      sourceSchemaFingerprint = row.getAs[String](SourceSchemaFingerprint),
      location = row.getAs[String](Location),
      createdAt = row.getAs[java.sql.Timestamp](CreatedAt),
      properties = row.getJavaMap[String, String](row.fieldIndex(Properties)).asScala.toMap
    ).restoreInputCatalog

  override def ensureTables(spark: SparkSession): Unit = OpenIvmMetrics.time("catalog.mv_catalog.ensure_tables") {
    withDeltaRetry {
      DeltaPathTable.createIfAbsent(spark, path(spark), schema, Name)
    }
  }

  override def upsert(spark: SparkSession, meta: MvMetadata): Unit = OpenIvmMetrics.time("catalog.mv_catalog.upsert") {
    withDeltaRetry {
      ensureTables(spark)
      val incoming     = singleRow(spark, meta)
      val expectedName = serializedName(meta.name)
      val merge = DeltaTable
        .forPath(spark, path(spark))
        .as("target")
        .merge(
          incoming.as("incoming"),
          col(s"target.$Name") === lit(expectedName) && col(s"target.$Name") === col(s"incoming.$Name")
        )
        .whenMatched()
        .updateAll()
        .whenNotMatched()
        .insertAll()
      TempViewSql.withSafeMerge(spark)(merge.execute())
    }
  }

  override def lookup(spark: SparkSession, name: TableIdentifier): Option[MvMetadata] = {
    ensureTables(spark)
    committedRows(spark)
      .filter(col(Name) === lit(serializedName(name)))
      .take(1)
      .headOption
      .map(decode)
  }

  override def lookupReadOnly(spark: SparkSession, name: TableIdentifier): Option[MvMetadata] = {
    val catalogPath = new org.apache.hadoop.fs.Path(path(spark))
    val fs          = catalogPath.getFileSystem(spark.sessionState.newHadoopConf())
    if (!fs.exists(catalogPath)) None
    else {
      val rows = committedRows(spark)
        .filter(col(Name) === lit(serializedName(name)))
        .take(2)
      if (rows.length > 1)
        throw new IllegalStateException(s"Duplicate MV registration for ${serializedName(name)}")
      rows.headOption.map { row =>
        if (row.anyNull) throw new IllegalStateException(s"Incomplete MV registration for ${serializedName(name)}")
        decode(row)
      }
    }
  }

  override def list(spark: SparkSession): Seq[MvMetadata] = {
    ensureTables(spark)
    committedRows(spark).orderBy(col(Name)).collect().toSeq.map(decode)
  }

  override def listReadOnly(spark: SparkSession): Seq[MvMetadata] = {
    val catalogPath = new org.apache.hadoop.fs.Path(path(spark))
    if (!catalogPath.getFileSystem(spark.sessionState.newHadoopConf()).exists(catalogPath)) Nil
    else committedRows(spark).orderBy(col(Name)).collect().toSeq.map(decode)
  }

  def generationUnregistered(spark: SparkSession, generation: String): Boolean =
    committedRows(spark).collect().forall { row =>
      require(!row.anyNull, "Incomplete MV registration in the Delta catalog")
      MvCatalog.hasDifferentGeneration(decode(row), generation)
    }

  override def viewsForSource(spark: SparkSession, table: String): Seq[MvMetadata] = {
    ensureTables(spark)
    committedRows(spark)
      .filter(array_contains(col(SourceTables), table))
      .orderBy(col(Name))
      .collect()
      .toSeq
      .map(decode)
  }

  override def advance(spark: SparkSession, name: TableIdentifier, newVersion: Long): Unit = OpenIvmMetrics.time(
    "catalog.mv_catalog.advance"
  ) {
    withDeltaRetry {
      ensureTables(spark)
      DeltaTable
        .forPath(spark, path(spark))
        .update(
          col(Name) === lit(serializedName(name)) && col(LastVersion) < lit(newVersion),
          Map(LastVersion -> lit(newVersion))
        )
    }
  }

  /** Commits the refresh witness together with the advance. Concurrent finalizations in this JVM share one Delta
    * commit through [[DeltaGroupCommit]]; each row keeps its own `last_version <= newVersion` condition and token.
    */
  private[common] def advanceWithInterceptWitness(
      spark: SparkSession,
      name: TableIdentifier,
      newVersion: Long,
      token: String
  ): Unit =
    DeltaGroupCommit
      .forPath[CatalogAdvance](path(spark))
      .submitRecovering(CatalogAdvance(name, newVersion, Seq.empty, Some(token)))(advanceOne(spark, _))(
        advanceBatch(spark, _)
      )(recoverWitness(spark, _))

  /** After a failed batch, re-applies the guarded single advance unless this row already carries the batch's token. */
  private def recoverWitness(spark: SparkSession, request: CatalogAdvance): Unit = {
    val token = request.witness.get
    val committed = committedRows(spark)
      .filter(col(Name) === lit(request.name))
      .select(col(LastVersion), col(Properties).getItem(StagingCatalog.CompletedRefreshTokenKey))
      .collect()
      .exists(row => row.getLong(0) >= request.newVersion && row.getString(1) == token)
    if (!committed) advanceOne(spark, request)
  }

  private final case class CatalogAdvance(
      id: TableIdentifier,
      newVersion: Long,
      entries: Seq[(String, Long)],
      witness: Option[String] = None,
      set: Seq[(String, String)] = Seq.empty
  ) {
    val name: String = serializedName(id)

    // Properties set with an advance belong to the cursors it moves, so they apply at the recorded version too.
    def advancing: Column =
      col(Name) === lit(name) &&
        (if (witness.isDefined || set.nonEmpty) col(LastVersion) <= lit(newVersion)
         else col(LastVersion) < lit(newVersion))

    def properties: Column = {
      val updated     = if (set.isEmpty) col(Properties) else withProperties(col(Properties), set)
      val watermarked = if (entries.isEmpty) updated else withCdfWatermarks(updated, entries)
      witness.fold(watermarked)(withWitness(watermarked, _))
    }
  }

  private def withProperties(properties: Column, set: Seq[(String, String)]): Column = {
    val keys = array(set.map { case (key, _) => lit(key) }: _*)
    map_concat(
      map_filter(properties, (key, _) => not(array_contains(keys, key))),
      map_from_arrays(keys, array(set.map { case (_, value) => lit(value) }: _*))
    )
  }

  private def withWitness(properties: Column, token: String): Column = {
    val key = StagingCatalog.CompletedRefreshTokenKey
    map_concat(
      map_filter(properties, (existingKey, _) => existingKey =!= lit(key)),
      map_from_arrays(array(lit(key)), array(lit(token)))
    )
  }

  private def withCdfWatermarks(properties: Column, entries: Seq[(String, Long)]): Column = {
    val keys = array(entries.map { case (key, _) => lit(key) }: _*)
    val values = array(entries.map { case (key, version) =>
      val existing = properties.getItem(key)
      val previous = when(existing.startsWith("v:"), substring(existing, 3, 20).cast("long"))
        .otherwise(lit(Long.MinValue))
      coalesce(
        concat(lit("v:"), greatest(previous, lit(version)).cast("string")),
        lit(ChangeWatermark.DeltaVersion(version).encode)
      )
    }: _*)
    val retained = map_filter(properties, (key, _) => not(array_contains(keys, key)))
    map_concat(retained, map_from_arrays(keys, values))
  }

  private def advanceOne(spark: SparkSession, request: CatalogAdvance): Unit =
    if (request.entries.isEmpty && request.witness.isEmpty && request.set.isEmpty)
      advance(spark, request.id, request.newVersion)
    else if (request.witness.isDefined)
      OpenIvmMetrics.time("catalog.mv_catalog.advance")(updateOne(spark, request))
    else updateOne(spark, request)

  private def updateOne(spark: SparkSession, request: CatalogAdvance): Unit =
    withDeltaRetry {
      ensureTables(spark)
      DeltaTable
        .forPath(spark, path(spark))
        .update(request.advancing, Map(LastVersion -> lit(request.newVersion), Properties -> request.properties))
    }

  /** One Delta UPDATE that applies each request's single-view advance to its own row (rows are keyed by name).
    *
    * The condition names only `name` partitions, so Delta rewrites those rows in one pass instead of first scanning
    * them for matches. The per-row advance condition moves into the assignments: a row whose stored version is not
    * older keeps its values.
    */
  private def advanceBatch(spark: SparkSession, requests: Seq[CatalogAdvance]): Unit =
    if (requests.map(_.name).distinct.size != requests.size) requests.foreach(advanceOne(spark, _))
    else
      OpenIvmMetrics.time("catalog.mv_catalog.advance_batch") {
        withDeltaRetry {
          ensureTables(spark)
          def byName(value: CatalogAdvance => Column, otherwise: Column): Column =
            requests.tail
              .foldLeft(when(requests.head.advancing, value(requests.head))) { (acc, r) =>
                acc.when(r.advancing, value(r))
              }
              .otherwise(otherwise)
          DeltaTable
            .forPath(spark, path(spark))
            .update(
              col(Name).isin(requests.map(_.name): _*),
              Map(
                LastVersion -> byName(r => lit(r.newVersion), col(LastVersion)),
                Properties  -> byName(_.properties, col(Properties))
              )
            )
        }
      }

  override def advanceWithCdfWatermarks(
      spark: SparkSession,
      name: TableIdentifier,
      newVersion: Long,
      watermarks: Map[String, Long],
      properties: Map[String, String]
  ): Unit = {
    val entries = watermarks.toSeq
      .map { case (source, version) =>
        s"${MvMetadata.WatermarkKeyPrefix}$source" -> version
      }
      .sortBy(_._1)
    DeltaGroupCommit
      .forPath[CatalogAdvance](path(spark))
      .submit(CatalogAdvance(name, newVersion, entries, set = properties.toSeq.sortBy(_._1)))(advanceOne(spark, _))(
        advanceBatch(spark, _)
      )
  }

  override def updateProperties(
      spark: SparkSession,
      name: TableIdentifier,
      properties: Map[String, String]
  ): Unit = OpenIvmMetrics.time("catalog.mv_catalog.update_properties") {
    withDeltaRetry {
      ensureTables(spark)
      val updateSchema = StructType(
        Seq(
          StructField(Name, StringType, nullable = false),
          StructField(Properties, MapType(StringType, StringType, valueContainsNull = false), nullable = false)
        )
      )
      val incoming = spark.createDataFrame(
        spark.sparkContext.parallelize(Seq(Row(serializedName(name), properties)), 1),
        updateSchema
      )
      val merge = DeltaTable
        .forPath(spark, path(spark))
        .as("target")
        .merge(incoming.as("incoming"), col(s"target.$Name") === col(s"incoming.$Name"))
        .whenMatched()
        .update(Map(Properties -> col(s"incoming.$Properties")))
      TempViewSql.withSafeMerge(spark)(merge.execute())
    }
  }

  override def replaceSchemaFingerprint(
      spark: SparkSession,
      name: TableIdentifier,
      from: String,
      to: String,
      properties: Map[String, String]
  ): Unit =
    OpenIvmMetrics.time("catalog.mv_catalog.replace_schema_fingerprint") {
      withDeltaRetry {
        lookup(spark, name).filter(_.sourceSchemaFingerprint == from).foreach { stored =>
          val updateSchema = StructType(
            Seq(
              StructField(Name, StringType, nullable = false),
              StructField(SourceSchemaFingerprint, StringType, nullable = false),
              StructField(Properties, MapType(StringType, StringType, valueContainsNull = false), nullable = false)
            )
          )
          val updated = MvMetadata.withCompileCacheFingerprint(stored.properties, from, to) ++ properties
          val incoming = spark.createDataFrame(
            spark.sparkContext.parallelize(Seq(Row(serializedName(name), to, updated)), 1),
            updateSchema
          )
          val merge = DeltaTable
            .forPath(spark, path(spark))
            .as("target")
            .merge(
              incoming.as("incoming"),
              col(s"target.$Name") === col(s"incoming.$Name") && col(s"target.$SourceSchemaFingerprint") === lit(from)
            )
            .whenMatched()
            .update(
              Map(
                SourceSchemaFingerprint -> col(s"incoming.$SourceSchemaFingerprint"),
                Properties              -> col(s"incoming.$Properties")
              )
            )
          TempViewSql.withSafeMerge(spark)(merge.execute())
        }
      }
    }

  override def remove(spark: SparkSession, name: TableIdentifier): Unit =
    OpenIvmMetrics.time("catalog.mv_catalog.remove") {
      withDeltaRetry {
        ensureTables(spark)
        DeltaTable.forPath(spark, path(spark)).delete(col(Name) === lit(serializedName(name)))
      }
    }
}
