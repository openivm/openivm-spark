package org.openivm.spark.commands

import java.util.{Locale, UUID}

import org.apache.hadoop.fs.Path
import org.apache.spark.internal.Logging
import org.apache.spark.sql.{AnalysisException, Column, DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.{DeltaLog, DeltaOperations, Snapshot}
import org.apache.spark.sql.delta.actions.SetTransaction
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.apache.spark.sql.functions.{col, lit, sum, when}
import org.apache.spark.sql.openivm.SparkSessionAccess
import org.apache.spark.sql.types.{ArrayType, DataType, MapType, StructField, StructType}
import org.openivm.spark.common.{
  DeltaCommitClassifier,
  DeltaTableVersion,
  LakehouseRoots,
  MvCatalog,
  MvMetadata,
  MvProjectionSource
}

import scala.util.control.NonFatal

/** A plain Delta table that the engine keeps equal to a materialized view's public rows, for readers that can't read a
  * Spark view, such as a SQL endpoint, Direct Lake or another lakehouse through a shortcut. The view names it in
  * [[Property]]. Every statement that publishes a version of the view then writes the served table once, under the
  * view's locks: only the rows whose count changed, read from the view's change feed or, when that can't be read, from
  * a diff of the two tables. The commit carries a Delta transaction marker that records the version of the view the
  * table holds, so a retried write is skipped and a later statement knows how far behind the table is. A change of the
  * view's public schema overwrites the table in place, keeping its Delta table ID.
  */
private[commands] object ServedTable extends Logging {

  /** The view property that names its served table, as `[catalog.][schema.]table` beside the view. */
  val Property = "openivm.servedTable"

  /** The error class of a statement whose view published a version that its served table could not take. */
  val LaggingErrorClass = "MATERIALIZED_VIEW_SERVED_TABLE_LAGGING"

  /** The error class of a served table a view may not declare. */
  val RefusedErrorClass = "MATERIALIZED_VIEW_SERVED_TABLE_REFUSED"

  /** The view published, but its served table still holds an earlier version. The next refresh of the view brings the
    * table up to date first.
    */
  final class Lagging(message: String, cause: Throwable)
      extends IllegalStateException(s"$LaggingErrorClass: $message", cause)

  // A marker packs the view's published version with a count of writes at that version.
  private val CountBits  = 20
  private val CountMask  = (1L << CountBits) - 1L
  private val MarkerApp  = "openivm.served."
  private val OpColumn   = "__openivm_served_op"
  private val NetColumn  = "__openivm_served_net"
  private val Hidden     = "openivm_"
  private val FeedFields = Set("_change_type", "_commit_version", "_commit_timestamp")

  private def refused(message: String): AnalysisException =
    new AnalysisException("_LEGACY_ERROR_TEMP_2273", Map("message" -> s"$RefusedErrorClass: $message"))

  private def quote(name: String): String = "`" + name.replace("`", "``") + "`"

  private def sqlName(id: TableIdentifier): String =
    (id.catalog.toSeq ++ id.database.toSeq :+ id.table).map(quote).mkString(".")

  // `parts` of a table name, in `home`'s catalog and schema unless they name their own; None past three parts.
  private def identifier(parts: Seq[String], home: TableIdentifier): Option[TableIdentifier] = parts match {
    case Seq(table)                    => Some(TableIdentifier(table, home.database, home.catalog))
    case Seq(database, table)          => Some(TableIdentifier(table, Some(database), home.catalog))
    case Seq(catalog, database, table) => Some(TableIdentifier(table, Some(database), Some(catalog)))
    case _                             => None
  }

  /** The served table `properties` declare for `view`, in the view's catalog and schema unless it names its own. */
  def declared(spark: SparkSession, view: TableIdentifier, properties: Map[String, String]): Option[TableIdentifier] =
    properties.get(Property).map(_.trim).filter(_.nonEmpty).map { raw =>
      val parts =
        try spark.sessionState.sqlParser.parseMultipartIdentifier(raw)
        catch { case NonFatal(e) => throw refused(s"$Property '$raw' is not a table name: ${e.getMessage}") }
      identifier(parts, MvCatalog.qualifiedName(spark, view)).getOrElse(
        throw refused(s"$Property '$raw' names a table in another lakehouse; a served table lives beside its view")
      )
    }

  /** Whether `properties` declare another served table than `meta`'s view has. */
  def changed(properties: Map[String, String], meta: MvMetadata): Boolean = {
    def stated(from: Map[String, String]) = from.get(Property).map(_.trim).filter(_.nonEmpty)
    stated(properties) != stated(meta.properties)
  }

  private def same(spark: SparkSession, a: TableIdentifier, b: TableIdentifier): Boolean = {
    def catalog(id: TableIdentifier) = id.catalog.getOrElse(spark.catalog.currentCatalog()).toLowerCase(Locale.ROOT)
    a.table.equalsIgnoreCase(b.table) &&
    a.database.map(_.toLowerCase(Locale.ROOT)) == b.database.map(_.toLowerCase(Locale.ROOT)) &&
    catalog(a) == catalog(b)
  }

  /** Whether a bag of rows of `dataType` can be compared for equality, which a served table without a key needs. */
  private def comparable(dataType: DataType): Boolean = dataType match {
    case _: MapType         => false
    case array: ArrayType   => comparable(array.elementType)
    case struct: StructType => struct.fields.forall(field => comparable(field.dataType))
    case other if other.typeName.equalsIgnoreCase("variant") => false
    case _                                                   => true
  }

  private def visible(field: StructField): Boolean = !field.name.toLowerCase(Locale.ROOT).startsWith(Hidden)

  /** Refuses, before anything changes, a served table `properties` declare for `view` that the engine could not keep:
    * the view itself or its backing table, another materialized view, a view or a non-Delta table, a table in another
    * catalog or lakehouse, one of the view's sources, a table another view serves, or a bag of rows it can't compare
    * without a declared unique key. A declaration that `view` already has is not checked again.
    */
  def requireDeclarable(
      spark: SparkSession,
      view: TableIdentifier,
      properties: Map[String, String],
      queryText: String
  ): Unit = declared(spark, view, properties)
    .filterNot(_ => MvCatalog.lookupForRelation(spark, view).exists(meta => !changed(properties, meta)))
    .foreach { served =>
      val home = MvCatalog.qualifiedName(spark, view)
      val name = sqlName(served)
      if (same(spark, served, home) || same(spark, served, home.copy(table = s"${home.table}__ivm_data")))
        throw refused(s"$name is the materialized view ${sqlName(home)} itself; name a separate table")
      if (
        !served.catalog
          .getOrElse(spark.catalog.currentCatalog())
          .equalsIgnoreCase(
            home.catalog.getOrElse(spark.catalog.currentCatalog())
          )
      )
        throw refused(s"$name is in another catalog than ${sqlName(home)}; a served table lives beside its view")
      if (MvCatalog.lookupForRelation(spark, served).isDefined)
        throw refused(s"$name is a materialized view; a served table is a plain Delta table")
      if (MvCatalog.relationExists(spark, name) && DeltaTableVersion.registeredDeltaLogOption(spark, name).isEmpty)
        throw refused(s"$name exists and is not a Delta table; drop it or name another table")
      (LakehouseRoots.ofObject(spark, served), LakehouseRoots.ofObject(spark, home)) match {
        case (Some(a), Some(b))
            if LakehouseRoots
              .differentOnOneLake(a, b)
              .getOrElse(!a.stripSuffix("/").equalsIgnoreCase(b.stripSuffix("/"))) =>
          throw refused(s"$name is in another lakehouse than ${sqlName(home)}; a served table lives beside its view")
        case _ => ()
      }
      val analyzed = spark.sql(queryText).queryExecution.analyzed
      val sources  = MvCommandHelper.collectSourceSchemas(analyzed)._1
      val read = sources.flatMap(source =>
        scala.util
          .Try(spark.sessionState.sqlParser.parseMultipartIdentifier(source))
          .toOption
          .flatMap(identifier(_, home))
      )
      if (read.exists(same(spark, _, served)))
        throw refused(s"$name is a source of ${sqlName(home)}; a served table can't feed its own view")
      MvCatalog
        .list(spark)
        .find(other =>
          !same(spark, MvCatalog.qualifiedName(spark, other.name), home) &&
            scala.util
              .Try(declared(spark, other.name, other.properties))
              .toOption
              .flatten
              .exists(same(spark, _, served))
        )
        .foreach(other => throw refused(s"$name already serves ${sqlName(other.name)}; a table serves one view"))
      val keyed = properties.contains(MvColumnContract.UniqueKeyProperty)
      val rows  = StructType(analyzed.schema.fields.filter(visible))
      if (!keyed) rows.fields.find(field => !comparable(field.dataType)).foreach { field =>
        throw refused(
          s"column ${quote(field.name)} of ${sqlName(home)} has type ${field.dataType.sql}, which a served table " +
            s"can't compare between rows; declare a unique key in ${MvColumnContract.UniqueKeyProperty}"
        )
      }
    }

  /** Records the served table `properties` declare on `meta`'s view, or removes its declaration, without touching either
    * table: a new one is checked first (see [[requireDeclarable]]). The next statement that publishes the view, or
    * [[maintain]], brings the table up to date.
    */
  def redeclare(spark: SparkSession, meta: MvMetadata, properties: Map[String, String]): Unit =
    if (changed(properties, meta)) {
      requireDeclarable(spark, meta.name, properties, meta.querySql)
      val wanted = properties.get(Property).map(_.trim).filter(_.nonEmpty)
      MvCatalog.updateProperties(spark, meta.name, (meta.properties - Property) ++ wanted.map(Property -> _))
    }

  /** [[maintain]], with a failure returned rather than thrown, so the statement can first finish publishing the view. */
  def afterPublish(spark: SparkSession, view: TableIdentifier): Option[Throwable] =
    try {
      maintain(spark, view)
      None
    } catch { case NonFatal(failure) => Some(failure) }

  /** Brings the served table of the view `view` names up to the view's published version, if it declares one. Call it
    * under the view's locks. A failure throws [[Lagging]].
    */
  def maintain(spark: SparkSession, view: TableIdentifier): Unit =
    MvCatalog.lookupForRelation(spark, view).foreach { meta =>
      declared(spark, meta.name, meta.properties).foreach { served =>
        val start = System.nanoTime()
        val outcome =
          try SparkSessionAccess.withIsolatedSession(spark)(write(_, meta, served))
          catch {
            case NonFatal(failure) =>
              val lagging = s"view=${sqlName(meta.name)} served=${sqlName(served)} path=lagging to=${meta.lastVersion}"
              RefreshProfile.appendActiveStep("served_table", lagging, (System.nanoTime() - start) / 1000000L)
              throw new Lagging(
                s"${sqlName(meta.name)} published version ${meta.lastVersion}, but its served table " +
                  s"${sqlName(served)} could not take it (${failure.getMessage}). The next REFRESH of " +
                  s"${sqlName(meta.name)} brings the served table up to date first.",
                failure
              )
          }
        val detail = s"view=${sqlName(meta.name)} served=${sqlName(served)} $outcome"
        RefreshProfile.appendActiveStep("served_table", detail, (System.nanoTime() - start) / 1000000L)
        logInfo(s"[openivm-mv] served_table $detail")
      }
    }

  private final case class Marker(appId: String, value: Long, updated: Long) {
    def version: Long = value >>> CountBits
  }

  // The markers of a view are under its own application ID, or a later epoch of it.
  private def owns(base: String, appId: String): Boolean = appId == base || appId.startsWith(base + ".")

  // The marker of the newest epoch this view wrote: an epoch starts when the table was found ahead of the view.
  private def marker(snapshot: Snapshot, base: String): Option[Marker] =
    snapshot.setTransactions
      .filter(txn => owns(base, txn.appId))
      .map(txn => Marker(txn.appId, txn.version, txn.lastUpdated.getOrElse(0L)))
      .sortBy(m => (m.updated, m.value))
      .lastOption

  // The newest marker in the last commits through `latest`, with the commit that wrote it. A table only this view writes
  // has it in its newest commit, or just behind the maintenance that followed it.
  private def recentMarker(log: DeltaLog, latest: Long, base: String): Option[(Marker, Long)] = {
    var upper  = latest
    var widths = List(1L, 3L, 12L)
    while (upper >= 0L && widths.nonEmpty) {
      val lower = math.max(0L, upper - widths.head + 1L)
      val found = log
        .getChanges(lower, failOnDataLoss = false)
        .takeWhile(_._1 <= upper)
        .flatMap { case (commit, actions) =>
          actions.collect {
            case txn: SetTransaction if owns(base, txn.appId) =>
              Marker(txn.appId, txn.version, txn.lastUpdated.getOrElse(0L)) -> commit
          }
        }
        .toList
        .lastOption
      if (found.nonEmpty) return found
      upper = lower - 1L
      widths = widths.tail
    }
    None
  }

  // The commit that wrote `marker`, searched backwards from `latest` in growing windows.
  private def commitOf(log: DeltaLog, marker: Marker, latest: Long): Option[Long] = {
    var upper = latest
    var width = 8L
    while (upper >= 0L) {
      val lower = math.max(0L, upper - width + 1L)
      val found = log
        .getChanges(lower, failOnDataLoss = false)
        .takeWhile(_._1 <= upper)
        .collect {
          case (version, actions) if actions.exists {
                case txn: SetTransaction => txn.appId == marker.appId && txn.version == marker.value
                case _                   => false
              } =>
            version
        }
        .toList
        .lastOption
      if (found.nonEmpty) return found
      if (lower == 0L) return None
      upper = lower - 1L
      width *= 2L
    }
    None
  }

  private def publicRows(spark: SparkSession, meta: MvMetadata): DataFrame = {
    val view = MvCommandHelper.sqlIdent(meta.name)
    val rows =
      if (!meta.usesBackingDataTable && !MvProjectionSource.isProjection(spark, view))
        spark.read.format("delta").option("versionAsOf", meta.lastVersion).load(meta.location)
      else spark.table(view)
    rows.select(rows.schema.fields.filter(visible).map(field => col(quote(field.name))).toSeq: _*)
  }

  // The view's public change rows after `from` through its published version, or None when they can't be read as rows:
  // a view over a backing table that is not a row-local projection (HAVING, Top-K).
  private def feed(spark: SparkSession, meta: MvMetadata, from: Long, columns: Seq[String]): Option[DataFrame] = {
    val view = MvCommandHelper.sqlIdent(meta.name)
    val options = Map(
      "readChangeFeed"  -> "true",
      "startingVersion" -> (from + 1L).toString,
      "endingVersion"   -> meta.lastVersion.toString
    )
    val rows =
      if (MvProjectionSource.isProjection(spark, view)) Some(MvProjectionSource.read(spark, view, options))
      else if (meta.usesBackingDataTable) None
      else Some(spark.read.format("delta").options(options).load(meta.location))
    rows.map(_.select((columns :+ "_change_type").map(name => col(quote(name))): _*))
  }

  private def nullSafe(left: String, right: String, columns: Seq[String]): Column =
    columns.map(name => col(s"$left.${quote(name)}") <=> col(s"$right.${quote(name)}")).reduce(_ && _)

  // A change feed the served table could not read, such as a range log cleanup or VACUUM removed, is logged and repaired.
  private def unreadable(meta: MvMetadata, served: TableIdentifier, from: Long, failure: Throwable): String = {
    logWarning(
      s"[openivm-mv] served_table view=${sqlName(meta.name)} served=${sqlName(served)} could not read the view's " +
        s"change feed after version $from through ${meta.lastVersion}; comparing the tables instead",
      failure
    )
    "feed_failed"
  }

  private def sameSchema(stored: StructType, public: StructType): Boolean =
    stored.length == public.length && stored.fields.zip(public.fields).forall { case (s, p) =>
      s.name.equalsIgnoreCase(p.name) && s.dataType.catalogString == p.dataType.catalogString &&
      (s.nullable || !p.nullable)
    }

  /** Writes `served` once to hold `meta`'s public rows at its published version, and describes what it did. */
  private def write(spark: SparkSession, meta: MvMetadata, served: TableIdentifier): String = {
    val version = meta.lastVersion
    require(version < (1L << (63 - CountBits)), s"Version $version of ${sqlName(meta.name)} is too large to mark")
    val viewLog = DeltaLog.forTable(spark, new Path(meta.location))
    // A Delta table keeps its ID, so the snapshot the view's statement left names it.
    val viewSnapshot = Option(viewLog.unsafeVolatileSnapshot).filter(_.version >= 0L).getOrElse(viewLog.update())
    val base         = MarkerApp + viewSnapshot.metadata.id
    val name         = sqlName(served)
    val log          = DeltaTableVersion.registeredDeltaLogOption(spark, name)
    if (log.isEmpty) {
      if (MvCatalog.relationExists(spark, name))
        throw refused(s"$name exists and is not a Delta table; drop it or name another table")
      publicRows(spark, meta).write
        .format("delta")
        .option("txnAppId", base)
        .option("txnVersion", (version << CountBits) | 1L)
        .saveAsTable(name)
      return s"path=create to=$version"
    }
    val servedLog = log.get
    val snapshot  = servedLog.update()
    val (recorded, at) = recentMarker(servedLog, snapshot.version, base) match {
      case Some((found, commit)) => (Some(found), Some(commit))
      case None =>
        val found = marker(snapshot, base)
        (found, found.flatMap(commitOf(servedLog, _, snapshot.version)))
    }
    // A marker at a later version than the view's starts a new epoch, so Delta doesn't skip the repair as a replay.
    val (appId, next) = recorded match {
      case Some(m) if m.version > version => (s"$base.${System.currentTimeMillis()}", (version << CountBits) | 1L)
      case Some(m) if m.version == version =>
        require((m.value & CountMask) < CountMask, s"$name was written too often at version $version")
        (m.appId, m.value + 1L)
      case Some(m) => (m.appId, (version << CountBits) | 1L)
      case None    => (base, (version << CountBits) | 1L)
    }
    val from  = recorded.map(_.version)
    val holds = at.exists(DeltaCommitClassifier.unchangedSuffixStart(servedLog, _, snapshot.version).isDefined)
    if (holds && from.contains(version)) return s"path=noop to=$version"
    val public  = publicRows(spark, meta)
    val columns = public.schema.fieldNames.toSeq
    val path    = servedLog.dataPath.toString
    if (!sameSchema(snapshot.schema, public.schema)) {
      public.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .option("txnAppId", appId)
        .option("txnVersion", next)
        .save(path)
      return s"path=overwrite from=${from.getOrElse(-1L)} to=$version"
    }
    val key    = MvColumnContract.verifiedKey(meta.properties).filter(_.nonEmpty)
    val keys   = key.toSeq.flatten.map(c => col(quote(c)))
    val stored = spark.read.format("delta").load(path).select(columns.map(c => col(quote(c))): _*)
    val types  = public.schema.fields.map(field => field.name -> field.dataType).toMap
    // Rows with a column a set operation can't compare are found by their key alone.
    val groupable = columns.forall(c => comparable(types(c)))
    val incremental: Either[String, DataFrame] =
      if (from.isEmpty) Left("adopted")
      else if (from.exists(_ > version)) Left("ahead")
      else if (!holds) Left("changed")
      else
        try feed(spark, meta, from.get, columns).toRight("no_feed")
        catch { case NonFatal(failure) => Left(unreadable(meta, served, from.get, failure)) }
    // Each row whose count changed, with the change, or else the keys of the rows that changed: from the view's change
    // feed when the table held its last version unchanged, else from the difference of the two tables. A row deleted
    // and written again unchanged, as a rebuild or a recomputed partition does, nets out.
    def fromFeed(rows: DataFrame): DataFrame =
      if (!groupable) rows.select(keys: _*).distinct()
      else
        rows
          .groupBy(columns.map(c => col(quote(c))): _*)
          .agg(sum(when(col("_change_type").isin("insert", "update_postimage"), 1L).otherwise(-1L)).as(NetColumn))
          .where(col(NetColumn) =!= 0L)
    def repaired: DataFrame =
      if (!groupable) stored.select(keys: _*).unionByName(public.select(keys: _*)).distinct()
      else
        public
          .exceptAll(stored)
          .withColumn(NetColumn, lit(1L))
          .unionByName(stored.exceptAll(public).withColumn(NetColumn, lit(-1L)))
    // The repair names why the change feed couldn't be used: an adopted or ahead table, another writer's commit, a view
    // whose public rows aren't a row-local projection of a change feed, or a feed that couldn't be read.
    val started = System.nanoTime()
    val (changed, route) = incremental
      .flatMap { rows =>
        try Right(fromFeed(rows).localCheckpoint(eager = true))
        catch { case NonFatal(failure) => Left(unreadable(meta, served, from.get, failure)) }
      }
      .fold(why => repaired.localCheckpoint(eager = true) -> s"repair why=$why", _ -> "incremental")
    val changesMs = (System.nanoTime() - started) / 1000000L
    if (changed.isEmpty) {
      servedLog
        .startTransaction(None, None)
        .commit(Seq(SetTransaction(appId, next, Some(System.currentTimeMillis()))), DeltaOperations.ManualUpdate)
      return s"path=$route from=${from.getOrElse(-1L)} to=$version rows=0 changes_ms=$changesMs"
    }
    def tombstones(gone: DataFrame, key: Seq[String]): DataFrame =
      gone.select(columns.map { c =>
        if (key.exists(_.equalsIgnoreCase(c))) col(quote(c)) else lit(null).cast(types(c)).as(c)
      }: _*)
    // A unique key's new row is the one row of the key that gained a count, so the change alone builds the source.
    // Otherwise the view's rows of the changed values or keys are read once.
    val source = key match {
      case Some(k) if groupable =>
        val upserts = changed.where(col(NetColumn) > 0L).drop(NetColumn)
        val gone = changed
          .where(col(NetColumn) < 0L)
          .select(keys: _*)
          .distinct()
          .as("a")
          .join(upserts.as("p"), nullSafe("a", "p", k), "left_anti")
        upserts.withColumn(OpColumn, lit("u")).unionByName(tombstones(gone, k).withColumn(OpColumn, lit("x")))
      case Some(k) =>
        val upserts = public.as("p").join(changed.as("a"), nullSafe("p", "a", k), "left_semi")
        val gone    = changed.as("a").join(public.as("p"), nullSafe("a", "p", k), "left_anti")
        upserts
          .withColumn(OpColumn, lit("u"))
          .unionByName(tombstones(gone, k).withColumn(OpColumn, lit("x")))
          .localCheckpoint(eager = true)
      case None =>
        val values  = changed.drop(NetColumn).distinct()
        val inserts = public.as("p").join(values.as("a"), nullSafe("p", "a", columns), "left_semi")
        values
          .withColumn(OpColumn, lit("d"))
          .unionByName(inserts.withColumn(OpColumn, lit("i")))
          .localCheckpoint(eager = true)
    }
    val sourceView = s"openivm_served_${UUID.randomUUID().toString.replace("-", "")}"
    val op         = s"s.${quote(OpColumn)}"
    val inserted   = columns.map(quote).mkString(", ")
    val values     = columns.map(c => s"s.${quote(c)}").mkString(", ")
    val merge = key match {
      case Some(k) =>
        val rest     = columns.filterNot(c => k.exists(_.equalsIgnoreCase(c)))
        val compared = rest.forall(c => comparable(types(c)))
        val differs =
          if (rest.isEmpty || !compared) ""
          else " AND NOT (" + rest.map(c => s"t.${quote(c)} <=> s.${quote(c)}").mkString(" AND ") + ")"
        val update =
          if (rest.isEmpty) ""
          else
            s" WHEN MATCHED AND $op = 'u'$differs THEN UPDATE SET " +
              rest.map(c => s"t.${quote(c)} = s.${quote(c)}").mkString(", ")
        s"MERGE INTO $name AS t USING $sourceView AS s ON " +
          k.map(c => s"t.${quote(c)} <=> s.${quote(c)}").mkString(" AND ") +
          s" WHEN MATCHED AND $op = 'x' THEN DELETE$update" +
          s" WHEN NOT MATCHED AND $op = 'u' THEN INSERT ($inserted) VALUES ($values)"
      case None =>
        s"MERGE INTO $name AS t USING $sourceView AS s ON $op = 'd' AND " +
          columns.map(c => s"t.${quote(c)} <=> s.${quote(c)}").mkString(" AND ") +
          s" WHEN MATCHED THEN DELETE WHEN NOT MATCHED AND $op = 'i' THEN INSERT ($inserted) VALUES ($values)"
    }
    source.createOrReplaceTempView(sourceView)
    val appIdKey   = DeltaSQLConf.DELTA_IDEMPOTENT_DML_TXN_APP_ID.key
    val versionKey = DeltaSQLConf.DELTA_IDEMPOTENT_DML_TXN_VERSION.key
    val mergeStart = System.nanoTime()
    val metrics =
      try {
        spark.conf.set(appIdKey, appId)
        spark.conf.set(versionKey, next.toString)
        spark.sql(merge).collect().headOption
      } finally {
        spark.conf.unset(appIdKey)
        spark.conf.unset(versionKey)
        spark.catalog.dropTempView(sourceView)
      }
    val mergeMs = (System.nanoTime() - mergeStart) / 1000000L
    def metric(field: String): String =
      metrics.flatMap(row => scala.util.Try(row.getAs[Any](field)).toOption).map(String.valueOf).getOrElse("?")
    s"path=$route from=${from.getOrElse(-1L)} to=$version rows=${changed.count()} " +
      s"deleted=${metric("num_deleted_rows")} updated=${metric("num_updated_rows")} inserted=${metric("num_inserted_rows")} " +
      s"changes_ms=$changesMs merge_ms=$mergeMs"
  }
}
