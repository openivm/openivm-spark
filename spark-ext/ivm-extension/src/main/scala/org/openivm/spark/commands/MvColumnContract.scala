package org.openivm.spark.commands

import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets

import scala.collection.mutable
import scala.jdk.CollectionConverters._
import scala.util.Try

import com.fasterxml.jackson.core.JsonProcessingException
import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.spark.sql.{AnalysisException, DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.catalog.CatalogTableType
import org.apache.spark.sql.delta.{DeltaColumnMapping, DeltaLog, Snapshot}
import org.apache.spark.sql.delta.actions.{AddFile, CommitInfo, RemoveFile}
import org.apache.spark.sql.delta.schema.DeltaInvariantViolationException
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.apache.spark.sql.functions.{col, count, from_json, instr, lit, max, min, substring}
import org.apache.spark.sql.types.{
  BinaryType,
  ByteType,
  DataType,
  DateType,
  DecimalType,
  IntegerType,
  LongType,
  ShortType,
  StringType,
  StructField,
  StructType,
  TimestampNTZType,
  TimestampType
}
import org.openivm.spark.common.{
  DeltaCommitClassifier,
  DeltaTableVersion,
  MvCatalog,
  MvMetadata,
  PublicOutputNames,
  SessionCatalogLookup
}
import org.openivm.spark.common.DeltaCommits._

private[commands] object MvColumnContract {
  val Property     = "openivm.contract.notNullColumns"
  private val json = new ObjectMapper()

  /** A unique key of the view's rows, as a JSON array of its output columns. CREATE checks it on the rows it loads and
    * every refresh on the rows it is about to publish, so the view, and the views that read it, can rely on it as on
    * a key the engine proves from a definition.
    */
  val UniqueKeyProperty = "openivm.contract.uniqueKey"

  /** The declared key, as a JSON array of the view's output names, of a view whose CREATE checked it. Only such a
    * view's refreshes keep checking its key, so only its key is relied on.
    */
  val VerifiedUniqueKey = "_ivm_contract_unique_key"

  /** The class of the error a CREATE or refresh raises when the rows it would publish repeat the declared key. */
  val UniqueKeyViolation = "MATERIALIZED_VIEW_UNIQUE_KEY_VIOLATED"

  /** The class of the error a same-definition CREATE OR REPLACE or CREATE IF NOT EXISTS raises when it would change
    * or remove a declared key that something relies on.
    */
  val UniqueKeyReliedOn = "MATERIALIZED_VIEW_UNIQUE_KEY_RELIED_ON"

  private def names(property: String, raw: String): Vector[String] = {
    val list =
      try
        json
          .reader()
          .withFeatures(com.fasterxml.jackson.databind.DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
          .readTree(raw)
      catch { case _: JsonProcessingException => null }
    require(list != null && list.isArray, s"$property must be a JSON array of column names")
    list
      .elements()
      .asScala
      .map { entry =>
        require(entry.isTextual && entry.textValue().trim.nonEmpty, s"$property expects nonempty column names")
        entry.textValue()
      }
      .toVector
  }

  def resolve(
      spark: SparkSession,
      properties: Map[String, String],
      logical: StructType,
      physical: StructType,
      names: PublicOutputNames
  ): Set[String] = properties.get(Property).fold(Set.empty[String]) { raw =>
    val resolver = spark.sessionState.conf.resolver
    val columns = this.names(Property, raw).map { column =>
      val name    = names.physical(column)
      val matches = physical.fieldNames.filter(resolver(_, name))
      require(
        logical.fieldNames.count(resolver(_, name)) == 1 && matches.length == 1,
        s"$Property column '$column' must identify a unique materialized-view output"
      )
      matches.head
    }
    require(columns.distinct.size == columns.size, s"$Property contains duplicate columns")
    columns.toSet
  }

  /** A NOT NULL violation, such as of a column [[Property]] declares, that a partial overwrite (`replaceWhere`) hit.
    * Delta 3.2 reports it as `DELTA_REPLACE_WHERE_MISMATCH` on the overwrite's condition, which can be the hidden hash
    * of the view's group keys, so a refresh fails with the violation itself, which names the column, as it does on a
    * write without such a condition (#469). Any other error, a row outside the condition included, stays as it is.
    */
  def notNullViolation(error: Throwable): Throwable = (error, error.getCause) match {
    case (mismatch: AnalysisException, violation: DeltaInvariantViolationException)
        if SparkCommandCompat.errorCondition(mismatch).contains("DELTA_REPLACE_WHERE_MISMATCH") &&
          SparkCommandCompat.errorCondition(violation).contains("DELTA_NOT_NULL_CONSTRAINT_VIOLATED") =>
      violation
    case _ => error
  }

  /** The declared unique key's columns as written, or none. CREATE and EXPLAIN refuse a value that is not a nonempty
    * JSON array of column names before anything else.
    */
  def declaredKey(properties: Map[String, String]): Seq[String] =
    properties.get(UniqueKeyProperty).fold(Seq.empty[String]) { raw =>
      val key = names(UniqueKeyProperty, raw)
      require(key.nonEmpty, s"$UniqueKeyProperty must name at least one column")
      require(key.distinct.size == key.size, s"$UniqueKeyProperty contains duplicate columns")
      key
    }

  /** The declared unique key as `output`, the view's output names and types, spells it. Each name must identify one
    * output column of a type a key can compare. `names` maps an output the engine stores under another name, such as
    * `k-id`, to the name `output` spells it with, as [[resolve]] maps a column contract.
    */
  def uniqueKey(
      spark: SparkSession,
      properties: Map[String, String],
      output: Seq[(String, DataType)],
      names: PublicOutputNames = PublicOutputNames.Empty
  ): Seq[String] = {
    val resolver = spark.sessionState.conf.resolver
    val columns = declaredKey(properties).map { column =>
      val matches = output.filter { case (name, _) => resolver(name, names.physical(column)) }
      require(
        matches.size == 1,
        s"$UniqueKeyProperty column '$column' must identify a unique materialized-view output"
      )
      val (name, dataType) = matches.head
      require(
        UniqueKeys.orderable(dataType),
        s"$UniqueKeyProperty column '$column' has type ${dataType.sql}, which a key cannot compare"
      )
      name
    }
    require(columns.distinct.size == columns.size, s"$UniqueKeyProperty contains duplicate columns")
    columns
  }

  /** The key a view's CREATE checked, by output name, which its refreshes keep checking. */
  def verifiedKey(properties: Map[String, String]): Option[Seq[String]] =
    properties.get(VerifiedUniqueKey).flatMap(raw => scala.util.Try(names(VerifiedUniqueKey, raw)).toOption)

  /** The property that records `key` as checked, when there is one. */
  def verifiedProperties(key: Seq[String]): Map[String, String] =
    if (key.isEmpty) Map.empty else Map(VerifiedUniqueKey -> json.writeValueAsString(key.toArray))

  /** The TBLPROPERTIES entry that declares `key`, as a view's definition writes it. */
  def declaration(key: Seq[String]): String =
    s"'$UniqueKeyProperty'='${json.writeValueAsString(key.toArray).replace("'", "\\'")}'"

  /** Fails with [[UniqueKeyViolation]] when two rows of the Delta table at `location`, at its latest version, share a
    * value of the key `key` names as `view` outputs it, in the columns `names` maps it to. Values compare as GROUP BY
    * compares them, NULLs as equal. `onViolation` first takes back what the caller wrote, and `outcome` says what the
    * failure left.
    */
  def requireUniqueKey(
      spark: SparkSession,
      view: String,
      location: String,
      key: Seq[String],
      names: PublicOutputNames,
      outcome: String
  )(onViolation: AnalysisException => Unit): Unit =
    requireUniqueRows(spark, view, spark.read.format("delta").load(location), key, names, outcome)(onViolation)

  /** As [[requireUniqueKey]], over `rows`. */
  def requireUniqueRows(
      spark: SparkSession,
      view: String,
      stored: => DataFrame,
      key: Seq[String],
      names: PublicOutputNames,
      outcome: String
  )(onViolation: AnalysisException => Unit): Unit =
    if (key.nonEmpty) {
      val rows    = stored
      val columns = storedColumns(spark, view, rows.schema, key, names)
      val repeated = rows
        .groupBy(columns.map(quoted): _*)
        .agg(count(lit(1)).as("openivm_key_rows"))
        .where(col("openivm_key_rows") > 1)
        .limit(1)
        .collect()
      repeated.headOption.foreach { row =>
        val values = columns.indices.map(i => literal(row.get(i))).mkString(", ")
        val error = new AnalysisException(
          "_LEGACY_ERROR_TEMP_2273",
          Map(
            "message" ->
              (s"$UniqueKeyViolation: $view declares the unique key (${key.map(UniqueKeys.ident).mkString(", ")}) " +
                s"in $UniqueKeyProperty, but ${row.getLong(columns.size)} of its rows share the value ($values), " +
                s"$outcome. Make the query return one row per key, for example with GROUP BY or a ROW_NUMBER() ... " +
                "= 1 filter, correct the input rows that repeat it, or remove the declaration.")
          )
        )
        try onViolation(error)
        catch { case cleanup: Throwable => error.addSuppressed(cleanup) }
        throw error
      }
    }

  /** Where a check last proved a view's declared key unique, as [[checkedAt]] records it. */
  val UniqueKeyCheckedProperty = "_ivm_contract_unique_key_checked"

  /** The record of a check that proved `key` unique on the rows of `snapshot`, a version of the view's Delta table. */
  def checkedAt(key: Seq[String], snapshot: Snapshot): String =
    s"${snapshot.metadata.id}@${snapshot.version}:${json.writeValueAsString(key.toArray)}"

  private val Checked = """([^@]+)@(\d+):(.*)""".r

  // Whether `checked` proved `key` unique on rows `base` holds: those of `base`'s own version, or of an earlier one that
  // only maintenance or a RESTORE back to its rows follows, such as OPTIMIZE or a refused refresh, with the same schema.
  private def proves(checked: Option[String], key: Seq[String], base: Snapshot): Boolean =
    checked.exists {
      case Checked(table, version, keyJson)
          if table == base.metadata.id && keyJson == json.writeValueAsString(key.toArray) =>
        val at = version.toLong
        at == base.version || at < base.version && Try {
          val log = base.deltaLog
          DeltaCommitClassifier.unchangedSuffixStart(log, at, base.version).isDefined &&
          DeltaCommitClassifier.stateAt(log, at, base).exists(_.schema == base.schema)
        }.getOrElse(false)
      case _ => false
    }

  /** As [[requireUniqueKey]], over `head`, the view's Delta table after a refresh that started from `base` wrote it.
    * `checked` records the last check that passed. When that check proved `base`'s rows unique, two rows of `head`
    * that share a key include one from a file the refresh's commits added, because every other file only loses rows.
    * So only the keys of the rows in those files are counted, over the rows of `head` that hold them; otherwise every
    * row is. Returns the record of this check and what it read.
    */
  def requireUniqueWrites(
      spark: SparkSession,
      view: String,
      base: Snapshot,
      head: Snapshot,
      checked: Option[String],
      key: Seq[String],
      names: PublicOutputNames,
      outcome: String
  )(onViolation: AnalysisException => Unit): (String, String) = {
    val stored = spark.read.format("delta").option("versionAsOf", head.version).load(head.deltaLog.dataPath.toString)
    // Rewriting much of the table makes one aggregate of every row cheaper than counting the written keys.
    val written =
      if (!proves(checked, key, base) || head.metadata.id != base.metadata.id || head.schema != base.schema) None
      else
        Try(filesWritten(head, base.version)).toOption.filter { files =>
          files.iterator.map(_.size).sum * 4L <= head.checksumOpt.map(_.tableSizeBytes).getOrElse(head.sizeInBytes)
        }
    written match {
      case None =>
        requireUniqueRows(spark, view, stored, key, names, outcome)(onViolation)
        checkedAt(key, head) -> "full"
      case Some(files) if files.isEmpty => checkedAt(key, head) -> "written;files=0"
      case Some(files) =>
        val columns = storedColumns(spark, view, stored.schema, key, names)
        val rows = head.deltaLog
          .createDataFrame(head, files, isStreaming = false)
          .select(columns.map(quoted): _*)
          .toDF(columns.indices.map(i => s"openivm_written_key_$i"): _*)
        // Bounds of the written keys let Delta skip the files whose statistics hold none of them. Text bounds are
        // read as their bytes, since Delta's statistics and the filters Spark pushes into Parquet hold text as Java
        // strings, which replace bytes that aren't valid UTF-8: a bound of such bytes could pass over the rows that
        // hold them, so it is left out, as is any text bound while a file's statistics may not bound its text.
        val ranged = columns.zipWithIndex.filter { case (c, _) => rangeable(stored.schema(c).dataType) }
        val keyed  = columns.indices.map(i => col(s"openivm_written_key_$i"))
        val summary = rows
          .agg(
            count(lit(1)),
            ranged.flatMap { case (c, i) =>
              val value = if (stored.schema(c).dataType == StringType) keyed(i).cast(BinaryType) else keyed(i)
              Seq(min(value), max(value), max(keyed(i).isNull))
            }: _*
          )
          .head()
        if (summary.getLong(0) == 0L) checkedAt(key, head) -> s"written;files=${files.size};rows=0"
        else {
          val bounded = ranged.zipWithIndex
            .flatMap { case ((c, _), j) =>
              exactBounds(summary.get(1 + 3 * j), summary.get(2 + 3 * j))
                .filter(_ => stored.schema(c).dataType != StringType || textStatisticsBound(spark, head, c))
                .map { case (low, high) =>
                  val within = if (low == null) lit(false) else quoted(c) >= lit(low) && quoted(c) <= lit(high)
                  if (summary.getBoolean(3 + 3 * j)) within || quoted(c).isNull else within
                }
            }
            .reduceOption(_ && _)
            .getOrElse(lit(true))
          val holding = stored.where(bounded).select(columns.map(quoted): _*)
          val keys    = rows.distinct()
          val matched = columns.indices.map(i => holding.col(ident(columns(i))) <=> keys.col(s"openivm_written_key_$i"))
          requireUniqueRows(spark, view, holding.join(keys, matched.reduce(_ && _), "left_semi"), key, names, outcome)(
            onViolation
          )
          checkedAt(key, head) -> s"written;files=${files.size};rows=${summary.getLong(0)}"
        }
    }
  }

  /** Records `checked` on `name`'s view for its next refresh, which has published, so a refusal it recorded no longer
    * applies. A later check that finds no record checks every row.
    */
  def rememberChecked(spark: SparkSession, name: TableIdentifier, checked: String): Unit =
    MvCatalog.lookupStored(spark, name).foreach { meta =>
      if (
        !meta.properties.get(UniqueKeyCheckedProperty).contains(checked) ||
        meta.properties.contains(UniqueKeyRefusedProperty)
      )
        MvCatalog.updateProperties(
          spark,
          meta.name,
          meta.properties + (UniqueKeyCheckedProperty -> checked) - UniqueKeyRefusedProperty
        )
    }

  /** A refresh of the view that a repeated key refused, as the Delta table ID and version its commits left the view's
    * table at, a newline and the refusal's message. It is recorded before the refresh takes those commits back out.
    */
  val UniqueKeyRefusedProperty = "_ivm_contract_unique_key_refused"

  /** The class of the error a view raises when it must wait on rows of an upstream view's refresh that a repeated key
    * refused and that remain in the upstream's table.
    */
  val UpstreamRefreshRefused = "MATERIALIZED_VIEW_UPSTREAM_REFRESH_REFUSED"

  /** Records on `name`'s view that a refresh failed with `error` after its commits left the view's table at `head`. */
  def rememberRefused(spark: SparkSession, name: TableIdentifier, head: Snapshot, error: AnalysisException): Unit =
    MvCatalog.lookupStored(spark, name).foreach { meta =>
      val message = Option(error.getMessageParameters.get("message")).getOrElse(error.getMessage)
      MvCatalog.updateProperties(
        spark,
        meta.name,
        meta.properties + (UniqueKeyRefusedProperty -> s"${head.metadata.id}@${head.version}\n$message")
      )
    }

  /** The error for `reader`, which must wait on the commits after `upstream`'s recorded version, when they are still
    * those of a refresh that a repeated key refused: it stopped before it could take them back out.
    */
  def refusedUpstream(spark: SparkSession, reader: String, upstream: MvMetadata): Option[AnalysisException] =
    upstream.properties.get(UniqueKeyRefusedProperty).flatMap { record =>
      val (at, message) = record.span(_ != '\n')
      Try(DeltaTableVersion.requireSnapshot(spark, upstream.location)).toOption
        .filter(head => head.version > upstream.lastVersion && at == s"${head.metadata.id}@${head.version}")
        .map { _ =>
          val view = MvCommandHelper.sqlIdent(upstream.name)
          new AnalysisException(
            "_LEGACY_ERROR_TEMP_2273",
            Map(
              "message" ->
                (s"$UpstreamRefreshRefused: $reader cannot read the materialized view $view while its table holds " +
                  s"the rows of a refresh it refused and has not taken back out. That refresh failed with " +
                  s"${message.drop(1)} Correct the input rows that repeat the key and REFRESH $view, which takes " +
                  s"those rows back out, then REFRESH $reader.")
            )
          )
        }
    }

  /** The files of `head` that the commits after `version` added rows to, with the deletion vectors `head` holds for
    * them. A file that a commit re-adds under a larger deletion vector only lost rows, so it counts only when an
    * earlier commit of the range wrote it. A restore can bring rows back, so every file it adds counts.
    */
  private def filesWritten(head: Snapshot, version: Long): Seq[AddFile] = {
    val active   = mutable.LinkedHashMap.empty[String, AddFile]
    var expected = version + 1L
    head.deltaLog.commits(version + 1L, failOnDataLoss = true).takeWhile(_._1 <= head.version).foreach {
      case (at, actions) =>
        require(at == expected, s"Commit $expected of ${head.deltaLog.dataPath} is missing")
        expected += 1L
        val files   = actions.toVector
        val restore = files.exists { case info: CommitInfo => info.operation == "RESTORE"; case _ => false }
        val removed = files.collect { case r: RemoveFile => r.path -> r }.toMap
        val written = active.keySet.toSet
        removed.keys.foreach(active.remove)
        files.foreach {
          case f: AddFile =>
            val narrowed = !restore && removed.get(f.path).exists { r =>
              f.deletionVector != null &&
              (r.deletionVector == null || f.deletionVector.cardinality > r.deletionVector.cardinality)
            }
            if (!narrowed || written(f.path)) active.put(f.path, f)
          case _ => ()
        }
    }
    require(expected == head.version + 1L, s"Commits after $version of ${head.deltaLog.dataPath} are missing")
    active.values.toVector
  }

  // A column's written bounds as values Spark compares exactly: text bounds' bytes as the strings they encode, or none
  // when either isn't valid UTF-8.
  private def exactBounds(low: Any, high: Any): Option[(Any, Any)] = (low, high) match {
    case (lowest: Array[Byte], highest: Array[Byte]) => for (l <- utf8(lowest); h <- utf8(highest)) yield (l, h)
    case bounds                                      => Some(bounds)
  }

  private def utf8(bytes: Array[Byte]): Option[String] =
    Try(StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(bytes)).toString).toOption

  // Whether the Delta statistics of every file of `head` bound the values of its text column `column`. Delta writes
  // them as JSON, which turns bytes that aren't valid UTF-8 into U+FFFD, so a file whose lowest or highest value holds
  // such bytes can record bounds that its own rows fall outside of. U+FFFD in a recorded lowest value, or in the prefix
  // of a recorded highest value that Delta keeps before any tie-breaker, marks such a file.
  private def textStatisticsBound(spark: SparkSession, head: Snapshot, column: String): Boolean = {
    val field  = DeltaColumnMapping.getPhysicalName(head.schema(column))
    val values = StructType(Seq(StructField(field, StringType)))
    val stats =
      from_json(col("stats"), StructType(Seq(StructField("minValues", values), StructField("maxValues", values))))
    val prefix = spark.sessionState.conf.getConf(DeltaSQLConf.DATA_SKIPPING_STRING_PREFIX_LENGTH)
    head.allFiles
      .toDF()
      .where(
        instr(stats("minValues")(field), "\ufffd") > 0 ||
          instr(substring(stats("maxValues")(field), 1, prefix), "\ufffd") > 0
      )
      .isEmpty
  }

  // Statistics bound these types' values in the order Spark compares them.
  private def rangeable(dataType: DataType): Boolean = dataType match {
    case ByteType | ShortType | IntegerType | LongType | DateType | TimestampType | TimestampNTZType => true
    case _: DecimalType                                                                              => true
    case string: StringType => string == StringType
    case _                  => false
  }

  private def ident(column: String): String = "`" + column.replace("`", "``") + "`"

  private def quoted(column: String) = col(ident(column))

  private def storedColumns(
      spark: SparkSession,
      view: String,
      schema: StructType,
      key: Seq[String],
      names: PublicOutputNames
  ): Seq[String] = {
    val resolver = spark.sessionState.conf.resolver
    key.map { column =>
      val physical = names.physical(column)
      val matches  = schema.fieldNames.filter(resolver(_, physical))
      require(matches.length == 1, s"$UniqueKeyProperty column '$column' must identify one stored column of $view")
      matches.head
    }
  }

  /** Refuses a statement that would change the unique key `meta`'s view declares, or remove it, while something relies
    * on the key: views that read this one, or the start of the view's own ROW_NUMBER() ordering that CREATE proved
    * unique by it ([[OrdinalSuffix.UniquePrefixKey]]), which every refresh then trusts without proving it again. A key
    * restated in another order is the same key. It reads only `meta`, so a caller checks before it changes anything.
    * With `restating` the refusal names the CREATE IF NOT EXISTS that restates the view.
    */
  def requireKeyKept(
      spark: SparkSession,
      meta: MvMetadata,
      properties: Map[String, String],
      restating: Boolean = false
  ): Unit = {
    val wanted = properties.get(UniqueKeyProperty)
    // A key an older engine stored without checking it isn't relied on until it is checked.
    val checked = meta.properties.contains(VerifiedUniqueKey)
    if (wanted == meta.properties.get(UniqueKeyProperty) && (wanted.isEmpty || checked)) return
    if (checked && MaterializedViewReplacement.readBy(spark, meta))
      MaterializedViewReplacement.reject(
        meta.name,
        s"$UniqueKeyReliedOn: views that read it may rely on the unique key it declares in $UniqueKeyProperty",
        restating
      )
    val resolver = spark.sessionState.conf.resolver
    val names    = PublicOutputNames.of(meta.properties)
    val stored =
      verifiedKey(meta.properties).getOrElse(scala.util.Try(declaredKey(meta.properties)).getOrElse(Seq.empty[String]))
    val restated = wanted.isDefined && scala.util
      .Try(declaredKey(properties))
      .toOption
      .exists(key => key.size == stored.size && stored.forall(column => key.exists(resolver(_, column))))
    val prefix =
      meta.properties.get(OrdinalSuffix.UniquePrefixKey).fold(Seq.empty[String])(OrdinalSuffix.decodePrefix)
    // A key that is a proper subset of the prefix proved it too, so any of its columns there counts. The prefix names
    // the columns as the view's program stores them.
    if (!restated && stored.exists(column => prefix.exists(resolver(_, names.physical(column))))) {
      val ordering = prefix.map(column => UniqueKeys.ident(names.publicName(column))).mkString(", ")
      MaterializedViewReplacement.reject(
        meta.name,
        s"$UniqueKeyReliedOn: its refreshes renumber its ROW_NUMBER() from the start of its ordering, ($ordering), " +
          s"which CREATE proved unique by the key (${stored.map(UniqueKeys.ident).mkString(", ")}) it declares in " +
          s"$UniqueKeyProperty. Keep the key, or DROP MATERIALIZED VIEW and CREATE it again",
        restating
      )
    }
  }

  /** Refuses, before anything changes, a unique key that a same-definition statement newly declares on `meta`'s view
    * when the rows the view will hold repeat it: its rows, or with `refreshed` the definition's, when a refresh first
    * recomputes or completes them or the statement's policy switch rebuilds them. [[redeclare]] checks the view's rows
    * again afterwards.
    */
  def requireDeclarable(
      spark: SparkSession,
      meta: MvMetadata,
      properties: Map[String, String],
      refreshed: Boolean
  ): Unit = {
    val wanted = properties.get(UniqueKeyProperty)
    if (
      wanted.nonEmpty &&
      (wanted != meta.properties.get(UniqueKeyProperty) || !meta.properties.contains(VerifiedUniqueKey))
    ) {
      val view = MvCommandHelper.sqlIdent(meta.name)
      val key  = uniqueKey(spark, properties, spark.table(view).schema.fields.map(f => f.name -> f.dataType).toSeq)
      val rows =
        if (refreshed) scala.util.Try(spark.sql(meta.querySql)).toOption
        else Some(spark.read.format("delta").load(meta.location))
      rows.foreach { frame =>
        requireUniqueRows(
          spark,
          view,
          frame,
          key,
          PublicOutputNames.of(meta.properties),
          "so the key was not declared and the view is unchanged"
        )(_ => ())
      }
    }
  }

  /** Applies the unique key a same-definition CREATE OR REPLACE declares to `meta`'s view without rebuilding it: a
    * new key is checked on the view's current rows, then recorded. A key that something relies on can't change or go
    * ([[requireKeyKept]]), and with `restating` its refusal names the CREATE IF NOT EXISTS that restates the view.
    */
  def redeclare(
      spark: SparkSession,
      meta: MvMetadata,
      properties: Map[String, String],
      restating: Boolean = false,
      beforeWrite: () => Unit = () => ()
  ): Unit = {
    val wanted  = properties.get(UniqueKeyProperty)
    val checked = meta.properties.contains(VerifiedUniqueKey)
    if (wanted == meta.properties.get(UniqueKeyProperty) && (wanted.isEmpty || checked)) return
    requireKeyKept(spark, meta, properties, restating)
    val view = MvCommandHelper.sqlIdent(meta.name)
    val key = wanted.fold(Seq.empty[String]) { _ =>
      val key = uniqueKey(spark, properties, spark.table(view).schema.fields.map(f => f.name -> f.dataType).toSeq)
      requireUniqueKey(
        spark,
        view,
        meta.location,
        key,
        PublicOutputNames.of(meta.properties),
        "so the key was not declared and the view is unchanged"
      )(_ => ())
      key
    }
    val kept = meta.properties - UniqueKeyProperty - VerifiedUniqueKey
    beforeWrite()
    MvCatalog.updateProperties(spark, meta.name, kept ++ wanted.map(UniqueKeyProperty -> _) ++ verifiedProperties(key))
    // SHOW TBLPROPERTIES of a view over a backing table lists the key, as it does after CREATE. A view that is its own
    // Delta table would need a commit there, which its readers would have to acknowledge, so only OpenIVM's catalog
    // records the key of such a view.
    scala.util.Try {
      val catalog = spark.sessionState.catalog
      val table   = SessionCatalogLookup.getTableMetadata(spark, meta.name)
      if (table.tableType == CatalogTableType.VIEW)
        catalog.alterTable(
          table.copy(properties = table.properties - UniqueKeyProperty ++ wanted.map(UniqueKeyProperty -> _))
        )
    }
  }

  private def literal(value: Any): String = value match {
    case null      => "NULL"
    case s: String => "'" + (if (s.length > 64) s.take(61) + "..." else s).replace("'", "\\'") + "'"
    case other     => String.valueOf(other)
  }

  def schemaClause(schema: StructType, required: Set[String]): String =
    schema.fields
      .map { field =>
        val name       = field.name.replace("`", "``")
        val constraint = if (required.contains(field.name)) " NOT NULL" else ""
        s"`$name` ${field.dataType.sql}$constraint"
      }
      .mkString(" (", ", ", ")")

  def verify(spark: SparkSession, location: String, required: Set[String], partitions: Seq[String]): Unit = {
    if (required.nonEmpty || partitions.nonEmpty) {
      val metadata = DeltaLog.forTable(spark, location).update().metadata
      val nullable = required.filterNot(name => metadata.schema.fields.exists(f => f.name == name && !f.nullable))
      require(nullable.isEmpty, s"Delta backing table lacks NOT NULL columns: ${nullable.toSeq.sorted.mkString(", ")}")
      if (partitions.nonEmpty) {
        val resolver = spark.sessionState.conf.resolver
        require(
          partitions.length == metadata.partitionColumns.length &&
            partitions.zip(metadata.partitionColumns).forall { case (a, b) => resolver(a, b) },
          s"Delta backing partition columns do not match the requested layout: ${partitions.mkString(", ")}"
        )
      }
    }
  }
}
