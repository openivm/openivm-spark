package org.openivm.spark.commands

import org.openivm.spark.common.{SqlSettingsDigestInput, StatementSnapshots}

import java.io.{ByteArrayInputStream, ByteArrayOutputStream, DataInputStream, DataOutputStream}
import java.nio.charset.StandardCharsets
import java.util.UUID
import org.apache.spark.internal.Logging
import org.apache.spark.sql.{AnalysisException, DataFrame, SparkSession}
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.functions.{col, lit, raise_error, when}
import org.apache.spark.sql.types.{DataType, DecimalType, DoubleType, IntegerType, LongType, StructType}
import org.apache.spark.storage.StorageLevel
import org.openivm.spark.common._
import org.openivm.spark.common.rocksdb.OpenIvmRocksDB.PrefixReadLimitExceeded
import org.openivm.spark.compiler.{CompileRequest, OpenIvmCompileException, OpenIvmCompiler}
import org.openivm.spark.parser.GroupedWindowStagePlan
import org.openivm.spark.telemetry.metrics.OpenIvmMetrics
import scala.util.control.NonFatal

/** Optional grouped state before ranking. The command still owns target writes,
  * admission, pinned-operation guards, cascade and source-watermark publication.
  * This only stages a derived cache/checkpoint in the existing MV shard.
  */
private[commands] object GroupedWindowStatePlan extends Logging {
  private val ProgramKey       = "_ivm_grouped_window_input_v1"
  private val NativeView       = "openivm_grouped_input"
  private def quote(n: String) = "`" + n.replace("`", "``") + "`"
  private case class Source(name: String, path: String, id: String, version: Long, schema: StructType)
  private case class Target(path: String, id: String, version: Long, schema: StructType)
  private case class Checkpoint(sources: Vector[Source], target: Target)
  private def pathOf(path: org.apache.hadoop.fs.Path) = path.toUri.normalize.toString.stripSuffix("/")
  private def target(spark: SparkSession, path: String): Target = {
    val log = DeltaTableVersion
      .deltaLogOption(spark, path)
      .getOrElse(throw new IllegalArgumentException("missing grouped-window target identity"))
    val snapshot = log.update()
    Target(pathOf(log.dataPath), snapshot.metadata.id, snapshot.version, snapshot.metadata.schema)
  }
  private def aliases(spark: SparkSession, sources: Seq[String]): Map[String, String] = {
    val entries = sources.flatMap { source =>
      val parts = spark.sessionState.sqlParser.parseMultipartIdentifier(source)
      (1 to parts.size).map(size => parts.takeRight(size).map(quote).mkString(".") -> source)
    }
    require(
      entries.groupBy(_._1.toLowerCase(java.util.Locale.ROOT)).values.forall(_.map(_._2).distinct.size == 1),
      "ambiguous grouped-window source alias"
    )
    entries.toMap
  }
  private val RefreshSite = "refresh.grouped_window"
  private def reject(site: String, reason: String): None.type = {
    OpenIvmMetrics.increment(s"$site.rejected.$reason")
    None
  }
  private def reject(site: String, reason: String, t: Throwable): None.type = {
    logDebug(s"Grouped-window state unavailable: ${t.getMessage}")
    reject(site, reason)
  }
  private def unsupported[A](site: String)(body: => A): Option[A] = {
    OpenIvmMetrics.increment(s"$site.entered")
    val result =
      try Some(body)
      catch {
        case t: IllegalArgumentException => return reject(site, "argument", t)
        case t: AnalysisException        => return reject(site, "analysis", t)
        case t: OpenIvmCompileException  => return reject(site, "compile", t)
      }
    OpenIvmMetrics.increment(s"$site.ok")
    result
  }
  private def capture(
      spark: SparkSession,
      names: Seq[String],
      schemas: Map[String, StructType],
      versions: Map[String, Long]
  ): Vector[Source] =
    names.sorted.map { name =>
      val log = DeltaTableVersion
        .deltaLogOption(spark, name)
        .getOrElse(throw new IllegalArgumentException("source is not a physical Delta relation"))
      val current = log.update(); val version = versions(name)
      require(version >= 0 && current.version >= version, "invalid grouped-window source bound")
      Source(name, pathOf(log.dataPath), current.metadata.id, version, schemas(name))
    }.toVector
  private def verify(spark: SparkSession, sources: Vector[Source]): Unit = sources.foreach { s =>
    val log = DeltaTableVersion
      .deltaLogOption(spark, s.name)
      .getOrElse(throw new IllegalStateException("grouped-window source disappeared"))
    val current = log.update()
    require(
      pathOf(log.dataPath) == s.path && current.metadata.id == s.id && current.version >= s.version,
      "grouped-window source identity changed"
    )
  }
  private def frames(spark: SparkSession, sources: Vector[Source]): Map[String, DataFrame] = sources.map { s =>
    val raw = spark.read.format("delta").option("versionAsOf", s.version).load(s.path)
    s.name -> MvProjectionSource.project(raw, s.schema, names = MvProjectionSource.outputNames(spark, s.name))
  }.toMap
  private def align(df: DataFrame, schema: StructType): DataFrame = {
    require(
      df.columns.length == schema.length && df.columns
        .map(_.toLowerCase(java.util.Locale.ROOT))
        .distinct
        .length == df.columns.length,
      "grouped-window target fields differ"
    )
    df.select(schema.fields.toIndexedSeq.map { f =>
      val matches = df.schema.fields.filter(_.name.equalsIgnoreCase(f.name))
      require(matches.length == 1, "grouped-window target field is missing or ambiguous")
      val actual        = matches.head.dataType; val value = col(quote(matches.head.name))
      val decimalDouble = actual.isInstanceOf[DecimalType] && f.dataType == DoubleType
      require(
        actual == f.dataType || (actual == IntegerType && f.dataType == LongType) || decimalDouble,
        "grouped-window target field type differs"
      )
      val cast = value.cast(f.dataType)
      val result =
        if (!decimalDouble) cast
        else
          when(value.eqNullSafe(cast.cast(actual)), cast)
            .otherwise(raise_error(lit("grouped-window target cannot preserve decimal result")))
            .cast(f.dataType)
      result.as(f.name)
    }: _*)
  }
  // Format 2 writes each string as its UTF-8 length and bytes. Format 1 wrote each with `writeUTF`, which holds at
  // most 65,535 bytes, so a documented source schema could not be encoded (#535). Format 1 still decodes, and an engine
  // that knows only format 1 rejects format 2 as an unknown checkpoint, a cache miss.
  private val Format = 2
  private def encode(c: Checkpoint): Array[Byte] = {
    val bytes = new ByteArrayOutputStream(); val out = new DataOutputStream(bytes)
    def text(s: String): Unit = {
      val encoded = s.getBytes(StandardCharsets.UTF_8); out.writeInt(encoded.length); out.write(encoded)
    }
    out.writeInt(Format); text(c.target.path); text(c.target.id); out.writeLong(c.target.version)
    text(c.target.schema.json); out.writeInt(c.sources.size)
    c.sources.foreach { s =>
      text(s.name); text(s.path); text(s.id); out.writeLong(s.version); text(s.schema.json)
    }
    out.close(); bytes.toByteArray
  }
  // A checkpoint that cannot be read, such as a truncated one, is rejected as an invalid argument, a cache miss.
  private def decode(bytes: Array[Byte]): Checkpoint =
    try {
      val in     = new DataInputStream(new ByteArrayInputStream(bytes))
      val format = in.readInt(); require(format == 1 || format == Format, "unknown grouped-window checkpoint")
      // Each length is bounded by the bytes left, so a corrupt one never allocates past the checkpoint.
      def text(): String =
        if (format == 1) in.readUTF()
        else {
          val length = in.readInt()
          require(length >= 0 && length <= in.available(), "invalid grouped-window checkpoint string")
          val encoded = new Array[Byte](length); in.readFully(encoded); new String(encoded, StandardCharsets.UTF_8)
        }
      def schema(): StructType = DataType.fromJson(text()) match {
        case struct: StructType => struct
        case _                  => throw new IllegalArgumentException("invalid grouped-window checkpoint schema")
      }
      val target  = Target(text(), text(), in.readLong(), schema())
      val n       = in.readInt(); require(n > 0 && n <= 64, "invalid grouped-window source vector")
      val sources = Vector.fill(n)(Source(text(), text(), text(), in.readLong(), schema()))
      require(in.available() == 0 && sources.map(_.name).distinct.size == n, "invalid grouped-window checkpoint")
      Checkpoint(sources, target)
    } catch {
      case e: IllegalArgumentException => throw e
      case NonFatal(e)                 => throw new IllegalArgumentException("unreadable grouped-window checkpoint", e)
    }

  final class Plan private[GroupedWindowStatePlan] (
      spark: SparkSession,
      view: String,
      names: Seq[String],
      schemas: Map[String, StructType],
      val programSql: String,
      contract: GroupedWindowStagePlan.Contract,
      query: String
  ) {
    val properties: Map[String, String] = Map(ProgramKey -> programSql)
    private val native                  = GroupedWindowStagePlan.inputDelta(spark, programSql, NativeView)
    private val ignoredSettings = SqlSettingsDigestInput.unusedCatalogOptions(
      spark,
      Seq(StatementSnapshots.analyzed(spark, query))
    )
    private def state(current: Map[String, DataFrame]) = {
      new GroupedDistinctState(
        spark,
        view,
        contract.identity + "\n" + native.identity,
        contract.input(current).schema,
        contract.summary(current).schema,
        contract.groupColumns,
        contract.countName,
        contract.channels.map(c => c.input -> c.output),
        ignoredSettings = ignoredSettings
      )
    }
    def initial(versions: Map[String, Long], targetSchema: StructType): Option[Initial] =
      unsupported("create.grouped_window.initial") {
        val pins = capture(spark, names, schemas, versions); val current = frames(spark, pins)
        encode(Checkpoint(pins, Target("", "", 0L, targetSchema)))
        val summary = contract.summary(current).persist(StorageLevel.MEMORY_AND_DISK)
        try {
          val cache = state(current); val seed = cache.prepareBootstrap(summary, "0")
          val rows  = align(contract.post(current, summary), targetSchema)
          new Initial(
            rows,
            () => { summary.unpersist(blocking = true); () },
            pins,
            (path, version) => {
              verify(spark, pins)
              val after = target(spark, path);
              require(after.version == version, "target changed before grouped-state publication")
              // An extra target commit (e.g. compaction) leaves this derived cache
              // cold, as the existing running-window cache does on version gaps.
              if (version == 0L) seed.publish(encode(Checkpoint(pins, after)))
            }
          )
        } catch { case t: Throwable => summary.unpersist(blocking = true); throw t }
      }
    def refresh(
        meta: MvMetadata,
        batches: Seq[CdfChangeBatch],
        deltaFrames: Map[String, DataFrame]
    ): Option[Refresh] = {
      OpenIvmMetrics.increment(s"$RefreshSite.entered")
      try {
        val before = target(spark, meta.location)
        val cached = unsupported(s"$RefreshSite.cache_read") {
          GroupedDistinctState.checkpoint(spark, view).map(decode)
        }.flatten
        // The groups depend only on the source columns the view reads, not on comments (#297).
        lazy val read =
          scala.util.Try(SourceReadColumns.ofView(spark, meta)).getOrElse(Map.empty[String, Set[String]])
        def unchanged(s: Source): Boolean = schemas.get(s.name).exists { now =>
          now == s.schema || read.get(s.name).exists(r => MvCatalog.sameReadStructure(s.schema, now, Some(r)))
        }
        logDebug(
          s"Grouped-window cache view=$view checkpoint=${cached.nonEmpty} target=${cached.exists(_.target == before)} " +
            s"version=${before.version}/${meta.lastVersion} sources=${cached
                .exists(_.sources.map(_.name) == names.sorted.toVector)} " +
            s"schemas=${cached.exists(_.sources.forall(unchanged))}"
        )
        if (cached.isEmpty) return reject(RefreshSite, "no_checkpoint")
        val result = cached
          .filter(c =>
            c.target == before && before.version == meta.lastVersion &&
              c.sources.map(_.name) == names.sorted.toVector && c.sources.forall(unchanged)
          )
          .orElse(reject(RefreshSite, "cache_mismatch"))
          .flatMap { c =>
            val changed = batches.groupBy(_.baseTable)
            if (
              changed.values.exists(_.size != 1) || !changed.keySet.subsetOf(names.toSet) ||
              c.sources.exists(s => changed.get(s.name).exists(_.head.startVersionExclusive != s.version))
            ) reject(RefreshSite, "batch_mismatch")
            else {
              val versions = c.sources.map { s =>
                s.name -> changed.get(s.name).map(_.head.endVersionInclusive).getOrElse(s.version)
              }.toMap
              val pins = capture(spark, names, schemas, versions)
              // A read column dropped and added again under its name keeps its structure but not its values.
              def identity(s: Source) = SourceColumns.readOnly(
                SourceColumns.withIdentityOnly(
                  DeltaLog
                    .forTable(spark, new org.apache.hadoop.fs.Path(s.path))
                    .getSnapshotAt(s.version)
                    .metadata
                    .schema
                ),
                read.get(s.name)
              )
              if (
                pins.zip(c.sources).exists { case (a, b) =>
                  a.path != b.path || a.id != b.id || identity(a) != identity(b)
                }
              )
                reject(RefreshSite, "source_changed")
              else {
                val current = frames(spark, pins); val cache = state(current)
                val size    = unsupported(s"$RefreshSite.cache_size") { cache.cachedSize(before.version.toString) }
                size.orElse(reject(RefreshSite, "cache_size")).flatMap { _ =>
                  val bases = names.flatMap { name =>
                    val short = spark.sessionState.sqlParser.parseMultipartIdentifier(name).last
                    Vector(
                      short                      -> current(name),
                      ("memory.main." + short)   -> current(name),
                      ("openivm_delta_" + short) -> deltaFrames(name)
                    )
                  }.toMap
                  val complete =
                    cache.prepare(native(bases), contract.input(current), before.version.toString)(contract.ordinary)
                  val rows = align(contract.post(current, complete.summary), before.schema)
                  encode(Checkpoint(pins, before)) // encoding failures precede target mutation
                  verify(spark, pins)
                  Some(
                    new Refresh(
                      rows,
                      complete.hits,
                      complete.misses,
                      () => {
                        verify(spark, pins);
                        require(target(spark, meta.location) == before, "grouped-window target changed before write")
                      },
                      version => {
                        verify(spark, pins)
                        val after = target(spark, meta.location);
                        require(
                          after.version == version && after.id == before.id && after.path == before.path,
                          "grouped-window target changed during publication"
                        )
                        if (version == before.version + 1L)
                          complete.publish(version.toString, encode(Checkpoint(pins, after)))
                      }
                    )
                  )
                }
              }
            }
          }
        if (result.nonEmpty) OpenIvmMetrics.increment(s"$RefreshSite.selected")
        result
      } catch {
        // Preparation has not written the target or published derived state.
        // Capacity is an optimization limit; identity and integrity failures remain fatal.
        case e: GroupedDistinctState.CapacityExceeded => reject(RefreshSite, "capacity", e)
        case e: PrefixReadLimitExceeded               => reject(RefreshSite, "prefix_limit", e)
        case t: Throwable =>
          OpenIvmMetrics.increment(s"$RefreshSite.failed")
          throw t
      }
    }
  }
  final class Initial private[GroupedWindowStatePlan] (
      val rows: DataFrame,
      cleanup: () => Unit,
      private val pins: Vector[Source],
      publish: (String, Long) => Unit
  ) {
    def verifySources(spark: SparkSession): Unit  = verify(spark, pins)
    def commit(path: String, version: Long): Unit = publish(path, version)
    def close(): Unit                             = { cleanup(); () }
  }
  final class Refresh private[GroupedWindowStatePlan] (
      val rows: DataFrame,
      val hits: Int,
      val misses: Int,
      preflight: () => Unit,
      publish: Long => Unit
  ) {
    val temporaryView: String = "openivm_grouped_result_" + UUID.randomUUID().toString.replace("-", "")
    def register(): String = {
      preflight(); rows.createOrReplaceTempView(temporaryView); s"SELECT * FROM ${quote(temporaryView)}"
    }
    def commit(version: Long): Unit = publish(version)
  }
  def create(
      spark: SparkSession,
      view: String,
      query: String,
      sources: Seq[String],
      schemas: Map[String, StructType],
      compiler: OpenIvmCompiler
  ): Option[Plan] = unsupported("create.grouped_window.plan") {
    require(sources.nonEmpty && sources.size <= 64, "bounded grouped-window source vector required")
    val sourceAliases = aliases(spark, sources)
    val contract      = GroupedWindowStagePlan.extract(spark, query, sources.toVector, sourceAliases)
    val compiled = compiler.compile(
      CompileRequest(
        NativeView,
        contract.inputSql,
        sources.map(n => n.split("\\.").last -> schemas(n)).toMap,
        sourceQualifiedNames = sources.map(n => n.split("\\.").last -> n).toMap
      )
    )
    require(compiled.refreshType == RefreshTypeCode.SimpleProjection, "signed grouped input required")
    new Plan(spark, view, sources, schemas, compiled.sql, contract, query)
  }
  def load(spark: SparkSession, view: String, meta: MvMetadata, schemas: Map[String, StructType]): Option[Plan] =
    meta.properties.get(ProgramKey) match {
      case None =>
        OpenIvmMetrics.increment(s"$RefreshSite.load.no_program")
        None
      case Some(program) =>
        unsupported(s"$RefreshSite.load") {
          val contract = GroupedWindowStagePlan
            .extract(spark, meta.querySql, meta.sourceTables.toVector, aliases(spark, meta.sourceTables))
          new Plan(spark, view, meta.sourceTables, schemas, program, contract, meta.querySql)
        }
    }
}
