package org.openivm.spark.commands

import java.net.URI
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Path, Paths}
import java.security.MessageDigest
import java.time.{Instant, LocalDate, ZoneId}
import java.util.{Locale, UUID}

import scala.util.DynamicVariable
import scala.util.control.NonFatal

import org.apache.spark.sql.{Row, SparkSession}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.util.DateTimeUtils
import org.apache.spark.sql.openivm.SparkSessionAccess
import org.openivm.spark.common._

private[spark] object TemporalLifecycle {
  import MvCommandHelper._

  val Marker                           = "_ivm_temporal_generation_v1"
  val Anchor                           = "_ivm_temporal_fence_v1"
  val Internal                         = "_ivm_temporal_private_v1"
  private val BoundSql                 = "_ivm_temporal_bound_sql_v1"
  val PrivateNamespace                 = "openivm_temporal_internal"
  private val Namespace                = PrivateNamespace
  private val owner                    = new DynamicVariable(Option.empty[String])
  private[spark] val currentInstant    = new DynamicVariable[() => Instant](() => Instant.now())
  private[spark] val afterClockPublish = new DynamicVariable[() => Unit](() => ())

  private case class Generation(id: String, zone: String) {
    def clock: TableIdentifier  = TableIdentifier(s"clock_$id", Some(Namespace))
    def helper: TableIdentifier = TableIdentifier(s"eligible_$id", Some(Namespace))
  }

  private def currentDay(gen: Generation): LocalDate = currentInstant.value().atZone(ZoneId.of(gen.zone)).toLocalDate
  private def token(): String                        = UUID.randomUUID().toString.replace("-", "")
  private def sha(value: String): String = MessageDigest
    .getInstance("SHA-256")
    .digest(value.getBytes(UTF_8))
    .map(b => f"${b & 0xff}%02x")
    .mkString
  private def unavailable(name: TableIdentifier, reason: String): Nothing =
    throw new IllegalStateException(s"OPENIVM_TEMPORAL_UNAVAILABLE ${sqlIdent(name)}: $reason")

  private def anchor(spark: SparkSession, name: TableIdentifier): Option[Path] = {
    val uri     = new URI(spark.sessionState.conf.warehousePath)
    val catalog = name.catalog.getOrElse(spark.catalog.currentCatalog())
    if (uri.getScheme != "file" || catalog != "spark_catalog") None
    else {
      val qualifiedName = metaName(MvCatalog.qualifiedName(spark, name))
      val key =
        if (spark.sessionState.conf.caseSensitiveAnalysis) qualifiedName else qualifiedName.toLowerCase(Locale.ROOT)
      Some(Paths.get(uri).toAbsolutePath.normalize().resolve("_ivm_temporal_control").resolve(sha(key)))
    }
  }

  private def catalogProps(spark: SparkSession, name: TableIdentifier): Map[String, String] =
    if (spark.sessionState.catalog.tableExists(name)) spark.sessionState.catalog.getTableMetadata(name).properties
    else Map.empty

  private def validateClockMode(spark: SparkSession, name: TableIdentifier): Unit = {
    if (ChangePropagationFactory.forSession(spark).requiresDmlInterception)
      unavailable(name, "automatic temporal maintenance requires Delta CDF")
    if (
      spark.conf.getOption("spark.openivm.managedTablesRoot").exists(_.trim.nonEmpty) ||
      name.catalog.getOrElse(spark.catalog.currentCatalog()) != "spark_catalog" ||
      !spark.sparkContext.isLocal
    ) unavailable(name, "temporal maintenance requires a local Spark runtime and warehouse")
  }

  def bindingSql(meta: MvMetadata): MvMetadata = meta.properties.get(Marker) match {
    case None => meta
    case Some(gen) =>
      if (!mayAccess(gen)) unavailable(meta.name, "temporal definition is outside its active generation")
      val sql = meta.properties.getOrElse(BoundSql, unavailable(meta.name, "temporal query binding is missing"))
      meta.copy(querySql = sql)
  }
  def bindingProperty(sql: String): Map[String, String] = Map(BoundSql -> sql)
  def isInternal(name: TableIdentifier): Boolean        = name.database.exists(_.equalsIgnoreCase(Namespace))
  def mayAccess(generation: String): Boolean            = owner.value.contains(generation)

  def internalReadAllowed(table: String): Boolean = owner.value.exists(gen =>
    table.equalsIgnoreCase(s"clock_$gen") || table.equalsIgnoreCase(s"eligible_$gen") ||
      table.equalsIgnoreCase(s"eligible_${gen}__ivm_data")
  )

  def verifyUnmarkedRead(spark: SparkSession, name: TableIdentifier): Unit = {
    if (owner.value.isEmpty && anchor(spark, name).flatMap(TemporalFence.read).exists(_._2.phase != "removed"))
      unavailable(name, "reserved temporal publication marker is missing")
  }

  def admitRead(spark: SparkSession, name: TableIdentifier, location: String, generation: String): Long = {
    val path = anchor(spark, name)
      .filter(_.toString == location)
      .getOrElse(unavailable(name, "invalid temporal publication location"))
    val row = TemporalFence.read(path).getOrElse(unavailable(name, "temporal fence is absent"))
    if (!row._2.readable || row._2.generation != generation)
      unavailable(name, s"generation $generation is not readable (${row._2.phase})")
    val gen = Generation(generation, row._2.binding)
    if (
      withZone(spark, gen)(scoped => receipt(scoped, name, gen)) != row._2.receipt ||
      !TemporalFence.read(path).contains(row)
    )
      unavailable(name, "published generation no longer matches its committed state")
    row._1
  }

  def checkRead(location: String, generation: String, revision: Long): Unit = {
    if (
      !TemporalFence.read(Paths.get(location)).exists { case (v, r) =>
        v == revision && r.readable && r.generation == generation
      }
    )
      throw new IllegalStateException(
        s"OPENIVM_TEMPORAL_UNAVAILABLE generation $generation changed before read execution"
      )
  }

  def rejectManagedSources(plan: org.apache.spark.sql.catalyst.plans.logical.LogicalPlan): Unit = {
    if (
      plan
        .collectWithSubqueries { case v: org.apache.spark.sql.catalyst.plans.logical.View => v }
        .exists(v => v.desc.properties.get(Marker).exists(gen => !mayAccess(gen)))
    )
      throw new IllegalStateException("OPENIVM_TEMPORAL_UNAVAILABLE temporal views are not managed sources")
  }

  private def managed(spark: SparkSession, name: TableIdentifier): MvMetadata =
    MvCatalog.lookupForRelation(spark, name).getOrElse(unavailable(name, "managed metadata is missing"))

  private def clockDay(spark: SparkSession, gen: Generation): LocalDate = {
    val rows = spark.sql(s"SELECT singleton, day_value FROM ${sqlIdent(gen.clock)}").take(2)
    require(rows.length == 1 && rows.head.getInt(0) == 1 && !rows.head.isNullAt(1), "Invalid temporal clock singleton")
    rows.head.getDate(1).toLocalDate
  }

  private def mvReceipt(spark: SparkSession, name: TableIdentifier, gen: Generation): String = {
    val meta = managed(spark, name)
    val key  = if (isInternal(name)) Internal else Marker
    require(meta.properties.get(key).contains(gen.id), s"Changed temporal ownership for ${sqlIdent(name)}")
    val log = DeltaTableVersion
      .deltaLogOption(spark, meta.location)
      .filter(_.tableExists)
      .getOrElse(unavailable(name, "backing Delta table is missing"))
    val snapshot = log.update()
    require(
      snapshot.metadata.configuration.get(key).contains(gen.id),
      s"Changed temporal backing ownership for ${sqlIdent(name)}"
    )
    val consumed = CdfWatermarkCatalog.getAll(spark, metaName(meta.name), meta.sourceTables).toSeq.sortBy(_._1)
    val seeded   = meta.changeWatermarks.toSeq.sortBy(_._1)
    Seq(
      snapshot.metadata.id,
      snapshot.version.toString,
      meta.lastVersion.toString,
      MvCatalog.mvIdentity(meta),
      sha(meta.querySql),
      sha(meta.properties.getOrElse(BoundSql, "")),
      consumed.mkString("|"),
      seeded.mkString("|")
    ).mkString("\n")
  }

  private def receipt(spark: SparkSession, name: TableIdentifier, gen: Generation): String = {
    val log = DeltaTableVersion
      .deltaLogOption(spark, sqlIdent(gen.clock))
      .filter(_.tableExists)
      .getOrElse(unavailable(name, "clock Delta table is missing"))
    val snapshot = log.update()
    require(snapshot.metadata.configuration.get(Internal).contains(gen.id), "Changed temporal clock ownership")
    sha(
      Seq(
        snapshot.metadata.id,
        snapshot.version.toString,
        spark.sessionState.catalog.getTableMetadata(name).viewText.getOrElse(""),
        mvReceipt(spark, gen.helper, gen),
        mvReceipt(spark, name, gen)
      ).mkString("\n")
    )
  }

  private def qualified(spark: SparkSession, name: TableIdentifier): TableIdentifier =
    MvCatalog.qualifiedName(spark, name)

  private def withZone[A](spark: SparkSession, gen: Generation)(body: SparkSession => A): A =
    SparkSessionAccess.withIsolatedSession(spark) { session =>
      session.conf.set("spark.sql.session.timeZone", gen.zone)
      owner.withValue(Some(gen.id))(body(session))
    }

  private def dropOwned(spark: SparkSession, name: TableIdentifier, gen: Generation, key: String): Unit =
    MvCatalog.lookupForRelation(spark, name).foreach { meta =>
      require(meta.properties.get(key).contains(gen.id), s"Changed temporal ownership for ${sqlIdent(name)}")
      MaterializedViewLifecycle.dropOne(spark, name, meta, token())
    }

  private def dropClock(spark: SparkSession, gen: Generation): Unit =
    DeltaTableVersion.deltaLogOption(spark, sqlIdent(gen.clock)).filter(_.tableExists).foreach { log =>
      require(log.update().metadata.configuration.get(Internal).contains(gen.id), "Changed temporal clock ownership")
      spark.sql(s"DROP TABLE ${sqlIdent(gen.clock)}")
    }

  def create(spark: SparkSession, cmd: CreateMaterializedViewCommand): Option[Seq[Row]] = {
    if (owner.value.nonEmpty) return None
    val target = qualified(spark, cmd.name)
    if (isInternal(target)) unavailable(target, "reserved temporal namespace")
    if (cmd.properties.keysIterator.exists(_.toLowerCase(Locale.ROOT).startsWith("_ivm_temporal_")))
      unavailable(target, "reserved temporal metadata property")
    val dir      = anchor(spark, target)
    val existing = dir.flatMap(TemporalFence.read)
    if (existing.exists(_._2.phase != "removed")) {
      if (cmd.ifNotExists && !cmd.orReplace) {
        withComplete(spark, target)((_, _, _) => ())
        return Some(Seq.empty)
      }
      unavailable(target, "generation already reserved; use explicit DROP for a completed generation")
    }
    if (cmd.refreshPolicy != RefreshPolicy.IncrementalStrict) return None
    val creationZone = DateTimeUtils.getZoneId(spark.sessionState.conf.sessionLocalTimeZone).getId
    val gen          = Generation(token(), creationZone)
    val bound        = TemporalEligibility.bind(cmd.originalQueryText, sqlIdent(gen.clock), sqlIdent(gen.helper))
    if (bound.isEmpty) return None
    validateClockMode(spark, target)
    if (cmd.orReplace) unavailable(target, "temporal CREATE OR REPLACE is unsupported")
    val directory = dir.getOrElse(unavailable(target, "temporal fence requires a local POSIX warehouse"))
    if (SparkSessionAccess.withIsolatedSession(spark)(s => s.catalog.tableExists(sqlIdent(target)))) return None
    val originalSchema = spark.sql(cmd.originalQueryText).schema
    val binding        = bound.get
    val pending        = TemporalFence.Record(gen.id, token(), "initializing", gen.zone, "")
    TemporalFence.write(directory, existing, pending)
    Some(withZone(spark, gen) { scoped =>
      try {
        scoped.sql(s"CREATE DATABASE IF NOT EXISTS `$Namespace`")
        scoped.sql(
          s"CREATE TABLE ${sqlIdent(gen.clock)} (singleton INT NOT NULL, day_value DATE NOT NULL) " +
            s"USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true', '$Internal'='${gen.id}')"
        )
        scoped.sql(s"INSERT INTO ${sqlIdent(gen.clock)} VALUES (1, DATE '${currentDay(gen)}')")
        cmd
          .copy(
            name = gen.helper,
            originalQueryText = binding.eligibilitySql,
            properties = Map(Internal -> gen.id),
            ifNotExists = false,
            clusterColumns = Nil,
            partitionColumns = Nil
          )
          .run(scoped)
        val visibleSchema = scoped.sql(binding.visibleSql).schema
        require(
          schemaContract(originalSchema) == schemaContract(visibleSchema),
          "Temporal binding changed visible schema"
        )
        val rows = cmd
          .copy(
            name = target,
            originalQueryText = binding.visibleSql,
            properties = cmd.properties ++ Map(Marker -> gen.id, Anchor -> directory.toString),
            temporalUserSql = Some(cmd.originalQueryText)
          )
          .run(scoped)
        val state = receipt(scoped, target, gen)
        val revision = TemporalFence
          .read(directory)
          .filter(_._2 == pending)
          .getOrElse(unavailable(target, "lost initializing token"))
        TemporalFence.write(directory, Some(revision), pending.copy(phase = "complete", receipt = state))
        rows
      } catch {
        case NonFatal(error) =>
          try {
            val revision = TemporalFence
              .read(directory)
              .filter(_._2 == pending)
              .getOrElse(unavailable(target, "initialization outcome is uncertain"))
            dropOwned(scoped, target, gen, Marker)
            dropOwned(scoped, gen.helper, gen, Internal)
            dropClock(scoped, gen)
            TemporalFence.write(directory, Some(revision), pending.copy(phase = "removed"))
          } catch { case NonFatal(cleanup) => error.addSuppressed(cleanup) }
          throw error
      }
    })
  }

  private def schemaContract(schema: org.apache.spark.sql.types.StructType) =
    schema.fields.toSeq.map(f => (f.name, f.dataType))

  private def managedGeneration(
      spark: SparkSession,
      name: TableIdentifier
  ): Option[(Path, (Long, TemporalFence.Record))] = {
    val marked = catalogProps(spark, name).contains(Marker)
    val result = anchor(spark, name)
      .flatMap(path => TemporalFence.read(path).map(path -> _))
      .filter(_._2._2.phase != "removed")
    if (marked && result.isEmpty) unavailable(name, "temporal reservation is missing")
    result
  }

  private def withComplete[A](spark: SparkSession, name: TableIdentifier)(
      body: (SparkSession, Generation, (Path, (Long, TemporalFence.Record))) => A
  ): Option[A] = managedGeneration(spark, name).map { case entry @ (path, (_, row)) =>
    if (!row.readable)
      unavailable(name, s"generation ${row.generation} is quarantined (${row.phase}); no replay is allowed")
    val gen = Generation(row.generation, row.binding)
    withZone(spark, gen) { scoped =>
      val props = catalogProps(scoped, name)
      if (
        !props.get(Marker).contains(gen.id) || !props.get(Anchor).contains(path.toString) ||
        receipt(scoped, name, gen) != row.receipt || TemporalFence.read(path) != Some(entry._2)
      )
        unavailable(name, "completed generation no longer matches its published state")
      val owned        = Seq(name, gen.helper)
      val dependencies = owned.map(view => view -> resolveUpstreamMvDependencyLockKeys(scoped, view))
      val writes = owned.flatMap(view => mvLockKeys(scoped, view, MvCatalog.lookupForRelation(scoped, view))) :+
        metaName(gen.clock)
      RefreshMutex.withLocks(dependencies.flatMap(_._2._1), writes) {
        if (TemporalFence.read(path) != Some(entry._2) || receipt(scoped, name, gen) != row.receipt)
          unavailable(name, "generation changed while acquiring dependency locks")
        dependencies.foreach { case (view, (_, deps)) =>
          validateUpstreamMvDependenciesUnderLock(scoped, view, deps)
        }
        body(scoped, gen, entry)
      }
    }
  }

  def refresh(spark: SparkSession, cmd: RefreshMaterializedViewCommand): Option[Seq[Row]] = {
    if (owner.value.nonEmpty) return None
    val target = qualified(spark, cmd.name)
    if (isInternal(target)) unavailable(target, "private temporal helper")
    withComplete(spark, target) { (scoped, gen, entry) =>
      validateClockMode(scoped, target)
      if (cmd.sourceVersionAdvance.nonEmpty || cmd.policyChange.nonEmpty || cmd.expectedQueryHash.nonEmpty)
        unavailable(target, "only ordinary temporal REFRESH is supported")
      val (directory, previous) = entry
      val pending               = previous._2.copy(token = token(), phase = "pending")
      TemporalFence.write(directory, Some(previous), pending)
      val day = currentDay(gen)
      if (clockDay(scoped, gen) != day) {
        scoped.sql(s"UPDATE ${sqlIdent(gen.clock)} SET day_value = DATE '$day' WHERE singleton = 1")
        require(clockDay(scoped, gen) == day, "Temporal clock publication changed unexpectedly")
      }
      afterClockPublish.value()
      RefreshMaterializedViewCommand(gen.helper).run(scoped)
      val before      = managed(scoped, target).lastVersion
      val rows        = cmd.copy(name = target).run(scoped)
      val meta        = managed(scoped, target)
      val visibleHead = DeltaTableVersion.requireLatest(scoped, meta.location)
      if (visibleHead != before)
        RefreshPolicyTransition.pinView(scoped, target, meta, scoped.table(sqlIdent(target)).schema, visibleHead)
      val state = receipt(scoped, target, gen)
      TemporalFence.write(
        directory,
        Some((previous._1 + 1L) -> pending),
        pending.copy(phase = "complete", receipt = state)
      )
      rows
    }
  }

  def drop(spark: SparkSession, cmd: DropMaterializedViewCommand): Option[Seq[Row]] = {
    if (owner.value.nonEmpty) return None
    val target = qualified(spark, cmd.name)
    if (isInternal(target)) unavailable(target, "private temporal helper")
    withComplete(spark, target) { (scoped, gen, entry) =>
      val (directory, previous) = entry
      val dropping              = previous._2.copy(token = token(), phase = "dropping")
      TemporalFence.write(directory, Some(previous), dropping)
      val rows = cmd.copy(name = target).run(scoped)
      dropOwned(scoped, gen.helper, gen, Internal)
      dropClock(scoped, gen)
      TemporalFence.write(
        directory,
        Some((previous._1 + 1L) -> dropping),
        dropping.copy(phase = "removed", receipt = "")
      )
      rows
    }
  }
}
