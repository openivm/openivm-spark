package org.openivm.spark.commands

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.types.StructType
import org.openivm.spark.common.{ChangeWatermark, DeltaHistoryCompat, DeltaTableVersion, MvCatalog, MvMetadata}

import scala.util.control.NonFatal

/** Whether a materialized view's sources still have the columns it read when its fingerprint was recorded (#297). */
private[commands] object SourceFingerprint {

  sealed trait Verdict

  /** The sources are unchanged for the view, which reads `read` of them. Record `fingerprint` and `properties` once
    * the refresh succeeds.
    */
  final case class Current(fingerprint: String, properties: Map[String, String], read: Map[String, Set[String]])
      extends Verdict

  /** A column the view read changed; `fingerprint` is the one the sources have now. */
  final case class Changed(fingerprint: String) extends Verdict

  /** The query now reads columns of `source` that the view's fingerprint does not cover, e.g. through `SELECT *`. */
  final case class Widened(source: String, read: Set[String], now: Set[String]) extends Verdict

  /** Checks the `schemas` and upstream `identities` of `meta`'s sources against its fingerprint. `analyzed` is the
    * view's query analyzed now; it is needed only for a view recorded before its read columns were, when a source
    * gained a column, or to narrow read columns an older engine recorded. With `narrow` unset, a recorded read set
    * stays as it is, e.g. while a Delta subscription's identity covers it.
    */
  def verify(
      spark: SparkSession,
      meta: MvMetadata,
      schemas: Map[String, StructType],
      identities: Map[String, String],
      analyzed: () => LogicalPlan,
      narrow: Boolean = true
  ): Verdict = {
    val recorded = SourceReadColumns.recorded(meta)
    lazy val now = SourceReadColumns.of(analyzed()).filter { case (source, _) => schemas.contains(source) }
    lazy val legacyRead =
      try Some(now).filter(_.keySet == schemas.keySet)
      catch { case NonFatal(_) => None }
    val read        = recorded.map(_.read).orElse(legacyRead).getOrElse(Map.empty)
    val fingerprint = MvCatalog.schemaFingerprint(schemas, identities, read)
    if (fingerprint != meta.sourceSchemaFingerprint && !matches(spark, meta, schemas, identities, read))
      recorded
        .filter(_ => narrow)
        .flatMap(columns => narrowed(spark, meta, schemas, identities, columns.read, legacyRead))
        .getOrElse(Changed(fingerprint))
    else
      recorded match {
        case None =>
          Current(
            fingerprint,
            legacyRead.fold(Map.empty[String, String])(SourceReadColumns.properties(_, schemas)),
            read
          )
        case Some(columns) =>
          val gained = schemas.exists { case (source, schema) =>
            !schema.fieldNames.toSet.subsetOf(columns.columns.getOrElse(source, Set.empty))
          }
          if (!gained) Current(fingerprint, Map.empty, read)
          else
            widening(columns, now).getOrElse(
              Current(fingerprint, SourceReadColumns.properties(columns.read, schemas), read)
            )
      }
  }

  // An engine before #319 recorded every column a `SELECT *` in a CTE or a subquery brought in. The query reads fewer,
  // `now`; fingerprint only those once they are proven unchanged since `recorded` was: some schema the sources had
  // then, read through `recorded`, fingerprints to the stored value and has the columns read `now` as they are.
  private def narrowed(
      spark: SparkSession,
      meta: MvMetadata,
      schemas: Map[String, StructType],
      identities: Map[String, String],
      recorded: Map[String, Set[String]],
      now: Option[Map[String, Set[String]]]
  ): Option[Verdict] =
    now
      .filter { read =>
        read != recorded && read.forall { case (source, names) => recorded.get(source).exists(names.subsetOf) } &&
        matches(spark, meta, schemas, identities, read, recorded)
      }
      .map(read =>
        Current(
          MvCatalog.schemaFingerprint(schemas, identities, read),
          SourceReadColumns.properties(read, schemas),
          read
        )
      )

  /** The first source the query now reads more columns of than `meta` recorded, e.g. `SELECT *` over a source that
    * gained a column. `analyzed` is the view's query analyzed now.
    */
  def widened(meta: MvMetadata, analyzed: LogicalPlan): Option[Widened] =
    SourceReadColumns.recorded(meta).flatMap(recorded => widening(recorded, SourceReadColumns.of(analyzed)))

  private def widening(recorded: SourceReadColumns.Recorded, now: Map[String, Set[String]]): Option[Widened] =
    now.collectFirst {
      case (source, names) if recorded.read.get(source).exists(read => !names.subsetOf(read)) =>
        Widened(source, recorded.read(source), names)
    }

  /** [[MvCatalog.schemaFingerprintMatches]] for `meta`'s fingerprint. One recorded before it covered only the columns
    * a view reads covered every column with the comments it had then, and one an engine before #319 recorded covered
    * the wider `recorded` columns. Those may need a source's schema as the view last read it: at its CREATE snapshot
    * or Delta watermark, or when the view was created.
    */
  def matches(
      spark: SparkSession,
      meta: MvMetadata,
      schemas: Map[String, StructType],
      identities: Map[String, String],
      read: Map[String, Set[String]],
      recorded: Map[String, Set[String]] = Map.empty
  ): Boolean =
    MvCatalog.schemaFingerprintMatches(
      meta.sourceSchemaFingerprint,
      schemas,
      identities,
      read,
      schemas.keys.map(source => source -> history(spark, meta, source)).toMap,
      recorded
    )

  // Read from each source's Delta log: a Delta 3.2 DataFrameReader time-travel read keeps the live schema.
  private def history(spark: SparkSession, meta: MvMetadata, source: String): Seq[StructType] = {
    def attempt[A](value: => A): Option[A] =
      try Some(value)
      catch { case NonFatal(_) => None }
    attempt(DeltaTableVersion.registeredDeltaLogOption(spark, source)).flatten.toSeq.flatMap { log =>
      val created = meta.properties
        .get(CdfCreateSnapshots.Property)
        .flatMap(encoded => attempt(CdfCreateSnapshots.decode(encoded)))
        .toSeq
        .flatten
        .collect { case recorded if recorded.name == source => recorded.version }
      val consumed = meta.changeWatermarks.get(source).collect { case ChangeWatermark.DeltaVersion(v) => v }
      val versions = created ++ consumed ++ attempt(DeltaHistoryCompat.versionAt(log, meta.createdAt))
      versions.distinct.flatMap(version => attempt(DeltaTableVersion.schemaAt(spark, log, version)))
    }
  }
}
