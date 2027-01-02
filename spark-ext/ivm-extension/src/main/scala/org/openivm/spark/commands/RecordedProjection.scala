package org.openivm.spark.commands

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.{AnalysisException, SparkSession}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.parser.CatalystSqlParser
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.actions.Metadata
import org.apache.spark.sql.types.{
  ByteType,
  DataType,
  DecimalType,
  IntegerType,
  LongType,
  NumericType,
  ShortType,
  StructField,
  StructType
}
import org.openivm.spark.common.{
  ExactDecimalAverage,
  MvMetadata,
  PublicOutputNames,
  RefreshPolicy,
  RefreshTypeCode,
  SparkRefreshRewriter,
  StatementRelations,
  StatementSnapshots
}
import org.openivm.spark.compiler.SparkExpressionPrepass
import org.openivm.spark.common.DeltaCommits._

import java.util.Locale
import java.util.concurrent.ConcurrentHashMap

import scala.util.Try

/** The CREATE projection a view records, as this build records it.
  *
  * A view's rows follow the projection its CREATE recorded, and every refresh maintains them with it. An earlier build
  * recorded some projections differently. It derived a DECIMAL `AVG` in DOUBLE (#343), and typed DECIMAL products,
  * quotients and averages inside sums of aggregates as DuckDB does, so that its backing table stores such a column at
  * another type than Spark gives it, such as DECIMAL(38,6) or DOUBLE for Spark's DECIMAL(38,14) (#353, #375), and
  * computed sums and differences of different scales a fractional digit short, such as DECIMAL(38,9) for Spark's
  * DECIMAL(31,10) (#388), or an integer digit wide, such as DECIMAL(22,10) for Spark's DECIMAL(21,10) (#427). It also
  * kept the sum of an `AVG` of integral values in their own type, which wraps past BIGINT's range, where Spark sums
  * them in DOUBLE (#390). No refresh of such a view can make it exact, and its proof
  * against Spark's own result
  * fails whenever a new session re-checks its rows (#363). AUTO and INCREMENTAL rebuild such a view once with this
  * build's projection, and a same-SQL CREATE OR REPLACE rebuilds it. INCREMENTAL STRICT never recomputes a view, so
  * it refuses.
  */
private[commands] object RecordedProjection {

  /** The decision reason of a refresh that rebuilds a view with this build's projection. */
  val Reason = "projection_changed"

  /** The error class of a refresh that refuses to keep a view it can only keep exact by recomputing it. */
  val ErrorClass = "MATERIALIZED_VIEW_REQUIRES_RECOMPUTE"

  /** This build's recording of a view's definition.
    *
    * @param properties the projection properties this build records for the definition
    * @param earlier    what the projection the view recorded does instead, as its refusal names it
    */
  final case class Rederived(properties: Map[String, String], earlier: String)

  private val DoubleWord = "(?i)\\bDOUBLE\\b".r

  private val ExactAverage = s"(?i)\\b${ExactDecimalAverage.FunctionName}\\s*\\(".r

  /** Whether `meta`'s definition aggregates a value over a DECIMAL `AVG` without being one, such as `ROUND(AVG(x), 2)`,
    * and the projection it recorded derives an average in DOUBLE: a build before #497 applied such a function to its
    * DOUBLE derivation of the average, at whatever type, and so stored a value a boundary rounds the other way.
    */
  private def wrapsDoubleAverage(meta: MvMetadata, definition: => LogicalPlan): Boolean =
    meta.properties
      .get(SparkExpressionPrepass.RestoredInitialLoadProperty)
      .exists(DoubleWord.findFirstIn(_).nonEmpty) &&
      Try(ExactDecimalAverage.wrapsAverage(definition)).getOrElse(false)

  // Backing tables whose column types this build's projection keeps, by location, definition, recorded projection
  // and stored columns: recompiling such a definition again changes nothing.
  private val kept = ConcurrentHashMap.newKeySet[Seq[String]]()

  /** This build's recording of the definition of the view `name`, when it differs from the one `meta` recorded. With
    * `restoring`, as of that version of the view's table (see [[journaled]]).
    */
  def rederived(
      spark: SparkSession,
      name: TableIdentifier,
      meta: MvMetadata,
      restoring: Option[Long] = None
  ): Option[Rederived] =
    if (meta.refreshType == RefreshTypeCode.FullRefresh || meta.refreshType == RefreshTypeCode.Static) None
    else {
      lazy val definition = AppendOnlyProjection.analyzeByName(spark, meta.querySql, meta.sourceTables)
      averaged(meta, definition).orElse(retyped(spark, name, meta, definition, restoring))
    }

  /** The version of `meta`'s own table that the journal of an interrupted refresh restores before the next refresh
    * decides anything, when a RESTORE returns to it. A check made before that refresh reads the table there, as the
    * refresh will: a rebuild stopped after it retyped the table leaves the journaled version's types.
    */
  def journaled(spark: SparkSession, meta: MvMetadata): Option[Long] =
    meta.properties
      .get(MvMetadata.SourceVersionAdvancePreMvVersionKey)
      .filter(_ => meta.properties.contains(MvMetadata.SourceVersionAdvanceCascadePathKey))
      .flatMap(raw => Try(raw.toLong).toOption)
      .filter(RefreshPolicyTransition.restorable(spark, meta.location, _))

  private def averaged(meta: MvMetadata, definition: => LogicalPlan): Option[Rederived] =
    meta.properties
      .get(SparkExpressionPrepass.RestoredInitialLoadProperty)
      .filter(DoubleWord.findFirstIn(_).nonEmpty)
      .flatMap { recorded =>
        Try {
          ExactDecimalAverage.rewriteInitialLoad(
            CatalystSqlParser,
            recorded,
            ExactDecimalAverage.definitionColumns(definition)
          )
        }.toOption.filter(_ != recorded)
      }
      .map(projection =>
        Rederived(
          Map(SparkExpressionPrepass.RestoredInitialLoadProperty -> projection),
          "derives a DECIMAL AVG in DOUBLE"
        )
      )

  /** Each DECIMAL column of the public view, and each of `ranked`, the columns a ranking function feeds, that `stored`
    * holds at another type, as `(column, stored, public)`.
    */
  private def retypedColumns(
      meta: MvMetadata,
      visible: StructType,
      stored: StructType,
      ranked: Set[String]
  ): Seq[(String, DataType, DataType)] = {
    val names = PublicOutputNames.of(meta.properties)
    val types = stored.fields.map(f => f.name.toLowerCase(Locale.ROOT) -> f.dataType).toMap
    visible.fields.toSeq.flatMap { field =>
      val retyped = types
        .get(names.physical(field.name).toLowerCase(Locale.ROOT))
        .filterNot(DataType.equalsIgnoreNullability(_, field.dataType))
        .map(storedType => (field.name, storedType, field.dataType))
      field.dataType match {
        case _: DecimalType                                            => retyped
        case _ if ranked.contains(field.name.toLowerCase(Locale.ROOT)) => retyped
        case _                                                         => None
      }
    }
  }

  /** The columns a ranking function feeds in `meta`'s definition, with the types it gives them, when `stored` holds a
    * numeric column of the public view other than a DECIMAL at another type, as a build before #480 stored them.
    */
  private def rankedColumns(
      definition: => LogicalPlan,
      meta: MvMetadata,
      visible: StructType,
      stored: StructType
  ): Map[String, DataType] = {
    val names = PublicOutputNames.of(meta.properties)
    val types = stored.fields.map(f => f.name.toLowerCase(Locale.ROOT) -> f.dataType).toMap
    val drifts = visible.fields.exists { field =>
      field.dataType.isInstanceOf[NumericType] && !field.dataType.isInstanceOf[DecimalType] &&
      types
        .get(names.physical(field.name).toLowerCase(Locale.ROOT))
        .exists(!DataType.equalsIgnoreNullability(_, field.dataType))
    }
    if (drifts) RankingCasts.definitionColumns(definition)
    else Map.empty[String, DataType]
  }

  private val SumPrefix   = "openivm_sum_"
  private val CountPrefix = "openivm_count_"

  /** Each hidden `AVG` sum, beside its count, that `stored` keeps at an integral type. */
  private def integralSums(stored: StructType): Seq[StructField] = {
    val names = stored.fields.map(_.name.toLowerCase(Locale.ROOT)).toSet
    stored.fields.toSeq.filter { field =>
      val name = field.name.toLowerCase(Locale.ROOT)
      name.startsWith(SumPrefix) && names.contains(CountPrefix + name.stripPrefix(SumPrefix)) &&
      (field.dataType match {
        case ByteType | ShortType | IntegerType | LongType => true
        case _                                             => false
      })
    }
  }

  /** This build's projection of a view whose backing table stores a DECIMAL column of its public view at another type
    * (#353, #375, #388, #427), or the sum of an `AVG` of integral values at their type, which this build's projection
    * sums in DOUBLE (#390), or whose recorded projection applies a function to a DECIMAL `AVG` it derives in DOUBLE,
    * which this build's projection derives exactly (#497), when that projection keeps the view's refresh type and
    * stores the public view's types. It recompiles the definition as a switch from FULL does, at most once a session
    * for a table it would not change.
    */
  private def retyped(
      spark: SparkSession,
      name: TableIdentifier,
      meta: MvMetadata,
      definition: => LogicalPlan,
      restoring: Option[Long]
  ): Option[Rederived] =
    if (!meta.usesBackingDataTable) None
    else
      Try {
        val log        = DeltaLog.forTable(spark, new Path(meta.location))
        val stored     = restoring.fold(StatementSnapshots.latest(log))(StatementSnapshots.version(log, _)).metadata.schema
        val public     = MvCommandHelper.sqlIdent(name)
        val visible    = StatementRelations.tables(spark, Seq(public), live = false)(public).schema
        val ranked     = rankedColumns(definition, meta, visible, stored)
        val drifted    = retypedColumns(meta, visible, stored, ranked.keySet)
        val summed     = integralSums(stored)
        val recorded   = meta.properties.getOrElse(SparkExpressionPrepass.RestoredInitialLoadProperty, "")
        val key        = Seq(meta.location, meta.querySql, recorded, stored.json)
        lazy val wraps = wrapsDoubleAverage(meta, definition)
        if ((drifted.isEmpty && summed.isEmpty && !wraps) || kept.contains(key)) None
        else {
          val rebuilt = Try {
            // The recompiled load keeps the type a table stores; the rebuilt table takes the definition's (#480).
            val retypedRanks = ranked.filter { case (column, _) =>
              drifted.exists(_._1.toLowerCase(Locale.ROOT) == column)
            }
            recompiled(spark, meta, retypedRanks).flatMap { recording =>
              recording
                .get(SparkExpressionPrepass.RestoredInitialLoadProperty)
                .flatMap { projection =>
                  val projected = spark.sql(SparkRefreshRewriter.nativeStatistics(projection)).schema
                  // A sum this build casts to DOUBLE can also take the cast's name.
                  val integral = integralSums(projected).map(_.name.toLowerCase(Locale.ROOT)).toSet
                  val resummed = summed.filterNot(sum => integral.contains(sum.name.toLowerCase(Locale.ROOT)))
                  // This build derives exactly an average the recorded projection derives in DOUBLE.
                  val exacter = wraps &&
                    ExactAverage.findAllMatchIn(projection).size > ExactAverage.findAllMatchIn(recorded).size
                  if (
                    retypedColumns(meta, visible, projected, ranked.keySet).isEmpty &&
                    (drifted.nonEmpty || resummed.nonEmpty || exacter)
                  ) Some((recording, resummed, exacter))
                  else None
                }
            }
          }.toOption.flatten
          if (rebuilt.isEmpty) {
            if (kept.size() >= 4096) kept.clear()
            kept.add(key)
          }
          rebuilt.map { case (properties, resummed, exacter) =>
            Rederived(
              properties,
              (drifted.map { case (column, storedType, publicType) =>
                s"stores `$column` as ${storedType.sql} where Spark gives ${publicType.sql}"
              } ++ resummed.map { sum =>
                s"keeps the sum `${sum.name}` of an AVG in ${sum.dataType.sql} where Spark sums it in DOUBLE"
              } ++ (if (exacter) Seq("applies a function to a DECIMAL AVG it derives in DOUBLE") else Nil))
                .mkString(", ")
            )
          }
        }
      }.toOption.flatten

  /** `meta`'s CREATE projection as this build records it for the definition over its sources' current columns: the
    * compiled and Spark initial loads a switch from FULL compiles, with each column of `ranked`, a column a ranking
    * function feeds, cast to the type the definition gives it. None when the definition no longer compiles to `meta`'s
    * refresh type.
    */
  private def recompiled(
      spark: SparkSession,
      meta: MvMetadata,
      ranked: Map[String, DataType]
  ): Option[Map[String, String]] = {
    val full     = meta.copy(properties = meta.properties ++ MvMetadata.refreshPolicyProperties(RefreshPolicy.Full))
    val prepared = RefreshPolicyTransition.prepare(spark, full, RefreshPolicy.Incremental)
    val recording =
      Seq(MvMetadata.CompiledInitialLoadSqlKey, SparkExpressionPrepass.RestoredInitialLoadProperty)
        .flatMap(property => prepared.properties.get(property).filter(_.nonEmpty).map(property -> _))
        .toMap
        .map {
          case (SparkExpressionPrepass.RestoredInitialLoadProperty, load) =>
            SparkExpressionPrepass.RestoredInitialLoadProperty ->
              RankingCasts.rewriteInitialLoad(CatalystSqlParser, load, ranked)
          case other => other
        }
    Some(recording).filter(_ => prepared.refreshType == meta.refreshType && recording.size == 2)
  }

  /** The CREATE projection a rebuild of `meta` records when it adopts its sources' new types (#476), or why no rebuild in
    * place can record the one a CREATE would. The projection `meta` recorded computes a column at the type its sources
    * gave it then, such as an exact DECIMAL `AVG` at the result type of its argument's earlier type or a DECIMAL
    * quotient rounded to its earlier scale, which turns a wider value into NULL or a wrong one (#491). The rebuild
    * records its definition compiled over their current columns, as a CREATE of it over them does, with every column a
    * ranking function feeds at the definition's type. One that carries hidden ordinal keys keeps the projection it
    * recorded, which only a CREATE derives, where that computes each column as the recompiled one does. Empty when
    * `meta` records no projection.
    */
  def forRetypedSources(spark: SparkSession, meta: MvMetadata): Either[String, Map[String, String]] =
    meta.properties
      .get(SparkExpressionPrepass.RestoredInitialLoadProperty)
      .filter(_ => meta.refreshType != RefreshTypeCode.FullRefresh && meta.refreshType != RefreshTypeCode.Static)
      .fold[Either[String, Map[String, String]]](Right(Map.empty)) { recordedLoad =>
        Try {
          val stored = DeltaLog.forTable(spark, new Path(meta.location)).update().metadata.schema
          val ranked = RankingCasts.definitionColumns(StatementSnapshots.analysis(spark, meta.querySql))
          // The recompiled load casts only the ones the table already stores at the definition's type.
          recompiled(spark, meta, ranked -- RankingCasts.storedAsDefined(ranked, stored).keySet)
        }.toOption.flatten match {
          case None => Left("its definition no longer compiles to its refresh type over their current columns")
          case Some(recording) if !meta.properties.contains(HiddenOrdinalKeys.Property) => Right(recording)
          case Some(recording) =>
            def computed(load: String) = spark.sql(SparkRefreshRewriter.nativeStatistics(load)).schema
            val now                    = computed(recording(SparkExpressionPrepass.RestoredInitialLoadProperty))
            val kept                   = computed(recordedLoad)
            val retyped = now.fields.exists { column =>
              kept.fields.exists(k =>
                k.name.equalsIgnoreCase(column.name) && !DataType.equalsIgnoreNullability(k.dataType, column.dataType)
              )
            }
            if (retyped) Left("it carries hidden ordinal keys in a projection only a CREATE derives")
            else Right(Map.empty)
        }
      }

  /** Whether a refresh can rewrite `meta`'s backing table with the column types of `rederived`'s projection: Delta's
    * schema overwrite rewrites a table without partition columns, clustering, NOT NULL columns or CHECK constraints,
    * and [[BackingRetype]] one that keeps them, when the projection holds every column they name (#451).
    */
  def rebuildsInPlace(spark: SparkSession, meta: MvMetadata, rederived: Rederived): Boolean =
    meta.usesBackingDataTable && Try {
      val head = DeltaLog.forTable(spark, new Path(meta.location)).update()
      !BackingRetype.keepsLayout(head, meta.clusterColumns) ||
      (meta.properties ++ rederived.properties)
        .get(SparkExpressionPrepass.RestoredInitialLoadProperty)
        .exists { projection =>
          val projected = spark.sql(SparkRefreshRewriter.nativeStatistics(projection)).schema
          BackingRetype.unkept(spark, head, meta.clusterColumns, projected).isEmpty
        }
    }.getOrElse(false)

  /** Whether a commit after the version `meta` records changed its table's schema, and its table is back at that
    * version's schema: a rebuild that stopped after it wrote leaves it so once a driver that lost its journal restored
    * the table (#494).
    */
  def interruptedRebuild(spark: SparkSession, meta: MvMetadata): Boolean =
    Try {
      val log  = DeltaLog.forTable(spark, new Path(meta.location))
      val head = log.update()
      head.version > meta.lastVersion && {
        val recorded = StatementSnapshots.version(log, meta.lastVersion).metadata.schema
        head.metadata.schema == recorded &&
        log
          .commits(meta.lastVersion + 1L, failOnDataLoss = false)
          .takeWhile(_._1 <= head.version)
          .exists(_._2.exists {
            case metadata: Metadata => metadata.schema != recorded
            case _                  => false
          })
      }
    }.getOrElse(false)

  /** The refusal of a refresh of `view` whose rows follow a projection this build no longer records.
    *
    * @param earlier      what that projection does, as [[Rederived.earlier]] names it
    * @param redefinition what rebuilds the view when no refresh can rewrite its table in place
    * @param interrupted  whether a rebuild of the view stopped after it wrote the view's table and was undone, as
    *                     [[interruptedRebuild]] finds, rather than an earlier build recording the projection
    */
  def refusal(
      view: String,
      strict: Boolean,
      earlier: String,
      redefinition: Option[String],
      interrupted: Boolean = false
  ): AnalysisException = {
    val why =
      if (strict) "INCREMENTAL STRICT never recomputes a view"
      else "no refresh can rewrite its Delta table in place with this build's columns"
    val remedy =
      redefinition.getOrElse(
        s"Rebuild it in place, keeping its policy, with ${MvCommandHelper.fullRefreshRecovery(view)}"
      )
    val cause =
      if (interrupted)
        s"$view's rebuild stopped before it completed and was undone, so its recorded projection still $earlier, " +
          "and no refresh can make its rows exact"
      else
        s"$view was created by an earlier build whose CREATE projection $earlier, and its rows follow that projection, " +
          "so no refresh can make them exact"
    error(s"$cause, and $why. $remedy. No source cursor or target rows were advanced.")
  }

  def error(message: String): AnalysisException =
    new AnalysisException("_LEGACY_ERROR_TEMP_2273", Map("message" -> s"$ErrorClass: $message"))
}
