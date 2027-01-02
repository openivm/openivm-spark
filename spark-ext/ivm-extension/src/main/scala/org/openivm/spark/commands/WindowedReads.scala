package org.openivm.spark.commands

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.hadoop.fs.{FileSystem, Path}
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.expressions.{Left => _, Right => _, _}
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, Count, Max, Min, Sum}
import org.apache.spark.sql.catalyst.plans.logical.{
  Aggregate,
  Filter,
  Generate,
  LocalRelation,
  LogicalPlan,
  Project,
  SubqueryAlias,
  Union,
  View,
  Window
}
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.actions.CommitInfo
import org.apache.spark.sql.functions.{col, xxhash64}
import org.apache.spark.sql.types._
import org.apache.spark.storage.StorageLevel
import org.openivm.spark.common.{CdfChangeAvailability, DeltaSourceChanges, MvProjectionSource}
import org.openivm.spark.common.DeltaCommits._

import java.util.UUID
import scala.collection.mutable
import scala.jdk.CollectionConverters._
import scala.util.Try
import scala.util.control.NonFatal

private[commands] object WindowedReads {
  import MaintainedReads.{Generation, Outcome, Policy, Summary, plain, rowsOf}

  final case class Windowed(window: Window, reads: Seq[(String, LogicalPlan)])

  private def local(p: LogicalPlan): Option[LogicalPlan] = p match {
    case p: Project if p.projectList.forall(plain)  => Some(p.child)
    case g: Generate if MaintainedReads.rowLocal(g) => Some(g.child)
    case f: Filter if plain(f.condition)            => Some(f.child)
    case s: SubqueryAlias                           => Some(s.child)
    case v: View                                    => Some(v.child)
    case _                                          => None
  }

  private def window(p: LogicalPlan): Option[Window] = p match {
    case w: Window => Some(w)
    case _         => local(p).flatMap(window)
  }

  // Equal sort keys must imply identical input tuples: otherwise rerunning a ROWS frame on a different physical
  // order can assign a different result to distinguishable peers. A projected STRUCT(*) fixes each of its fields.
  private def safe(w: Window): Boolean = {
    def exact(t: DataType): Boolean = t match {
      case BooleanType | ByteType | ShortType | IntegerType | LongType | StringType | DateType | TimestampType => true
      case _: DecimalType                                                                                      => true
      case s: StructType =>
        s.fields.forall(f => f.name.matches("[A-Za-z_][A-Za-z_0-9]*") && exact(f.dataType)) &&
        s.fieldNames.map(_.toLowerCase(java.util.Locale.ROOT)).distinct.length == s.length
      case _ => false
    }
    def defs(p: LogicalPlan): Map[ExprId, Expression] = p match {
      case p: Project if p.projectList.forall(plain) =>
        defs(p.child) ++ p.projectList.collect { case a: Alias => a.exprId -> a.child }
      case _ => local(p).map(defs).getOrElse(Map.empty)
    }
    val defined = defs(w.child)
    def fixed(e: Expression, seen: Set[ExprId]): Set[ExprId] = e match {
      case a: Attribute if !seen(a.exprId) =>
        Set(a.exprId) ++ defined.get(a.exprId).toSeq.flatMap(fixed(_, seen + a.exprId))
      case s: CreateNamedStruct => s.valExprs.flatMap(fixed(_, seen)).toSet
      case _                    => Set.empty
    }
    val covered = (w.partitionSpec ++ w.orderSpec.map(_.child)).flatMap(fixed(_, Set.empty)).toSet
    def determined(a: Attribute, seen: Set[ExprId]): Boolean = covered(a.exprId) ||
      (!seen(a.exprId) && defined.get(a.exprId).exists(_.references.forall(determined(_, seen + a.exprId))))
    w.partitionSpec.nonEmpty && w.partitionSpec.forall(_.isInstanceOf[Attribute]) && w.orderSpec.nonEmpty &&
    w.expressions.forall(plain) && w.child.output.forall(a => exact(a.dataType) && determined(a, Set.empty)) &&
    w.windowExpressions.forall {
      case Alias(WindowExpression(a: AggregateExpression, _), _) =>
        a.aggregateFunction match {
          case _: Max | _: Min | _: Sum | _: Count => exact(a.dataType)
          case _                                   => false
        }
      case Alias(WindowExpression(_: RowNumber | _: Rank | _: DenseRank, _), _) => true
      case _                                                                    => false
    }
  }

  def detect(
      child: LogicalPlan,
      sourceOf: LogicalPlan => Option[String],
      candidates: java.util.Set[LogicalPlan]
  ): Option[Windowed] = {
    def reads(p: LogicalPlan): Option[Seq[(String, LogicalPlan)]] = sourceOf(p) match {
      case Some(name) => if (candidates.contains(p)) Some(Seq(name -> p)) else None
      case None =>
        p match {
          case u: Union if !u.byName && !u.allowMissingCol =>
            val parts = u.children.map(reads)
            if (parts.forall(_.isDefined)) Some(parts.flatten.flatten) else None
          case _ => local(p).flatMap(reads)
        }
    }
    for { w <- window(child) if safe(w); input <- reads(w.child) if input.nonEmpty } yield Windowed(w, input)
  }

  private val mapper     = new ObjectMapper
  private val Key        = "_ivm_window_partition"
  private val MaxTouched = 10000
  private val CopyName   = "copy-[0-9a-f-]{36}".r
  private case class Copy(name: String, tableId: String, version: Long)
  private case class Cut(versions: Map[String, Long], copy: Copy) {
    def json: String = {
      val root = mapper.createObjectNode().put("copy", copy.name).put("id", copy.tableId).put("version", copy.version)
      val v    = root.putObject("inputs")
      versions.foreach { case (name, version) => v.put(name, version) }
      mapper.writeValueAsString(root)
    }
  }
  private def receipt(spark: SparkSession, g: Generation): Option[Cut] = for {
    commit   <- MaintainedReads.firstCommit(spark, g.path)
    metadata <- commit.userMetadata
    cut <- Try {
      val n       = mapper.readTree(metadata)
      val copy    = n.path("copy").asText()
      val tableId = n.path("id").asText()
      require(CopyName.pattern.matcher(copy).matches() && UUID.fromString(tableId).toString == tableId)
      def version(value: com.fasterxml.jackson.databind.JsonNode): Long = {
        require(value.isIntegralNumber && value.canConvertToLong && value.longValue() >= 0L)
        value.longValue()
      }
      val inputs = n.path("inputs")
      require(inputs.isObject && inputs.size() > 0)
      Cut(
        inputs.fieldNames().asScala.map(k => k -> version(inputs.get(k))).toMap,
        Copy(copy, tableId, version(n.path("version")))
      )
    }.toOption
  } yield cut

  def prepare(
      input: ClockedCdf.Inputs,
      pinned: Aggregate,
      unbound: Aggregate,
      summary: Summary,
      inputs: Seq[(CdfCreateSnapshots.Source, Policy)],
      dir: Path,
      fs: FileSystem,
      recorded: mutable.ArrayBuffer[Outcome],
      build: LogicalPlan => DataFrame,
      merge: (DataFrame, LogicalPlan, LogicalPlan, DataFrame => DataFrame) => Option[DataFrame]
  ): Generation = {
    val spark    = input.spark
    val w        = window(unbound.child).get
    val spec     = summary.windowed.get
    val names    = w.child.output.indices.map(i => s"i$i")
    val keys     = w.partitionSpec.map(e => names(w.child.output.indexWhere(_.semanticEquals(e))))
    val versions = inputs.map { case (s, _) => s.name -> s.version }.toMap
    val version  = versions(summary.input)
    def evidence(kind: String, reason: Option[String], old: Option[Cut], details: Seq[(String, Long)] = Nil): Unit =
      recorded += Outcome(
        summary.input,
        kind,
        reason,
        version,
        old.map(_.versions(summary.input)),
        details,
        Some("windowed")
      )
    def copyOf(p: LogicalPlan): DataFrame =
      rowsOf(spark, p).toDF(names: _*).withColumn(Key, xxhash64(keys.map(col): _*))
    def over(rows: DataFrame): LogicalPlan = {
      val data = rows.select(names.map(col): _*).queryExecution.analyzed
      val aligned = w.child.output.zip(data.output).map { case (a, v) =>
        require(DataType.equalsIgnoreNullability(a.dataType, v.dataType))
        Alias(v, a.name)(exprId = a.exprId, qualifier = a.qualifier, explicitMetadata = Some(a.metadata))
      }
      unbound.child.transformDown { case node if node eq w => w.copy(child = Project(aligned, data)) }
    }
    def saved(rows: DataFrame, cp: Copy): Generation = {
      val g = Generation(version, new Path(dir, f"v$version%020d-${UUID.randomUUID()}"))
      rows.write.format("delta").option("userMetadata", Cut(versions, cp).json).save(g.path.toString)
      g
    }
    def at(cp: Copy): DataFrame = spark.read
      .format("delta")
      .option("versionAsOf", cp.version)
      .option("ignoreMissingFiles", "false")
      .option("ignoreCorruptFiles", "false")
      .load(new Path(dir, cp.name).toString)
    def rebuild(reason: String, old: Option[Cut]): Generation = {
      val path = new Path(dir, s"copy-${UUID.randomUUID()}")
      try {
        copyOf(window(pinned.child).get.child).write.format("delta").partitionBy(Key).save(path.toString)
        val head = DeltaLog.forTable(spark, path).update()
        require(head.version == 0L)
        val cp = Copy(path.getName, head.metadata.id, 0L)
        val g  = saved(build(over(at(cp))), cp)
        evidence("rebuilt", Some(reason), old)
        g
      } catch { case NonFatal(e) => MaintainedReads.delete(spark, fs, path); throw e }
    }
    // One source may move without the first one moving: the primary version in the directory name alone
    // does not order these states. Never retire a cut newer than the one this refresh pinned.
    def eligible(g: Generation, cut: Cut): Boolean = cut.versions.keySet == versions.keySet &&
      cut.versions(summary.input) == g.version && cut.versions.forall { case (n, v) => v <= versions(n) }
    val existing = MaintainedReads.list(fs, dir).map(g => g -> receipt(spark, g))
    val earlier = existing
      .collect { case (g, Some(cut)) if eligible(g, cut) => g -> cut }
      .sortBy { case (_, cut) => -cut.versions.valuesIterator.map(BigInt(_)).sum }
    val base = earlier.view.flatMap { case (g, cut) =>
      MaintainedReads.read(spark, g).map(rows => (g, cut, rows))
    }.headOption
    def advance(g: Generation, cut: Cut, held: DataFrame): Either[String, Generation] = {
      val path = new Path(dir, cut.copy.name)
      val log  = DeltaLog.forTable(spark, path)
      val head = log.update()
      if (head.metadata.id != cut.copy.tableId || !DeltaInputRefresh.provesMaintenance(log, cut.copy.version, head))
        return Left("window_copy_changed")
      val cp = cut.copy.copy(version = head.version)
      if (cut.versions == versions) {
        evidence("reused", None, Some(cut))
        return Right(g)
      }
      val cached                          = mutable.ArrayBuffer.empty[DataFrame]
      def cache(df: DataFrame): DataFrame = { cached += df.persist(StorageLevel.MEMORY_AND_DISK); df }
      try {
        val plans = inputs.collect {
          case (s, policy) if cut.versions(s.name) < s.version =>
            s -> DeltaSourceChanges.plan(
              input.pinned.verifiedLog(spark, s),
              s.tableId,
              cut.versions(s.name),
              s.version,
              policy.mode,
              policy.skip,
              policy.managed,
              policy.read
            )
        }
        if (plans.exists(_._2.overwrites.nonEmpty)) return Left("input_replaced")
        val images = plans.collect {
          case (s, plan) if plan.accepted.nonEmpty =>
            s.name -> cache(
              MvProjectionSource.project(
                plan.read(spark),
                s.schema,
                Seq("_change_type"),
                MvProjectionSource.outputNames(spark, s.name)
              )
            )
        }.toMap
        def side(tags: String*): DataFrame = {
          val sourceOf = WindowRefreshSources
            .resolve(spark, versions.keys.toSeq)
            .getOrElse(throw new IllegalStateException("Ambiguous window change inputs"))
          val visited = mutable.ArrayBuffer.empty[String]
          def replay(p: LogicalPlan): LogicalPlan = sourceOf(p) match {
            case None =>
              require(p.children.nonEmpty, "Unbound leaf in window change replay")
              p.withNewChildren(p.children.map(replay))
            case Some(n) =>
              visited += n
              images.get(n).fold[LogicalPlan](LocalRelation(p.output)) { df =>
                val data = df.where(col("_change_type").isin(tags: _*)).queryExecution.analyzed
                val aligned = p.output.map { a =>
                  val matches = data.output.filter(_.name.equalsIgnoreCase(a.name))
                  require(matches.size == 1 && DataType.equalsIgnoreNullability(matches.head.dataType, a.dataType))
                  Alias(matches.head, a.name)(
                    exprId = a.exprId,
                    qualifier = a.qualifier,
                    explicitMetadata = Some(a.metadata)
                  )
                }
                Project(aligned, data)
              }
          }
          val replayed = replay(w.child)
          require(visited.toVector == spec.reads.map(_._1), "Window change replay did not bind the same inputs")
          copyOf(replayed)
        }
        val added   = cache(side("insert", "update_postimage"))
        val removed = cache(side("delete", "update_preimage"))
        val touched =
          added.select(Key).union(removed.select(Key)).distinct().limit(MaxTouched + 1).collect().map(_.getLong(0))
        if (touched.length > MaxTouched) Left("too_many_window_partitions")
        else if (touched.isEmpty) {
          val next = saved(held, cp)
          evidence("updated", None, Some(cut), Seq("window_partitions" -> 0L))
          Right(next)
        } else {
          val predicate = touched.mkString(s"$Key IN (", ",", ")")
          val before    = cache(at(cp).where(predicate).select((names :+ Key).map(col): _*))
          val available = before.union(added)
          if (!removed.exceptAll(available).isEmpty) return Left("window_copy_mismatch")
          val after = cache(available.exceptAll(removed))
          var next  = Option.empty[Generation]
          merge(
            held,
            over(after),
            over(before),
            rows => {
              // The aggregate receipt is published last. A failed or concurrent copy write can only force a rebuild:
              // its commit must immediately follow our pinned parent and carry this writer's unique token.
              val token = UUID.randomUUID().toString
              after.write
                .format("delta")
                .mode("overwrite")
                .option("replaceWhere", predicate)
                .option("userMetadata", token)
                .save(path.toString)
              val expected = cp.version + 1
              val committed = log.commits(expected, failOnDataLoss = true).take(1).exists { case (v, actions) =>
                v == expected && actions.exists {
                  case info: CommitInfo => info.userMetadata.contains(token); case _ => false
                }
              }
              require(committed && log.update().metadata.id == cp.tableId, "Window copy parent changed")
              next = Some(saved(rows, cp.copy(version = expected)))
              rows
            }
          )
          next.foreach(_ => evidence("updated", None, Some(cut), Seq("window_partitions" -> touched.length.toLong)))
          next.toRight("extremum_deleted")
        }
      } finally cached.foreach(_.unpersist())
    }
    val ready = base match {
      case None => rebuild("no_state", None)
      case Some((g, cut, held)) =>
        val result =
          try advance(g, cut, held)
          catch {
            case NonFatal(e) if CdfChangeAvailability.isChangeDataUnavailable(e) => Left("history_unavailable")
          }
        result.fold(rebuild(_, Some(cut)), identity)
    }
    val keep     = earlier.take(2).map(_._1.path).toSet + ready.path ++ base.map(_._1.path)
    val retired  = earlier.map(_._1).filterNot(g => keep(g.path))
    val gone     = retired.map(_.path).toSet
    val kept     = existing.filterNot { case (g, _) => gone(g.path) }
    val receipts = kept.map(_._2) :+ receipt(spark, ready)
    retired.foreach(g => MaintainedReads.delete(spark, fs, g.path))
    if (receipts.forall(_.isDefined)) {
      val live = receipts.flatten.map(_.copy.name).toSet
      fs.listStatus(dir).filter(_.isDirectory).map(_.getPath).foreach { path =>
        if (CopyName.pattern.matcher(path.getName).matches() && !live(path.getName))
          MaintainedReads.delete(spark, fs, path)
      }
    }
    ready
  }
}
