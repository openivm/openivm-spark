package org.openivm.spark.commands

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.delta.{DeltaOperations, Snapshot}
import org.apache.spark.sql.delta.actions.{Action, AddFile, CommitInfo, DeletionVectorDescriptor}
import org.apache.spark.sql.openivm.SparkSessionAccess
import org.openivm.spark.common.{
  CdfChangeAvailability,
  CdfChangePropagation,
  CdfWatermarkCatalog,
  ChangeBatch,
  ChangeWatermark,
  DeltaCommitClassifier,
  DeltaTableVersion,
  MvMetadata,
  RewriteLineage,
  StagingCatalog
}

import java.net.{URI, URLDecoder, URLEncoder}
import java.nio.charset.StandardCharsets
import scala.util.Try

/** Ties each Delta commit of a refresh to the refresh that wrote it.
  *
  * A refresh starts from the state its catalog acknowledges. Its commit tag carries a binding of that state: the
  * view's generation (name, definition, location, Delta table ID and creation time), its acknowledged target
  * version, its properties and its source cursors. Once the refresh knows its source interval, the tag also carries
  * where that interval ends for each source, and every tag carries the target's Delta table ID so that a later
  * reader can tell the view's own commits from foreign ones. An intercept refresh also states the parts of its
  * starting state that its predecessor published only after its own commits: the consumed staging cut and, under the
  * intercept witness, the completed-refresh token.
  */
private[commands] object RefreshCommitEvidence {
  private val json = new ObjectMapper()

  // A recorded state a refresh can start from, with its acknowledged source cursors.
  private final case class Start(state: MvMetadata, from: Map[String, Long])

  /** The acknowledged CDF cursor of each of `meta`'s sources: the later of `view`'s live cursor and the cursor its
    * properties record, where a refresh's change collection starts. A source with neither has no entry.
    */
  def cursors(spark: SparkSession, view: String, meta: MvMetadata): Map[String, Long] = {
    val live  = CdfWatermarkCatalog.getAll(spark, view, meta.sourceTables)
    val saved = meta.changeWatermarks.collect { case (source, ChangeWatermark.DeltaVersion(v)) => source -> v }
    meta.sourceTables.distinct.flatMap { source =>
      (live.get(source).toSeq ++ saved.get(source)).reduceOption(_ max _).map(source -> _)
    }.toMap
  }

  /** The binding of every refresh that starts from the acknowledged state `meta` with source `cursors` and, in
    * intercept mode, the staging records the view has consumed (`consumed`, see [[InterceptRefreshInput.cut]]).
    */
  def binding(meta: MvMetadata, cursors: Map[String, Long], consumed: Option[String] = None): String = {
    val sources = meta.sourceTables.sorted
    val fields = Array(
      DeltaCommitClassifier.RefreshCommit,
      MvCommandHelper.metaName(meta.name),
      meta.querySql,
      meta.refreshType.toString,
      meta.refreshTypeName,
      meta.lastVersion.toString,
      meta.sourceSchemaFingerprint,
      meta.location,
      Option(meta.createdAt).fold("")(_.getTime.toString)
    ) ++ sources ++ meta.properties.toArray.sorted.flatMap { case (key, value) => Array(key, value) } ++
      sources.flatMap(source => Array(source, cursors.get(source).fold("")(_.toString))) ++
      consumed.toArray.flatMap(cut => Array("consumed", cut))
    RewriteLineage.sha256Utf8(json.writeValueAsString(fields))
  }

  /** Tags this session's later commits with `binding`, the target's Delta table ID `target`, the id of the refresh
    * `refresh` that stages their changes, once known the end of each source's interval and, for an intercept
    * refresh, the consumed cut `consumed` and the completed-refresh token `token` that `binding` covers.
    */
  def tag(
      spark: SparkSession,
      binding: String,
      sources: Seq[String],
      batches: Option[Seq[ChangeBatch]],
      target: Option[String],
      refresh: String,
      consumed: Option[String] = None,
      token: Option[String] = None
  ): Unit = {
    val ends = batches.map { pending =>
      val consumed = CdfChangePropagation.consumedVersions(pending)
      sources.sorted
        .map(source => consumed.collectFirst { case (table, end) if table.equalsIgnoreCase(source) => end.toString })
        .map(_.getOrElse(""))
        .mkString(",")
    }
    spark.conf.set(
      DeltaCommitClassifier.RefreshEvidenceKey,
      s";b=$binding" + target.fold("")(id => s";mv=$id") +
        s";id=${DeltaCommitClassifier.refreshIdField(refresh)}" + ends.fold("")(end => s";x=$end") +
        consumed.fold("")(cut => s";c=${encode(cut)}") + token.fold("")(value => s";t=${encode(value)}")
    )
    spark.conf.set(
      DeltaCommitClassifier.CommitUserMetadataKey,
      DeltaCommitClassifier.tagged(spark, DeltaCommitClassifier.RefreshCommit)
    )
  }

  /** The acknowledged snapshot `meta` records, when every commit after it through `head` is proven to come from a
    * chain of refreshes that started from that state. The commits form runs that each carry one binding. The first
    * run must carry `binding`. Each later run must carry exactly the binding of the state that the run before it
    * published, as that run's evidence determines it: the version of one of the commits of its last refresh, and for
    * each source interval that refresh states, its end as the source's cursor and change watermark. An intercept run
    * also states the consumed cut it started from and, under the intercept witness, the completed-refresh token of
    * the refresh it followed, which that refresh published only after its own commits. Each interval a run states
    * needs positive evidence for both bounds: it starts no earlier than the cursor of the state the run started from,
    * `cursors` for the first run, and ends no later than the source's current version. A missing cursor or an
    * unreadable source version leaves the interval unproven. No commit may be missing, and every file that a restore
    * re-adds must still exist. Anything else, unreadable history included, is unproven.
    */
  def provenBase(
      spark: SparkSession,
      meta: MvMetadata,
      binding: String,
      cursors: Map[String, Long],
      head: Snapshot
  ): Option[Snapshot] =
    Try {
      val log   = head.deltaLog
      val first = meta.lastVersion + 1L
      val commits = log
        .getChanges(first, failOnDataLoss = false)
        .takeWhile(_._1 <= head.version)
        .map { case (version, actions) => version -> actions.toVector }
        .toVector
      val sources      = meta.sourceTables.sorted
      lazy val current = sources.map(source => DeltaTableVersion.latestOption(spark, source))
      // The end of each source's interval, or `None` for a source the refresh consumed nothing from.
      def ends(x: String): Option[Seq[Option[Long]]] = {
        val values = x.split(",", -1).toSeq
        val parsed = values.map(value => if (value.isEmpty) Some(None) else Try(value.toLong).toOption.map(Some(_)))
        if (values.length == sources.length && parsed.forall(_.isDefined)) Some(parsed.flatten) else None
      }
      def interval(from: Map[String, Long], x: String): Boolean =
        ends(x).exists(_.zipWithIndex.forall {
          case (None, _)      => true
          case (Some(end), i) => from.get(sources(i)).exists(_ <= end) && current(i).exists(end <= _)
        })
      val target = meta.properties.get(MvMetadata.TargetDeltaTableIdKey)
      def evidence(actions: Seq[Action]): Option[Map[String, String]] =
        actions
          .collectFirst { case info: CommitInfo => info }
          .flatMap(_.userMetadata)
          .flatMap(DeltaCommitClassifier.refreshEvidence)
          .filter { fields =>
            fields.keySet.subsetOf(Set("b", "mv", "id", "x", "c", "t")) && fields.contains("b") &&
            fields.get("mv").forall(id => target.contains(id))
          }
      val tagged = commits.flatMap { case (version, actions) => evidence(actions).map(version -> _) }
      val runs = tagged.foldLeft(Vector.empty[Vector[(Long, Map[String, String])]]) { (runs, commit) =>
        if (runs.lastOption.exists(_.head._2("b") == commit._2("b"))) runs.init :+ (runs.last :+ commit)
        else runs :+ Vector(commit)
      }
      // The states a run's successor can have started from: the run's last refresh published one of its own commit
      // versions together with the end of each interval it consumed.
      def published(start: Start, run: Seq[(Long, Map[String, String])]): Seq[Start] = {
        val last = run.filter(_._2.get("id") == run.last._2.get("id"))
        last.flatMap(_._2.get("x")).distinct match {
          case Seq() => last.map(commit => start.copy(state = start.state.copy(lastVersion = commit._1)))
          case Seq(x) =>
            ends(x).toSeq.flatMap { values =>
              val saved = start.state.changeWatermarks.collect { case (source, ChangeWatermark.DeltaVersion(v)) =>
                source -> v
              }
              val consumed = sources.zip(values).collect { case (source, Some(end)) =>
                source -> saved.get(source).fold(end)(math.max(_, end))
              }
              val properties = start.state.properties ++ MvMetadata.changeWatermarkProperties(consumed.map {
                case (source, end) => source -> ChangeWatermark.DeltaVersion(end)
              }.toMap)
              last.map { commit =>
                Start(start.state.copy(lastVersion = commit._1, properties = properties), start.from ++ consumed)
              }
            }
          case _ => Seq.empty
        }
      }
      // The state a later run started from, with the consumed cut and completed-refresh token its evidence states.
      def stated(start: Start, fields: Map[String, String]): Option[(Start, Option[String])] = {
        val cut   = fields.get("c").map(decode)
        val token = fields.get("t").map(decode)
        if (cut.exists(_.isEmpty) || token.exists(_.isEmpty)) None
        else {
          val state = token.flatten.fold(start.state) { value =>
            start.state.copy(properties =
              start.state.properties.updated(StagingCatalog.CompletedRefreshTokenKey, value)
            )
          }
          Some(start.copy(state = state) -> cut.flatten)
        }
      }
      val chained = runs.zipWithIndex.foldLeft(Option(Seq(Start(meta, cursors)))) {
        case (Some(starts), (run, index)) =>
          val fields = run.head._2
          starts
            .flatMap(start => if (index == 0) Some(start -> None) else stated(start, fields))
            .collectFirst {
              case (start, cut)
                  if fields("b") ==
                    (if (index == 0) binding else RefreshCommitEvidence.binding(start.state, start.from, cut)) =>
                start
            }
            .filter(start => run.forall(_._2.get("x").forall(interval(start.from, _))))
            .map(published(_, run))
        case (None, _) => None
      }
      if (commits.map(_._1) != (first to head.version) || tagged.size != commits.size || chained.isEmpty) None
      else {
        val base = log.getSnapshotAt(meta.lastVersion)
        if (base.version == meta.lastVersion && base.metadata.id == head.metadata.id && restorable(spark, base, head))
          Some(base)
        else None
      }
    }.toOption.flatten

  /** Restores `base`'s files and metadata in the commit directly after `head` and returns its version. Delta refuses
    * that commit when another commit followed `head`, so nothing outside the inspected history is undone.
    */
  def restore(spark: SparkSession, base: Snapshot, head: Snapshot): Long = {
    val (added, retired) = difference(base, head)
    val now              = System.currentTimeMillis()
    SparkSessionAccess.withActiveSession(spark) {
      head.deltaLog.withNewTransaction(None, Some(head)) { txn =>
        if (base.metadata != head.metadata) txn.updateMetadata(base.metadata)
        val actions: Iterator[Action] =
          added.iterator.map(_.copy(dataChange = true)) ++
            retired.iterator.map(_.removeWithTimestamp(now, dataChange = true))
        txn
          .commitLarge(spark, actions, None, DeltaOperations.Restore(Some(base.version), None), Map.empty, Map.empty)
          ._1
      }
    }
  }

  /** Whether every file, and deletion vector, that restoring `base` over `head` re-adds still exists. VACUUM can
    * delete them once `head` no longer holds them.
    */
  private[commands] def restorable(spark: SparkSession, base: Snapshot, head: Snapshot): Boolean = {
    val conf = spark.sessionState.newHadoopConf()
    difference(base, head)._1.forall { file =>
      required(head.deltaLog.dataPath, file).forall(path => path.getFileSystem(conf).exists(path))
    }
  }

  /** The files, and deletion vectors, that `base` reads and `head` no longer holds, which no longer exist: what
    * VACUUM deleted after `head` retired them.
    */
  private[commands] def vacuumed(spark: SparkSession, base: Snapshot, head: Snapshot): Seq[Path] =
    CdfChangeAvailability.missingFiles(
      difference(base, head)._1.flatMap(required(head.deltaLog.dataPath, _)).distinct,
      spark.sessionState.newHadoopConf()
    )

  private def key(file: AddFile): (String, Option[String]) = file.path -> Option(file.deletionVector).map(_.uniqueId)

  private def encode(value: String): String = URLEncoder.encode(value, StandardCharsets.UTF_8.name())

  private def decode(value: String): Option[String] =
    Try(URLDecoder.decode(value, StandardCharsets.UTF_8.name())).toOption

  // Files live at `base` but not at `head`, and the reverse.
  private def difference(base: Snapshot, head: Snapshot): (Seq[AddFile], Seq[AddFile]) = {
    val before = base.allFiles.collect().map(file => key(file) -> file).toMap
    val after  = head.allFiles.collect().map(file => key(file) -> file).toMap
    (
      before.collect { case (k, file) if !after.contains(k) => file }.toSeq,
      after.collect { case (k, file) if !before.contains(k) => file }.toSeq
    )
  }

  /** The data file and deletion vector `file` reads. */
  private[commands] def required(dataPath: Path, file: AddFile): Seq[Path] = {
    val parsed = new Path(new URI(file.path))
    (if (parsed.isAbsolute) parsed else new Path(dataPath, parsed)) +:
      Option(file.deletionVector)
        .filter(_.storageType != DeletionVectorDescriptor.INLINE_DV_MARKER)
        .map(_.absolutePath(dataPath))
        .toSeq
  }
}
