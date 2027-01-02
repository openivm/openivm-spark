package org.openivm.spark.commands

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.hadoop.fs.Path
import org.apache.spark.internal.Logging
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.delta.{DeltaLog, DeltaOperations, Snapshot}
import org.apache.spark.sql.delta.actions.{Action, AddFile, CommitInfo, DeletionVectorDescriptor}
import org.apache.spark.sql.openivm.SparkSessionAccess
import org.openivm.spark.common.{
  CdfChangeAvailability,
  CdfChangePropagation,
  CdfWatermarkCatalog,
  ChangeBatch,
  ChangeFeedMode,
  ChangePropagationFactory,
  ChangeWatermark,
  DeltaCommitClassifier,
  DeltaSourcePolicy,
  DeltaTableVersion,
  MvMetadata,
  RewriteLineage,
  StagingCatalog,
  StagingChangeBatch,
  StagingDelta,
  StatementSnapshots
}
import org.openivm.spark.common.rocksdb.OpenIvmStateSync
import org.openivm.spark.common.DeltaCommits._

import java.net.{URI, URLDecoder, URLEncoder}
import java.nio.charset.StandardCharsets
import java.sql.Timestamp
import java.util.Locale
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
private[commands] object RefreshCommitEvidence extends Logging {
  private val json = new ObjectMapper()

  // The most combinations of cursors a chain's first run is matched from, past source commits that keep their rows.
  private val MaxAdvancedStarts = 1024L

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
    * intercept mode, the staging records the view has consumed (`consumed`, see [[InterceptRefreshInput.cut]]). It
    * leaves out what a refresh records for its own planning before it publishes, its compiled program and measured
    * costs: they describe no rows, and a refresh that stopped after recording them still started from `meta` (#389).
    */
  def binding(meta: MvMetadata, cursors: Map[String, Long], consumed: Option[String] = None): String = {
    val sources = meta.sourceTables.sorted
    val bound = meta.properties.filterNot { case (key, _) =>
      key.startsWith(MvMetadata.CompileCachePrefix) || key == MvMetadata.LastCostModelHintKey ||
      key == RecomputeDiff.ProgramMsProperty || key == RecomputeDiff.RecomputeMsProperty ||
      key == ExactTextCdf.ClockedGroupRowsProperty ||
      // A refused refresh records its refusal before it takes its commits back out, and a published one its key check:
      // neither changes what a refresh from the state writes.
      key == MvColumnContract.UniqueKeyRefusedProperty || key == MvColumnContract.UniqueKeyCheckedProperty
    }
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
    ) ++ sources ++ bound.toArray.sorted.flatMap { case (key, value) => Array(key, value) } ++
      sources.flatMap(source => Array(source, cursors.get(source).fold("")(_.toString))) ++
      consumed.toArray.flatMap(cut => Array("consumed", cut))
    RewriteLineage.sha256Utf8(json.writeValueAsString(fields))
  }

  /** Tags this session's later commits with `binding`, the target's Delta table ID `target`, the id of the refresh
    * `refresh` that stages their changes, once known the end of each source's interval and the staged changes it
    * consumes (see [[consumedStages]]) and, for an intercept refresh, the consumed cut `consumed` and the
    * completed-refresh token `token` that `binding` covers.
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
        batches.flatMap(staged(sources, _)).getOrElse("") +
        consumed.fold("")(cut => s";c=${encode(cut)}") + token.fold("")(value => s";t=${encode(value)}")
    )
    spark.conf.set(
      DeltaCommitClassifier.CommitUserMetadataKey,
      DeltaCommitClassifier.tagged(spark, DeltaCommitClassifier.RefreshCommit)
    )
  }

  /** Evidence field of the commits a Delta-input refresh writes its rows in: the intent it prepared, with the cut and
    * clock it publishes. A driver that restores OpenIVM state from before that refresh's publication reads the intent
    * there, and publishes the refresh as the driver that wrote it would have.
    */
  private[commands] val IntentField = "i"

  /** Runs `write` with `intent` in the refresh evidence of each commit it makes (see [[IntentField]]). Without refresh
    * evidence on the session, `write` runs as it is.
    */
  def withIntent[A](spark: SparkSession, intent: String)(write: => A): A =
    if (CommandConcurrencyInjection.refreshIntentOmitted) write else withField(spark, IntentField, intent)(write)

  private val CalendarField = "cal"

  def calendarWrite[A](spark: SparkSession, clock: String, bound: Option[String], sourceId: String)(write: => A): A =
    withField(spark, CalendarField, Seq(sourceId, bound.getOrElse(""), clock).mkString("\n"))(finalWrite(spark)(write))

  def calendarReceipt(fields: Map[String, String]): Option[(String, Option[String], String)] =
    fields.get(CalendarField).flatMap(decode).map(_.split("\n", -1)).collect { case Array(sourceId, bound, clock) =>
      (sourceId, Option(bound).filter(_.nonEmpty), clock)
    }

  private def withField[A](spark: SparkSession, field: String, value: String)(write: => A): A = {
    val evidence = spark.conf
      .getOption(DeltaCommitClassifier.RefreshEvidenceKey)
    val tag = spark.conf.getOption(DeltaCommitClassifier.CommitUserMetadataKey)
    evidence.fold(write) { fields =>
      val stamped = s"$fields;$field=${encode(value)}"
      spark.conf.set(DeltaCommitClassifier.RefreshEvidenceKey, stamped)
      tag.foreach(t =>
        spark.conf.set(DeltaCommitClassifier.CommitUserMetadataKey, DeltaCommitClassifier.marker(t) + stamped)
      )
      try write
      finally {
        spark.conf.set(DeltaCommitClassifier.RefreshEvidenceKey, fields)
        tag.foreach(spark.conf.set(DeltaCommitClassifier.CommitUserMetadataKey, _))
      }
    }
  }

  /** The intent that a commit's refresh evidence `fields` carry (see [[IntentField]]). */
  private[commands] def intentOf(fields: Map[String, String]): Option[String] =
    fields.get(IntentField).flatMap(decode)

  // The evidence of the staged changes an intercept refresh consumes: the digest of their staging paths, and for each
  // source in sorted order the latest stamp among them, empty for a source it consumes none of.
  private def staged(sources: Seq[String], batches: Seq[ChangeBatch]): Option[String] = {
    val deltas = batches.collect { case batch: StagingChangeBatch => batch.deltas }.flatten
    if (deltas.isEmpty) None
    else {
      val stamps = sources.sorted.map { source =>
        deltas
          .filter(_.baseTable.equalsIgnoreCase(source))
          .map(_.txnTs.getTime)
          .reduceOption(_ max _)
          .fold("")(_.toString)
      }
      Some(s";e=${stagedDigest(deltas)};w=${stamps.mkString(",")}")
    }
  }

  private def stagedDigest(deltas: Seq[StagingDelta]): String =
    RewriteLineage.sha256Utf8(json.writeValueAsString(deltas.map(_.stagingPath).distinct.sorted.toArray))

  /** The staged changes among `pending` that the refresh whose evidence is `fields` consumed: for each of `sources`,
    * those stamped no later than its latest stamp, when their staging paths have its digest. A base table stamps each
    * record after every earlier one, so the records staged after that refresh collected follow them.
    */
  def consumedStages(
      sources: Seq[String],
      fields: Map[String, String],
      pending: Seq[ChangeBatch]
  ): Option[Seq[StagingChangeBatch]] =
    for {
      digest <- fields.get("e")
      stamps <- fields.get("w").map(_.split(",", -1).toSeq).filter(_.length == sources.length)
      bounds <- sources.sorted
        .zip(stamps)
        .foldLeft(Option(Map.empty[String, Long])) {
          case (found, (_, "")) => found
          case (found, (source, stamp)) =>
            found.flatMap(map =>
              Try(stamp.toLong).toOption.map(limit => map + (source.toLowerCase(Locale.ROOT) -> limit))
            )
        }
      if pending.forall(_.isInstanceOf[StagingChangeBatch])
      batches = pending
        .collect { case batch: StagingChangeBatch =>
          val bound = bounds.get(batch.baseTable.toLowerCase(Locale.ROOT))
          batch.copy(deltas = batch.deltas.filter(delta => bound.exists(delta.txnTs.getTime <= _)))
        }
        .collect {
          case batch if batch.deltas.nonEmpty =>
            batch.copy(endWatermark = ChangeWatermark.TxnTs(new Timestamp(batch.deltas.map(_.txnTs.getTime).max)))
        }
      if stagedDigest(batches.flatMap(_.deltas)) == digest
    } yield batches

  /** Runs `write`, the last write of this session's refresh to its view's table, marking the commits it makes as that
    * refresh's final ones (see [[DeltaCommitClassifier.FinalCommitField]]): the next refresh adopts a stopped refresh
    * whose final commit it can prove instead of restoring it (#389). Without refresh evidence on the session, `write`
    * runs unmarked.
    */
  def finalWrite[A](spark: SparkSession)(write: => A): A =
    if (spark.conf.getOption(SealOnlyKey).contains("true") || unmarked(spark)) write else withFinalMark(spark)(write)

  private def withFinalMark[A](spark: SparkSession)(write: => A): A = {
    val evidence = spark.conf.getOption(DeltaCommitClassifier.RefreshEvidenceKey)
    val tag      = spark.conf.getOption(DeltaCommitClassifier.CommitUserMetadataKey)
    val marked = evidence.filterNot { fields =>
      DeltaCommitClassifier
        .refreshEvidence(DeltaCommitClassifier.RefreshCommit + fields)
        .forall(_.contains(DeltaCommitClassifier.FinalCommitField))
    }
    marked.fold(write) { fields =>
      // The writer lease fences the state this refresh publishes (#366), so its token goes with the final mark.
      OpenIvmStateSync.requireWriter(spark)
      val writer = OpenIvmStateSync
        .writerToken(spark)
        .fold("")(token => s";${DeltaCommitClassifier.WriterTokenField}=$token")
      val sealedFields = fields + writer + s";${DeltaCommitClassifier.FinalCommitField}=1"
      spark.conf.set(DeltaCommitClassifier.RefreshEvidenceKey, sealedFields)
      tag.foreach(t =>
        spark.conf.set(DeltaCommitClassifier.CommitUserMetadataKey, DeltaCommitClassifier.marker(t) + sealedFields)
      )
      try write
      finally {
        spark.conf.set(DeltaCommitClassifier.RefreshEvidenceKey, fields)
        tag.foreach(spark.conf.set(DeltaCommitClassifier.CommitUserMetadataKey, _))
      }
    }
  }

  /** Marks this session's refresh of the table at `log` complete before it publishes: when the last of its commits
    * after `version` that changes rows, metadata or protocol carries no final mark (see [[finalWrite]]), it commits
    * nothing but that mark. A mark that a later write of the refresh follows was set too early: a refresh stopped in
    * between would be published without that write, so tests refuse it (see [[StrictFinalMarksKey]]).
    *
    * @param own ids of the Delta transactions the refresh started
    */
  def seal(spark: SparkSession, log: DeltaLog, version: Long, own: Set[String]): Unit =
    if (!unmarked(spark)) DeltaCommitClassifier.ownWrites(log, version, own).foreach { writes =>
      if (writes.premature) {
        val message = s"A refresh of ${log.dataPath} wrote its table after a commit it marked final"
        if (spark.sparkContext.getConf.getBoolean(StrictFinalMarksKey, false)) throw new IllegalStateException(message)
        logWarning(s"[openivm-mv] $message")
      }
      if (writes.changed > 1)
        logInfo(
          s"[openivm-mv] refresh target='${log.dataPath}' outcome='multi_commit_refresh' commits=${writes.changed}"
        )
      if (!writes.marked) {
        logInfo(s"[openivm-mv] refresh target='${log.dataPath}' outcome='sealed_unmarked_refresh'")
        withFinalMark(spark) {
          SparkSessionAccess.withActiveSession(spark) {
            log.withNewTransaction(None, None)(_.commit(Nil, DeltaOperations.ManualUpdate))
          }
        }
      }
    }

  /** Test-only: refuse a refresh that writes its table after a commit it marked final. */
  private[spark] val StrictFinalMarksKey = "spark.openivm.test.strictFinalMarks"

  /** Test-only session setting: mark no write final, so every refresh that writes its table seals it instead. */
  private[spark] val SealOnlyKey = "spark.openivm.test.sealOnly"

  /** Test-only session setting: mark and seal nothing, as a release before #389 did, so that the next refresh restores
    * a refresh that stopped before publishing rather than publishing it.
    */
  private[spark] val UnmarkedKey = "spark.openivm.test.unmarkedRefreshes"

  private def unmarked(spark: SparkSession): Boolean = spark.conf.getOption(UnmarkedKey).contains("true")

  /** The acknowledged snapshot `meta` records, when every commit after it through `head` is proven to come from a
    * chain of refreshes that started from that state. The commits form runs that each carry one binding. The first
    * run must carry `binding`, or that of the state with some source cursors past commits that keep the source's rows,
    * metadata and protocol, as a refresh that found only those advances them without writing (#527). Each later run
    * must carry exactly the binding of the state that the run before it
    * published, as that run's evidence determines it: the version of one of the commits of its last refresh, and for
    * each source interval that refresh states, its end as the source's cursor and change watermark. An intercept run
    * also states the consumed cut it started from and, under the intercept witness, the completed-refresh token of
    * the refresh it followed, which that refresh published only after its own commits. Each interval a run states
    * needs positive evidence for both bounds: it starts no earlier than the cursor of the state the run started from,
    * `cursors` for the first run, and ends no later than the source's current version. A missing cursor or an
    * unreadable source version leaves the interval unproven. No commit may be missing, and every file that a restore
    * re-adds must still exist. Commits that only maintain the table, keeping its rows, metadata and protocol as
    * OPTIMIZE and VACUUM do, carry no evidence and may precede, interleave with or follow those refreshes. Anything
    * else, unreadable history included, is unproven.
    */
  def provenBase(
      spark: SparkSession,
      meta: MvMetadata,
      binding: String,
      cursors: Map[String, Long],
      head: Snapshot
  ): Option[Snapshot] =
    Try {
      chain(spark, meta, binding, cursors, head, head.version).filter(_.runs.nonEmpty).flatMap { _ =>
        val base = StatementSnapshots.version(head.deltaLog, meta.lastVersion)
        if (base.version == meta.lastVersion && base.metadata.id == head.metadata.id && restorable(spark, base, head))
          Some(base)
        else None
      }
    }.toOption.flatten

  /** A chain of stopped refreshes to publish (see [[adoptable]]).
    *
    * @param state   the state the last of them would have published
    * @param cursors its source cursors
    * @param refresh id of the last of them
    * @param fields  evidence of its final commit
    * @param runs    how many runs of one binding each the chain holds
    * @param through the last commit of the chain, which only maintenance follows
    */
  final case class Adoptable(
      state: MvMetadata,
      cursors: Map[String, Long],
      refresh: String,
      fields: Map[String, String],
      runs: Int,
      through: Long,
      writer: Option[String] = None
  )

  /** The state that a chain of refreshes proven from `meta` as [[provenBase]] proves it published through `head`,
    * with its source cursors, when the last of those refreshes marked its final commit (see [[finalWrite]]): it wrote
    * every row of that state, so the next refresh publishes the state instead of restoring `meta`'s version (#389).
    * Commits after the chain that only maintain the table, as OPTIMIZE and VACUUM do, keep those rows. The state
    * records `head`'s version and, for each source interval that refresh states, its end as the source's cursor and
    * change watermark.
    */
  def adoptable(
      spark: SparkSession,
      meta: MvMetadata,
      binding: String,
      cursors: Map[String, Long],
      head: Snapshot
  ): Option[Adoptable] =
    Try {
      val through = lastWritten(head.deltaLog, meta.lastVersion, head.version)
      chain(spark, meta, binding, cursors, head, through).filter(_.runs.nonEmpty).flatMap { proven =>
        val run     = proven.runs.last
        val refresh = run.last._2.get("id")
        val mine    = run.filter(_._2.get("id") == refresh)
        val own     = mine.map(_._1).toSet
        if (!DeltaCommitClassifier.finalMarked(proven.commits.collect { case (v, actions) if own(v) => actions })) None
        else
          for {
            id    <- refresh.flatMap(DeltaCommitClassifier.refreshIdOf)
            start <- proven.published.find(_.state.lastVersion == through)
          } yield Adoptable(
            start.state.copy(lastVersion = head.version),
            start.from,
            id,
            run.last._2,
            proven.runs.size,
            through,
            mine.reverseIterator
              .map(_._2)
              .find(_.contains(DeltaCommitClassifier.FinalCommitField))
              .flatMap(_.get(DeltaCommitClassifier.WriterTokenField))
          )
      }
    }.toOption.flatten

  // The last commit after `version` through `head` that carries refresh evidence or changes the table's rows, metadata
  // or protocol, or `head` when there is none.
  private def lastWritten(log: DeltaLog, version: Long, head: Long): Long =
    log
      .commits(version + 1L, failOnDataLoss = false)
      .takeWhile(_._1 <= head)
      .map { case (commit, actions) => commit -> DeltaCommitClassifier.evidenceActions(log, commit, actions.toVector) }
      .toVector
      .reverseIterator
      .collectFirst {
        case (commit, actions) if !DeltaCommitClassifier.maintains(actions) || actions.exists {
              case info: CommitInfo => info.userMetadata.flatMap(DeltaCommitClassifier.refreshEvidence).isDefined
              case _                => false
            } =>
          commit
      }
      .getOrElse(head)

  // The commits after a recorded state through a head, their runs of one binding each, and the states the last run
  // can have published.
  private final case class Chain(
      commits: Vector[(Long, Vector[Action])],
      runs: Vector[Vector[(Long, Map[String, String])]],
      published: Seq[Start]
  )

  // The chain of refreshes [[provenBase]] describes through the commit `through`, or `None` when the history does not
  // prove one.
  private def chain(
      spark: SparkSession,
      meta: MvMetadata,
      binding: String,
      cursors: Map[String, Long],
      head: Snapshot,
      through: Long
  ): Option[Chain] = {
    val log   = head.deltaLog
    val first = meta.lastVersion + 1L
    val commits = log
      .commits(first, failOnDataLoss = false)
      .takeWhile(_._1 <= through)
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
          fields.keySet.subsetOf(
            Set(
              "b",
              "mv",
              "id",
              "x",
              "e",
              "w",
              "c",
              "t",
              IntentField,
              CalendarField,
              DeltaCommitClassifier.FinalCommitField,
              DeltaCommitClassifier.WriterTokenField
            )
          ) && fields.contains("b") && fields.get("mv").forall(id => target.contains(id))
        }
    val tagged = commits.flatMap { case (version, actions) => evidence(actions).map(version -> _) }
    val runs = tagged.foldLeft(Vector.empty[Vector[(Long, Map[String, String])]]) { (runs, commit) =>
      if (runs.lastOption.exists(_.head._2("b") == commit._2("b"))) runs.init :+ (runs.last :+ commit)
      else runs :+ Vector(commit)
    }
    // OPTIMIZE (V-Order included), VACUUM and every other commit that keeps the table's rows, metadata and protocol
    // carry no refresh evidence. Such maintenance runs between refreshes, so it can precede, interleave with or follow
    // the commits of a refresh that stopped. Any other commit without evidence breaks the chain.
    val evidenced = tagged.map(_._1).toSet
    // The maintenance commits after a run and before the next one, whose versions its refresh can have recorded.
    def maintainedAfter(index: Int): Seq[Long] = {
      val until = runs.lift(index + 1).fold(through + 1L)(_.head._1)
      commits.collect { case (version, _) if version > runs(index).last._1 && version < until => version }
    }
    val ordinaryCdf = !meta.properties.contains(DeltaSourcePolicy.Property) &&
      ChangePropagationFactory.forSession(spark).mode == ChangeFeedMode.Cdf
    // A refresh recorded each source's history under the table ID it read at its cut. A later replacement on the same
    // log gives the table another ID, so the witness is rebuilt from the table at the cut.
    def sourceHistory(cut: Map[String, Long]): Map[String, String] =
      cut.iterator.flatMap { case (source, version) =>
        DeltaTableVersion.deltaLogOption(spark, source).iterator.flatMap { log =>
          val read = Try(StatementSnapshots.at(log, version)).toOption.filter(_.version == version)
          SourceHistory.record(source, read.getOrElse(StatementSnapshots.latest(log)), version)
        }
      }.toMap

    // The states a run's successor can have started from: the run's last refresh published one of its own commit
    // versions, or of the maintenance commits after them, together with the end of each interval it consumed.
    def published(start: Start, run: Seq[(Long, Map[String, String])], maintained: Seq[Long]): Seq[Start] = {
      val last     = run.filter(_._2.get("id") == run.last._2.get("id"))
      val versions = last.map(_._1) ++ maintained
      last.flatMap(_._2.get("x")).distinct match {
        case Seq() => versions.map(version => start.copy(state = start.state.copy(lastVersion = version)))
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
            val cut                  = start.from ++ consumed
            lazy val sourceWitnesses = Try(sourceHistory(cut)).toOption
            versions.flatMap { version =>
              val saved = Start(start.state.copy(lastVersion = version, properties = properties), cut)
              if (!ordinaryCdf) Seq(saved)
              else {
                val target = Try(SourceHistory.recordTarget(head, version)).toOption.filter(_.nonEmpty)
                // Adoption republishes the target history only; a normally finalized refresh records both.
                Seq(saved) ++ target.toSeq.flatMap { history =>
                  val adopted = saved.copy(state = saved.state.copy(properties = properties ++ history))
                  Seq(adopted) ++ sourceWitnesses.map(sources =>
                    adopted.copy(state = adopted.state.copy(properties = adopted.state.properties ++ sources))
                  )
                }
              }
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
          start.state.copy(properties = start.state.properties.updated(StagingCatalog.CompletedRefreshTokenKey, value))
        }
        Some(start.copy(state = state) -> cut.flatten)
      }
    }
    // The versions after `cursor` through which every commit of `source` keeps its rows, metadata and protocol.
    def maintainedPast(source: String, cursor: Long, end: Long): Seq[Long] =
      Try(DeltaTableVersion.deltaLogOption(spark, source).toSeq.flatMap { log =>
        log
          .commits(cursor + 1L, failOnDataLoss = true)
          .takeWhile(_._1 <= end)
          .zipWithIndex
          .takeWhile { case ((version, actions), i) =>
            version == cursor + 1L + i && DeltaCommitClassifier.maintains(actions)
          }
          .map(_._1._1)
          .toVector
      }).getOrElse(Nil)
    // A refresh that finds only source commits keeping their rows, as after an OPTIMIZE of a source, advances its live
    // cursors past them and writes nothing to the table. When its publication is lost, a later refresh started from
    // those cursors, so the first run may start there too, and its binding names them (#527).
    def advanced(start: Start): Iterator[Start] = {
      val reach = sources.zipWithIndex.map { case (source, i) =>
        val past = for {
          cursor  <- start.from.get(source).toSeq
          end     <- current(i).toSeq
          version <- maintainedPast(source, cursor, end)
        } yield source -> version
        None +: past.map(Some(_))
      }
      if (reach.map(_.size.toLong).product > MaxAdvancedStarts) Iterator.empty
      else
        reach
          .foldLeft(Iterator(Seq.empty[(String, Long)])) { (prefixes, options) =>
            prefixes.flatMap(prefix => options.iterator.map(prefix ++ _))
          }
          .filter(_.nonEmpty)
          .flatMap { moved =>
            val advanced = start.copy(from = start.from ++ moved)
            // Ordinary CDF can publish both the committed cut and its source-history witnesses without writing rows.
            Iterator.single(advanced) ++ (if (!ordinaryCdf) Iterator.empty
                                          else {
                                            val history =
                                              Try(sourceHistory(moved.toMap)).getOrElse(Map.empty[String, String])
                                            if (history.size != moved.size) Iterator.empty
                                            else {
                                              val progress = MvMetadata.changeWatermarkProperties(moved.map {
                                                case (source, version) =>
                                                  source -> ChangeWatermark.DeltaVersion(version)
                                              }.toMap)
                                              val properties = start.state.properties ++ progress ++ history
                                              Iterator.single(
                                                advanced.copy(state = start.state.copy(properties = properties))
                                              )
                                            }
                                          })
          }
    }
    val chained = runs.zipWithIndex.foldLeft(Option(Seq(Start(meta, cursors)))) {
      case (Some(starts), (run, index)) =>
        val fields = run.head._2
        val candidates =
          if (index > 0)
            starts.iterator.flatMap(stated(_, fields)).map { case (start, cut) =>
              start -> RefreshCommitEvidence.binding(start.state, start.from, cut)
            }
          else
            Iterator(starts.head -> binding) ++ {
              if (fields.contains("c") || fields.contains("t")) Iterator.empty
              else advanced(starts.head).map(start => start -> RefreshCommitEvidence.binding(start.state, start.from))
            }
        candidates
          .collectFirst { case (start, bound) if fields("b") == bound => start }
          .filter(start => run.forall(_._2.get("x").forall(interval(start.from, _))))
          .map(published(_, run, maintainedAfter(index)))
      case (None, _) => None
    }
    val normalized = commits.map { case (v, actions) =>
      v -> DeltaCommitClassifier.evidenceActions(log, v, actions)
    }
    if (
      commits.map(_._1) != (first to through) || commits.zip(normalized).exists { case ((v, raw), (_, checked)) =>
        !evidenced(v) && (!DeltaCommitClassifier.maintains(checked) || raw.exists {
          case info: CommitInfo => info.userMetadata.exists(_.nonEmpty)
          case _                => false
        })
      }
    ) None
    else if (tagged.isEmpty && commits.nonEmpty) None
    else chained.map(Chain(normalized, runs, _))
  }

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
