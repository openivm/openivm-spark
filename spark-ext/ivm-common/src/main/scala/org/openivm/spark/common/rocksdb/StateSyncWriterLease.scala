package org.openivm.spark.common.rocksdb

import org.apache.hadoop.fs.{FileSystem, LocalFileSystem, Path, RawLocalFileSystem}
import org.slf4j.LoggerFactory

import java.io.{File, FileNotFoundException, IOException}
import java.nio.ByteBuffer
import java.nio.channels.FileChannel
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{
  FileAlreadyExistsException,
  FileSystemException,
  Files,
  NoSuchFileException,
  StandardOpenOption,
  Path => NioPath
}
import java.security.MessageDigest
import java.time.Instant
import java.util.{Arrays, Locale, UUID}
import java.util.concurrent.TimeUnit
import scala.jdk.CollectionConverters._
import scala.util.Try
import scala.util.control.NonFatal

/** The application that holds a state-sync root's writer lease, as its newest lease record names it. */
final case class StateSyncWriterHolder(
    applicationId: String,
    applicationName: String,
    host: String,
    pid: Long,
    localStateRoot: String,
    token: Long,
    validUntil: Instant
) {
  override def toString: String =
    s"application $applicationId ($applicationName) on host $host, process $pid, local state $localStateRoot"
}

/** Refuses a change or publication of OpenIVM state that could overwrite another application's state-sync writes.
  * `docs/STATE_SYNCHRONIZATION.md` describes each error class.
  */
final class StateSyncWriterException private[rocksdb] (
    val errorClass: String,
    val sqlState: String,
    val retryable: Boolean,
    val root: String,
    val holder: Option[StateSyncWriterHolder],
    detail: String
) extends IOException(s"[$errorClass] $detail SQLSTATE: $sqlState")

object StateSyncWriterException {
  val WriterConflict: String    = "OPENIVM_STATE_SYNC_WRITER_CONFLICT"
  val LeaseLost: String         = "OPENIVM_STATE_SYNC_WRITER_LEASE_LOST"
  val StaleState: String        = "OPENIVM_STATE_SYNC_STALE_STATE"
  val StaleLocalState: String   = "OPENIVM_STATE_SYNC_STALE_LOCAL_STATE"
  val Unsupported: String       = "OPENIVM_STATE_SYNC_WRITER_LEASE_UNSUPPORTED"
  val UnsupportedFormat: String = "OPENIVM_STATE_SYNC_UNSUPPORTED_FORMAT"
  val IncompatibleStore: String = "OPENIVM_STATE_SYNC_INCOMPATIBLE_STORE"
  val UnprovenStore: String     = "OPENIVM_STATE_SYNC_UNPROVEN_STORE"

  private val Restart = "Restart the application to restore the newest published state, then rerun the command."

  /** @param waitedMs how long the command waited for the lease to expire
    * @param running  whether the holder renewed its lease while this application watched it
    */
  private[rocksdb] def conflict(
      root: String,
      holder: StateSyncWriterHolder,
      waitedMs: Long = 0L,
      running: Boolean = false
  ): StateSyncWriterException = {
    val retry =
      if (running) "It keeps renewing the lease, so it is still running. Retry after it ends."
      else
        (if (waitedMs > 0L)
           f"This command waited ${waitedMs / 1000.0}%.1fs for that lease to expire, as " +
             "spark.openivm.stateSync.writerLease.wait allows. "
         else "") + "Retry after that application ends, or after its lease expires if its driver is gone."
    new StateSyncWriterException(
      WriterConflict,
      "55P03",
      retryable = true,
      root,
      Some(holder),
      s"Another Spark application writes the OpenIVM state-sync root $root: $holder, with writer lease token " +
        s"${holder.token} valid until ${holder.validUntil}. One application at a time may change the views and " +
        s"streaming tables of a state-sync root, so nothing was changed. $retry To run writers at the same time, " +
        "give each its own spark.openivm.stateSync.uri."
    )
  }

  private[rocksdb] def leaseLost(
      root: String,
      token: Long,
      reason: String,
      holder: Option[StateSyncWriterHolder],
      outcome: String
  ): StateSyncWriterException =
    new StateSyncWriterException(
      LeaseLost,
      "40001",
      retryable = true,
      root,
      holder,
      s"This Spark application no longer holds the writer lease (token $token) of the OpenIVM state-sync root " +
        s"$root: $reason. $outcome $Restart"
    )

  private[rocksdb] def staleState(root: String, newest: String, restored: Option[String]): StateSyncWriterException =
    new StateSyncWriterException(
      StaleState,
      "40001",
      retryable = true,
      root,
      None,
      s"Another Spark application published generation $newest to the OpenIVM state-sync root $root after this " +
        s"application restored ${restored.fold("it, when it had no published state")(g => s"generation $g")}. " +
        s"Writing from this state would roll that generation back, so OpenIVM refused. $Restart"
    )

  private[rocksdb] def prunedManifest(root: String, generation: String): StateSyncWriterException =
    new StateSyncWriterException(
      StaleState,
      "40001",
      retryable = true,
      root,
      None,
      s"The V3 manifest for generation $generation was pruned from the OpenIVM state-sync root $root before it " +
        "could be restored. Nothing was installed. Retry the command to select current state."
    )

  private[rocksdb] def unsupported(root: String, scheme: String): StateSyncWriterException =
    new StateSyncWriterException(
      Unsupported,
      "0A000",
      retryable = false,
      root,
      None,
      s"The OpenIVM state-sync root $root is on a '$scheme' filesystem, where OpenIVM cannot give one application " +
        "exclusive write access. Use OneLake or ADLS Gen2 (abfss://), HDFS or a local path, or set " +
        "spark.openivm.stateSync.writerLease.enabled=false if only one application ever writes this root."
    )

  /** A generation is in a state format newer than this build reads. Restoring an older generation instead would roll
    * the root back.
    */
  private[rocksdb] def unsupportedFormat(
      root: String,
      generation: String,
      version: Int,
      newest: Int
  ): StateSyncWriterException =
    new StateSyncWriterException(
      UnsupportedFormat,
      "0A000",
      retryable = false,
      root,
      None,
      s"Generation $generation of the OpenIVM state-sync root $root is in state format V$version, and this build " +
        s"reads formats up to V$newest. Nothing was restored or changed. A root never returns to an older format, " +
        s"so run a build that reads V$version."
    )

  /** Restore found local state it cannot reconcile with the root's newest generation; only a fresh restore can. */
  private[rocksdb] def staleLocalState(
      root: String,
      local: String,
      generation: Option[String],
      cause: IOException
  ): StateSyncWriterException = {
    val refused = new StateSyncWriterException(
      StaleLocalState,
      "55000",
      retryable = false,
      root,
      None,
      s"The local OpenIVM state at $local does not match the newest state published to $root" +
        generation.fold("")(name => s" (generation $name)") + ": another application published there after this " +
        s"state was last synchronized, or this state is incomplete (${cause.getMessage}). Nothing was changed. " +
        s"Delete $local, or move it aside, then restart the application with the same spark.openivm.statePath to " +
        "restore the newest published state."
    )
    refused.initCause(cause)
    refused
  }

  private val RetainedHistory =
    "A fresh CREATE discards retained subscription history and can include corrections skipped on skip-listed inputs."

  // RocksDB reports newer table formats as Corruption too. Only the native format diagnostic distinguishes them.
  private val UnsupportedTable = """(?i)\bunsupported format_version:\s*([0-9]+)\b""".r

  private[rocksdb] def nativeFormat(error: Throwable): Option[String] =
    Iterator
      .iterate(error)(_.getCause)
      .takeWhile(_ != null)
      .take(32)
      .collect { case native: org.rocksdb.RocksDBException =>
        native
      }
      .flatMap { native =>
        val messages =
          Option(native.getMessage).iterator ++ Option(native.getStatus).flatMap(s => Option(s.getState)).iterator
        messages.map(UnsupportedTable.findFirstMatchIn)
      }
      .collectFirst { case Some(found) => found.group(1) }

  private[rocksdb] def readStore[A](root: String, store: String, generation: Option[String])(read: => A): A =
    try read
    catch {
      case error @ (_: IOException | _: org.rocksdb.RocksDBException)
          if !error.isInstanceOf[java.io.InterruptedIOException] && !error.isInstanceOf[StateSyncWriterException] =>
        val version = nativeFormat(error).getOrElse(throw error)
        val refused = new StateSyncWriterException(
          IncompatibleStore,
          "0A000",
          retryable = false,
          root,
          None,
          s"RocksDB cannot read store $store at the OpenIVM state-sync root $root" +
            generation.fold("")(name => s" (generation $name)") +
            s": native table format_version: $version may be unsupported by this reader. " +
            "This is not the V2/V3 snapshot format. Return to the writer runtime or a compatible one " +
            s"and retry on the unchanged root before considering repair. $RetainedHistory"
        )
        refused.initCause(error)
        throw refused
    }

  /** Restore found a store in the root's newest generation whose commits this build cannot prove. */
  private[rocksdb] def unprovenStore(
      root: String,
      store: String,
      generation: Option[String],
      cause: IOException
  ): StateSyncWriterException = {
    val refused = new StateSyncWriterException(
      UnprovenStore,
      "55000",
      retryable = false,
      root,
      None,
      s"The newest state published to the OpenIVM state-sync root $root" +
        generation.fold("")(name => s" (generation $name)") + s" holds the store $store, whose commits this build " +
        s"cannot prove (${cause.getMessage}). Nothing was restored or changed. Preserve the root and verify " +
        s"the commit evidence with the writer runtime before restoring a verified copy. $RetainedHistory"
    )
    refused.initCause(cause)
    refused
  }
}

/** One application's writer lease on a state-sync root.
  *
  * The lease is an append-only log of immutable records under `<root>/.openivm-state-sync/writer/`. A record is
  * created only if its name is free, so of two applications that race to write the next record exactly one wins:
  * acquiring, renewing and releasing are all compare-and-swap steps on that log. The newest record names the holder.
  * A takeover after expiry starts a new tenure; the tenure (the sequence number of its first record) is the fencing
  * token every publication checks against the newest record, just before and just after its commit.
  */
private[rocksdb] final class StateSyncWriterLease(
    val root: String,
    store: StateSyncWriterLease.Store,
    val owner: StateSyncWriterLease.Owner,
    val ttlMs: Long,
    clock: () => Long
) {
  import StateSyncWriterLease._

  require(ttlMs > 0L, "writer lease TTL must be positive")

  /** A holder renews every margin and commits only with at least a margin of validity left. A challenger waits a
    * margin past expiry, which absorbs clock skew between drivers.
    */
  val marginMs: Long = math.max(1L, ttlMs / 4L)

  // Guarded by this.
  private var current                = Option.empty[Record]
  @volatile private var validUntilMs = 0L
  @volatile private var lostReason   = Option.empty[String]
  @volatile private var lostToHolder = Option.empty[StateSyncWriterHolder]
  @volatile private var lastTenure   = 0L
  // Another owner's newest record as this lease last saw it, when (System.nanoTime), and when it last saw that owner
  // write one. Guarded by this.
  private var watched = Option.empty[(Record, Long, Option[Long])]

  def tenure: Long = lastTenure

  def held: Boolean = synchronized(current.nonEmpty)

  /** The newest takeover that the held lease names, as `<epoch ms>-<id>`: an earlier tenure ended without a release, so
    * its driver may still have a table write open (see `WriterTakeover`). Each later tenure names it too.
    */
  def takeover: Option[String] = synchronized(current.flatMap(_.takeover))

  /** Whether the lease is held with more than a margin of validity left, without storage access. */
  def usable: Boolean = lostReason.isEmpty && clock() + marginMs < validUntilMs

  /** Fails with [[StateSyncWriterException.WriterConflict]] while another owner holds an unexpired lease.
    *
    * With `waitMs` above zero it watches that lease first. A holder that writes a record meanwhile, or that this lease
    * saw write one within its last renewal interval and a half, is running and is refused at once. A holder that stops
    * renewing has lost its driver: this waits up to `waitMs` for its lease to expire or be released, then returns, so
    * that the next [[acquire]] takes it over. Waiting releases this lease's monitor, so the application's other threads
    * wait alongside, and the first of them to acquire takes the lease over for all.
    */
  def requireAvailable(waitMs: Long = 0L): Unit = synchronized {
    val started  = System.nanoTime()
    val deadline = started + TimeUnit.MILLISECONDS.toNanos(math.max(0L, waitMs))
    var waiting  = false
    var free     = current.nonEmpty
    while (!free) {
      val now = clock()
      newestRecord().filter(r => r.held && r.owner != owner.id && !expired(r, now)) match {
        case None => free = true
        case Some(holder) =>
          val at = System.nanoTime()
          if (running(holder, at)) throw StateSyncWriterException.conflict(root, holder.holder, running = true)
          if (at - deadline >= 0L)
            throw StateSyncWriterException.conflict(
              root,
              holder.holder,
              if (waitMs > 0L) TimeUnit.NANOSECONDS.toMillis(at - started) else 0L
            )
          if (!waiting) {
            log.info(
              s"openivm state-sync: waiting up to $waitMs ms for the writer lease of $root, held by ${holder.holder} " +
                s"with token ${holder.tenure} until ${Instant.ofEpochMilli(holder.expiresAtMs)}, to expire or be released"
            )
            waiting = true
          }
          wait(math.max(1L, math.min(pollMs(holder), TimeUnit.NANOSECONDS.toMillis(deadline - at) + 1L)))
          free = current.nonEmpty
      }
    }
  }

  /** Whether `newest`, another owner's unexpired record seen at `at`, shows its holder running: a record written since
    * this lease last looked, within a renewal interval and a half, or one it saw written at most that long ago. A
    * running holder renews its lease every renewal interval, a quarter of its TTL.
    */
  private def running(newest: Record, at: Long): Boolean = {
    val window = TimeUnit.MILLISECONDS.toNanos(renewalMs(newest) * 3L / 2L)
    val written = watched match {
      case Some((seen, seenAt, _)) if !same(seen, newest) => Some(at).filter(_ => at - seenAt <= window)
      case Some((_, _, writtenAt))                        => writtenAt
      case None                                           => None
    }
    watched = Some((newest, at, written))
    written.exists(at - _ <= window)
  }

  /** Takes the lease, or fails with [[StateSyncWriterException.WriterConflict]] while another owner holds it. */
  def acquire(fence: Option[String]): Unit = synchronized {
    var attempts = 0
    while (current.isEmpty) {
      val now    = clock()
      val newest = newestRecord()
      newest.filter(r => r.held && r.owner != owner.id && !expired(r, now)).foreach { holder =>
        throw StateSyncWriterException.conflict(root, holder.holder)
      }
      val sequence = newest.fold(1L)(_.sequence + 1L)
      val takeover = newest.flatMap(r => if (r.held) Some(newTakeover(now)) else r.takeover)
      val next     = record(sequence, sequence, held = true, now, fence, takeover)
      if (store.createIfAbsent(sequence, encode(next))) {
        newest.filter(r => r.held && r.owner != owner.id).foreach { previous =>
          log.warn(
            s"openivm state-sync: took over the expired writer lease of $root from ${previous.holder} " +
              s"(token ${previous.tenure}) with token $sequence"
          )
        }
        current = Some(next)
        validUntilMs = next.expiresAtMs
        lastTenure = next.tenure
        lostReason = None
        lostToHolder = None
        // Threads of this application that wait in requireAvailable now find the lease taken.
        notifyAll()
      } else {
        attempts += 1
        if (attempts >= MaxAttempts)
          throw new IOException(s"openivm state-sync: could not take the writer lease of $root after $attempts races")
      }
    }
  }

  /** Extends a held lease. Throws [[StateSyncWriterException.LeaseLost]] once another record supersedes it. */
  def renew(): Unit = synchronized(extend("Its state was not published."))

  private def extend(outcome: String): Unit = {
    lostReason.foreach(reason => throw lost(reason, outcome))
    current.foreach { mine =>
      val now = clock()
      requireNewest(mine, outcome)
      val next = record(mine.sequence + 1L, mine.tenure, held = true, now, mine.fence, mine.takeover)
      if (store.createIfAbsent(next.sequence, encode(next))) {
        current = Some(next)
        validUntilMs = next.expiresAtMs
        prune(next.sequence)
      } else {
        supersededBy(readRecord(next.sequence))
        throw lost(lostReason.get, outcome)
      }
    }
  }

  /** Compares the newest record with this lease's own; a mismatch loses the lease. */
  def confirm(): Unit = synchronized {
    current.foreach { mine =>
      val newest = newestRecord()
      if (!newest.exists(same(_, mine))) supersededBy(newest)
    }
  }

  /** The refusal for a lease that another application took over and still holds, if one did. */
  def takenOver(outcome: String): Option[StateSyncWriterException] =
    synchronized(lostToHolder.map(_ => lost(lostReason.getOrElse("another application took it over"), outcome)))

  /** Diagnoses a failed target proof without renewing or retaking the lease, even if background renewal already
    * noticed the loss. Read the current holder rather than reporting a cached takeover.
    */
  def checkAfterWriteFailure(): Unit = synchronized {
    if (lastTenure != 0L) {
      val newest = newestRecord()
      if (!newest.exists(r => r.owner == owner.id && r.tenure == lastTenure && r.held))
        throw StateSyncWriterException.leaseLost(
          root,
          lastTenure,
          "its writer lease record changed before the target write could be proven",
          newest.filter(_.held).map(_.holder),
          "Its state was not published."
        )
    }
  }

  /** Logs a lease that ended while it was renewed in the background; the next write reports or retakes it. */
  def reportLoss(): Unit = {
    val reason = lostReason.getOrElse("it ended")
    if (lostToHolder.nonEmpty)
      log.warn(s"openivm state-sync: lost the writer lease (token $lastTenure) of $root: $reason")
    else
      log.info(
        s"openivm state-sync: the writer lease (token $lastTenure) of $root ended: $reason; the next write takes it " +
          "again if the root is free"
      )
  }

  /** Just before a commit: the newest record must still be this tenure's, with at least a margin of validity left. */
  def beforeCommit(): Unit = synchronized(requireHeld("Nothing was published."))

  /** Just before deleting objects that generations share: the same check as [[beforeCommit]], so a writer whose
    * lease ended deletes nothing a newer writer may reference.
    */
  def beforeDelete(): Unit = synchronized(requireHeld("Nothing was deleted."))

  /** Just after a write transaction read its table: the lease must still be of the tenure `token` its command started
    * under. This reads storage only with less than a margin of validity left.
    */
  def beforeWrite(token: Long): Unit = if (!usable || lastTenure != token) synchronized {
    val outcome = "Nothing was written."
    if (!usable) requireHeld(outcome)
    if (lastTenure != token)
      throw StateSyncWriterException.leaseLost(
        root,
        token,
        s"it took the lease again, with token $lastTenure, after the command started",
        None,
        outcome
      )
  }

  private def requireHeld(outcome: String): Unit = {
    val mine = current.getOrElse(throw lost(lostReason.getOrElse("it was released"), outcome))
    if (clock() + marginMs >= validUntilMs) extend(outcome)
    else requireNewest(mine, outcome)
    if (clock() + marginMs >= validUntilMs)
      throw new IOException(s"openivm state-sync: the writer lease of $root could not be renewed in time")
  }

  /** Just after a commit: a takeover since [[beforeCommit]] means the next writer ignores `generation`. */
  def afterCommit(generation: String): Unit = synchronized {
    val newest = newestRecord()
    if (!newest.exists(r => r.owner == owner.id && r.tenure == lastTenure && r.held)) {
      supersededBy(newest)
      throw lost(
        lostReason.get,
        s"Generation $generation was committed after the lease ended; the next writer ignores it."
      )
    }
  }

  /** [[afterCommit]] for a generation named under the tenure `tenure`: a commit this application lands after it took
    * the lease again does not count either, since another tenure may have named a generation above it meanwhile.
    */
  def afterCommit(generation: String, tenure: Long): Unit = synchronized {
    afterCommit(generation)
    if (tenure != lastTenure)
      throw StateSyncWriterException.leaseLost(
        root,
        tenure,
        s"it took the lease again, with token $lastTenure, after it named generation $generation",
        None,
        s"Generation $generation was committed after the lease ended; the next writer ignores it."
      )
  }

  /** Releases a held lease, so the next writer need not wait for it to expire. Never throws. With `writing`, a command
    * can still have a table write open, which the next writer has to fence as after a takeover.
    */
  def release(writing: Boolean = false): Unit = synchronized {
    current.foreach { mine =>
      try {
        if (newestRecord().exists(same(_, mine))) {
          val now      = clock()
          val takeover = if (writing) Some(newTakeover(now)) else mine.takeover
          val next     = record(mine.sequence + 1L, mine.tenure, held = false, now, mine.fence, takeover)
          if (!store.createIfAbsent(next.sequence, encode(next)))
            log.warn(s"openivm state-sync: another application took the writer lease of $root before its release")
        }
      } catch {
        case NonFatal(error) =>
          log.warn(
            s"openivm state-sync: cannot release the writer lease of $root; it expires at " +
              s"${Instant.ofEpochMilli(validUntilMs)}: $error"
          )
      }
    }
    current = None
    validUntilMs = 0L
  }

  private def requireNewest(mine: Record, outcome: String): Unit = {
    val newest = newestRecord()
    if (!newest.exists(same(_, mine))) {
      supersededBy(newest)
      throw lost(lostReason.get, outcome)
    }
  }

  private def same(found: Record, mine: Record): Boolean =
    found.sequence == mine.sequence && found.nonce == mine.nonce

  private def supersededBy(newest: Option[Record]): Unit = {
    lostToHolder = newest.filter(r => r.held && r.owner != owner.id).map(_.holder)
    lostReason = Some(
      newest match {
        case Some(r) if r.owner != owner.id && r.held => s"${r.holder} took it over with token ${r.tenure}"
        case Some(r) if r.owner != owner.id           => s"${r.holder} took it over and released it"
        case Some(r)                                  => s"its record was replaced by record ${r.sequence}"
        case None                                     => "its lease records were removed"
      }
    )
    current = None
    validUntilMs = 0L
  }

  private def lost(reason: String, outcome: String): StateSyncWriterException =
    StateSyncWriterException.leaseLost(root, lastTenure, reason, lostToHolder, outcome)

  private def newTakeover(now: Long): String = s"$now-${UUID.randomUUID()}"

  private def record(
      sequence: Long,
      tenure: Long,
      held: Boolean,
      now: Long,
      fence: Option[String],
      takeover: Option[String]
  ): Record =
    Record(
      sequence,
      tenure,
      held,
      owner.id,
      UUID.randomUUID().toString,
      now,
      if (held) now + ttlMs else now,
      ttlMs,
      fence,
      owner.applicationId,
      owner.applicationName,
      owner.host,
      owner.pid,
      owner.localRoot,
      takeover
    )

  private def readRecord(sequence: Long): Option[Record] =
    store.read(sequence).map(decode(_, sequence, s"${store.location}/${fileName(sequence)}"))

  /** The record with the highest sequence number. A record pruned between listing and reading is listed again. */
  private[rocksdb] def newestRecord(): Option[Record] = {
    var found    = Option.empty[Record]
    var settled  = false
    var attempts = 0
    while (!settled) {
      store.sequences().reduceOption((a, b) => math.max(a, b)) match {
        case None => settled = true
        case Some(sequence) =>
          try {
            found = readRecord(sequence)
            settled = found.nonEmpty
          } catch {
            // Only a record written by the non-atomic fallback can be seen half-written; a corrupt one stays so.
            case error: IOException if attempts + 1 < MaxAttempts =>
              log.debug(s"openivm state-sync: rereading writer lease record $sequence: $error")
          }
          if (!settled) {
            attempts += 1
            if (attempts >= MaxAttempts)
              throw new IOException(s"openivm state-sync: cannot read the newest writer lease record of $root")
            Thread.sleep(20L)
          }
      }
    }
    found
  }

  private def prune(newest: Long): Unit =
    try
      store
        .sequences()
        .filter(_ <= newest - KeepRecords)
        .sorted
        .take(MaxPrunedPerRenewal)
        .foreach(store.delete)
    catch { case NonFatal(error) => log.debug(s"openivm state-sync: cannot prune writer lease records: $error") }
}

private[rocksdb] object StateSyncWriterLease {
  private val log = LoggerFactory.getLogger(getClass)

  val Folder: String                  = "writer"
  private val Format                  = "OPENIVM_STATE_SYNC_WRITER_V1"
  private val RecordName              = """([0-9]{19})\.lease""".r
  private[rocksdb] val MaxRecordBytes = 8192
  private val KeepRecords             = 8L
  private val MaxPrunedPerRenewal     = 8
  private val MaxAttempts             = 8
  private val AtomicRenameSchemes     = Set("abfs", "abfss", "hdfs")

  /** Names this JVM; with the local state root it identifies a lease owner. */
  private val jvmNonce = UUID.randomUUID().toString

  final case class Owner(
      id: String,
      applicationId: String,
      applicationName: String,
      host: String,
      pid: Long,
      localRoot: String
  )

  def owner(applicationId: String, applicationName: String, host: String, localRoot: String): Owner =
    Owner(
      s"$jvmNonce/${sha256(localRoot).take(32)}",
      applicationId,
      applicationName,
      host,
      ProcessHandle.current().pid(),
      localRoot
    )

  private[rocksdb] final case class Record(
      sequence: Long,
      tenure: Long,
      held: Boolean,
      owner: String,
      nonce: String,
      writtenAtMs: Long,
      expiresAtMs: Long,
      ttlMs: Long,
      fence: Option[String],
      applicationId: String,
      applicationName: String,
      host: String,
      pid: Long,
      localRoot: String,
      takeover: Option[String]
  ) {
    def holder: StateSyncWriterHolder =
      StateSyncWriterHolder(
        applicationId,
        applicationName,
        host,
        pid,
        localRoot,
        tenure,
        Instant.ofEpochMilli(expiresAtMs)
      )
  }

  /** Expired once a margin has passed after its expiry, so a holder whose clock runs behind still renews in time. */
  private[rocksdb] def expired(record: Record, now: Long): Boolean =
    now > record.expiresAtMs + renewalMs(record)

  /** How often the holder of `record` renews it, which is also the margin it keeps: a quarter of its TTL. */
  private def renewalMs(record: Record): Long = math.max(1L, record.ttlMs / 4L)

  /** How often a command waiting for the lease of `record` looks at it again. */
  private def pollMs(record: Record): Long = math.min(2000L, math.max(10L, renewalMs(record) / 8L))

  private[rocksdb] def fileName(sequence: Long): String = f"$sequence%019d.lease"

  private def sequenceOf(name: String): Option[Long] = name match {
    case RecordName(digits) => Try(digits.toLong).toOption
    case _                  => None
  }

  private def clean(value: String): String =
    value.map(c => if (c < ' ' || c == '\u007f') ' ' else c).take(512)

  private[rocksdb] def encode(r: Record): Array[Byte] =
    Seq(
      Format,
      s"sequence=${r.sequence}",
      s"tenure=${r.tenure}",
      s"state=${if (r.held) "HELD" else "RELEASED"}",
      s"owner=${clean(r.owner)}",
      s"nonce=${r.nonce}",
      s"written_at_ms=${r.writtenAtMs}",
      s"expires_at_ms=${r.expiresAtMs}",
      s"ttl_ms=${r.ttlMs}",
      s"fence_generation=${r.fence.map(clean).getOrElse("")}",
      s"application_id=${clean(r.applicationId)}",
      s"application_name=${clean(r.applicationName)}",
      s"host=${clean(r.host)}",
      s"pid=${r.pid}",
      s"local_root=${clean(r.localRoot)}",
      s"takeover=${r.takeover.getOrElse("")}"
    ).mkString("", "\n", "\n").getBytes(UTF_8)

  private[rocksdb] def decode(bytes: Array[Byte], sequence: Long, location: String): Record = {
    def invalid(): Nothing =
      throw new IOException(
        s"openivm state-sync: invalid writer lease record $location; delete it only if no application writes " +
          "this state-sync root"
      )
    if (bytes.length > MaxRecordBytes) invalid()
    val lines = new String(bytes, UTF_8).split("\n", -1)
    if (lines.length < 2 || lines.head != Format || lines.last.nonEmpty) invalid()
    val fields = lines
      .slice(1, lines.length - 1)
      .map { line =>
        val at = line.indexOf('=')
        if (at <= 0) invalid()
        line.substring(0, at) -> line.substring(at + 1)
      }
      .toMap
    def text(key: String): String = fields.getOrElse(key, invalid())
    def number(key: String): Long = {
      val value = text(key)
      if (!value.matches("[0-9]{1,18}")) invalid()
      value.toLong
    }
    val held = text("state") match {
      case "HELD"     => true
      case "RELEASED" => false
      case _          => invalid()
    }
    val record = Record(
      number("sequence"),
      number("tenure"),
      held,
      text("owner"),
      text("nonce"),
      number("written_at_ms"),
      number("expires_at_ms"),
      number("ttl_ms"),
      Some(text("fence_generation")).filter(_.nonEmpty),
      text("application_id"),
      text("application_name"),
      text("host"),
      number("pid"),
      text("local_root"),
      // Releases before #844 write none.
      fields.get("takeover").filter(_.nonEmpty)
    )
    if (record.sequence != sequence || record.tenure < 1L || record.tenure > record.sequence || record.ttlMs < 1L)
      invalid()
    record
  }

  /** The tenure a publication carries in its snapshot directory. */
  private[rocksdb] def markerBytes(lease: StateSyncWriterLease): Array[Byte] =
    s"$Format\ntenure=${lease.tenure}\nowner=${clean(lease.owner.id)}\n".getBytes(UTF_8)

  private[rocksdb] def markerTenure(bytes: Array[Byte]): Option[Long] = {
    val lines = new String(bytes, UTF_8).split("\n", -1)
    if (lines.length < 2 || lines.head != Format) None
    else lines.collectFirst { case line if line.matches("tenure=[0-9]{1,18}") => line.stripPrefix("tenure=").toLong }
  }

  private def sha256(value: String): String =
    MessageDigest.getInstance("SHA-256").digest(value.getBytes(UTF_8)).map(b => f"${b & 0xff}%02x").mkString

  /** Lease records with an atomic create-if-absent. */
  private[rocksdb] trait Store {
    def location: String
    def sequences(): Seq[Long]
    def read(sequence: Long): Option[Array[Byte]]

    /** True only when this call's bytes became the record. */
    def createIfAbsent(sequence: Long, bytes: Array[Byte]): Boolean
    def delete(sequence: Long): Unit
  }

  /** A local directory. A hard link publishes a complete record atomically; Hadoop's local rename overwrites. */
  private[rocksdb] final class LocalStore(dir: NioPath) extends Store {
    val location: String = dir.toString

    def sequences(): Seq[Long] =
      if (!Files.isDirectory(dir)) Seq.empty
      else {
        val entries = Files.list(dir)
        try entries.iterator().asScala.flatMap(path => sequenceOf(path.getFileName.toString)).toVector
        finally entries.close()
      }

    def read(sequence: Long): Option[Array[Byte]] = {
      val path = dir.resolve(fileName(sequence))
      try {
        if (Files.size(path) > MaxRecordBytes)
          throw new IOException(s"openivm state-sync: oversized writer lease record $path")
        Some(Files.readAllBytes(path))
      } catch { case _: NoSuchFileException => None }
    }

    def createIfAbsent(sequence: Long, bytes: Array[Byte]): Boolean = {
      Files.createDirectories(dir)
      val target = dir.resolve(fileName(sequence))
      val staged = Files.createTempFile(dir, ".tmp-", ".lease")
      try {
        write(staged, bytes, StandardOpenOption.WRITE)
        try {
          Files.createLink(target, staged)
          true
        } catch {
          case _: FileAlreadyExistsException                             => false
          case _: UnsupportedOperationException | _: FileSystemException =>
            // No hard links here: an exclusive create is still atomic, though briefly visible half-written.
            try {
              write(target, bytes, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)
              true
            } catch { case _: FileAlreadyExistsException => false }
        }
      } finally Files.deleteIfExists(staged)
    }

    def delete(sequence: Long): Unit = {
      Files.deleteIfExists(dir.resolve(fileName(sequence)))
      ()
    }

    private def write(path: NioPath, bytes: Array[Byte], options: StandardOpenOption*): Unit = {
      val channel = FileChannel.open(path, options: _*)
      try {
        val buffer = ByteBuffer.wrap(bytes)
        while (buffer.hasRemaining) channel.write(buffer)
        channel.force(true)
      } finally channel.close()
    }
  }

  /** A Hadoop filesystem whose rename refuses an existing destination: ABFS sends `If-None-Match: *` (OneLake and
    * ADLS Gen2) and HDFS checks it in the NameNode. A retried rename can report a failure although it succeeded, so
    * the record's content decides.
    */
  private[rocksdb] final class HadoopStore(fs: FileSystem, dir: Path) extends Store {
    val location: String = dir.toString

    def sequences(): Seq[Long] =
      try fs.listStatus(dir).iterator.filter(_.isFile).flatMap(status => sequenceOf(status.getPath.getName)).toVector
      catch { case _: FileNotFoundException => Seq.empty }

    def read(sequence: Long): Option[Array[Byte]] =
      try {
        val input = fs.open(new Path(dir, fileName(sequence)))
        try {
          val bytes = input.readNBytes(MaxRecordBytes + 1)
          if (bytes.length > MaxRecordBytes)
            throw new IOException(s"openivm state-sync: oversized writer lease record $location/${fileName(sequence)}")
          Some(bytes)
        } finally input.close()
      } catch { case _: FileNotFoundException => None }

    def createIfAbsent(sequence: Long, bytes: Array[Byte]): Boolean = {
      if (!fs.mkdirs(dir)) throw new IOException(s"openivm state-sync: cannot create $dir")
      val staged = new Path(dir, s".tmp-${UUID.randomUUID()}")
      val output = fs.create(staged, false)
      try output.write(bytes)
      finally output.close()
      var failure = Option.empty[IOException]
      val renamed =
        try fs.rename(staged, new Path(dir, fileName(sequence)))
        catch {
          case error: IOException =>
            failure = Some(error)
            false
        }
      try
        read(sequence) match {
          case Some(found) => Arrays.equals(found, bytes)
          case None =>
            throw failure.getOrElse(
              new IOException(s"openivm state-sync: cannot create $location/${fileName(sequence)}")
            )
        }
      finally
        if (!renamed)
          try fs.delete(staged, false)
          catch { case NonFatal(_) => () }
    }

    def delete(sequence: Long): Unit = {
      fs.delete(new Path(dir, fileName(sequence)), false)
      ()
    }
  }

  /** The lease records of the state-sync root `namespaceRoot`, on a filesystem with an atomic exclusive create. */
  private[rocksdb] def storeFor(fs: FileSystem, namespaceRoot: Path, root: String): Store = {
    val dir    = new Path(new Path(namespaceRoot, ".openivm-state-sync"), Folder)
    val scheme = Option(fs.getUri.getScheme).getOrElse("").toLowerCase(Locale.ROOT)
    fs match {
      case _: LocalFileSystem | _: RawLocalFileSystem =>
        new LocalStore(new File(fs.makeQualified(dir).toUri.getPath).toPath)
      case _ if AtomicRenameSchemes.contains(scheme) => new HadoopStore(fs, dir)
      case _                                         => throw StateSyncWriterException.unsupported(root, scheme)
    }
  }
}
