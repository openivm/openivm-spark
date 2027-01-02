package org.openivm.spark.common.rocksdb

import com.fasterxml.jackson.databind.{DeserializationFeature, ObjectMapper}
import org.rocksdb.{
  Checkpoint,
  ColumnFamilyDescriptor,
  ColumnFamilyHandle,
  CompactRangeOptions,
  DBOptions,
  FlushOptions,
  Options,
  RocksDB,
  RocksDBException,
  WriteBatch,
  WriteOptions
}

import java.io.IOException
import java.nio.channels.{FileChannel, FileLock, OverlappingFileLockException}
import java.nio.ByteBuffer
import java.nio.file.{FileAlreadyExistsException, Files, Path, Paths, StandardCopyOption, StandardOpenOption}
import java.nio.file.attribute.BasicFileAttributes
import java.util.Base64
import java.util.concurrent.atomic.{AtomicBoolean, AtomicLong}
import java.util.concurrent.TimeUnit
import java.util.concurrent.locks.ReentrantLock
import scala.jdk.CollectionConverters._
import scala.collection.mutable
import org.openivm.spark.common.StatementSnapshots
import org.openivm.spark.telemetry.metrics.OpenIvmMetrics
import org.slf4j.LoggerFactory

object OpenIvmRocksDB {
  RocksDB.loadLibrary()

  private[common] val RetainedBlocks = "retained_blocks"

  final class PrefixReadLimitExceeded
      extends IllegalStateException("RocksDB prefix read exceeded its row or byte limit")

  private val ManifestPrefix     = "MANIFEST-"
  private val ManifestTxnPattern = """"txnId"\s*:\s*"([^"]+)"""".r
  private lazy val manifestJson = new ObjectMapper()
    .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
    .enable(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY)

  private[rocksdb] val DefaultColumnFamilyName: String =
    RocksDBCodec.fromUtf8(RocksDB.DEFAULT_COLUMN_FAMILY)
  private[rocksdb] val InternalTxnColumnFamilyName: String = "__openivm_txn"

  private[rocksdb] def parseManifestVersion(fileName: String): Option[Long] =
    if (fileName.startsWith(ManifestPrefix)) {
      scala.util.Try(fileName.stripPrefix(ManifestPrefix).toLong).toOption
    } else {
      None
    }

  private val ManifestMaxBytes = 4096L

  /** Some(Some(txn)) for a complete transaction record, Some(None) for a complete record from before transaction ids,
    * and None for anything else. A zero-filled, torn or foreign file is not a commit decision.
    */
  private def parseManifest(version: Long, bytes: Array[Byte]): Option[Option[String]] =
    if (bytes.isEmpty || bytes.length > ManifestMaxBytes) None
    else
      scala.util.Try(manifestJson.readTree(bytes)).toOption.flatMap(Option(_)).flatMap { record =>
        val number = record.path("version")
        val txn    = record.path("txnId")
        if (!record.isObject || !number.isIntegralNumber || !number.canConvertToLong || number.longValue() != version)
          None
        else if (txn.isMissingNode) Some(None)
        else if (txn.isTextual && txn.textValue().trim.nonEmpty) Some(Some(txn.textValue()))
        else None
      }

  private final case class ManifestFile(
      path: Path,
      version: Option[Long],
      record: Option[Option[String]],
      named: Option[String]
  )

  /** What recovery may conclude from the manifest files. `committed` maps the transactions that complete records
    * name. A file that is not a complete record decides nothing: `undecided` maps the transactions it still names, and
    * `newestIncomplete` is set when it holds the newest version, where an unresolved commit would have published.
    */
  private final case class ManifestScan(
      committed: Map[String, Path],
      undecided: Map[String, Path],
      newestIncomplete: Option[Path]
  )

  private def versionsIn(directory: Path): Seq[Long] = {
    val stream = Files.newDirectoryStream(directory, s"$ManifestPrefix*")
    try stream.iterator().asScala.flatMap(path => parseManifestVersion(path.getFileName.toString)).toVector.sorted
    finally stream.close()
  }

  private val Incomplete = "openivm state-sync: incomplete local state for a committed RocksDB store"
  private val NativeHead = RocksDBCodec.utf8("state-sync-head")
  private def pendingHead(txn: String): Array[Byte] =
    RocksDBCodec.compositeKey(Seq(RocksDBCodec.utf8(txn), NativeHead))

  private def encodeHead(version: Long, txn: String, lineage: Seq[String]): Array[Byte] =
    RocksDBCodec.compositeKey((version.toString +: txn +: lineage).map(RocksDBCodec.utf8))

  private def legacyCommit(db: RocksDB, txn: String): Boolean =
    txn.matches("[0-9]+--?[0-9]+") && db.getLatestSequenceNumber > 0L

  // Under state sync this build names each transaction with a random UUID.
  private def modernCommit(db: RocksDB, txn: String): Boolean =
    scala.util.Try(java.util.UUID.fromString(txn)).toOption.exists(_.toString == txn) && db.getLatestSequenceNumber > 0L

  private def manifestTxn(directory: Path, version: Long): String = {
    val file = directory.resolve(s"$ManifestPrefix$version")
    if (!Files.isRegularFile(file) || Files.size(file) > ManifestMaxBytes) throw new IOException(Incomplete)
    val record = manifestJson.readTree(file.toFile)
    if (record == null) throw new IOException(Incomplete)
    val number = record.path("version")
    val txn    = record.path("txnId")
    if (
      !number.isIntegralNumber || !number.canConvertToLong || number.longValue() != version ||
      !txn.isTextual || txn.textValue().trim.isEmpty
    ) throw new IOException(Incomplete)
    txn.textValue()
  }

  private[common] type ReadKey = (String, Array[Byte]) => Option[Array[Byte]]

  private def hasRows(db: RocksDB, family: ColumnFamilyHandle, skipHead: Boolean = false): Boolean = {
    val it = db.newIterator(family)
    try {
      it.seekToFirst()
      if (skipHead && it.isValid && java.util.Arrays.equals(it.key(), NativeHead)) it.next()
      it.status()
      it.isValid
    } finally it.close()
  }

  private def headLineage(head: Option[Array[Byte]], version: Long, txn: String, store: String): Option[Seq[String]] =
    head.map { bytes =>
      val parts = RocksDBCodec.splitComposite(bytes).map(RocksDBCodec.fromUtf8)
      if (parts.take(3) != Seq(version.toString, txn, store)) throw new IOException(Incomplete)
      parts.drop(3)
    }

  /** An older writer preserves the native head but cannot advance it. Only a private restore may bridge
    * that gap, and only when every intervening manifest survives and names a legacy transaction.
    */
  private def requireLegacySuffix(
      db: RocksDB,
      manifests: Path,
      store: String,
      version: Long,
      head: Array[Byte]
  ): Unit = {
    val parts = RocksDBCodec.splitComposite(head).map(RocksDBCodec.fromUtf8)
    val prior = parts.headOption
      .flatMap(v => scala.util.Try(v.toLong).toOption)
      .filter(v => v > 0 && v < version)
      .getOrElse(throw new IOException(Incomplete))
    if (parts.lift(2) != Some(store) || parts(1).trim.isEmpty || parts.head != prior.toString)
      throw new IOException(Incomplete)
    val retained = versionsIn(manifests)
    if (retained.head <= prior && manifestTxn(manifests, prior) != parts(1)) throw new IOException(Incomplete)
    val suffix = retained.filter(_ > prior)
    if (suffix.size.toLong != version - prior) throw new IOException(Incomplete)
    suffix.zipWithIndex.foreach { case (v, index) =>
      if (v != prior + index + 1 || !legacyCommit(db, manifestTxn(manifests, v))) throw new IOException(Incomplete)
    }
  }

  /** Native MANIFEST, CURRENT and table checksums are independent of OpenIVM's transaction witnesses. */
  private[rocksdb] def validateRestoredStore(path: Path): Unit =
    readOnly(path, None)((db, _) => db.verifyChecksum())

  /** Seals a restored store's newest commit with its lineage. Returns whether it wrote the store. */
  private[rocksdb] def sealRestoredStore(
      root: Path,
      store: String,
      generation: Option[String],
      pending: Boolean = false
  ): Boolean = {
    val path      = root.resolve(store)
    val manifests = path.resolve("openivm-manifests")
    if (!Files.isRegularFile(path.resolve("CURRENT"))) throw new IOException(Incomplete)
    if (Files.notExists(manifests)) return false
    versionsIn(manifests).lastOption.exists { version =>
      val txn = manifestTxn(manifests, version)
      def sealedCommit(db: RocksDB, internal: ColumnFamilyHandle): Boolean =
        !hasRows(db, internal, skipHead = true) && Option(db.get(internal, NativeHead)).exists { bytes =>
          RocksDBCodec.splitComposite(bytes).take(3).map(RocksDBCodec.fromUtf8) == Seq(version.toString, txn, store)
        }

      val sealedAlready = readOnly(path, None) { (db, families) =>
        sealedCommit(db, families.getOrElse(InternalTxnColumnFamilyName, throw new IOException(Incomplete)))
      }
      if (!sealedAlready) {
        // A writable open first recovers any interrupted transaction on the staged bytes.
        val restored = new OpenIvmRocksDB(path.toString, OpenIvmRocksDBConf.default, Seq.empty)
        try
          restored.withSession {
            val internal = restored.cf(InternalTxnColumnFamilyName)
            if (!sealedCommit(restored.dbHandle, internal)) {
              Option(restored.dbHandle.get(internal, NativeHead)).foreach { bytes =>
                requireLegacySuffix(restored.dbHandle, manifests, store, version, bytes)
              }
              restored.sealLegacyCommit(
                Some(store +: generation.toList),
                published = generation.isDefined && !pending,
                restoredHead = true
              )
            }
            if (!sealedCommit(restored.dbHandle, restored.cf(InternalTxnColumnFamilyName)))
              throw new IOException(Incomplete)
          }
        finally restored.close()
      }
      !sealedAlready
    }
  }

  /** Preflight must not create a missing family or run transaction recovery on the live store. */
  private[rocksdb] def verifyLocalStore(
      checkpoint: Option[Path],
      root: Path,
      store: String,
      generation: Option[String],
      hasBaseline: Boolean,
      recoveredCopy: => Path
  )(inspect: ReadKey => Unit): Unit = {
    val local = root.resolve(store)
    if (!Files.isRegularFile(local.resolve("CURRENT"))) throw new IOException(Incomplete)
    val actual   = local.resolve("openivm-manifests")
    val retained = if (Files.notExists(actual)) Seq.empty else versionsIn(actual)
    val published = checkpoint.map(_.resolve("openivm-manifests")).filterNot(Files.notExists(_)).map { expected =>
      val version = versionsIn(expected).lastOption.getOrElse(
        throw new IOException("openivm state-sync: invalid committed transaction manifest")
      )
      if (retained.isEmpty || retained.last < version) throw new IOException(Incomplete)
      // Retention prunes a prefix, never a hole. Where the histories overlap, require the same commit.
      if (retained.head <= version) {
        val name   = s"$ManifestPrefix$version"
        val marker = actual.resolve(name)
        if (
          !Files.isRegularFile(marker) ||
          OpenIvmSnapshotArchive.sha256(marker.toFile) != OpenIvmSnapshotArchive.sha256(expected.resolve(name).toFile)
        )
          throw new IOException(Incomplete)
      }
      version
    }

    def verify(path: Path): Boolean = readOnly(path, checkpoint) { (db, families) =>
      db.verifyChecksum()
      val internal = families.getOrElse(InternalTxnColumnFamilyName, throw new IOException(Incomplete))
      if (hasRows(db, internal, skipHead = true)) false
      else {
        val head = Option(db.get(internal, NativeHead))
        retained.lastOption match {
          case Some(version) =>
            val txn = manifestTxn(actual, version)
            // A pre-witness installation can be the only copy after its first backup fails.
            val legacy = head.isEmpty && !hasBaseline && legacyCommit(db, txn)
            if (!legacy) {
              val lineage = headLineage(head, version, txn, store).getOrElse(throw new IOException(Incomplete))
              if (hasBaseline && !published.contains(version) && !generation.exists(lineage.contains(_)))
                throw new IOException(Incomplete)
            }
          case None =>
            // A first-batch rollback leaves tombstones and a nonzero sequence, not committed rows.
            if (head.nonEmpty || (store != "refresh_profile/rocksdb" && families.values.exists(hasRows(db, _))))
              throw new IOException(Incomplete)
        }
        inspect((family, key) => families.get(family).flatMap(handle => Option(db.get(handle, key))))
        true
      }
    }

    if (!verify(local) && !verify(recoveredCopy)) throw new IOException(Incomplete)
  }

  private def readOnly[A](path: Path, checkpoint: Option[Path])(
      inspect: (RocksDB, Map[String, ColumnFamilyHandle]) => A
  ): A = {
    val listOptions = new Options()
    val handles     = new java.util.ArrayList[ColumnFamilyHandle]()
    var db: RocksDB = null
    try {
      val families = RocksDB.listColumnFamilies(listOptions, path.toString)
      if (families.isEmpty) throw new IOException(Incomplete)
      val names = families.asScala.map(RocksDBCodec.fromUtf8)
      checkpoint.foreach { published =>
        val required = RocksDB.listColumnFamilies(listOptions, published.toString)
        if (required.isEmpty) throw new IOException("openivm state-sync: invalid committed RocksDB manifest")
        if (!required.asScala.forall(name => names.contains(RocksDBCodec.fromUtf8(name))))
          throw new IOException(Incomplete)
      }
      db = OpenIvmRocksDBMemory.withDescriptors(names.toVector, shareLegacyOptions = true) { descriptors =>
        if (OpenIvmRocksDBMemory.enabled) {
          val options = OpenIvmRocksDBMemory.dbOptions()
          try RocksDB.openReadOnly(options, path.toString, descriptors.asJava, handles)
          finally options.close()
        } else RocksDB.openReadOnly(path.toString, descriptors.asJava, handles)
      }
      inspect(db, names.zip(handles.asScala).toMap)
    } catch {
      case error: RocksDBException => throw new IOException(Incomplete, error)
    } finally {
      handles.asScala.foreach(closeQuietly)
      closeQuietly(db)
      listOptions.close()
    }
  }

  private[rocksdb] def closeQuietly(closeable: AutoCloseable): Unit =
    if (closeable != null) {
      try closeable.close()
      catch {
        case _: Throwable => ()
      }
    }

  /** Point reads and prefix scans of one store, materialized before they return. A family the store does not
    * have reads as empty.
    */
  private[common] trait StateReader {

    /** Reuse one pure decoder's result within an open, unchanged store. Snapshot readers already have
      * the registry's committed-read cache. Callers must never hand mutable cached state to a reader.
      */
    def decoded[A](read: StateReader => A): A = read(this)

    def get(columnFamily: String, key: Array[Byte]): Option[Array[Byte]]
    def multiGet(columnFamily: String, keys: Seq[Array[Byte]]): Seq[Option[Array[Byte]]]
    def scan(columnFamily: String, prefix: Array[Byte]): Vector[(Array[Byte], Array[Byte])]
  }

  /** The outcome of reading a store's committed state without its lock. */
  private[rocksdb] sealed trait CommittedRead[+A]

  private[rocksdb] object CommittedRead {
    final case class Read[A](value: A) extends CommittedRead[A]

    /** No store exists at the path. */
    case object Absent extends CommittedRead[Nothing]

    /** Transactions without a published manifest that changed a family the reader needs. */
    final case class InFlight(transactions: Set[String]) extends CommittedRead[Nothing]
  }

  private[rocksdb] val DefaultLockWaitMs = 2000L
  // A snapshot opens table files on demand, so a store with large view state stays cheap to read.
  private val SnapshotMaxOpenFiles = 64
  private val TouchedFamilyTag     = RocksDBCodec.utf8("openivm-touched-family")
  private val LegacyCommittedTag   = RocksDBCodec.utf8("committed")
  // Keep recent diagnostics across both reopens and size-based rolls of a continuously open store.
  private[rocksdb] val InfoLogFiles = 5L

  private def txnPrefix(txnId: String): Array[Byte] =
    RocksDBCodec.compositeKey(Seq(RocksDBCodec.utf8(txnId)))

  private def txnPrefixEnd(txnId: String): Array[Byte] =
    txnPrefix(txnId) ++ Array(0xff.toByte)

  // Every key of a transaction continues its id with the part separator 0x00 0x00, so this sorts after all of them.
  private def nextTransaction(txnId: String): Array[Byte] =
    txnPrefix(txnId) ++ Array(0.toByte, 1.toByte)

  /** Written with a transaction's first change to `family`, and deleted with its undo rows. */
  private def touchedFamilyKey(txnId: String, family: String): Array[Byte] =
    RocksDBCodec.compositeKey(Seq(RocksDBCodec.utf8(txnId), TouchedFamilyTag, RocksDBCodec.utf8(family)))

  private def touchedFamilyPrefix(txnId: String): Array[Byte] =
    RocksDBCodec.compositeKey(Seq(RocksDBCodec.utf8(txnId), TouchedFamilyTag, Array.emptyByteArray))

  private def prefixed(bytes: Array[Byte], prefix: Array[Byte]): Boolean =
    bytes.length >= prefix.length && java.util.Arrays.equals(bytes.take(prefix.length), prefix)

  /** Transactions a complete manifest in `manifests` records as committed. */
  private def committedTransactions(manifests: Path): Set[String] =
    if (!Files.isDirectory(manifests)) Set.empty
    else {
      val stream = Files.newDirectoryStream(manifests, s"$ManifestPrefix*")
      try
        stream
          .iterator()
          .asScala
          .flatMap { file =>
            parseManifestVersion(file.getFileName.toString).flatMap { version =>
              // Retention may delete an old manifest after the listing; its transaction was cleaned up long before.
              val bytes =
                try Some(Files.readAllBytes(file))
                catch { case _: java.nio.file.NoSuchFileException => None }
              bytes.flatMap(parseManifest(version, _)).flatten
            }
          }
          .toSet
      finally stream.close()
    }

  private def touchedFamilies(db: RocksDB, internal: ColumnFamilyHandle, txnId: String): Set[String] = {
    val prefix = touchedFamilyPrefix(txnId)
    val it     = db.newIterator(internal)
    try {
      val families = Set.newBuilder[String]
      it.seek(prefix)
      while (it.isValid && prefixed(it.key(), prefix)) {
        RocksDBCodec
          .splitComposite(it.key(), maxParts = 3)
          .lift(2)
          .foreach(name => families += RocksDBCodec.fromUtf8(name))
        it.next()
      }
      it.status()
      families.result()
    } finally it.close()
  }

  /** Transactions in `internal` that no manifest in `committed` publishes and that may have changed `families`. */
  private def uncommitted(
      db: RocksDB,
      internal: ColumnFamilyHandle,
      committed: Set[String],
      families: Set[String]
  ): Set[String] = {
    val found = Set.newBuilder[String]
    val it    = db.newIterator(internal)
    try {
      it.seekToFirst()
      while (it.isValid) {
        val key = it.key()
        if (java.util.Arrays.equals(key, NativeHead)) it.next()
        else {
          val txnId = RocksDBCodec.fromUtf8(RocksDBCodec.splitComposite(key, maxParts = 2).head)
          val legacyCommitted =
            db.get(internal, RocksDBCodec.compositeKey(Seq(RocksDBCodec.utf8(txnId), LegacyCommittedTag))) != null
          if (!committed.contains(txnId) && !legacyCommitted) {
            val touched = touchedFamilies(db, internal, txnId)
            // An earlier release recorded no families, so any family may hold that transaction's writes.
            if (touched.isEmpty || touched.exists(families.contains)) found += txnId
          }
          it.seek(nextTransaction(txnId))
        }
      }
      it.status()
    } finally it.close()
    found.result()
  }

  private final class SnapshotReader(db: RocksDB, families: Map[String, ColumnFamilyHandle]) extends StateReader {
    override def get(columnFamily: String, key: Array[Byte]): Option[Array[Byte]] =
      families.get(columnFamily).flatMap(handle => Option(OpenIvmRocksDBMemory.get(db, columnFamily, handle, key)))

    override def multiGet(columnFamily: String, keys: Seq[Array[Byte]]): Seq[Option[Array[Byte]]] =
      families.get(columnFamily) match {
        case Some(handle) if keys.nonEmpty =>
          OpenIvmRocksDBMemory
            .multiGet(db, columnFamily, java.util.Collections.nCopies(keys.size, handle), keys.map(_.clone()).asJava)
            .asScala
            .map(Option(_))
            .toVector
        case _ => keys.map(_ => Option.empty[Array[Byte]]).toVector
      }

    override def scan(columnFamily: String, prefix: Array[Byte]): Vector[(Array[Byte], Array[Byte])] =
      families.get(columnFamily).fold(Vector.empty[(Array[Byte], Array[Byte])]) { handle =>
        val it = db.newIterator(handle)
        try {
          val rows = Vector.newBuilder[(Array[Byte], Array[Byte])]
          it.seek(prefix)
          while (it.isValid && prefixed(it.key(), prefix)) {
            rows += it.key() -> it.value()
            it.next()
          }
          it.status()
          rows.result()
        } finally it.close()
      }
  }

  @volatile private[rocksdb] var beforeSnapshotOpenHookForTesting: String => Unit = (_ => ())

  /** The committed state of the store at `path`, read through a RocksDB read-only instance. That instance takes
    * no lock, writes no file and is closed before this returns, so the owner of the store, in this or another
    * process, is never blocked. A transaction commits when its manifest is published, so the manifests are read
    * before the snapshot opens: one that commits in between counts as in flight. A snapshot in which such a
    * transaction changed one of `families` is not read.
    */
  private[rocksdb] def readCommitted[A](path: String, families: Set[String])(
      body: StateReader => A
  ): CommittedRead[A] = {
    val dir             = Paths.get(path)
    def absent: Boolean = !Files.isRegularFile(dir.resolve("CURRENT"))
    if (absent) return CommittedRead.Absent
    val committed   = committedTransactions(dir.resolve("openivm-manifests"))
    val listOptions = new Options()
    val options     = OpenIvmRocksDBMemory.dbOptions().setMaxOpenFiles(SnapshotMaxOpenFiles)
    val handles     = new java.util.ArrayList[ColumnFamilyHandle]()
    var db: RocksDB = null
    try {
      val existing = RocksDB.listColumnFamilies(listOptions, path).asScala.map(RocksDBCodec.fromUtf8).toSet
      // RocksJava drops this listing's status: while the owner replaces or deletes the MANIFEST that CURRENT names, it
      // lists no family instead of failing. Every store has the default family, so a listing without it is that race,
      // which a later read outlasts, as it does the RocksDBException the open fails with on older RocksJava.
      if (!existing.contains(DefaultColumnFamilyName)) {
        // listColumnFamilies loses its native status. Opening the default family alone recovers it.
        RocksDB.openReadOnly(listOptions, path).close()
        throw new RocksDBException(s"RocksDB listed no column family of $path, whose MANIFEST is missing or replaced")
      }
      beforeSnapshotOpenHookForTesting(path)
      val opened =
        (DefaultColumnFamilyName +: InternalTxnColumnFamilyName +: families.toSeq.sorted).distinct
          .filter(existing.contains)
      db = OpenIvmRocksDBMemory.withDescriptors(opened, shareLegacyOptions = true) { descriptors =>
        RocksDB.openReadOnly(options, path, descriptors.asJava, handles)
      }
      val byName = opened.zip(handles.asScala).toMap
      val inFlight =
        byName.get(InternalTxnColumnFamilyName).fold(Set.empty[String])(uncommitted(db, _, committed, families))
      if (inFlight.nonEmpty) CommittedRead.InFlight(inFlight)
      else CommittedRead.Read(body(new SnapshotReader(db, byName)))
    } catch {
      case _: RocksDBException if absent => CommittedRead.Absent
    } finally {
      handles.asScala.foreach(closeQuietly)
      closeQuietly(db)
      options.close()
      listOptions.close()
    }
  }

  /** Identifies a store incarnation and its committed head. None when that cannot be read. */
  private[rocksdb] def commitToken(path: String): Option[String] =
    try {
      val dir       = Paths.get(path)
      val manifests = dir.resolve("openivm-manifests")
      val newest    = if (Files.isDirectory(manifests)) versionsIn(manifests).lastOption else None
      // A restored checkpoint gains IDENTITY on first writable open without changing the committed head.
      val committed = for {
        version <- newest
        key     <- Option(Files.readAttributes(dir, classOf[BasicFileAttributes]).fileKey())
      } yield s"committed:$key/$version/${manifestTxn(manifests, version)}"
      committed.orElse {
        val identity = dir.resolve("IDENTITY")
        if (!Files.isRegularFile(identity)) None
        else {
          val id = new String(Files.readAllBytes(identity), java.nio.charset.StandardCharsets.UTF_8).trim
          if (id.isEmpty) None else Some(s"$id/${newest.getOrElse(0L)}")
        }
      }
    } catch { case _: IOException | _: java.nio.file.DirectoryIteratorException => None }

  /** The fsync boundary of the external commit manifest, which is the durable commit decision. Tests replace it to
    * model which manifest writes survive a power loss.
    */
  private[common] trait ManifestPersistence {
    def read(path: Path): Array[Byte]
    def syncFile(path: Path): Unit
    def syncDirectory(directory: Path): Unit
  }

  private[common] object ManifestPersistence {
    private val log = LoggerFactory.getLogger(classOf[OpenIvmRocksDB])

    // Java cannot open a directory for fsync on Windows, which is not a supported runtime: a commit there is
    // acknowledged without proof that its manifest entry survives a power loss.
    private val directoriesCannotBeSynced =
      System.getProperty("os.name", "").toLowerCase(java.util.Locale.ROOT).startsWith("windows")
    private val unsyncedDirectoryWarned = new AtomicBoolean(false)

    val Fsync: ManifestPersistence = new ManifestPersistence {
      override def read(path: Path): Array[Byte] = Files.readAllBytes(path)

      override def syncFile(path: Path): Unit = {
        val channel = FileChannel.open(path, StandardOpenOption.WRITE)
        try channel.force(true)
        finally channel.close()
      }

      override def syncDirectory(directory: Path): Unit =
        if (directoriesCannotBeSynced) {
          if (unsyncedDirectoryWarned.compareAndSet(false, true))
            log.warn(
              "Directory fsync is unavailable on this platform, so commit manifests are not guaranteed to " +
                "survive a power loss. Run on Linux for durable commits."
            )
        } else {
          val channel = FileChannel.open(directory, StandardOpenOption.READ)
          try channel.force(true)
          finally channel.close()
        }
    }
  }
}

/** One RocksDB state store.
  *
  * @param lockWait how long an open waits for another process to release the store's RocksDB lock before it
  *                 fails with [[OpenIvmStateLockedException]]; bounded by the configured lock timeout
  * @param lockDeadlineNanos shared deadline for a single operation spanning the registry, file and native locks
  */
final class OpenIvmRocksDB(
    dbPath: String,
    val conf: OpenIvmRocksDBConf,
    columnFamilies: Seq[String],
    lockWait: Long = OpenIvmRocksDB.DefaultLockWaitMs,
    lockDeadlineNanos: Option[Long] = None
) {
  import OpenIvmRocksDB._

  private val lockWaitMs = math.max(0L, math.min(lockWait, conf.lockTimeoutMs))
  private val writeMutex = new ReentrantLock()
  private final class BatchStats {
    var activeKeys: Long                                    = 0L
    var activeBytes: Long                                   = 0L
    var logicalKeys: Long                                   = 0L
    var logicalBytes: Long                                  = 0L
    val activeColumnFamilies: mutable.LinkedHashSet[String] = mutable.LinkedHashSet.empty[String]
    lazy val lineage                                        = OpenIvmStateBarrier.publicationLineage(normalizedDbPath)
    lazy val txnId: String =
      if (lineage.isDefined) java.util.UUID.randomUUID().toString
      else s"${Thread.currentThread().getId}-${System.nanoTime()}"
    var undoSeq: Long   = 0L
    var manifestWritten = false
    // Families this transaction changed so far, each announced by a marker in its internal family.
    val touchedFamilies: mutable.HashSet[String] = mutable.HashSet.empty[String]

    def add(bytes: Long): Unit = {
      activeKeys += 1L
      activeBytes += bytes
      logicalKeys += 1L
      logicalBytes += bytes
    }

    def touch(columnFamily: String): Unit = {
      activeColumnFamilies += columnFamily
    }

    def resetActive(): Unit = {
      activeKeys = 0L
      activeBytes = 0L
      activeColumnFamilies.clear()
    }

    def addPhysical(bytes: Long): Unit = {
      activeKeys += 1L
      activeBytes += bytes
    }
  }
  private val activeBatchStats = new ThreadLocal[BatchStats]()

  private val declaredColumnFamilies: Seq[String] =
    (DefaultColumnFamilyName +: InternalTxnColumnFamilyName +: columnFamilies.filterNot(
      _ == DefaultColumnFamilyName
    )).distinct

  private val normalizedDbPath = RocksDBCodec.requireLocalPath(dbPath)
  private val dbDir            = Paths.get(normalizedDbPath)
  private val manifestsDir     = dbDir.resolve("openivm-manifests")

  @volatile private var dbHandle: RocksDB                                    = _
  @volatile private var columnFamilyHandles: Map[String, ColumnFamilyHandle] = Map.empty
  @volatile private var versionValue: Long                                   = 0L
  @volatile private var closed                                               = false
  @volatile private var dirtySinceFlush                                      = false
  @volatile private var dirtyColumnFamilies                                  = Set.empty[String]

  private val compactCalls                                               = new AtomicLong(0L)
  @volatile private var beforeFlushHookForTesting: Seq[String] => Unit   = (_: Seq[String]) => ()
  @volatile private var beforeSyncWalHookForTesting: () => Unit          = () => ()
  @volatile private var afterManifestHookForTesting: () => Unit          = () => ()
  @volatile private var beforeCloseHookForTesting: () => Unit            = () => ()
  @volatile private var afterRawOpenHookForTesting: () => Unit           = () => ()
  @volatile private var beforeMetadataSnapshotHookForTesting: () => Unit = () => ()
  @volatile private var manifestPersistence: ManifestPersistence         = ManifestPersistence.Fsync
  // A published manifest whose directory entry is not yet proven durable. No commit may build on it until recovery
  // has made it durable, because a power loss could still drop it while later commits survive.
  @volatile private var unconfirmedManifest: Option[Path] = None
  // A durable commit, with its native head, whose undo rows are not discarded yet. No commit may follow it: once
  // retention prunes its manifest, recovery would roll it back over newer commits.
  @volatile private var uncleanedCommit: Option[(String, Option[Array[Byte]])] = None
  private var manifestsParentSynced                                            = false
  // The undo of a batch that could not be rolled back. Until it has been applied, a read could see part of the batch,
  // and a later recovery would apply it over newer commits.
  @volatile private var unappliedUndo = false

  private def cf(name: String): ColumnFamilyHandle =
    columnFamilyHandles.getOrElse(
      name,
      throw new IllegalArgumentException(
        s"OpenIVM RocksDB at $normalizedDbPath was not opened with column family '$name'. " +
          s"Declared column families: ${columnFamilyHandles.keys.toSeq.sorted.mkString(", ")}"
      )
    )

  private def ensureLoaded(): RocksDB = {
    if (closed) {
      throw new IllegalStateException(s"OpenIVM RocksDB at $normalizedDbPath is already closed.")
    }
    if (dbHandle == null) {
      load()
    }
    val current = dbHandle
    if (current == null) {
      throw new IllegalStateException(s"OpenIVM RocksDB at $normalizedDbPath is not loaded.")
    }
    current
  }

  private def listExistingColumnFamilies(): Seq[String] = {
    if (!Files.exists(dbDir.resolve("CURRENT"))) {
      Seq(DefaultColumnFamilyName)
    } else {
      val options = new Options()
      try {
        val names = RocksDB.listColumnFamilies(options, normalizedDbPath).asScala.map(RocksDBCodec.fromUtf8).toSeq
        if (names.isEmpty) Seq(DefaultColumnFamilyName) else names
      } finally {
        options.close()
      }
    }
  }

  private def flushColumnFamilies(localDb: RocksDB, columnFamilies: Iterable[String]): Unit = {
    val targetColumnFamilies = columnFamilies.iterator.filter(columnFamilyHandles.contains).toSeq.distinct match {
      case Seq() => columnFamilyHandles.keys.toSeq.sorted
      case names => names
    }
    beforeFlushHookForTesting(targetColumnFamilies)
    val flushOptions = new FlushOptions().setWaitForFlush(true)
    val started      = System.nanoTime()
    var failed       = true
    try {
      localDb.flush(flushOptions, targetColumnFamilies.map(cf).asJava)
      failed = false
    } finally {
      flushOptions.close()
      OpenIvmMetrics.recordRocksDbFlush(
        OpenIvmRocksDBTelemetry.scopeForPath(normalizedDbPath),
        System.nanoTime() - started,
        targetColumnFamilies.size,
        failed
      )
    }
    dirtySinceFlush = false
    dirtyColumnFamilies = Set.empty
  }

  private def flushDirtyColumnFamilies(localDb: RocksDB): Unit =
    flushColumnFamilies(localDb, dirtyColumnFamilies)

  private def sstFileCountInternal(localDb: RocksDB): Int =
    localDb.getLiveFilesMetaData.size()

  private def writeManifest(newVersion: Long, sstCount: Int, txnId: String): Unit = {
    Files.createDirectories(manifestsDir)
    val manifestPath = manifestsDir.resolve(s"$ManifestPrefix$newVersion")
    val tmpPath = manifestsDir.resolve(
      s".$ManifestPrefix$newVersion.${Thread.currentThread().getId}.${System.nanoTime()}.tmp"
    )
    val payload =
      s"""{"version":$newVersion,"timestampMs":${System.currentTimeMillis()},"sstCount":$sstCount,"txnId":"$txnId"}"""
    try {
      Files.write(tmpPath, RocksDBCodec.utf8(payload))
      // The rename must publish bytes that are already durable.
      manifestPersistence.syncFile(tmpPath)
      // A published manifest is the commit decision; never replace one, even one with an unresolved outcome.
      if (Files.exists(manifestPath)) throw new FileAlreadyExistsException(manifestPath.toString)
      Files.move(tmpPath, manifestPath, StandardCopyOption.ATOMIC_MOVE)
    } catch {
      case t: Throwable =>
        // Nothing after the rename can fail here, so this only discards an unpublished temporary file.
        try Files.deleteIfExists(tmpPath)
        catch { case e: IOException => t.addSuppressed(e) }
        throw t
    }
    OpenIvmStateBarrier.recordWrite(normalizedDbPath)
  }

  private def syncManifestDirectories(): Unit = {
    manifestPersistence.syncDirectory(manifestsDir)
    if (!manifestsParentSynced) {
      manifestPersistence.syncDirectory(dbDir)
      manifestsParentSynced = true
    }
  }

  /** A visible manifest may predate its fsync: a crash in the publication window, or the previous protocol. */
  private def persistManifest(manifest: Path): Unit = {
    manifestPersistence.syncFile(manifest)
    syncManifestDirectories()
  }

  /** Make a published but unconfirmed manifest durable before a commit builds on it or discards its undo rows. The
    * flag stays set until recovery has also succeeded, so a failure here keeps blocking later commits.
    */
  private def resolveUnconfirmedManifest(): Unit =
    unconfirmedManifest.foreach { manifest =>
      persistManifest(manifest)
      recoverLogicalTransactions()
      unconfirmedManifest = None
    }

  private def resolveUncleanedCommit(): Unit =
    uncleanedCommit.foreach { case (txnId, proof) =>
      cleanupTxn(txnId, syncWalWrite = false, proof = proof)
      uncleanedCommit = None
    }

  private def resolveUnappliedUndo(): Unit =
    if (unappliedUndo) {
      recoverLogicalTransactions()
      unappliedUndo = false
    }

  /** An unreadable manifest is not proof that its transaction was never committed, so a read failure propagates and
    * recovery stops before it can roll anything back. A complete manifest without a transaction id is a legacy one.
    */
  private def readManifestTxns(): ManifestScan = {
    Files.createDirectories(manifestsDir)
    val stream = Files.newDirectoryStream(manifestsDir, s"$ManifestPrefix*")
    val files =
      try
        stream
          .iterator()
          .asScala
          .map { path =>
            val bytes   = manifestPersistence.read(path)
            val version = parseManifestVersion(path.getFileName.toString)
            val named   = ManifestTxnPattern.findFirstMatchIn(RocksDBCodec.fromUtf8(bytes)).map(_.group(1))
            ManifestFile(path, version, version.flatMap(parseManifest(_, bytes)), named)
          }
          .toVector
      finally stream.close()
    val newest     = files.flatMap(_.version).sorted.lastOption
    val incomplete = files.filter(_.record.isEmpty)
    ManifestScan(
      committed = files.collect { case ManifestFile(path, _, Some(Some(txn)), _) => txn -> path }.toMap,
      undecided = incomplete.collect { case ManifestFile(path, _, _, Some(txn)) => txn -> path }.toMap,
      newestIncomplete = incomplete.find(file => file.version.isDefined && file.version == newest).map(_.path)
    )
  }

  private def writePhysicalBatch(
      batch: WriteBatch,
      stats: BatchStats,
      syncWalWrite: Boolean = conf.walEnabled
  ): Unit = {
    val started = System.nanoTime()
    val localDb = ensureLoaded()
    val writeOptions = new WriteOptions()
      .setSync(conf.walEnabled && syncWalWrite)
      .setDisableWAL(!conf.walEnabled)
    var failed = true
    try {
      localDb.write(writeOptions, batch)
      dirtySinceFlush = true
      dirtyColumnFamilies = dirtyColumnFamilies ++ stats.activeColumnFamilies
      failed = false
    } finally {
      writeOptions.close()
      // A failed write may still have applied, so it counts as one.
      OpenIvmStateBarrier.recordWrite(normalizedDbPath)
      OpenIvmMetrics.RocksDbCommitBatchLastBytes.set(stats.logicalBytes)
      OpenIvmMetrics.RocksDbCommitBatchActiveBytes.set(0L)
      OpenIvmMetrics.recordRocksDbWrite(
        OpenIvmRocksDBTelemetry.scopeForPath(normalizedDbPath),
        System.nanoTime() - started,
        stats.activeKeys,
        stats.activeBytes,
        failed
      )
    }
  }

  private def syncWal(localDb: RocksDB): Unit = {
    val started = System.nanoTime()
    var failed  = true
    try {
      beforeSyncWalHookForTesting()
      localDb.syncWal()
      failed = false
    } finally {
      OpenIvmMetrics.recordRocksDbWalSync(
        OpenIvmRocksDBTelemetry.scopeForPath(normalizedDbPath),
        System.nanoTime() - started,
        failed
      )
    }
  }

  private def commitLogicalBatch(batch: WriteBatch, stats: BatchStats): Long = {
    val started  = System.nanoTime()
    var sstCount = 0
    var failed   = true
    try {
      val nextVersion = versionValue + 1L
      // Keep the previous native head until the manifest commits. The new witness
      // shares the data's durability barrier and is rolled back with the transaction.
      val proof = stats.lineage.map { lineage =>
        val key   = pendingHead(stats.txnId)
        val bytes = encodeHead(nextVersion, stats.txnId, lineage)
        batch.put(cf(InternalTxnColumnFamilyName), key, bytes)
        stats.touch(InternalTxnColumnFamilyName)
        stats.addPhysical(key.length.toLong + bytes.length)
        bytes
      }
      if (stats.activeKeys > 0L) {
        writePhysicalBatch(batch, stats, syncWalWrite = false)
        batch.clear()
        stats.resetActive()
      }

      val localDb = ensureLoaded()
      // Keep every pre-manifest write in the WAL, then publish one durability
      // barrier per logical commit. This avoids fsync amplification from
      // syncing each internal bookkeeping batch independently while still
      // guaranteeing the undo log and data mutations are durable before the
      // manifest makes the new version visible.
      if (conf.walEnabled) {
        syncWal(localDb)
      } else {
        flushDirtyColumnFamilies(localDb)
      }
      sstCount = sstFileCountInternal(localDb)

      writeManifest(nextVersion, sstCount, stats.txnId)
      stats.manifestWritten = true
      // The manifest is published: from here a failure must not roll the data back or let a later commit reuse
      // this version. Until its directory entry is synced, the outcome is unconfirmed and no commit may follow.
      versionValue = nextVersion
      unconfirmedManifest = Some(manifestsDir.resolve(s"$ManifestPrefix$nextVersion"))
      syncManifestDirectories()
      unconfirmedManifest = None
      uncleanedCommit = Some(stats.txnId -> proof)
      afterManifestHookForTesting()
      // The durable manifest is the commit marker. Cleanup can stay on
      // the regular WAL/flush path because recovery replays or removes any
      // leftover undo rows by consulting the manifest set on reopen.
      resolveUncleanedCommit()
      failed = false
      nextVersion
    } finally {
      OpenIvmMetrics.RocksDbCommitBatchLastBytes.set(stats.logicalBytes)
      OpenIvmMetrics.recordRocksDbCommit(
        OpenIvmRocksDBTelemetry.scopeForPath(normalizedDbPath),
        System.nanoTime() - started,
        stats.logicalKeys,
        stats.logicalBytes,
        sstCount,
        failed
      )
    }
  }

  private def cleanupTxn(
      txnId: String,
      syncWalWrite: Boolean = conf.walEnabled,
      proof: Option[Array[Byte]] = None
  ): Unit = {
    val batch = new WriteBatch()
    try {
      batch.deleteRange(cf(InternalTxnColumnFamilyName), txnPrefix(txnId), txnPrefixEnd(txnId))
      val stats = new BatchStats
      stats.touch(InternalTxnColumnFamilyName)
      stats.addPhysical(txnPrefix(txnId).length.toLong + txnPrefixEnd(txnId).length.toLong)
      proof.foreach { bytes =>
        batch.put(cf(InternalTxnColumnFamilyName), NativeHead, bytes)
        stats.addPhysical(NativeHead.length.toLong + bytes.length)
      }
      writePhysicalBatch(batch, stats, syncWalWrite = syncWalWrite)
    } finally {
      batch.close()
    }
  }

  private def maybeWritePhysicalBatch(batch: WriteBatch, stats: BatchStats): Unit = {
    OpenIvmMetrics.RocksDbCommitBatchActiveBytes.set(stats.activeBytes)
    if (conf.maxWriteBatchBytes > 0L && stats.activeBytes >= conf.maxWriteBatchBytes) {
      writePhysicalBatch(batch, stats, syncWalWrite = false)
      batch.clear()
      stats.resetActive()
      OpenIvmMetrics.RocksDbCommitBatchActiveBytes.set(0L)
    }
  }

  private def undoKey(txnId: String, sequence: Long, columnFamily: String, key: Array[Byte]): Array[Byte] =
    RocksDBCodec.compositeKey(
      Seq(
        RocksDBCodec.utf8(txnId),
        RocksDBCodec.encodeLongBE(Long.MaxValue - sequence),
        RocksDBCodec.utf8(columnFamily),
        key
      )
    )

  private def recordUndo(batch: WriteBatch, stats: BatchStats, columnFamily: String, key: Array[Byte]): Unit = {
    if (columnFamily == InternalTxnColumnFamilyName) return
    if (stats.touchedFamilies.add(columnFamily)) {
      // Lands in the same physical batch as the first change to the family, so a reader that does not take the
      // lock can tell which families an unpublished transaction may already have changed.
      val marker = touchedFamilyKey(stats.txnId, columnFamily)
      stats.touch(InternalTxnColumnFamilyName)
      stats.addPhysical(marker.length.toLong)
      batch.put(cf(InternalTxnColumnFamilyName), marker, Array.emptyByteArray)
    }
    val localDb = ensureLoaded()
    val old     = Option(localDb.get(cf(columnFamily), key))
    val value = old match {
      case Some(bytes) => RocksDBCodec.compositeKey(Seq(RocksDBCodec.utf8("put"), bytes))
      case None        => RocksDBCodec.compositeKey(Seq(RocksDBCodec.utf8("delete")))
    }
    val logKey = undoKey(stats.txnId, stats.undoSeq, columnFamily, key)
    stats.undoSeq += 1L
    stats.touch(InternalTxnColumnFamilyName)
    stats.addPhysical(logKey.length.toLong + value.length.toLong)
    batch.put(cf(InternalTxnColumnFamilyName), logKey, value)
  }

  private def recordRangeUndo(
      batch: WriteBatch,
      stats: BatchStats,
      columnFamily: String,
      startKey: Array[Byte],
      endKey: Array[Byte]
  ): Unit = {
    if (columnFamily == InternalTxnColumnFamilyName) return
    val localDb = ensureLoaded()
    val it      = localDb.newIterator(cf(columnFamily))
    try {
      it.seek(startKey)
      while (it.isValid && java.util.Arrays.compareUnsigned(it.key(), endKey) < 0) {
        recordUndo(batch, stats, columnFamily, it.key())
        it.next()
        maybeWritePhysicalBatch(batch, stats)
      }
      it.status()
    } finally {
      it.close()
    }
  }

  private def rollbackTxn(txnId: String): Unit = {
    val localDb = ensureLoaded()
    val it      = localDb.newIterator(cf(InternalTxnColumnFamilyName))
    val batch   = new WriteBatch()
    val stats   = new BatchStats
    try {
      it.seek(txnPrefix(txnId))
      while (it.isValid && startsWith(it.key(), txnPrefix(txnId))) {
        val parts = RocksDBCodec.splitComposite(it.key(), maxParts = 4)
        if (parts.length == 4) {
          val columnFamily = RocksDBCodec.fromUtf8(parts(2))
          val key          = parts(3)
          val valueParts   = RocksDBCodec.splitComposite(it.value(), maxParts = 2)
          RocksDBCodec.fromUtf8(valueParts.headOption.getOrElse(Array.emptyByteArray)) match {
            case "put" if valueParts.length == 2 =>
              stats.touch(columnFamily)
              batch.put(cf(columnFamily), key, valueParts(1))
              stats.addPhysical(key.length.toLong + valueParts(1).length.toLong)
            case "delete" =>
              stats.touch(columnFamily)
              batch.delete(cf(columnFamily), key)
              stats.addPhysical(key.length.toLong)
            case _ => ()
          }
          maybeWritePhysicalBatch(batch, stats)
        }
        it.next()
      }
      it.status()
      if (stats.activeKeys > 0L) {
        writePhysicalBatch(batch, stats)
        batch.clear()
        stats.resetActive()
      }
    } finally {
      it.close()
      batch.close()
    }
    cleanupTxn(txnId)
  }

  private def recoverLogicalTransactions(): Unit = {
    if (!columnFamilyHandles.contains(InternalTxnColumnFamilyName)) return
    val manifests = readManifestTxns()
    val localDb   = ensureLoaded()
    val it        = localDb.newIterator(cf(InternalTxnColumnFamilyName))
    val txns      = scala.collection.mutable.Set.empty[String]
    val committed = scala.collection.mutable.Set.empty[String]
    try {
      it.seekToFirst()
      while (it.isValid) {
        val parts = RocksDBCodec.splitComposite(it.key(), maxParts = 2)
        if (parts.length == 2) {
          val txnId = RocksDBCodec.fromUtf8(parts.head)
          txns += txnId
          if (RocksDBCodec.fromUtf8(parts(1)) == "committed") committed += txnId
        }
        it.next()
      }
      it.status()
    } finally {
      it.close()
    }
    // A rollback discards what may be an acknowledged commit, so settle every transaction before writing for any.
    txns.filterNot(txnId => manifests.committed.contains(txnId) || committed.contains(txnId)).foreach { txnId =>
      manifests.undecided.get(txnId).orElse(manifests.newestIncomplete).foreach { path =>
        throw new IOException(
          s"OpenIVM RocksDB at $normalizedDbPath cannot roll back transaction $txnId: commit manifest " +
            s"${path.getFileName} is incomplete and may record a commit that was acknowledged. " +
            "Restore or remove that manifest, then reopen."
        )
      }
    }
    txns.foreach { txnId =>
      if (manifests.committed.contains(txnId) || committed.contains(txnId)) {
        // Discarding the undo rows commits the transaction for good, so its manifest must be durable first.
        manifests.committed.get(txnId).foreach(persistManifest)
        val proof = Option(localDb.get(cf(InternalTxnColumnFamilyName), pendingHead(txnId)))
          .filter(_ => manifestTxn(manifestsDir, readCurrentVersion()) == txnId)
        cleanupTxn(txnId, proof = proof)
      } else rollbackTxn(txnId)
    }
  }

  private def startsWith(bytes: Array[Byte], prefix: Array[Byte]): Boolean = {
    if (prefix.length > bytes.length) return false
    var index = 0
    while (index < prefix.length) {
      if (bytes(index) != prefix(index)) {
        return false
      }
      index += 1
    }
    true
  }

  private final class PrefixScanIterator(
      localDb: RocksDB,
      handle: ColumnFamilyHandle,
      columnFamily: String,
      prefix: Array[Byte]
  ) extends Iterator[(Array[Byte], Array[Byte])]
      with AutoCloseable {

    private val rocksIterator = localDb.newIterator(handle)
    private var done          = false

    rocksIterator.seek(prefix)

    override def hasNext: Boolean = {
      if (done) {
        false
      } else {
        val valid = rocksIterator.isValid && startsWith(rocksIterator.key(), prefix)
        if (!valid) {
          close()
        }
        valid
      }
    }

    override def next(): (Array[Byte], Array[Byte]) = {
      if (!hasNext) {
        throw new NoSuchElementException("prefixScan exhausted")
      }
      val key   = rocksIterator.key()
      val value = rocksIterator.value()
      OpenIvmMetrics.recordColumnFamilyRead(columnFamily, key.length.toLong + value.length.toLong)
      rocksIterator.next()
      if (!(rocksIterator.isValid && startsWith(rocksIterator.key(), prefix))) {
        close()
      }
      key -> value
    }

    override def close(): Unit =
      if (!done) {
        done = true
        try rocksIterator.status()
        finally rocksIterator.close()
      }
  }

  private def readCurrentVersion(): Long =
    manifestVersions.lastOption.getOrElse(0L)

  private[rocksdb] def withWriteLock[A](body: => A): A = OpenIvmStateBarrier.withDbOperation(normalizedDbPath) {
    writeMutex.lock()
    try body
    finally writeMutex.unlock()
  }

  private[rocksdb] def isClosed: Boolean = closed

  private[rocksdb] def path: String = normalizedDbPath

  private[common] def setBeforeFlushHookForTesting(hook: Seq[String] => Unit): Unit =
    beforeFlushHookForTesting = hook

  private[common] def setBeforeSyncWalHookForTesting(hook: () => Unit): Unit =
    beforeSyncWalHookForTesting = hook

  private[common] def setAfterManifestHookForTesting(hook: () => Unit): Unit =
    afterManifestHookForTesting = hook

  private[common] def setBeforeCloseHookForTesting(hook: () => Unit): Unit =
    beforeCloseHookForTesting = hook

  private[common] def setAfterRawOpenHookForTesting(hook: () => Unit): Unit =
    afterRawOpenHookForTesting = hook

  private[rocksdb] def setBeforeMetadataSnapshotHookForTesting(hook: () => Unit): Unit =
    beforeMetadataSnapshotHookForTesting = hook

  private[common] def setManifestPersistenceForTesting(persistence: ManifestPersistence): Unit =
    manifestPersistence = persistence

  private[rocksdb] def markDirtyForTesting(columnFamilies: Seq[String]): Unit = withWriteLock {
    dirtySinceFlush = true
    dirtyColumnFamilies = dirtyColumnFamilies ++ columnFamilies
  }

  private[common] def put(batch: WriteBatch, columnFamily: String, key: Array[Byte], value: Array[Byte]): Unit = {
    val stats = activeBatchStats.get()
    stats match {
      case null => ()
      case s =>
        recordUndo(batch, s, columnFamily, key)
        s.touch(columnFamily)
        s.add(key.length.toLong + value.length.toLong)
    }
    OpenIvmMetrics.recordColumnFamilyWrite(columnFamily, key.length.toLong + value.length.toLong)
    batch.put(cf(columnFamily), key, value)
    if (stats != null) maybeWritePhysicalBatch(batch, stats)
  }

  private[common] def delete(batch: WriteBatch, columnFamily: String, key: Array[Byte]): Unit = {
    val stats = activeBatchStats.get()
    stats match {
      case null => ()
      case s =>
        recordUndo(batch, s, columnFamily, key)
        s.touch(columnFamily)
        s.add(key.length.toLong)
    }
    OpenIvmMetrics.recordColumnFamilyWrite(columnFamily, key.length.toLong)
    batch.delete(cf(columnFamily), key)
    if (stats != null) maybeWritePhysicalBatch(batch, stats)
  }

  private[common] def deleteRange(
      batch: WriteBatch,
      columnFamily: String,
      startKey: Array[Byte],
      endKey: Array[Byte]
  ): Unit = {
    val stats = activeBatchStats.get()
    stats match {
      case null => ()
      case s =>
        recordRangeUndo(batch, s, columnFamily, startKey, endKey)
        s.touch(columnFamily)
        s.add(startKey.length.toLong + endKey.length.toLong)
    }
    OpenIvmMetrics.recordColumnFamilyWrite(columnFamily, startKey.length.toLong + endKey.length.toLong)
    batch.deleteRange(cf(columnFamily), startKey, endKey)
    if (stats != null) maybeWritePhysicalBatch(batch, stats)
  }

  private[rocksdb] def manifestVersions: Seq[Long] = {
    Files.createDirectories(manifestsDir)
    versionsIn(manifestsDir)
  }

  private[rocksdb] def compactCallCount: Long = compactCalls.get()

  /** Cross-JVM POSIX file lock at `<dbPath>/openivm-jvm.lock`. Used only in
    * multi-process mode to mutex other JVMs out before opening the RocksDB
    * directory (which RocksDB itself enforces with `<dbPath>/LOCK` —
    * concurrent multi-process opens fail with `Resource temporarily
    * unavailable`).
    */
  private def externalLockPath = dbDir.resolve("openivm-jvm.lock")

  // Reentrancy guard for the cross-JVM external lock. `FileChannel.tryLock()`
  // throws `OverlappingFileLockException` if the same JVM already holds an
  // overlapping region of the same file, so we cannot naively re-acquire
  // from within a callback (e.g. `MvCatalog.rewriteProperties` calls
  // `collectPrefix` from inside `withBatch`). The outer `writeMutex`
  // (ReentrantLock) serialises threads within this JVM, so a single-thread
  // "owner + depth" pattern is sufficient.
  @volatile private var externalLockOwner: Thread = _
  private var externalLockDepth: Int              = 0

  private def waitForLock(deadline: Long, pauseMs: Long): Boolean = {
    val remaining = deadline - System.nanoTime()
    if (remaining <= 0L) false
    else {
      // Stagger competing drivers and give even a short timeout its final acquisition attempt.
      val delay = java.util.concurrent.ThreadLocalRandom.current().nextLong(pauseMs / 2, pauseMs + 1)
      try TimeUnit.NANOSECONDS.sleep(math.min(remaining, TimeUnit.MILLISECONDS.toNanos(delay)))
      catch {
        case interrupted: InterruptedException =>
          Thread.currentThread().interrupt()
          throw OpenIvmStateLockedException.busy(normalizedDbPath, conf.lockTimeoutMs, interrupted)
      }
      true
    }
  }

  private def withExternalLock[A](measureWait: Boolean)(recordWaitNanos: Long => Unit)(body: => A): A = {
    val current = Thread.currentThread()
    if (externalLockOwner eq current) {
      if (measureWait) recordWaitNanos(0L)
      externalLockDepth += 1
      try body
      finally externalLockDepth -= 1
    } else {
      Files.createDirectories(dbDir)
      val ch = FileChannel.open(externalLockPath, StandardOpenOption.CREATE, StandardOpenOption.WRITE)
      try {
        val waitStarted = if (measureWait) System.nanoTime() else 0L
        val deadline =
          lockDeadlineNanos.getOrElse(System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(conf.lockTimeoutMs))
        var acquired: FileLock   = null
        var lastError: Throwable = null
        var retry                = true
        while (acquired == null && retry) {
          try {
            acquired = ch.tryLock()
          } catch {
            case e: OverlappingFileLockException =>
              lastError = e
              acquired = null
            case e: java.io.IOException =>
              lastError = e
              acquired = null
          }
          if (acquired == null) retry = waitForLock(deadline, 50L)
        }
        if (measureWait) recordWaitNanos(System.nanoTime() - waitStarted)
        if (acquired == null) {
          throw OpenIvmStateLockedException.externalLockTimeout(normalizedDbPath, conf.lockTimeoutMs, lastError)
        }
        externalLockOwner = current
        externalLockDepth = 1
        try body
        finally {
          externalLockDepth = 0
          externalLockOwner = null
          try acquired.release()
          catch { case _: Throwable => () }
        }
      } finally {
        closeQuietly(ch)
      }
    }
  }

  /** A publication shares its acquisition deadline with the slot and file locks. Other opens use `lockWaitMs`.
    * Only retry the native open, never an operation that could have already committed.
    */
  private def openNative(
      options: DBOptions,
      descriptors: Seq[ColumnFamilyDescriptor],
      handles: java.util.ArrayList[ColumnFamilyHandle]
  ): RocksDB = {
    val deadline        = lockDeadlineNanos.getOrElse(System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(lockWaitMs))
    var pause           = 10L
    var opened: RocksDB = null
    while (opened == null) {
      try opened = RocksDB.open(options, normalizedDbPath, descriptors.asJava, handles)
      catch {
        case error: RocksDBException if OpenIvmStateLockedException.isLockConflict(error) =>
          handles.clear()
          if (!waitForLock(deadline, pause))
            throw OpenIvmStateLockedException.held(normalizedDbPath, error, publication = lockDeadlineNanos.isDefined)
          pause = math.min(pause * 2L, 200L)
      }
    }
    opened
  }

  private def openInternal(): Unit = {
    Files.createDirectories(dbDir)
    Files.createDirectories(manifestsDir)

    val existingColumnFamilies = listExistingColumnFamilies()
    // Creating the store or one of its column families changes what a publication must carry.
    val creates = !Files.exists(dbDir.resolve("CURRENT")) ||
      declaredColumnFamilies.exists(name => !existingColumnFamilies.contains(name))
    val allColumnFamilies = (existingColumnFamilies ++ declaredColumnFamilies).distinct
    val handles           = new java.util.ArrayList[ColumnFamilyHandle]()
    // RocksDB reserves 1.1 times the 64 MiB write buffer for each WAL and 4 MiB for each MANIFEST it writes, and an
    // open store keeps both, about 74 MiB for a few KiB of state. Writing without the reservation changes no byte and
    // no sync. Each open also starts a new info log, of which RocksDB keeps 1,000 by default.
    val options = OpenIvmRocksDBMemory
      .dbOptions()
      .setCreateIfMissing(true)
      .setCreateMissingColumnFamilies(true)
      .setAtomicFlush(true)
      .setAllowFAllocate(false)
    var openedDb: RocksDB = null
    try {
      openedDb = OpenIvmRocksDBMemory.withDescriptors(allColumnFamilies)(openNative(options, _, handles))
      if (creates) OpenIvmStateBarrier.recordWrite(normalizedDbPath)
      dbHandle = openedDb
      columnFamilyHandles = allColumnFamilies.zip(handles.asScala).toMap
      dirtySinceFlush = false
      dirtyColumnFamilies = Set.empty
      // Injection point: simulate a post-`RocksDB.open` failure (e.g. a
      // `recoverLogicalTransactions`/`readCurrentVersion` throw) that occurs
      // AFTER the native `<dbPath>/LOCK` is held, to prove the catch below
      // releases the lock and resets state for a clean retry.
      afterRawOpenHookForTesting()
      recoverLogicalTransactions()
      unconfirmedManifest = None
      uncleanedCommit = None
      unappliedUndo = false
      versionValue = readCurrentVersion()
    } catch {
      case t: Throwable =>
        // A failed open must leave NO trace of a half-initialised handle. The
        // native `RocksDB.open` above acquires `<dbPath>/LOCK`; if a later step
        // (`recoverLogicalTransactions`, `readCurrentVersion`) throws we have
        // already assigned `dbHandle`/`columnFamilyHandles`. Closing `openedDb`
        // releases the native LOCK, but unless we also reset these fields the
        // object is left with a stale, non-null handle pointing at a closed DB.
        // `withNativeHandle` keys "already open?" on `dbHandle != null`, so a
        // stale handle makes the next operation run against a dead DB (or, if
        // the process still owns the file lock, makes the retrying open fail
        // with "lock hold by current process"). Reset every field so a failed
        // open is indistinguishable from "never opened": LOCK released, clean
        // fresh open on retry.
        handles.asScala.foreach(closeQuietly)
        closeQuietly(openedDb)
        dbHandle = null
        columnFamilyHandles = Map.empty
        dirtySinceFlush = false
        dirtyColumnFamilies = Set.empty
        versionValue = 0L
        throw t
    } finally {
      options.close()
    }
  }

  // Only live sessions use this slot. A replacement store can start at the same sequence number.
  private var lastDecoded: Option[(Long, StateReader => Any, Any)] = None

  private def closeInternal(): Unit = {
    lastDecoded = None
    val localDb               = dbHandle
    val localHandles          = columnFamilyHandles.values.toSeq
    var firstError: Throwable = null

    try {
      if (localDb != null) {
        beforeCloseHookForTesting()
      }
      if (localDb != null && dirtySinceFlush) flushDirtyColumnFamilies(localDb)
    } catch { case t: Throwable => firstError = t }

    try localHandles.foreach(closeQuietly)
    finally columnFamilyHandles = Map.empty

    try {
      if (localDb != null) localDb.close()
    } catch {
      case t: Throwable =>
        if (firstError == null) firstError = t
        else firstError.addSuppressed(t)
    } finally {
      dbHandle = null
      dirtySinceFlush = false
      dirtyColumnFamilies = Set.empty
    }

    if (firstError != null) throw firstError
  }

  /** Wrap a body that needs the native RocksDB handle live for its duration.
    *
    * In single-process mode this just ensures the cached handle is open;
    * the handle is NOT closed afterwards (kept hot for the lifetime of the
    * Spark application).
    *
    * In multi-process mode this:
    *   1. acquires the external POSIX lock,
    *   2. opens a fresh RocksDB,
    *   3. runs `body`,
    *   4. closes RocksDB (releasing `<dbPath>/LOCK`),
    *   5. releases the external lock.
    *
    * Always holds the in-JVM `writeMutex` so within one JVM concurrent
    * threads serialise; the external lock then mutexes other JVMs.
    */
  private[rocksdb] def withNativeHandle[A](operation: String)(body: => A): A =
    operation match {
      case "with_batch" | "append_unsynced" | "compact_range" =>
        OpenIvmStateBarrier.withDbMutation(normalizedDbPath) { withNativeHandleUnderBarrier(operation)(body) }
      case _ => OpenIvmStateBarrier.withDbOperation(normalizedDbPath) { withNativeHandleUnderBarrier(operation)(body) }
    }

  private def withNativeHandleUnderBarrier[A](operation: String)(run: => A): A = {
    def body: A = {
      resolveUnappliedUndo()
      run
    }
    if (!OpenIvmRocksDBTelemetry.isActive && !OpenIvmMetrics.enabled) {
      return withWriteLock {
        if (closed) {
          throw new IllegalStateException(s"OpenIVM RocksDB at $normalizedDbPath is already closed.")
        }
        if (conf.multiProcess) {
          withExternalLock(measureWait = false)(_ => ()) {
            if (dbHandle != null) {
              body
            } else {
              openInternal()
              try body
              finally closeInternal()
            }
          }
        } else {
          if (dbHandle == null) openInternal()
          body
        }
      }
    }

    val totalStarted = System.nanoTime()
    val lockStarted  = System.nanoTime()
    writeMutex.lock()
    val lockAcquired = System.nanoTime()

    var externalLockWaitNanos = 0L
    var nativeOpenNanos       = 0L
    var nativeCloseNanos      = 0L
    var bodyNanos             = 0L
    var failed                = true

    def timedBody(): A = {
      val started = System.nanoTime()
      try body
      finally bodyNanos += System.nanoTime() - started
    }

    def timedOpen(): Unit = {
      val started = System.nanoTime()
      try openInternal()
      finally nativeOpenNanos += System.nanoTime() - started
    }

    def timedClose(): Unit = {
      val started = System.nanoTime()
      try closeInternal()
      finally nativeCloseNanos += System.nanoTime() - started
    }

    try {
      if (closed) {
        throw new IllegalStateException(s"OpenIVM RocksDB at $normalizedDbPath is already closed.")
      }
      val result =
        if (conf.multiProcess) {
          withExternalLock(measureWait = true)(waitNanos => externalLockWaitNanos += waitNanos) {
            if (dbHandle != null) {
              // Reentry from a callback running inside an outer withNativeHandle
              // (e.g. MvCatalog.rewriteProperties calls collectPrefix inside
              // withBatch). The outer frame owns the open/close; we just run.
              timedBody()
            } else {
              timedOpen()
              try timedBody()
              finally timedClose()
            }
          }
        } else {
          if (dbHandle == null) timedOpen()
          timedBody()
        }
      failed = false
      result
    } finally {
      val lockReleased = System.nanoTime()
      writeMutex.unlock()
      OpenIvmRocksDBTelemetry.record(
        dbPath = normalizedDbPath,
        operation = operation,
        multiProcess = conf.multiProcess,
        failed = failed,
        totalNanos = lockReleased - totalStarted,
        jvmLockWaitNanos = lockAcquired - lockStarted,
        jvmLockHeldNanos = lockReleased - lockAcquired,
        externalLockWaitNanos = externalLockWaitNanos,
        nativeOpenNanos = nativeOpenNanos,
        nativeCloseNanos = nativeCloseNanos,
        bodyNanos = bodyNanos
      )
      OpenIvmMetrics.recordRocksDbOperation(
        dbScope = OpenIvmRocksDBTelemetry.scopeForPath(normalizedDbPath),
        operation = operation,
        multiProcess = conf.multiProcess,
        failed = failed,
        totalNanos = lockReleased - totalStarted,
        jvmLockWaitNanos = lockAcquired - lockStarted,
        jvmLockHeldNanos = lockReleased - lockAcquired,
        externalLockWaitNanos = externalLockWaitNanos,
        nativeOpenNanos = nativeOpenNanos,
        nativeCloseNanos = nativeCloseNanos,
        bodyNanos = bodyNanos
      )
    }
  }

  def withBatch[A](f: WriteBatch => A): Long = {
    StatementSnapshots.writes()
    withNativeHandle("with_batch")(writeBatch(f))
  }

  private def writeBatch[A](f: WriteBatch => A): Long = {
    resolveUnconfirmedManifest()
    resolveUncleanedCommit()
    val batch = new WriteBatch()
    val stats = new BatchStats
    activeBatchStats.set(stats)
    try {
      f(batch)
      if (stats.logicalKeys > 0L) commitLogicalBatch(batch, stats)
      else versionValue
    } catch {
      case t: Throwable =>
        if ((stats.logicalKeys > 0L || stats.undoSeq > 0L) && !stats.manifestWritten) {
          unappliedUndo = true
          try {
            rollbackTxn(stats.txnId)
            unappliedUndo = false
          } catch {
            case rollbackError: Throwable => t.addSuppressed(rollbackError)
          }
        }
        throw t
    } finally {
      activeBatchStats.remove()
      batch.close()
    }
  }

  /** Writes one RocksDB batch without the logical-transaction undo log, the
    * manifest version, or a WAL fsync. Only for append-only diagnostics, such as
    * refresh profiles, that need neither cross-batch atomicity nor power-loss
    * durability. The batch applies atomically; with the WAL enabled it survives
    * a process crash, and the next synced commit or flush makes it durable.
    */
  def appendUnsynced(columnFamily: String, rows: Seq[(Array[Byte], Array[Byte])]): Unit =
    if (rows.nonEmpty) withNativeHandle("append_unsynced") {
      val batch = new WriteBatch()
      val stats = new BatchStats
      try {
        stats.touch(columnFamily)
        rows.foreach { case (key, value) =>
          val bytes = key.length.toLong + value.length.toLong
          batch.put(cf(columnFamily), key, value)
          stats.add(bytes)
          OpenIvmMetrics.recordColumnFamilyWrite(columnFamily, bytes)
        }
        writePhysicalBatch(batch, stats, syncWalWrite = false)
      } finally batch.close()
    }

  /** Drops rows below the age cutoff or outside the newest `maxBytes` with one range tombstone, then compacts
    * the family so the rows leave its files. Like [[appendUnsynced]] this skips the logical-transaction undo log and the manifest version, so
    * it is only for diagnostic rows that age out, for which either outcome of a crash is fine. Returns whether any
    * row was removed. Zero bytes disables the size limit.
    */
  private[common] def expireUnsynced(columnFamily: String, ageCutoff: Array[Byte], maxBytes: Long): Boolean =
    withNativeHandle("expire_unsynced") {
      val handle = cf(columnFamily)
      // Both histories sort by timestamp. Keep the newest suffix that fits; probe lengths without copying SQL.
      val endKey =
        if (maxBytes <= 0L) ageCutoff
        else {
          val it = dbHandle.newIterator(handle)
          try {
            val probe     = ByteBuffer.allocate(0)
            var remaining = maxBytes
            it.seekToLast()
            while (it.isValid && remaining >= 0L) {
              remaining -= it.key(probe).toLong + it.value(probe).toLong
              if (remaining >= 0L) it.prev()
            }
            it.status()
            // Appending NUL is the least exclusive bound that also removes the over-budget row itself.
            if (it.isValid && java.util.Arrays.compareUnsigned(it.key(), ageCutoff) >= 0) it.key() :+ 0.toByte
            else ageCutoff
          } finally it.close()
        }
      val first = dbHandle.newIterator(handle)
      val expired =
        try {
          first.seekToFirst()
          first.status()
          first.isValid && java.util.Arrays.compareUnsigned(first.key(), endKey) < 0
        } finally first.close()
      if (expired) {
        val batch = new WriteBatch()
        val stats = new BatchStats
        try {
          stats.touch(columnFamily)
          stats.add(endKey.length.toLong)
          batch.deleteRange(handle, Array.emptyByteArray, endKey)
          writePhysicalBatch(batch, stats, syncWalWrite = false)
        } finally batch.close()
        // The expired rows sit mostly in the bottommost level, which a default manual compaction skips.
        val options = new CompactRangeOptions()
          .setBottommostLevelCompaction(CompactRangeOptions.BottommostLevelCompaction.kForceOptimized)
        try dbHandle.compactRange(handle, null, null, options)
        finally options.close()
      }
      expired
    }

  /** Keep this database's native handle open for one short, logical catalog
    * operation. Nested reads, scans, and batches reuse the handle and the
    * cross-process lock instead of reopening RocksDB for every key.
    *
    * Callers must not run Spark jobs or acquire sessions for other databases
    * inside this scope. A session deliberately serializes access to this one
    * RocksDB shard in multi-process mode.
    */
  def withSession[A](body: => A): A = withNativeHandle("session")(body)

  private[common] def hasColumnFamily(name: String): Boolean =
    withNativeHandle("has_family")(columnFamilyHandles.contains(name))

  /** Optional families are created under the batch's mutation barrier and native lock. The family can
    * survive a rollback empty. Subsequent opens discover it alongside the declared families.
    */
  private[common] def ensureColumnFamilyInBatch(name: String): Unit = {
    require(activeBatchStats.get() != null, "Column family creation requires a write batch")
    if (!columnFamilyHandles.contains(name)) {
      val options = OpenIvmRocksDBMemory.familyOptions(name)
      try {
        val handle = dbHandle.createColumnFamily(new ColumnFamilyDescriptor(RocksDBCodec.utf8(name), options))
        columnFamilyHandles += name -> handle
      } finally options.close()
    }
  }

  /** This store as a [[OpenIvmRocksDB.StateReader]]. Read inside [[withSession]] for one consistent view. */
  private[common] lazy val reader: StateReader = new StateReader {
    override def decoded[A](read: StateReader => A): A = {
      if (conf.multiProcess || !writeMutex.isHeldByCurrentThread || dbHandle == null) return read(this)
      // withSession holds the writer lock from the sequence check through decoding.
      val sequence = dbHandle.getLatestSequenceNumber
      lastDecoded match {
        case Some((version, decode, value)) if sequence == version && (decode eq read) => value.asInstanceOf[A]
        case _ =>
          val value = read(this)
          lastDecoded = Some((sequence, read, value))
          value
      }
    }

    override def get(columnFamily: String, key: Array[Byte]): Option[Array[Byte]] =
      if (hasColumnFamily(columnFamily)) OpenIvmRocksDB.this.get(columnFamily, key) else None

    override def multiGet(columnFamily: String, keys: Seq[Array[Byte]]): Seq[Option[Array[Byte]]] =
      if (hasColumnFamily(columnFamily)) OpenIvmRocksDB.this.multiGet(columnFamily, keys)
      else keys.map(_ => Option.empty[Array[Byte]])

    override def scan(columnFamily: String, prefix: Array[Byte]): Vector[(Array[Byte], Array[Byte])] =
      if (!hasColumnFamily(columnFamily)) Vector.empty
      else {
        val rows = Vector.newBuilder[(Array[Byte], Array[Byte])]
        foreachPrefix(columnFamily, prefix)((key, value) => rows += key -> value)
        rows.result()
      }
  }

  /** Seals the newest commit of a store without a native head, once no transaction is in flight. A release before
    * native heads leaves such stores: it writes no head, and its recovery deletes this build's from every store it
    * opens, as a transaction it does not know. Its own commits are sealed wherever the store was restored from. A
    * store it only opened, on a root this build sealed and that release ran again, as in a rollback, still ends in a
    * commit of this build. That one is sealed only when `published`: a published generation captures each store's
    * data and commits together, and this build captures no store without its head.
    */
  private def sealLegacyCommit(
      lineage: => Option[Seq[String]],
      published: Boolean = false,
      restoredHead: Boolean = false
  ): Unit =
    if (versionValue > 0L && !hasRows(dbHandle, cf(InternalTxnColumnFamilyName), skipHead = restoredHead))
      lineage.foreach { proof =>
        val txn = manifestTxn(manifestsDir, versionValue)
        if (!legacyCommit(dbHandle, txn) && !(published && modernCommit(dbHandle, txn)))
          throw new IOException(Incomplete)
        cleanupTxn(txn, proof = Some(encodeHead(versionValue, txn, proof)))
        if (!conf.walEnabled) flushDirtyColumnFamilies(dbHandle)
      }

  /** Whether recovery left no transaction behind and [[sealLegacyCommit]] has nothing to seal here under any
    * publication lineage: the internal family holds no row but the native head, which a store with commits has. A
    * capture of the same files would then recover and seal nothing (#583). False when that cannot be read.
    */
  private[rocksdb] def headSettled: Boolean =
    try
      withNativeHandle("head_settled") {
        val internal = cf(InternalTxnColumnFamilyName)
        !hasRows(dbHandle, internal, skipHead = true) &&
        (versionValue <= 0L || dbHandle.get(internal, NativeHead) != null)
      }
    catch { case _: RocksDBException => false }

  /** Return the family names under the same native lock as the checkpoint, including on a cold open. */
  private[rocksdb] def checkpointTo(destination: java.nio.file.Path): Set[String] = withNativeHandle("checkpoint") {
    sealLegacyCommit(OpenIvmStateBarrier.publicationLineage(normalizedDbPath))
    val checkpoint = Checkpoint.create(dbHandle)
    try checkpoint.createCheckpoint(destination.toString)
    finally checkpoint.close()

    val target = destination.resolve("openivm-manifests")
    Files.createDirectories(target)
    val manifests = Files.newDirectoryStream(manifestsDir, s"$ManifestPrefix*")
    try
      manifests.iterator().asScala.foreach { manifest =>
        if (Files.isSymbolicLink(manifest) || !Files.isRegularFile(manifest))
          throw new java.io.IOException(s"Invalid OpenIVM transaction manifest: $manifest")
        Files.copy(manifest, target.resolve(manifest.getFileName))
      }

    finally manifests.close()
    columnFamilyHandles.keySet
  }

  /** The sequence number of the newest write. Every write advances it; flushes and compactions do not. */
  private[rocksdb] def latestSequenceNumber: Long =
    withNativeHandle("latest_sequence")(dbHandle.getLatestSequenceNumber)

  /** The column families open in this store. */
  private[rocksdb] def familyNames: Set[String] = columnFamilyHandles.keySet

  /** Inspect user keys, not payloads: a retained input block can be tens of MiB. */
  private[common] def onlyUserKeys(allowedFamilies: Set[String])(accept: (String, Array[Byte]) => Boolean): Boolean =
    withNativeHandle("inspect_keys") {
      val families = columnFamilyHandles.keySet - InternalTxnColumnFamilyName
      families.subsetOf(allowedFamilies) && families.forall { family =>
        val it = dbHandle.newIterator(cf(family))
        try {
          it.seekToFirst()
          while (it.isValid && accept(family, it.key())) it.next()
          it.status()
          !it.isValid
        } finally it.close()
      }
    }

  /** Compacts one column family's whole key range. */
  private[rocksdb] def compactFamily(name: String): Unit =
    withNativeHandle("compact_family")(dbHandle.compactRange(cf(name)))

  private[rocksdb] def withCheckpointIdentity[A](body: OpenIvmCheckpointReuse.Identity => A): Option[A] =
    withWriteLock {
      if (closed || conf.multiProcess || dbHandle == null || unappliedUndo) None
      else
        OpenIvmCheckpointReuse
          .readIdentity {
            val directoryKey = Files.readAttributes(dbDir, classOf[BasicFileAttributes]).fileKey()
            val identityPath = dbDir.resolve("IDENTITY")
            val currentPath  = dbDir.resolve("CURRENT")
            val identityKey =
              if (Files.isRegularFile(identityPath) && !Files.isSymbolicLink(identityPath))
                Files.readAttributes(identityPath, classOf[BasicFileAttributes]).fileKey()
              else null
            val currentKey =
              if (Files.isRegularFile(currentPath) && !Files.isSymbolicLink(currentPath))
                Files.readAttributes(currentPath, classOf[BasicFileAttributes]).fileKey()
              else null
            if (directoryKey == null || identityKey == null || currentKey == null) None
            else {
              val identityDigest = OpenIvmSnapshotArchive.sha256(identityPath.toFile)
              val manifests      = Files.newDirectoryStream(manifestsDir, s"$ManifestPrefix*")
              val sidecars =
                try
                  manifests.iterator().asScala.toVector.sortBy(_.getFileName.toString).map { manifest =>
                    if (Files.isSymbolicLink(manifest) || !Files.isRegularFile(manifest))
                      throw new java.io.IOException(s"Invalid OpenIVM transaction manifest: $manifest")
                    manifest.getFileName.toString -> OpenIvmSnapshotArchive.sha256(manifest.toFile)
                  }
                finally manifests.close()
              Some(
                OpenIvmCheckpointReuse.Identity(
                  dbHandle,
                  directoryKey,
                  identityKey,
                  currentKey,
                  identityDigest,
                  dbHandle.getLatestSequenceNumber,
                  columnFamilyHandles.keySet,
                  sidecars
                )
              )
            }
          }
          .map(body)
    }

  /** The write/session mutex protects both lifetime and cross-family coherence.
    * Check the cached handle under that mutex BEFORE entering withSession:
    * an ordinary session alone is allowed to open or recover an unloaded DB.
    */
  private[rocksdb] def captureMetadataIfOpen(
      budget: OpenIvmMetadataSnapshot.Budget
  ): Either[String, OpenIvmMetadataSnapshot.Captured] =
    OpenIvmStateBarrier.withDbInspection(normalizedDbPath, budget) {
      captureMetadataUnderBarrier(budget)
    }

  private def captureMetadataUnderBarrier(
      budget: OpenIvmMetadataSnapshot.Budget
  ): Either[String, OpenIvmMetadataSnapshot.Captured] = {
    import OpenIvmMetadataSnapshot.{Captured, Entry, Unavailable}
    if (!writeMutex.tryLock(budget.remainingNanos, TimeUnit.NANOSECONDS))
      return Left("busy")
    try {
      if (closed || dbHandle == null) Left("not_open")
      else if (conf.multiProcess) Left("multi_process")
      else if (activeBatchStats.get() != null || unappliedUndo) Left("write_in_progress")
      else {
        try {
          Right(withSession {
            budget.checkTime()
            beforeMetadataSnapshotHookForTesting()
            val encoder   = Base64.getEncoder
            val sizeProbe = ByteBuffer.allocate(0)
            val families = OpenIvmMetadataSnapshot.ColumnFamilies.flatMap { name =>
              columnFamilyHandles.get(name).map { handle =>
                budget.checkTime()
                val iterator = dbHandle.newIterator(handle)
                try {
                  val rows = Vector.newBuilder[Entry]
                  iterator.seekToFirst()
                  while (iterator.isValid) {
                    // The ByteBuffer overload reports the full length even when
                    // its buffer is empty, so oversized values are never copied.
                    val bytes = iterator.key(sizeProbe).toLong + iterator.value(sizeProbe).toLong
                    budget.addEntry(bytes)
                    rows += Entry(
                      encoder.encodeToString(iterator.key()),
                      encoder.encodeToString(iterator.value())
                    )
                    iterator.next()
                  }
                  iterator.status()
                  name -> rows.result()
                } finally iterator.close()
              }
            }.toMap
            budget.checkTime()
            Captured(versionValue, families, budget.entryCount, budget.byteCount)
          })
        } catch {
          case Unavailable(reason) => Left(reason)
        }
      }
    } finally writeMutex.unlock()
  }

  def get(columnFamily: String, key: Array[Byte]): Option[Array[Byte]] = readKey(columnFamily, key, fillCache = true)

  private[common] def getUncached(columnFamily: String, key: Array[Byte]): Option[Array[Byte]] =
    readKey(columnFamily, key, fillCache = false)

  private def readKey(columnFamily: String, key: Array[Byte], fillCache: Boolean): Option[Array[Byte]] =
    withNativeHandle("get") {
      val value = Option(OpenIvmRocksDBMemory.get(dbHandle, columnFamily, cf(columnFamily), key, fillCache))
      value.foreach(bytes =>
        OpenIvmMetrics.recordColumnFamilyRead(columnFamily, key.length.toLong + bytes.length.toLong)
      )
      value
    }

  /** Whether any key lies in `[from, until)`, read without its value. A family the store lacks holds none. */
  private[common] def anyKeyInRange(columnFamily: String, from: Array[Byte], until: Array[Byte]): Boolean =
    withNativeHandle("key_probe") {
      columnFamilyHandles.get(columnFamily).exists { family =>
        val iterator = dbHandle.newIterator(family)
        try {
          iterator.seek(from)
          val found = iterator.isValid && java.util.Arrays.compareUnsigned(iterator.key(), until) < 0
          iterator.status()
          found
        } finally iterator.close()
      }
    }

  /** Fetch several keys from one column family under one native-handle scope.
    * The result preserves input order and represents missing keys as `None`.
    */
  def multiGet(columnFamily: String, keys: Seq[Array[Byte]]): Seq[Option[Array[Byte]]] = {
    if (keys.isEmpty) return Seq.empty
    withNativeHandle("multi_get") {
      val handles = java.util.Collections.nCopies(keys.size, cf(columnFamily))
      OpenIvmRocksDBMemory
        .multiGet(dbHandle, columnFamily, handles, keys.map(_.clone()).asJava)
        .asScala
        .map { value =>
          Option(value).foreach(bytes => OpenIvmMetrics.recordColumnFamilyRead(columnFamily, bytes.length.toLong))
          Option(value)
        }
        .toVector
    }
  }

  /** Returns a snapshot iterator of `(key,value)` pairs for the prefix.
    *
    * In single-process mode this is a lazy iterator over the live RocksDB
    * `newIterator(...)`. In multi-process mode we cannot return a live
    * iterator (the RocksDB handle is closed after this method returns), so
    * we materialise the full result into a Vector inside the lock. The
    * caller observes the same `Iterator[(Array[Byte], Array[Byte])]` shape.
    */
  def prefixScan(columnFamily: String, prefix: Array[Byte]): Iterator[(Array[Byte], Array[Byte])] =
    if (conf.multiProcess) {
      withNativeHandle("prefix_scan") {
        val it = new PrefixScanIterator(dbHandle, cf(columnFamily), columnFamily, prefix.clone())
        try {
          val buffer = scala.collection.mutable.ArrayBuffer.empty[(Array[Byte], Array[Byte])]
          while (it.hasNext) buffer += it.next()
          buffer.iterator
        } finally {
          it.close()
        }
      }
    } else {
      withNativeHandle("prefix_scan") {
        new PrefixScanIterator(dbHandle, cf(columnFamily), columnFamily, prefix.clone())
      }
    }

  /** Visit a prefix under one native handle, closing the iterator even if the visitor fails. */
  private[common] def foreachPrefix(columnFamily: String, prefix: Array[Byte])(
      visit: (Array[Byte], Array[Byte]) => Unit
  ): Unit = withNativeHandle("prefix_scan") {
    val iterator = dbHandle.newIterator(cf(columnFamily))
    try {
      iterator.seek(prefix)
      while (iterator.isValid && startsWith(iterator.key(), prefix)) {
        val key   = iterator.key()
        val value = iterator.value()
        OpenIvmMetrics.recordColumnFamilyRead(columnFamily, key.length.toLong + value.length.toLong)
        visit(key, value)
        iterator.next()
      }
      iterator.status()
    } finally iterator.close()
  }

  /** Materialize a bounded prefix scan. Exceeding either limit fails the entire
    * read rather than returning incomplete grouped state.
    */
  def boundedPrefixScan(
      columnFamily: String,
      prefix: Array[Byte],
      maxEntries: Int,
      maxBytes: Long
  ): Vector[(Array[Byte], Array[Byte])] = {
    require(maxEntries >= 0 && maxBytes >= 0L, "Prefix read limits must be nonnegative")
    withNativeHandle("bounded_prefix_scan") {
      val iterator = dbHandle.newIterator(cf(columnFamily))
      try {
        val rows      = Vector.newBuilder[(Array[Byte], Array[Byte])]
        var count     = 0
        var bytes     = 0L
        val sizeProbe = ByteBuffer.allocate(0)
        iterator.seek(prefix)
        while (iterator.isValid && startsWith(iterator.key(), prefix)) {
          if (count >= maxEntries)
            throw new PrefixReadLimitExceeded
          // Probe lengths before copying a potentially large value into the JVM.
          val entryBytes = iterator.key(sizeProbe).toLong + iterator.value(sizeProbe).toLong
          if (entryBytes > maxBytes - bytes)
            throw new PrefixReadLimitExceeded
          val key   = iterator.key()
          val value = iterator.value()
          OpenIvmMetrics.recordColumnFamilyRead(columnFamily, entryBytes)
          rows += key -> value
          count += 1
          bytes += entryBytes
          iterator.next()
        }
        iterator.status()
        rows.result()
      } finally iterator.close()
    }
  }

  def currentVersion: Long = withNativeHandle("current_version") {
    versionValue
  }

  private[rocksdb] def memtableBytes: Long =
    withNativeHandle("memtable_bytes")(dbHandle.getAggregatedLongProperty("rocksdb.size-all-mem-tables"))

  def load(): Long = withNativeHandle("load") {
    versionValue
  }

  def cleanup(minVersionsToRetain: Int): Unit = OpenIvmStateBarrier.withDbMutation(normalizedDbPath) {
    withWriteLock {
      if (closed) return
      require(minVersionsToRetain >= 0, s"minVersionsToRetain must be >= 0, found $minVersionsToRetain")
      // Retiring the manifest of a superseded version, like compaction, changes no row and not the version a reader
      // or a restore uses, so it changes no durable generation: a publication from before it restores the same store,
      // with that version still retained, and the next publication captures the store without it.
      def body(): Unit = {
        val threshold = readCurrentVersion() - minVersionsToRetain
        manifestVersions.filter(_ < threshold).foreach { version =>
          Files.deleteIfExists(manifestsDir.resolve(s"$ManifestPrefix$version"))
        }
      }
      if (conf.multiProcess) withExternalLock(measureWait = false)(_ => ())(body()) else body()
    }
  }

  def compactRange(): Unit = withNativeHandle("compact_range") {
    compactAllFamilies()
  }

  private def compactAllFamilies(): Unit = {
    val options = new CompactRangeOptions()
      .setBottommostLevelCompaction(CompactRangeOptions.BottommostLevelCompaction.kForceOptimized)
    try columnFamilyHandles.values.foreach(handle => dbHandle.compactRange(handle, null, null, options))
    finally options.close()
    compactCalls.incrementAndGet()
    ()
  }

  /** Compacts every column family once the live table files number more than `minFiles` and average under
    * `smallBytes`. That is what a store opened and closed for each small write leaves: RocksDB's own compaction only
    * moves such files, unmerged, to the bottommost level, which a default manual compaction then skips. A store of
    * large files is left to RocksDB. Returns whether it compacted.
    */
  private[rocksdb] def compactSmallTables(minFiles: Int, smallBytes: Long): Boolean =
    withNativeHandle("compact_small_tables") {
      val files = dbHandle.getLiveFilesMetaData.asScala
      val small = files.size > minFiles && files.iterator.map(_.size).sum < smallBytes * files.size
      if (small) compactAllFamilies()
      small
    }

  /** Drops the SST files that hold only keys of `[from, until)` ranges a delete already covers, and compacts what is
    * left of those ranges, so their bytes leave the store before its next capture: deletes alone never start the
    * compaction that would drop them, and keys elsewhere are not rewritten.
    */
  private[common] def reclaimRanges(columnFamily: String, ranges: Seq[(Array[Byte], Array[Byte])]): Unit =
    if (ranges.nonEmpty) withNativeHandle("reclaim_ranges") {
      val family = cf(columnFamily)
      dbHandle.deleteFilesInRanges(family, ranges.flatMap { case (from, until) => Seq(from, until) }.asJava, false)
      ranges.foreach { case (from, until) => dbHandle.compactRange(family, from, until) }
      compactCalls.incrementAndGet()
      ()
    }

  def close(): Unit = withWriteLock {
    if (closed) return
    closed = true
    OpenIvmCheckpointReuse.evict(this)

    if (dbHandle != null) {
      closeInternal()
    }
  }

  def sstFileCount: Int = {
    if (closed) 0
    else if (conf.multiProcess) {
      withNativeHandle("sst_file_count")(sstFileCountInternal(dbHandle))
    } else {
      sstFileCountInternal(ensureLoaded())
    }
  }
}
