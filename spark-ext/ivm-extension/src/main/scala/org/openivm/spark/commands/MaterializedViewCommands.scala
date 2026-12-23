package org.openivm.spark.commands

import com.fasterxml.jackson.databind.ObjectMapper
import io.delta.tables.DeltaTable
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.apache.spark.SparkContext
import org.apache.spark.sql.{AnalysisException, DataFrame, Row, SparkSession}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.catalog.{CatalogTable, CatalogTableType}
import org.apache.spark.sql.catalyst.analysis.{
  NoSuchDatabaseException,
  NoSuchTableException,
  ResolvedPersistentView,
  ResolvedTable,
  UnresolvedAttribute,
  UnresolvedRelation,
  UnresolvedTableOrView
}
import org.apache.spark.sql.catalyst.expressions.{
  Attribute,
  Alias,
  And,
  AttributeReference,
  EqualNullSafe,
  ExprId,
  Expression,
  NamedExpression,
  RowOrdering,
  SubqueryExpression
}
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, Average, Sum}
import org.apache.spark.sql.catalyst.expressions.WindowExpression
import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.apache.spark.sql.catalyst.plans.logical.{
  Aggregate,
  Distinct,
  Filter,
  Generate,
  GlobalLimit,
  Join,
  LocalLimit,
  LogicalPlan,
  MergeIntoTable,
  Offset,
  Project,
  Sort,
  SubqueryAlias,
  Tail,
  View,
  WithCTE
}
import org.apache.spark.sql.execution.command.LeafRunnableCommand
import org.apache.spark.sql.execution.datasources.LogicalRelation
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.functions.{col, count, lit, sum, when}
import org.apache.spark.sql.delta.{DeltaLog, Snapshot}
import org.apache.spark.sql.delta.actions.CommitInfo
import org.apache.spark.sql.delta.catalog.{DeltaCatalog, DeltaTableV2}
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.apache.spark.sql.types.{
  ArrayType,
  BooleanType,
  ByteType,
  DataType,
  DateType,
  DecimalType,
  DoubleType,
  FloatType,
  IntegerType,
  LongType,
  MapType,
  NullType,
  ShortType,
  StringType,
  StructField,
  StructType,
  TimestampNTZType,
  TimestampType
}
import org.openivm.spark.analyzer.{
  DeltaWriteTransactions,
  IvmDmlInterceptorRule,
  PolicyBaselineLocks,
  SourceChangeLedger
}
import org.openivm.spark.common._
import org.openivm.spark.common.rocksdb.{OpenIvmStateBarrier, OpenIvmStateSync}
import org.openivm.spark.compiler.{
  CompiledRefresh,
  CompileRequest,
  OpenIvmCompiler,
  SparkExpressionPrepass,
  SparkTimeTravelSql
}
import org.openivm.spark.insights.OpenIvmInsightsBroker
import org.openivm.spark.optimizer.{
  DistinctCountPredicates,
  FixedDurationAdd,
  GroupedIntegerCount,
  GroupRecomputeAntiJoin,
  PrefixRangeMin,
  RankLimitBeforeLookups,
  SharedMaxByAggregateRule
}
import org.openivm.spark.streaming.{
  StreamingDependencyWitness,
  StreamingInsightEvents,
  StreamingLifecycleSettings,
  StreamingQueryStopException,
  StreamingTableManager,
  StreamingTableMetadata,
  StreamingTargetContinuity
}
import org.openivm.spark.telemetry.{
  KvLogValue,
  OpenIvmExecutionSpan,
  OpenIvmTelemetryContract,
  OpenIvmTelemetryExportException
}
import org.openivm.spark.telemetry.metrics.OpenIvmMetrics

import java.net.URI
import java.sql.Timestamp
import java.util.{Collections, LinkedHashMap, UUID}
import java.util.concurrent.{CompletableFuture, ConcurrentHashMap, TimeUnit}
import java.util.concurrent.locks.{Condition, ReentrantLock}
import scala.util.Try
import scala.util.control.NonFatal

// ---------------------------------------------------------------------------
// Compiler runtimes are shared by SparkContext/loader configuration; request
// caches remain scoped to each SparkSession.
// ---------------------------------------------------------------------------
private[commands] object OpenIvmCompilers {

  final class SessionCompiler(val compiler: OpenIvmCompiler) {
    private val refreshPrograms = new LinkedHashMap[CompileRequest, CompiledRefresh](16, 0.75f, true)

    def cachedRefresh(request: CompileRequest): Option[CompiledRefresh] =
      refreshPrograms.synchronized(Option(refreshPrograms.get(request)))

    def rememberRefresh(request: CompileRequest, compiled: CompiledRefresh): Unit =
      if (
        compiled.refreshType != RefreshTypeCode.FullRefresh && compiled.sql.nonEmpty &&
        compiled.sql.length.toLong + compiled.initialLoadSql.length <= 256 * 1024
      ) {
        refreshPrograms.synchronized {
          refreshPrograms.put(request, compiled)
          if (refreshPrograms.size() > 64) {
            val oldest = refreshPrograms.keySet().iterator()
            oldest.next()
            oldest.remove()
          }
        }
      }
  }

  private val sessions: java.util.Map[SparkSession, (Option[String], SessionCompiler)] =
    Collections.synchronizedMap(new java.util.WeakHashMap[SparkSession, (Option[String], SessionCompiler)]())
  private val runtimes: java.util.Map[SparkContext, Map[Option[String], OpenIvmCompiler]] =
    Collections.synchronizedMap(new java.util.WeakHashMap[SparkContext, Map[Option[String], OpenIvmCompiler]]())

  def forSession(spark: SparkSession): OpenIvmCompiler = session(spark).compiler

  def session(spark: SparkSession): SessionCompiler = {
    val cliLibraryPath = spark.conf
      .getOption("spark.openivm.compiler.cliLibraryPath")
      .map(_.trim)
      .filter(_.nonEmpty)
      .orElse(sys.env.get("OPENIVM_CLI_LD_LIBRARY_PATH").map(_.trim).filter(_.nonEmpty))
    def cached: Option[SessionCompiler] =
      Option(sessions.get(spark)).collect { case (key, session) if key == cliLibraryPath => session }
    cached match {
      case Some(existing) => return existing
      case None           =>
    }
    val waitStarted = System.nanoTime()
    sessions.synchronized {
      OpenIvmMetrics.updateTimer("compiler.cache.lock.wait", System.nanoTime() - waitStarted)
      cached match {
        case Some(existing) => existing
        case None =>
          val session = new SessionCompiler(sharedRuntime(spark, cliLibraryPath))
          sessions.put(spark, (cliLibraryPath, session))
          session
      }
    }
  }

  private def sharedRuntime(spark: SparkSession, cliLibraryPath: Option[String]): OpenIvmCompiler = {
    val context  = spark.sparkContext
    val existing = Option(runtimes.get(context)).flatMap(_.get(cliLibraryPath))
    if (existing.isDefined) return existing.get
    runtimes.synchronized {
      val contextRuntimes = Option(runtimes.get(context)).getOrElse(Map.empty)
      contextRuntimes.get(cliLibraryPath) match {
        case Some(compiler) => compiler
        case None =>
          val compiler = buildForSession(spark, cliLibraryPath)
          try compiler.verifyRuntime()
          catch {
            case NonFatal(e) =>
              compiler.close()
              throw e
          }
          runtimes.put(context, contextRuntimes + (cliLibraryPath -> compiler))
          Runtime.getRuntime.addShutdownHook(new Thread(() => compiler.close()))
          compiler
      }
    }
  }

  /** Build the compiler, resolving the DuckDB CLI + OpenIVM extension binaries:
    *
    *  1. on-disk `OPENIVM_CLI_PATH` / `OPENIVM_EXTENSION_PATH` (default
    *     `/opt/openivm/…`) — the local spark-openivm container symlinks both
    *     here, so this path is unchanged.
    *  2. otherwise the binaries baked into the assembly JAR under
    *     `/openivm-native/` are extracted to a per-app local temp dir (chmod +x).
    *     Managed Fabric Spark has neither binary on local disk but loads the JAR
    *     on the driver classpath (`spark.jars`), so the compile bridge stays
    *     self-contained with no OneLake round-trip.
    */
  private def buildForSession(spark: SparkSession, cliLibraryPath: Option[String]): OpenIvmCompiler = {
    val extEnv = sys.env.getOrElse(
      "OPENIVM_EXTENSION_PATH",
      "/opt/openivm/openivm.duckdb_extension"
    )
    val cliEnv = sys.env.getOrElse(
      "OPENIVM_CLI_PATH",
      Option(new java.io.File(extEnv).getParentFile)
        .map(dir => new java.io.File(dir, "duckdb").getAbsolutePath)
        .getOrElse("/opt/openivm/duckdb")
    )
    // Managed Spark images can ship a libstdc++ older than the one the DuckDB
    // CLI was linked against; the loader then kills the CLI before it reads the
    // compile script and every view falls back to FULL_REFRESH. This conf
    // prepends directories carrying a sufficient C++ runtime to the CLI
    // subprocess only.
    if (new java.io.File(extEnv).exists() && new java.io.File(cliEnv).exists())
      OpenIvmCompiler.build(
        extensionPath = extEnv,
        cliPath = cliEnv,
        nativeLibraryPath = cliLibraryPath.orElse(Option(new java.io.File(cliEnv).getParent))
      )
    else {
      val (extPath, cliPath, bundledLibraryPath) = extractBundledAssets(spark)
      OpenIvmCompiler.build(
        extensionPath = extPath,
        cliPath = cliPath,
        nativeLibraryPath =
          cliLibraryPath.orElse(bundledLibraryPath).orElse(Option(new java.io.File(cliPath).getParent))
      )
    }
  }

  /** Extract the DuckDB CLI + OpenIVM extension baked into the assembly JAR
    * (`/openivm-native/…`) to a per-app local temp dir; chmod +x the CLI. */
  private def extractBundledAssets(spark: SparkSession): (String, String, Option[String]) =
    extractBundledAssets(
      new java.io.File(s"/tmp/openivm-assets-${spark.sparkContext.applicationId}"),
      getClass.getResourceAsStream
    )

  private[commands] def extractBundledAssets(
      localDir: java.io.File,
      resource: String => java.io.InputStream
  ): (String, String, Option[String]) = {
    localDir.mkdirs()
    val ext = new java.io.File(localDir, "openivm.duckdb_extension")
    val cli = new java.io.File(localDir, "duckdb")

    def extract(resourceName: String, dst: java.io.File): Unit =
      if (!dst.exists() || dst.length() == 0L) {
        val in = Option(resource(resourceName)).getOrElse(
          throw new IllegalStateException(
            s"bundled compile asset $resourceName not found on the classpath — the " +
              "openivm-spark assembly JAR must embed it under /openivm-native/ " +
              "(set OPENIVM_NATIVE_DIR at build time), or provide it on disk via " +
              "OPENIVM_CLI_PATH / OPENIVM_EXTENSION_PATH"
          )
        )
        try
          java.nio.file.Files.copy(
            in,
            dst.toPath,
            java.nio.file.StandardCopyOption.REPLACE_EXISTING
          )
        finally in.close()
      }

    extract("/openivm-native/openivm.duckdb_extension", ext)
    extract("/openivm-native/duckdb", cli)
    Seq("libstdc++.so.6", "libgcc_s.so.1").foreach { name =>
      val resource = s"/openivm-native/$name"
      if (getClass.getResource(resource) != null)
        extract(resource, new java.io.File(localDir, name))
    }
    cli.setExecutable(true, /* ownerOnly = */ false)
    // Keep the CLI and extension on the same C++ runtime. Do not alter the JVM's loader.
    val libraryProbe = resource("/openivm-native/libstdc++.so.6")
    val libraryPath = Option(libraryProbe).map { in =>
      in.close()
      Seq("libstdc++.so.6", "libgcc_s.so.1").foreach { name =>
        extract(s"/openivm-native/$name", new java.io.File(localDir, name))
      }
      localDir.getAbsolutePath
    }
    (ext.getAbsolutePath, cli.getAbsolutePath, libraryPath)
  }
}

// ---------------------------------------------------------------------------
// Managed-object command mutex — JVM-wide. openivm itself uses a per-view mutex
// (see openivm/test/sql/concurrency.test prologue), and we replicate that
// invariant here because the Spark-side incremental refresh path is NOT
// safe under naive Delta OCC + retry: re-executing the same refresh body
// without re-reading the staging-delta snapshot lets two threads that both
// observed the same unconsumed delta each apply it once, double-counting
// count-monoid aggregates. Keys normalize graph-prefixed materialized identities
// to fully-qualified names so MV create/refresh/drop and mixed streaming cascades
// serialize on the same logical object while unrelated objects proceed independently.
// ---------------------------------------------------------------------------
private[spark] object RefreshMutex {
  // Take this guard before the state barrier: a CREATE may wait for asynchronous shard preparation.
  private val InterceptSourcePrefix = "intercept-source:"
  def interceptSourceKey(source: String): String =
    InterceptSourcePrefix + source.trim.toLowerCase(java.util.Locale.ROOT)

  private sealed trait LockMode
  private case object Read  extends LockMode
  private case object Write extends LockMode
  private final case class LockRequest(key: String, mode: LockMode)
  private final case class AcquiredLock(
      key: String,
      requestedEpochMs: Long,
      acquiredEpochMs: Long,
      releasedEpochMs: Long,
      waitNanos: Long,
      acquiredNanos: Long,
      releasedNanos: Long
  )

  private final class LockSetTelemetry(val mvKey: String, val keys: Set[String]) {
    private var acquired = Vector.empty[AcquiredLock]

    def add(entry: AcquiredLock): Unit = acquired :+= entry

    def record(): Unit =
      if (acquired.nonEmpty) {
        val commonAcquired = acquired.map(_.acquiredNanos).max
        val commonReleased = acquired.map(_.releasedNanos).min
        OpenIvmExecutionSpan.recordActiveLockAcquisition(
          mvKey,
          "mv_data",
          "write",
          acquired.map(_.requestedEpochMs).min,
          acquired.map(_.acquiredEpochMs).max,
          acquired.map(_.releasedEpochMs).min,
          TimeUnit.NANOSECONDS.toMillis(acquired.map(_.waitNanos).sum),
          TimeUnit.NANOSECONDS.toMillis(math.max(0L, commonReleased - commonAcquired)),
          Thread.currentThread().getName,
          acquired.map(_.key).sorted
        )
      }
  }

  private val locks: java.util.Map[String, LifecycleReadWriteLock] =
    Collections.synchronizedMap(new java.util.HashMap[String, LifecycleReadWriteLock]())

  def withLock[A](mvKey: String)(body: => A): A =
    withGuard(mvKey, Write, None)(body)

  def withLock[A](mvKey: String, deadline: LifecycleDeadline)(body: => A): A =
    withGuard(mvKey, Write, Some(deadline))(body)

  def withReadLock[A](mvKey: String)(body: => A): A =
    withGuard(mvKey, Read, None)(body)

  def withReadLock[A](mvKey: String, deadline: LifecycleDeadline)(body: => A): A =
    withGuard(mvKey, Read, Some(deadline))(body)

  private[commands] def hasQueuedThread(mvKey: String, thread: Thread): Boolean = {
    val key = StreamingDependencyCatalog.lifecycleLockKey(mvKey)
    Option(locks.get(key)).exists(_.hasQueuedThread(thread))
  }

  def withLocks[A](mvKeys: Seq[String])(body: => A): A =
    withLockRequests(mvKeys.map(_ -> Write))(body)

  def withLocks[A](mvKeys: Seq[String], deadline: LifecycleDeadline)(body: => A): A =
    withLockRequests(mvKeys.map(_ -> Write), Some(deadline))(body)

  def withLocks[A](readKeys: Seq[String], writeKeys: Seq[String])(body: => A): A =
    withLockRequests(readKeys.map(_ -> Read) ++ writeKeys.map(_ -> Write))(body)

  def withLocks[A](
      readKeys: Seq[String],
      writeKeys: Seq[String],
      targetKeys: Seq[String],
      telemetryKey: String
  )(body: => A): A = {
    val telemetry =
      new LockSetTelemetry(telemetryKey, targetKeys.map(StreamingDependencyCatalog.lifecycleLockKey).toSet)
    withLockRequests(readKeys.map(_ -> Read) ++ writeKeys.map(_ -> Write), telemetry = Some(telemetry))(body)
  }

  def withLocks[A](
      readKeys: Seq[String],
      writeKeys: Seq[String],
      deadline: LifecycleDeadline
  )(body: => A): A =
    withLockRequests(readKeys.map(_ -> Read) ++ writeKeys.map(_ -> Write), Some(deadline))(body)

  private def withLockRequests[A](
      requested: Seq[(String, LockMode)],
      deadline: Option[LifecycleDeadline] = None,
      telemetry: Option[LockSetTelemetry] = None
  )(body: => A): A = {
    val merged = requested.foldLeft(Map.empty[String, LockMode]) { case (byKey, (rawKey, mode)) =>
      val key        = StreamingDependencyCatalog.lifecycleLockKey(rawKey)
      val mergedMode = if (mode == Write || byKey.get(key).contains(Write)) Write else Read
      byKey.updated(key, mergedMode)
    }
    val ordered = merged.toSeq.sortBy(_._1).map { case (key, mode) => LockRequest(key, mode) }
    def acquire(remaining: List[LockRequest]): A = remaining match {
      case LockRequest(key, mode) :: tail => withGuard(key, mode, deadline, telemetry)(acquire(tail))
      case Nil                            => body
    }
    try acquire(ordered.toList)
    finally telemetry.foreach(_.record())
  }

  private def withGuard[A](
      mvKey: String,
      mode: LockMode,
      deadline: Option[LifecycleDeadline],
      telemetry: Option[LockSetTelemetry] = None
  )(
      body: => A
  ): A = {
    val key      = StreamingDependencyCatalog.lifecycleLockKey(mvKey)
    val existing = locks.get(key)
    val lock =
      if (existing != null) existing
      else
        locks.synchronized {
          val again = locks.get(key)
          if (again != null) again
          else {
            val created = new LifecycleReadWriteLock(true)
            locks.put(key, created)
            created
          }
        }
    if (mode == Write && lock.getReadHoldCount > 0 && !lock.isWriteLockedByCurrentThread)
      throw new IllegalStateException(s"Cannot upgrade a held lifecycle read lock to write for $key")

    val lockToAcquire = mode match {
      case Read  => lock.readLock()
      case Write => lock.writeLock()
    }
    def acquire(operation: => A): A =
      deadline match {
        case Some(budget) =>
          mode match {
            case Read  => budget.withReadLock(lock, key)(operation)
            case Write => budget.withWriteLock(lock, key)(operation)
          }
        case None =>
          lockToAcquire.lock()
          try operation
          finally lockToAcquire.unlock()
      }

    // Source admission is not a same-MV wait or a managed target acquisition.
    if (key.startsWith(InterceptSourcePrefix)) return acquire(body)
    OpenIvmMetrics.RefreshQueued.incrementAndGet()
    val waitStarted      = System.nanoTime()
    val requestedEpochMs = System.currentTimeMillis()
    var acquiredAtNanos  = 0L
    var acquiredEpochMs  = 0L
    var admitted         = false
    def entered: A = {
      admitted = true
      acquiredAtNanos = System.nanoTime()
      acquiredEpochMs = System.currentTimeMillis()
      OpenIvmMetrics.RefreshQueued.decrementAndGet()
      OpenIvmMetrics.updateTimer("refresh.lock.wait", acquiredAtNanos - waitStarted)
      body
    }
    try acquire(entered)
    finally {
      if (admitted) {
        val releasedAtNanos = System.nanoTime()
        val releasedEpochMs = System.currentTimeMillis()
        telemetry.filter(group => mode == Write && group.keys.contains(key)) match {
          case Some(group) =>
            group.add(
              AcquiredLock(
                key,
                requestedEpochMs,
                acquiredEpochMs,
                releasedEpochMs,
                acquiredAtNanos - waitStarted,
                acquiredAtNanos,
                releasedAtNanos
              )
            )
          case None =>
            OpenIvmExecutionSpan.recordActiveLockAcquisition(
              key,
              "mv_data",
              mode match {
                case Read  => "read"
                case Write => "write"
              },
              requestedEpochMs,
              acquiredEpochMs,
              releasedEpochMs,
              TimeUnit.NANOSECONDS.toMillis(acquiredAtNanos - waitStarted),
              TimeUnit.NANOSECONDS.toMillis(releasedAtNanos - acquiredAtNanos),
              Thread.currentThread().getName
            )
        }
      } else {
        OpenIvmMetrics.RefreshQueued.decrementAndGet()
        OpenIvmMetrics.updateTimer("refresh.lock.wait", System.nanoTime() - waitStarted)
      }
    }
  }
}

private[spark] object CreatePublicationMutex {

  private final class PublicationLock extends ReentrantLock(true) {
    def isConditionWaiter(condition: Condition, thread: Thread): Boolean =
      getWaitingThreads(condition).contains(thread)
  }

  private final class Guard {
    val lock                = new PublicationLock
    val publicationComplete = lock.newCondition()
    var publicationPending  = false
    var failedPublication   = Option.empty[Option[OpenIvmStateSync.PublicationBinding]]
  }

  private[commands] final class PublicationAttempt(
      val previousFailure: Option[Option[OpenIvmStateSync.PublicationBinding]]
  ) {
    var binding                      = Option.empty[OpenIvmStateSync.PublicationBinding]
    var metadataPublicationAttempted = false
  }

  private val locks: java.util.Map[String, Guard] =
    Collections.synchronizedMap(new java.util.HashMap[String, Guard]())

  private[commands] def hasConditionWaiter(mvKey: String, thread: Thread): Boolean = {
    val key = StreamingDependencyCatalog.lifecycleLockKey(mvKey)
    Option(locks.get(key)).exists { guard =>
      guard.lock.lock()
      try guard.lock.isConditionWaiter(guard.publicationComplete, thread)
      finally guard.lock.unlock()
    }
  }

  def withLock[A](mvKey: String)(body: PublicationAttempt => A)(afterRelease: PublicationAttempt => Unit): A = {
    val key      = StreamingDependencyCatalog.lifecycleLockKey(mvKey)
    val existing = locks.get(key)
    val guard =
      if (existing != null) existing
      else
        locks.synchronized {
          val again = locks.get(key)
          if (again != null) again
          else {
            val created = new Guard
            locks.put(key, created)
            created
          }
        }
    val waitStarted      = System.nanoTime()
    val requestedEpochMs = System.currentTimeMillis()
    guard.lock.lock()
    while (guard.publicationPending) guard.publicationComplete.awaitUninterruptibly()
    val attempt         = new PublicationAttempt(guard.failedPublication)
    val acquiredAtNanos = System.nanoTime()
    val acquiredEpochMs = System.currentTimeMillis()
    var bodySucceeded   = false
    try {
      val result = body(attempt)
      bodySucceeded = true
      result
    } finally {
      guard.publicationPending = true
      guard.lock.unlock()
      val releasedAtNanos = System.nanoTime()
      val releasedEpochMs = System.currentTimeMillis()
      val waitMs          = TimeUnit.NANOSECONDS.toMillis(acquiredAtNanos - waitStarted)
      val thread          = Thread.currentThread().getName
      OpenIvmMetrics.updateTimer("refresh.lock.wait", acquiredAtNanos - waitStarted)
      var publicationSucceeded = false
      try {
        try
          OpenIvmExecutionSpan.recordActiveLockAcquisition(
            key,
            "create_publication",
            "write",
            requestedEpochMs,
            acquiredEpochMs,
            releasedEpochMs,
            waitMs,
            TimeUnit.NANOSECONDS.toMillis(releasedAtNanos - acquiredAtNanos),
            thread
          )
        finally afterRelease(attempt)
        publicationSucceeded = bodySucceeded
      } finally {
        guard.lock.lock()
        try {
          guard.failedPublication =
            if (publicationSucceeded) None
            else if (bodySucceeded || attempt.metadataPublicationAttempted)
              Some(attempt.binding.orElse(attempt.previousFailure.flatten))
            else attempt.previousFailure
          guard.publicationPending = false
          guard.publicationComplete.signal()
        } finally guard.lock.unlock()
      }
    }
  }
}

private[spark] object RefreshFailureInjection {

  private val FailWindowCascadeInsertKey = "spark.openivm.test.failWindowCascadeInsert"
  private val FailSourceVersionAdvanceBeforeCommitKey =
    "spark.openivm.test.failSourceVersionAdvanceBeforeCommit"

  def failNextWindowCascadeInsert(spark: SparkSession): Unit =
    spark.sparkContext.setLocalProperty(FailWindowCascadeInsertKey, "true")

  private[commands] def maybeFailWindowCascadeInsert(spark: SparkSession): Unit =
    if (spark.sparkContext.getLocalProperty(FailWindowCascadeInsertKey) == "true") {
      spark.sparkContext.setLocalProperty(FailWindowCascadeInsertKey, null)
      throw new RuntimeException("injected failure after WINDOW_PARTITION target delete")
    }

  private val InvalidRefreshProgramKey = "spark.openivm.test.invalidRefreshProgram"

  /** Runs `body` with a statement that Spark cannot parse added to every incremental program that CREATE, EXPLAIN and
    * a refresh-policy change validate.
    */
  def withInvalidRefreshProgram[A](spark: SparkSession)(body: => A): A = {
    val previous = spark.sparkContext.getLocalProperty(InvalidRefreshProgramKey)
    spark.sparkContext.setLocalProperty(InvalidRefreshProgramKey, "true")
    try body
    finally spark.sparkContext.setLocalProperty(InvalidRefreshProgramKey, previous)
  }

  private[commands] def invalidRefreshStatements(spark: SparkSession): Seq[String] =
    if (spark.sparkContext.getLocalProperty(InvalidRefreshProgramKey) != "true") Nil
    else Seq("SELECT injected.k FROM (openivm_delta_injected AS injected LATERAL VIEW explode(array(1)) w AS n)")

  def failNextSourceVersionAdvanceBeforeCommit(spark: SparkSession): Unit =
    spark.sparkContext.setLocalProperty(FailSourceVersionAdvanceBeforeCommitKey, "true")

  private[commands] def maybeFailSourceVersionAdvanceBeforeCommit(spark: SparkSession): Unit =
    if (spark.sparkContext.getLocalProperty(FailSourceVersionAdvanceBeforeCommitKey) == "true") {
      spark.sparkContext.setLocalProperty(FailSourceVersionAdvanceBeforeCommitKey, null)
      throw new RuntimeException("injected failure before source-version advancement metadata commit")
    }
}

/** Test-only pause points in the CREATE command path.
  *
  * A hook body runs ON the production command thread: whatever it throws
  * aborts the command, and whatever it blocks on holds the command inside the
  * state it has reached.  A test that parks a command here must therefore
  * release it from a `finally` and must never bound the park by a budget
  * shorter than the observation it is running meanwhile — use
  * `org.openivm.spark.testkit.ParkedCommandBarrier`, which enforces both.
  */
private[spark] object CommandConcurrencyInjection {

  @volatile private var beforeCreateBody: () => Unit      = null
  @volatile private var beforeCreateDataWrite: () => Unit = null
  @volatile private var afterCreateDataWrite: () => Unit  = null
  @volatile private var beforeRefreshApply: () => Unit    = null
  @volatile private var beforeRefreshFinalize: () => Unit = null

  def withBeforeCreateBody[A](hook: => Unit)(body: => A): A = synchronized {
    val previous = beforeCreateBody
    beforeCreateBody = () => hook
    try body
    finally beforeCreateBody = previous
  }

  private[commands] def maybePauseBeforeCreate(): Unit = {
    val hook = beforeCreateBody
    if (hook != null) hook()
  }

  def withBeforeCreateDataWrite[A](hook: => Unit)(body: => A): A = synchronized {
    val previous = beforeCreateDataWrite
    beforeCreateDataWrite = () => hook
    try body
    finally beforeCreateDataWrite = previous
  }

  def withAfterCreateDataWrite[A](hook: => Unit)(body: => A): A = synchronized {
    val previous = afterCreateDataWrite
    afterCreateDataWrite = () => hook
    try body
    finally afterCreateDataWrite = previous
  }

  private[commands] def maybePauseBeforeCreateDataWrite(): Unit = {
    val hook = beforeCreateDataWrite
    if (hook != null) hook()
  }

  private[commands] def maybePauseAfterCreateDataWrite(): Unit = {
    val hook = afterCreateDataWrite
    if (hook != null) hook()
  }

  /** Fires after a REFRESH has resolved+verified its pin binding and captured the
    * pre-apply MV version, but BEFORE the first data mutation. Lets a test rebind
    * a pinned source (drop/recreate, alias repoint) to prove the path-bound reads
    * and POST identity check behave. */
  def withBeforeRefreshApply[A](hook: => Unit)(body: => A): A = synchronized {
    val previous = beforeRefreshApply
    beforeRefreshApply = () => hook
    try body
    finally beforeRefreshApply = previous
  }

  private[commands] def maybePauseBeforeRefreshApply(): Unit = {
    val hook = beforeRefreshApply
    if (hook != null) hook()
  }

  /** Fires after the REFRESH apply loop completed but BEFORE the terminal POST
    * identity check and markConsumed/watermark/metadata publish. Lets a test
    * recreate a pinned source at its verified path (new metadata.id) to prove the
    * POST check rolls the MV back and advances no markers. The hook writes as another
    * writer: a commit it makes to the MV's target is not the refresh's own and carries
    * none of its commit tags. */
  def withBeforeRefreshFinalize[A](hook: => Unit)(body: => A): A = synchronized {
    val previous = beforeRefreshFinalize
    beforeRefreshFinalize = () => hook
    try body
    finally beforeRefreshFinalize = previous
  }

  private[commands] def maybePauseBeforeRefreshFinalize(): Unit = {
    val hook = beforeRefreshFinalize
    if (hook != null) asAnotherWriter(hook())
  }

  // Another writer starts none of the refresh's Delta transactions and carries none of its commit tags.
  private def asAnotherWriter(hook: => Unit): Unit =
    DeltaWriteTransactions.asAnotherWriter {
      SparkSession.getActiveSession match {
        case Some(session) =>
          val key = DeltaCommitClassifier.CommitUserMetadataKey
          val tag = session.conf.getOption(key)
          session.conf.unset(key)
          try hook
          finally tag.foreach(session.conf.set(key, _))
        case None => hook
      }
    }

  @volatile private var beforeRefreshPublication: () => Unit = null

  /** Fires after a REFRESH recorded its downstream changes, before it proves and
    * publishes its target. Lets a test stop the driver, or write as another
    * writer, in that window. */
  def withBeforeRefreshPublication[A](hook: => Unit)(body: => A): A = synchronized {
    val previous = beforeRefreshPublication
    beforeRefreshPublication = () => hook
    try body
    finally beforeRefreshPublication = previous
  }

  private[commands] def maybePauseBeforeRefreshPublication(): Unit = {
    val hook = beforeRefreshPublication
    if (hook != null) asAnotherWriter(hook())
  }

  @volatile private[commands] var legacyUpstreamReads: Boolean = false

  /** Lets a REFRESH read upstream views past their published or acknowledged version,
    * as releases without those checks did, so a test can reproduce a consumer that
    * already read an unpublished upstream commit. */
  def withLegacyUpstreamReads[A](body: => A): A = synchronized {
    val previous = legacyUpstreamReads
    legacyUpstreamReads = true
    try body
    finally legacyUpstreamReads = previous
  }

  @volatile private var afterRefreshCollect: () => Unit = null

  /** Fires after a REFRESH collected its pending change batches, before it reads any source rows. */
  def withAfterRefreshCollect[A](hook: => Unit)(body: => A): A = synchronized {
    val previous = afterRefreshCollect
    afterRefreshCollect = () => hook
    try body
    finally afterRefreshCollect = previous
  }

  private[commands] def maybePauseAfterRefreshCollect(): Unit = {
    val hook = afterRefreshCollect
    if (hook != null) hook()
  }

  @volatile private var beforeRefreshCapture: () => Unit = null

  /** Fires after a REFRESH checked its sources' identities, before its recompute captures their snapshots. */
  def withBeforeRefreshCapture[A](hook: => Unit)(body: => A): A = synchronized {
    val previous = beforeRefreshCapture
    beforeRefreshCapture = () => hook
    try body
    finally beforeRefreshCapture = previous
  }

  private[commands] def maybePauseBeforeRefreshCapture(): Unit = {
    val hook = beforeRefreshCapture
    if (hook != null) hook()
  }

  @volatile private var beforeUnacknowledgedRestore: () => Unit = null

  /** Fires after a REFRESH proved its view's unacknowledged commits, before it restores the recorded version. */
  def withBeforeUnacknowledgedRestore[A](hook: => Unit)(body: => A): A = synchronized {
    val previous = beforeUnacknowledgedRestore
    beforeUnacknowledgedRestore = () => hook
    try body
    finally beforeUnacknowledgedRestore = previous
  }

  private[commands] def maybePauseBeforeUnacknowledgedRestore(): Unit = {
    val hook = beforeUnacknowledgedRestore
    if (hook != null) hook()
  }

  @volatile private var duringRecomputeCapture: () => Unit = null

  /** Fires while an intercept recompute holds its sources' mutation locks, after reconciling them and before
    * capturing their snapshots.
    */
  def withDuringRecomputeCapture[A](hook: => Unit)(body: => A): A = synchronized {
    val previous = duringRecomputeCapture
    duringRecomputeCapture = () => hook
    try body
    finally duringRecomputeCapture = previous
  }

  private[commands] def maybePauseDuringRecomputeCapture(): Unit = {
    val hook = duringRecomputeCapture
    if (hook != null) hook()
  }

  @volatile private var beforeReplacePublication: () => Unit = null

  /** Fires with the replacement staged and its reverse edges prepared, while
    * the published generation is still registered. Throwing
    * [[SimulatedReplaceCrash]] skips the in-process rollback so the next command
    * must recover the journaled swap. */
  def withBeforeReplacePublication[A](hook: => Unit)(body: => A): A = synchronized {
    val previous = beforeReplacePublication
    beforeReplacePublication = () => hook
    try body
    finally beforeReplacePublication = previous
  }

  private[commands] def maybeBeforeReplacePublication(): Unit = {
    val hook = beforeReplacePublication
    if (hook != null) hook()
  }

  @volatile private var afterReplaceRegistration: () => Unit = null

  /** Fires after a committed replacement registered its names and sealed their generation, before the swap
    * finishes and retires the replaced data. Throwing [[SimulatedReplaceCrash]] leaves that state for recovery.
    */
  def withAfterReplaceRegistration[A](hook: => Unit)(body: => A): A = synchronized {
    val previous = afterReplaceRegistration
    afterReplaceRegistration = () => hook
    try body
    finally afterReplaceRegistration = previous
  }

  private[commands] def maybeAfterReplaceRegistration(): Unit = {
    val hook = afterReplaceRegistration
    if (hook != null) hook()
  }

  @volatile private var replaceSwap: Boolean => Unit = null

  def withReplaceSwapPoint[A](hook: Boolean => Unit)(body: => A): A = synchronized {
    val previous = replaceSwap
    replaceSwap = hook
    try body
    finally replaceSwap = previous
  }

  private[commands] def replaceSwapPoint(published: Boolean): Unit = {
    val hook = replaceSwap
    if (hook != null) hook(published)
  }

  @volatile private var nameReuseFence: Boolean = true

  /** Runs `body` as a driver without the CREATE name-reuse fence, which could load a new generation over a DROP
    * whose state publication was lost.
    */
  def withoutNameReuseFence[A](body: => A): A = synchronized {
    val previous = nameReuseFence
    nameReuseFence = false
    try body
    finally nameReuseFence = previous
  }

  private[commands] def nameReuseFenced: Boolean = nameReuseFence

  @volatile private var beforeRetiredDataDeletion: String => Unit = null

  /** Fires before the data of a replaced generation at a path is deleted; throwing keeps that data. */
  def withBeforeRetiredDataDeletion[A](hook: String => Unit)(body: => A): A = synchronized {
    val previous = beforeRetiredDataDeletion
    beforeRetiredDataDeletion = hook
    try body
    finally beforeRetiredDataDeletion = previous
  }

  private[commands] def maybeBeforeRetiredDataDeletion(location: String): Unit = {
    val hook = beforeRetiredDataDeletion
    if (hook != null) hook(location)
  }

  @volatile private var forcePinRollbackRestoreFailure: Boolean = false

  /** Forces the post-apply pinned-identity gate's rollback RESTORE to fail, so a
    * test can exercise the durable repair-required journal path. */
  def withForcedPinRollbackRestoreFailure[A](body: => A): A = synchronized {
    val previous = forcePinRollbackRestoreFailure
    forcePinRollbackRestoreFailure = true
    try body
    finally forcePinRollbackRestoreFailure = previous
  }

  private[commands] def maybeFailPinRollbackRestore(): Unit =
    if (forcePinRollbackRestoreFailure)
      throw new RuntimeException("injected pin-rollback RESTORE failure (test)")

  @volatile private var forcePreApplyVersionCaptureFailure: Boolean    = false
  @volatile private var forcePostRestoreVersionReadFailure: Boolean    = false
  @volatile private var forceCatalogRepairMarkerUpsertFailure: Boolean = false

  /** Forces the pinned pre-apply MV version capture to fail (abort-before-mutation). */
  def withForcedPreApplyVersionCaptureFailure[A](body: => A): A = synchronized {
    val previous = forcePreApplyVersionCaptureFailure
    forcePreApplyVersionCaptureFailure = true
    try body
    finally forcePreApplyVersionCaptureFailure = previous
  }

  private[commands] def maybeFailPreApplyVersionCapture(): Unit =
    if (forcePreApplyVersionCaptureFailure)
      throw new RuntimeException("injected pre-apply version capture failure (test)")

  /** Forces the post-RESTORE latest-version read to fail (blocking repair state). */
  def withForcedPostRestoreVersionReadFailure[A](body: => A): A = synchronized {
    val previous = forcePostRestoreVersionReadFailure
    forcePostRestoreVersionReadFailure = true
    try body
    finally forcePostRestoreVersionReadFailure = previous
  }

  private[commands] def maybeFailPostRestoreVersionRead(): Unit =
    if (forcePostRestoreVersionReadFailure)
      throw new RuntimeException("injected post-restore version read failure (test)")

  /** Forces the catalog repair-marker upsert to fail, so the filesystem fallback
    * journal must carry the durable repair state. */
  def withForcedCatalogRepairMarkerUpsertFailure[A](body: => A): A = synchronized {
    val previous = forceCatalogRepairMarkerUpsertFailure
    forceCatalogRepairMarkerUpsertFailure = true
    try body
    finally forceCatalogRepairMarkerUpsertFailure = previous
  }

  private[commands] def maybeFailCatalogRepairMarkerUpsert(): Unit =
    if (forceCatalogRepairMarkerUpsertFailure)
      throw new RuntimeException("injected catalog repair-marker upsert failure (test)")

  @volatile private var forceOperationGuardWriteFailure: Boolean  = false
  @volatile private var forcePostMutationVersionBelowPre: Boolean = false

  /** Forces the write-ahead pinned-operation guard write/verify to fail, so a test
    * can prove the refresh aborts before any mutation. */
  def withForcedOperationGuardWriteFailure[A](body: => A): A = synchronized {
    val previous = forceOperationGuardWriteFailure
    forceOperationGuardWriteFailure = true
    try body
    finally forceOperationGuardWriteFailure = previous
  }

  private[commands] def failOperationGuardWrite: Boolean = forceOperationGuardWriteFailure

  /** Forces the post-apply gate to observe a backing-MV version strictly below the
    * pre-refresh version (unrecoverable inconsistency), leaving the guard set. */
  def withForcedPostMutationVersionBelowPre[A](body: => A): A = synchronized {
    val previous = forcePostMutationVersionBelowPre
    forcePostMutationVersionBelowPre = true
    try body
    finally forcePostMutationVersionBelowPre = previous
  }

  private[commands] def forceVersionBelowPre: Boolean = forcePostMutationVersionBelowPre

  @volatile private var afterGuardDeleteBeforeVerify: () => Unit = null

  /** Runs between a token-owned guard delete and its verification read, so a test
    * can simulate a cross-driver op acquiring a NEW guard in that window. */
  def withAfterGuardDeleteBeforeVerify[A](hook: => Unit)(body: => A): A = synchronized {
    val previous = afterGuardDeleteBeforeVerify
    afterGuardDeleteBeforeVerify = () => hook
    try body
    finally afterGuardDeleteBeforeVerify = previous
  }

  private[commands] def maybeRunAfterGuardDeleteBeforeVerify(): Unit = {
    val hook = afterGuardDeleteBeforeVerify
    if (hook != null) hook()
  }
}

private[commands] object CommandLocalState {

  def withDmlBypass[A](body: => A): A = {
    val previous = IvmDmlInterceptorRule.bypass.get()
    IvmDmlInterceptorRule.bypass.set(true)
    try body
    finally IvmDmlInterceptorRule.bypass.set(previous)
  }
}

/** Whether a source's change feed over a version range nets to any row change. Sibling views
  * that consume the same logical feed can share the probe over immutable Delta commits.
  */
private[commands] object CdfNetChangeMemo {
  final case class Source(path: String, tableId: String, schema: StructType, projection: Option[PublicOutputNames])

  private type Key = (Source, Long, Long, Boolean)

  private val MaxEntries = 4096
  private val verdicts   = new ConcurrentHashMap[Key, java.lang.Boolean]()
  private val inFlight   = new ConcurrentHashMap[Key, CompletableFuture[java.lang.Boolean]]()

  /** Identify the log and the output that [[MvProjectionSource.read]] reads. A public MV
    * can hide backing columns or map them to public names, so its verdict also depends
    * on its projection. Ordinary views do not have a memoized feed.
    */
  def source(rows: DataFrame, schema: StructType): Option[Source] =
    scala.util
      .Try {
        val plan = rows.queryExecution.analyzed
        val view = MvProjectionSource.projection(plan)
        val log = view match {
          case Some(projection) => DeltaTableVersion.deltaLogFromPlan(projection.child)
          case None             => DeltaTableVersion.registeredDeltaLogOption(plan)
        }
        log.map { delta =>
          Source(
            delta.dataPath.toString,
            delta.update().metadata.id,
            schema,
            view.map(v => PublicOutputNames.of(v.desc.properties))
          )
        }
      }
      .toOption
      .flatten

  def getOrCompute(source: Source, startExclusive: Long, endInclusive: Long, byteExact: Boolean = false)(
      compute: => Boolean
  ): Boolean = {
    val key    = (source, startExclusive, endInclusive, byteExact)
    val cached = verdicts.get(key)
    if (cached != null) return cached.booleanValue()

    val result = new CompletableFuture[java.lang.Boolean]()
    val owner  = inFlight.putIfAbsent(key, result)
    if (owner != null) return owner.get().booleanValue()

    try {
      // A prior owner may have completed between the initial lookup and putIfAbsent.
      val verdict = Option(verdicts.get(key)).fold(compute)(_.booleanValue())
      if (verdicts.size >= MaxEntries) verdicts.clear()
      verdicts.put(key, verdict)
      result.complete(verdict)
      verdict
    } catch {
      case error: Throwable =>
        result.completeExceptionally(error)
        throw error
    } finally {
      inFlight.remove(key, result)
    }
  }
}

// ---------------------------------------------------------------------------
// Structured per-refresh timing telemetry — emits `[openivm-perf]` log lines
// that a downstream parser can use to break a refresh down into phases and
// per-statement times.  Distinct from the existing `[openivm-mv]` lines
// (which carry decision/outcome metadata at second-level resolution) so the
// two parsers don't have to disambiguate fields.
//
// Line shapes (all single-line, INFO level):
//
//   [openivm-perf] refresh_id='<uuid>' view='<sqlIdent>' phase='start' \
//       thread='<thread-name>'
//   [openivm-perf] refresh_id='<uuid>' view='<sqlIdent>' phase='<name>' \
//       elapsed_ms=<long> [<extra k=v pairs>]
//   [openivm-perf] refresh_id='<uuid>' view='<sqlIdent>' phase='stmt' \
//       stmt_idx=<int> stmt_kind='<classifier>' elapsed_ms=<long>
//   [openivm-perf] refresh_id='<uuid>' view='<sqlIdent>' phase='end' \
//       total_ms=<long> refresh_type='<RefreshTypeCode name>' \
//       outcome='<outcome>' pending_deltas=<int>
//
// Disable with `OPENIVM_PERF_DISABLED=1` or `-Dopenivm.perf.disabled=1`.
// ---------------------------------------------------------------------------
private[commands] object RefreshPerf extends org.apache.spark.internal.Logging {

  def enabled: Boolean = {
    try {
      val raw = sys.env
        .get("OPENIVM_PERF_DISABLED")
        .orElse(sys.props.get("openivm.perf.disabled"))
        .getOrElse("0")
      !(raw.trim == "1" || raw.trim.equalsIgnoreCase("true"))
    } catch { case _: Throwable => true }
  }

  def timePhase[A](refreshId: String, view: String, phase: String, extraFields: String = "")(
      body: => A
  ): A = {
    val t0 = System.nanoTime()
    try body
    finally {
      val elapsedMs = (System.nanoTime() - t0) / 1000000L
      if (enabled) {
        val extra = if (extraFields.nonEmpty) " " + extraFields else ""
        logInfo(
          s"[openivm-perf] refresh_id='$refreshId' view='$view' phase='$phase' " +
            s"elapsed_ms=$elapsedMs$extra"
        )
      }
    }
  }

  def emit(refreshId: String, view: String, phase: String, extraFields: String = ""): Unit =
    if (enabled) {
      val extra = if (extraFields.nonEmpty) " " + extraFields else ""
      logInfo(s"[openivm-perf] refresh_id='$refreshId' view='$view' phase='$phase'$extra")
    }

  def logStmt(
      refreshId: String,
      view: String,
      stmtIdx: Int,
      stmtKind: String,
      elapsedMs: Long,
      extra: Option[String] = None
  ): Unit =
    if (enabled) {
      val tail = extra.filter(_.nonEmpty).map(" " + _).getOrElse("")
      logInfo(
        s"[openivm-perf] refresh_id='$refreshId' view='$view' phase='stmt' " +
          s"stmt_idx=$stmtIdx stmt_kind='$stmtKind' elapsed_ms=$elapsedMs$tail"
      )
    }

  def timeStmt[A](refreshId: String, view: String, stmtIdx: Int, stmtKind: String)(body: => A): A = {
    val t0 = System.nanoTime()
    try body
    finally {
      val elapsedMs = (System.nanoTime() - t0) / 1000000L
      logStmt(refreshId, view, stmtIdx, stmtKind, elapsedMs)
    }
  }

  /** Classify a Spark SQL statement by its leading tokens.  Used to label
    * `phase='stmt'` lines so the parser can tell view-delta CTAS from MERGE
    * from INSERT OVERWRITE without re-parsing the SQL.  When `viewDeltaPath`
    * is non-empty, a CTAS whose SQL references that path is tagged
    * `view_delta_ctas`.
    */
  def classify(sql: String, viewDeltaPath: String): String = {
    val trimmed = sql.replaceAll("(?s)^\\s*(--[^\\n]*\\n|/\\*.*?\\*/)+", "").trim
    val upper   = trimmed.toUpperCase
    if (upper.startsWith("DATAFRAMEWRITER.FORMAT(\"DELTA\")")) "replace_where_writer"
    else if (SparkRefreshRewriter.isMergeStatement(trimmed)) "merge"
    else if (upper.startsWith("DELETE")) "delete"
    else if (upper.startsWith("INSERT OVERWRITE")) "insert_overwrite"
    else if (upper.startsWith("INSERT INTO") && upper.contains("REPLACE WHERE")) "replace_where_overwrite"
    else if (upper.startsWith("INSERT INTO")) "insert_into"
    else if (upper.startsWith("UPDATE")) "update"
    else if (
      upper.startsWith("CREATE OR REPLACE TEMPORARY VIEW") ||
      upper.startsWith("CREATE TEMPORARY VIEW") ||
      upper.startsWith("CREATE OR REPLACE TEMP VIEW") ||
      upper.startsWith("CREATE TEMP VIEW")
    ) "temp_view"
    else if (
      upper.startsWith("CREATE TABLE") ||
      upper.startsWith("CREATE OR REPLACE TABLE")
    ) {
      if (viewDeltaPath.nonEmpty && sql.contains(viewDeltaPath)) "view_delta_ctas"
      else "ctas"
    } else if (upper.startsWith("DROP")) "drop"
    else if (upper.startsWith("SELECT")) "select"
    else "other"
  }
}

// ---------------------------------------------------------------------------
// Shared helpers
// ---------------------------------------------------------------------------

/** A pinned Delta source was dropped/recreated or repointed between identity
  * verification and the read that consumes it. Distinct and non-retryable: it
  * must be thrown OUTSIDE any CTAS/apply retry (never a `Throwable -> Left`
  * path) so the outer owned-artifact cleanup / Delta RESTORE runs and it is
  * never demoted to FULL_REFRESH.
  */
private[commands] final class SourceIdentityRebindingException(message: String) extends RuntimeException(message)

/** Committed MV data that the MV's recorded state does not describe.
  *
  * @param liveVersion        current Delta version of the MV's data table
  * @param historyUnavailable whether log cleanup removed the history that proves it, rather than a commit after the
  *                           recorded version changing it
  */
private[commands] final case class MvStateLag(liveVersion: Long, historyUnavailable: Boolean = false) {
  def reason: String = if (historyUnavailable) MvStateLag.HistoryUnavailable else "state_lag"
}

private[commands] object MvStateLag {

  val HistoryUnavailable = "target_history_unavailable"

  /** Detect MV rows that differ from the version the MV's state records, as left by a refresh
    * that committed after the newest published state snapshot a restarted driver restored, by a
    * failed refresh that was not rolled back, or by a writer outside OpenIVM. Commits that change
    * no rows (OPTIMIZE, REORG PURGE, VACUUM, property changes) and rollbacks that RESTORE the recorded version
    * are not a lag. A change feed that ALTER TABLE turned off on the MV's table, even if turned on again, is a lag
    * unless a RESTORE back to the recorded version and only proven maintenance follow it. Unreadable history counts
    * as a lag, so the MV recomputes. So does history that log cleanup removed, unless every commit after the recorded
    * version remains and proves its rows (#315).
    *
    * @param spark active session
    * @param meta  the MV's recorded state
    * @param target target snapshot observed before collecting inputs
    */
  def detect(spark: SparkSession, meta: MvMetadata, target: Snapshot): Option[MvStateLag] = {
    MaterializedViewLifecycle.requireRegisteredGeneration(spark, meta.name, meta, target)
    val live = target.version
    if (live == meta.lastVersion) None
    else if (live < meta.lastVersion || meta.lastVersion < 0L) Some(MvStateLag(live))
    else
      try {
        val log = target.deltaLog
        if (DeltaCommitClassifier.rowsUnchangedSince(spark, meta.location, meta.lastVersion)) {
          DeltaCommitClassifier.stateAt(log, meta.lastVersion, target) match {
            case None => Some(MvStateLag(live, historyUnavailable = true))
            case Some(recorded) if changeFeedInterrupted(meta, target, recorded) => Some(MvStateLag(live))
            case Some(_)                                                         => None
          }
        } else
          Some(MvStateLag(live, DeltaCommitClassifier.cleanedHistoryUnchanged(log, meta.lastVersion, live)))
      } catch { case NonFatal(_) => Some(MvStateLag(live)) }
  }

  // A SET or UNSET TBLPROPERTIES after the recorded version changed the change feed of the MV's table, and no RESTORE
  // back to that version made the rest of its history proven maintenance. `recorded` has the recorded version's
  // state, even after log cleanup removed its commit. Other contract changes fail before writing.
  private def changeFeedInterrupted(meta: MvMetadata, target: Snapshot, recorded: Snapshot): Boolean = {
    def enabled(metadata: org.apache.spark.sql.delta.actions.Metadata): Boolean =
      metadata.configuration.get("delta.enableChangeDataFeed").exists(_.trim.equalsIgnoreCase("true"))
    val log  = target.deltaLog
    val feed = enabled(recorded.metadata)
    try
      log
        .getChanges(meta.lastVersion + 1L, failOnDataLoss = true)
        .takeWhile(_._1 <= target.version)
        .exists { case (_, actions) =>
          actions.exists {
            case info: CommitInfo => Set("SET TBLPROPERTIES", "UNSET TBLPROPERTIES")(info.operation)
            case _                => false
          } && actions.exists {
            case metadata: org.apache.spark.sql.delta.actions.Metadata => enabled(metadata) != feed
            case _                                                     => false
          }
        } && !scala.util.Try(DeltaInputRefresh.continuous(log, meta.lastVersion, target)).getOrElse(false)
    catch { case NonFatal(_) => false }
  }

  /** The live target version when the target's rows may differ from those of the version the MV's state records. Only
    * commits proven to change no rows, after the recorded version or after the last RESTORE back to it, are
    * acknowledged. A refresh whose state publication was lost or whose driver stopped between target commits, a
    * writer outside OpenIVM, and history that cannot be read in full are not. Readers must not consume the target until
    * a refresh of this view acknowledges, repairs or recomputes it.
    *
    * @param spark active session
    * @param meta  the MV's recorded state
    */
  def unacknowledged(spark: SparkSession, meta: MvMetadata): Option[Long] = {
    val head = DeltaTableVersion.requireSnapshot(spark, meta.location)
    MaterializedViewLifecycle.requireRegisteredGeneration(spark, meta.name, meta, head)
    val unchanged =
      meta.lastVersion >= 0L && head.version > meta.lastVersion &&
        (try DeltaCommitClassifier.unchangedSuffixStart(head.deltaLog, meta.lastVersion, head.version).isDefined
        catch { case NonFatal(_) => false })
    if (head.version == meta.lastVersion || unchanged) None else Some(head.version)
  }

  /** `head`, when every commit after `base` up to it was made by one of `own` or is maintenance
    * proven to preserve rows. A refresh records its downstream changes before it publishes, so they
    * describe only its own commits. Publishing a head that also holds another writer's row change
    * or table change would acknowledge a target those changes do not describe. History that cannot
    * be read in full fails.
    *
    * @param name view being refreshed
    * @param base target snapshot the refresh's lag check classified
    * @param head target snapshot the refresh would publish
    * @param own  ids of the Delta transactions the refresh started
    */
  def requireOwnedHead(name: TableIdentifier, base: Snapshot, head: Snapshot, own: Set[String]): Snapshot = {
    val log = base.deltaLog
    if (head.version < base.version || head.metadata.id != base.metadata.id)
      throw new IllegalStateException(
        s"[openivm-mv] refresh view='$name' target changed from ${base.version} to ${head.version}"
      )
    val commits = log
      .getChanges(base.version + 1L, failOnDataLoss = true)
      .takeWhile(_._1 <= head.version)
      .map { case (version, actions) =>
        version -> actions.exists {
          case info: CommitInfo => info.txnId.exists(own.contains)
          case _                => false
        }
      }
      .toVector
    if (commits.map(_._1) != (base.version + 1L to head.version))
      throw new IllegalStateException(
        s"[openivm-mv] refresh view='$name' cannot read the target history in (${base.version}, ${head.version}]"
      )
    // Each run of other commits must preserve the rows of the version before it.
    var foreignFrom = Option.empty[Long]
    def proveForeign(end: Long): Unit = foreignFrom.foreach { start =>
      if (!DeltaInputRefresh.provesMaintenance(log, start, log.getSnapshotAt(end)))
        throw new IllegalStateException(
          s"[openivm-mv] refresh view='$name' cannot publish: target versions ${start + 1L} to $end were " +
            "committed by another writer and are not proven to preserve rows"
        )
      foreignFrom = None
    }
    commits.foreach { case (version, owned) =>
      if (owned) proveForeign(version - 1L)
      else if (foreignFrom.isEmpty) foreignFrom = Some(version - 1L)
    }
    proveForeign(head.version)
    head
  }

  // The lag check precedes source collection and tolerates rollbacks. Rebinding a target
  // read or receipt needs a stricter proof, without reading files that OPTIMIZE retired.
  def maintenanceVersion(spark: SparkSession, name: TableIdentifier, meta: MvMetadata): Option[Long] =
    checkedVersion(spark, name, meta, DeltaTableVersion.requireSnapshot(spark, meta.location), allowMissingId = false)

  /** The target version whose rows a refresh reads as its state before writing. Commits after the last refresh that
    * only maintain the table (OPTIMIZE, REORG PURGE, VACUUM, read-neutral properties) keep those rows, but Delta 4.2
    * refuses to time-travel to a version older than `delta.deletedFileRetentionDuration` once newer commits exist.
    * Read the proven `head`, the target's latest snapshot, then. Any other suffix keeps the recorded version and
    * the caller's existing checks.
    */
  def readVersion(meta: MvMetadata, head: Snapshot): Long = {
    val maintained =
      head.version > meta.lastVersion && meta.lastVersion >= 0L &&
        meta.properties.get(MvMetadata.TargetDeltaTableIdKey).contains(head.metadata.id) &&
        (try DeltaInputRefresh.provesMaintenance(head.deltaLog, meta.lastVersion, head)
        catch { case NonFatal(_) => false })
    if (maintained) head.version else meta.lastVersion
  }

  def verifyBeforeApply(spark: SparkSession, name: TableIdentifier, meta: MvMetadata): Unit = {
    checkedVersion(spark, name, meta, DeltaTableVersion.requireSnapshot(spark, meta.location), allowMissingId = true)
    ()
  }

  private def checkedVersion(
      spark: SparkSession,
      name: TableIdentifier,
      meta: MvMetadata,
      head: Snapshot,
      allowMissingId: Boolean
  ): Option[Long] = {
    val id = meta.properties.get(MvMetadata.TargetDeltaTableIdKey)
    require(id.forall(_ == head.metadata.id), s"Materialized view $name changed Delta identity")
    if (head.version == meta.lastVersion) None
    else {
      require(
        meta.lastVersion >= 0L && head.version > meta.lastVersion && (id.exists(_.nonEmpty) || allowMissingId),
        s"Missing target baseline for $name"
      )
      val log = head.deltaLog
      // Log cleanup can remove the recorded version's commit while every later commit remains (#315).
      val base = DeltaCommitClassifier
        .stateAt(log, meta.lastVersion, head)
        .getOrElse(
          throw new IllegalStateException(
            s"Unproven target maintenance for $name from ${meta.lastVersion} to ${head.version}: log cleanup " +
              "removed the history after its last refresh"
          )
        )
      lazy val maintained =
        DeltaInputRefresh.provesInterval(log, meta.lastVersion, head.version, None, Some(base))
      // An exact rollback permits both a quiet refresh and a projection read at the
      // original pin. Only uninterrupted maintenance can advance that pin.
      def rolledBack: Boolean =
        DeltaCommitClassifier.unchangedSuffixStart(log, meta.lastVersion, head.version).exists { restored =>
          restored > meta.lastVersion && DeltaInputRefresh.provesMaintenance(log, restored, head)
        }
      require(
        DeltaInputRefresh.compatibleTarget(base, head) && (maintained || rolledBack),
        s"Unproven target maintenance for $name from ${meta.lastVersion} to ${head.version}"
      )
      val owner     = MaterializedViewLifecycle.liveOwnership(spark, name, meta)
      val confirmed = log.update()
      require(
        owner.owned && owner.dataTableId.contains(head.metadata.id) && confirmed.version == head.version &&
          confirmed.metadata.id == head.metadata.id,
        s"Target changed for $name"
      )
      if (maintained && id.nonEmpty) Some(head.version) else None
    }
  }

  // A rollback or a legacy ordinary refresh may read the old pin, but the
  // output proof must start at the actual verified head, not that older pin.
  final class ProjectionTarget(spark: SparkSession, name: TableIdentifier, meta: MvMetadata) {
    private val head     = DeltaTableVersion.requireSnapshot(spark, meta.location)
    val readVersion      = checkedVersion(spark, name, meta, head, allowMissingId = true).getOrElse(meta.lastVersion)
    private var verified = head

    private def prove(expected: Option[DeltaInputRefresh.TxnMarker]): Snapshot = {
      val after = head.deltaLog.update()
      require(
        DeltaInputRefresh.compatibleTarget(verified, after) &&
          DeltaInputRefresh
            .provesTargetInterval(head.deltaLog, verified.version, after.version, expected, Some(verified)),
        s"Unproven projection output for $name from ${verified.version} to ${after.version}"
      )
      after
    }

    // Split DELETE/INSERT programs need a fresh marker per statement. Reusing
    // one would cause Delta to silently suppress the second statement.
    def write(body: => Unit): Unit = {
      val marker = DeltaInputRefresh
        .nextMarker("projection", verified)
        .getOrElse(DeltaInputRefresh.TxnMarker(s"openivm.projection.${UUID.randomUUID()}", 0L))
      DeltaInputRefresh.withTransaction(spark, marker)(body)
      verified = prove(Some(marker))
    }

    def publication(): Snapshot = {
      val owner     = MaterializedViewLifecycle.liveOwnership(spark, name, meta)
      val after     = prove(None)
      val confirmed = head.deltaLog.update()
      require(
        owner.owned && owner.dataTableId.contains(head.metadata.id) &&
          confirmed.version == after.version && confirmed.metadata.id == head.metadata.id,
        s"Unproven projection target for $name"
      )
      after
    }
  }
}

private[commands] object MvCommandHelper {

  def compactAppendSchema(schema: StructType): Boolean =
    schema.length <= 64 && schema.fields.forall { field =>
      field.dataType match {
        case BooleanType | ByteType | ShortType | IntegerType | LongType | FloatType | DoubleType | DateType |
            TimestampType | TimestampNTZType | _: DecimalType | _: StringType =>
          true
        case _ => false
      }
    }

  /** A cached delta retains the partitioning of the plan that produced it. Keep small writes
    * from adding a file per non-empty reducer and triggering premature auto-compaction.
    */
  def compactAppendPartitions(schema: StructType, rows: Long): Option[Int] =
    if (rows <= 0 || rows > 32768 || !compactAppendSchema(schema)) None
    else Some(((rows + 4095) / 4096).toInt)

  /** Rebind a SQL temp view to one analyzed plan before caching it.
    *
    * Spark analyzes a SQL temp view again on every read and gives each WITH clause fresh
    * CTE ids, so the cache never matches a later read of a view whose body has a CTE (every
    * native window program does) and each reader recomputes the whole body. One stored
    * plan makes the key-size probe, the key collection and the snapshot filters read the cache.
    */
  def pinTempViewPlan(spark: SparkSession, view: String): Unit = {
    import org.apache.spark.sql.catalyst.plans.logical.{SubqueryAlias, View}
    val body = spark.table("`" + view.replace("`", "``") + "`").queryExecution.analyzed match {
      case SubqueryAlias(_, stored: View) if stored.isTempView => stored.child
      case stored: View if stored.isTempView                   => stored.child
      case _                                                   => return
    }
    org.apache.spark.sql.openivm.StreamingDatasetAccess.ofRows(spark, body).createOrReplaceTempView(view)
  }

  /** Upper bound on `compiled.sql` length for which the SIMPLE_PROJECTION
    * has-data-apply probe runs the full (allocation-heavy) rewrite. Feeds larger
    * than this are assumed to have a data apply — see
    * [[computeSimpleProjectionHasDataApply]]. 8 MB comfortably exceeds every
    * normal compiled feed while capping the probe's peak allocation.
    */
  private[commands] val SimpleProjectionProbeMaxSqlChars: Int = 8 * 1024 * 1024

  /** Whether the pending changes replace a source snapshot rather than
    * describe an incremental delta.
    *
    * CDF batches expose replacement semantics through their classified
    * verdict. Intercepted staging batches carry the operation type directly.
    * In particular, MV_VIEW_DELTA is a complete signed delta and must not be
    * treated like OVERWRITE merely because it is delivered through staging.
    */
  def hasReplacementBatch(
      changeBatches: Seq[ChangeBatch],
      cdfBatchVerdicts: Iterable[BatchVerdict]
  ): Boolean =
    cdfBatchVerdicts.exists(_ == BatchVerdict.Replace) ||
      changeBatches.exists {
        case batch: StagingChangeBatch =>
          batch.deltas.exists(_.opType == StagingDelta.OpTypes.Overwrite)
        case _: CdfChangeBatch           => false
        case _: SourceVersionChangeBatch => false
      }

  def recordPlanMetrics(df: DataFrame, stmtKind: String): Unit =
    try {
      val values = scala.collection.mutable.ArrayBuffer.empty[(String, Long)]
      df.queryExecution.executedPlan.foreach { node =>
        node.metrics.foreach { case (key, metric) =>
          values += metric.name.getOrElse(key) -> metric.value
        }
      }
      OpenIvmMetrics.recordSparkPlanMetrics(stmtKind, values)
    } catch {
      case NonFatal(_) => ()
    }

  def withSessionConf[A](spark: SparkSession, overrides: Map[String, String])(body: => A): A = {
    val prev = overrides.keys.map(k => k -> spark.conf.getOption(k)).toList
    try {
      overrides.foreach { case (k, v) => spark.conf.set(k, v) }
      body
    } finally
      prev.foreach {
        case (k, Some(v)) => spark.conf.set(k, v)
        case (k, None)    => spark.conf.unset(k)
      }
  }

  /** Fully-qualified dot-separated name used in MvMetadata and SQL strings. */
  def metaName(id: TableIdentifier): String =
    id.database.fold(id.table)(db => s"$db.${id.table}")

  def mvLockKeys(spark: SparkSession, name: TableIdentifier, meta: Option[MvMetadata]): Seq[String] =
    (Seq(metaName(MvCatalog.qualifiedName(spark, name))) ++ meta.map(m => metaName(m.name))).distinct

  /** The Delta catalog commits a refresh's advance apart from its consumption receipts, which live in
    * the per-MV RocksDB. A token committed with the advance and a witness recorded after the receipts
    * let the next refresh detect a refresh that stopped in between and recompute instead of replaying.
    */
  def interceptWitnessEnabled(spark: SparkSession): Boolean =
    FeatureGate.deltaCatalogEnabled(spark) && ChangePropagationFactory.forSession(spark).requiresDmlInterception

  /** Whether the witness outlives this driver's local state: state sync or guarded SQL restores it. */
  def durableInterceptWitness(spark: SparkSession): Boolean =
    FeatureGate.stateSyncUri(spark).nonEmpty || OpenIvmStateSync.guardedSqlEnabled(spark)

  /** The verified friendly<->resolved snapshot-pin binding for one command.
    *
    * `resolvedPins` associate each pinned relation in the body to its RESOLVED
    * operational source by physical Delta identity; `friendlyByShort` is the
    * compiler `shortToQual` overlay that points each pinned short name at the
    * SQL-visible qualifier the user wrote (so `stripDbQualifiers` matches the
    * body on a Fabric alias), leaving unpinned entries at their resolved name.
    * When the body has no maintainable pin, `resolvedPins` is empty and
    * `friendlyByShort` is `shortToQual` unchanged.
    */
  final case class PinnedSourceBinding(
      resolvedPins: Seq[SparkTimeTravelSql.ResolvedSnapshotPin],
      operationalIdentities: Seq[SparkTimeTravelSql.SourceIdentity],
      friendlyByShort: Map[String, String]
  )

  private[commands] def normalizeDeltaPath(path: Path): String =
    path.toUri.normalize().toString.stripSuffix("/")

  /** Physical identity `(normalized DeltaLog.dataPath, Delta metadata id)` of a
    * table reference, or `None` when it is not a readable committed Delta table.
    * `DeltaLog.update()` lists the log segment only (no Spark job), the same read
    * the snapshot-pin version lookup already performs.
    *
    * Resolution goes through [[DeltaTableVersion.deltaLogOption]], which also
    * binds references the session catalog alone cannot: a source as the analyzer
    * reports it (CATALOG-qualified `spark_catalog.<db>.<table>`, which
    * `parseTableIdentifier` rejects) and a managed-lakehouse alias whose database
    * the platform rewrites to an encoded namespace. Both must land on the SAME
    * physical identity, or a pinned body can never be matched to its tracked
    * source.
    */
  def deltaPhysicalIdentity(spark: SparkSession, tableRef: String): Option[(String, String)] =
    DeltaTableVersion.deltaLogOption(spark, tableRef).flatMap { deltaLog =>
      try {
        val snapshot = deltaLog.update()
        if (snapshot.version < 0L) None
        else Some((normalizeDeltaPath(deltaLog.dataPath), snapshot.metadata.id))
      } catch { case NonFatal(_) => None }
    }

  /** Resolve the snapshot pins in `querySql` to their operational sources by
    * physical Delta identity, ONCE per command. The single result is threaded to
    * both the compiler `sourceQualifiedNames` overlay and every pin API so
    * coverage is structural rather than per-site. Association is by matched
    * normalized dataPath AND Delta metadata id, so a Fabric SQL-visible alias
    * binds to its encoded operational source and two distinct same-leaf sources
    * stay distinct. If any pin fails to associate to exactly one tracked source,
    * or the body carries an unsupported snapshot shape `split` refuses to lift,
    * resolution is a `Failure` the caller hard-fails on -- never a silent
    * FULL_REFRESH; the explicit identity hard-fail cases (duplicate short,
    * rebind, legacy-missing-identity) are enforced by
    * [[SparkTimeTravelSql.validateResolvedSnapshotPins]].
    */
  /** Tri-state resolution of the body's snapshot pins to their operational
    * sources by physical Delta identity. `NoPin` means the body pins nothing
    * (provably no temporal clause); `Verified` carries the resolved pins plus
    * every tracked source's physical identity; `Failure` means the body pins
    * something that cannot be verified (unreadable Delta target, a pin that
    * resolves to zero or several tracked sources, or an unsupported snapshot
    * shape such as one physical source read at two versions or pinned in one
    * place and read live in another) and MUST hard-fail before any
    * compile/CTAS/delta/metadata.
    */
  sealed trait PinResolution
  object PinResolution {
    case object NoPin extends PinResolution
    final case class Verified(
        resolvedPins: Seq[SparkTimeTravelSql.ResolvedSnapshotPin],
        operationalIdentities: Seq[SparkTimeTravelSql.SourceIdentity]
    ) extends PinResolution
    final case class Failure(reason: String) extends PinResolution
  }

  def resolvePinnedSources(
      spark: SparkSession,
      querySql: String,
      resolvedSources: Seq[String]
  ): PinResolution = {
    val pins = SparkTimeTravelSql.split(querySql).pins
    if (pins.isEmpty)
      // `split` lifts no pins for BOTH a genuinely unpinned body AND an
      // unsupported snapshot shape it deliberately refuses to rewrite (the same
      // physical source read at two versions, or a source pinned in one place
      // and read live in another). Returning NoPin for the latter is the
      // release blocker: the body still carries live temporal semantics, so the
      // pin machinery is bypassed and the view is left to a downstream
      // COMPILE_FAILED/FULL_REFRESH demotion that could -- if any front-end ever
      // accepts the clause -- silently maintain a frozen relation from live
      // rows. Consult the authoritative refusal so an unsupported shape becomes
      // a fail-closed Failure here; NoPin now means provably no temporal clause.
      return SparkTimeTravelSql.unsupportedSnapshotPinReason(querySql, Nil) match {
        case Some(reason) =>
          PinResolution.Failure(
            s"the body carries an unsupported snapshot-pin shape OpenIVM cannot maintain incrementally and " +
              s"must not silently read live rows for a frozen relation: $reason"
          )
        case None => PinResolution.NoPin
      }

    val operationalIdentities = resolvedSources.map { source =>
      val physical = deltaPhysicalIdentity(spark, source)
      SparkTimeTravelSql.SourceIdentity(
        source,
        physical.map(_._1).getOrElse(""),
        physical.map(_._2).getOrElse("")
      )
    }

    val resolved =
      pins.foldLeft[Either[String, Vector[SparkTimeTravelSql.ResolvedSnapshotPin]]](Right(Vector.empty)) {
        (accEither, pin) =>
          accEither.flatMap { acc =>
            deltaPhysicalIdentity(spark, pin.tableRef) match {
              case None =>
                Left(s"the pinned source '${pin.tableRef}' is not a readable committed Delta table")
              case Some((pinPath, pinId)) =>
                operationalIdentities.filter(id =>
                  id.deltaLogDataPath.nonEmpty && id.deltaLogDataPath == pinPath && id.deltaTableMetadataId == pinId
                ) match {
                  case Seq(op) =>
                    Right(
                      acc :+ SparkTimeTravelSql.ResolvedSnapshotPin(
                        pin,
                        SparkTimeTravelSql.SourceIdentity(pin.tableRef, op.deltaLogDataPath, op.deltaTableMetadataId),
                        op
                      )
                    )
                  case Seq() =>
                    Left(
                      s"the pinned source '${pin.tableRef}' does not resolve to any tracked source by physical " +
                        "Delta identity"
                    )
                  case many =>
                    Left(
                      s"the pinned source '${pin.tableRef}' resolves to ${many.size} tracked sources by physical " +
                        "Delta identity; expected exactly one"
                    )
                }
            }
          }
      }
    resolved match {
      case Right(resolvedPins) => PinResolution.Verified(resolvedPins, operationalIdentities)
      case Left(reason)        => PinResolution.Failure(reason)
    }
  }

  /** Overlay a compiler `shortToQual` map so every PINNED short name points at
    * the SQL-visible qualifier the user wrote (matching the body text a Fabric
    * alias produced), leaving unpinned entries at their resolved name. Re-derived
    * at each compile site from the same resolved pins so CREATE and every REFRESH
    * recompile agree.
    */
  def friendlyShortToQual(
      resolvedPins: Seq[SparkTimeTravelSql.ResolvedSnapshotPin],
      shortToQual: Map[String, String]
  ): Map[String, String] =
    shortToQual.map { case (short, resolved) =>
      resolvedPins
        .find(_.operationalSource.alias == resolved)
        .map(pin => short -> SparkTimeTravelSql.sqlVisibleQualifier(pin.sqlVisibleSource.alias))
        .getOrElse(short -> resolved)
    }

  private def pinBindingException(viewName: TableIdentifier, detail: String): AnalysisException =
    new AnalysisException(
      "_LEGACY_ERROR_TEMP_2273",
      Map("message" -> s"Materialized view '${metaName(viewName)}' cannot maintain its snapshot pins: $detail")
    )

  /** Re-read the Delta `metadata.id` of every expected pinned source AT ITS
    * VERIFIED PATH (never the logical alias) and compare it to the id captured
    * when the binding was resolved/persisted. A mismatch (or an unreadable path)
    * means the frozen relation was dropped/recreated or repointed and is a
    * [[SourceIdentityRebindingException]] -- a distinct, non-retryable failure so
    * a POST check thrown outside a CTAS/apply retry reaches the outer cleanup and
    * is never demoted. `expected` is `(verifiedPath, expectedMetadataId)`.
    */
  def verifyPinnedSourceIdentitiesAtPath(
      spark: SparkSession,
      viewName: TableIdentifier,
      expected: Seq[(String, String)]
  ): Unit =
    expected.foreach { case (path, expectedId) =>
      val liveId =
        try {
          val log      = DeltaLog.forTable(spark, new Path(path))
          val snapshot = log.update()
          if (snapshot.version < 0L) None else Some(snapshot.metadata.id)
        } catch { case NonFatal(_) => None }
      liveId match {
        case Some(id) if id == expectedId => ()
        case Some(id) =>
          throw new SourceIdentityRebindingException(
            s"Materialized view '${metaName(viewName)}': the pinned Delta table at '$path' was recreated " +
              s"(metadata.id changed from '$expectedId' to '$id') during the operation; it was rolled back"
          )
        case None =>
          throw new SourceIdentityRebindingException(
            s"Materialized view '${metaName(viewName)}': the pinned Delta table at '$path' is no longer readable " +
              "during the operation; it was rolled back"
          )
      }
    }

  /** `(verifiedPath, metadataId)` pairs for a binding's resolved pins, for the
    * PRE/POST path checks and the execution path-bind overlay. */
  def pathIdentities(resolvedPins: Seq[SparkTimeTravelSql.ResolvedSnapshotPin]): Seq[(String, String)] =
    resolvedPins
      .map(pin => pin.operationalSource.deltaLogDataPath -> pin.operationalSource.deltaTableMetadataId)
      .distinct

  /** The compiler-shaped view of a command-layer binding, for the path-bind and
    * checkpoint pure functions. `sourceIdentities` carries every tracked source's
    * physical identity; `pins` the resolved pins. */
  def bindingsView(
      binding: PinnedSourceBinding,
      resolvedSources: Seq[String]
  ): SparkTimeTravelSql.ResolvedSnapshotPinBindings =
    SparkTimeTravelSql.ResolvedSnapshotPinBindings(
      resolvedSources,
      binding.operationalIdentities,
      binding.resolvedPins
    )

  /** Compiler-emit seam: each pinned compiler short name mapped to its VERIFIED
    * `(deltaPath, clause)`. The disjoint compiler-emit agent (OpenIvmCompiler /
    * SparkRefreshRewriter) consumes this to path-bind the `memory.main.<short>`
    * reads of its CompilerInitialLoad / SparkRefreshRewriterEmitted surfaces to
    * the same verified paths the command layer binds its UserFullQuery surface
    * to. Populated from the one shared `requirePinBinding` result so all surfaces
    * agree; threaded into the `CompileRequest` path-bind input on integration of
    * that agent's commit (alongside the existing `sourceQualifiedNames`). */
  def pinnedPathBindingsByShort(binding: PinnedSourceBinding): Map[String, (String, String)] =
    binding.resolvedPins.map { pin =>
      pin.pin.shortName -> (pin.operationalSource.deltaLogDataPath, pin.pin.clause)
    }.toMap

  /** Path half of [[pinnedPathBindingsByShort]]: short -> verified
    * `DeltaLog.dataPath`. Populates `CompileRequest.sourceSnapshotPinnedPaths`
    * and the `SparkRefreshRewriter.rewrite` path input at every compile/rewrite
    * site; stable across ADVANCE (same physical table, new version). */
  def pinnedPathByShort(binding: PinnedSourceBinding): Map[String, String] =
    pinnedPathBindingsByShort(binding).map { case (s, (p, _)) => s -> p }

  /** Clause half of [[pinnedPathBindingsByShort]]: short -> exact VERSION/TIMESTAMP
    * clause. The `SparkRefreshRewriter.rewrite` `sourceSnapshotPins` input on the
    * non-ADVANCE paths (ADVANCE paths keep the `executionSnapshotPinsByQualified`
    * target-version clauses). */
  def pinnedClauseByShort(binding: PinnedSourceBinding): Map[String, String] =
    pinnedPathBindingsByShort(binding).map { case (s, (_, c)) => s -> c }

  /** Path-bind a USER full-query body (full-refresh / initial CTAS surface) to
    * the VERIFIED Delta paths of its pinned reads, preserving each
    * VERSION/TIMESTAMP clause and every occurrence. The verified path is the
    * physical identity the pin was resolved/persisted against, so the executed
    * read is bound to that path and never re-resolves the (possibly rebound)
    * alias. Non-pinned relations are left untouched. A body with no maintainable
    * pin is returned verbatim.
    */
  def pathBindUserFullQuery(
      viewName: TableIdentifier,
      sql: String,
      binding: PinnedSourceBinding,
      resolvedSources: Seq[String],
      verifiedPins: Seq[SparkTimeTravelSql.ResolvedSnapshotPin]
  ): String =
    if (binding.resolvedPins.isEmpty) sql
    else
      SparkTimeTravelSql
        .rewritePinnedReadSurface(
          SparkTimeTravelSql.PinRewriteSurface.UserFullQuery,
          sql,
          bindingsView(binding, resolvedSources),
          verifiedPins
        )
        .fold(
          detail =>
            throw pinBindingException(viewName, s"path-binding the pinned full-query read surface failed: $detail"),
          _.sql
        )

  /** RESTORE a materialized view's backing Delta table to the version captured
    * before an aborted mutation, so a POST-apply rebind rolls back cleanly with
    * no markers advanced. Best-effort form of the same `RESTORE TABLE ... TO
    * VERSION AS OF` the source-advance rollback uses. */
  def restoreMvToVersion(spark: SparkSession, location: String, version: Long): Unit = {
    val escaped = location.replace("`", "``")
    spark.sql(s"RESTORE TABLE delta.`$escaped` TO VERSION AS OF $version").collect()
  }

  /** Set on a pinned MV when a REFRESH detected a source rebind but could NOT
    * roll the MV back to its pre-refresh version. A durable, fail-closed
    * repair-required signal: every subsequent pin operation (REFRESH / ADVANCE /
    * idempotent re-CREATE) hard-fails at [[requirePinBinding]] until the MV is
    * dropped and recreated, so a corrupt MV never re-publishes success-shaped
    * state even if the source's physical identity later happens to re-match. */
  val PinRebindRepairRequiredKey: String = "_ivm_pin_rebind_repair_required"

  /** Injective serialization of a `TableIdentifier` (length-prefixed db/table),
    * so two identifiers that would collide under lossy sanitization stay
    * distinct. Stored verbatim inside the guard and required to match on read. */
  private def serializeGuardIdentity(viewName: TableIdentifier): String = {
    val db = viewName.database.getOrElse("")
    s"${db.length}:$db/${viewName.table.length}:${viewName.table}"
  }

  private def sha256Hex(s: String): String =
    java.security.MessageDigest
      .getInstance("SHA-256")
      .digest(s.getBytes(java.nio.charset.StandardCharsets.UTF_8))
      .map("%02x".format(_))
      .mkString

  // The dot keeps both forms disjoint from legacy flattened directories, which may have multiple owners.
  def viewDeltaNamespace(id: TableIdentifier): String =
    if (id.database.isEmpty && id.table.matches("[A-Za-z0-9_]{1,240}")) s"mv.${id.table}"
    else s"id.${sha256Hex(serializeGuardIdentity(id))}"

  /** Per-MV guard path = SHA-256 of the exact serialized identity (collision-
    * verifiable; no lossy underscore sanitization), under openivm-owned MV state. */
  private[commands] def pinnedOperationGuardPath(
      spark: SparkSession,
      viewName: TableIdentifier
  ): org.apache.hadoop.fs.Path = {
    val warehouse = spark.conf.get("spark.sql.warehouse.dir").stripSuffix("/")
    new org.apache.hadoop.fs.Path(s"$warehouse/_ivm/pin_guard/${sha256Hex(serializeGuardIdentity(viewName))}.guard")
  }

  /** Tri-state guard read: `Absent` / `Present(identity, token)` / `Unreadable`.
    * Any FS exists/open/read/parse/identity error is `Unreadable` — never treated
    * as absent — so a corrupt/partial file blocks fail-closed. A file whose stored
    * identity does not match the requested one is an `Unreadable` collision. */
  sealed trait PinnedOperationGuardState
  object PinnedOperationGuardState {
    case object Absent                                        extends PinnedOperationGuardState
    final case class Present(identity: String, token: String) extends PinnedOperationGuardState
    final case class Unreadable(error: String)                extends PinnedOperationGuardState
  }

  /** Hard upper bound on a well-formed guard payload. Read is bounded to
    * `MaxGuardBytes + 1` so an unexpectedly large/garbage file is rejected as
    * `Unreadable` without allocating unboundedly (no OOM that would escape the
    * NonFatal catch). */
  val MaxGuardBytes: Int = 4096

  def readPinnedOperationGuardState(spark: SparkSession, viewName: TableIdentifier): PinnedOperationGuardState =
    try {
      val path   = pinnedOperationGuardPath(spark, viewName)
      val fs     = path.getFileSystem(spark.sparkContext.hadoopConfiguration)
      val expect = serializeGuardIdentity(viewName)
      if (!fs.exists(path)) PinnedOperationGuardState.Absent
      else {
        val is    = fs.open(path)
        val buf   = new Array[Byte](MaxGuardBytes + 1)
        var total = 0
        try {
          var continue = true
          while (continue && total < buf.length) {
            val n = is.read(buf, total, buf.length - total)
            if (n < 0) continue = false else total += n
          }
        } finally is.close()
        if (total > MaxGuardBytes)
          PinnedOperationGuardState.Unreadable(s"oversize guard file (> $MaxGuardBytes bytes) for '$expect'")
        else {
          val lines = new String(buf, 0, total, java.nio.charset.StandardCharsets.UTF_8).split("\n", -1)
          if (lines.length < 2 || lines(0).isEmpty)
            PinnedOperationGuardState.Unreadable(s"partial/corrupt guard file for '$expect'")
          else if (lines(0) != expect)
            PinnedOperationGuardState.Unreadable(s"identity mismatch/collision: expected '$expect' got '${lines(0)}'")
          else PinnedOperationGuardState.Present(lines(0), lines(1))
        }
      }
    } catch { case NonFatal(e) => PinnedOperationGuardState.Unreadable(Option(e.getMessage).getOrElse(e.toString)) }

  /** Atomically ACQUIRE the guard with create-if-absent (`overwrite=false`): never
    * deletes/replaces an existing guard, so a second concurrent writer is rejected.
    * Stores the exact identity + token, closes, then rereads and requires the exact
    * payload. A write failure after creation leaves a blocking partial file. Returns
    * true only when this token owns a fully-verified guard. */
  def acquirePinnedOperationGuard(spark: SparkSession, viewName: TableIdentifier, token: String): Boolean =
    try {
      val path = pinnedOperationGuardPath(spark, viewName)
      val fs   = path.getFileSystem(spark.sparkContext.hadoopConfiguration)
      fs.mkdirs(path.getParent)
      val os = fs.create(path, false) // atomic create-if-absent; throws if present
      try {
        if (CommandConcurrencyInjection.failOperationGuardWrite)
          throw new RuntimeException("injected guard write failure after creation (test)")
        os.write(s"${serializeGuardIdentity(viewName)}\n$token".getBytes(java.nio.charset.StandardCharsets.UTF_8))
        os.hflush()
      } finally os.close()
      readPinnedOperationGuardState(spark, viewName) match {
        case PinnedOperationGuardState.Present(id, t) if id == serializeGuardIdentity(viewName) && t == token => true
        case _                                                                                                => false
      }
    } catch { case NonFatal(_) => false }

  /** True iff a guard is Present OR Unreadable (both block); false only for a
    * cleanly-Absent guard. */
  def hasPinnedOperationGuard(spark: SparkSession, viewName: TableIdentifier): Boolean =
    readPinnedOperationGuardState(spark, viewName) != PinnedOperationGuardState.Absent

  /** Token-owned RELEASE: reread and require the exact identity + token before
    * deleting; refuse to delete a guard owned by a different token (a newer op) or
    * an unreadable/absent one. After delete, verify the guard is Absent. Returns
    * true only on a clean owned release; false means the caller must NOT report
    * unrestricted success (leave/block). */
  /** Token-owned RELEASE: reread and require the exact identity + token before
    * deleting only our own file (never a foreign token's), then re-check. A
    * cross-driver op may acquire a NEW guard between our delete and our verify:
    * `Absent` and `Present(same identity, foreign token)` both mean our owned file
    * was removed, so both are a successful release (we never touch the newer
    * guard). Only our-same-token-still-present (delete didn't take) or `Unreadable`
    * is a failure; then the caller must NOT report unrestricted success. */
  def releasePinnedOperationGuard(spark: SparkSession, viewName: TableIdentifier, token: String): Boolean = {
    val expect = serializeGuardIdentity(viewName)
    readPinnedOperationGuardState(spark, viewName) match {
      case PinnedOperationGuardState.Present(id, t) if id == expect && t == token =>
        try {
          val path = pinnedOperationGuardPath(spark, viewName)
          path.getFileSystem(spark.sparkContext.hadoopConfiguration).delete(path, false)
          // A concurrent op may acquire between the delete and this verify.
          CommandConcurrencyInjection.maybeRunAfterGuardDeleteBeforeVerify()
          readPinnedOperationGuardState(spark, viewName) match {
            case PinnedOperationGuardState.Absent                                           => true
            case PinnedOperationGuardState.Present(id2, t2) if id2 == expect && t2 != token => true
            case _                                                                          => false
          }
        } catch { case NonFatal(_) => false }
      case _ => false
    }
  }

  /** Force-clear ANY guard for this identity regardless of token (used ONLY by a
    * fresh CREATE / DROP+recreate recovery, the explicit operator action). */
  def forceClearPinnedOperationGuard(spark: SparkSession, viewName: TableIdentifier): Unit =
    try {
      val path = pinnedOperationGuardPath(spark, viewName)
      path.getFileSystem(spark.sparkContext.hadoopConfiguration).delete(path, false)
      ()
    } catch { case NonFatal(_) => () }

  /** The single validated binding API used by CREATE, idempotent CREATE,
    * REFRESH, ADVANCE, and the dry compile/rewrite paths. Resolves the pins
    * (tri-state), validates a `Verified` binding, and raises an
    * [[AnalysisException]] (never an `OpenIvmCompileException`, so it is never
    * demoted to FULL_REFRESH) BEFORE any compile/CTAS/delta/metadata on a
    * resolution `Failure` or a contract violation. Never falls back to an empty
    * binding for a pinned body.
    */
  def requirePinBinding(
      spark: SparkSession,
      operation: SparkTimeTravelSql.PinIdentityOperation,
      viewName: TableIdentifier,
      querySql: String,
      resolvedSources: Seq[String],
      shortToQual: Map[String, String],
      persistedProperties: Map[String, String]
  ): PinnedSourceBinding = {
    // Fail-closed: a pinned MV whose write-ahead operation guard is present is
    // either mid-operation or was left in a failed/recovery-required state by a
    // prior op whose rollback/publication did not fully succeed. Block every
    // further pin operation until DROP + recreate. The guard is durable and
    // independent of the catalog, so it holds even when a catalog write failed.
    if (hasPinnedOperationGuard(spark, viewName))
      throw pinBindingException(
        viewName,
        "a prior pinned REFRESH/ADVANCE on this materialized view did not complete cleanly (its recovery guard " +
          "is still present); it is repair-required and must be dropped and recreated before any further REFRESH " +
          "or ADVANCE"
      )
    resolvePinnedSources(spark, querySql, resolvedSources) match {
      case PinResolution.NoPin =>
        PinnedSourceBinding(Seq.empty, Seq.empty, shortToQual)
      case PinResolution.Failure(reason) =>
        throw pinBindingException(viewName, reason)
      case PinResolution.Verified(resolvedPins, operationalIdentities) =>
        val currentBindings =
          SparkTimeTravelSql.ResolvedSnapshotPinBindings(resolvedSources, operationalIdentities, resolvedPins)
        val persistedPins =
          SparkTimeTravelSql.readPinnedSourceIdentityProperties(persistedProperties, currentBindings).toOption
        SparkTimeTravelSql
          .validateResolvedSnapshotPins(operation, currentBindings, persistedPins)
          .fold(detail => throw pinBindingException(viewName, detail), _ => ())
        operation match {
          case SparkTimeTravelSql.PinIdentityOperation.Refresh | SparkTimeTravelSql.PinIdentityOperation.Advance |
              SparkTimeTravelSql.PinIdentityOperation.IdempotentCreate =>
            val pinnedVersions = SparkTimeTravelSql.resolvedVersionPins(resolvedPins)
            val cdfVersions =
              if (ChangePropagationFactory.forSession(spark).mode == ChangeFeedMode.Cdf && pinnedVersions.nonEmpty)
                CdfWatermarkCatalog.getAll(spark, metaName(viewName), pinnedVersions.keys.toSeq)
              else Map.empty[String, Long]
            pinnedVersions.foreach { case (source, version) =>
              val encoded  = ChangeWatermark.DeltaVersion(version).encode
              val recorded = persistedProperties.get(s"${MvMetadata.WatermarkKeyPrefix}$source")
              if (!recorded.contains(encoded) || cdfVersions.get(source).exists(_ != version))
                throw pinBindingException(
                  viewName,
                  s"pinned consumption watermark for '$source' disagrees with VERSION AS OF $version " +
                    s"(metadata=${recorded.getOrElse("missing")}, " +
                    s"CDF=${cdfVersions.get(source).map(_.toString).getOrElse("unseeded")}); " +
                    "refusing to advance or relabel consumed state. Drop and recreate the view."
                )
            }
          case _ => ()
        }
        PinnedSourceBinding(resolvedPins, operationalIdentities, friendlyShortToQual(resolvedPins, shortToQual))
    }
  }

  /** Persisted pinned identities cross-checked against a source list, or None
    * when the property is absent/undecodable. */
  def persistedPinnedSources(
      persistedProperties: Map[String, String],
      resolvedSources: Seq[String]
  ): Option[Seq[SparkTimeTravelSql.ResolvedSnapshotPin]] =
    SparkTimeTravelSql
      .readPinnedSourceIdentityProperties(
        persistedProperties,
        SparkTimeTravelSql.ResolvedSnapshotPinBindings(resolvedSources, Seq.empty, Seq.empty)
      )
      .toOption

  // ── Authoritative direct managed-MV dependency map (CDF consumer-visibility barrier) ──
  //
  // The consumer-visibility barrier closes a CDF-visibility race: an upstream
  // pinned MV refresh publishes its Delta table (making its change feed visible)
  // BEFORE its post-apply pinned-source identity gate. With only the refreshed
  // MV's own key held, a concurrent downstream CDF/staging refresh could consume
  // that intermediate, about-to-be-restored commit in the window before the
  // upstream detects a source rebind and RESTOREs it. A downstream refresh must
  // therefore also hold the RefreshMutex key of every DIRECT upstream MV it
  // consumes, and — symmetrically — the upstream holds its own key across its
  // gate/restore, making the two mutually exclusive against the shared upstream.
  //
  // The set of direct upstream MVs is resolved ONCE, at CREATE, AUTHORITATIVELY
  // by physical Delta identity (normalized dataPath + metadata id) — never by
  // lexical source-name matching — and persisted as a strict, bounded,
  // schema-versioned property. REFRESH/ADVANCE consume that persisted map without
  // re-enumerating the catalog for upstream keys. An absent (legacy), corrupt, or
  // schema-mismatched map fails the refresh closed; zero upstream keys are taken
  // ONLY from an explicit, well-formed EMPTY map that positively proves the view
  // is base-only. Keys feed [[RefreshMutex.withLocks]], which sorts and dedups
  // them, preserving the single global lock order (deadlock-free) and monitor
  // reentrancy for a key already held.

  /** One authoritative direct managed-MV dependency: the upstream MV's canonical
    * RefreshMutex key ([[metaName]]) and the physical Delta identity — normalized
    * `DeltaLog.dataPath` + Delta `metadata.id` — of its backing table when this
    * dependent was created. */
  private[commands] final case class DirectMvDependency(
      key: String,
      deltaLogDataPath: String,
      deltaTableMetadataId: String
  )

  /** Schema-versioned catalog property holding the authoritative direct
    * managed-MV dependency map. Always present on an MV created with the barrier;
    * its absence marks a legacy MV whose managed-vs-base classification cannot be
    * proven. */
  val MvDependencyMapPropertyKey: String = "_ivm_direct_mv_dependency_map"

  private val MvDependencyMapSchemaVersion: Int    = 1
  private val MaxMvDependencyMapPropertyBytes: Int = 65536
  private val MvDependencyMapJson                  = new ObjectMapper()
  private val MvDependencyMapKnownFields: Set[String] =
    Set("key", "deltaLogDataPath", "deltaTableMetadataId")
  // Marks a map whose CREATE compared candidate locations in DeltaLog's data-path form. Older readers ignore it.
  private val MvDependencyMapPathFormField = "paths"
  private val MvDependencyMapDeltaLogPaths = "deltaLog"

  private def mvDependencyMapUtf8Length(s: String): Int =
    s.getBytes(java.nio.charset.StandardCharsets.UTF_8).length

  /** Physical Delta identity `(normalized dataPath, metadata id)` of a managed
    * MV's BACKING table, read directly from its persisted `location` — no name
    * resolution, so a catalog alias or a rebind of the MV's registered name
    * cannot mask the physical table. `None` when the location is not a readable
    * committed Delta table. */
  private[commands] def mvBackingIdentity(spark: SparkSession, mv: MvMetadata): Option[(String, String)] =
    mvBackingSnapshot(spark, mv).map { case (log, snapshot) =>
      (normalizeDeltaPath(log.dataPath), snapshot.metadata.id)
    }

  private def mvBackingSnapshot(spark: SparkSession, mv: MvMetadata): Option[(DeltaLog, Snapshot)] =
    OpenIvmMetrics.time("catalog.mv_backing_identity.lookup") {
      try {
        val log      = DeltaLog.forTable(spark, new Path(mv.location))
        val snapshot = log.update()
        if (snapshot.version < 0L) None else Some(log -> snapshot)
      } catch { case NonFatal(_) => None }
    }

  /** The normalized data path DeltaLog reports for the table at `location`, without opening its log. DeltaLog
    * qualifies `<location>/_delta_log` and takes its parent, which drops an empty authority: a scheme-less local path,
    * `file:///x` and `file:/x` are one table. A non-empty authority and the full path stay significant.
    */
  private[commands] def deltaDataPath(hconf: org.apache.hadoop.conf.Configuration, location: String): String = {
    val log = new Path(new Path(location), "_delta_log")
    normalizeDeltaPath(log.getFileSystem(hconf).makeQualified(log).getParent)
  }

  /** Paths already resolved by Spark, including backing relations beneath public
    * MV views and subqueries. These are pruning hints, never dependency proof. */
  private[commands] def analyzedDeltaPaths(plan: LogicalPlan): Set[String] = relationDeltaPaths(plan).flatten.toSet

  /** Every Delta path `plan` reads, or `None` when it reads a V2 relation whose Delta table is unknown. */
  private[commands] def readDeltaPaths(plan: LogicalPlan): Option[Set[String]] = {
    val paths = relationDeltaPaths(plan)
    if (paths.forall(_.isDefined)) Some(paths.flatten.toSet) else None
  }

  private def relationDeltaPaths(plan: LogicalPlan): Seq[Option[String]] =
    relationDeltaLogs(plan).map(_.map(log => normalizeDeltaPath(log.dataPath)))

  /** Keep the physical log, including path-only reads, aliases and nested subqueries. Unknown V2 leaves are not empty. */
  private[commands] def relationDeltaLogs(plan: LogicalPlan): Seq[Option[DeltaLog]] = {
    val local = plan match {
      case relation: LogicalRelation =>
        DeltaTableVersion.deltaLogFromPlan(relation).map(Some(_)).toSeq
      case relation: DataSourceV2Relation =>
        relation.table match {
          case delta: DeltaTableV2 => Seq(Some(delta.deltaLog))
          case _                   => Seq(None)
        }
      case _ => Seq.empty
    }
    val subqueries = plan.expressions.flatMap(_.collect { case s: SubqueryExpression => s.plan })
    local ++ (plan.children ++ subqueries).flatMap(relationDeltaLogs)
  }

  /** Lock key of the Delta table at a normalized data path, which serializes commands that reach the same table
    * under different names.
    */
  private[commands] def deltaPathLockKey(path: String): String = s"delta-path:$path"

  // Hadoop qualification can yield file:///x while DeltaLog reports file:/x.
  // Compare URIs for pruning, but keep DeltaLog's spelling for locks and persisted identities.
  private def qualifiedBackingUri(mv: MvMetadata, conf: Configuration): URI =
    URI.create(deltaDataPath(conf, mv.location))

  /** Lock keys of the materialized-view Delta tables `plan` reads, the only tables a redefinition retires. A V2
    * relation whose Delta table is unknown could read any materialized view's table, so it takes the key of every one.
    */
  private[commands] def deltaPathLockKeys(spark: SparkSession, plan: LogicalPlan): Set[String] =
    deltaPathLockKeys(spark, plan, MvCatalog.list(spark))

  /** [[deltaPathLockKeys]] over `views`, enumerated only when `plan` reads a Delta path. */
  private[commands] def deltaPathLockKeys(
      spark: SparkSession,
      plan: LogicalPlan,
      views: => Seq[MvMetadata]
  ): Set[String] =
    (readDeltaPaths(plan) match {
      case Some(paths) if paths.isEmpty => Set.empty[String]
      case Some(paths) =>
        lazy val hconf = spark.sessionState.newHadoopConf()
        val managed = views.flatMap { mv =>
          try Some(qualifiedBackingUri(mv, hconf))
          catch { case NonFatal(_) => mvBackingIdentity(spark, mv).map(id => URI.create(id._1)) }
        }.toSet
        paths.filter(path => managed.contains(URI.create(path)))
      case None => views.flatMap(mvBackingIdentity(spark, _)).map(_._1).toSet
    }).map(deltaPathLockKey)

  /** Resolve, at CREATE, the DIRECT managed-MV dependencies of the view being
    * created, AUTHORITATIVELY by physical Delta identity.
    *
    * Every existing managed MV is enumerated ONCE. When an analyzed plan is
    * available, only candidates at source paths need their backing logs read;
    * unqualified locations are qualified like DeltaLog, without opening a log.
    * Each analyzed/resolved downstream source is resolved to its own physical Delta
    * identity ([[deltaPhysicalIdentity]] — the same `DeltaLog` resolution the
    * snapshot-pin binding uses, so Fabric encoded/friendly aliases, quoted dots,
    * catalog/schema qualifiers and case are all canonicalised away) and matched
    * against that index. A match by BOTH dataPath AND metadata.id — never by name
    * — marks the source a managed-MV dependency.
    *
    * Fail-closed: the CREATE aborts if the catalog cannot be enumerated (the map
    * cannot be proven) or if a source's identity matches more than one managed MV.
    * A source that is a base table (or any Delta table that is not a managed MV)
    * contributes no entry. */
  private[commands] def resolveDirectMvDependencies(
      spark: SparkSession,
      self: TableIdentifier,
      qualNames: Seq[String],
      analyzed: Option[LogicalPlan] = None
  ): Seq[DirectMvDependency] = {
    val selfMeta = metaName(self)
    val managed: Seq[MvMetadata] =
      try MvCatalog.list(spark)
      catch {
        case NonFatal(enumerationFailure) =>
          throw new SourceIdentityRebindingException(
            s"materialized view '$selfMeta' could not enumerate existing managed materialized views to derive its " +
              s"authoritative direct managed-MV dependency map (${enumerationFailure.getMessage}); refusing to " +
              "create a materialized view whose managed-vs-base source classification cannot be proven"
          )
      }
    val candidates  = managed.filter(candidate => metaName(candidate.name) != selfMeta)
    val sourcePaths = analyzed.map(analyzedDeltaPaths)
    val sourceUris  = sourcePaths.map(_.map(URI.create))
    lazy val hconf  = spark.sessionState.newHadoopConf()
    val relevant = candidates.filter { candidate =>
      sourceUris.forall { paths =>
        try paths.contains(qualifiedBackingUri(candidate, hconf))
        catch { case NonFatal(_) => true } // An unproved path must not be pruned.
      }
    }
    def index(mvs: Seq[MvMetadata]): Map[(String, String), Seq[MvMetadata]] =
      mvs
        .flatMap(candidate => mvBackingIdentity(spark, candidate).map(identity => identity -> candidate))
        .groupBy(_._1)
        .map { case (identity, entries) => identity -> entries.map(_._2) }
    def sources        = qualNames.distinct.map(qn => qn -> deltaPhysicalIdentity(spark, qn))
    val prunedIndex    = index(relevant)
    val currentSources = sources
    val (byIdentity, resolvedSources) =
      if (sourcePaths.exists(paths => currentSources.exists(_._2.exists(identity => !paths.contains(identity._1))))) {
        // An alias was rebound, or its relation was not understood by the hint
        // collector. Restore the full scan and read sources AFTER candidate logs,
        // preserving the original identity-check ordering.
        val fullIndex = index(candidates)
        (fullIndex, sources)
      } else (prunedIndex, currentSources)
    val deps = resolvedSources.flatMap { case (qn, sourceIdentity) =>
      sourceIdentity.flatMap { identity =>
        byIdentity.get(identity) match {
          case None => None
          case Some(Seq(single)) =>
            Some(DirectMvDependency(metaName(single.name), identity._1, identity._2))
          case Some(ambiguous) =>
            throw new SourceIdentityRebindingException(
              s"materialized view '$selfMeta' source '$qn' resolves by physical Delta identity to ${ambiguous.size} " +
                s"managed materialized views (${ambiguous.map(m => metaName(m.name)).sorted.mkString(", ")}); cannot " +
                "establish a reliable refresh consumer-visibility barrier lock key"
            )
        }
      }
    }
    deps.groupBy(_.key).values.map(_.head).toSeq.sortBy(_.key)
  }

  /** Serialize the authoritative direct managed-MV dependency map into one
    * deterministic, schema-versioned property. The property is ALWAYS emitted —
    * an empty `deps` array positively proves the view is base-only, so REFRESH can
    * distinguish it from a legacy MV that never persisted a map. */
  private[commands] def mvDependencyMapProperties(deps: Seq[DirectMvDependency]): Map[String, String] = {
    val root = MvDependencyMapJson.createObjectNode()
    root.put("v", MvDependencyMapSchemaVersion)
    root.put(MvDependencyMapPathFormField, MvDependencyMapDeltaLogPaths)
    val array = root.putArray("deps")
    deps.sortBy(_.key).foreach { dep =>
      val node = array.addObject()
      node.put("key", dep.key)
      node.put("deltaLogDataPath", dep.deltaLogDataPath)
      node.put("deltaTableMetadataId", dep.deltaTableMetadataId)
    }
    val serialized = MvDependencyMapJson.writeValueAsString(root)
    if (mvDependencyMapUtf8Length(serialized) > MaxMvDependencyMapPropertyBytes)
      throw new IllegalStateException(
        s"persisted direct managed-MV dependency map exceeds the $MaxMvDependencyMapPropertyBytes-byte size limit"
      )
    Map(MvDependencyMapPropertyKey -> serialized)
  }

  /** Strict inverse of [[mvDependencyMapProperties]].
    *
    * `Right(Seq.empty)` ONLY for an explicit, well-formed empty map (proven
    * base-only). `Left(reason)` for an ABSENT property (a legacy MV created before
    * this barrier, or a mutation that dropped it), an oversize blob, a
    * malformed / wrong-version / non-object value, an unknown or missing field, or
    * a duplicate upstream key. The caller fails the refresh closed on any
    * `Left`. */
  private[commands] def readMvDependencyMap(
      properties: Map[String, String]
  ): Either[String, Seq[DirectMvDependency]] =
    properties.get(MvDependencyMapPropertyKey) match {
      case None => Left("no authoritative direct managed-MV dependency map is persisted")
      case Some(json) if mvDependencyMapUtf8Length(json) > MaxMvDependencyMapPropertyBytes =>
        Left("the persisted direct managed-MV dependency map exceeds the byte size limit")
      case Some(json) =>
        try {
          val root = MvDependencyMapJson.readTree(json)
          if (root == null || !root.isObject)
            Left("the persisted direct managed-MV dependency map must be a JSON object")
          else {
            val versionNode = root.get("v")
            if (versionNode == null || !versionNode.isInt || versionNode.asInt() != MvDependencyMapSchemaVersion)
              Left(
                s"the persisted direct managed-MV dependency map is not schema version $MvDependencyMapSchemaVersion"
              )
            else {
              val depsNode = root.get("deps")
              if (depsNode == null || !depsNode.isArray)
                Left("the persisted direct managed-MV dependency map has no 'deps' array")
              else {
                val parsed =
                  (0 until depsNode.size())
                    .foldLeft[Either[String, Vector[DirectMvDependency]]](Right(Vector.empty)) { (accEither, i) =>
                      accEither.flatMap { acc =>
                        val node = depsNode.get(i)
                        if (node == null || !node.isObject)
                          Left("a persisted direct managed-MV dependency entry is not an object")
                        else {
                          val unknownField = {
                            val it                    = node.fieldNames()
                            var found: Option[String] = None
                            while (it.hasNext && found.isEmpty) {
                              val fieldName = it.next()
                              if (!MvDependencyMapKnownFields.contains(fieldName)) found = Some(fieldName)
                            }
                            found
                          }
                          unknownField match {
                            case Some(fieldName) =>
                              Left(
                                s"a persisted direct managed-MV dependency entry has an unexpected field '$fieldName'"
                              )
                            case None =>
                              def textField(field: String): Either[String, String] = {
                                val value = node.get(field)
                                if (value == null || !value.isTextual || value.asText().trim.isEmpty)
                                  Left(
                                    s"a persisted direct managed-MV dependency entry is missing a non-blank '$field'"
                                  )
                                else Right(value.asText())
                              }
                              for {
                                key      <- textField("key")
                                dataPath <- textField("deltaLogDataPath")
                                metaId   <- textField("deltaTableMetadataId")
                              } yield acc :+ DirectMvDependency(key, dataPath, metaId)
                          }
                        }
                      }
                    }
                parsed.flatMap { deps =>
                  val keys = deps.map(_.key)
                  if (keys.distinct.size != keys.size)
                    Left("the persisted direct managed-MV dependency map repeats a duplicate upstream key")
                  else Right(deps)
                }
              }
            }
          }
        } catch {
          case NonFatal(parseFailure) =>
            Left(s"the persisted direct managed-MV dependency map is unparseable (${parseFailure.getMessage})")
        }
    }

  private def recordedWithDeltaLogPaths(properties: Map[String, String]): Boolean =
    properties.get(MvDependencyMapPropertyKey).exists { json =>
      try
        Option(MvDependencyMapJson.readTree(json))
          .flatMap(root => Option(root.get(MvDependencyMapPathFormField)))
          .exists(node => node.isTextual && node.asText() == MvDependencyMapDeltaLogPaths)
      catch { case NonFatal(_) => false }
    }

  /** The strict missing/legacy/corrupt-map policy, documented in the thrown
    * error so an operator sees exactly why the refresh was refused and how to
    * clear it. */
  private[commands] def mvDependencyMapFailClosed(viewMeta: String, reason: String): Nothing =
    throw new SourceIdentityRebindingException(
      s"materialized view '$viewMeta' cannot establish its refresh consumer-visibility barrier: $reason. A " +
        "materialized view created before this barrier — or whose catalog row was corrupted — cannot prove which " +
        "of its sources are managed materialized views versus base tables, so its refresh is refused rather than " +
        "silently run without the barrier. Recreate the materialized view (DROP + CREATE) to regenerate its " +
        "authoritative direct managed-MV dependency map."
    )

  /** Phase A of the barrier (BEFORE locking): read + schema-validate this view's
    * persisted dependency map and derive the sorted, de-duplicated upstream
    * RefreshMutex lock keys. Fails closed on a catalog read failure or any
    * missing/corrupt/legacy map; returns empty keys ONLY for an explicit,
    * well-formed empty map. The parsed dependencies are returned so
    * [[validateUpstreamMvDependenciesUnderLock]] can re-verify physical identity
    * once the locks are held. */
  private[commands] def resolveUpstreamMvDependencyLockKeys(
      spark: SparkSession,
      view: TableIdentifier
  ): (Seq[String], Seq[DirectMvDependency]) = {
    val selfMetaOpt =
      try MvCatalog.lookupForRelation(spark, view)
      catch {
        case NonFatal(readFailure) =>
          mvDependencyMapFailClosed(metaName(view), s"its catalog row could not be read (${readFailure.getMessage})")
      }
    upstreamMvDependencyLockKeys(spark, view, selfMetaOpt)
  }

  /** [[resolveUpstreamMvDependencyLockKeys]] for a catalog row the caller has just read. */
  private[commands] def upstreamMvDependencyLockKeys(
      spark: SparkSession,
      view: TableIdentifier,
      selfMetaOpt: Option[MvMetadata]
  ): (Seq[String], Seq[DirectMvDependency]) = {
    val viewMeta = metaName(view)
    val deps     = upstreamMvDependencies(viewMeta, selfMetaOpt)
    selfMetaOpt.foreach(requireRecordedUpstreams(spark, viewMeta, _, deps))
    (deps.map(_.key).distinct.sorted, deps)
  }

  /** A map without the DeltaLog path form may have pruned a managed upstream whose location was spelled without a
    * scheme or as `file:///`. Refuse it when a source of the view has the exact physical identity of a managed MV that
    * the map does not name, the match CREATE uses.
    */
  private def requireRecordedUpstreams(
      spark: SparkSession,
      viewMeta: String,
      meta: MvMetadata,
      deps: Seq[DirectMvDependency]
  ): Unit =
    if (!recordedWithDeltaLogPaths(meta.properties)) {
      val named = deps.map(_.key).toSet + metaName(meta.name)
      val candidates =
        try MvCatalog.list(spark).filterNot(candidate => named.contains(metaName(candidate.name)))
        catch {
          case NonFatal(readFailure) =>
            mvDependencyMapFailClosed(
              viewMeta,
              s"its dependency map could not be checked against the managed materialized views " +
                s"(${readFailure.getMessage})"
            )
        }
      lazy val sources = meta.sourceTables.distinct.flatMap(deltaPhysicalIdentity(spark, _)).toSet
      lazy val hconf   = spark.sessionState.newHadoopConf()
      val omitted = candidates.filter { candidate =>
        sources.nonEmpty &&
        (try sources.exists(_._1 == deltaDataPath(hconf, candidate.location))
        catch { case NonFatal(_) => true }) &&
        mvBackingIdentity(spark, candidate).exists(sources.contains)
      }
      if (omitted.nonEmpty)
        mvDependencyMapFailClosed(
          viewMeta,
          s"its dependency map omits the managed materialized view(s) " +
            s"${omitted.map(m => metaName(m.name)).sorted.mkString(", ")} that it reads"
        )
    }

  private[commands] def upstreamMvDependencies(
      viewMeta: String,
      meta: Option[MvMetadata]
  ): Seq[DirectMvDependency] =
    meta.toSeq.flatMap { current =>
      readMvDependencyMap(current.properties) match {
        case Left(reason) => mvDependencyMapFailClosed(viewMeta, reason)
        case Right(deps)  => deps
      }
    }

  /** Phase B of the barrier (UNDER the acquired locks): re-verify every persisted
    * upstream dependency still resolves to a managed MV whose backing table has
    * the EXACT physical identity `(dataPath, metadata.id)` the map recorded at
    * CREATE. A targeted [[MvCatalog.lookup]] (never a global enumeration) proves
    * the upstream is still managed; [[mvBackingIdentity]] proves it was not
    * dropped/recreated/repointed. Any mismatch, vanished upstream, or catalog/read
    * failure fails the refresh closed. */
  private[commands] def validateUpstreamMvDependenciesUnderLock(
      spark: SparkSession,
      view: TableIdentifier,
      deps: Seq[DirectMvDependency]
  ): Map[DirectMvDependency, Long] = {
    val viewMeta = metaName(view)
    deps.map { dep =>
      val upstreamKey = spark.sessionState.sqlParser.parseTableIdentifier(dep.key)
      val upstreamMeta =
        try MvCatalog.lookup(spark, upstreamKey)
        catch {
          case NonFatal(readFailure) =>
            mvDependencyMapFailClosed(
              viewMeta,
              s"upstream managed materialized view '${dep.key}' could not be read (${readFailure.getMessage})"
            )
        }
      upstreamMeta match {
        case None =>
          mvDependencyMapFailClosed(viewMeta, s"upstream managed materialized view '${dep.key}' no longer exists")
        case Some(meta) =>
          mvBackingIdentity(spark, meta) match {
            case Some((path, id)) if path == dep.deltaLogDataPath && id == dep.deltaTableMetadataId =>
              requireAcknowledgedUpstream(spark, viewMeta, meta)
              // The published cut, against which the snapshot actually collected is checked again.
              dep -> meta.lastVersion
            case Some((path, id)) =>
              mvDependencyMapFailClosed(
                viewMeta,
                s"upstream managed materialized view '${dep.key}' was recreated or repointed (recorded identity " +
                  s"('${dep.deltaLogDataPath}', '${dep.deltaTableMetadataId}'), now ('$path', '$id'))"
              )
            case None =>
              mvDependencyMapFailClosed(
                viewMeta,
                s"upstream managed materialized view '${dep.key}' backing Delta table is no longer readable"
              )
          }
      }
    }.toMap
  }

  /** Refuse to read an upstream MV whose target its recorded state does not acknowledge: a commit after the recorded
    * version that is not proven to leave its rows unchanged, or history that cannot be read in full. Such commits can
    * be a partial refresh, a refresh whose state publication was lost or a write outside OpenIVM, and a consumer that
    * reads them would publish rows the upstream never acknowledged. That holds in either change-feed mode: an
    * intercept-mode consumer reads the upstream's table when it is created, recomputed or joined. Refreshing the
    * upstream first acknowledges, repairs or recomputes them.
    */
  private[commands] def requireAcknowledgedUpstream(spark: SparkSession, viewMeta: String, upstream: MvMetadata): Unit =
    if (!CommandConcurrencyInjection.legacyUpstreamReads)
      MvStateLag.unacknowledged(spark, upstream).foreach { live =>
        throw new IllegalStateException(
          s"Upstream materialized view '${metaName(upstream.name)}' is at Delta version $live, which its recorded " +
            s"version ${upstream.lastVersion} does not acknowledge; refresh it before '$viewMeta'"
        )
      }

  /** Refuse to read a streaming table whose stream cannot resume because its target changed after the stream's last
    * batch, for example by RESTORE TABLE. Consumers of every policy wait: recovering the target from a storage-level
    * copy rewinds its history, and a consumer that read past the copy would miss the rows the stream writes again.
    */
  private[commands] def requireReadableStreamingSources(
      spark: SparkSession,
      reader: String,
      sources: Seq[String]
  ): Unit = {
    // Only the catalog reads are shared. Each source is checked on the log its name reaches now: an upstream proven at
    // its recorded location can still have had its public name bound to another table.
    val registered = registeredSourceLogs(spark, sources)
    sources.distinct.foreach { source =>
      registered
        .get(source)
        .orElse(DeltaTableVersion.deltaLogOption(spark, source))
        .filter(log => StreamingTargetContinuity.owned(log.unsafeVolatileSnapshot))
        .foreach(log => StreamingTargetContinuity.requireReadable(spark, log, log.update(), source, reader))
    }
  }

  /** The Delta logs that `sources` name now, for the names that one session-catalog read per database settles: Delta
    * tables, and public projections whose backing table is registered beside them. Each is the log that
    * [[DeltaTableVersion.deltaLogOption]] finds, without analyzing a projection's often wide output. Every other name
    * is absent, for the caller to resolve on its own. Registrations can change, so never retain the result across a
    * validation or collection boundary.
    */
  private[commands] def registeredSourceLogs(spark: SparkSession, sources: Seq[String]): Map[String, DeltaLog] = {
    val names = sources.distinct.filterNot(_.contains("/")).flatMap { source =>
      Try(spark.sessionState.sqlParser.parseTableIdentifier(source)).toOption
        .filter(id => id.database.nonEmpty && id.catalog.isEmpty)
        .map(source -> _)
    }
    val entries = names
      .map(_._2)
      .groupBy(_.database)
      .values
      .flatMap { ids =>
        try spark.sessionState.catalog.getTablesByName((ids ++ ids.map(dataTableId)).distinct)
        catch { case NonFatal(_) => Nil }
      }
      .filter(_.identifier.catalog.forall(_ == "spark_catalog"))
      .map(entry => entry.identifier.copy(catalog = None) -> entry)
      .toMap
    def deltaLog(entry: CatalogTable): Option[DeltaLog] =
      if (!entry.provider.exists(_.equalsIgnoreCase("delta"))) None
      else Try(DeltaLog.forTable(spark, entry)).toOption.filter(log => Try(log.tableExists).getOrElse(false))
    names.flatMap { case (source, id) =>
      entries
        .get(id)
        .flatMap { entry =>
          if (entry.tableType != CatalogTableType.VIEW) deltaLog(entry)
          else
            // Analyzing a view lists the log of the table it reads. Keep that listing: it shows the caller a commit
            // made since the upstream was validated.
            projectedTable(spark, id, entry)
              .flatMap(entries.get)
              .flatMap(deltaLog)
              .filter(log => Try(log.update()).isSuccess)
        }
        .map(source -> _)
    }.toMap
  }

  /** The table whose rows the registered public projection `view` maps, as Spark resolves its text. The marker alone
    * does not prove the body, so only a plain SELECT from one table counts. While another catalog is current, or one
    * other than Delta's serves the session catalog, its names can be bound elsewhere and only analysis finds them.
    */
  private def projectedTable(spark: SparkSession, name: TableIdentifier, view: CatalogTable): Option[TableIdentifier] =
    Try {
      val catalogs = spark.sessionState.catalogManager
      val current  = catalogs.currentCatalog
      if (
        current.name() != "spark_catalog" || current.getClass != classOf[DeltaCatalog] ||
        name.database.exists(database => catalogs.isCatalogRegistered(database)) ||
        !view.properties.get(MvProjectionSource.CatalogProperty).contains("true")
      ) None
      else
        view.viewText
          .map(text => spark.sessionState.sqlParser.parseQuery(text))
          .collect {
            case Project(_, table: UnresolvedRelation) if table.options.isEmpty && !table.isStreaming =>
              // Inside a view, Spark completes a name with the catalog and namespace the view was created in.
              val parts = table.multipartIdentifier
              if (parts.size == 1) view.viewCatalogAndNamespace ++ parts
              else if (catalogs.isCatalogRegistered(parts.head)) parts
              else view.viewCatalogAndNamespace.take(1) ++ parts
          }
          .collect { case Seq("spark_catalog", database, table) => TableIdentifier(table, Some(database)) }
    }.toOption.flatten

  /** Whether `candidate` authoritatively depends — by its persisted direct
    * managed-MV dependency map — on the upstream MV identified by `upstreamKey`.
    * Used by the ADVANCE cascade to discover downstream consumers by the SAME
    * authoritative map, never by a lexical source-name suffix scan. A candidate
    * with a legacy/corrupt map contributes no downstream key: it cannot refresh at
    * all (its own refresh fails closed), so it can never consume an intermediate
    * commit and needs no advance-time barrier. */
  private[commands] def dependsOnUpstreamKey(candidate: MvMetadata, upstreamKey: String): Boolean =
    readMvDependencyMap(candidate.properties) match {
      case Right(deps) => deps.exists(_.key == upstreamKey)
      case Left(_)     => false
    }

  /** Whether a successfully read catalog proves that no other MV consumes the MV
    * named by `selfKeys` / `shortName`, either lexically through its source
    * tables or through its persisted direct dependency map. A failed catalog read
    * or an unreadable dependency map proves nothing. */
  private[commands] def provenTerminalMv(
      catalog: Option[Seq[MvMetadata]],
      selfKeys: Set[String],
      shortName: String
  ): Boolean =
    catalog.exists { all =>
      all.filterNot(other => selfKeys.contains(metaName(other.name))).forall { other =>
        !other.sourceTables.exists(_.split("\\.").last == shortName) &&
        readMvDependencyMap(other.properties).exists(_.forall(dep => !selfKeys.contains(dep.key)))
      }
    }

  /** Resolve each ADVANCE request identifier by physical Delta identity and map
    * it to the RESOLVED operational alias of the persisted pinned source with the
    * exact same dataPath + metadata.id. External input is never suffix-matched:
    * a request that is not a readable Delta table, or does not match exactly one
    * persisted pinned source, hard-fails before any version is moved.
    *
    * Resolution is a SEQUENCE, not a direct `Map` transform: two textually
    * distinct request identifiers can resolve to the SAME persisted operational
    * source (e.g. two catalog names over one physical Delta table). Keying the
    * result map directly on the resolved alias would silently collapse those
    * into one entry (last-writer-wins, iteration-order dependent) EVEN WHEN the
    * requested versions differ. Instead every ordered request entry is resolved
    * first, then grouped by operational identity; any operational source named by
    * more than one distinct request identifier is rejected -- even if the
    * requested versions are equal -- with a deterministic diagnostic listing the
    * conflicting identifiers, and only a proven-unique set is turned into the
    * operational-source version map.
    */
  def resolveAdvanceRequest(
      spark: SparkSession,
      viewName: TableIdentifier,
      versionsBySource: Map[String, Long],
      persistedPins: Seq[SparkTimeTravelSql.ResolvedSnapshotPin]
  ): Map[String, Long] = {
    // Resolve the ordered request entries (deterministic by request identifier)
    // to `(requestId, version, operationalAlias)`, preserving each distinct
    // request identifier so a physical collapse is caught below instead of
    // silently absorbed by a `Map`.
    val resolved: Seq[(String, Long, String)] =
      versionsBySource.toSeq.sortBy(_._1).map { case (requestId, version) =>
        val physical = deltaPhysicalIdentity(spark, requestId).getOrElse(
          throw pinBindingException(
            viewName,
            s"the ADVANCE request source '$requestId' is not a readable committed Delta table"
          )
        )
        val matches = persistedPins
          .filter(pin =>
            pin.operationalSource.deltaLogDataPath == physical._1 &&
              pin.operationalSource.deltaTableMetadataId == physical._2
          )
          .map(_.operationalSource.alias)
          .distinct
        if (matches.size != 1)
          throw pinBindingException(
            viewName,
            s"the ADVANCE request source '$requestId' resolves to ${matches.size} persisted pinned sources by " +
              "physical Delta identity; expected exactly one"
          )
        (requestId, version, matches.head)
      }

    // Reject any operational source named by more than one distinct request
    // identifier BEFORE keying the map -- regardless of whether the requested
    // versions agree -- so a duplicate can never collapse to a single arbitrary
    // entry. Diagnostics are sorted for determinism.
    resolved.groupBy(_._3).foreach { case (operationalAlias, group) =>
      val conflicting = group.map(_._1).distinct.sorted
      if (conflicting.size > 1)
        throw pinBindingException(
          viewName,
          s"the ADVANCE request identifiers ${conflicting.mkString(", ")} resolve to the same persisted pinned " +
            s"source '$operationalAlias' by physical Delta identity; each pinned source may be advanced by at most " +
            "one request identifier"
        )
    }

    // Uniqueness proven -- safe to key the operational-source version map.
    resolved.map { case (_, version, operationalAlias) => operationalAlias -> version }.toMap
  }

  def telemetrySourceVersions(
      spark: SparkSession,
      sources: Seq[String],
      knownVersions: Map[String, Long]
  ): Seq[OpenIvmTelemetryContract.SourceVersion] =
    telemetrySourceVersionsWith(
      sources,
      knownVersions,
      try
        MvCatalog
          .list(spark)
          .flatMap { meta =>
            Seq(metaName(meta.name), meta.name.table).map { source =>
              OpenIvmTelemetryContract.canonicalRelationKey(source) -> meta.lastVersion
            }
          }
          .toMap
      catch { case _: Throwable => Map.empty[String, Long] },
      source => DeltaTableVersion.latestOption(spark, source)
    )

  private[commands] def telemetrySourceVersionsWith(
      sources: Seq[String],
      knownVersions: Map[String, Long],
      catalogVersions: => Map[String, Long],
      latestVersion: String => Option[Long]
  ): Seq[OpenIvmTelemetryContract.SourceVersion] = {
    val knownByCanonical = knownVersions.map { case (source, version) =>
      OpenIvmTelemetryContract.canonicalRelationKey(source) -> version
    }
    val allKnown =
      try
        sources.forall(source =>
          knownByCanonical.get(OpenIvmTelemetryContract.canonicalRelationKey(source)).exists(_ >= 0L)
        )
      catch { case _: org.openivm.spark.telemetry.OpenIvmTelemetryExportException => false }
    val mvVersionsByCanonical = if (allKnown) Map.empty[String, Long] else catalogVersions
    sources.map { source =>
      val key = OpenIvmTelemetryContract.canonicalRelationKey(source)
      val version = knownByCanonical
        .get(key)
        .orElse(latestVersion(source))
        .orElse(mvVersionsByCanonical.get(key))
        .filter(_ >= 0L)
        .getOrElse(
          throw new IllegalStateException(
            s"OpenIVM telemetry could not resolve a committed version for source relation '$source'"
          )
        )
      OpenIvmTelemetryContract.SourceVersion(source, version, version)
    }
  }

  /** Backtick-quoted SQL identifier, including optional catalog and database. */
  def sqlIdent(id: TableIdentifier): String = {
    val parts = id.catalog.toSeq ++ id.database.toSeq ++ Seq(id.table)
    parts.map(p => s"`${p.replace("`", "``")}`").mkString(".")
  }

  /** Snapshot-pin fields for an `[openivm-mv]` classification line, in one
    * place so CREATE and REFRESH report the contract identically.
    *
    * Every value goes through [[KvLogValue]]: a `TIMESTAMP AS OF '2024-01-01'`
    * clause carries single quotes, and the line's own `key='value'` framing is
    * scanned with `(\w+)='([^']*)'` — an unescaped quote would truncate
    * `time_travel_pins` to its prefix, silently dropping the pinned value a pin
    * audit exists to check. The MV metadata keeps the clause verbatim; only the
    * log rendering is sanitized.
    */
  def pinTelemetryKv(status: String, reason: String, pins: Seq[String]): String =
    KvLogValue.render("time_travel_pin_status", status) +
      KvLogValue.renderIfPresent("time_travel_pin_reason", reason) +
      KvLogValue.renderIfPresent(
        "time_travel_pins",
        Option(pins).getOrElse(Seq.empty).mkString(MvMetadata.TimeTravelPinSeparator)
      )

  def createDataWriteSql(
      location: String,
      clusterClause: String,
      tablePropertiesClause: String,
      querySql: String,
      managedTarget: Option[TableIdentifier] = None
  ): String = {
    createDataDefinitionSql(location, clusterClause, tablePropertiesClause, managedTarget, "") + s"AS $querySql"
  }

  def physicalDataTarget(location: String, managedTarget: Option[TableIdentifier]): String =
    managedTarget.map(sqlIdent).getOrElse(s"delta.`${location.replace("`", "``")}`")

  def createDataDefinitionSql(
      location: String,
      layoutClause: String,
      tablePropertiesClause: String,
      managedTarget: Option[TableIdentifier],
      schemaClause: String
  ): String = {
    val locationClause = managedTarget
      .map(_ => s"LOCATION '${location.replace("'", "\\'")}' ")
      .getOrElse("")
    s"CREATE TABLE ${physicalDataTarget(location, managedTarget)}$schemaClause USING DELTA " +
      s"$layoutClause$tablePropertiesClause$locationClause"
  }

  def fullRefreshReplaceWhereWriterLog(location: String, querySql: String): String = {
    val escapedLocation = location.replace("\\", "\\\\").replace("\"", "\\\"")
    "DataFrameWriter.format(\"delta\").mode(\"overwrite\").option(\"replaceWhere\", \"true\")" +
      ".save(\"" + escapedLocation + "\")\n" +
      s"sourceQuery:\n$querySql"
  }

  def createCatalogRegistrationSql(dataIdent: TableIdentifier, location: String): String =
    s"CREATE TABLE IF NOT EXISTS ${sqlIdent(dataIdent)} USING DELTA " +
      s"LOCATION '${location.replace("'", "\\'")}'"

  val CreateRecoveryWatermarksMarker: String = InterceptLoadEdge.RecoveryMarkerKey
  val InterceptLoadKey: String               = InterceptLoadEdge.LoadKey

  /** The Delta marker alone cannot prove that this load's reverse edges survived a state restore. */
  def interceptLoadProof(query: String, sources: Seq[String], properties: Map[String, String]): String = {
    val cuts = properties.toSeq.filter(_._1.startsWith(MvMetadata.WatermarkKeyPrefix)).sortBy(_._1)
    val fields = Array(
      Array(properties(InterceptLoadKey), query),
      sources.sorted.toArray,
      cuts.flatMap { case (key, value) => Seq(key, value) }.toArray
    )
    RewriteLineage.sha256Utf8(MvDependencyMapJson.writeValueAsString(fields))
  }

  /** The reverse-edge value of this load at `location`. Only a fresh CREATE's load is ever adopted on retry. */
  def interceptLoadEdge(
      query: String,
      sources: Seq[String],
      properties: Map[String, String],
      location: String,
      adoptable: Boolean = true
  ): String =
    InterceptLoadEdge.encode(
      interceptLoadProof(query, sources, properties),
      properties(InterceptLoadKey),
      location,
      sources,
      adoptable
    )

  def renderTableProperties(properties: Map[String, String]): Seq[String] = {
    def quoted(value: String): String = s"'${value.replace("'", "''")}'"
    properties.toSeq
      .sortBy(_._1)
      .map { case (key, value) => s"${quoted(key)} = ${quoted(value)}" }
  }

  def createRecoveryTableProperties(watermarkProperties: Map[String, String]): Seq[String] =
    renderTableProperties(watermarkProperties + (CreateRecoveryWatermarksMarker -> "true"))

  def recoverCreateWatermarkProperties(
      spark: SparkSession,
      location: String,
      reclaimPendingFor: Option[(TableIdentifier, TableIdentifier)] = None
  ): Option[Map[String, String]] =
    if (!DeltaTable.isDeltaTable(spark, location)) None
    else {
      val detail     = DeltaTable.forPath(spark, location).detail().select("id", "properties").head()
      val properties = Option(detail.getAs[Map[String, String]]("properties")).getOrElse(Map.empty)
      properties.get(CreateRecoveryWatermarksMarker) match {
        case Some(value) if value.equalsIgnoreCase("true") =>
          val stateKeys = Set(
            InterceptLoadKey,
            CdfCreateSnapshots.Property,
            ClockedCdf.Property,
            WindowPartitionKeys.SettingsKey,
            WindowPartitionKeys.IncrementalSettingsKey,
            RangeAggregateState.Property,
            DeltaSourcePolicy.Property
          )
          Some(properties.filter { case (key, _) => key.startsWith(MvMetadata.WatermarkKeyPrefix) || stateKeys(key) })
        case Some("pending") =>
          val (name, dataIdent) = reclaimPendingFor.getOrElse {
            throw new IllegalStateException(s"Existing Delta path $location has a pending CREATE; refusing to reuse it")
          }
          reclaimPendingCreate(spark, name, dataIdent, location, detail.getAs[String]("id"))
          None
        case _ =>
          throw new IllegalStateException(
            s"Existing Delta path $location lacks $CreateRecoveryWatermarksMarker; " +
              "refusing to reuse it with unknown CREATE-time watermarks"
          )
      }
    }

  /** Called under the CREATE lock before capturing fresh source watermarks. */
  private def reclaimPendingCreate(
      spark: SparkSession,
      name: TableIdentifier,
      dataIdent: TableIdentifier,
      location: String,
      expectedId: String
  ): Unit = {
    if (!unclaimedCreateData(spark, name, dataIdent, location))
      throw new IllegalStateException(
        s"Cannot establish that pending CREATE data at $location is unclaimed; refusing to remove it"
      )
    removeCreateData(spark, location, expectedId, "pending")
  }

  /** No relation, registration or catalog row claims the CREATE data at `location`. */
  private def unclaimedCreateData(
      spark: SparkSession,
      name: TableIdentifier,
      dataIdent: TableIdentifier,
      location: String
  ): Boolean = {
    val hconf                            = spark.sessionState.newHadoopConf()
    def qualified(p: Path): java.net.URI = p.getFileSystem(hconf).makeQualified(p).toUri.normalize()
    val target                           = qualified(new Path(location))
    val sessionCatalog                   = "spark_catalog"
    val catalog                          = spark.sharedState.externalCatalog
    def hasRegistration = catalog.listDatabases().exists { db =>
      catalog.listTables(db).exists { table =>
        catalog.getTable(db, table).storage.locationUri.exists(uri => qualified(new Path(uri)) == target)
      }
    }
    val claimed =
      !dataIdent.catalog.getOrElse(spark.catalog.currentCatalog()).equalsIgnoreCase(sessionCatalog) ||
        spark.catalog.tableExists(sqlIdent(name)) || spark.catalog.tableExists(sqlIdent(dataIdent)) ||
        MvCatalog.lookupForRelation(spark, name).isDefined ||
        MvCatalog.list(spark).exists(m => qualified(new Path(m.location)) == target) || hasRegistration
    !claimed
  }

  private def removeCreateData(spark: SparkSession, location: String, expectedId: String, marker: String): Unit = {
    val path     = new Path(location)
    val state    = if (marker == "pending") "pending" else "interrupted"
    val metadata = DeltaLog.forTable(spark, path).update().metadata
    if (metadata.id != expectedId || !metadata.configuration.get(CreateRecoveryWatermarksMarker).contains(marker))
      throw new IllegalStateException(s"${state.capitalize} CREATE data at $location changed; refusing to remove it")
    if (!path.getFileSystem(spark.sessionState.newHadoopConf()).delete(path, true))
      throw new java.io.IOException(s"Could not remove $state CREATE data at $location")
    DeltaLog.invalidateCache(spark, path)
  }

  /** Called under the view's CREATE or DROP locks. A retry whose `retryBinding` certifies an interrupted load
    * reuses it, so it is kept. Another declaration, or DROP without a binding, removes the load and its receipt
    * only if the load never reached certification and nothing claims its path. Intercept loads stay: their
    * edges still protect staging for the original declaration.
    */
  def reclaimInterruptedCreate(
      spark: SparkSession,
      name: TableIdentifier,
      dataIdent: TableIdentifier,
      location: String,
      retryBinding: Option[Map[String, String] => String]
  ): Boolean =
    StreamingDependencyWitness.configured(spark) && (deltaIdentityAt(spark, location) match {
      case Some((Some(deltaId), properties))
          if properties.get(CreateRecoveryWatermarksMarker).contains("true") &&
            !properties.contains(InterceptLoadKey) &&
            !retryBinding.exists(binding =>
              StreamingDependencyWitness
                .certifiesMaterializedCreate(spark, location, binding(properties), deltaId, properties)
            ) &&
            StreamingDependencyWitness.uncertifiedMaterializedCreate(spark, location, properties) &&
            unclaimedCreateData(spark, name, dataIdent, location) =>
        removeCreateData(spark, location, deltaId, "true")
        StreamingDependencyWitness.discardMaterializedCreate(spark, location)
        true
      case _ => false
    })

  /** DROP IF EXISTS of a missing view reclaims what an interrupted CREATE of that name left behind. */
  def reclaimInterruptedCreates(spark: SparkSession, name: TableIdentifier): Unit =
    if (StreamingDependencyWitness.configured(spark)) {
      val candidates = for {
        view <- Seq(name, MvCatalog.qualifiedName(spark, name)).distinct
        data <- Seq(view, dataTableId(view))
        location = mvLocation(spark, data)
        if DeltaTable.isDeltaTable(spark, location)
      } yield (view, data, location)
      if (candidates.nonEmpty)
        MvCatalog.withLifecycle(spark, name) {
          candidates.foreach { case (view, data, location) =>
            reclaimInterruptedCreate(spark, view, data, location, None)
          }
        }
    }

  /** The declaration a materialized CREATE receipt binds: name, query, definition identity and managed parents. */
  def materializedCreateBinding(name: TableIdentifier, queryText: String, identity: String, parents: String): String =
    Seq(metaName(name), queryText, identity, parents).map(value => s"${value.length}:$value").mkString

  /** Physical identity of a registered relation, as read back from the catalog. */
  final case class RegisteredRelation(
      provider: Option[String],
      location: Path,
      tableId: Option[String],
      properties: Option[Map[String, String]]
  )

  /** Delta identity (`metadata.id`) and properties at a physical path. */
  def deltaIdentityAt(
      spark: SparkSession,
      path: String
  ): Option[(Option[String], Map[String, String])] =
    try
      DeltaTableVersion.deltaLogOption(spark, path).map { log =>
        val metadata = log.update().metadata
        (Option(metadata.id), metadata.configuration)
      }
    catch { case NonFatal(_) => None }

  /** True when the session catalog stores column names case-exactly, so an MV
    * whose user-authored output has mixed-case columns needs no case-preserving
    * VIEW wrapper.
    *
    * The wrapper exists for metastores that lower-case column identifiers (Hive).
    * A Delta-backed managed lakehouse catalog preserves case verbatim, and there
    * `CREATE OR REPLACE VIEW` cannot even express the catalog's own multi-part
    * identifier — Spark folds it into `spark_catalog`.`default`.`<whole name>`
    * and then fails TABLE_OR_VIEW_ALREADY_EXISTS — so the wrapper is both
    * unnecessary and unbuildable. Off by default: only a deployment that knows
    * its catalog is case-exact opts in via
    * `spark.openivm.catalogPreservesColumnCase=true`. */
  def catalogPreservesColumnCase(spark: SparkSession): Boolean =
    spark.conf
      .getOption("spark.openivm.catalogPreservesColumnCase")
      .exists(_.trim.equalsIgnoreCase("true"))

  /** True when `ident` resolves to a relation whose physical path is exactly
    * `location` — used to prove ownership before reaping a registration. */
  def registrationResolvesTo(
      spark: SparkSession,
      ident: TableIdentifier,
      location: String
  ): Boolean =
    try {
      def normalize(path: Path): java.net.URI = {
        val hconf = spark.sparkContext.hadoopConfiguration
        path.getFileSystem(hconf).makeQualified(path).toUri.normalize()
      }
      val registered =
        try Some(new Path(spark.sessionState.catalog.getTableMetadata(ident).location))
        catch {
          case NonFatal(_) =>
            DeltaTableVersion.registeredDeltaLogOption(spark, sqlIdent(ident)).map(_.dataPath)
        }
      registered.exists(path => normalize(path) == normalize(new Path(location)))
    } catch { case NonFatal(_) => false }

  def validateCatalogRegistration(
      spark: SparkSession,
      dataIdent: TableIdentifier,
      expectedLocation: String,
      requireExists: Boolean,
      expectedTableId: Option[String] = None
  ): Boolean = {
    // The registered data table's physical identity, or None when it does not
    // exist. The primary probe is the job-free V1 SessionCatalog metastore read
    // used against a local Hive metastore — it must not submit a Spark job
    // (catalog publication runs inside a serialized admission window).
    //
    // A managed Fabric Spark lakehouse routes that V1 probe through its OneLake
    // external catalog, which rejects a bare `schema.table` identifier as a
    // single-part namespace ("Missing namespace parts in non-system context").
    // When the V1 probe is unusable, resolve the registered Delta relation
    // through the analyzer / current catalog. Read identity directly from its
    // log metadata: DESCRIBE DETAIL also computes file statistics and submits
    // Spark jobs inside the publication admission window.
    val ident = sqlIdent(dataIdent)

    def qualified(path: Path): java.net.URI = {
      val hconf = spark.sparkContext.hadoopConfiguration
      path.getFileSystem(hconf).makeQualified(path).toUri.normalize()
    }

    // Outer None => the V1 probe is unusable here (Fabric); fall back.
    // Inner None => the V1 probe ran and the table does not exist.
    def viaSessionCatalog: Option[Option[RegisteredRelation]] =
      try {
        val catalog = spark.sessionState.catalog
        def read = {
          val m = catalog.getTableMetadata(dataIdent)
          Some(RegisteredRelation(m.provider, new Path(m.location), None, None))
        }
        if (requireExists) Some(read)
        else if (!catalog.tableExists(dataIdent)) Some(None)
        else Some(read)
      } catch {
        case _: NoSuchTableException | _: NoSuchDatabaseException => Some(None)
        case NonFatal(_)                                          => None
      }

    def viaAnalyzer: Option[RegisteredRelation] =
      DeltaTableVersion.registeredDeltaLogOption(spark, ident).map { log =>
        val metadata = log.update().metadata
        RegisteredRelation(
          Some("delta"),
          log.dataPath,
          Option(metadata.id),
          Some(metadata.configuration)
        )
      }

    val found: Option[RegisteredRelation] = viaSessionCatalog.getOrElse(viaAnalyzer)

    found match {
      case None =>
        if (requireExists)
          throw new IllegalStateException(
            s"Catalog registration did not create $ident"
          )
        false
      case Some(relation) =>
        // A relation already carries this name. Accept it ONLY when it is
        // provably the exact physical backing this operation intended (or just
        // wrote); anything else — a different path, a different Delta table id,
        // a non-Delta relation, or a foreign same-named table — still fails
        // closed exactly as before. `CREATE TABLE IF NOT EXISTS` is therefore
        // idempotent for our own backing and for nothing else.
        val providerOk = relation.provider.exists(_.equalsIgnoreCase("delta"))
        val actualPath = qualified(relation.location)
        val pathOk     = actualPath == qualified(new Path(expectedLocation))
        // Read Delta identity/ownership only when the cheap probe did not carry
        // it, and only for a relation that already matched name+provider+path.
        lazy val deltaIdentity: Option[(Option[String], Map[String, String])] =
          if (relation.tableId.isDefined && relation.properties.isDefined)
            Some((relation.tableId, relation.properties.get))
          else deltaIdentityAt(spark, actualPath.toString)
        val idOk = expectedTableId match {
          case Some(expected) =>
            // Post-registration: the relation must be the very table we wrote.
            providerOk && pathOk && deltaIdentity.exists(_._1.contains(expected))
          case None => true
        }
        // Adopting a pre-existing registration requires proof that OpenIVM
        // created it (its CREATE-time marker), so a foreign table that merely
        // happens to sit at this name and path is never silently reused.
        val ownedOk =
          if (expectedTableId.isDefined) true
          else if (!providerOk || !pathOk) false
          else
            deltaIdentity.exists { case (_, props) =>
              props.get(CreateRecoveryWatermarksMarker).exists(_.equalsIgnoreCase("true"))
            }
        if (!providerOk || !pathOk || !idOk || !ownedOk)
          throw new AnalysisException(
            "TABLE_OR_VIEW_ALREADY_EXISTS",
            Map("relationName" -> ident)
          )
        true
    }
  }

  /** Physical path for the MV's Delta table.
    *
    * By default this is `<warehouse>/_ivm/views/<db>/<table>`, an openivm-owned
    * area that keeps MV data out of the user table namespace on a Hive
    * metastore. A managed Fabric Spark lakehouse, however, forces every catalog
    * table into its managed `Tables/<schema>/<name>` area and silently ignores a
    * `LOCATION` that points elsewhere — so an MV registered against
    * `_ivm/views/...` ends up with its catalog entry at `Tables/...` and its
    * data written to `_ivm/views/...`, which never reconcile. When
    * `spark.openivm.managedTablesRoot` is set (to the lakehouse `Tables` ABFSS
    * root) the MV's Delta path IS its managed catalog location, so the path
    * write, the named registration and the catalog probe all agree. */
  def mvLocation(spark: SparkSession, id: TableIdentifier): String = {
    val segment = id.database.fold(id.table)(db => s"$db/${id.table}")
    spark.conf
      .getOption("spark.openivm.managedTablesRoot")
      .map(_.trim)
      .filter(_.nonEmpty) match {
      case Some(root) => s"${root.stripSuffix("/")}/$segment"
      case None =>
        val warehouse = spark.conf.get("spark.sql.warehouse.dir").stripSuffix("/")
        s"$warehouse/_ivm/views/$segment"
    }
  }

  /** Resolved simple-column window partition key for liquid-clustering
    * WINDOW_PARTITION MV data tables. Skips safely when any window PARTITION BY
    * expression is not a plain output column, when windows use different keys,
    * or when the key is not projected by the MV data table.
    */
  def resolvedWindowPartitionColumns(plan: LogicalPlan): Option[Seq[String]] = {
    val windowPartSpecs = plan.collect { case node =>
      node.expressions.flatMap(_.collect { case w: WindowExpression => w.windowSpec.partitionSpec })
    }.flatten
    if (windowPartSpecs.isEmpty) return None

    val parsedSpecs = windowPartSpecs.map { spec =>
      spec.map {
        case a: AttributeReference => Some(a.name)
        case _                     => None
      }
    }
    if (parsedSpecs.exists(parts => parts.isEmpty || parts.exists(_.isEmpty))) return None

    val keys     = parsedSpecs.map(_.flatten)
    val firstKey = keys.head
    val sameKey = keys.forall { key =>
      key.map(_.toLowerCase(java.util.Locale.ROOT)) == firstKey.map(_.toLowerCase(java.util.Locale.ROOT))
    }
    if (!sameKey) return None

    val outputCols = plan.output.map(_.name.toLowerCase(java.util.Locale.ROOT)).toSet
    if (firstKey.forall(c => outputCols.contains(c.toLowerCase(java.util.Locale.ROOT)))) Some(firstKey) else None
  }

  /**
   * Best-effort cleanup of a stale, non-Delta MV location before CREATE.
   *
   * Background: `CREATE TABLE ... USING DELTA LOCATION '<path>'` fails with
   * `DELTA_CREATE_TABLE_WITH_NON_EMPTY_LOCATION` when `<path>` already
   * contains files but lacks a `_delta_log/` subdirectory. This happens
   * when a previous CREATE attempt aborted mid-flight (e.g. driver OOM
   * during the initial-load CTAS write, leaving Parquet files behind but
   * no Delta log). Dbt then retries the CREATE for many minutes (24
   * retries × 60s) and every retry hits the same error because the dir
   * is still non-empty.
   *
   * mvLocation is always under `<warehouse>/_ivm/views/`, which is an
   * openivm-managed namespace, so it is safe to wipe any stray files
   * that pre-date a Delta commit. If the dir has `_delta_log/` we leave
   * it alone — that's a legitimate Delta table and Delta's own
   * idempotency takes over.
   */
  def cleanupStaleMvLocation(spark: SparkSession, location: String): Unit = {
    try {
      val path  = new Path(location)
      val hconf = spark.sparkContext.hadoopConfiguration
      val fs    = path.getFileSystem(hconf)
      if (!fs.exists(path)) return
      val deltaLog = new Path(path, "_delta_log")
      if (fs.exists(deltaLog)) return
      val children = fs.listStatus(path)
      if (children == null || children.isEmpty) return
      fs.delete(path, true)
    } catch {
      case _: Throwable => ()
    }
  }

  /** The metastore entry registered as `ident`, read without resolving the relation, or None when nothing is.
    *
    * A managed lakehouse (Fabric) registers every table folder that holds a `_delta_log`; while that log holds no
    * commit, resolving the name fails and only this read sees the entry. The lakehouse keys its metastore by the
    * namespace name `spark.catalog.getDatabase` reports, which elsewhere is the plain database name.
    */
  def registeredCatalogEntry(spark: SparkSession, ident: TableIdentifier): Option[CatalogTable] = {
    val namespace = (ident.catalog.toSeq ++ ident.database.toSeq).map(part => s"`${part.replace("`", "``")}`")
    val database  = if (namespace.isEmpty) None else Some(spark.catalog.getDatabase(namespace.mkString(".")).name)
    try Some(spark.sessionState.catalog.getTableMetadata(TableIdentifier(ident.table, database)))
    catch { case _: NoSuchTableException => None }
  }

  /** Clears what a CREATE cancelled before its first Delta commit left at `location`, the storage of the view's
    * backing table `dataIdent`.
    *
    * A managed lakehouse registers any table folder that holds a `_delta_log`, so a CREATE cancelled before its first
    * commit leaves `dataIdent` registered over a log without a commit, next to whatever the lakehouse derives from it
    * (OneLake writes a failed table format conversion under `metadata/`). Reading that table fails, and so would every
    * later CREATE of the view. Nothing there was committed, published or readable, so the location is removed, and
    * the registration is dropped when it is a Delta table at exactly `location`. A log that holds any file (a commit,
    * a checkpoint or a staged commit), a catalog row that uses the location, another relation registered under
    * `dataIdent` or the view's own name keeps everything. Call it under the view's CREATE locks, for a CREATE that
    * found neither a catalog row nor a public relation.
    *
    * @return the dropped registration, or `location` when nothing was registered there
    */
  def reclaimUncommittedCreate(
      spark: SparkSession,
      name: TableIdentifier,
      dataIdent: TableIdentifier,
      location: String
  ): Option[String] = {
    val conf                             = spark.sessionState.newHadoopConf()
    val path                             = new Path(location)
    val fs                               = path.getFileSystem(conf)
    val log                              = new Path(path, "_delta_log")
    def qualified(p: Path): java.net.URI = p.getFileSystem(conf).makeQualified(p).toUri.normalize()
    // Lists each directory itself: a lakehouse's recursive listing can omit folders.
    def holdsFile(dir: Path): Boolean =
      fs.listStatus(dir).exists(status => !status.isDirectory || holdsFile(status.getPath))
    if (
      dataIdent == name || !fs.exists(log) || holdsFile(log) ||
      MvCatalog.list(spark).exists(meta => qualified(new Path(meta.location)) == qualified(path))
    ) return None
    // An unreadable catalog drops nothing; removing the folder alone deregisters it in a lakehouse.
    val registered = Try(registeredCatalogEntry(spark, dataIdent)).getOrElse(None)
    val ours = registered.forall { entry =>
      entry.tableType != CatalogTableType.VIEW && entry.provider.exists(_.equalsIgnoreCase("delta")) &&
      qualified(new Path(entry.location)) == qualified(path)
    }
    if (!ours) return None
    registered.foreach(_ => spark.sql(s"DROP TABLE IF EXISTS ${sqlIdent(dataIdent)}"))
    if (fs.exists(path) && !(fs.exists(log) && holdsFile(log)) && !fs.delete(path, true) && fs.exists(path))
      throw new java.io.IOException(s"Could not remove $location, which an interrupted CREATE left without a commit")
    DeltaLog.invalidateCache(spark, path)
    Some(registered.fold(location)(_ => sqlIdent(dataIdent)))
  }

  def cleanupFailedCreatePublicView(
      spark: SparkSession,
      name: TableIdentifier,
      ownedPublicView: Option[CatalogTable]
  ): Unit =
    ownedPublicView.foreach { expected =>
      try {
        if (MvCatalog.lookupForRelation(spark, name).isEmpty) {
          val current = spark.table(sqlIdent(name)).queryExecution.analyzed.collectFirst { case view: View =>
            view.desc
          }
          if (current.contains(expected))
            spark.sql(s"DROP VIEW IF EXISTS ${sqlIdent(name)}")
        }
      } catch { case _: Throwable => () }
    }

  def cleanupFailedCreateArtifacts(
      spark: SparkSession,
      name: TableIdentifier,
      dataIdent: TableIdentifier,
      location: String,
      ownedDataTableId: Option[String] = None
  ): Unit = {
    val catalog = spark.sessionState.catalog
    val namedRegistrationPublished =
      try catalog.tableExists(dataIdent)
      catch {
        case _: Throwable => true
      }
    val mvMetadataPublished =
      try MvCatalog.lookupForRelation(spark, name).nonEmpty
      catch {
        case _: Throwable => true
      }

    // A registration under this name normally means the CREATE partially
    // succeeded and must not be touched. But a managed catalog (Fabric) can
    // publish the backing relation itself while this operation still failed, so
    // bailing unconditionally strands the exact artifact this operation owns and
    // poisons every dbt retry. Reap it only when it is provably ours: a Delta
    // relation at exactly the path we wrote, carrying OpenIVM's CREATE-time
    // marker and — when known — the very Delta metadata.id we just committed. A
    // foreign same-named table never satisfies this and is never dropped.
    val registrationIsOperationOwned =
      namedRegistrationPublished && !mvMetadataPublished && {
        deltaIdentityAt(spark, location).exists { case (actualId, props) =>
          val ownedMarker =
            props.get(CreateRecoveryWatermarksMarker).exists(_.equalsIgnoreCase("true")) ||
              (ownedDataTableId.isDefined && props.get(CreateRecoveryWatermarksMarker).contains("pending"))
          val idMatches = ownedDataTableId.forall(expected => actualId.contains(expected))
          ownedMarker && idMatches && registrationResolvesTo(spark, dataIdent, location)
        }
      }

    if (registrationIsOperationOwned) {
      try spark.sql(s"DROP TABLE IF EXISTS ${sqlIdent(dataIdent)}")
      catch { case _: Throwable => () }
      try {
        val path = new Path(location)
        val fs   = path.getFileSystem(spark.sparkContext.hadoopConfiguration)
        if (fs.exists(path)) fs.delete(path, true)
      } catch { case _: Throwable => () }
    } else if (namedRegistrationPublished || mvMetadataPublished) return

    val mvQual      = metaName(name)
    val mvShort     = name.identifier
    val propagation = ChangePropagationFactory.forSession(spark)

    try MvCatalog.remove(spark, name)
    catch { case _: Throwable => () }

    try propagation.removeForBaseTable(spark, mvQual)
    catch { case _: Throwable => () }
    if (mvShort != mvQual) {
      try propagation.removeForBaseTable(spark, mvShort)
      catch { case _: Throwable => () }
    }

    try CdfWatermarkCatalog.removeForView(spark, mvQual)
    catch { case _: Throwable => () }
    if (mvShort != mvQual) {
      try CdfWatermarkCatalog.removeForView(spark, mvShort)
      catch { case _: Throwable => () }
    }
    try CdfWatermarkCatalog.removeForBaseTable(spark, mvQual)
    catch { case _: Throwable => () }
    if (mvShort != mvQual) {
      try CdfWatermarkCatalog.removeForBaseTable(spark, mvShort)
      catch { case _: Throwable => () }
    }

    val warehouse       = spark.conf.get("spark.sql.warehouse.dir").stripSuffix("/")
    val safeMvName      = viewDeltaNamespace(name)
    val viewDeltaNsPath = new Path(s"$warehouse/_ivm/view_deltas/$safeMvName")
    try {
      val vdFs = viewDeltaNsPath.getFileSystem(spark.sessionState.newHadoopConf())
      if (vdFs.exists(viewDeltaNsPath)) vdFs.delete(viewDeltaNsPath, /* recursive = */ true)
    } catch { case _: Throwable => () }

    try {
      val hadoopPath = new Path(location)
      val fs         = hadoopPath.getFileSystem(spark.sessionState.newHadoopConf())
      if (fs.exists(hadoopPath)) fs.delete(hadoopPath, /* recursive = */ true)
    } catch { case _: Throwable => () }
  }

  def isCtasCleanupMissingTarget(error: Throwable, targetFragments: String*): Boolean =
    error match {
      case e: AnalysisException =>
        val message = Option(e.getMessage).getOrElse("")
        SparkCommandCompat.errorCondition(e).contains("TABLE_OR_VIEW_NOT_FOUND") &&
        targetFragments.exists(message.contains) &&
        message.contains("To tolerate the error on drop")
      case _ => false
    }

  /**
   * Analyze `querySql` in the current session and return
   * (qualifiedNames, qualifiedSchemas, compileSchemas, shortToQualMap).
   *
   * qualifiedNames go into MvMetadata.sourceTables and the fingerprint.
   * shortNames go into CompileRequest.sources so DuckDB can resolve them
   * against the view body (which uses unqualified table references).
   * The shortToQual map lets the compiler bridge rewrite emitted SQL that
   * references DuckDB's `memory.main.<short>` qualifier back to the Spark
   * fully-qualified table name.
   */
  def collectSourceSchemas(
      spark: SparkSession,
      querySql: String
  ): (Seq[String], Map[String, StructType], Map[String, StructType], Map[String, String]) =
    collectSourceSchemas(spark.sql(querySql).queryExecution.analyzed)

  def collectSourceSchemas(
      analyzed: LogicalPlan
  ): (Seq[String], Map[String, StructType], Map[String, StructType], Map[String, String]) = {
    // Extract (qualifiedName, shortName, schema) tuples from the already-analyzed
    // relation nodes. Re-querying spark.table for every source duplicates catalog
    // resolution and becomes a severe metastore bottleneck across concurrent drivers.
    def collectAllSources(plan: LogicalPlan): Seq[(String, String, StructType)] =
      plan match {
        case view: View if MvProjectionSource.isProjection(view) =>
          // Keep the public MV alias and schema as the compiler/change-feed
          // source; descending into its backing table loses the query's name
          // and leaks maintenance state into downstream source contracts.
          val id        = view.desc.identifier
          val qualified = id.database.fold(id.table)(db => s"$db.${id.table}")
          Seq((qualified, id.table, view.schema))
        case r: LogicalRelation if r.catalogTable.isDefined =>
          val id        = r.catalogTable.get.identifier
          val qualified = id.database.fold(id.table)(db => s"$db.${id.table}")
          Seq((qualified, id.table, r.schema))
        case r: DataSourceV2Relation if r.identifier.isDefined =>
          val ident     = r.identifier.get
          val ns        = ident.namespace()
          val short     = ident.name()
          val qualified = if (ns.nonEmpty) (ns :+ short).mkString(".") else short
          Seq((qualified, short, r.schema))
        case other =>
          val subqueries = other.expressions.flatMap(_.collect { case s: SubqueryExpression => s.plan })
          (other.children ++ subqueries).flatMap(collectAllSources).distinct
      }

    val sources = collectAllSources(analyzed)

    val qualNames = sources.map(_._1).distinct
    val qualSchemas: Map[String, StructType] =
      sources.map { case (qualified, _, schema) => qualified -> schema }.toMap
    val compileSchemas: Map[String, StructType] =
      sources.map { case (qualified, short, _) => short -> qualSchemas(qualified) }.toMap
    val shortToQual: Map[String, String] =
      sources.map { case (qualified, short, _) => short -> qualified }.toMap
    (qualNames, qualSchemas, compileSchemas, shortToQual)
  }

  // The native compiler and openivm_delta_<table> share a case-insensitive, unqualified namespace.
  def requireDistinctCdfSourceNames(
      spark: SparkSession,
      sources: Seq[String],
      usesCompiler: => Boolean = true
  ): Unit =
    if (sources.size > 1 && FeatureGate.changeFeedMode(spark) == ChangeFeedMode.Cdf) {
      val conflicts = sources.distinct
        .groupBy(_.split("\\.").last.toLowerCase(java.util.Locale.ROOT))
        .valuesIterator
        .filter(_.size > 1)
        .flatten
        .toSeq
        .sorted
      if (conflicts.nonEmpty && usesCompiler)
        throw new AnalysisException(
          "_LEGACY_ERROR_TEMP_2273",
          Map(
            "message" -> ("Incremental CDF refresh requires distinct source table names across schemas. " +
              s"Sources with duplicate short names: ${conflicts.mkString(", ")}. " +
              "Rename the conflicting tables; SQL aliases do not change the generated feed names.")
          )
        )
    }

  /** Extract the GROUP BY key column names from an analyzed LogicalPlan. */
  def extractGroupKeys(analyzed: LogicalPlan): Seq[String] =
    analyzed
      .collect { case agg: Aggregate => agg }
      .headOption
      .map(_.groupingExpressions.collect { case ne: NamedExpression => ne.name })
      .getOrElse(Nil)

  final case class TopKViewSpec(detected: Boolean, suffixSql: Option[String])

  /** Extracts a top-level Top-K wrapper (`ORDER BY … [LIMIT k] [OFFSET m]`) from
    * the user-supplied view body.
    *
    * Parses `querySql` with Spark's unresolved parser and inspects the root of
    * the resulting [[LogicalPlan]].  We look for any combination of
    * [[GlobalLimit]], [[LocalLimit]], [[Sort]], [[Offset]], or [[Tail]] at the
    * top of the plan — a Top-K view always presents at least one of these as
    * the outermost operator (e.g. `GlobalLimit -> LocalLimit -> Sort -> …` for
    * `ORDER BY … LIMIT k`; `Offset -> GlobalLimit -> LocalLimit -> Sort -> …`
    * for `ORDER BY … LIMIT k OFFSET m`).
    *
    * `Tail` is detected but intentionally not translated: unlike LIMIT/OFFSET,
    * its ordering semantics cannot be reconstructed as a SQL suffix without
    * inspecting the child ordering. Such a query remains a full refresh.
    */
  def extractTopKViewSpec(spark: SparkSession, querySql: String): TopKViewSpec = {
    try {
      val parsed = spark.sessionState.sqlParser.parsePlan(querySql)
      if (SparkExpressionPrepass.withoutTopLevelLocalSort(querySql, parsed) != querySql)
        return TopKViewSpec(detected = false, suffixSql = None)

      var detected           = false
      var unsupportedWrapper = false
      var orderBy            = Option.empty[String]
      var limit              = Option.empty[String]
      var offset             = Option.empty[String]

      def peel(plan: LogicalPlan): Unit = plan match {
        case GlobalLimit(expr, child) =>
          detected = true
          if (limit.isEmpty) limit = Some(expr.sql)
          peel(child)
        case LocalLimit(expr, child) =>
          detected = true
          if (limit.isEmpty) limit = Some(expr.sql)
          peel(child)
        case Offset(expr, child) =>
          detected = true
          if (offset.isEmpty) offset = Some(expr.sql)
          peel(child)
        case sort: Sort =>
          detected = true
          if (!sort.global) unsupportedWrapper = true
          else if (orderBy.isEmpty) orderBy = Some(sort.order.map(_.sql).mkString(", "))
          peel(sort.child)
        case _: Tail =>
          detected = true
          unsupportedWrapper = true
        case _ => ()
      }

      peel(parsed)
      val suffix =
        if (!detected || unsupportedWrapper) None
        else {
          val parts = Seq(
            orderBy.map(sql => s"ORDER BY $sql"),
            limit.map(sql => s"LIMIT $sql"),
            offset.map(sql => s"OFFSET $sql")
          ).flatten
          if (parts.nonEmpty) Some(parts.mkString(" ")) else None
        }
      TopKViewSpec(detected, suffix)
    } catch { case NonFatal(_) => TopKViewSpec(detected = false, suffixSql = None) }
  }

  def restoreSparkInitialLoad(
      compiled: CompiledRefresh,
      bridge: => SparkExpressionPrepass.Prepared,
      request: => CompileRequest
  ): String =
    if (compiled.initialLoadSql.isEmpty) ""
    else {
      val translated = org.openivm.spark.compiler.LptsSparkDialect.translate(compiled.initialLoadSql)
      val markers    = bridge.markers
      markers.resetSeen()
      try {
        val restored = markers.restore(translated)
        markers.requireAllSeen(
          excludePublicationHaving = publishesHaving(compiled.refreshType, bridge.hasPublicationHaving)
        )
        OpenIvmCompiler.reattachBareInitialLoadSources(restored, request)
      } finally markers.resetSeen()
    }

  /** Verify that the extracted suffix resolves against the compiler's unlimited
    * inner result. Spark SQL permits ordering a query by a non-projected source
    * column, but that column is unavailable to the outer backing-table VIEW.
    * The analyzer probe is schema-only and launches no Spark job.
    */
  def validateTopKViewSpec(
      spark: SparkSession,
      spec: TopKViewSpec,
      sparkInitialLoadSql: => String,
      userOutputColumns: Seq[String]
  ): TopKViewSpec =
    spec.suffixSql match {
      case None => spec
      case Some(suffix) =>
        val inner = sparkInitialLoadSql
        if (inner.isEmpty) return spec.copy(suffixSql = None)
        val cols = userOutputColumns.map(c => s"`${c.replace("`", "``")}`").mkString(", ")
        try {
          spark.sql(s"SELECT $cols FROM ($inner) __openivm_topk_preview $suffix").queryExecution.analyzed
          spec
        } catch { case NonFatal(_) => spec.copy(suffixSql = None) }
    }

  /** Returns the alias of the view aggregate's first unfiltered, non-DISTINCT
    * `COUNT(*)` or `COUNT(<non-null literal>)` (e.g. `cnt` from `COUNT(*) AS cnt`).
    * That column counts every row of its group, so the incremental-refresh
    * post-pass DELETE can use it to remove groups whose rows have all been
    * retracted. A FILTERed count or `COUNT(NULL)` is 0 for some groups that
    * still have rows, so it never qualifies.
    */
  def extractCountStarAlias(analyzed: LogicalPlan): Option[String] = {
    import org.apache.spark.sql.catalyst.expressions.Alias
    import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, Count}
    analyzed.collect { case agg: Aggregate => agg }.headOption.flatMap { agg =>
      agg.aggregateExpressions.collectFirst {
        case Alias(AggregateExpression(c: Count, _, false, None, _), alias) if isCountStar(c) => alias
      }
    }
  }

  private def isCountStar(c: org.apache.spark.sql.catalyst.expressions.aggregate.Count): Boolean = {
    import org.apache.spark.sql.catalyst.expressions.Literal
    c.children.forall {
      case literal: Literal => literal.value != null
      case _                => false
    }
  }

  /** Sibling Delta table name for a materialized view whose user-facing object
    * is a Spark VIEW. The data table stores the complete incremental state: all
    * groups before HAVING and the unlimited inner result for Top-K.
    *
    * Convention: `<table>__ivm_data` in the same database. Stays in lock-step
    * between CREATE / REFRESH / DROP so the three commands address the same
    * Delta table.
    */
  def dataTableId(id: TableIdentifier): TableIdentifier =
    id.copy(table = id.table + "__ivm_data")

  def publishesHaving(refreshType: Int, groupHaving: => Boolean): Boolean =
    refreshType == RefreshTypeCode.AggregateHaving ||
      (refreshType == RefreshTypeCode.GroupRecompute && groupHaving)

  val GroupHavingUnboundReason = "group_having_unbound"

  /** A FULL_REFRESH verdict's reason, naming the HAVING the backing table cannot evaluate when that is the cause. */
  def classificationReason(classification: EffectiveClassification, unboundGroupHaving: Option[String]): String =
    unboundGroupHaving
      .filter(_ => classification.reason == GroupHavingUnboundReason)
      .fold(classification.reason)(detail => s"${classification.reason}: $detail")

  /** The HAVING that the public view applies over the backing table: `Right(None)` when there is none, the predicate
    * over backing-table columns, or `Left(cause)` when a GROUP_RECOMPUTE backing table cannot evaluate it.
    * [[classifyEffectiveRefreshType]] recomputes such a view in full.
    */
  def publicationHavingPredicate(
      spark: SparkSession,
      refreshType: Int,
      bridge: => SparkExpressionPrepass.Prepared,
      analyzed: LogicalPlan,
      sparkInitialLoadSql: => String
  ): Either[String, Option[String]] = {
    if (!publishesHaving(refreshType, bridge.hasPublicationHaving)) return Right(None)
    if (refreshType == RefreshTypeCode.AggregateHaving) return Right(extractHavingPredicateSql(analyzed))

    // GROUP_RECOMPUTE also backs queries without HAVING. Only the outer clause is
    // stripped by the compiler; never lift a filter from a CTE or nested aggregate.
    def outer(plan: LogicalPlan): Option[(Expression, Aggregate)] = plan match {
      case Filter(condition, aggregate: Aggregate) =>
        Some(SparkExpressionCompat.normalizeHavingCondition(condition) -> aggregate)
      case w: WithCTE     => outer(w.plan)
      case s: Sort        => outer(s.child)
      case d: Distinct    => outer(d.child)
      case l: GlobalLimit => outer(l.child)
      case l: LocalLimit  => outer(l.child)
      case o: Offset      => outer(o.child)
      case p: Project     => outer(p.child)
      case _              => None
    }
    // Inlined, a CTE's columns trace back to its source tables. The HAVING keeps its attributes.
    val inlined = Try(InlineCTE(alwaysInline = true)(analyzed)).getOrElse(analyzed)
    outer(inlined) match {
      case None => Left("its HAVING does not filter the outer aggregate. Use REFRESH POLICY FULL")
      case Some((condition, _)) if SubqueryExpression.hasSubquery(condition) =>
        Left("its HAVING contains a subquery. Use REFRESH POLICY FULL")
      case Some((condition, aggregate)) =>
        val omitted = condition.references.filterNot(analyzed.outputSet.contains).toSeq
        val stored =
          if (omitted.isEmpty) Map.empty[ExprId, String]
          else storedHavingColumns(spark, aggregate, omitted, sparkInitialLoadSql)
        val unbound = omitted.filterNot(reference => stored.contains(reference.exprId))
        if (unbound.isEmpty) {
          val predicate = condition.transform {
            case a: Attribute if stored.contains(a.exprId) => AttributeReference(stored(a.exprId), a.dataType)()
            case a: Attribute                              => a.withQualifier(Nil)
          }.sql
          // Resolve the rendered filter against the actual backing schema before any write.
          val preview = spark.sql(s"SELECT * FROM ($sparkInitialLoadSql) __openivm_having_preview WHERE ($predicate)")
          require(havingPredicateIsSafe(predicate, preview.schema.fieldNames.toSet), "Unsafe GROUP_RECOMPUTE HAVING")
          Right(Some(predicate))
        } else {
          val used = unbound.map { reference =>
            aggregate.aggregateExpressions
              .collectFirst { case alias: Alias if alias.exprId == reference.exprId => alias.child }
              .getOrElse(reference)
              .transform { case a: Attribute => a.withQualifier(Nil) }
              .sql
          }
          Left(
            s"its HAVING uses ${used.mkString(", ")}, which neither the SELECT list nor the stored groups include. " +
              s"Project ${if (used.size == 1) "it" else "them"} in the SELECT list, or use REFRESH POLICY FULL"
          )
        }
    }
  }

  /** The backing-table column of each aggregate or grouping key in `omitted`, which the HAVING above `aggregate` uses
    * but the SELECT list leaves out. The compiler stores such a value as an extra column of the outer aggregate, for
    * example `openivm_having_0`. A column binds only when it computes the same expression over the same source columns.
    * Each source column becomes one placeholder per Delta table and ordinal, so plans from separate analyses compare.
    * A plan that reads one table twice could match the wrong read, so then nothing binds.
    */
  private def storedHavingColumns(
      spark: SparkSession,
      aggregate: Aggregate,
      omitted: Seq[Attribute],
      sparkInitialLoadSql: String
  ): Map[ExprId, String] = {
    val placeholders = scala.collection.mutable.Map.empty[(String, Int), ExprId]
    var ambiguous    = false
    def substitute(named: NamedExpression, columns: Map[ExprId, Expression]): Option[Expression] = {
      val expression = named match {
        case alias: Alias => alias.child
        case other        => other
      }
      if (!expression.references.forall(a => columns.contains(a.exprId))) None
      else Some(expression.transformUp { case a: Attribute if columns.contains(a.exprId) => columns(a.exprId) })
    }
    def lineage(plan: LogicalPlan, tables: scala.collection.mutable.Set[String]): Map[ExprId, Expression] = {
      def expand(list: Seq[NamedExpression], child: LogicalPlan): Map[ExprId, Expression] = {
        val columns = lineage(child, tables)
        list.flatMap(named => substitute(named, columns).map(named.exprId -> _)).toMap
      }
      plan match {
        case relation @ (_: LogicalRelation | _: DataSourceV2Relation) =>
          relationDeltaLogs(relation) match {
            case Seq(Some(log)) =>
              val table = normalizeDeltaPath(log.dataPath)
              if (!tables.add(table)) ambiguous = true
              relation.output.zipWithIndex.map { case (column, ordinal) =>
                val placeholder = placeholders.getOrElseUpdate(table -> ordinal, NamedExpression.newExprId)
                column.exprId -> (AttributeReference("source", column.dataType)(placeholder): Expression)
              }.toMap
            case _ => Map.empty
          }
        case project: Project   => expand(project.projectList, project.child)
        case grouped: Aggregate => expand(grouped.aggregateExpressions, grouped.child)
        case join: Join         => lineage(join.left, tables) ++ lineage(join.right, tables)
        case _: Filter | _: Sort | _: SubqueryAlias | _: Distinct | _: View => lineage(plan.children.head, tables)
        case _                                                              => Map.empty
      }
    }
    val sources = lineage(aggregate.child, scala.collection.mutable.Set.empty[String])
    val wanted = omitted.flatMap { reference =>
      aggregate.aggregateExpressions
        .find(_.exprId == reference.exprId)
        .flatMap(substitute(_, sources))
        .map(reference.exprId -> _.canonicalized)
    }
    val analyzed = spark.sql(sparkInitialLoadSql).queryExecution.analyzed
    val physical = Try(InlineCTE(alwaysInline = true)(analyzed)).getOrElse(analyzed)
    val columns  = lineage(physical, scala.collection.mutable.Set.empty[String])
    if (ambiguous) Map.empty
    else {
      val byValue =
        physical.output.flatMap(column => columns.get(column.exprId).map(_.canonicalized -> column.name)).toMap
      wanted.flatMap { case (id, value) => byValue.get(value).map(id -> _) }.toMap
    }
  }

  /** Extract the HAVING predicate from an analyzed plan as a Spark-SQL string,
    * with each aggregate function reference rewritten to the SELECT-list alias
    * that materialises it on the data table.
    *
    * Returns None if no `Filter` sits directly above an `Aggregate` (the
    * canonical HAVING shape after analysis), or if the analyzer wrapped the
    * pattern in an operator we don't recognise.
    *
    * Caveat: HAVING aggregates not also exposed in the SELECT list (e.g.
    * `SELECT region, SUM(x) ... HAVING COUNT(*) > 5` where COUNT(*) is not
    * selected) end up referencing the analyzer's hidden alias for the
    * aggregate; the rewritten SQL will reference a column that does not
    * exist on the data table. Such views are caught at CREATE time and fall
    * back to FULL_REFRESH with an explicit warning.
    */
  def extractHavingPredicateSql(analyzed: LogicalPlan): Option[String] = {
    analyzed
      .collectFirst { case Filter(cond, agg: Aggregate) =>
        (cond, agg)
      }
      .map { case (cond, agg) =>
        val aliasMap: Map[Expression, String] = agg.aggregateExpressions.collect {
          case al: Alias if al.child.find(_.isInstanceOf[AggregateExpression]).isDefined =>
            al.child.canonicalized -> al.name
        }.toMap

        val normalized = SparkExpressionCompat.normalizeHavingCondition(cond)
        val rewritten = normalized.transform {
          case e: Expression if aliasMap.contains(e.canonicalized) =>
            AttributeReference(
              aliasMap(e.canonicalized),
              e.dataType,
              nullable = true
            )()
        }
        rewritten.sql
      }
  }

  /** True when the rewritten HAVING predicate references only attributes that
    * exist as columns on the data table. The check is approximate (regex over
    * backtick-quoted identifiers) but catches the failure mode where the
    * analyzer left a synthetic name like `count(1)` in the predicate.
    */
  def havingPredicateIsSafe(predicateSql: String, dataTableColumns: Set[String]): Boolean = {
    val ref  = "`([^`]+)`".r
    val refs = ref.findAllMatchIn(predicateSql).map(_.group(1)).toSet
    refs.forall(dataTableColumns.contains)
  }

  def createStagingViews(
      spark: SparkSession,
      deltas: Seq[StagingDelta],
      refreshType: Int
  ): Seq[String] = {
    if (refreshType == RefreshTypeCode.FullRefresh || deltas.isEmpty) return Nil
    val byTable = deltas.groupBy(_.baseTable)
    byTable.toSeq.map { case (qualifiedTable, tableDeltas) =>
      val shortName  = qualifiedTable.split("\\.").last
      val unionParts = tableDeltas.map(d => s"SELECT * FROM delta.`${escapePath(d.stagingPath)}`")
      spark.sql(
        s"CREATE OR REPLACE TEMP VIEW `$shortName` AS ${unionParts.mkString(" UNION ALL ")}"
      )
      shortName
    }
  }

  /** Drop temp views that were created by [[createStagingViews]]. */
  def dropStagingViews(spark: SparkSession, viewNames: Seq[String]): Unit =
    viewNames.foreach(n => spark.sql(s"DROP VIEW IF EXISTS `$n`"))

  private def escapePath(p: String): String = p.replace("`", "``")

  // ---------------------------------------------------------------------------
  // Shared refresh-type classification.
  //
  // These helpers are the SINGLE source of truth for the effective refresh-type
  // decision. They are invoked by both the live CREATE path
  // ([[CreateMaterializedViewCommand.runCreate]]) and the side-effect-free dry
  // compile ([[MvDryCompile]]) that backs `EXPLAIN CREATE MATERIALIZED VIEW` and
  // `SHOW REFRESH SQL`. Keeping the decision in one place guarantees the EXPLAIN
  // verdict is byte-identical to what a real CREATE would classify — so we never
  // report a query as incrementalizable when CREATE would demote it (or vice
  // versa). The ivm-it parity suite plus the explicit EXPLAIN==CREATE parity
  // test guard against drift.
  // ---------------------------------------------------------------------------

  /** The effective refresh-type verdict for a materialized view. */
  final case class EffectiveClassification(
      compileRefreshTypeName: String,
      refreshType: Int,
      refreshTypeName: String,
      reason: String,
      emitsCascadeViewDelta: Boolean,
      upstreamSnapshotTrigger: Option[String] = None
  ) {

    /** True only for a genuine downgrade: a compiled INCREMENTAL type that ends
      * up executing as a full rebuild. A view openivm itself compiled to
      * FULL_REFRESH is not a demotion — including when it reports as
      * [[RefreshTypeCode.SignedDeltaRecomputeName]] because its verified signed
      * companion still feeds dependents.
      */
    def isDemotionToFullRefresh: Boolean =
      refreshTypeName == RefreshTypeCode.FullRefreshName &&
        compileRefreshTypeName != RefreshTypeCode.FullRefreshName
  }

  val StaticCompileResult: CompiledRefresh = CompiledRefresh(RefreshTypeCode.Static, RefreshTypeCode.StaticName, "", "")
  val StaticClassification: EffectiveClassification = EffectiveClassification(
    compileRefreshTypeName = RefreshTypeCode.StaticName,
    refreshType = RefreshTypeCode.Static,
    refreshTypeName = RefreshTypeCode.StaticName,
    reason = "constant_query",
    emitsCascadeViewDelta = false
  )

  def hasSparkGenerator(plan: LogicalPlan): Boolean =
    plan.collectWithSubqueries { case _: Generate => () }.nonEmpty

  def authoritativeFullRefreshClassification(
      compileRefreshTypeName: String,
      refreshReason: String
  ): EffectiveClassification =
    EffectiveClassification(
      compileRefreshTypeName = compileRefreshTypeName,
      refreshType = RefreshTypeCode.FullRefresh,
      refreshTypeName = RefreshTypeCode.FullRefreshName,
      reason = refreshReason,
      emitsCascadeViewDelta = false
    )

  /** AGGREGATE_HAVING data-table columns, discovered by a schema-only (`LIMIT 0`)
    * probe of the incremental view body. Empty for non-AGGREGATE_HAVING views.
    * Read-only: `LIMIT 0` triggers no scan/write.
    */
  def computeAggregateHavingDataColumns(
      spark: SparkSession,
      compiled: CompiledRefresh,
      originalQueryText: String
  ): Option[Set[String]] =
    if (compiled.refreshType != RefreshTypeCode.AggregateHaving) None
    else {
      val incrementalViewBodySql =
        if (compiled.initialLoadSql.isEmpty) originalQueryText
        else compiled.initialLoadSql
      try
        Some(
          spark
            .sql(s"SELECT * FROM ($incrementalViewBodySql) __openivm_having_preview LIMIT 0")
            .schema
            .fieldNames
            .toSet
        )
      catch { case _: Throwable => None }
    }

  /** True unless the compiled SIMPLE_PROJECTION delta feed rewrites to a single
    * statement (i.e. a delta feed with no data-table apply, which would make
    * REFRESH a no-op). Non-SIMPLE_PROJECTION views short-circuit to `true`.
    * Read-only: the rewrite is a pure string transform against a probe path.
    * The pinned clause/path maps path-bind the probe's pinned reads so the
    * classification is byte-fidelity with the real refresh emission.
    */
  def computeSimpleProjectionHasDataApply(
      spark: SparkSession,
      compiled: CompiledRefresh,
      name: TableIdentifier,
      location: String,
      qualSchemas: Map[String, StructType],
      shortToQual: Map[String, String],
      sourceSnapshotPins: Map[String, String] = Map.empty,
      sourceSnapshotPinnedPaths: Map[String, String] = Map.empty
  ): Boolean =
    if (compiled.refreshType != RefreshTypeCode.SimpleProjection || compiled.sql.isEmpty) true
    // The probe runs the full SparkRefreshRewriter pipeline purely to answer
    // `statements.size > 1`. Each pass allocates copies of the whole SQL, so for
    // the pathologically large compiled feeds emitted by wide fact models
    // (multi-hundred-MB) it drives the driver JVM into a tens-of-GB allocation
    // storm and OOMs. Above this bound, skip the probe and assume the feed has a
    // data apply (keep the compiled incremental type). This never wrongly keeps
    // a no-op feed incremental because `hasRealDelta` independently backstops
    // the decision in `classifyEffectiveRefreshType`, and a feed this large is
    // never a bare single-statement no-op.
    else if (compiled.sql.length > SimpleProjectionProbeMaxSqlChars) true
    else {
      val probeViewDeltaPath = s"${location.stripSuffix("/")}/__openivm_rewrite_probe"
      try {
        val rewritten = SparkRefreshRewriter.rewrite(
          compiledSql = compiled.sql,
          mvName = name,
          mvLocation = location,
          viewLogicalName = compiled.maintenanceViewName(name.table),
          sourceTempViews = Map.empty,
          viewDeltaPath = probeViewDeltaPath,
          postProcess = sql =>
            org.openivm.spark.compiler.LptsSparkDialect.translate(compiled.restoreMaintenanceViewName(sql, name.table)),
          sourceSchemas = qualSchemas.map { case (qual, schema) =>
            qual.split("\\.").last -> schema.fieldNames.toSeq
          },
          sourceQualifiedNames = shortToQual,
          sourceSnapshotPins = sourceSnapshotPins,
          sourceSnapshotPinnedPaths = sourceSnapshotPinnedPaths,
          caseSensitive = spark.sessionState.conf.caseSensitiveAnalysis
        )
        rewritten.statements.size > 1
      } catch { case _: Throwable => false }
    }

  /** Enumerate every source that resolves to a tracked materialized view,
    * keyed by the qualified source name. Symmetric on `db.table` vs bare-name
    * so it matches MVs created with or without a db prefix. Read-only.
    */
  def computeUpstreamMvByQual(
      spark: SparkSession,
      qualNames: Seq[String]
  ): Map[String, MvMetadata] = {
    val all: Seq[MvMetadata] =
      try MvCatalog.list(spark)
      catch { case _: Throwable => Seq.empty[MvMetadata] }
    upstreamMvsByQualifiedSource(spark, qualNames, all)
  }

  private[commands] def upstreamMvsByQualifiedSource(
      spark: SparkSession,
      sources: Seq[String],
      views: Seq[MvMetadata]
  ): Map[String, MvMetadata] = {
    def nameKey(name: String): String =
      if (spark.sessionState.conf.caseSensitiveAnalysis) name else name.toLowerCase(java.util.Locale.ROOT)
    val (qualifiedViews, legacyViews) = views.partition(_.name.database.nonEmpty)
    val qualified = qualifiedViews.iterator.map(m => qualifiedSourceKey(spark, metaName(m.name)) -> m).toMap
    val legacy    = legacyViews.iterator.map(m => nameKey(m.name.table) -> m).toMap
    sources.iterator.flatMap { source =>
      qualified
        .get(qualifiedSourceKey(spark, source))
        .orElse {
          if (legacy.isEmpty) None
          else {
            val id = MvCatalog.qualifiedName(spark, spark.sessionState.sqlParser.parseTableIdentifier(source))
            legacy.get(nameKey(id.table)).filter(meta => MvCatalog.legacyMatches(spark, id, meta).contains(true))
          }
        }
        .map(source -> _)
    }.toMap
  }

  private[commands] def qualifiedSourceKey(spark: SparkSession, name: String): String = {
    val qualified = if (name.contains(".")) name else s"${spark.catalog.currentDatabase}.$name"
    if (spark.sessionState.conf.caseSensitiveAnalysis) qualified else qualified.toLowerCase(java.util.Locale.ROOT)
  }

  /** The catalog entry `name` resolves to now, as the catalog reports it: its catalog, namespace and table. A managed
    * lakehouse (Fabric) reports every entry under an internal database, an encoding of workspace, lakehouse and schema.
    * A view records its sources under that database, while the catalog row of a materialized view keeps the schema it
    * was published in, such as `dbo`, and both names resolve to the same entry. None when `name` resolves to no entry.
    */
  private[commands] def catalogEntry(spark: SparkSession, name: String): Option[Seq[String]] = {
    def parts(id: TableIdentifier): Seq[String] = {
      val qualified = MvCatalog.qualifiedName(spark, id)
      qualified.catalog.toSeq ++ qualified.database.toSeq :+ qualified.table
    }
    def entry(plan: LogicalPlan): Option[Seq[String]] = plan match {
      case alias: SubqueryAlias           => entry(alias.child)
      case view: View if !view.isTempView => Some(parts(view.desc.identifier))
      case relation: LogicalRelation      => relation.catalogTable.map(table => parts(table.identifier))
      case relation: DataSourceV2Relation =>
        for (catalog <- relation.catalog; id <- relation.identifier)
          yield (catalog.name +: id.namespace.toSeq) :+ id.name
      case _ => None
    }
    val caseSensitive = spark.sessionState.conf.caseSensitiveAnalysis
    try
      entry(spark.table(name).queryExecution.analyzed)
        .map(_.map(part => if (caseSensitive) part else part.toLowerCase(java.util.Locale.ROOT)))
    catch { case NonFatal(_) => None }
  }

  /** Whether a stored source name names the view `target`: by its qualified key or, when the key spells another
    * database for a table of the same name, by the [[catalogEntry]] both resolve to. Each name is resolved once.
    */
  private[commands] final class SourceNames(spark: SparkSession, target: String) extends (String => Boolean) {
    private val key      = qualifiedSourceKey(spark, target)
    private val resolver = spark.sessionState.conf.resolver
    private val entries  = scala.collection.mutable.Map.empty[String, Option[Seq[String]]]
    private def entry(name: String): Option[Seq[String]] = entries.getOrElseUpdate(name, catalogEntry(spark, name))
    private def leaf(name: String): Option[String] =
      Try(spark.sessionState.sqlParser.parseMultipartIdentifier(name).last).toOption

    /** The table name `target` spells. */
    lazy val table: Option[String] = leaf(target)

    override def apply(source: String): Boolean =
      qualifiedSourceKey(spark, source) == key ||
        (leaf(source).exists(name => table.exists(resolver(_, name))) && entry(target).exists(entry(source).contains))
  }

  /** The registered views of the `sources` that [[upstreamMvsByQualifiedSource]] left unbound because their stored
    * names spell another database than the rows of those views, bound by the [[catalogEntry]] both resolve to. A
    * source binds only to the one row that names its entry. Fingerprints and CREATE admission keep the binding by
    * stored name they were recorded with.
    */
  private[commands] def entryBoundUpstreams(
      spark: SparkSession,
      sources: Seq[String],
      views: Seq[MvMetadata],
      bound: Map[String, MvMetadata]
  ): Map[String, MvMetadata] = {
    val resolver = spark.sessionState.conf.resolver
    sources.distinct
      .filterNot(bound.contains)
      .iterator
      .flatMap { source =>
        val names = new SourceNames(spark, source)
        views.filter { view =>
          view.name.database.nonEmpty && names.table.exists(resolver(_, view.name.table)) && names(metaName(view.name))
        } match {
          case Seq(only) => Some(source -> only)
          case _         => None
        }
      }
      .toMap
  }

  /** `Some(detail)` when any upstream MV cannot feed a downstream-consumable
    * `openivm_delta_<view>`, else `None`.
    *
    * The verdict is the upstream's PERSISTED per-MV capability
    * ([[MvMetadata.emitsCascadeViewDelta]]), never its refresh-type label: a
    * FULL_REFRESH upstream whose compiled program carries openivm's verified
    * split-safe signed companion feeds downstream MVs just like an incremental
    * one.
    *
    * This is DIAGNOSTIC ONLY — it never demotes. An upstream that cannot
    * cascade leaves an OVERWRITE snapshot trigger behind on every refresh
    * (`postRefreshCleanup`), and [[MvCommandHelper.hasReplacementBatch]] routes
    * exactly those batches through a recompute while the dependent keeps its
    * own incremental refresh type for every other batch. Permanently demoting
    * the dependent instead would recompute batches that need no recompute and,
    * worse, propagate: the demoted MV became non-cascade itself and demoted ITS
    * dependents, collapsing whole DAG branches (54 nodes off five staging views
    * in the local-spark-openivm canary).
    */
  def computeUpstreamSnapshotTriggerDetail(upstreamMvByQual: Map[String, MvMetadata]): Option[String] = {
    val triggerUpstreams: Seq[(String, String)] =
      upstreamMvByQual.toSeq.collect {
        case (q, m) if m.refreshType != RefreshTypeCode.Static && !m.emitsCascadeViewDelta => q -> "snapshot_trigger"
        // Deliberately NOT demoting on `upstream is AGGREGATE_GROUP` or
        // `upstream MV count >= 2`: two historical guards
        // (`aggregate_group_into_simple_projection`, `multi_mv_simple_projection`)
        // were removed because duckdb-openivm emits SIMPLE_PROJECTION refresh as a
        // positive-only bag-apply and multi-source refresh as ONE UNION-ALL delta
        // statement — both shapes the Spark rewriter already handles at binary
        // parity. Re-adding either guard silently regresses incrementalization; the
        // full rationale lives in git history at this line.
      }
    if (triggerUpstreams.isEmpty) None
    else
      Some(
        triggerUpstreams
          .groupBy(_._2)
          .toSeq
          .sortBy(_._1)
          .map { case (reason, entries) => s"$reason:${entries.map(_._1).sorted.mkString(",")}" }
          .mkString(";")
      )
  }

  /** The effective refresh-type decision. Every FULL_REFRESH demotion here is
    * the ONLY place a compiled incremental type is downgraded, so this is the
    * function that must never regress. See the reason-key documentation inline.
    */
  def classifyEffectiveRefreshType(
      compiled: CompiledRefresh,
      viewShortName: String,
      topKViewSpec: TopKViewSpec,
      simpleProjectionHasDataApply: Boolean,
      upstreamSnapshotTriggerDetail: Option[String],
      rawHavingPred: Option[String],
      aggregateHavingDataColumns: Option[Set[String]],
      authoritativeClassification: Option[EffectiveClassification] = None,
      unboundGroupHaving: Option[String] = None
  ): EffectiveClassification =
    authoritativeClassification.getOrElse {
      val (effectiveRefreshType, baseReason) = {
        if (topKViewSpec.detected && topKViewSpec.suffixSql.isEmpty)
          (RefreshTypeCode.FullRefresh, "top_k_unsupported")
        else if (!simpleProjectionHasDataApply)
          (RefreshTypeCode.FullRefresh, "simple_projection_no_apply")
        else if (compiled.refreshType == RefreshTypeCode.WindowPartition)
          (compiled.refreshType, "window_partition_kept")
        else if (compiled.refreshType == RefreshTypeCode.GroupRecompute && unboundGroupHaving.nonEmpty)
          (RefreshTypeCode.FullRefresh, GroupHavingUnboundReason)
        else if (compiled.refreshType == RefreshTypeCode.GroupRecompute)
          (compiled.refreshType, "group_recompute_kept")
        else if (compiled.refreshType == RefreshTypeCode.AggregateHaving && rawHavingPred.isEmpty)
          (RefreshTypeCode.FullRefresh, "having_pred_empty")
        else if (
          compiled.refreshType == RefreshTypeCode.AggregateHaving && rawHavingPred
            .exists(pred => aggregateHavingDataColumns.forall(cols => !havingPredicateIsSafe(pred, cols)))
        )
          (RefreshTypeCode.FullRefresh, "having_pred_hidden_agg")
        else if (!SparkRefreshRewriter.hasRealDelta(compiled.sql, compiled.maintenanceViewName(viewShortName)))
          (RefreshTypeCode.FullRefresh, "no_real_delta")
        else if (topKViewSpec.detected) (compiled.refreshType, "top_k_kept")
        else (compiled.refreshType, "kept")
      }
      // Cascade capability is a property of the compiled program, never of the
      // classification. FULL_REFRESH is cascade-capable ONLY when openivm's
      // split-safe signed companion is actually present in the emitted program
      // (`hasRealDelta`); compile failures, unsupported plans and
      // empty-placeholder deltas all fail closed here because `compiled.sql`
      // then carries no real `INSERT INTO openivm_delta_<view>`.
      val emitsCascadeViewDelta =
        !topKViewSpec.detected &&
          RefreshTypeCode.mayEmitCascadeViewDelta(effectiveRefreshType) &&
          SparkRefreshRewriter.hasRealDelta(compiled.sql, compiled.maintenanceViewName(viewShortName))
      // A view openivm ITSELF classified FULL_REFRESH (a `current_date()` /
      // `current_timestamp()` predicate, an unsupported set operation, …) that
      // carries the verified signed companion is not a degraded incremental
      // refresh: it recomputes its own contents and publishes an exact signed
      // `old x -1 / new x +1` delta of that recompute. That delta is produced
      // for THIS view — a terminal one-row constant view with no upstream and
      // no consumer gets it too — so report it as its own strategy and never
      // conflate it with a view that fell back to a full rebuild. Strictly
      // limited to `compiled.refreshType == FullRefresh` — a genuine DEMOTION
      // (`top_k_unsupported`, `having_pred_*`, `simple_projection_no_apply`,
      // `no_real_delta`, `compile_failed`) keeps the FULL_REFRESH label even
      // when it happens to carry a delta, because there the incremental path
      // really was lost.
      val signedDeltaRecompute =
        baseReason == "kept" &&
          compiled.refreshType == RefreshTypeCode.FullRefresh &&
          effectiveRefreshType == RefreshTypeCode.FullRefresh &&
          emitsCascadeViewDelta
      val reason = if (signedDeltaRecompute) "signed_delta_recompute_verified" else baseReason
      val effectiveRefreshTypeName =
        if (signedDeltaRecompute) RefreshTypeCode.SignedDeltaRecomputeName
        else if (effectiveRefreshType == RefreshTypeCode.FullRefresh) RefreshTypeCode.FullRefreshName
        else compiled.refreshTypeName
      EffectiveClassification(
        compileRefreshTypeName = compiled.refreshTypeName,
        refreshType = effectiveRefreshType,
        refreshTypeName = effectiveRefreshTypeName,
        reason = reason,
        emitsCascadeViewDelta = emitsCascadeViewDelta,
        upstreamSnapshotTrigger = upstreamSnapshotTriggerDetail
      )
    }

  /** Whether every column of a materialized view's data table can flow through
    * Spark's set operators. `MapType` (at any nesting depth) is not comparable,
    * so `EXCEPT ALL` is rejected at analysis time for such a schema.
    */
  def supportsExactDiffCascade(schema: StructType): Boolean = {
    def containsMapType(dt: DataType): Boolean = dt match {
      case _: MapType    => true
      case s: StructType => s.fields.exists(f => containsMapType(f.dataType))
      case a: ArrayType  => containsMapType(a.elementType)
      case _             => false
    }
    !schema.fields.exists(f => containsMapType(f.dataType))
  }

  /** The exact signed view-delta a recompute publishes for MV-over-MV cascade,
    * mirroring openivm's
    * `refresh_sql.cpp build_split_safe_full_refresh_companion`: every
    * pre-refresh row retracted with `-1`, every post-refresh row added with
    * `+1`.
    *
    * Delta time travel keeps the pre-refresh image readable AFTER the
    * recompute commits, so — unlike the DuckDB-side companion, which has to
    * straddle the data-table mutation as a pre/post statement pair — both
    * halves are produced by one query over `dataPath`.
    *
    * With `exactDiff` the two halves are reduced to their multiset difference
    * (openivm's `build_snapshot_companion` shape), which cancels rows the
    * recompute left untouched: an unchanged recompute then publishes an EMPTY
    * delta rather than a full retract+add of the table. `EXCEPT ALL` is a
    * multiset operator with NULL-safe matching, so both shapes carry the same
    * signed multiset — the difference is size, never semantics.
    */
  def buildFullRefreshCascadeSql(
      dataPath: String,
      targetColumns: Seq[String],
      preRefreshVersion: Long,
      exactDiff: Boolean
  ): String = {
    val colList     = targetColumns.map(c => s"`${c.replace("`", "``")}`").mkString(", ")
    val escapedPath = dataPath.replace("`", "``")
    val oldRows     = s"SELECT $colList FROM delta.`$escapedPath` VERSION AS OF $preRefreshVersion"
    val newRows     = s"SELECT $colList FROM delta.`$escapedPath`"
    val retracted   = if (exactDiff) s"$oldRows\nEXCEPT ALL\n$newRows" else oldRows
    val added       = if (exactDiff) s"$newRows\nEXCEPT ALL\n$oldRows" else newRows
    s"""SELECT $colList, CAST(-1 AS INT) AS `openivm_multiplicity`
       |FROM ($retracted) openivm_old
       |UNION ALL
       |SELECT $colList, CAST(1 AS INT) AS `openivm_multiplicity`
       |FROM ($added) openivm_new""".stripMargin
  }
}

// ---------------------------------------------------------------------------
// CreateMaterializedViewCommand
// ---------------------------------------------------------------------------

/**
 * Logical plan node for CREATE MATERIALIZED VIEW.
 *
 * @param originalQueryText  Raw SQL of the SELECT body, captured by the parser.
 *                           Stored verbatim in MvMetadata and passed to the compiler.
 * @param clusterColumns     User-supplied `CLUSTER BY (...)` columns (declaration
 *                           order); empty when the DDL had no `CLUSTER BY` clause.
 */
case class CreateMaterializedViewCommand(
    name: TableIdentifier,
    query: LogicalPlan,
    properties: Map[String, String],
    ifNotExists: Boolean,
    provider: Option[String],
    originalQueryText: String,
    clusterColumns: Seq[String] = Seq.empty,
    publicOutputs: PublicOutputNames = PublicOutputNames.Empty,
    partitionColumns: Seq[String] = Seq.empty,
    refreshPolicy: RefreshPolicy = RefreshPolicy.Auto,
    orReplace: Boolean = false,
    replacing: Option[MaterializedViewReplacement.Intent] = None,
    sourceOptions: Seq[DeltaSourcePolicy.Declaration] = Nil,
    statementHash: String = ""
) extends LeafRunnableCommand {

  override def run(spark: SparkSession): Seq[Row] = {
    require(
      !properties.keys.exists { key =>
        val normalized = key.toLowerCase(java.util.Locale.ROOT)
        normalized.startsWith(MvMetadata.WatermarkKeyPrefix) ||
        normalized == MvCommandHelper.CreateRecoveryWatermarksMarker ||
        normalized == MvCommandHelper.InterceptLoadKey
      },
      "Reserved CREATE watermark property"
    )
    // OR REPLACE initializes the catalog in its replacement probes, before any CREATE lifecycle starts.
    if (orReplace) {
      requireDistinctFeedsBeforeCatalog(spark)
      MaterializedViewReplacement.run(spark, this)
    } else
      DeltaInputPlan.withApproval(spark, statementHash, DeltaInputPlan.mvKey(spark, name)) { approval =>
        if (sourceOptions.nonEmpty) DeltaInputPlan.requireApproval(spark, approval)
        runStatement(spark, approval)
      }
  }

  // On the first Delta-backed CREATE even the existence probe initializes the catalog.
  private def requireDistinctFeedsBeforeCatalog(spark: SparkSession): Unit =
    if (
      sourceOptions.isEmpty && refreshPolicy != RefreshPolicy.Full &&
      FeatureGate.changeFeedMode(spark) == ChangeFeedMode.Cdf && MvCatalog.mayInitializeDeltaCatalog(spark)
    ) {
      val plan    = spark.sessionState.executePlan(query).analyzed
      val sources = MvCommandHelper.collectSourceSchemas(plan)._1
      MvCommandHelper.requireDistinctCdfSourceNames(
        spark,
        sources,
        usesCompiler = ClockedCdf.admit(spark, refreshPolicy, originalQueryText, plan, sources).isEmpty
      )
    }

  private def createSourceLockKeys(
      spark: SparkSession,
      plan: LogicalPlan,
      sources: Seq[String],
      catalog: => Seq[MvMetadata],
      admitted: Boolean
  ): Set[String] = {
    // Resolve twice: discovery takes each streaming writer's read lock, then admission rechecks under those locks.
    val paths = MvCommandHelper.deltaPathLockKeys(spark, plan, catalog) ++
      StreamingTableManager.streamingSourceLockKeys(
        spark,
        MvCommandHelper.relationDeltaLogs(plan),
        MvCommandHelper.sqlIdent(name),
        admitted
      )
    if (
      sourceOptions.isEmpty && refreshPolicy != RefreshPolicy.Full && ChangePropagationFactory
        .forSession(spark)
        .requiresDmlInterception
    )
      paths ++ sources.map(RefreshMutex.interceptSourceKey)
    else paths
  }

  private def runStatement(spark: SparkSession, approval: Option[String]): Seq[Row] = {
    import MvCommandHelper._

    val createT0    = System.nanoTime()
    val commandName = metaName(name)
    val profile     = RefreshProfile.start(spark, commandName, RefreshProfile.Mode.Create)
    OpenIvmExecutionSpan.recordActiveCatalogPublicationAdmission(
      FeatureGate.createCatalogPublicationMaxConcurrent(spark),
      0L
    )
    val sqlLog =
      RefreshSqlLog.start(spark, profile.refreshId, commandName, RefreshSqlLog.ModeCreate)
    var createOutcome               = "create_failed"
    var createFinalizationAttempted = false
    var createTelemetryFinished     = false
    var pendingCreateOutcome        = Option.empty[String]
    var createInsightClassification =
      Option.empty[OpenIvmMaterializedViewInsightEvents.Classification]

    def finalizeCreate(): Unit =
      if (!createFinalizationAttempted) {
        createFinalizationAttempted = true
        val totalMs = (System.nanoTime() - createT0) / 1000000L
        profile.appendStep("create_mv_total", s"view=${sqlIdent(name)}", totalMs)
        profile.completeSpan(createOutcome, Thread.currentThread().getName)
        profile.flush()
        sqlLog.flush()
      }

    def finishCreate(): Unit =
      if (!createTelemetryFinished) {
        createTelemetryFinished = true
        try finalizeCreate()
        finally {
          sqlLog.finish(createOutcome)
          OpenIvmExecutionSpan.finishActive("failed_before_end", Thread.currentThread().getName)
        }
      }

    try {
      // Record the user-supplied CREATE-MV body up front. Not executed by us
      // (stmt_order = -1, duration = -1) but invaluable for the benchmarker
      // because it's the verbatim user query.
      sqlLog.record(
        category = "original_query",
        stmtOrder = -1,
        attemptIdx = 0,
        stmtKind = "select",
        sql = originalQueryText,
        durationMs = -1L
      )
      // Refuse inside the recorded lifecycle so the failed CREATE still exports its original query.
      requireDistinctFeedsBeforeCatalog(spark)
      val createLockKeys = (mvLockKeys(spark, name, MvCatalog.lookup(spark, name)) :+ metaName(name)).distinct
      CreatePublicationMutex.withLock(metaName(MvCatalog.qualifiedName(spark, name))) { publication =>
        publication.previousFailure.foreach { previous =>
          val required = previous.getOrElse {
            throw new java.io.IOException("CREATE publication has no verified retry binding")
          }
          if (OpenIvmStateSync.publicationBinding(spark) != required)
            throw new java.io.IOException("CREATE publication retry binding does not match the failed publication")
        }
        val (createUpstreamReadKeys, createSourceKeys, managedParents) =
          profile.timeObservedStep("create_guard_discovery") {
            org.apache.spark.sql.openivm.SparkSessionAccess.withIsolatedSession(spark) { isolated =>
              MvCatalog.ensureTables(isolated)
              if (replacing.isEmpty && MvCatalog.lookupForRelation(isolated, name).isDefined)
                (Seq.empty[String], Seq.empty[String], Seq.empty[StreamingDependencySource])
              else {
                lazy val listed = MvCatalog.list(isolated)
                val first =
                  try isolated.sql(originalQueryText).queryExecution.analyzed
                  catch {
                    case e: AnalysisException
                        if SparkCommandCompat.errorCondition(e).exists(_.startsWith("UNRESOLVED_COLUMN")) &&
                          listed.exists(_.properties.contains(MaterializedViewReplacement.JournalKey)) =>
                      // A column may exist only on the next generation. Resolve the relations for lock
                      // discovery only; never execute or bind a child against the partial plan.
                      val partial = isolated.sessionState.analyzer.execute(query)
                      if (MaterializedViewReplacement.unpublishedReads(isolated, partial, listed).isEmpty) throw e
                      partial
                  }
                // Do not bind a child to the old table while its replacement holds the parent locks.
                val pending = MaterializedViewReplacement.unpublishedReads(isolated, first, listed)
                if (pending.nonEmpty)
                  RefreshMutex.withLocks(pending.flatMap(meta => mvLockKeys(isolated, meta.name, Some(meta))), Nil)(())
                lazy val catalog = if (pending.isEmpty) listed else MvCatalog.list(isolated)
                if (pending.nonEmpty)
                  MaterializedViewReplacement.requirePublishedSources(isolated, name, first, catalog)
                val analyzed = if (pending.isEmpty) first else isolated.sql(originalQueryText).queryExecution.analyzed
                val sourceNames = collectSourceSchemas(analyzed)._1
                (
                  upstreamMvsByQualifiedSource(isolated, sourceNames, catalog).values
                    .map(meta => metaName(meta.name))
                    .toSeq
                    .distinct
                    .sorted,
                  createSourceLockKeys(isolated, analyzed, sourceNames, catalog, admitted = false).toSeq.sorted,
                  StreamingDependencyWitness.analyzedSources(isolated, analyzedDeltaPaths(analyzed), catalog)
                )
              }
            }
          }
        // A replacement retires the old Delta table, so it excludes every CREATE that reads that table, whatever
        // name the CREATE reads it through.
        val replacedDataPath =
          replacing.flatMap(_ =>
            MvCatalog.lookupForRelation(spark, name).flatMap(mvBackingIdentity(spark, _)).map(_._1)
          )
        val archived =
          if (MvCatalog.lookupForRelation(spark, name).isEmpty)
            RestoredGeneration.fresh(spark, name).flatMap(_.previous)
          else None
        val archivedKeys = archived.toSeq.flatMap(RestoredGeneration.locks(spark, name, _))
        val lockWaitT0   = System.nanoTime()
        val outcome = RefreshMutex.withLocks(
          createUpstreamReadKeys ++ createSourceKeys ++ managedParents.map(_.parentIdentity),
          createLockKeys ++ replacedDataPath.map(deltaPathLockKey) ++ archivedKeys,
          createLockKeys,
          metaName(MvCatalog.qualifiedName(spark, name))
        ) {
          val threadName = Thread.currentThread().getName
          val lockAcqMs  = (System.nanoTime() - lockWaitT0) / 1000000L
          profile.appendStep("acquire_locks", s"thread=$threadName", lockAcqMs)
          org.apache.spark.sql.openivm.SparkSessionAccess.withIsolatedSession(spark) { isolated =>
            OpenIvmMetrics.CreateInflight.incrementAndGet()
            try {
              CommandConcurrencyInjection.maybePauseBeforeCreate()
              DriverHeavyOperationAdmission.withPermit(spark, "create") {
                val qualified =
                  if (
                    name.database.isEmpty && MvCatalog.lookupForRelation(isolated, name).isEmpty &&
                    MvCatalog.lookupStored(isolated, TableIdentifier(name.table)).isDefined
                  ) {
                    RestoredGeneration.requireQualifiable(isolated, name)
                    copy(name = MvCatalog.qualifiedName(isolated, name))
                  } else this
                // Reserved `openivm_` user aliases compile and persist under physical names;
                // the public view restores the user's names.
                val create =
                  if (qualified.publicOutputs.nonEmpty) qualified
                  else
                    PublicOutputNames.plan(isolated, qualified.originalQueryText).fold(qualified) { mapped =>
                      qualified.copy(
                        originalQueryText = mapped.physicalSql,
                        clusterColumns = qualified.clusterColumns.map(mapped.names.physical),
                        partitionColumns = qualified.partitionColumns.map(mapped.names.physical),
                        publicOutputs = mapped.names
                      )
                    }
                // Held from before the first reverse-index write until publication or rollback cleans up.
                MvCatalog.withLifecycle(isolated, create.name) {
                  create.runCreate(
                    isolated,
                    profile,
                    sqlLog,
                    createUpstreamReadKeys.toSet,
                    createSourceKeys.toSet,
                    managedParents,
                    replacedDataPath,
                    archived,
                    approval,
                    classification => createInsightClassification = Some(classification),
                    attempted => {
                      // A failure after metadata publication starts must leave a binding its retry can verify.
                      if (attempted && publication.binding.isEmpty)
                        publication.binding = Some(
                          publication.previousFailure.flatten.getOrElse(OpenIvmStateSync.publicationBinding(spark))
                        )
                      publication.metadataPublicationAttempted = attempted
                    }
                  )
                }
              }
            } finally OpenIvmMetrics.CreateInflight.decrementAndGet()
          }
        }
        pendingCreateOutcome = Some(outcome)
        Seq.empty[org.apache.spark.sql.Row]
      } { publication =>
        try {
          pendingCreateOutcome.foreach { outcome =>
            val retry = publication.previousFailure.map(_.getOrElse {
              throw new java.io.IOException("CREATE publication has no verified retry binding")
            })
            if (retry.isDefined || outcome != "create_already_exists" || OpenIvmStateSync.guardedSqlEnabled(spark)) {
              if (retry.isDefined || !FeatureGate.stateSyncAsyncEnabled(spark)) {
                val binding = OpenIvmStateSync.publicationBinding(spark)
                if (retry.exists(_ != binding))
                  throw new java.io.IOException(
                    "CREATE publication retry binding does not match the failed publication"
                  )
                publication.binding = Some(binding)
                OpenIvmStateSync.backupNowBound(spark, binding)
              } else OpenIvmStateSync.backupForCommand(spark)
            }
            createOutcome = outcome
            if (outcome == "create_executed")
              createInsightClassification.foreach { classification =>
                OpenIvmMaterializedViewInsightEvents.createCompleted(
                  spark,
                  profile.refreshId,
                  commandName,
                  classification
                )
              }
          }
        } finally {
          finishCreate()
        }
      }
    } finally finishCreate()
  }

  private def runCreate(
      spark: SparkSession,
      profile: RefreshProfile,
      sqlLog: RefreshSqlLog,
      expectedUpstreamMvLockKeys: Set[String],
      lockedSourceKeys: Set[String],
      managedParents: Seq[StreamingDependencySource],
      lockedReplacedPath: Option[String],
      archived: Option[RestoredGeneration.Registration],
      approval: Option[String],
      recordInsightClassification: OpenIvmMaterializedViewInsightEvents.Classification => Unit,
      metadataPublicationAttempted: Boolean => Unit
  ): String = {
    import MvCommandHelper._

    val propagation =
      if (sourceOptions.nonEmpty) new CdfChangePropagation else ChangePropagationFactory.forSession(spark)
    require(
      !properties.keys.exists(_.equalsIgnoreCase(DeltaSourcePolicy.Property)),
      "Reserved Delta subscription property"
    )

    profile.timeStep("create_mv_system_tables", "scope=mv_and_staging") {
      MvCatalog.ensureTables(spark)
      if (propagation.requiresDmlInterception) StagingCatalog.ensureTables(spark)
    }

    // Existence guard
    val replaced = profile.timeStep("create_catalog_lookup") {
      MaterializedViewReplacement.recoverHeld(spark, name, MvCatalog.lookupForRelation(spark, name))
    } match {
      case Some(meta) if replacing.isDefined =>
        if (
          StreamingDependencyWitness.configured(spark) &&
          (managedParents.nonEmpty || StreamingDependencyWitness.materializedSources(spark, meta).nonEmpty)
        )
          MaterializedViewReplacement.reject(name, "a witnessed child of a managed parent requires explicit DROP")
        Some(MaterializedViewReplacement.admit(spark, name, meta, lockedReplacedPath))
      case Some(meta) if ifNotExists =>
        if (sourceOptions.nonEmpty || meta.properties.contains(DeltaSourcePolicy.Property)) {
          require(
            sourceOptions.nonEmpty && meta.properties.contains(DeltaSourcePolicy.Property),
            "Existing Delta input policy differs from CREATE IF NOT EXISTS"
          )
          val live                     = spark.sql(originalQueryText).queryExecution.analyzed
          val (sources, schemas, _, _) = collectSourceSchemas(live)
          val rules                    = DeltaInputs.resolve(spark, live, sourceOptions, sources)
          val cut                      = CdfCreateSnapshots.capture(spark, sources, schemas, Nil, live)
          val scope = DeltaInputPlan.batch(spark, meta.name, originalQueryText, live, cut, rules, Some(meta.properties))
          DeltaInputPlan.validate(spark, approval, Some(scope))
          require(
            meta.querySql == originalQueryText && scope.digest == DeltaInputs.definition(meta.properties) &&
              meta.properties.get(MvMetadata.DefinitionIdentityKey).contains(scope.digest),
            "Existing Delta input scope changed"
          )
          val program = DeltaInputs.program(spark, meta.querySql, live, sources, Some(meta))
          program.proofQuery.foreach { original =>
            val previous = program.previous(meta.properties)
            val target   = DeltaLog.forTable(spark, new Path(meta.location)).update()
            require(
              meta.properties.get(MvMetadata.TargetDeltaTableIdKey).contains(target.metadata.id),
              "Existing Delta input target changed"
            )
            val committed = DeltaInputs.recorded(
              spark,
              metaName(name),
              live,
              DeltaInputs.recordedReads(meta, live),
              cut,
              meta.properties(DeltaSourcePolicy.Property),
              scope.digest,
              LatestDistinctSnapshot.textSource(program.plan),
              proveRetained = true
            )
            require(
              committed.versions == meta.changeWatermarks.collect { case (s, ChangeWatermark.DeltaVersion(v)) =>
                s -> v
              },
              "Delta input cursor differs from the committed cut"
            )
            ClockedCdf.verifyBaseline(spark, original, previous, committed, target, meta.lastVersion)
          }
        }
        if (OpenIvmExecutionSpan.hasActiveExport) {
          profile.timeObservedStep("create_guard_validation") {
            recordExistingCreateTelemetry(spark, meta, profile.refreshId)
          }
          OpenIvmExecutionSpan.allowActiveCompletedExportReuse()
          return "create_already_exists"
        }
        if (OpenIvmInsightsBroker.hasActiveCapture(spark)) {
          profile.timeObservedStep("create_guard_validation") {
            recordExistingCreateInsights(spark, meta, profile.refreshId)
          }
          return "create_already_exists"
        }
        return "create_already_exists"
      case Some(_) =>
        throw new AnalysisException(
          "TABLE_OR_VIEW_ALREADY_EXISTS",
          Map("relationName" -> sqlIdent(name))
        )
      case None =>
        // An async DROP may have removed the row only locally. Publish it before the name gets a new generation.
        if (CommandConcurrencyInjection.nameReuseFenced)
          Seq(MvCatalog.qualifiedName(spark, name), TableIdentifier(name.table))
            .map(id => StreamingDependencyCatalog.materializedIdentity(metaName(id)))
            .distinct
            .foreach(StreamingDependencyWitness.prepareNameReuse(spark, _))
        None
    }

    // Analyze once and reuse the resolved relation nodes for source discovery,
    // query-shape extraction, and full source schemas.
    val analyzed = profile.timeStep("create_analyze_query") {
      spark.sql(originalQueryText).queryExecution.analyzed
    }

    // Resolve source schemas without issuing duplicate catalog lookups.
    val (qualNames, qualSchemas, compileSchemas, shortToQual) =
      profile.timeStep("create_resolve_sources") {
        collectSourceSchemas(analyzed)
      }
    lazy val managedCatalog = MvCatalog.list(spark)
    if (
      !createSourceLockKeys(spark, analyzed, qualNames, managedCatalog, admitted = true).subsetOf(lockedSourceKeys) ||
      StreamingDependencyWitness.analyzedSources(spark, analyzedDeltaPaths(analyzed), managedCatalog) != managedParents
    )
      throw new AnalysisException(
        "_LEGACY_ERROR_TEMP_2273",
        Map("message" -> s"Delta sources for '${metaName(name)}' changed during CREATE admission")
      )
    MaterializedViewReplacement.requirePublishedSources(spark, name, analyzed, managedCatalog)

    lazy val clockedCdf = ClockedCdf.admit(spark, refreshPolicy, originalQueryText, analyzed, qualNames)
    if (sourceOptions.isEmpty && refreshPolicy != RefreshPolicy.Full)
      requireDistinctCdfSourceNames(spark, qualNames, usesCompiler = clockedCdf.isEmpty)
    CdfWatermarkCatalog.ensureTables(spark)

    // A fresh CREATE (the view did not exist above) deterministically FORCE-clears
    // any stale pinned-operation guard for this name (the explicit DROP+recreate
    // recovery), regardless of a prior op's token.
    if (replaced.isEmpty) MvCommandHelper.forceClearPinnedOperationGuard(spark, name)

    // Resolve the body's snapshot pins to their operational sources by physical
    // Delta identity ONCE, and reuse the result for the compiler overlay and
    // every pin API below so coverage is structural. A duplicate pinned short
    // (two distinct sources the compiler short namespace would fuse) hard-fails
    // here -- before the initial CTAS or any persist -- never a silent
    // FULL_REFRESH.
    val pinBinding = profile.timeStep("create_resolve_pin_binding") {
      requirePinBinding(
        spark,
        SparkTimeTravelSql.PinIdentityOperation.Create,
        name,
        originalQueryText,
        qualNames,
        shortToQual,
        Map.empty
      )
    }
    // The verified physical identities `(dataPath, metadata.id)` this CREATE
    // resolved its pins against. Used to path-bind the pinned reads and to
    // re-verify identity at the PRE (before CTAS) and POST (after CTAS, before
    // publish) checkpoints.
    val createPinnedIdentities = MvCommandHelper.pathIdentities(pinBinding.resolvedPins)
    if (replaced.isDefined && pinBinding.resolvedPins.nonEmpty)
      MaterializedViewReplacement.reject(name, "the new definition pins source snapshots")

    // Validate that every source is configured correctly for the active
    // change-propagation mode (e.g. under CDF mode: requires
    // `delta.enableChangeDataFeed = true` on every source).  Fails fast at
    // CREATE so users see a clear error before paying for the openivm
    // compile + initial CTAS. A REFRESH POLICY FULL view reads no source
    // change rows: it recomputes from versioned source snapshots, and its own
    // data table still carries the change feed its consumers read. Changing it
    // to an incremental policy validates the sources then.
    val sourceRules =
      if (sourceOptions.isEmpty) Map.empty[String, DeltaInputs.Rule]
      else {
        require(
          refreshPolicy != RefreshPolicy.Full && pinBinding.resolvedPins.isEmpty,
          "Delta source options require an incremental, unpinned definition"
        )
        profile.timeStep("create_validate_sources") {
          DeltaInputs.resolve(spark, analyzed, sourceOptions, qualNames)
        }
      }
    if (refreshPolicy != RefreshPolicy.Full && sourceRules.isEmpty)
      profile.timeStep("create_validate_sources") {
        propagation.validateSources(spark, qualNames)
      }

    // Snapshot-pin telemetry contract.  Derived from the USER's body plus this
    // view's tracked sources — never from compiled text, whose delta statements
    // carry no temporal clause even when the sources are frozen exactly as
    // pinned.  `SparkTimeTravelSql.pinTelemetry` is the single derivation used
    // by CREATE and REFRESH alike, so the status is operation-invariant.
    // Recorded before the compile so a refused pin still reports its status on
    // the CREATE span.
    val pinTelemetry = SparkTimeTravelSql.pinTelemetry(originalQueryText, qualNames, pinBinding.resolvedPins)
    OpenIvmExecutionSpan.recordActiveTimeTravelPinStatus(pinTelemetry.status, pinTelemetry.reason)

    // Extract GROUP BY keys and other optional metadata from the analyzed plan
    val forceFull           = refreshPolicy == RefreshPolicy.Full
    lazy val groupKeys      = extractGroupKeys(analyzed)
    lazy val countStarAlias = extractCountStarAlias(analyzed)
    val queryShapeProps = MvMetadata.queryShapeProperties(analyzed.exists {
      case _: Join => true
      case _       => false
    })

    // Compile the view via OpenIVM. If openivm's DuckDB subprocess cannot
    // compile the query (e.g. the user's view body references Spark-only
    // functions like `regexp_like`, `to_date(string)`, etc. that DuckDB does
    // not recognise), demote the view to FULL_REFRESH so each refresh
    // re-executes the original Spark SQL via INSERT OVERWRITE. This trades
    // incrementality for correctness: the MV stays bag-equal to the live
    // query while the user retains source-of-truth control over the SQL
    // they wrote.
    lazy val workloadFacts = profile.timeStep("create_collect_workload_facts", s"sources=${qualNames.size}") {
      // A pinned relation's analyzed schema may be historical; preserve current
      // fact discovery for those sources rather than mixing old schema metadata
      // with current table properties. Other schemas are already Spark-resolved.
      val currentSourceSchemas = qualSchemas -- pinBinding.resolvedPins.map(_.operationalSource.alias)
      val constraintFacts = WorkloadFactsRegistry
        .forRefresh()
        .discover(spark, qualNames, resolvedSourceSchemas = currentSourceSchemas)
      // Quantitative Delta statistics are consumed by Spark's refresh-time cost
      // model and rewriter, which collect current table and delta stats for every
      // refresh. OpenIVM's compile-facts parser ignores table/column stats, and
      // compileCacheTier deliberately excludes them. Scanning snapshot.allFiles
      // here therefore adds a Spark job to CTAS without affecting CREATE output.
      WorkloadFacts(
        fkRelations = constraintFacts.fkRelations,
        uniqueKeys = constraintFacts.uniqueKeys
      )
    }
    lazy val compiler = OpenIvmCompilers.forSession(spark)
    lazy val compilerBody = {
      val body = SharedUnmatchedLookup.rewrite(spark, originalQueryText, analyzed)
      if (body.isDefined) profile.appendStep("shared_unmatched_lookup", "", 0L)
      body
    }
    lazy val originalCreateCompileRequest = CompileRequest(
      viewName = name.table,
      viewSql = compilerBody.fold(originalQueryText)(_._1),
      sources = compileSchemas,
      sourceQualifiedNames = pinBinding.friendlyByShort,
      sourceSnapshotPinnedPaths = MvCommandHelper.pinnedPathByShort(pinBinding),
      facts = workloadFacts
    )
    lazy val expressionBridge = SparkExpressionPrepass.prepare(
      originalCreateCompileRequest.viewSql,
      spark.sessionState.conf.caseSensitiveAnalysis,
      Some(compiler.compileCacheTier(originalCreateCompileRequest).split(":").last),
      Some(compilerBody.fold(analyzed)(_._2))
    )
    lazy val createCompileRequest   = originalCreateCompileRequest.copy(viewSql = expressionBridge.nativeSql)
    var authoritativeClassification = Option.empty[EffectiveClassification]
    val clocked =
      if (sourceRules.nonEmpty) Some(DeltaInputs.program(spark, originalQueryText, analyzed, qualNames))
      else clockedCdf
    val compiled: CompiledRefresh = if (clocked.isDefined) {
      authoritativeClassification = clocked.map(_.classification)
      clocked.get.compiled
    } else if (forceFull) {
      authoritativeClassification = Some(
        authoritativeFullRefreshClassification(RefreshTypeCode.FullRefreshName, "policy_full")
          .copy(emitsCascadeViewDelta = true)
      )
      CompiledRefresh(RefreshTypeCode.FullRefresh, RefreshTypeCode.FullRefreshName, "", "")
    } else if (qualNames.isEmpty && FullSourceSnapshot.isConstant(analyzed)) {
      authoritativeClassification = Some(StaticClassification)
      StaticCompileResult
    } else if (qualNames.isEmpty && hasSparkGenerator(analyzed)) {
      authoritativeClassification = Some(
        authoritativeFullRefreshClassification(RefreshTypeCode.FullRefreshName, "no_real_delta")
      )
      CompiledRefresh(RefreshTypeCode.FullRefresh, RefreshTypeCode.FullRefreshName, "", "")
    } else
      profile.timeStep(
        "create_compile_classification",
        s"sources=${qualNames.size};group_cols=${groupKeys.size}"
      ) {
        try compiler.compile(createCompileRequest, profile.compilerTrace)
        catch {
          case e: org.openivm.spark.compiler.OpenIvmCompileException =>
            val compileCause = Option(e.getMessage).getOrElse(e.toString).replace('\n', ' ').take(512)
            profile.timeStep("create_compile_failure", s"cause=$compileCause") { () }
            val compileFailedClassification =
              authoritativeFullRefreshClassification(
                compileRefreshTypeName = "COMPILE_FAILED",
                refreshReason = "compile_failed"
              )
            authoritativeClassification = Some(compileFailedClassification)
            OpenIvmExecutionSpan.recordActiveRefreshClassification(
              compileRefreshType = Some(compileFailedClassification.compileRefreshTypeName),
              effectiveRefreshType = Some(compileFailedClassification.refreshTypeName),
              refreshReason = Some(compileFailedClassification.reason)
            )
            // ERROR-level so the demotion is visible in the dbt-server / Livy
            // container log. Structured shape — operator can grep on
            // `[openivm-mv]` to enumerate all demotions for a run.
            logError(
              s"[openivm-mv] view='${sqlIdent(name)}' compiled_refresh_type='COMPILE_FAILED' " +
                s"effective_refresh_type='FULL_REFRESH' reason='compile_failed' " +
                MvCommandHelper.pinTelemetryKv(pinTelemetry.status, pinTelemetry.reason, pinTelemetry.pins) +
                s" cause=${e.getMessage}"
            )
            org.openivm.spark.compiler.CompiledRefresh(
              refreshType = RefreshTypeCode.FullRefresh,
              refreshTypeName = "FULL_REFRESH",
              sql = "",
              initialLoadSql = ""
            )
        }
      }

    // Storage location
    val recovery = if (replaced.isEmpty) RestoredGeneration.fresh(spark, name) else None
    require(recovery.flatMap(_.previous) == archived, "Archived registration changed during CREATE admission")
    // Do not let a further async loss resurrect a stale predecessor after the name moves again.
    if (recovery.isDefined) OpenIvmStateSync.backupNowBound(spark, OpenIvmStateSync.publicationBinding(spark))
    val replaceSuffix = replaced
      .flatMap(_ => replacing.map(_.suffix))
      .orElse(recovery.map(_ => MaterializedViewReplacement.Intent.fresh().suffix))
    def replacementIdent(id: TableIdentifier) = replaceSuffix.fold(id)(s => id.copy(table = id.table + s))
    val location                              = mvLocation(spark, replacementIdent(name))
    lazy val aggregateHavingDataColumns: Option[Set[String]] =
      profile.timeStep("create_classification_inputs") {
        computeAggregateHavingDataColumns(spark, compiled, originalQueryText)
      }

    lazy val simpleProjectionHasDataApply: Boolean =
      profile.timeStep("create_simple_projection_check") {
        computeSimpleProjectionHasDataApply(
          spark,
          compiled,
          name,
          location,
          qualSchemas,
          pinBinding.friendlyByShort,
          sourceSnapshotPins = pinnedClauseByShort(pinBinding),
          sourceSnapshotPinnedPaths = pinnedPathByShort(pinBinding)
        )
      }

    // Move the fingerprint computation below the upstream-MV enumeration so we
    // can include each upstream MV's identity hash. This way DROP + recreate
    // of an upstream MV with the same user schema but a different body
    // triggers `INCOMPATIBLE_VIEW_SCHEMA_CHANGE` at the next REFRESH.
    // (Definition of `fingerprint` deferred to line ~525 below.)

    // If openivm emits only an empty-placeholder delta (e.g. for multi-source JOINs
    // that it cannot compute incrementally), classify the MV as FULL_REFRESH so every
    // refresh re-executes the original view query from live tables instead of silently
    // performing a no-op incremental update.
    //
    // WINDOW_PARTITION (RefreshType 5) is still EXEMPT from the `hasRealDelta`
    // demotion, but the reason changed in openivm
    // `4471f4e929fd3b21ac55ea0c47249d4716853c98`
    // ("feat: emit openivm_delta_<view> from recompute paths"). With
    // `force_view_delta_cascade=true` in CompileFacts (which openivm-spark
    // always sets), `CompileWindowRecompute()` now snapshots the affected
    // pre-refresh rows and recomputed post-refresh rows before mutating
    // `openivm_data_<view>`, then appends them as `-1/+1` rows into
    // `openivm_delta_<view>`. For a bounded affected-key set and the raw
    // old×-1/new×+1 cascade shape, Spark materializes the affected-key set and
    // signed snapshot once. Small literal key sets use one partition-scoped
    // `REPLACE WHERE`; larger sets defer the compiler's key-based DELETE until
    // after the cascade is persisted, then insert the cascade's positive rows.
    // The signed snapshot remains the downstream MV-over-MV feed in both cases.
    //
    // GROUP_RECOMPUTE (RefreshType 6) likewise stopped being a "no view-delta"
    // exception once that CompileFacts flag is set. `CompileGroupRecompute()`
    // still materialises the affected-key set and refreshes the MV by
    // DELETEing and
    // re-INSERTing those groups, but openivm now also snapshots the old/new group
    // rows and emits a signed `INSERT INTO openivm_delta_<view>` companion. That
    // extra delta is not the authoritative local refresh mechanism — it is the
    // downstream cascade feed. The Spark side therefore keeps the dedicated
    // GROUP_RECOMPUTE rewrites for the affected-group program while also
    // persisting the new signed view-delta. See CLAUDE.md: "Do not fix OpenIVM
    // correctness bugs by avoiding incrementalization."
    //
    lazy val sparkInitialLoadSql = restoreSparkInitialLoad(compiled, expressionBridge, originalCreateCompileRequest)

    // Top-K views mirror OpenIVM's table/view split: the compiler classifies and
    // maintains the unlimited inner query, while Spark exposes a user-facing VIEW
    // that applies ORDER BY/LIMIT/OFFSET. Keeping rows outside the current K in the
    // sibling table is what lets a DELETE or UPDATE promote the next-best row
    // without recomputing the full query.
    lazy val topKViewSpec = validateTopKViewSpec(
      spark,
      extractTopKViewSpec(spark, originalQueryText),
      sparkInitialLoadSql,
      analyzed.output.map(_.name)
    )
    val publicationHaving =
      publicationHavingPredicate(spark, compiled.refreshType, expressionBridge, analyzed, sparkInitialLoadSql)
    val rawHavingPred: Option[String] = publicationHaving.toOption.flatten
    // MV-over-MV chains: enumerate every upstream source that resolves to a
    // tracked materialized view, capturing the upstream's effective refresh
    // type so the demotion rule below can be capability-driven (not blanket).
    //
    // Lookup is symmetric on db.table vs bare-name matching to handle MVs
    // created with or without an explicit db prefix.
    val upstreamMvByQual: Map[String, MvMetadata] = profile.timeStep("create_resolve_upstream_mvs") {
      computeUpstreamMvByQual(spark, qualNames)
    }
    val actualUpstreamMvLockKeys = upstreamMvByQual.values.map(meta => metaName(meta.name)).toSet
    if (actualUpstreamMvLockKeys != expectedUpstreamMvLockKeys)
      throw new AnalysisException(
        "_LEGACY_ERROR_TEMP_2273",
        Map("message" -> s"Managed materialized-view sources for '${metaName(name)}' changed during CREATE admission")
      )
    if (replaced.exists(old => actualUpstreamMvLockKeys.contains(metaName(old.name))))
      MaterializedViewReplacement.reject(name, "the new definition reads the view it replaces")
    UnpublishedRefreshRecovery.requirePublishedSources(spark, name, upstreamMvByQual.values.toSeq)
    // Upstream MVs that cannot feed a view-delta. DIAGNOSTIC ONLY — it never
    // demotes; see computeUpstreamSnapshotTriggerDetail.
    val upstreamSnapshotTriggerDetail: Option[String] =
      computeUpstreamSnapshotTriggerDetail(upstreamMvByQual)
    // ── Effective refresh-type classification with structured logging ──────
    //
    // Every demotion of `compiled.refreshType` to FULL_REFRESH below is
    // surfaced via [[logError]] with a `reason=<key>` tag so the operator can
    // see WHY each MV ended up FULL_REFRESH in the spark-ext / dbt-server
    // container log. The reason keys mirror the if-else branches:
    //   - top_k_unsupported           Top-K wrapper (currently Tail) could not be
    //                                 represented by the backing-table VIEW
    //   - top_k_kept                  Top-K inner query remains incremental; the
    //                                 user-facing VIEW applies its SQL suffix
    //   - simple_projection_no_apply  compiler emitted a SIMPLE_PROJECTION delta
    //                                 feed but no data-table apply statement after
    //                                 rewrite, so REFRESH would be a no-op
    //   - window_partition_kept       compiler classified WINDOW_PARTITION; kept
    //                                 (primary refresh is still partition recompute,
    //                                 now with an auxiliary cascade view-delta)
    //   - group_recompute_kept        compiler classified GROUP_RECOMPUTE; kept
    //                                 (affected-group recompute plus auxiliary
    //                                 cascade view-delta)
    //   - group_having_unbound        GROUP_RECOMPUTE whose outer HAVING uses a value
    //                                 that no backing-table column stores
    //   - having_pred_empty           AggregateHaving with no extractable HAVING predicate
    //   - no_real_delta               openivm emitted only empty-placeholder delta
    //   - signed_delta_recompute_verified
    //                                 openivm itself compiled FULL_REFRESH and the emitted
    //                                 program carries the verified split-safe signed
    //                                 companion, so the recompute publishes an exact
    //                                 `old x -1 / new x +1` delta of itself (terminal
    //                                 views with no consumer included) — reported as
    //                                 SIGNED_DELTA_RECOMPUTE, not FULL_REFRESH
    //   - kept                        compiled type is preserved verbatim (incremental MV-over-MV
    //                                 case included — upstream is cascade-delta-capable)
    //
    // There is deliberately NO `non_cascade_upstream` key any more: an upstream
    // that cannot cascade is handled per-batch by its OVERWRITE snapshot
    // trigger (see `hasReplacementBatch`), never by permanently demoting the
    // dependent — which used to propagate down entire DAG branches. The
    // upstreams that will emit such triggers are logged as
    // `upstream_snapshot_trigger=` beside the verdict.
    //
    // INFO-level for "kept" so the per-MV decision is always visible during
    // normal operation; ERROR-level for any demotion so even
    // production-tuned log filters surface it.
    val candidateClassification = authoritativeClassification.getOrElse(
      classifyEffectiveRefreshType(
        compiled = compiled,
        viewShortName = name.table,
        topKViewSpec = topKViewSpec,
        simpleProjectionHasDataApply = simpleProjectionHasDataApply,
        upstreamSnapshotTriggerDetail = upstreamSnapshotTriggerDetail,
        rawHavingPred = rawHavingPred,
        aggregateHavingDataColumns = aggregateHavingDataColumns,
        unboundGroupHaving = publicationHaving.swap.toOption
      )
    )
    lazy val fullQuery = MvCommandHelper.pathBindUserFullQuery(
      name,
      originalQueryText,
      pinBinding,
      qualNames,
      pinBinding.resolvedPins
    )
    val incrementalRequired =
      refreshPolicy == RefreshPolicy.Incremental || refreshPolicy == RefreshPolicy.IncrementalStrict
    // Spark cannot run every program the compiler emits. One it cannot run is handled like a failed compile.
    val (classification, refreshSqlFailure) =
      if (incrementalRequired && candidateClassification.refreshType == RefreshTypeCode.FullRefresh)
        (candidateClassification, None)
      else
        profile.timeStep("create_validate_refresh_sql") {
          val (verdict, _, failure) = MvDryCompile.validatedProgram(
            spark,
            name,
            candidateClassification,
            refuse = if (incrementalRequired) Some(MvDryCompile.refuseIncremental(name, refreshPolicy) _) else None,
            program = candidate =>
              MvDryCompile.dryRewrite(
                spark,
                name,
                location,
                compiled,
                candidate,
                topKViewSpec,
                originalQueryText,
                qualSchemas,
                pinBinding.friendlyByShort,
                pinBinding.resolvedPins,
                expressionBridge,
                fullQuery
              )
          )
          (verdict, failure)
        }
    refreshSqlFailure.foreach { cause =>
      profile.timeStep("create_refresh_sql_invalid", s"cause=$cause") { () }
      logError(
        s"[openivm-mv] view='${sqlIdent(name)}' compiled_refresh_type='${candidateClassification.compileRefreshTypeName}' " +
          s"effective_refresh_type='FULL_REFRESH' reason='${MvDryCompile.RefreshSqlInvalidReason}' cause=$cause"
      )
    }
    if (
      (refreshPolicy == RefreshPolicy.Incremental || refreshPolicy == RefreshPolicy.IncrementalStrict) &&
      classification.refreshType == RefreshTypeCode.FullRefresh
    )
      throw new AnalysisException(
        "_LEGACY_ERROR_TEMP_2273",
        Map(
          "message" ->
            (s"MATERIALIZED_VIEW_NOT_INCREMENTALIZABLE: ${sqlIdent(name)} cannot use ${refreshPolicy.sql}: " +
              classificationReason(classification, publicationHaving.swap.toOption))
        )
      )
    val effectiveRefreshType     = classification.refreshType
    val classifyReason           = classification.reason
    val effectiveRefreshTypeName = classification.refreshTypeName
    val emitsCascadeViewDelta    = classification.emitsCascadeViewDelta
    profile.timeStep(
      "create_refresh_classification",
      s"compiled_refresh_type=${classification.compileRefreshTypeName};" +
        s"effective_refresh_type=$effectiveRefreshTypeName;reason=$classifyReason"
    ) { () }
    OpenIvmExecutionSpan.recordActiveRefreshClassification(
      compileRefreshType = Some(classification.compileRefreshTypeName),
      effectiveRefreshType = Some(effectiveRefreshTypeName),
      refreshReason = Some(classifyReason)
    )
    OpenIvmInsightEvents.classification(
      spark = spark,
      operationId = profile.refreshId,
      materializedView = metaName(name),
      operation = org.openivm.spark.insights.OpenIvmInsightsContract.Operation.Create,
      compileRefreshType = classification.compileRefreshTypeName,
      effectiveRefreshType = effectiveRefreshTypeName,
      reason = classifyReason,
      emitsCascadeViewDelta = emitsCascadeViewDelta,
      upstreamSnapshotTrigger = classification.upstreamSnapshotTrigger
    )

    val classificationMessage =
      s"[openivm-mv] view='${sqlIdent(name)}' compiled_refresh_type='${classification.compileRefreshTypeName}' " +
        s"effective_refresh_type='$effectiveRefreshTypeName' reason='$classifyReason' " +
        s"emits_cascade_view_delta='$emitsCascadeViewDelta' " +
        MvCommandHelper.pinTelemetryKv(pinTelemetry.status, pinTelemetry.reason, pinTelemetry.pins) +
        classification.upstreamSnapshotTrigger.fold("")(d => s" upstream_snapshot_trigger='$d'")
    if (classification.isDemotionToFullRefresh)
      logError(classificationMessage)
    else
      logInfo(classificationMessage)

    // Incremental maintenance evaluates an expression only for the rows, groups or partitions a
    // refresh touches, so a random or time-dependent one leaves the view diverging from a
    // recompute of its query. A FULL_REFRESH view is recomputed on every refresh and unaffected.
    if (effectiveRefreshType != RefreshTypeCode.FullRefresh) {
      val varying = MvDeterminism.varyingExpressions(clocked.fold(analyzed)(_.plan.frozen))
      if (varying.nonEmpty) {
        val described = varying.map(MvDeterminism.describe).mkString(", ")
        if (FeatureGate.allowNonDeterministic(spark))
          logWarning(
            s"[openivm-mv] view='${sqlIdent(name)}' outcome='non_deterministic_allowed' " +
              s"effective_refresh_type='$effectiveRefreshTypeName' expressions='$described'"
          )
        else
          throw new AnalysisException(
            "_LEGACY_ERROR_TEMP_2273",
            Map(
              "message" -> (s"openivm-spark: materialized view ${sqlIdent(name)} would be maintained " +
                s"incrementally ($effectiveRefreshTypeName), but its query contains random or time-dependent " +
                s"expressions: $described. Incremental maintenance evaluates them only for the rows a refresh " +
                "touches, so the view would diverge from a recompute of its query. Remove them, or set " +
                s"${FeatureGate.AllowNonDeterministicKey}=true to accept that divergence.")
            )
          )
      }
    }

    // Analyze the physical initial load, not column-name prefixes: user projections
    // can legitimately use openivm_* names, while native maintenance adds counts,
    // join keys and null state that must never become public result columns.
    val viewBodySql =
      if (effectiveRefreshType == RefreshTypeCode.FullRefresh || compiled.initialLoadSql.isEmpty) fullQuery
      else sparkInitialLoadSql
    val physicalInitialPlan = profile.timeStep("create_analyze_physical_schema") {
      clocked.fold(spark.sql(viewBodySql).queryExecution.analyzed)(_.plan.frozen)
    }
    val initialCountPlan = DistinctCountPredicates.initial(spark, physicalInitialPlan, effectiveRefreshType)
    val calendarCreateWitness =
      if (
        !forceFull && effectiveRefreshType == RefreshTypeCode.FullRefresh && qualNames.size == 1 &&
        propagation.requiresMvCdf && pinBinding.resolvedPins.isEmpty && !SparkTimeTravelSql.hasSnapshotPin(
          viewBodySql
        ) &&
        spark.sparkContext.getConf.getBoolean(AppendOnlyProjection.EnabledKey, true)
      ) Try {
        val date = AppendOnlyProjection.dateSnapshot(spark, physicalInitialPlan)
        AppendOnlyProjection.dateFilteredPlan(spark, physicalInitialPlan, qualNames.head, date).map(_ => date)
      }.toOption.flatten
      else None
    val physicalOutput = physicalInitialPlan.output
    val requiredColumns =
      MvColumnContract.resolve(spark, properties, analyzed.schema, physicalInitialPlan.schema, publicOutputs)
    val requiresPublicProjection =
      physicalOutput.size != analyzed.output.size ||
        physicalOutput.zip(analyzed.output).exists { case (physical, logical) =>
          !physical.name.equalsIgnoreCase(logical.name) || physical.dataType != logical.dataType
        }

    // Keep every group in the backing table; the public view applies HAVING at read time.
    val havingPred              = rawHavingPred.filter(_ => effectiveRefreshType != RefreshTypeCode.FullRefresh)
    val isHavingViewIncremental = havingPred.nonEmpty
    val topKViewSuffix =
      if (effectiveRefreshType != RefreshTypeCode.FullRefresh && effectiveRefreshType != RefreshTypeCode.Static)
        topKViewSpec.suffixSql
      else None
    val requiresCasePreservingView =
      analyzed.output.exists { column =>
        val public = publicOutputs.publicName(column.name)
        public != public.toLowerCase(java.util.Locale.ROOT)
      } && !catalogPreservesColumnCase(spark)
    // A policy switch may add hidden maintenance columns. Keep the public schema
    // stable across switches without a second materialization or a new Delta ID.
    val usesBackingDataTable =
      forceFull || isHavingViewIncremental || topKViewSuffix.nonEmpty || requiresPublicProjection ||
        requiresCasePreservingView || publicOutputs.nonEmpty
    val dataIdent: TableIdentifier =
      if (usesBackingDataTable) dataTableId(name) else name
    // A managed lakehouse catalog (Fabric) ignores the `LOCATION` clause and
    // materialises a catalog table inside its managed area keyed by the table
    // NAME. When the MV's user-facing object is a VIEW over a separate backing
    // table the registered identifier is `<mv>__ivm_data`, so the relation that
    // actually exists is `<managedTablesRoot>/<db>/<mv>__ivm_data` while
    // `mvLocation(name)` points at `<managedTablesRoot>/<db>/<mv>`. The path
    // OpenIVM intended could then never equal the path that exists, so the
    // registration probe failed closed on the first CREATE *and* on every retry
    // — the node could never recover. Derive the backing table's path from the
    // identifier that is actually registered so the data write, the named
    // registration and the identity probe all address exactly one physical
    // Delta table. Identical to `location` whenever the MV owns its own data
    // table (`dataIdent == name`), which is every non-backing-table layout.
    val dataLocation: String =
      if (dataIdent == name) location else mvLocation(spark, replacementIdent(dataIdent))
    if (recovery.isDefined) {
      val fresh = new Path(dataLocation)
      require(
        archived.forall(_.backed == usesBackingDataTable) &&
          !fresh.getFileSystem(spark.sessionState.newHadoopConf()).exists(fresh),
        "Recovery needs a fresh Delta location and matching layout"
      )
    }
    if (replaced.isEmpty && archived.isEmpty && usesBackingDataTable && spark.catalog.tableExists(sqlIdent(name)))
      throw new AnalysisException("TABLE_OR_VIEW_ALREADY_EXISTS", Map("relationName" -> sqlIdent(name)))
    if (replaced.isEmpty && archived.isEmpty && recovery.isEmpty)
      reclaimUncommittedCreate(spark, name, dataIdent, dataLocation).foreach { reclaimed =>
        logWarning(
          s"[openivm] CREATE of ${sqlIdent(name)} removed $reclaimed, which an interrupted CREATE left at " +
            s"$dataLocation without a committed Delta version"
        )
      }

    // Persist internal metadata alongside any user-provided properties.
    val baseProps  = if (forceFull) Map.empty[String, String] else Map("_ivm_group_keys" -> groupKeys.mkString(","))
    val countProp  = if (forceFull) Map.empty[String, String] else countStarAlias.map(a => "_ivm_count_col" -> a).toMap
    val havingProp = havingPred.map(p => "_ivm_having_pred" -> p).toMap
    val backingViewProp =
      topKViewSuffix.map(MvMetadata.BackingViewSuffixKey -> _).toMap ++
        (if (usesBackingDataTable) Map(MvMetadata.BackingDataTableKey -> "true") else Map.empty)
    val clusterColsProp   = MvMetadata.clusterColumnsProperties(clusterColumns)
    val cascadeDeltaProps = MvMetadata.cascadeViewDeltaProperties(emitsCascadeViewDelta)
    val classificationProps =
      MvMetadata.refreshClassificationProperties(
        compileRefreshTypeName = classification.compileRefreshTypeName,
        refreshReason = classifyReason
      )
    // Persisted so a REFRESH reports the same pin status without re-deriving it
    // from the generated delta statements, which never carry the clause.
    val timeTravelPinProps =
      MvMetadata.timeTravelPinProperties(pinTelemetry.status, pinTelemetry.pins, pinTelemetry.reason)
    // Physical identity (normalized dataPath + Delta metadata id + version) of
    // every resolved pinned source, so REFRESH/ADVANCE can detect a
    // drop/recreate or repoint of a frozen relation independently of the pin
    // clause text.
    val pinIdentityProps = SparkTimeTravelSql.pinnedSourceIdentityProperties(
      SparkTimeTravelSql.ResolvedSnapshotPinBindings(
        qualNames,
        pinBinding.operationalIdentities,
        pinBinding.resolvedPins
      )
    )

    // Fingerprint the columns the query reads from each source + every upstream
    // MV's identity hash. Captures schema drift that matters to this view AND
    // upstream-body drift (DROP + recreate with same schema but different body).
    val mvIdentityBySource: Map[String, String] =
      upstreamMvByQual.map { case (qn, m) => qn -> MvCatalog.mvIdentity(m) }
    val readColumns     = Some(SourceReadColumns.of(analyzed)).filter(_.keySet == qualSchemas.keySet)
    val fingerprint     = MvCatalog.schemaFingerprint(qualSchemas, mvIdentityBySource, readColumns.getOrElse(Map.empty))
    val readColumnProps = readColumns.fold(Map.empty[String, String])(SourceReadColumns.properties(_, qualSchemas))

    // Persist the raw DuckDB-CLI compile result behind the schema/tier-keyed
    // cache gate.  The cached SQL is shape-stable only: REFRESH still invokes
    // SparkRefreshRewriter every time, so per-refresh snapshot temp views and
    // scratch Delta paths are always recreated.
    lazy val createCompileTier = compiler.compileCacheTier(createCompileRequest)
    // The compiled initial-load SQL is ALWAYS persisted at CREATE: the FULL_REFRESH
    // arity fix (count-monoid MVs re-routed to FULL_REFRESH) reads
    // `CompiledInitialLoadSqlKey` to reproduce hidden bookkeeping columns,
    // independent of the compile-cache feature flag. Only the per-(fingerprint,tier)
    // cache properties are gated by the flag.
    val initialLoadProps =
      if (compiled.initialLoadSql.nonEmpty)
        Map(MvMetadata.CompiledInitialLoadSqlKey -> compiled.initialLoadSql) ++
          (if (effectiveRefreshType != RefreshTypeCode.FullRefresh)
             Map(SparkExpressionPrepass.RestoredInitialLoadProperty -> viewBodySql)
           else Map.empty[String, String])
      else Map.empty[String, String]
    val cacheCompiledProps =
      if (
        !FeatureGate.compileClassificationCacheEnabled(spark) || effectiveRefreshType == RefreshTypeCode.FullRefresh ||
        effectiveRefreshType == RefreshTypeCode.Static || clocked.nonEmpty
      )
        Map.empty[String, String]
      else
        MvMetadata.withCompileCacheGeneration(Map.empty, compiler.cacheGeneration) ++
          MvMetadata.compiledProperties(
            fingerprint,
            createCompileTier,
            compiled.sql,
            compiled.initialLoadSql,
            compiled.refreshType,
            compiled.refreshTypeName
          )
    val staticIgnoresBinaryStyle = effectiveRefreshType == RefreshTypeCode.Static &&
      !FullSourceSnapshot.usesBinary(analyzed) && !FullSourceSnapshot.usesBinary(physicalInitialPlan)
    val staticSettings =
      if (effectiveRefreshType == RefreshTypeCode.Static)
        Some(FullSourceSnapshot.settings(spark, ignoreBinaryOutputStyle = staticIgnoresBinaryStyle))
      else None
    val compiledProps = initialLoadProps ++ cacheCompiledProps
    val fullSourceSnapshot =
      if (forceFull) FullSourceSnapshot.capture(spark, qualNames, physicalInitialPlan) else None
    // Capture per-source watermarks BEFORE the MV's initial CTAS so the first
    // REFRESH ignores any staging rows / Delta versions that pre-date this MV
    // (otherwise we'd double-apply upstream view-deltas this MV already
    // absorbed via the CTAS).  Encoded opaquely so the same property key
    // round-trips both `intercept`-mode timestamps and `cdf`-mode versions.
    var cdfCreateSnapshots = Option.empty[CdfCreateSnapshots.Captured]
    val protectBeforeLoad  = propagation.requiresDmlInterception && !forceFull && qualNames.nonEmpty
    // FULL reads source snapshots, not intercept cuts, and a reused load records no FULL snapshot.
    def reusableLoad(properties: Map[String, String]): Map[String, String] =
      if (!forceFull) properties
      else
        properties.filterNot { case (key, value) =>
          key.startsWith(MvMetadata.WatermarkKeyPrefix) && value.startsWith("t:")
        }
    // The binding this declaration would certify if it reused the load: the same name, query, definition
    // identity and parents that publication binds. Another declaration cannot adopt the load.
    if (replaced.isEmpty)
      reclaimInterruptedCreate(
        spark,
        name,
        dataIdent,
        dataLocation,
        Some { load =>
          val definition = load.get(DeltaSourcePolicy.Property).map(_ => DeltaInputs.definition(load))
          val declared = MvMetadata(
            name = name,
            querySql = originalQueryText,
            refreshType = effectiveRefreshType,
            refreshTypeName = effectiveRefreshTypeName,
            lastVersion = -1L,
            sourceTables = qualNames,
            sourceSchemaFingerprint = fingerprint,
            location = dataLocation,
            createdAt = new Timestamp(0L),
            properties = properties.filter(_._1 == MvMetadata.DefinitionIdentityKey) ++
              definition.map(MvMetadata.DefinitionIdentityKey -> _)
          )
          materializedCreateBinding(
            name,
            originalQueryText,
            MvCatalog.mvIdentity(declared),
            StreamingDependencyWitness.sourceProperties(managedParents)(StreamingDependencyWitness.SourcesKey)
          )
        }
      )
    val recoveredLoad =
      recoverCreateWatermarkProperties(spark, dataLocation, Some(name -> dataIdent)).map(reusableLoad)
    val watermarkProps = profile.timeStep("create_capture_watermarks", s"sources=${qualNames.size}") {
      val pinnedVersions = SparkTimeTravelSql.resolvedVersionPins(pinBinding.resolvedPins)
      val pinnedWatermarks = MvMetadata.changeWatermarkProperties(
        pinnedVersions.map { case (source, version) => source -> ChangeWatermark.DeltaVersion(version) }
      )
      recoveredLoad match {
        case Some(recovered) =>
          pinnedWatermarks.foreach { case (key, expected) =>
            if (!recovered.get(key).contains(expected))
              throw new IllegalStateException(
                s"Existing Delta path $dataLocation has a CREATE consumption watermark inconsistent with " +
                  s"the requested pin ($key expected $expected, found ${recovered.getOrElse(key, "missing")}); " +
                  "refusing to reuse data from an unproved snapshot"
              )
          }
          // Check before prepareCreateAsync: re-creating a missing edge now cannot undo an earlier prune.
          if (
            protectBeforeLoad && !(recovered.contains(InterceptLoadKey) &&
              MvCatalog.protectsLoad(
                spark,
                name,
                qualNames,
                interceptLoadEdge(originalQueryText, qualNames, recovered, dataLocation)
              ))
          )
            throw new IllegalStateException(s"Refusing to reuse an unprotected intercept CREATE at $dataLocation")
          if (
            !protectBeforeLoad && recovered.exists { case (key, value) =>
              key.startsWith(MvMetadata.WatermarkKeyPrefix) && value.startsWith("t:")
            }
          )
            throw new IllegalStateException(s"Unverified intercept watermarks at $dataLocation")
          if (propagation.mode == ChangeFeedMode.Cdf && !recovered.contains(CdfCreateSnapshots.Property))
            throw new IllegalStateException(
              s"Existing Delta path $dataLocation lacks a verified CREATE source snapshot; refusing CDF recovery"
            )
          CdfCreateSnapshots.verifyRecovered(spark, recovered, qualNames)
          require(
            recovered.contains(DeltaSourcePolicy.Property) == sourceRules.nonEmpty,
            "CREATE source options changed"
          )
          require(recovered.contains(ClockedCdf.Property) == clocked.isDefined, "CREATE clock proof changed")
          require(
            !clocked.exists(_.usesRanges) || recovered.contains(RangeAggregateState.Property),
            "Cannot recover a range aggregate without its group state"
          )
          clocked.foreach { program =>
            val original = if (sourceRules.nonEmpty) DeltaInputs.expanded(analyzed) else analyzed
            val signed   = ClockedCdf.settings(spark, originalQueryText, original, analyzed, Some(recovered))
            val instant  = signed.previous(recovered)
            if (signed.lenient) {
              val conf = spark.sessionState.conf
              require(
                !conf.ignoreCorruptFiles && !conf.ignoreMissingFiles,
                "CREATE recovery requires strict file reads"
              )
              require(!program.usesRanges, "Cannot verify a lenient range-state baseline")
            }
            lazy val target = DeltaLog.forTable(spark, new Path(dataLocation)).update()
            val subscription = recovered.get(DeltaSourcePolicy.Property).map { saved =>
              val current = CdfCreateSnapshots.capture(spark, qualNames, qualSchemas, Nil, physicalInitialPlan)
              val stamp   = recovered.updated(MvMetadata.TargetDeltaTableIdKey, target.metadata.id)
              val scope =
                DeltaInputPlan.batch(spark, name, originalQueryText, analyzed, current, sourceRules, Some(stamp))
              DeltaInputPlan.validate(spark, approval, Some(scope))
              DeltaInputs.recorded(
                spark,
                metaName(name),
                analyzed,
                SourceReadColumns.recorded(stamp, qualNames).fold(SourceReadColumns.of(analyzed))(_.read),
                current,
                saved,
                scope.digest,
                LatestDistinctSnapshot.textSource(program.plan),
                proveRetained = signed.lenient
              )
            }
            if (signed.lenient) {
              val vector = CdfCreateSnapshots.decode(recovered(CdfCreateSnapshots.Property))
              val prior  = CdfCreateSnapshots.recorded(spark, vector, qualNames, qualSchemas, original)
              val cut    = subscription.getOrElse(prior)
              require(cut.versions == prior.versions, "Recovered input cursor differs from the CREATE snapshot")
              ClockedCdf.verifyBaseline(spark, original, instant, cut, target, target.version)
            }
          }
          recovered
        case None =>
          if (propagation.mode == ChangeFeedMode.Cdf) {
            val captured = CdfCreateSnapshots.capture(
              spark,
              qualNames,
              qualSchemas,
              pinBinding.resolvedPins,
              physicalInitialPlan
            )
            cdfCreateSnapshots = Some(captured)
            val subscription =
              if (sourceRules.isEmpty) Map.empty[String, String]
              else {
                val scope = DeltaInputPlan.batch(spark, name, originalQueryText, analyzed, captured, sourceRules)
                DeltaInputPlan.validate(spark, approval, Some(scope))
                DeltaInputs.create(spark, metaName(name), sourceRules, captured, scope)
              }
            MvMetadata.changeWatermarkProperties(
              captured.versions.map { case (source, version) => source -> ChangeWatermark.DeltaVersion(version) }
            ) ++ captured.properties ++ clocked.toSeq.flatMap(_.state) ++ subscription ++
              WindowPartitionKeys.baselineSettings(
                spark,
                effectiveRefreshType,
                clocked.nonEmpty,
                physicalInitialPlan,
                projectedUnion = !usesBackingDataTable && WindowPartitionKeys.projectedDistinctUnion(analyzed),
                repairQuery = Some(analyzed)
              )
          } else {
            val tracked = qualNames.filterNot(pinnedVersions.contains)
            if (!forceFull && propagation.requiresDmlInterception) SourceChangeLedger.reconcile(spark, tracked)
            val load =
              if (protectBeforeLoad) Map(InterceptLoadKey -> UUID.randomUUID().toString)
              else Map.empty[String, String]
            val settings = WindowPartitionKeys.baselineSettings(
              spark,
              effectiveRefreshType,
              clocked.nonEmpty,
              physicalInitialPlan,
              projectedUnion = false,
              repairQuery = Some(analyzed)
            )
            MvMetadata.changeWatermarkProperties(
              propagation.currentWatermarks(spark, tracked)
            ) ++ pinnedWatermarks ++ load ++ settings
          }
      }
    }
    val initialClock =
      if (
        !forceFull && effectiveRefreshType == RefreshTypeCode.FullRefresh &&
        pinBinding.resolvedPins.isEmpty && !SparkTimeTravelSql.hasSnapshotPin(viewBodySql)
      )
        cdfCreateSnapshots.flatMap(StatementClockProjection.capture(spark, originalQueryText, initialCountPlan, _))
      else None
    val initialSet =
      if (
        !forceFull && effectiveRefreshType == RefreshTypeCode.FullRefresh &&
        pinBinding.resolvedPins.isEmpty && !SparkTimeTravelSql.hasSnapshotPin(viewBodySql)
      )
        cdfCreateSnapshots.flatMap(RollingSetAppend.capture(spark, originalQueryText, physicalInitialPlan, _))
      else None
    val watermarksBySource = watermarkProps.toSeq.flatMap { case (key, value) =>
      ChangeWatermark
        .decodeDeltaVersion(value)
        .map(version => key.stripPrefix(MvMetadata.WatermarkKeyPrefix) -> version.version)
    }.toMap
    // A retry can see newer source heads. Verify the saved groups against
    // the versions that produced the committed rows, without reseeding.
    watermarkProps.get(RangeAggregateState.Property).foreach { stamp =>
      val current =
        CdfCreateSnapshots.capture(spark, qualNames, qualSchemas, pinBinding.resolvedPins, physicalInitialPlan)
      val baseline = current.atVersions(watermarksBySource)
      RangeAggregateState.verifyRecovered(spark, dataLocation, initialCountPlan, baseline, stamp)
    }
    if (OpenIvmExecutionSpan.hasActiveExport) {
      val sourceVersions = telemetrySourceVersions(spark, qualNames, watermarksBySource)
      OpenIvmExecutionSpan.recordActiveSourceVersions(sourceVersions)
      OpenIvmInsightEvents.sourceVersions(
        spark,
        profile.refreshId,
        metaName(name),
        org.openivm.spark.insights.OpenIvmInsightsContract.Operation.Create,
        "source_versions",
        sourceVersions
      )
    } else {
      OpenIvmInsightEvents.sourceVersions(
        spark,
        profile.refreshId,
        metaName(name),
        org.openivm.spark.insights.OpenIvmInsightsContract.Operation.Create,
        "source_versions",
        telemetrySourceVersions(spark, qualNames, watermarksBySource)
      )
    }
    val userProps = properties -- Seq(
      StreamingDependencyWitness.SourcesKey,
      StreamingDependencyWitness.CreateKey,
      MvMetadata.BackingViewSuffixKey,
      MvMetadata.RefreshPolicyKey,
      DistinctPresence.Property,
      ClockedCdf.Property,
      RangeAggregateState.Property
    ) -- WindowPartitionKeys.SettingsKeys
    // Authoritative direct managed-MV dependency map: resolve which sources are
    // managed MVs by PHYSICAL Delta identity (never lexical name matching) and
    // persist a strict, versioned map so REFRESH/ADVANCE can take the upstream
    // consumer-visibility barrier locks without re-enumerating the catalog. An
    // empty map is persisted explicitly to positively prove a base-only view.
    val mvDependencyMapProps =
      profile.timeStep("create_resolve_direct_mv_dependency_map", s"sources=${qualNames.size}") {
        val dependencies = resolveDirectMvDependencies(spark, name, qualNames, Some(analyzed))
        dependencies.foreach { dep =>
          MvCatalog
            .lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(dep.key))
            .foreach(requireAcknowledgedUpstream(spark, metaName(name), _))
        }
        mvDependencyMapProperties(dependencies)
      }
    val groupedWindowPlan =
      if (
        clocked.isEmpty && FeatureGate.groupedWindowStateEnabled(
          spark
        ) && effectiveRefreshType == RefreshTypeCode.WindowPartition &&
        propagation.requiresMvCdf && !propagation.requiresDmlInterception && pinBinding.resolvedPins.isEmpty &&
        topKViewSuffix.isEmpty
      )
        profile.timeStep("create_grouped_window_compile") {
          GroupedWindowStatePlan.create(spark, metaName(name), originalQueryText, qualNames, qualSchemas, compiler)
        }
      else None
    if (replaced.isDefined && groupedWindowPlan.nonEmpty)
      MaterializedViewReplacement.reject(name, "the new definition maintains grouped-window state")
    val distinctPresenceProps =
      if (
        spark.sparkContext.getConf.getBoolean(DistinctPresence.EnabledKey, false) &&
        effectiveRefreshType == RefreshTypeCode.AggregateGroup && topKViewSuffix.isEmpty && !publicOutputs.nonEmpty &&
        qualNames.size == 1 && pinBinding.resolvedPins.isEmpty && readMvDependencyMap(mvDependencyMapProps).exists(
          _.isEmpty
        ) &&
        DistinctPresence.supports(spark, analyzed, physicalInitialPlan.schema, qualNames.head)
      ) Map(DistinctPresence.Property -> "true")
      else Map.empty[String, String]
    val allProps =
      userProps ++ baseProps ++ countProp ++ havingProp ++ backingViewProp ++ clusterColsProp ++ cascadeDeltaProps ++
        queryShapeProps ++ classificationProps ++ timeTravelPinProps ++ pinIdentityProps ++ compiledProps ++
        watermarkProps ++ mvDependencyMapProps ++ groupedWindowPlan.toSeq.flatMap(_.properties) ++
        watermarkProps
          .get(DeltaSourcePolicy.Property)
          .map(_ => MvMetadata.DefinitionIdentityKey -> DeltaInputs.definition(watermarkProps)) ++
        publicOutputs.properties ++ distinctPresenceProps ++ MvMetadata.refreshPolicyProperties(refreshPolicy) ++
        readColumnProps ++
        staticSettings.map(_ => FullSourceSnapshot.StaticIgnoresBinaryStyleKey -> staticIgnoresBinaryStyle.toString) +
        (MvMetadata.CreateRefreshIdKey -> profile.refreshId) + RecomputeDiff.InternalNames
    val now = new Timestamp(System.currentTimeMillis())

    val meta = MvMetadata(
      name = name,
      querySql = originalQueryText,
      refreshType = effectiveRefreshType,
      refreshTypeName = effectiveRefreshTypeName,
      lastVersion = -1L,
      sourceTables = qualNames,
      sourceSchemaFingerprint = fingerprint,
      location = dataLocation,
      createdAt = now,
      properties = allProps ++ StreamingDependencyWitness.sourceProperties(managedParents)
    )

    val windowClusterCols =
      if (effectiveRefreshType == RefreshTypeCode.WindowPartition && FeatureGate.windowClusterPruneEnabled(spark))
        resolvedWindowPartitionColumns(analyzed)
      else None
    // A user-supplied `CLUSTER BY` (#24) overrides the window-partition
    // auto-prune columns; otherwise fall back to the window-prune behaviour.
    val effectiveClusterCols: Option[Seq[String]] =
      if (partitionColumns.nonEmpty) {
        require(clusterColumns.isEmpty, "PARTITIONED BY and CLUSTER BY cannot be used together on a materialized view")
        None
      } else if (clusterColumns.nonEmpty) Some(clusterColumns)
      else windowClusterCols
    val layoutClause =
      if (partitionColumns.nonEmpty)
        s"PARTITIONED BY (${partitionColumns.map(c => s"`${c.replace("`", "``")}`").mkString(", ")}) "
      else
        effectiveClusterCols
          .filter(_.nonEmpty)
          .map(cols => s"CLUSTER BY (${cols.map(c => s"`${c.replace("`", "``")}`").mkString(", ")}) ")
          .getOrElse("")

    // A retried load keeps its captured CDF snapshot only as recovered properties.
    val cdfCreate = cdfCreateSnapshots.isDefined || watermarkProps.contains(CdfCreateSnapshots.Property)
    val wrapperGeneration =
      if (
        replaced.isEmpty && usesBackingDataTable && cdfCreate && groupedWindowPlan.isEmpty &&
        sourceOptions.isEmpty && clocked.isEmpty && CreateRecoveryProof.supportsWrapper(spark, name)
      )
        Map(CreateRecoveryProof.Generation -> UUID.randomUUID().toString)
      else Map.empty[String, String]
    // A load that records a CREATE proof is marked, so a load that lost its proof is not taken for a legacy one.
    val proofRequired =
      if (
        replaced.isEmpty && propagation.mode == ChangeFeedMode.Cdf &&
        (!usesBackingDataTable || StreamingDependencyWitness.configured(spark)) &&
        RefreshEvidence.viewDefinitions(analyzed).isDefined
      )
        Map(CreateRecoveryProof.RequiredKey -> "true")
      else Map.empty[String, String]
    val nonce = if (StreamingDependencyWitness.configured(spark)) Some(UUID.randomUUID().toString) else None
    val createBinding =
      if (nonce.isEmpty) ""
      else
        materializedCreateBinding(
          name,
          originalQueryText,
          MvCatalog.mvIdentity(meta),
          meta.properties(StreamingDependencyWitness.SourcesKey)
        )
    val requiredDataTableProps = wrapperGeneration ++ proofRequired ++
      FeatureGate.mvDataTblProperties(spark, effectiveClusterCols.getOrElse(Nil)) ++
      (if (sourceRules.nonEmpty) Map("delta.enableChangeDataFeed" -> "true") else Map.empty[String, String]) ++
      (if (
         effectiveRefreshType == RefreshTypeCode.AggregateGroup &&
         usesBackingDataTable && havingPred.isEmpty && topKViewSuffix.isEmpty &&
         !propagation.requiresMvCdf
       ) Map("delta.enableChangeDataFeed" -> "true")
       else Map.empty[String, String]) ++
      // The CREATE recipe on Delta outlives changes to the rows. A retry that merely registers
      // an existing path must not recover an invalidated window proof from that recipe.
      (watermarkProps - WindowPartitionKeys.WindowSettingsKey) +
      (CreateRecoveryWatermarksMarker -> "true") ++
      staticSettings.map(FullSourceSnapshot.StaticSettingsKey -> _) ++
      nonce.map(StreamingDependencyWitness.CreateKey -> _)
    var rangeBaseline = Option.empty[RangeAggregateState.Prepared]
    val requiredDataTablePropKeys =
      (requiredDataTableProps.keySet + RangeAggregateState.Property).map(_.toLowerCase(java.util.Locale.ROOT))
    val baseTableProps =
      userProps.filterNot { case (key, _) =>
        requiredDataTablePropKeys.contains(key.toLowerCase(java.util.Locale.ROOT))
      } ++ requiredDataTableProps
    // The generation is prepared just before the load, after the SQL preview.
    def dataTableProps = baseTableProps ++ rangeBaseline.map(r => RangeAggregateState.Property -> r.stamp)
    def tblPropsClause: String = {
      val tblProps = renderTableProperties(dataTableProps)
      if (tblProps.nonEmpty) s"TBLPROPERTIES (${tblProps.mkString(", ")}) " else ""
    }
    val managedDataTarget =
      spark.conf.getOption("spark.openivm.managedTablesRoot").map(_.trim).filter(_.nonEmpty).map(_ => dataIdent)
    var initialQuery = viewBodySql
    val target       = physicalDataTarget(dataLocation, managedDataTarget)
    def declareSchema: Option[String] =
      if (requiredColumns.isEmpty) None
      else
        Some {
          // Delta CTAS makes every column nullable. Declare the schema first and let Delta
          // enforce it during the load. An interrupted partial load must never be adopted.
          val pendingProps = renderTableProperties(dataTableProps.updated(CreateRecoveryWatermarksMarker, "pending"))
          createDataDefinitionSql(
            dataLocation,
            layoutClause,
            s"TBLPROPERTIES (${pendingProps.mkString(", ")}) ",
            managedDataTarget,
            MvColumnContract.schemaClause(physicalInitialPlan.schema, requiredColumns)
          )
        }
    val sealLoad =
      declareSchema.map(_ => s"ALTER TABLE $target SET TBLPROPERTIES ('$CreateRecoveryWatermarksMarker'='true')")
    def loadSql: String = if (declareSchema.isEmpty)
      createDataWriteSql(dataLocation, layoutClause, tblPropsClause, initialQuery, managedDataTarget)
    else {
      val columns = physicalOutput.map(a => s"`${a.name.replace("`", "``")}`").mkString(", ")
      s"INSERT INTO $target ($columns) $initialQuery"
    }
    def dataWriteSql: String = (declareSchema.toSeq ++ Seq(loadSql) ++ sealLoad.toSeq).mkString(";\n")
    archived.filter(_.backed).foreach(RestoredGeneration.detachWrapper(spark, name, _))
    val rebind = archived.filterNot(_.backed)
    val catalogRegistrationSql =
      if (rebind.isDefined) s"ALTER TABLE ${sqlIdent(dataIdent)} SET LOCATION '${dataLocation.replace("'", "\\'")}'"
      else createCatalogRegistrationSql(dataIdent, dataLocation)
    val preexistingCatalogRegistration =
      replaced.isEmpty && rebind.isEmpty && profile.timeStep("create_validate_catalog_registration") {
        validateCatalogRegistration(spark, dataIdent, dataLocation, requireExists = false)
      }
    // Wipe stray files from a previous aborted CREATE so Delta's
    // "non-empty location, not a Delta table" check does not fail dbt
    // retries after an OOM-aborted initial load (see exp-000 SF=100
    // forensics — trades_history failed 24× over 87 minutes because the
    // location had non-Delta Parquet from a prior partial write).
    profile.timeStep("create_cleanup_stale_location") {
      cleanupStaleMvLocation(spark, dataLocation)
    }
    val preexistingDeltaPath = profile.timeStep("create_probe_existing_delta_path") {
      DeltaTable.isDeltaTable(spark, dataLocation)
    }
    // Matching rows, SQL and schema cannot show that no catalog generation published these rows.
    if (preexistingDeltaPath && replaced.isEmpty)
      CreatePublicationLedger.requireUnpublished(
        spark,
        dataLocation,
        DeltaTableVersion.requireSnapshot(spark, dataLocation).metadata.id
      )
    val protectedCreate = replaced.isEmpty &&
      (!usesBackingDataTable || StreamingDependencyWitness.configured(spark) || preexistingCatalogRegistration)
    val cdf = propagation.mode == ChangeFeedMode.Cdf
    if (protectedCreate && !cdf && watermarkProps.contains(CdfCreateSnapshots.Property))
      throw new IllegalStateException("CREATE change feed differs from the committed data")
    val createProof =
      if (protectedCreate && cdf)
        Some(new CreateRecoveryProof(spark, this, analyzed, fingerprint, dataLocation, usesBackingDataTable))
      else None
    val recovering = createProof.filter(_ => preexistingDeltaPath).map { proof =>
      val target = DeltaTableVersion.requireSnapshot(spark, dataLocation)
      proof.verify(target, preexistingCatalogRegistration)
      target.metadata.id -> target.version
    }
    val rollbackOwnedArtifactsOnFailure = !preexistingCatalogRegistration && !preexistingDeltaPath
    var dataWriteMs                     = 0L
    var dataWriteDetail                 = ""
    var catalogPublicationMs            = 0L
    var reusedDeltaPath                 = false
    var committedStaticSettings         = staticSettings
    // Delta identity of the backing table this operation actually wrote, used
    // to prove the catalog registration resolved to that exact table.
    var writtenDataTableId: Option[String]      = None
    var provenLoad                              = Option.empty[(String, Long)]
    var createdPublicView: Option[CatalogTable] = None
    var publicationCommitted                    = false
    var publicationRecorded                     = false
    var pendingEdges                            = Option.empty[MvMetadata]
    var replacementWindow                       = Option.empty[OpenIvmStateBarrier.ReplacementWindow]
    var groupedInitial                          = Option.empty[GroupedWindowStatePlan.Initial]
    var groupedInitialView                      = Option.empty[String]
    var cdfInitialView                          = Option.empty[String]
    // An interval or cumulative grid is written by many tasks and relies on
    // Delta compacting it straight after the load.
    var gridInitialLoad         = false
    var deferredCompactionFiles = Option.empty[Long]
    // CREATE PRE: re-verify each pinned source's physical identity at its
    // verified path immediately before the initial CTAS. A drop/recreate between
    // pin resolution and the write is a rebind and hard-fails before any owned
    // artifact exists (SourceIdentityRebindingException, never demoted).
    if (createPinnedIdentities.nonEmpty)
      verifyPinnedSourceIdentitiesAtPath(spark, name, createPinnedIdentities)
    var preparedMetadata  = Option.empty[MvCatalog.PreparedCreate]
    val createClockMicros = EvaluationClock.now()
    var createClock       = EvaluationClock.NotEvaluated
    val preparationProof =
      if (protectBeforeLoad)
        interceptLoadEdge(originalQueryText, qualNames, watermarkProps, dataLocation, adoptable = replaced.isEmpty)
      else UUID.randomUUID().toString
    def discardIfRolledBack(): Unit = {
      // Artifact deletion is best effort. Never unprotect a CTAS that could still be retried.
      val path = new Path(dataLocation)
      if (!path.getFileSystem(spark.sessionState.newHadoopConf()).exists(path))
        MvCatalog.discardPreparation(spark, name, meta.sourceTables, preparationProof)
    }
    // Held from before the edges exist until publication or rollback. While it is held, another
    // driver's prune keeps every stage of the load's sources.
    val loadLease =
      if (protectBeforeLoad) Some(CreateLoadLease.acquire(spark, watermarkProps(InterceptLoadKey))) else None
    try {
      // The check above ran before the lease. A prune retires a load edge only while it holds the lease.
      if (
        protectBeforeLoad && recoveredLoad.exists(recovered =>
          !MvCatalog.protectsLoad(
            spark,
            name,
            qualNames,
            interceptLoadEdge(originalQueryText, qualNames, recovered, dataLocation)
          )
        )
      )
        throw new IllegalStateException(s"Refusing to reuse an unprotected intercept CREATE at $dataLocation")
      def startPreparation(): Unit =
        preparedMetadata = Some(MvCatalog.prepareCreateAsync(spark, name, meta.sourceTables, preparationProof))
      def awaitPreparation(): Unit = {
        val preparationMs = profile.timeStep(
          "create_prepare_metadata",
          s"sources=${meta.sourceTables.size};overlapped_with_data_write=${replaced.isEmpty && !protectBeforeLoad}"
        ) {
          preparedMetadata.fold(0L)(_.await())
        }
        profile.appendStep("create_prepare_metadata_background", "", preparationMs)
      }
      if ((replaced.isEmpty && recovering.isEmpty) || protectBeforeLoad) {
        startPreparation()
        if (protectBeforeLoad) awaitPreparation()
      }
      def registerData(): Unit =
        try {
          profile.timeStep(
            "create_mv_catalog_registration",
            s"data_table=${sqlIdent(dataIdent)}"
          ) {
            CreateCatalogPublicationAdmission.withPermit(spark) {
              val publicationT0        = System.nanoTime()
              var publicationSucceeded = false
              try {
                rebind.foreach(RestoredGeneration.requireRebind(spark, name, _))
                spark.sql(catalogRegistrationSql)
                sqlLog.recordExecutedStatement(catalogRegistrationSql)
                // The registration must resolve to the exact Delta table this
                // operation just wrote — same path AND same Delta metadata.id.
                // A managed catalog that relocated or substituted the relation
                // still fails closed here.
                validateCatalogRegistration(
                  spark,
                  dataIdent,
                  dataLocation,
                  requireExists = true,
                  expectedTableId = writtenDataTableId
                )
                publicationSucceeded = true
              } finally {
                catalogPublicationMs = (System.nanoTime() - publicationT0) / 1000000L
                sqlLog.record(
                  category = "catalog_registration",
                  stmtOrder = 1,
                  attemptIdx = 0,
                  stmtKind = "ddl",
                  sql = catalogRegistrationSql,
                  durationMs = catalogPublicationMs,
                  succeeded = publicationSucceeded
                )
              }
            }
          }
        } finally {
          profile.appendStep(
            "create_hive_catalog_publication",
            s"data_table=${sqlIdent(dataIdent)}",
            catalogPublicationMs
          )
        }

      CommandLocalState.withDmlBypass {
        try {
          try {
            profile.timeStep(
              "create_mv_initial_load",
              s"refresh_type=${compiled.refreshTypeName};init_sql_bytes=${dataWriteSql.length}"
            ) {
              reusedDeltaPath = DeltaTable.isDeltaTable(spark, dataLocation)
              require(recovery.isEmpty || !reusedDeltaPath, "Recovery location changed before initial load")
              if (protectBeforeLoad && reusedDeltaPath != recoveredLoad.isDefined)
                throw new IllegalStateException(s"Intercept CREATE data changed before load at $dataLocation")
              if (createProof.isDefined && reusedDeltaPath != preexistingDeltaPath)
                throw new IllegalStateException("CREATE target changed during recovery")
              if (reusedDeltaPath) {
                val recovered = recoverCreateWatermarkProperties(spark, dataLocation).map(reusableLoad).getOrElse {
                  throw new IllegalStateException(s"Existing CREATE data at $dataLocation disappeared")
                }
                if (recovered != watermarkProps)
                  throw new IllegalStateException(
                    s"Existing CREATE data at $dataLocation has different source watermarks; refusing publication"
                  )
                CdfCreateSnapshots.verifyRecovered(spark, recovered, qualNames)
              }
              if (!reusedDeltaPath) {
                nonce.foreach(n =>
                  StreamingDependencyWitness.beginMaterializedCreate(spark, dataLocation, createBinding, n)
                )
                groupedInitial = groupedWindowPlan.flatMap { plan =>
                  profile.timeStep("create_grouped_window_state") {
                    plan.initial(
                      watermarksBySource,
                      StructType(physicalOutput.map(a => StructField(a.name, a.dataType, a.nullable, a.metadata)))
                    )
                  }
                }
                groupedInitial.foreach { initial =>
                  val temp = "openivm_grouped_initial_" + UUID.randomUUID().toString.replace("-", "")
                  initial.rows.createOrReplaceTempView(temp); groupedInitialView = Some(temp)
                  initialQuery = s"SELECT * FROM `$temp`"
                }
                if (groupedInitial.isEmpty) cdfCreateSnapshots.foreach { snapshots =>
                  val temp        = "openivm_cdf_initial_" + UUID.randomUUID().toString.replace("-", "")
                  val rangeGroups = clocked.exists(_.usesRanges)
                  if (
                    !forceFull && (effectiveRefreshType == RefreshTypeCode.FullRefresh || rangeGroups) &&
                    pinBinding.resolvedPins.isEmpty && !SparkTimeTravelSql.hasSnapshotPin(viewBodySql) &&
                    RangeAggregateState.candidate(initialCountPlan)
                  ) {
                    rangeBaseline = profile.timeStep("range_input_groups_initial") {
                      RangeAggregateState.attempt(spark, dataLocation, initialCountPlan, snapshots, None, Nil)
                    }
                  }
                  require(!rangeGroups || rangeBaseline.nonEmpty, "Could not seed range groups")
                  val initial = rangeBaseline.map(_.rows).getOrElse(snapshots.initialRows(spark, initialCountPlan))
                  // Apply the refresh transforms to the same pinned inputs on first load, too.
                  val grouped =
                    if (effectiveRefreshType == RefreshTypeCode.FullRefresh && rangeBaseline.isEmpty)
                      GroupedIntegerCount(initial)
                    else if (effectiveRefreshType == RefreshTypeCode.GroupRecompute && qualNames.size == 1) {
                      val merged = SharedMaxByAggregateRule.initial(initial)
                      if (merged ne initial) profile.appendStep("create_shared_max_by", "", 0L)
                      merged
                    } else initial
                  val interval =
                    if (
                      effectiveRefreshType == RefreshTypeCode.WindowPartition &&
                      MvDeterminism.varyingExpressions(initialCountPlan).isEmpty
                    )
                      // Initial clustering can compact the grid immediately, even below
                      // the normal file threshold. Split spans only on refresh.
                      IntervalGridJoin
                        .rewrite(grouped)
                        .map { grid =>
                          profile.appendStep("create_interval_grid", s"tasks=${grid.writers}", 0L)
                          grid
                        }
                        .orElse {
                          if (
                            initialCountPlan
                              .exists(_.isInstanceOf[Generate]) && initialCountPlan.exists(_.isInstanceOf[Aggregate])
                          )
                            CumulativeGridJoin.rewrite(grouped, unpartitioned = false).map { grid =>
                              profile.appendStep("create_cumulative_grid", "", 0L)
                              grid
                            }
                          else None
                        }
                    else None
                  if (grouped ne initial) profile.appendStep("create_grouped_integer_count", "", 0L)
                  val prepared = interval.map(_.rows).getOrElse(grouped)
                  gridInitialLoad = interval.isDefined
                  val input =
                    if (effectiveRefreshType == RefreshTypeCode.FullRefresh) FixedDurationAdd(prepared)
                    else prepared
                  if (input ne prepared) profile.appendStep("create_fixed_duration", "", 0L)
                  val output =
                    if (interval.isDefined) input
                    else
                      CompactCdfWrite(input) { writers =>
                        profile.appendStep("create_compact_writers", s"writers=$writers", 0L)
                      }
                  val (rows, clock) = EvaluationClock.bindFrame(spark, output, createClockMicros)
                  createClock = clock
                  rows.createOrReplaceTempView(temp)
                  cdfInitialView = Some(temp)
                  initialQuery = s"SELECT * FROM `$temp`"
                }
                if (groupedInitial.isEmpty && (initialCountPlan ne physicalInitialPlan)) {
                  if (cdfInitialView.isEmpty) {
                    val temp = "openivm_initial_count_" + UUID.randomUUID().toString.replace("-", "")
                    val (rows, clock) = EvaluationClock.bindFrame(
                      spark,
                      org.apache.spark.sql.openivm.StreamingDatasetAccess.ofRows(spark, initialCountPlan),
                      createClockMicros
                    )
                    createClock = clock
                    rows.createOrReplaceTempView(temp)
                    cdfInitialView = Some(temp)
                    initialQuery = s"SELECT * FROM `$temp`"
                  }
                  profile.appendStep("create_distinct_count_predicates", "", 0L)
                }
                val ctasStmtKind = RefreshPerf.classify(dataWriteSql, "")
                val loadShape    = CreateLoadShape.parallelismDetail(spark)
                dataWriteDetail = ";" + loadShape
                var attempt = 0
                var done    = false
                while (!done) {
                  val currentAttempt   = attempt
                  val attemptT0        = System.nanoTime()
                  var attemptSucceeded = false
                  try {
                    CommandConcurrencyInjection.maybePauseBeforeCreateDataWrite()
                    cdfCreateSnapshots.foreach(_.verify(spark))
                    groupedInitial.foreach(_.verifySources(spark))
                    val dataWriteT0 = System.nanoTime()
                    val observer    = CreateLoadShape.observe(spark, profile.isActive)
                    // ForwardedClock requires a single version advance. Compact projected clocks
                    // at CREATE so the first tick need not compact the initial files too.
                    val deferCompaction =
                      !gridInitialLoad && !clocked.exists(p => CalendarKeyed.projectsClock(p.plan)) &&
                        CreateLoadCompaction.applies(spark, dataTableProps, layoutClause)
                    def writeData(): DataFrame = {
                      declareSchema.foreach { ddl =>
                        spark.sql(ddl)
                        sqlLog.recordExecutedStatement(ddl)
                        writtenDataTableId = deltaIdentityAt(spark, dataLocation).flatMap(_._1)
                      }
                      val load = spark.sql(loadSql)
                      sqlLog.recordExecutedStatement(loadSql)
                      sealLoad.foreach { ddl =>
                        spark.sql(ddl)
                        sqlLog.recordExecutedStatement(ddl)
                      }
                      load
                    }
                    val dataWriteOutcome =
                      try {
                        if (deferCompaction) {
                          val load = CreateLoadCompaction.deferred(spark)(writeData())
                          deferredCompactionFiles = CreateLoadCompaction.seed(spark, dataLocation)
                          Right(load)
                        } else Right(writeData())
                      } catch { case t: Throwable => Left(t) }
                      finally {
                        dataWriteMs = (System.nanoTime() - dataWriteT0) / 1000000L
                        observer.foreach { o =>
                          dataWriteDetail = s";$loadShape;attempt=$currentAttempt;${o.finish()}"
                        }
                      }
                    dataWriteOutcome match {
                      case Right(df) =>
                        if (profile.isActive) {
                          val layout = CreateLoadShape.outputLayout(spark, dataLocation)
                          if (layout.nonEmpty) dataWriteDetail += ";" + layout
                          deferredCompactionFiles.foreach(n =>
                            dataWriteDetail += s";compaction_deferred_small_files=$n"
                          )
                        }
                        recordPlanMetrics(df, ctasStmtKind)
                        attemptSucceeded = true
                        done = true
                      case Left(t)
                          if requiredColumns.isEmpty && attempt < 3 &&
                            isCtasCleanupMissingTarget(t, dataIdent.identifier, dataLocation) =>
                        attempt += 1
                        try Thread.sleep(100L * attempt)
                        catch {
                          case _: InterruptedException =>
                            Thread.currentThread().interrupt()
                            throw t
                        }
                      case Left(t) => throw t
                    }
                  } finally {
                    val ms = (System.nanoTime() - attemptT0) / 1000000L
                    sqlLog.record(
                      category = "initial_load_ctas",
                      stmtOrder = 0,
                      attemptIdx = currentAttempt,
                      stmtKind = ctasStmtKind,
                      sql = dataWriteSql,
                      durationMs = ms,
                      succeeded = attemptSucceeded
                    )
                  }
                }
              }
            }
          } finally {
            profile.appendStep(
              "create_ctas_data_write",
              s"reused_delta_path=$reusedDeltaPath$dataWriteDetail",
              dataWriteMs
            )
          }

          CommandConcurrencyInjection.maybePauseAfterCreateDataWrite()
          if (replaced.isEmpty && !protectBeforeLoad && recovering.isEmpty) awaitPreparation()
          MvColumnContract.verify(spark, dataLocation, requiredColumns, partitionColumns)

          // CREATE POST: strictly after the successful CTAS retry loop and before
          // catalog registration / metadata publication. Re-read each pinned
          // source's metadata.id at its verified path; a same-path drop/recreate
          // during the CTAS is a rebind. Thrown here (outside the CTAS retry and
          // its Throwable->Left classification), the SourceIdentityRebindingException
          // reaches the outer owned-artifact cleanup below (publicationCommitted is
          // still false) and is never retried or demoted.
          if (createPinnedIdentities.nonEmpty)
            verifyPinnedSourceIdentitiesAtPath(spark, name, createPinnedIdentities)
          cdfCreateSnapshots.foreach(_.verify(spark))
          if (reusedDeltaPath) CdfCreateSnapshots.verifyRecovered(spark, watermarkProps, qualNames)
          groupedInitial.foreach(_.verifySources(spark))

          val (dataTableId, committedProperties) = deltaIdentityAt(spark, dataLocation)
            .filter(_._1.exists(_.nonEmpty))
            .getOrElse {
              throw new IllegalStateException(
                s"Committed MV Delta path $dataLocation has no readable table ID; refusing catalog publication"
              )
            }
          writtenDataTableId = dataTableId
          if (recovering.exists { case (id, _) => !dataTableId.contains(id) })
            throw new IllegalStateException("CREATE target changed before registration")
          StreamingDependencyWitness.finishMaterializedCreate(
            spark,
            dataLocation,
            createBinding,
            dataTableId.get,
            committedProperties
          )
          // Attest and prove a fresh load before anything names it. An interrupted CREATE then leaves either
          // data without a proof, which is refused, or rows that only the same declaration can reuse.
          if (!reusedDeltaPath) {
            createProof.foreach { proof =>
              val loaded = DeltaTableVersion.requireSnapshot(spark, dataLocation)
              proof.record(loaded)
              provenLoad = Some(loaded.metadata.id -> loaded.version)
            }
          }
          // Reusing committed rows does not prove they were written under the retry's settings.
          if (reusedDeltaPath)
            committedStaticSettings =
              staticSettings.flatMap(_ => committedProperties.get(FullSourceSnapshot.StaticSettingsKey))
          if (replaced.isEmpty) registerData()
        } finally {
          profile.appendStep(
            "create_ctas_total",
            s"reused_delta_path=$reusedDeltaPath",
            dataWriteMs + catalogPublicationMs
          )
        }

        // Reused rows keep the generation of the load that wrote them.
        lazy val viewGeneration =
          if (!reusedDeltaPath) wrapperGeneration
          else {
            val loaded = DeltaTableVersion.requireSnapshot(spark, dataLocation).metadata.configuration
            wrapperGeneration.keys.flatMap(key => loaded.get(key).map(key -> _)).toMap
          }
        // Backing-table layouts expose a Spark VIEW that hides OpenIVM bookkeeping,
        // preserves user-authored output case, and applies HAVING/Top-K at read time.
        val publicView = if (usesBackingDataTable) {
          val dataSchema = spark.table(if (replaced.isDefined) target else sqlIdent(dataIdent)).schema
          val dataCols   = dataSchema.fieldNames.toSet
          val pred       = havingPred.getOrElse("TRUE")
          if (!havingPredicateIsSafe(pred, dataCols)) {
            throw new RuntimeException(
              s"HAVING predicate '$pred' references columns not present on data table " +
                s"${sqlIdent(dataIdent)} (columns: ${dataCols.mkString(", ")}). " +
                "This indicates the HAVING clause uses an aggregate not in SELECT; " +
                "such views are not currently supported in the incremental AGGREGATE_HAVING " +
                "path — they will be retried as FULL_REFRESH on the next CREATE."
            )
          }
          val colList = analyzed.output
            .map { userColumn =>
              val matches = dataSchema.fields.filter(_.name.equalsIgnoreCase(userColumn.name))
              if (matches.size != 1) {
                throw new RuntimeException(
                  s"User column '${userColumn.name}' did not resolve uniquely on backing table " +
                    s"${sqlIdent(dataIdent)} (matches: ${matches.mkString(", ")})"
                )
              }
              val field    = matches.head
              val physical = s"`${field.name.replace("`", "``")}`"
              val logical  = publicOutputs.publicName(userColumn.name).replace("`", "``")
              val value =
                if (field.dataType == userColumn.dataType) physical
                else s"CAST($physical AS ${userColumn.dataType.sql})"
              s"$value AS `$logical`"
            }
            .mkString(", ")
          val whereClause  = havingPred.map(pred => s" WHERE ($pred)").getOrElse("")
          val suffixClause = topKViewSuffix.map(sql => s" $sql").getOrElse("")
          val projectionProperties =
            if (havingPred.isEmpty && topKViewSuffix.isEmpty)
              Map(MvProjectionSource.CatalogProperty -> "true")
            else Map.empty[String, String]
          val publicViewProperties =
            userProps ++ projectionProperties ++ publicOutputs.properties ++ viewGeneration
          def select(from: String): String = s"SELECT $colList FROM $from$whereClause$suffixClause"
          // Analyze against the staged path without registering either of the replacement's names.
          if (replaced.isDefined) spark.sql(select(target)).queryExecution.assertAnalyzed()
          Some(
            MaterializedViewReplacement.SavedView(
              TableIdentifier(name.table, Some(name.database.getOrElse(spark.catalog.currentDatabase))),
              select(sqlIdent(dataIdent)),
              publicViewProperties,
              Seq(spark.catalog.currentDatabase)
            )
          )
        } else None

        def registerView(): Unit = publicView.foreach { view =>
          profile.timeStep("create_mv_user_view", s"having=$isHavingViewIncremental;top_k=${topKViewSuffix.nonEmpty}") {
            val select        = view.text
            val viewSql       = view.ddl(name)
            val t0            = System.nanoTime()
            var viewSucceeded = false
            try {
              spark.sql(viewSql)
              sqlLog.recordExecutedStatement(viewSql)
              createdPublicView = spark.table(sqlIdent(name)).queryExecution.analyzed.collectFirst { case view: View =>
                view.desc
              }
              // An unregistered wrapper cannot retire incoming edges without its managed-parent bindings.
              if (managedParents.isEmpty)
                viewGeneration.get(CreateRecoveryProof.Generation).foreach { token =>
                  CreateRecoveryProof.recordWrapper(spark, name, dataLocation, writtenDataTableId.get, select, token)
                }
              if (
                !reusedDeltaPath && managedParents.isEmpty && groupedWindowPlan.isEmpty && sourceOptions.isEmpty && clocked.isEmpty
              )
                RestoredGeneration.record(spark, name, dataLocation, writtenDataTableId.get, replaced, Some(select))
              viewSucceeded = true
            } finally {
              val ms = (System.nanoTime() - t0) / 1000000L
              sqlLog.record(
                category = "backing_user_view",
                stmtOrder = 2,
                attemptIdx = 0,
                stmtKind = "ddl",
                sql = viewSql,
                durationMs = ms,
                succeeded = viewSucceeded
              )
            }
          }
        }

        def recordDirectGeneration(): Unit =
          if (!usesBackingDataTable && !reusedDeltaPath && managedParents.isEmpty)
            RestoredGeneration.record(spark, name, dataLocation, writtenDataTableId.get, replaced, None)
        if (replaced.isEmpty) {
          registerView()
          recordDirectGeneration()
        }
        val replaceJournal = replaced.map { old =>
          // Open before the journal: no publication may capture the root until the swap commits or rolls back.
          replacementWindow = Some(OpenIvmStateBarrier.openReplacement(spark))
          val journal = MaterializedViewReplacement.prepare(spark, name, old, Seq(location, dataLocation).distinct)
          // A replacement that protects no load prepares at the swap, retaining the same
          // first-shard legacy dependency discovery as a fresh CREATE.
          if (!protectBeforeLoad) {
            startPreparation()
            awaitPreparation()
          }
          CommandConcurrencyInjection.maybeBeforeReplacePublication()
          journal
        }
        val published = profile.timeStep("create_mv_publish_metadata", s"sources=${meta.sourceTables.size}") {
          // The committed version is read straight off the Delta log snapshot:
          // a `DeltaTable.history` read would submit a Spark job that has to
          // queue behind the concurrent Delta data writes for a task slot.
          val target  = DeltaTableVersion.requireSnapshot(spark, dataLocation)
          val version = target.version
          createProof.foreach { _ =>
            if (
              !writtenDataTableId.contains(target.metadata.id) || recovering.orElse(provenLoad).exists(_._2 != version)
            )
              throw new IllegalStateException("CREATE target changed before publication")
            // Reuse has no CTAS to overlap. Do not publish even a reverse edge until the proof is checked.
            if (reusedDeltaPath) {
              startPreparation()
              awaitPreparation()
            }
          }
          OpenIvmStateBarrier.withMutation(spark) {
            DeltaInputPlan.bindTarget(approval, writtenDataTableId.get)
            val witnessToken =
              if (interceptWitnessEnabled(spark)) Some(UUID.randomUUID().toString) else None
            groupedInitial.foreach { initial =>
              profile.timeStep("create_grouped_window_commit", s"version=$version") {
                initial.commit(dataLocation, version)
              }
            }
            val committed = meta.properties ++ MvMetadata.committedWatermarks(watermarkProps, writtenDataTableId.get)
            val builtMeta = meta.copy(
              lastVersion = version,
              properties = committed ++ Map(MvMetadata.TargetDeltaTableIdKey -> writtenDataTableId.get) ++
                Some(RecomputeDiff.LoadMsProperty -> dataWriteMs.toString).filterNot(_ => reusedDeltaPath) ++
                rangeBaseline.map(r => RangeAggregateState.Property -> r.stamp) ++
                initialSet
                  .filter(p => !reusedDeltaPath && p.day.stillToday)
                  .map(p => RollingSetAppend.Property -> p.atVersion(version)) ++
                initialClock
                  .filter(p => !reusedDeltaPath && p.day.forall(_.stillToday))
                  .map(p => StatementClockProjection.Property -> p.atVersion(version)) ++
                witnessToken.map(StagingCatalog.CompletedRefreshTokenKey -> _) ++
                witnessToken.map(StagingCatalog.CreatedRefreshKey -> StagingCatalog.createdRefresh(_, version)) ++
                committedStaticSettings.map(FullSourceSnapshot.StaticSettingsKey -> _) ++
                (for {
                  date   <- calendarCreateWitness if !reusedDeltaPath && date.stillToday
                  source <- cdfCreateSnapshots.toSeq.flatMap(_.sources).find(_.tracked)
                } yield AppendOnlyProjection.DateSnapshotKey -> date
                  .atVersion(version, source.version, source.tableId)) ++
                fullSourceSnapshot
                  .filterNot(_ => reusedDeltaPath)
                  .map(snapshot => FullSourceSnapshot.Key -> FullSourceSnapshot.encode(version, snapshot))
            )
            val publishedMeta =
              replaceJournal.fold(builtMeta)(MaterializedViewReplacement.withRetirement(builtMeta, _, replaced.get))
            if (managedParents.nonEmpty && StreamingDependencyWitness.configured(spark)) {
              pendingEdges = Some(publishedMeta)
              StreamingDependencyWitness.recordMaterialized(spark, publishedMeta)
            }
            metadataPublicationAttempted(true)
            if (pendingEdges.nonEmpty) StreamingDependencyWitness.beforeMaterializedPublish()
            CreatePublicationLedger.record(spark, dataLocation, writtenDataTableId.get)
            publicationRecorded = true
            replaceJournal match {
              case None => MvCatalog.upsert(spark, publishedMeta)
              case Some(journal) =>
                MaterializedViewReplacement.publish(spark, journal, publishedMeta, publicView)
                publicationCommitted = true
                replacementWindow.foreach(_.close())
                CommandConcurrencyInjection.replaceSwapPoint(published = true)
            }
            witnessToken.foreach(token =>
              StagingCatalog.recordCompletedRefresh(spark, metaName(meta.name), token, version, writtenDataTableId.get)
            )
            publicationCommitted = true
            replacementWindow.foreach(_.close())
            if (protectBeforeLoad)
              try MvCatalog.expirePreparation(spark, name, meta.sourceTables, preparationProof)
              catch {
                case NonFatal(error) =>
                  logWarning(s"[openivm] ${metaName(name)} is registered but its edges keep the load proof: $error")
              }
            publishedMeta
          }
        }
        replaceJournal.foreach { journal =>
          registerData()
          registerView()
          recordDirectGeneration()
          CommandConcurrencyInjection.maybeAfterReplaceRegistration()
          MaterializedViewReplacement.finish(spark, published, journal.previous, journal.newPaths)
        }
      }
    } catch {
      case t: Throwable =>
        preparedMetadata.foreach(_.awaitAfter(t))
        // Before cleanup can remove a row that did commit, so a retained table never loses its record.
        if (publicationRecorded && !publicationCommitted)
          try
            OpenIvmStateBarrier.withMutation(spark) {
              CreatePublicationLedger.forgetUnpublished(spark, meta.name, dataLocation, writtenDataTableId.get)
            }
          catch { case NonFatal(error) => t.addSuppressed(error) }
        if (replaced.isDefined) {
          if (!publicationCommitted && !t.isInstanceOf[SimulatedReplaceCrash])
            try {
              MaterializedViewReplacement.rollback(spark, replaced.get, Seq(location, dataLocation).distinct)
              discardIfRolledBack()
            } catch { case NonFatal(rollbackFailure) => t.addSuppressed(rollbackFailure) }
        } else if (!publicationCommitted) {
          cleanupFailedCreatePublicView(spark, name, createdPublicView)
          try
            OpenIvmStateBarrier.withMutation(spark) {
              // An uncertain upsert must never lose its edges. A failed rollback keeps the sealed
              // generation so an exact retry reuses the same markers instead of orphaning them.
              val unpublished = pendingEdges.forall(m => MvCatalog.lookupStored(spark, m.name).isEmpty)
              if (unpublished && pendingEdges.nonEmpty) metadataPublicationAttempted(false)
              if (unpublished && rollbackOwnedArtifactsOnFailure && !(createProof.isDefined && reusedDeltaPath)) {
                pendingEdges.foreach(StreamingDependencyWitness.retireMaterializedEdges(spark, _))
                cleanupFailedCreateArtifacts(spark, name, dataIdent, dataLocation, writtenDataTableId)
                try discardIfRolledBack()
                catch { case NonFatal(cleanupFailure) => t.addSuppressed(cleanupFailure) }
              }
            }
          catch { case NonFatal(rollbackFailure) => t.addSuppressed(rollbackFailure) }
        }
        throw t
    } finally {
      replacementWindow.foreach(_.close())
      loadLease.foreach(_.release())
      groupedInitialView.foreach(spark.catalog.dropTempView)
      if (!publicationCommitted) rangeBaseline.foreach(_.discardAfterFailedCreate(meta))
      cdfInitialView.foreach(spark.catalog.dropTempView)
      groupedInitial.foreach(_.close())
    }
    replaced.foreach(RangeAggregateState.retireStored(spark, _))

    recordInsightClassification(
      OpenIvmMaterializedViewInsightEvents.Classification(
        classification.compileRefreshTypeName,
        classification.refreshTypeName,
        classification.reason
      )
    )
    RefreshEvidence.recordCreate(
      spark,
      profile,
      classification.refreshTypeName,
      MvCatalog.lookupReadOnly(spark, name),
      createClock,
      analyzed
    )
    "create_executed"
  }

  private def recordExistingCreateTelemetry(
      spark: SparkSession,
      meta: MvMetadata,
      operationId: String
  ): Unit = {
    import MvCommandHelper._

    val compileRefreshType = meta.properties
      .get(MvMetadata.CompileRefreshTypeKey)
      .map(_.trim)
      .filter(_.nonEmpty)
      .getOrElse(
        throw new IllegalStateException(
          s"Materialized view ${sqlIdent(name)} lacks CREATE-time compile classification metadata"
        )
      )
    val refreshReason = meta.properties
      .get(MvMetadata.RefreshReasonKey)
      .map(_.trim)
      .filter(_.nonEmpty)
      .getOrElse(
        throw new IllegalStateException(
          s"Materialized view ${sqlIdent(name)} lacks CREATE-time refresh-reason metadata"
        )
      )
    OpenIvmExecutionSpan.recordActiveRefreshClassification(
      compileRefreshType = Some(compileRefreshType),
      effectiveRefreshType = Some(meta.refreshTypeName),
      refreshReason = Some(refreshReason)
    )
    OpenIvmInsightEvents.classification(
      spark = spark,
      operationId = operationId,
      materializedView = metaName(name),
      operation = org.openivm.spark.insights.OpenIvmInsightsContract.Operation.Create,
      compileRefreshType = compileRefreshType,
      effectiveRefreshType = meta.refreshTypeName,
      reason = refreshReason,
      emitsCascadeViewDelta = meta.emitsCascadeViewDelta
    )

    val reCreateBinding = RefreshProfile.timeObservedActiveStep("create_guard_pins") {
      requirePinBinding(
        spark,
        SparkTimeTravelSql.PinIdentityOperation.IdempotentCreate,
        name,
        meta.querySql,
        meta.sourceTables,
        Map.empty,
        meta.properties
      )
    }
    val derivedPin = SparkTimeTravelSql.pinTelemetry(meta.querySql, meta.sourceTables, reCreateBinding.resolvedPins)
    meta.timeTravelPinStatus.foreach { persisted =>
      val pinsAgree = meta.timeTravelPins.isEmpty || meta.timeTravelPins == derivedPin.pins
      if (persisted != derivedPin.status || !pinsAgree)
        throw new IllegalStateException(
          s"Materialized view ${sqlIdent(name)} has snapshot-pin metadata that disagrees with its stored definition"
        )
    }
    val pinStatus = meta.timeTravelPinStatus.getOrElse(derivedPin.status)
    OpenIvmExecutionSpan.recordActiveTimeTravelPinStatus(pinStatus, derivedPin.reason)
    val watermarksBySource = meta.changeWatermarks.collect { case (source, ChangeWatermark.DeltaVersion(version)) =>
      source -> version
    }
    val sourceVersions = RefreshProfile.timeObservedActiveStep("create_guard_source_versions") {
      telemetrySourceVersions(spark, meta.sourceTables, watermarksBySource)
    }
    OpenIvmExecutionSpan.recordActiveSourceVersions(sourceVersions)
    if (sourceVersions.nonEmpty)
      OpenIvmInsightEvents.sourceVersions(
        spark,
        operationId,
        metaName(name),
        org.openivm.spark.insights.OpenIvmInsightsContract.Operation.Create,
        "source_versions",
        sourceVersions
      )
    OpenIvmExecutionSpan.recordActivePendingDeltaCount(0L)
    OpenIvmInsightEvents.pendingDeltas(
      spark,
      operationId,
      metaName(name),
      org.openivm.spark.insights.OpenIvmInsightsContract.Operation.Create,
      0,
      Map.empty
    )
  }

  private def recordExistingCreateInsights(
      spark: SparkSession,
      meta: MvMetadata,
      operationId: String
  ): Unit = {
    import MvCommandHelper._

    OpenIvmInsightEvents.classification(
      spark = spark,
      operationId = operationId,
      materializedView = metaName(name),
      operation = org.openivm.spark.insights.OpenIvmInsightsContract.Operation.Create,
      compileRefreshType = meta.properties.getOrElse(MvMetadata.CompileRefreshTypeKey, meta.refreshTypeName),
      effectiveRefreshType = meta.refreshTypeName,
      reason = meta.properties.getOrElse(MvMetadata.RefreshReasonKey, "persisted_classification"),
      emitsCascadeViewDelta = meta.emitsCascadeViewDelta
    )
    val watermarksBySource = meta.changeWatermarks.collect { case (source, ChangeWatermark.DeltaVersion(version)) =>
      source -> version
    }
    val sourceVersions = RefreshProfile.timeObservedActiveStep("create_guard_source_versions") {
      telemetrySourceVersions(spark, meta.sourceTables, watermarksBySource)
    }
    OpenIvmInsightEvents.sourceVersions(
      spark,
      operationId,
      metaName(name),
      org.openivm.spark.insights.OpenIvmInsightsContract.Operation.Create,
      "source_versions",
      sourceVersions
    )
    OpenIvmInsightEvents.pendingDeltas(
      spark,
      operationId,
      metaName(name),
      org.openivm.spark.insights.OpenIvmInsightsContract.Operation.Create,
      0,
      Map.empty
    )
  }
}

// ---------------------------------------------------------------------------
// RefreshMaterializedViewCommand
// ---------------------------------------------------------------------------

case class AdvanceMaterializedViewSourceVersionsCommand(
    name: TableIdentifier,
    versionsBySource: Map[String, Long]
) extends LeafRunnableCommand {

  override def run(spark: SparkSession): Seq[Row] =
    RefreshMaterializedViewCommand(name, Some(SourceVersionAdvanceRequest(versionsBySource))).run(spark)
}

final case class SourceVersionAdvanceRequest(versionsBySource: Map[String, Long])

case class ShowRefreshEligibilityCommand(name: TableIdentifier, expectedQueryHash: String) extends LeafRunnableCommand {
  override val output: Seq[Attribute] = Seq(
    AttributeReference("status", StringType, nullable = false)(),
    AttributeReference("query_hash", StringType, nullable = false)(),
    AttributeReference("target", StringType, nullable = false)(),
    AttributeReference("target_table_id", StringType, nullable = true)(),
    AttributeReference("reason", StringType, nullable = true)(),
    AttributeReference("refresh_policy", StringType, nullable = true)()
  )

  override def run(spark: SparkSession): Seq[Row] = {
    import MvCommandHelper._
    val target = sqlIdent(name)
    def decline(reason: String, policy: String): Seq[Row] =
      Seq(Row("lifecycle_required", expectedQueryHash, target, null, reason, policy))

    val lockKeys = mvLockKeys(spark, name, MvCatalog.lookupReadOnly(spark, name))
    RefreshMutex.withLocks(lockKeys, Seq.empty) {
      MvCatalog.lookupReadOnly(spark, name) match {
        case None => decline("registration_missing", null)
        case Some(meta) =>
          if (!lockKeys.contains(metaName(meta.name)))
            throw new IllegalStateException(s"Materialized view $target changed while acquiring locks")
          val ownership =
            MaterializedViewLifecycle.liveOwnership(
              spark,
              name,
              meta,
              reuseResolution = FeatureGate.guardResolutionReuseEnabled(spark)
            )
          if (!ownership.dataOwned)
            throw new IllegalStateException(s"Materialized view $target has unsafe backing: ${ownership.reason}")
          val tableId = ownership.dataTableId.getOrElse {
            throw new IllegalStateException(s"Materialized view $target has no physical Delta table ID")
          }
          val persistedId = meta.properties.get(MvMetadata.TargetDeltaTableIdKey)
          persistedId.foreach { id =>
            if (id.trim.isEmpty || id != tableId)
              throw new IllegalStateException(s"Materialized view $target has a mismatched physical Delta table ID")
          }
          if (ownership.publicPresent && !ownership.publicOwned)
            throw new IllegalStateException(
              s"Materialized view $target is not the registered live target: ${ownership.reason}"
            )
          if (!ownership.publicPresent) {
            if (persistedId.isEmpty)
              throw new IllegalStateException(
                s"Materialized view $target lacks identity for its missing public relation"
              )
            if (!meta.usesBackingDataTable)
              throw new IllegalStateException(s"Materialized view $target has no verifiable backing registration")
            validateCatalogRegistration(spark, dataTableId(name), meta.location, requireExists = true, Some(tableId))
          }
          val policy = meta.refreshPolicy.sql
          if (persistedId.isEmpty) decline("legacy_identity_missing", policy)
          else if (!meta.properties.get(MaterializedViewLifecycle.QueryHashKey).contains(expectedQueryHash))
            decline("query_hash_policy", policy)
          else if (!ownership.publicPresent) decline("public_relation_missing", policy)
          else if (!MaterializedViewLifecycle.liveQueryHash(spark, name, ownership).contains(expectedQueryHash))
            decline("query_hash_policy", policy)
          else if (FeatureGate.stateSyncAsyncEnabled(spark)) decline("async_unsupported", policy)
          else Seq(Row("eligible", expectedQueryHash, target, tableId, null, policy))
      }
    }
  }
}

case class AlterMaterializedViewSetRefreshPolicyCommand(name: TableIdentifier, refreshPolicy: RefreshPolicy)
    extends LeafRunnableCommand {
  override def run(spark: SparkSession): Seq[Row] =
    RefreshMaterializedViewCommand(name, policyChange = Some(refreshPolicy)).run(spark)
}

case class RefreshMaterializedViewCommand(
    name: TableIdentifier,
    sourceVersionAdvance: Option[SourceVersionAdvanceRequest] = None,
    expectedQueryHash: Option[String] = None,
    expectedTableId: Option[String] = None,
    policyChange: Option[RefreshPolicy] = None,
    statementHash: String = ""
) extends LeafRunnableCommand {

  require(expectedTableId.isEmpty || expectedQueryHash.isDefined, "A table ID pin requires an expected query hash")

  private case class KeyedMaxByRefresh(
      currentIndex: Int,
      currentName: String,
      affectedIndex: Int,
      affectedName: String,
      keys: DataFrame,
      current: DataFrame
  )

  override val output: Seq[Attribute] =
    if (expectedQueryHash.isDefined)
      Seq(
        AttributeReference("status", StringType, nullable = false)(),
        AttributeReference("query_hash", StringType, nullable = false)(),
        AttributeReference("target", StringType, nullable = false)(),
        AttributeReference("target_table_id", StringType, nullable = true)(),
        AttributeReference("refresh_id", StringType, nullable = true)(),
        AttributeReference("outcome", StringType, nullable = true)(),
        AttributeReference("reason", StringType, nullable = true)()
      )
    else Seq.empty

  // The refresh's shuffle files are deleted when it ends instead of when the driver next collects
  // their dependencies; see RefreshShuffleScope.
  override def run(spark: SparkSession): Seq[Row] = {
    // Delta skips a write whose app ID and version it has already committed. Refuse before
    // recovery writes anything; the isolated refresh session would inherit both settings.
    val txnAppId   = DeltaSQLConf.DELTA_IDEMPOTENT_DML_TXN_APP_ID.key
    val txnVersion = DeltaSQLConf.DELTA_IDEMPOTENT_DML_TXN_VERSION.key
    if (spark.conf.getOption(txnAppId).nonEmpty || spark.conf.getOption(txnVersion).nonEmpty)
      throw new IllegalStateException(
        s"Unset $txnAppId and $txnVersion before refreshing a materialized view: " +
          "Delta can skip writes to the view or its catalog."
      )
    DeltaInputPlan.withApproval(spark, statementHash, DeltaInputPlan.mvKey(spark, name)) { approval =>
      org.apache.spark.openivm.RefreshShuffleScope(spark.sparkContext)(runRefresh(spark, approval))
    }
  }

  private def runRefresh(spark: SparkSession, approval: Option[String]): Seq[Row] = {
    import MvCommandHelper._

    val foundMeta =
      try MvCatalog.lookupForRelation(spark, name)
      catch { case failure: IllegalStateException => throw RestoredGeneration.releasable(spark, name, failure) }
    val initialMeta = MaterializedViewReplacement.recoverInterrupted(spark, name, foundMeta)
    initialMeta match {
      case Some(meta) if metaName(meta.name) != metaName(name) =>
        val storedName = TableIdentifier(meta.name.table, meta.name.database, name.catalog.orElse(meta.name.catalog))
        val rows = org.apache.spark.sql.openivm.SparkSessionAccess.withIsolatedSession(spark) { isolated =>
          name.catalog.foreach(isolated.catalog.setCurrentCatalog)
          name.database.foreach(isolated.catalog.setCurrentDatabase)
          copy(name = storedName).runRefresh(isolated, approval)
        }
        return if (expectedQueryHash.isEmpty) rows
        else rows.map(row => Row.fromSeq(row.toSeq.updated(2, sqlIdent(name))))
      case _ => ()
    }

    // Serialize concurrent REFRESHes against the same MV — see comment on
    // RefreshMutex above. Without this, two threads that both read the
    // same unconsumed staging-delta snapshot each apply it once, doubling
    // count-monoid aggregates.
    val viewMeta      = metaName(name)
    val dependencyKey = initialMeta.map(meta => metaName(meta.name)).getOrElse(viewMeta)
    val viewLockKeys  = mvLockKeys(spark, name, initialMeta)
    if (expectedQueryHash.isEmpty) OpenIvmExecutionSpan.start(spark, viewMeta, "refresh")
    val lockT0             = System.nanoTime()
    var commandCompleted   = false
    var absent             = false
    var targetTableId      = Option.empty[String]
    var completedRefresh   = Option.empty[(String, String, Option[String])]
    val groupCommitArrival = DeltaGroupCommit.refreshStarted()
    try {
      // Every refresh — ordinary or source-version-advance — deterministically
      // also holds the DIRECT upstream MV keys taken from its AUTHORITATIVE
      // persisted dependency map, so a downstream CDF/staging consumer cannot
      // observe an upstream MV's Delta mutation in the window before that
      // upstream's post-apply pinned-source identity gate RESTOREs it.
      // resolveUpstreamMvDependencyLockKeys fails closed on a missing/corrupt/
      // legacy map; the parsed deps are re-verified by physical identity UNDER the
      // acquired locks (validateUpstreamMvDependenciesUnderLock).
      // Unless recovery rewrote the row, the lookup above is the row a second read would return.
      val (upstreamMvSourceKeys, upstreamMvDeps) =
        if (initialMeta eq foundMeta) upstreamMvDependencyLockKeys(spark, name, foundMeta)
        else resolveUpstreamMvDependencyLockKeys(spark, name)
      val downstreamWriteKeys = sourceVersionAdvance
        .map { _ =>
          // The advance path additionally holds its downstream consumer keys so the
          // pinned-source-advance cascade into them stays atomic. Consumers are
          // discovered by the SAME authoritative dependency map (each candidate's
          // persisted map referencing this MV's key) — never a lexical source-name
          // scan. A catalog read failure fails the advance closed.
          (try MvCatalog.list(spark)
          catch {
            case NonFatal(readFailure) =>
              mvDependencyMapFailClosed(
                viewMeta,
                s"downstream consumers could not be enumerated for the source-version-advance cascade " +
                  s"(${readFailure.getMessage})"
              )
          })
            .filter(meta => metaName(meta.name) != dependencyKey)
            .filter(candidate => dependsOnUpstreamKey(candidate, dependencyKey))
            .map(meta => metaName(meta.name))
        }
        .getOrElse(Seq.empty)
      val writeKeys = viewLockKeys ++ downstreamWriteKeys
      val rows = RefreshMutex.withLocks(
        upstreamMvSourceKeys,
        writeKeys,
        viewLockKeys,
        metaName(MvCatalog.qualifiedName(spark, name))
      ) {
        groupCommitArrival.ready()
        val currentMeta = MvCatalog.lookupForRelation(spark, name)
        if (currentMeta.exists(meta => !viewLockKeys.contains(metaName(meta.name))))
          throw new IllegalStateException(s"Materialized view ${sqlIdent(name)} changed while acquiring locks")
        if (expectedQueryHash.isEmpty && sourceVersionAdvance.isEmpty && policyChange.isEmpty) {
          // The direct map includes both the lock keys and the physical identities they protect.
          if (upstreamMvDependencies(viewMeta, currentMeta) != upstreamMvDeps)
            throw new IllegalStateException(
              s"Materialized view ${sqlIdent(name)} dependencies changed while acquiring locks"
            )
          // A queued REFRESH may see newer cursors, but not a new CREATE with the same dependencies.
          def incarnation(meta: MvMetadata) =
            (
              meta.name,
              meta.location,
              meta.createdAt,
              meta.properties.get(MvMetadata.CreateRefreshIdKey),
              meta.properties.get(MvMetadata.TargetDeltaTableIdKey)
            )
          if (initialMeta.map(incarnation) != currentMeta.map(incarnation))
            throw new IllegalStateException(s"Materialized view ${sqlIdent(name)} changed while acquiring locks")
        }
        if (interceptWitnessEnabled(spark)) {
          currentMeta.filterNot(_.properties.contains(StagingCatalog.CompletedRefreshTokenKey)).foreach { legacy =>
            val id = deltaIdentityAt(spark, legacy.location)
              .flatMap(_._1)
              .filter(_.nonEmpty)
              .getOrElse(
                throw new IllegalStateException(s"Cannot identify legacy materialized view ${sqlIdent(name)}")
              )
            OpenIvmStateBarrier.withMutation(spark) {
              val stored = StagingCatalog.completedRefreshWitness(spark, metaName(legacy.name))
              val witness = stored.getOrElse(
                StagingCatalog.CompletedRefreshWitness(UUID.randomUUID().toString, legacy.lastVersion, id)
              )
              if (witness.dataVersion != legacy.lastVersion || witness.tableId != id)
                throw new IllegalStateException(s"Legacy materialized view ${sqlIdent(name)} has inconsistent state")
              StagingCatalog.recordCompletedRefresh(
                spark,
                metaName(legacy.name),
                witness.token,
                witness.dataVersion,
                witness.tableId
              )
            }
            OpenIvmStateSync.backupNow(spark)
          }
          currentMeta.filterNot(_.properties.contains(DeltaSourcePolicy.Property)).foreach { meta =>
            val viewKey = metaName(meta.name)
            // A row still at its CREATE's publication with a witness under another token, or none, was left by a
            // CREATE that stopped before its witness or by a dropped generation. Record a stale witness for this
            // generation, so the refresh recomputes rather than trusting state its CREATE never witnessed.
            StagingCatalog
              .createdWitness(meta)
              .filter(created =>
                StagingCatalog.completedRefreshWitness(spark, viewKey).forall(_.token != created.token)
              )
              .filter(created => deltaIdentityAt(spark, meta.location).flatMap(_._1).contains(created.tableId))
              .foreach { created =>
                OpenIvmStateBarrier.withMutation(spark) {
                  StagingCatalog.recordCompletedRefresh(
                    spark,
                    viewKey,
                    UUID.randomUUID().toString,
                    created.dataVersion,
                    created.tableId
                  )
                }
                OpenIvmStateSync.backupNow(spark)
              }
          }
          // Without state sync or guarded SQL nothing restores a lost witness. An intercept view without one
          // lost the receipts it vouched for: seed a token the catalog does not match, so the refresh recomputes.
          // A Delta subscription commits its source cut with the catalog advance, so its witness follows the
          // catalog, as the view did before the witness covered this configuration.
          if (!durableInterceptWitness(spark)) currentMeta.foreach { meta =>
            meta.properties.get(StagingCatalog.CompletedRefreshTokenKey).foreach { token =>
              val subscription = meta.properties.contains(DeltaSourcePolicy.Property)
              val stored       = StagingCatalog.completedRefreshWitness(spark, metaName(meta.name))
              val reseed =
                if (subscription) !stored.exists(w => w.token == token && w.dataVersion == meta.lastVersion)
                else stored.isEmpty
              if (reseed) {
                val id = deltaIdentityAt(spark, meta.location)
                  .flatMap(_._1)
                  .filter(_.nonEmpty)
                  .getOrElse(throw new IllegalStateException(s"Cannot identify materialized view ${sqlIdent(name)}"))
                val seeded = if (subscription) token else UUID.randomUUID().toString
                OpenIvmStateBarrier.withMutation(spark) {
                  StagingCatalog.recordCompletedRefresh(spark, metaName(meta.name), seeded, meta.lastVersion, id)
                }
              }
            }
          }
        }
        val missing = expectedQueryHash.isDefined && currentMeta.isEmpty
        if (missing) {
          if (expectedTableId.isDefined)
            throw new IllegalStateException(s"Pinned materialized view ${sqlIdent(name)} is absent")
          if (spark.catalog.tableExists(sqlIdent(name)))
            throw new IllegalStateException(s"Relation ${sqlIdent(name)} exists but is not a managed materialized view")
          absent = true
          Seq(Row("absent", expectedQueryHash.get, sqlIdent(name), null, null, null, null))
        } else
          OpenIvmStateBarrier.withMeasuredMutation(spark)(RefreshProfile.recordActiveStateBarrier) {
            if (expectedQueryHash.isDefined) {
              if (FeatureGate.stateSyncAsyncEnabled(spark))
                throw new IllegalStateException(
                  "Guarded refresh requires synchronous state synchronization"
                )
              val (currentKeys, currentDeps) = resolveUpstreamMvDependencyLockKeys(spark, name)
              if (currentKeys != upstreamMvSourceKeys || currentDeps != upstreamMvDeps)
                throw new IllegalStateException(
                  s"Materialized view ${sqlIdent(name)} dependencies changed while acquiring locks"
                )
              OpenIvmExecutionSpan.start(spark, viewMeta, "refresh")
            }
            // Under the acquired upstream locks, re-verify each upstream MV still has
            // the exact physical Delta identity the map recorded at CREATE; a rebind,
            // vanished upstream, or catalog read failure fails the refresh closed.
            val upstreamCuts = validateUpstreamMvDependenciesUnderLock(spark, name, upstreamMvDeps)
            currentMeta.foreach(meta => requireReadableStreamingSources(spark, viewMeta, meta.sourceTables))
            val lockAcqMs = (System.nanoTime() - lockT0) / 1000000L
            OpenIvmMetrics.RefreshInflight.incrementAndGet()
            try {
              DriverHeavyOperationAdmission.withPermit(spark, "refresh") {
                org.apache.spark.sql.openivm.SparkSessionAccess.withIsolatedSession(spark) { cloned =>
                  val baselineSources = currentMeta
                    .filter(m =>
                      policyChange.nonEmpty && m.refreshPolicy == RefreshPolicy.Full &&
                        policyChange != Some(RefreshPolicy.Full) && ChangePropagationFactory
                          .forSession(cloned)
                          .requiresDmlInterception
                    )
                    .toSeq
                    .flatMap(_.sourceTables)
                  org.openivm.spark.analyzer.PolicyBaselineLocks.withLocks(baselineSources) {
                    var recordedFingerprint = Option.empty[(TableIdentifier, String, String, Map[String, String])]
                    val refreshed = DeltaWriteTransactions.recording { targetWrites =>
                      runUnderLock(
                        cloned,
                        currentMeta,
                        lockAcqMs,
                        id => targetTableId = Some(id),
                        (id, outcome, reason) => completedRefresh = Some((id, outcome, reason)),
                        (stored, from, to, properties) => recordedFingerprint = Some((stored, from, to, properties)),
                        spark,
                        upstreamMvDeps,
                        upstreamCuts,
                        approval,
                        targetWrites
                      )
                    }
                    // Only a completed refresh re-records a fingerprint, with the source columns it covers.
                    recordedFingerprint.foreach { case (stored, from, to, properties) =>
                      MvCatalog.replaceSchemaFingerprint(cloned, stored, from, to, properties)
                    }
                    refreshed
                  }
                }
              }
            } finally OpenIvmMetrics.RefreshInflight.decrementAndGet()
          }
      }
      if (absent) {
        commandCompleted = true
        return rows
      }
      // In async mode the same publication ordering holds in the background.
      val garbage = RefreshProfile.timeObservedActiveStep("gc_prepare") {
        OpenIvmGarbageCollector.prepareForRefresh(spark)
      }
      if (FeatureGate.stateSyncAsyncEnabled(spark)) {
        RefreshProfile.timeActiveStep("state_backup_enqueue") {
          OpenIvmStateSync.backupForCommand(spark, () => OpenIvmGarbageCollector.collect(spark, garbage))
        }
      } else {
        RefreshProfile.timeActiveStep("state_backup") {
          OpenIvmStateSync.backupForCommand(spark)
        }
        RefreshProfile.timeObservedActiveStep("gc_collect") {
          OpenIvmGarbageCollector.collect(spark, garbage)
        }
      }
      commandCompleted = true
      expectedQueryHash match {
        case None => rows
        case Some(hash) =>
          val tableId = targetTableId.getOrElse(throw new IllegalStateException("Missing validated target identity"))
          val (refreshId, outcome, reason) =
            completedRefresh.getOrElse(throw new IllegalStateException("Missing completed refresh proof"))
          Seq(Row("refreshed", hash, sqlIdent(name), tableId, refreshId, outcome, reason.orNull))
      }
    } finally {
      groupCommitArrival.close()
      // runUnderLock has many early returns and failure paths. Always detach
      // its telemetry collector from the reusable driver thread.
      val failedOutcome = if (commandCompleted) None else Some("refresh_failed")
      try RefreshProfile.flushActive(failedOutcome)
      finally {
        try RefreshSqlLog.finishActive(failedOutcome)
        finally OpenIvmExecutionSpan.finishActive("failed_before_end", Thread.currentThread().getName)
      }
    }
  }

  private final class PreparedSourceVersionAdvance(
      val originalMeta: MvMetadata,
      val repin: SparkTimeTravelSql.VersionRepin,
      val preRefreshMvVersion: Long
  ) {
    private val paths                = scala.collection.mutable.LinkedHashSet.empty[String]
    private var frozenStagingBatches = Vector.empty[StagingChangeBatch]
    @volatile private var committed  = false
    // Set once publication begins (see finalizeRefresh); a failure past that
    // point may have leaked durable cascade/marker state this in-process rollback
    // cannot prove reverted, so the write-ahead guard must stay set.
    @volatile private var finalizeStarted = false
    // The write-ahead operation-guard token owned by THIS advance, captured the
    // instant it is acquired (before any mutation). A clean pre-commit rollback
    // releases exactly this token, never a foreign or newer one.
    @volatile private var pinnedGuardToken: Option[String] = None

    val requestedBatches: Seq[SourceVersionChangeBatch] =
      repin.currentVersions.toSeq
        .map { case (source, current) =>
          SourceVersionChangeBatch(source, current, repin.targetVersions(source))
        }
        .sortBy(_.baseTable)

    val changeBatches: Seq[SourceVersionChangeBatch] =
      requestedBatches.filter(batch => batch.endVersionInclusive > batch.startVersionInclusive)

    def batchFor(source: String): Option[SourceVersionChangeBatch] =
      requestedBatches.find(_.baseTable == source)

    def trackPath(path: String): Unit = paths.synchronized(paths += path)

    def begin(spark: SparkSession, baseMeta: MvMetadata): Unit = {
      val cascadePath = paths.synchronized(paths.headOption).getOrElse {
        throw new IllegalStateException("source-version advancement has no rollback path")
      }
      val journalProperties = baseMeta.properties ++ Map(
        MvMetadata.SourceVersionAdvancePreMvVersionKey -> preRefreshMvVersion.toString,
        MvMetadata.SourceVersionAdvanceCascadePathKey  -> cascadePath
      )
      MvCatalog.upsert(spark, baseMeta.copy(properties = journalProperties))
    }

    def retainFrozenStaging(batches: Seq[ChangeBatch]): Unit =
      frozenStagingBatches = batches.collect { case batch: StagingChangeBatch => batch }.toVector

    def consumedBatches: Seq[ChangeBatch] = changeBatches ++ frozenStagingBatches

    def updatedMeta(baseMeta: MvMetadata, dataVersion: Long): MvMetadata = {
      val pinPropertyKeys = Set(
        MvMetadata.TimeTravelPinStatusKey,
        MvMetadata.TimeTravelPinsKey,
        MvMetadata.TimeTravelPinReasonKey,
        SparkTimeTravelSql.PinnedSourceIdentitiesPropertyKey,
        MvMetadata.SourceVersionAdvancePreMvVersionKey,
        MvMetadata.SourceVersionAdvanceCascadePathKey
      )
      val watermarkKeys = repin.targetVersions.keySet.map(source => s"${MvMetadata.WatermarkKeyPrefix}$source")
      val retained = baseMeta.properties.filterNot { case (key, _) =>
        pinPropertyKeys.contains(key) || watermarkKeys.contains(key)
      }
      // Advance the persisted physical identity by VERSION only: the frozen
      // relation's dataPath/metadata.id are unchanged (a change was rejected
      // before this point), so carry them forward and re-stamp just the version.
      val advancedIdentityProps =
        MvCommandHelper.persistedPinnedSources(baseMeta.properties, baseMeta.sourceTables) match {
          case Some(pins) if pins.nonEmpty =>
            SparkTimeTravelSql.pinnedSourceIdentityProperties(
              SparkTimeTravelSql.ResolvedSnapshotPinBindings(
                Seq.empty,
                Seq.empty,
                pins.map { pin =>
                  repin.targetVersions
                    .get(pin.operationalSource.alias)
                    .map(version => pin.copy(pin = pin.pin.copy(clause = s"VERSION AS OF $version")))
                    .getOrElse(pin)
                }
              )
            )
          case _ => Map.empty[String, String]
        }
      val stableIdentity = originalMeta.properties
        .get(MvMetadata.DefinitionIdentityKey)
        .filter(_.nonEmpty)
        .getOrElse(MvCatalog.mvIdentity(originalMeta))
      val properties = retained ++
        Map(MvMetadata.DefinitionIdentityKey -> stableIdentity) ++
        advancedIdentityProps ++
        MvMetadata.timeTravelPinProperties(
          TimeTravelPinStatus.Applied,
          repin.pins,
          TimeTravelPinReason.PinsResolved
        ) ++
        MvMetadata.changeWatermarkProperties(
          repin.targetVersions.map { case (source, version) =>
            source -> ChangeWatermark.DeltaVersion(version)
          }
        )
      baseMeta.copy(querySql = repin.querySql, lastVersion = dataVersion, properties = properties)
    }

    def markCommitted(): Unit = committed = true

    def isCommitted: Boolean = committed

    /** Record that publication has begun (frozen-delta consume, cascade/staging
      * record, markConsumed, watermark, metadata publish). A failure past this
      * point may have leaked durable downstream state a pre-commit rollback
      * cannot prove reverted, so the write-ahead guard must stay set. */
    def markFinalizeStarted(): Unit = finalizeStarted = true

    /** Bind the write-ahead operation-guard token owned by THIS advance so a
      * clean pre-commit rollback can release exactly this guard, and no other. */
    def recordPinnedGuardToken(token: String): Unit = pinnedGuardToken = Some(token)

    def rollback(spark: SparkSession, originalError: Throwable): Unit = {
      paths.synchronized(paths.toVector).foreach { path =>
        try StagingCatalog.removeStagingPathEverywhere(spark, path)
        catch { case cleanupError: Throwable => originalError.addSuppressed(cleanupError) }
        try {
          val hadoopPath = new Path(path)
          val fs         = hadoopPath.getFileSystem(spark.sessionState.newHadoopConf())
          if (fs.exists(hadoopPath)) fs.delete(hadoopPath, /* recursive = */ true)
        } catch { case cleanupError: Throwable => originalError.addSuppressed(cleanupError) }
      }

      // Track whether the MV data and tracked version were provably rolled back
      // to the pre-advance state. Any failure — an unreadable backing table, a
      // version regression below the pre-advance version, or a RESTORE / tracked-
      // version / metadata sync failure — means we cannot prove a clean revert, so
      // the write-ahead guard is left set (repair-required).
      var restoreOk       = true
      var rollbackVersion = originalMeta.lastVersion
      try {
        DeltaTableVersion.latestOption(spark, originalMeta.location) match {
          case None =>
            // The backing table is unreadable-as-absent: cannot prove a clean revert.
            restoreOk = false
          case Some(liveVersion) =>
            val currentVersion =
              if (CommandConcurrencyInjection.forceVersionBelowPre) preRefreshMvVersion - 1L else liveVersion
            if (currentVersion < preRefreshMvVersion)
              // A backing-MV version below the pre-advance version is an
              // unrecoverable inconsistency: do not attempt a doomed RESTORE.
              restoreOk = false
            else if (currentVersion > preRefreshMvVersion) {
              CommandConcurrencyInjection.maybeFailPinRollbackRestore()
              val escaped = originalMeta.location.replace("`", "``")
              CommandLocalState.withDmlBypass {
                spark
                  .sql(s"RESTORE TABLE delta.`$escaped` TO VERSION AS OF $preRefreshMvVersion")
                  .collect()
              }
              rollbackVersion = DeltaTableVersion.requireLatest(spark, originalMeta.location)
            }
          // currentVersion == preRefreshMvVersion: the apply never advanced the
          // MV, so the pre-advance data is already live and nothing is restored.
        }
      } catch {
        case restoreError: Throwable =>
          restoreOk = false
          originalError.addSuppressed(restoreError)
      }

      var metadataOk = true
      try {
        CommandConcurrencyInjection.maybeFailCatalogRepairMarkerUpsert()
        MvCatalog.upsert(spark, originalMeta.copy(lastVersion = rollbackVersion))
      } catch {
        case metadataError: Throwable =>
          metadataOk = false
          originalError.addSuppressed(metadataError)
      }

      releaseGuardIfCleanlyRolledBack(spark, originalError, restoreOk, metadataOk)
    }

    /** Release the write-ahead operation guard ONLY when this in-process rollback
      * is provably complete: the failure struck before any publication (so no
      * cascade/staging/markConsumed/watermark state escaped), it was not a source
      * rebind (the frozen relation is intact), the backing MV was RESTORED to its
      * pre-advance version, and the tracked-version/metadata sync landed. The
      * release is strictly token-owned, so a foreign or newer guard is never
      * deleted. Any failure leaves the guard set (repair-required) and is surfaced
      * through the original error — exactly like a crash, which never runs this
      * rollback and so also stays fail-closed. */
    private def releaseGuardIfCleanlyRolledBack(
        spark: SparkSession,
        originalError: Throwable,
        restoreOk: Boolean,
        metadataOk: Boolean
    ): Unit = {
      val cleanlyRolledBack =
        restoreOk && metadataOk && !finalizeStarted &&
          !originalError.isInstanceOf[SourceIdentityRebindingException]
      if (cleanlyRolledBack) pinnedGuardToken.foreach { token =>
        val released =
          try MvCommandHelper.releasePinnedOperationGuard(spark, name, token)
          catch {
            case releaseError: Throwable =>
              originalError.addSuppressed(releaseError)
              false
          }
        if (!released)
          originalError.addSuppressed(
            new IllegalStateException(
              s"[openivm-mv] advance_source_versions view='${MvCommandHelper.sqlIdent(name)}' rolled back cleanly " +
                "but could not release its pinned-operation guard; the view is left blocked (repair-required) and " +
                "must be dropped and recreated"
            )
          )
      }
    }
  }

  private def prepareSourceVersionAdvance(
      spark: SparkSession,
      meta: MvMetadata,
      request: SourceVersionAdvanceRequest,
      heads: RefreshStartHeads
  ): PreparedSourceVersionAdvance = {
    if (meta.refreshType == RefreshTypeCode.FullRefresh && meta.refreshPolicy != RefreshPolicy.Full)
      throw new AnalysisException(
        "_LEGACY_ERROR_TEMP_2273",
        Map(
          "message" -> (
            s"ALTER MATERIALIZED VIEW ${MvCommandHelper.sqlIdent(name)} ADVANCE SOURCE VERSIONS " +
              "requires an incrementally maintained materialized view; FULL_REFRESH is not supported"
          )
        )
      )
    if (
      !meta.emitsCascadeViewDelta && meta.usesBackingDataTable &&
      !MvProjectionSource.isProjection(spark, MvCommandHelper.sqlIdent(name))
    )
      throw new AnalysisException(
        "_LEGACY_ERROR_TEMP_2273",
        Map(
          "message" -> (
            s"ALTER MATERIALIZED VIEW ${MvCommandHelper.sqlIdent(name)} ADVANCE SOURCE VERSIONS " +
              "cannot synthesize a downstream signed cascade for this filtered backing-table shape"
          )
        )
      )

    val advancePersistedPins =
      MvCommandHelper.persistedPinnedSources(meta.properties, meta.sourceTables)
    // ADVANCE requires each pinned source's live physical identity to still equal
    // the one persisted at CREATE: a drop/recreate at a new dataPath/metadata.id
    // is a rebind, not an advance, and is rejected before any version is moved.
    val advanceBinding = MvCommandHelper.requirePinBinding(
      spark,
      SparkTimeTravelSql.PinIdentityOperation.Advance,
      name,
      meta.querySql,
      meta.sourceTables,
      Map.empty,
      meta.properties
    )
    // Independently resolve every requested identifier by physical Delta identity
    // (case/quote-preserving) and require it to name a persisted pinned source by
    // exact dataPath + metadata.id; pass the resolved operational-alias mapping to
    // repin so external input is never suffix-matched.
    val resolvedRequest =
      MvCommandHelper.resolveAdvanceRequest(
        spark,
        name,
        request.versionsBySource,
        advancePersistedPins.getOrElse(Seq.empty)
      )

    val repin = SparkTimeTravelSql
      .repinVersions(
        meta.querySql,
        meta.sourceTables,
        advanceBinding.resolvedPins,
        advancePersistedPins.getOrElse(Seq.empty),
        resolvedRequest
      )
      .fold(
        detail =>
          throw new AnalysisException(
            "_LEGACY_ERROR_TEMP_2273",
            Map(
              "message" ->
                s"Cannot advance source versions for ${MvCommandHelper.sqlIdent(name)}: $detail"
            )
          ),
        identity
      )
    val preRefreshMvVersion = heads.latest(meta.location)
    if (preRefreshMvVersion != meta.lastVersion)
      throw new IllegalStateException(
        s"Cannot advance source versions for ${MvCommandHelper.sqlIdent(name)}: " +
          s"materialized-view metadata records Delta version ${meta.lastVersion}, " +
          s"but the backing table is at version $preRefreshMvVersion"
      )
    new PreparedSourceVersionAdvance(meta, repin, preRefreshMvVersion)
  }

  // A refresh can commit target rows and then lose its state publication, or its driver can stop between two target
  // commits or before its catalog commit, also with the Delta catalog. The recorded state then still describes its
  // recorded version. When every later commit is proven to come from a refresh that started from that state, restoring
  // that version lets an INCREMENTAL STRICT view replay the same source interval incrementally. In intercept mode the
  // retry must also prove, with `interceptReplay`, that the changes it collected contain the lost refresh's input, and
  // the restore withdraws the changes those refreshes staged for the views that read this one. Any other history, or a
  // target that moves while it is inspected, remains a state lag that STRICT refuses.
  private def restoreUnacknowledgedRefresh(
      spark: SparkSession,
      meta: MvMetadata,
      binding: String,
      cursors: Map[String, Long],
      interceptReplay: Option[InterceptRefreshInput.Replay] = None
  ): MvMetadata = {
    val propagation = ChangePropagationFactory.forSession(spark)
    val supported =
      if (interceptReplay.nonEmpty)
        propagation.requiresDmlInterception &&
        (!FeatureGate.deltaCatalogEnabled(spark) || MvCommandHelper.interceptWitnessEnabled(spark))
      else propagation.mode == ChangeFeedMode.Cdf && !propagation.requiresDmlInterception
    if (
      meta.refreshPolicy != RefreshPolicy.IncrementalStrict || !supported ||
      meta.properties.contains(DeltaSourcePolicy.Property) || meta.lastVersion < 0L ||
      spark.sessionState.conf.ignoreMissingFiles || spark.sessionState.conf.ignoreCorruptFiles
    ) return meta
    val head = DeltaTableVersion.requireSnapshot(spark, meta.location)
    val log  = head.deltaLog
    val id   = meta.properties.get(MvMetadata.TargetDeltaTableIdKey)
    if (head.version <= meta.lastVersion || !id.contains(head.metadata.id)) return meta
    val view = MvCommandHelper.sqlIdent(name)
    def decline(outcome: String, reason: String = ""): MvMetadata = {
      logWarning(
        s"[openivm-mv] refresh view='$view' outcome='$outcome' recorded_version=${meta.lastVersion} " +
          s"live_version=${head.version}" + (if (reason.isEmpty) "" else s" reason='$reason'")
      )
      meta
    }
    val base = RefreshCommitEvidence.provenBase(spark, meta, binding, cursors, head) match {
      case Some(snapshot) => snapshot
      case None           => return decline("unacknowledged_refresh_unproven")
    }
    interceptReplay.flatMap(InterceptRefreshInput.unproven(spark, meta, _)) match {
      case Some(reason) => return decline("unacknowledged_refresh_unproven_input", reason)
      case None         => ()
    }
    val owner = MaterializedViewLifecycle.liveOwnership(spark, name, meta)
    if (!owner.owned || owner.dataTableId != id) return decline("unacknowledged_refresh_unowned")
    // Changes the unpublished refreshes staged for views that read this one describe the commits the restore undoes.
    val producers =
      if (propagation.requiresDmlInterception) UnpublishedRefreshRecovery.stoppedProducers(spark, name, meta)
      else Set.empty[String]
    val restored =
      if (DeltaCommitClassifier.unchangedSuffixStart(log, meta.lastVersion, head.version).isDefined) head.version
      else {
        CommandConcurrencyInjection.maybePauseBeforeUnacknowledgedRestore()
        try RefreshCommitEvidence.restore(spark, base, head)
        catch {
          case NonFatal(_) if log.update().version != head.version =>
            return decline("unacknowledged_refresh_moved")
          case NonFatal(e) =>
            throw new IllegalStateException(
              s"Cannot restore $view to its recorded version ${meta.lastVersion} after an unacknowledged refresh",
              e
            )
        }
      }
    val current = log.update()
    require(
      current.version >= restored && current.metadata.id == head.metadata.id &&
        DeltaCommitClassifier.unchangedSuffixStart(log, meta.lastVersion, current.version).isDefined,
      s"Target of $view does not match its recorded version ${meta.lastVersion}"
    )
    UnpublishedRefreshRecovery.withdrawProducers(spark, name, meta, producers)
    logWarning(
      s"[openivm-mv] refresh view='$view' outcome='unacknowledged_refresh_restored' " +
        s"recorded_version=${meta.lastVersion} live_version=${head.version} restored_version=${current.version}"
    )
    // The replay publishes the restored rows' version together with its own; until then the recorded state stays.
    meta.copy(lastVersion = current.version)
  }

  private def recoverInterruptedSourceVersionAdvance(spark: SparkSession, meta: MvMetadata): MvMetadata = {
    val preVersionRaw = meta.properties.get(MvMetadata.SourceVersionAdvancePreMvVersionKey)
    val cascadePath   = meta.properties.get(MvMetadata.SourceVersionAdvanceCascadePathKey)
    if (preVersionRaw.isEmpty && cascadePath.isEmpty) return meta
    if (preVersionRaw.isEmpty || cascadePath.isEmpty)
      throw new IllegalStateException(
        s"Materialized view ${MvCommandHelper.sqlIdent(name)} has an incomplete source-version advancement journal"
      )

    val preVersion = scala.util.Try(preVersionRaw.get.toLong).toOption.filter(_ >= 0L).getOrElse {
      throw new IllegalStateException(
        s"Materialized view ${MvCommandHelper.sqlIdent(name)} has an invalid source-version advancement journal"
      )
    }
    val path = cascadePath.get
    StagingCatalog.removeStagingPathEverywhere(spark, path)
    val hadoopPath = new Path(path)
    val fs         = hadoopPath.getFileSystem(spark.sessionState.newHadoopConf())
    if (fs.exists(hadoopPath)) fs.delete(hadoopPath, /* recursive = */ true)

    val viewPin = meta.properties.get(RefreshPolicyTransition.ViewPinVersionKey).map { raw =>
      val schema = spark.table(MvCommandHelper.sqlIdent(name)).schema
      RefreshPolicyTransition.pinView(spark, name, meta, schema, raw.toLong)
      schema
    }
    DeltaTableVersion.latestOption(spark, meta.location).foreach { currentVersion =>
      if (currentVersion != preVersion) {
        val escaped = meta.location.replace("`", "``")
        CommandLocalState.withDmlBypass {
          spark.sql(s"RESTORE TABLE delta.`$escaped` TO VERSION AS OF $preVersion").collect()
        }
      }
    }
    viewPin.foreach(RefreshPolicyTransition.publishView(spark, name, meta, _))
    val restoredVersion = DeltaTableVersion.requireLatest(spark, meta.location)
    val recovered = meta.copy(
      lastVersion = restoredVersion,
      properties = meta.properties -- Seq(
        MvMetadata.SourceVersionAdvancePreMvVersionKey,
        MvMetadata.SourceVersionAdvanceCascadePathKey,
        RefreshPolicyTransition.ViewPinVersionKey
      )
    )
    MvCatalog.upsert(spark, recovered)
    logWarning(
      s"[openivm-mv] advance_source_versions view='${MvCommandHelper.sqlIdent(name)}' " +
        s"outcome='recovered_interrupted_apply' restored_version='$preVersion'"
    )
    recovered
  }

  private def runUnderLock(
      spark: SparkSession,
      lockedMeta: Option[MvMetadata],
      lockAcqMs: Long,
      recordTargetId: String => Unit,
      recordOutcome: (String, String, Option[String]) => Unit,
      recordFingerprint: (TableIdentifier, String, String, Map[String, String]) => Unit,
      compilerSession: SparkSession,
      lockedUpstreams: Seq[MvCommandHelper.DirectMvDependency],
      upstreamCuts: Map[MvCommandHelper.DirectMvDependency, Long],
      approval: Option[String],
      targetWrites: DeltaWriteTransactions.Recording
  ): Seq[Row] = {
    import MvCommandHelper._
    import org.openivm.spark.compiler.LptsSparkDialect

    // Refresh-scoped AQE broadcast cap.
    //
    // openivm-emitted recompute programs (SIMPLE_PROJECTION view-delta CTAS,
    // GROUP_RECOMPUTE / AGGREGATE_GROUP INSERT MERGE, WINDOW_PARTITION refresh)
    // compose long CTE chains over multi-table joins. Catalyst's plan-time
    // estimates for these chains are derived from compressed Parquet file sizes
    // and don't account for row-expansion through SCD2 range joins, count
    // monoids, or LEFT SEMI / LEFT OUTER joins that may not push down through
    // the chain.
    //
    // With AQE enabled, the runtime post-shuffle stats for an intermediate
    // stage can come back well under `spark.sql.autoBroadcastJoinThreshold`
    // (100 MiB in the bench config). AQE then PROMOTES the next join to
    // BroadcastHashJoin. When the upstream operator materialises that
    // intermediate, the actual relation exceeds Spark's hard-coded 8 GiB
    // BroadcastExchangeExec cap and the whole refresh fails with
    // `Cannot broadcast the table that is larger than 8.0 GiB: <N> GiB`.
    // dbt-spark-livy's `retry_all` retries the same deterministic failure
    // for hours, making it look "flaky" while it's actually a plan pathology.
    //
    // We disable AQE's runtime broadcast PROMOTION for the refresh scope
    // (sets `spark.sql.adaptive.autoBroadcastJoinThreshold` to -1) while
    // preserving the plan-time `spark.sql.autoBroadcastJoinThreshold` so the
    // WINDOW_PARTITION / AGGREGATE_GROUP MERGE patterns that depend on a
    // genuinely-small-side broadcast at plan time still get one. Net effect:
    // Catalyst's initial cost-based plan stays intact, but AQE will not
    // escalate a join to broadcast at runtime based on post-shuffle stats
    // from an openivm CTE chain whose true row count it can't predict.
    //
    // Scope: `spark` here is the per-refresh cloneSession (see entry point
    // above), so this override applies only to this refresh and does not
    // leak to sibling refreshes or to user queries.
    spark.conf.set("spark.sql.adaptive.autoBroadcastJoinThreshold", "-1")

    // Tag this refresh's Delta commits, so a later refresh can tell its own unacknowledged target commits from any
    // other writer's. Once the recorded state is loaded, every tag also carries that state's binding.
    spark.conf.set(DeltaCommitClassifier.CommitUserMetadataKey, DeltaCommitClassifier.RefreshCommit)

    // Per-stmt PLAN-TIME broadcast disable.
    //
    // The AQE override above only blocks runtime PROMOTION of joins to
    // broadcast based on post-shuffle stats. Catalyst's `JoinSelection`
    // strategy independently selects broadcast at PLAN TIME using row-count
    // estimates derived from compressed Parquet stats. For a multi-table
    // join over an openivm view body that includes SCD2 range joins (e.g.
    // `CAST(d.dt AS TIMESTAMP) BETWEEN s.effective_timestamp AND
    // s.end_timestamp`), Catalyst's plan-time estimate of an intermediate
    // relation can be tiny (file-size-derived) while the actual row count
    // explodes through the SCD2 multiplicity at execution. The resulting
    // BroadcastExchange then exceeds Spark's hard-coded 8 GiB build cap
    // (`BroadcastExchangeExec.scala:166`) and the refresh fails with
    // `Cannot broadcast the table that is larger than 8.0 GiB: <N> GiB`.
    //
    // We must NOT globally disable plan-time broadcast — small-side
    // broadcast for DELETE MERGEs (whose source is a `SELECT DISTINCT
    // openivm_left_key FROM <view_deltas>` tiny relation) is a desirable
    // optimisation. So this disable is narrowly scoped to the two
    // statement shapes that actually wrap the full MV body:
    //
    //   (a) the view-delta CTAS (refresh stmt[0]) — fused fast path AND
    //       on-disk CTAS fallback;
    //   (b) every openivm-emitted recompute INSERT MERGE
    //       (`MERGE INTO … USING (… <full view body> …) AS d ON false
    //       WHEN NOT MATCHED THEN INSERT`) — used by SIMPLE_PROJECTION,
    //       AGGREGATE_GROUP, WINDOW_PARTITION, GROUP_RECOMPUTE, etc.
    //
    // The conf must remain set across the DataFrame action (`.cache()` +
    // `.count()` on the fused path, `.collect()` on the on-disk path), not
    // just construction — Catalyst plans lazily inside the action.
    def withPlanTimeBroadcastDisabled[A](body: => A): A = {
      val key         = "spark.sql.autoBroadcastJoinThreshold"
      val adaptiveKey = "spark.sql.adaptive.autoBroadcastJoinThreshold"
      val sessionStatic =
        spark.conf.getOption(key).flatMap(v => scala.util.Try(v.toLong).toOption)

      val overrides = scala.collection.mutable.LinkedHashMap.empty[String, String]
      // (1) Disable PLAN-TIME broadcast: Catalyst under-estimates the SCD2
      // multiplicity and would auto-broadcast a relation that explodes past the
      // 8 GiB build cap at execution.
      overrides += (key -> "-1")
      // (2) But let AQE convert the small-side SCD2 dimension sort-merge joins
      // to broadcast-hash joins at RUNTIME, keyed on the ACTUAL materialised
      // shuffle size — safe against the explosion (AQE measures the exploding
      // intermediate as large and keeps the sort-merge join). Result-invariant.
      // Gated by `spark.openivm.refresh.adaptiveBroadcast.*`.
      if (FeatureGate.adaptiveBroadcastEnabled(spark)) {
        overrides += (adaptiveKey ->
          FeatureGate.adaptiveBroadcastThresholdBytes(spark.sparkContext.getConf, sessionStatic).toString)
      }
      // (3) Runtime-filter (bloom / semi-join) pushdown: every IVM view-delta is
      // a union of delta-rule terms, one of which is `FULL_SOURCE ⋈ Δdimension`
      // (e.g. `gold.fact_market_history` scanning the whole `daily_market`
      // against the handful of changed `dim_security` rows). A runtime filter
      // built from the tiny Δ side prunes the full-source scan to the affected
      // keys — the dominant SF10 cost. Result-invariant (an exact/superset
      // filter), gated by `spark.openivm.refresh.runtimeFilter.*`.
      overrides ++= FeatureGate.runtimeFilterConfOverrides(spark)

      val prev = overrides.keys.map(k => k -> spark.conf.getOption(k)).toList
      overrides.foreach { case (k, v) => spark.conf.set(k, v) }
      try body
      finally
        prev.foreach {
          case (k, Some(v)) => spark.conf.set(k, v)
          case (k, None)    => spark.conf.unset(k)
        }
    }

    val refreshT0  = System.nanoTime()
    val viewLabel  = sqlIdent(name)
    val viewMeta   = metaName(name)
    val threadName = Thread.currentThread().getName
    val profile    = RefreshProfile.start(spark, viewMeta, RefreshProfile.Mode.Refresh)
    val refreshId  = profile.refreshId
    val sqlLog     = RefreshSqlLog.start(spark, refreshId, viewMeta, RefreshSqlLog.ModeRefresh)
    // A query-log-only monotonic counter. Independent of the perf
    // `stmtCounter` so source-delta registrations, count-monoid cleanup,
    // post-cleanup, and drop-cleanup get clean sequential row ids.
    val qlogOrder = new java.util.concurrent.atomic.AtomicInteger(0)
    profile.appendStep("acquire_locks", s"thread=$threadName", lockAcqMs)
    RefreshProjectionCandidateLimit.record(profile, RefreshProjectionCandidateLimit(spark))
    RefreshPerf.emit(refreshId, viewLabel, "start", s"thread='$threadName'")
    var endEmitted                                                  = false
    var queryLogOutcome                                             = "refresh_failed"
    var refreshTypeForFailure                                       = "UNKNOWN"
    var pendingDeltasForFailure                                     = 0
    var preparedSourceAdvance: Option[PreparedSourceVersionAdvance] = None
    // Heads of the view's own table, recorded before this refresh writes it, for its reads after the write.
    val refreshStartHeads = new RefreshStartHeads(spark, viewLabel)
    var refreshInsightClassification =
      Option.empty[OpenIvmMaterializedViewInsightEvents.Classification]

    var decisionReason = Option.empty[String]

    var evidenceCapture = Option.empty[CdfCreateSnapshots.Captured]
    var evidenceQuery   = Option.empty[LogicalPlan]
    var evaluationClock = EvaluationClock.NotEvaluated

    def emitEnd(outcome: String, refreshTypeName: String, pendingDeltas: Int): Unit = {
      if (!endEmitted) {
        endEmitted = true
        queryLogOutcome = outcome
        recordOutcome(refreshId, outcome, decisionReason)
        refreshInsightClassification.foreach { classification =>
          OpenIvmMaterializedViewInsightEvents.refreshCompleted(
            spark,
            refreshId,
            viewMeta,
            outcome,
            classification
          )
        }
        OpenIvmExecutionSpan.recordActivePendingDeltaCount(pendingDeltas.toLong)
        val totalMs = (System.nanoTime() - refreshT0) / 1000000L
        RefreshPerf.emit(
          refreshId,
          viewLabel,
          "end",
          s"total_ms=$totalMs refresh_type='$refreshTypeName' " +
            s"outcome='$outcome' pending_deltas=$pendingDeltas"
        )
        profile.appendStep(
          "total_refresh",
          s"refresh_type=$refreshTypeName;outcome=$outcome;pending_deltas=$pendingDeltas",
          totalMs
        )
        profile.completeSpan(outcome, threadName)
        if (RefreshEvidence.RecordedOutcomes.contains(outcome))
          RefreshEvidence.recordRefresh(
            spark,
            profile,
            outcome,
            refreshTypeName,
            MvCatalog.lookupReadOnly(spark, name),
            evidenceCapture,
            evaluationClock,
            liveRead = outcome == "full_refresh_executed" && evidenceCapture.isEmpty,
            query = evidenceQuery,
            reason = decisionReason
          )
        profile.timeStep("profile_persist") {
          profile.persist()
        }
        profile.timeObservedStep("sql_log_handoff") {
          sqlLog.flush()
        }
      }
    }

    val staging = new AgedCdf
    try {
      // The view's locks have been held since `lockedMeta` was read, so a found row is still current.
      val loadedMeta = lockedMeta
        .orElse(MvCatalog.lookup(spark, name))
        .getOrElse {
          emitEnd("metadata_not_found", "UNKNOWN", 0)
          RestoredGeneration.requireRegistered(spark, name)
          throw new AnalysisException(
            "TABLE_OR_VIEW_NOT_FOUND",
            Map("relationName" -> sqlIdent(name))
          )
        }
      val propagation    = ChangePropagationFactory.forSession(spark)
      val recoverableCdf = propagation.mode == ChangeFeedMode.Cdf
      val acknowledgedCursors =
        if (recoverableCdf) RefreshCommitEvidence.cursors(spark, metaName(name), loadedMeta)
        else Map.empty[String, Long]
      // A STRICT intercept refresh is bound to the staging records its view had consumed when it started, also when the
      // intercept witness ties them to the Delta catalog.
      val interceptCut =
        if (
          propagation.requiresDmlInterception &&
          (!FeatureGate.deltaCatalogEnabled(spark) || interceptWitnessEnabled(spark)) &&
          loadedMeta.refreshPolicy == RefreshPolicy.IncrementalStrict
        ) Some(InterceptRefreshInput.cut(spark, metaName(loadedMeta.name)))
        else None
      var commitBinding = RefreshCommitEvidence.binding(loadedMeta, acknowledgedCursors, interceptCut)
      // An intercept refresh also states the consumed cut and the completed-refresh token its binding covers: the
      // refresh before it published both only after its own commits, so a chain of lost refreshes is proven from them.
      def startToken(state: MvMetadata): Option[String] =
        interceptCut.flatMap(_ => state.properties.get(StagingCatalog.CompletedRefreshTokenKey))
      var commitToken = startToken(loadedMeta)
      // The target ID lets a later refresh or a consumer tell this refresh's commits from foreign ones.
      val targetIdentity = loadedMeta.properties.get(MvMetadata.TargetDeltaTableIdKey).filter(_.nonEmpty)
      RefreshCommitEvidence.tag(
        spark,
        commitBinding,
        loadedMeta.sourceTables,
        None,
        targetIdentity,
        refreshId,
        interceptCut,
        commitToken
      )
      val guardedTarget = expectedQueryHash.flatMap { hash =>
        profile.timeObservedStep("ensure_refresh_validation") {
          val ownership =
            MaterializedViewLifecycle.liveOwnership(
              spark,
              name,
              loadedMeta,
              reuseResolution = FeatureGate.guardResolutionReuseEnabled(spark)
            )
          if (!ownership.owned)
            throw new IllegalStateException(
              s"Materialized view ${sqlIdent(name)} is not the registered live target: ${ownership.reason}"
            )
          val key = MaterializedViewLifecycle.QueryHashKey
          val path =
            if (ownership.resolvedDelta.isDefined) "direct_delta"
            else if (ownership.resolvedViewHash.isDefined) "public_view"
            else "catalog"
          val liveHash = profile.timeObservedStep("guard_query_hash", s"resolution=$path") {
            MaterializedViewLifecycle.liveQueryHash(spark, name, ownership)
          }
          if (!loadedMeta.properties.get(key).contains(hash) || !liveHash.contains(hash))
            throw new IllegalStateException(s"Materialized view ${sqlIdent(name)} query hash mismatch")
          val tableId = ownership.dataTableId.getOrElse {
            throw new IllegalStateException(s"Materialized view ${sqlIdent(name)} has no physical Delta table ID")
          }
          if (!loadedMeta.properties.get(MvMetadata.TargetDeltaTableIdKey).contains(tableId))
            throw new IllegalStateException(
              s"Materialized view ${sqlIdent(name)} has no matching persisted physical Delta table ID; " +
                "guarded refresh cannot verify this target"
            )
          expectedTableId.foreach { expected =>
            if (expected != tableId)
              throw new IllegalStateException(s"Materialized view ${sqlIdent(name)} expected table ID mismatch")
          }
          recordTargetId(tableId)
          ownership.resolvedDelta.map(_.deltaLog).orElse(ownership.resolvedProjection)
        }
      }
      // Interrupted apply and unacknowledged refresh recovery can both write to the registered path.
      try
        MaterializedViewLifecycle.requireRegisteredGeneration(
          spark,
          name,
          loadedMeta,
          DeltaLog.forTable(spark, new Path(loadedMeta.location)).update()
        )
      catch { case failure: IllegalStateException => throw RestoredGeneration.releasable(spark, name, failure) }
      if (!loadedMeta.properties.contains(DeltaSourcePolicy.Property)) DeltaInputPlan.validate(spark, approval, None)
      val advanced = recoverInterruptedSourceVersionAdvance(spark, loadedMeta)
      // A RESTORE is itself a target mutation. A clocked retry must check the actual collected
      // snapshots (including quiet and locked aliases) before it can undo an unpublished write, and
      // an intercept retry the staged changes it collected.
      val interceptReplay = interceptCut.nonEmpty && InterceptRefreshInput.eligible(loadedMeta)
      val restoreAfterCut = (advanced eq loadedMeta) && policyChange.isEmpty && sourceVersionAdvance.isEmpty &&
        loadedMeta.refreshPolicy == RefreshPolicy.IncrementalStrict &&
        !loadedMeta.properties.contains(DeltaSourcePolicy.Property) && (interceptReplay || recoverableCdf &&
          loadedMeta.properties.contains(ClockedCdf.Property) && loadedMeta.sourceTables.size > 1)
      def recoverTarget(collected: Seq[ChangeBatch] = Seq.empty, from: MvMetadata = loadedMeta): MvMetadata =
        restoreUnacknowledgedRefresh(
          spark,
          from,
          commitBinding,
          acknowledgedCursors,
          interceptCut.filter(_ => interceptReplay).map(InterceptRefreshInput.Replay(_, collected))
        )
      val recoveredMeta =
        if ((advanced ne loadedMeta) || restoreAfterCut) advanced else recoverTarget()
      val staleWitness =
        if (!interceptWitnessEnabled(spark)) None
        else
          recoveredMeta.properties.get(StagingCatalog.CompletedRefreshTokenKey).flatMap { token =>
            val witness = StagingCatalog
              .completedRefreshWitness(spark, metaName(recoveredMeta.name))
              .getOrElse(
                throw new IllegalStateException(s"Missing completed refresh witness for ${sqlIdent(name)}")
              )
            if (!deltaIdentityAt(spark, recoveredMeta.location).flatMap(_._1).contains(witness.tableId))
              throw new IllegalStateException(s"Completed refresh witness target changed for ${sqlIdent(name)}")
            if (witness.dataVersion > recoveredMeta.lastVersion)
              throw new IllegalStateException(s"Invalid completed refresh version for ${sqlIdent(name)}")
            if (witness.token != token || witness.dataVersion != recoveredMeta.lastVersion) Some(witness)
            else None
          }
      if (staleWitness.nonEmpty && sourceVersionAdvance.nonEmpty)
        throw new IllegalStateException(
          s"Materialized view ${sqlIdent(name)} requires recovery before advancing source versions"
        )
      val recorded = staleWitness.fold(recoveredMeta)(witness => recoveredMeta.copy(lastVersion = witness.dataVersion))
      // The Delta catalog can record a STRICT refresh whose staging state was not published. That refresh started from
      // the witnessed state, and the restore after the cut below replays from it, so its later commits carry its binding.
      val witnessed = staleWitness.filter(_ => restoreAfterCut && interceptReplay).map { witness =>
        recoveredMeta.copy(
          lastVersion = witness.dataVersion,
          properties = recoveredMeta.properties.updated(StagingCatalog.CompletedRefreshTokenKey, witness.token)
        )
      }
      witnessed.foreach { state =>
        commitBinding = RefreshCommitEvidence.binding(state, acknowledgedCursors, interceptCut)
        commitToken = startToken(state)
        RefreshCommitEvidence.tag(
          spark,
          commitBinding,
          state.sourceTables,
          None,
          targetIdentity,
          refreshId,
          interceptCut,
          commitToken
        )
      }
      var witnessRestored = false
      // A source advance or a policy change already owns any rollback of the target, the intercept witness
      // recomputes it from the recorded version, and the STRICT proof above restores it.
      val previous =
        if (sourceVersionAdvance.nonEmpty || policyChange.nonEmpty) recorded
        else if (interceptWitnessEnabled(spark))
          profile.timeObservedStep("unpublished_refresh_recovery") {
            UnpublishedRefreshRecovery.withdrawStoppedStages(spark, name, recorded)
            recorded
          }
        else if ((recoveredMeta ne loadedMeta) || loadedMeta.refreshPolicy == RefreshPolicy.IncrementalStrict)
          recorded
        else
          profile.timeObservedStep("unpublished_refresh_recovery") {
            UnpublishedRefreshRecovery.recover(spark, name, recorded, commitBinding)
          }
      // The restore is published, so this refresh's later commits start from it.
      if (previous ne recorded) {
        commitBinding = RefreshCommitEvidence.binding(previous, acknowledgedCursors, interceptCut)
        commitToken = startToken(previous)
        RefreshCommitEvidence.tag(
          spark,
          commitBinding,
          previous.sourceTables,
          None,
          targetIdentity,
          refreshId,
          interceptCut,
          commitToken
        )
      }
      if (previous.properties.contains(DeltaSourcePolicy.Property)) {
        // Under AUTO a subscription rebuilds itself when its own table or an input's history cannot be proven.
        val autoRecoveryPolicyChange = previous.refreshPolicy != RefreshPolicy.Auto &&
          policyChange.contains(RefreshPolicy.Auto)
        require(
          sourceVersionAdvance.isEmpty &&
            (policyChange.forall(_ == previous.refreshPolicy) || autoRecoveryPolicyChange) &&
            staleWitness.isEmpty,
          "A Delta subscription cannot be repinned, repaired, or switched to a different policy. Only ALTER " +
            s"MATERIALIZED VIEW $viewLabel SET REFRESH POLICY AUTO is allowed: a refresh under AUTO rebuilds it from " +
            "its inputs' current snapshots when its own table or an input's history cannot be proven. Otherwise " +
            "DROP and CREATE it"
        )
      }
      if (policyChange.nonEmpty) {
        val ownership = MaterializedViewLifecycle.liveOwnership(spark, name, previous)
        require(ownership.owned, s"Cannot change policy of $viewLabel: ${ownership.reason}")
        require(
          !MvCommandHelper.hasPinnedOperationGuard(spark, name),
          s"Cannot change policy of $viewLabel during pinned recovery"
        )
      }
      if (policyChange.contains(previous.refreshPolicy)) {
        emitEnd("policy_unchanged", previous.refreshTypeName, 0)
        return Seq.empty
      }
      var meta = policyChange.map(RefreshPolicyTransition.prepare(spark, previous, _)).getOrElse(previous)
      // `spark` is the per-refresh clone, so this only covers this refresh's writes.
      deletionVectorColumnConflictConf(spark, meta.location).foreach { case (k, v) => spark.conf.set(k, v) }
      val forcedFull = meta.refreshPolicy == RefreshPolicy.Full
      val clocked    = meta.properties.contains(ClockedCdf.Property)
      val initializingPolicy = policyChange.nonEmpty &&
        (previous.refreshPolicy == RefreshPolicy.Full || (clocked && !previous.properties.contains(
          ClockedCdf.Property
        )))
      if (policyChange.nonEmpty && !forcedFull && !initializingPolicy) {
        require(staleWitness.isEmpty, s"Materialized view $viewLabel requires recovery before changing its policy")
        MvCatalog.upsert(spark, meta)
        emitEnd("policy_changed", meta.refreshTypeName, 0)
        return Seq.empty
      }
      if (sourceVersionAdvance.isEmpty)
        profile.timeObservedStep("upstream_publication_check") {
          UnpublishedRefreshRecovery.requirePublishedUpstreams(spark, name, lockedUpstreams)
        }
      val compileRefreshType = meta.properties
        .get(MvMetadata.CompileRefreshTypeKey)
        .map(_.trim)
        .filter(_.nonEmpty)
        .getOrElse(meta.refreshTypeName)
      val refreshReason = meta.properties
        .get(MvMetadata.RefreshReasonKey)
        .map(_.trim)
        .filter(_.nonEmpty)
        .getOrElse("persisted_classification")
      refreshInsightClassification = Some(
        OpenIvmMaterializedViewInsightEvents.Classification(
          compileRefreshType,
          meta.refreshTypeName,
          refreshReason
        )
      )
      refreshTypeForFailure = meta.refreshTypeName
      def checkSqlSettings(check: => Unit): Unit =
        try check
        catch {
          case e: WindowPartitionKeys.Unproven =>
            decisionReason = Some("sql_settings_unproven")
            emitEnd("incremental_strict_rejected", meta.refreshTypeName, pendingDeltasForFailure)
            throw e
        }

      // Even a quiet cut can advance an offset. Check provenance before collection, but compare
      // session settings only when merging rows. FULL -> STRICT establishes a new baseline below.
      if (
        meta.refreshPolicy == RefreshPolicy.IncrementalStrict && meta.refreshType == RefreshTypeCode.WindowPartition &&
        !clocked && !initializingPolicy
      ) checkSqlSettings(WindowPartitionKeys.requireWindowBaseline(meta))

      preparedSourceAdvance = sourceVersionAdvance.map(prepareSourceVersionAdvance(spark, meta, _, refreshStartHeads))
      // A view's schema never widens: a query that now reads columns it did not read when its fingerprint was
      // recorded, e.g. `SELECT *` over a source that gained one, refuses before anything is written.
      def widenedSchema(widened: SourceFingerprint.Widened): AnalysisException = {
        emitEnd("schema_drift", meta.refreshTypeName, pendingDeltasForFailure)
        new AnalysisException(
          "INCOMPATIBLE_VIEW_SCHEMA_CHANGE",
          Map(
            "viewName"    -> sqlIdent(name),
            "colName"     -> widened.source,
            "expectedNum" -> widened.read.toSeq.sorted.mkString("[", ", ", "]"),
            "actualCols"  -> widened.now.toSeq.sorted.mkString("[", ", ", "]"),
            "suggestion"  -> "CREATE OR REPLACE the materialized view to read the new columns, or DROP and recreate it"
          )
        )
      }
      // CREATE OR REPLACE cannot redefine a view with a Delta subscription: only DROP and CREATE adopt the change.
      def subscriptionDrift(verdict: SourceFingerprint.Verdict): AnalysisException = {
        emitEnd("schema_drift", meta.refreshTypeName, pendingDeltasForFailure)
        val (column, expected, actual) = verdict match {
          case SourceFingerprint.Widened(source, read, now) =>
            (source, read.toSeq.sorted.mkString("[", ", ", "]"), now.toSeq.sorted.mkString("[", ", ", "]"))
          case SourceFingerprint.Changed(fresh) => ("source schema fingerprint", meta.sourceSchemaFingerprint, fresh)
          case current: SourceFingerprint.Current =>
            throw new IllegalStateException(s"Unchanged Delta inputs reported as drift: $current")
        }
        new AnalysisException(
          "INCOMPATIBLE_VIEW_SCHEMA_CHANGE",
          Map(
            "viewName"    -> sqlIdent(name),
            "colName"     -> column,
            "expectedNum" -> expected,
            "actualCols"  -> actual,
            "suggestion" -> ("DROP and recreate the materialized view; CREATE OR REPLACE cannot redefine one with " +
              "a Delta subscription")
          )
        )
      }
      val sourceVersionsAlreadyApplied =
        preparedSourceAdvance.exists(_.changeBatches.isEmpty)
      preparedSourceAdvance.foreach { advance =>
        val sourceVersions = advance.requestedBatches.map(batch =>
          OpenIvmTelemetryContract.SourceVersion(
            batch.baseTable,
            batch.startVersionInclusive,
            batch.endVersionInclusive
          )
        )
        OpenIvmExecutionSpan.recordActiveSourceVersions(sourceVersions)
        if (sourceVersions.nonEmpty)
          OpenIvmInsightEvents.sourceVersions(
            spark,
            refreshId,
            viewMeta,
            org.openivm.spark.insights.OpenIvmInsightsContract.Operation.Refresh,
            "requested_source_versions",
            sourceVersions
          )
      }
      OpenIvmExecutionSpan.recordActiveRefreshClassification(
        compileRefreshType = Some(compileRefreshType),
        effectiveRefreshType = Option(meta.refreshTypeName).map(_.trim).filter(_.nonEmpty),
        refreshReason = Some(refreshReason)
      )
      OpenIvmInsightEvents.classification(
        spark = spark,
        operationId = refreshId,
        materializedView = viewMeta,
        operation = org.openivm.spark.insights.OpenIvmInsightsContract.Operation.Refresh,
        compileRefreshType = compileRefreshType,
        effectiveRefreshType = meta.refreshTypeName,
        reason = refreshReason,
        emitsCascadeViewDelta = meta.emitsCascadeViewDelta
      )

      // Delta's snapshot and change-feed readers follow these session settings even when a read
      // sets either option to false. A skipped file would publish a result or advance a cursor
      // past rows that never return, so a refresh that reads its Delta inputs refuses first.
      val lenientFileReads = spark.sessionState.conf.ignoreMissingFiles || spark.sessionState.conf.ignoreCorruptFiles
      def refuseLenientFileReads(): Nothing = {
        val outcome =
          if (meta.refreshPolicy == RefreshPolicy.IncrementalStrict) "incremental_strict_rejected"
          else "lenient_file_reads_rejected"
        emitEnd(outcome, meta.refreshTypeName, pendingDeltasForFailure)
        throw new IllegalStateException(
          s"${meta.refreshPolicy.sql} refresh of ${sqlIdent(name)} requires strict file reads; disable " +
            "spark.sql.files.ignoreCorruptFiles and spark.sql.files.ignoreMissingFiles"
        )
      }
      val requireStrictFileReads: () => Unit = () => if (lenientFileReads) refuseLenientFileReads()

      val viewNameStr =
        if (propagation.requiresDmlInterception && !FeatureGate.deltaCatalogEnabled(spark)) metaName(meta.name)
        else metaName(name)
      val sourceWatermarks = meta.changeWatermarks
      // A recompute reads its sources whole: it collects every change the view has not applied
      // instead of placing a local-time cut from an earlier release, and drops that cut.
      val legacyCutKeys =
        if (forcedFull || initializingPolicy)
          sourceWatermarks.collect { case (source, _: ChangeWatermark.LegacyTxnTs) =>
            MvMetadata.WatermarkKeyPrefix + source
          }.toSet
        else Set.empty[String]
      val collectWatermarks =
        sourceWatermarks.filterNot { case (source, _) => legacyCutKeys(MvMetadata.WatermarkKeyPrefix + source) }
      val watermarksBySource =
        sourceWatermarks.collect { case (source, ChangeWatermark.DeltaVersion(version)) =>
          source -> version
        }
      if (OpenIvmExecutionSpan.hasActiveExport) {
        val sourceVersions = telemetrySourceVersions(spark, meta.sourceTables, watermarksBySource)
        OpenIvmExecutionSpan.recordActiveSourceVersions(sourceVersions)
        OpenIvmInsightEvents.sourceVersions(
          spark,
          refreshId,
          viewMeta,
          org.openivm.spark.insights.OpenIvmInsightsContract.Operation.Refresh,
          "source_watermarks",
          sourceVersions
        )
      } else {
        OpenIvmInsightEvents.sourceVersions(
          spark,
          refreshId,
          viewMeta,
          org.openivm.spark.insights.OpenIvmInsightsContract.Operation.Refresh,
          "source_watermarks",
          telemetrySourceVersions(spark, meta.sourceTables, watermarksBySource)
        )
      }

      // Snapshot-pin telemetry contract.  The status recorded at CREATE is
      // authoritative and is re-proved here against the user's body through the
      // SAME `pinTelemetry` derivation CREATE used, so the value is
      // operation-invariant: a REFRESH keeps reporting `APPLIED` even though the
      // generated delta program carries no temporal clause of its own.  A
      // persisted status or pin identity that no longer matches the body means
      // the frozen relations are not what the recorded status claims — fail
      // closed rather than emit a status a hydrate guard would trust.
      //
      // Re-resolve the body's pins to their operational sources by physical
      // Delta identity (the same helper CREATE used) BEFORE the freeze and any
      // delta collection. For a pinned view this proves the frozen relations are
      // still the ones CREATE persisted: a duplicate short, a drop/recreate (new
      // dataPath/metadata.id) or a legacy view lacking persisted identities
      // hard-fails here.
      val refreshBinding = MvCommandHelper.requirePinBinding(
        spark,
        SparkTimeTravelSql.PinIdentityOperation.Refresh,
        name,
        meta.querySql,
        meta.sourceTables,
        Map.empty,
        meta.properties
      )
      val refreshResolvedPins = refreshBinding.resolvedPins
      // The verified physical identities this REFRESH re-resolved (and
      // requirePinBinding already proved equal to the ones persisted at CREATE).
      // Reused for the POST identity check in `finalizeRefresh`. The pre-apply MV
      // Delta version is captured now so a POST rebind rolls the MV back to
      // exactly this version with no markers advanced.
      val refreshPinnedIdentities = MvCommandHelper.pathIdentities(refreshResolvedPins)
      val preRefreshMvVersionForPinGuard: Long =
        if (refreshPinnedIdentities.isEmpty) -1L
        else
          // Fail-closed: a pinned refresh MUST be able to capture its pre-apply
          // version so a post-apply rebind can be rolled back. If it cannot be
          // read, abort BEFORE any mutation rather than proceed without rollback
          // capability.
          try {
            CommandConcurrencyInjection.maybeFailPreApplyVersionCapture()
            refreshStartHeads.latest(meta.location)
          } catch {
            case NonFatal(captureFailure) =>
              throw new IllegalStateException(
                s"[openivm-mv] refresh view='${sqlIdent(name)}' cannot capture the pre-apply MV version required " +
                  s"to roll back a pinned-source rebind; aborting before any mutation: ${captureFailure.getMessage}",
                captureFailure
              )
          }
      // REFRESH apply hook: fires after the pin binding is verified and the
      // pre-apply version captured, before the first data mutation.
      CommandConcurrencyInjection.maybePauseBeforeRefreshApply()

      // Write-ahead durable operation guard, token-stamped for THIS operation.
      // beginPinnedGuardBeforeMutation() is called from each real mutation path
      // BEFORE the first source-consuming write; if the guard cannot be
      // written+verified the refresh aborts before any mutation. The guard is
      // cleared ONLY after the post-identity gate passes AND all
      // cascade/markConsumed/watermark work AND the final metadata commit succeed;
      // any rebind/RESTORE/version-sync/publication failure leaves it set, so the
      // MV stays blocked (checked by requirePinBinding) until DROP + recreate.
      val pinnedOpToken = java.util.UUID.randomUUID().toString
      def beginPinnedGuardBeforeMutation(): Unit =
        if (refreshPinnedIdentities.nonEmpty) {
          if (!MvCommandHelper.acquirePinnedOperationGuard(spark, name, pinnedOpToken))
            throw new IllegalStateException(
              s"[openivm-mv] refresh view='${sqlIdent(name)}' cannot acquire the durable pinned-operation guard " +
                "(already held, unreadable, or unwritable); aborting before any mutation"
            )
          // Bind the freshly acquired token to any in-flight source-version advance
          // so a clean pre-commit rollback releases exactly this guard, and no other.
          preparedSourceAdvance.foreach(_.recordPinnedGuardToken(pinnedOpToken))
        }
      def clearPinnedGuardOnSuccess(): Unit =
        if (
          refreshPinnedIdentities.nonEmpty && !MvCommandHelper.releasePinnedOperationGuard(spark, name, pinnedOpToken)
        )
          // Token-owned release failed (delete/verify failed, or a newer guard
          // appeared): do NOT report unrestricted success — leave the block.
          throw new IllegalStateException(
            s"[openivm-mv] refresh view='${sqlIdent(name)}' completed its data work but could not cleanly release " +
              "its pinned-operation guard; the view is left blocked (repair-required) and must be dropped and " +
              "recreated"
          )

      val derivedPin = SparkTimeTravelSql.pinTelemetry(meta.querySql, meta.sourceTables, refreshResolvedPins)
      meta.timeTravelPinStatus.foreach { persisted =>
        val pinsAgree = meta.timeTravelPins.isEmpty || meta.timeTravelPins == derivedPin.pins
        if (persisted != derivedPin.status || !pinsAgree) {
          // A persisted value outside the contract vocabulary reads as
          // COMPILE_FAILED (fail-closed), so corruption lands here too instead
          // of being silently re-derived from the body.
          val recorded = meta.timeTravelPinStatusRaw.getOrElse(persisted)
          throw new IllegalStateException(
            s"[openivm-mv] refresh view='${sqlIdent(name)}' snapshot-pin metadata disagrees with the view body: " +
              s"recorded status='$recorded' pins='${meta.timeTravelPins.mkString(MvMetadata.TimeTravelPinSeparator)}' " +
              s"but the body resolves to status='${derivedPin.status}' " +
              s"pins='${derivedPin.pins.mkString(MvMetadata.TimeTravelPinSeparator)}'. Recreate the view."
          )
        }
      }
      val timeTravelPinStatus = meta.timeTravelPinStatus.getOrElse(derivedPin.status)
      OpenIvmExecutionSpan.recordActiveTimeTravelPinStatus(timeTravelPinStatus, derivedPin.reason)
      logInfo(
        s"[openivm-mv] refresh view='${sqlIdent(name)}' refresh_type='${meta.refreshTypeName}' " +
          MvCommandHelper.pinTelemetryKv(timeTravelPinStatus, derivedPin.reason, derivedPin.pins)
      )

      if (sourceVersionsAlreadyApplied) {
        evidenceQuery = RefreshEvidence.analyzedQuery(spark, profile, meta)
        logInfo(
          s"[openivm-mv] advance_source_versions view='${sqlIdent(name)}' outcome='already_applied' " +
            s"versions='${preparedSourceAdvance.get.repin.targetVersions.toSeq.sorted.mkString(",")}'"
        )
        OpenIvmExecutionSpan.allowActiveCompletedExportReuse()
        emitEnd("source_versions_already_applied", meta.refreshTypeName, 0)
        return Seq.empty
      }

      // A source the view body pinned to a snapshot (`… VERSION AS OF 366`) is a
      // FROZEN relation: rows committed after the pinned version are not part of
      // the view by definition, so their staged deltas must never be applied.
      // `meta.querySql` is the user's SQL verbatim, so the pins are recomputed
      // here rather than persisted as extra metadata.
      val snapshotPinsByQualified: Map[String, String] =
        if (SparkTimeTravelSql.hasSnapshotPin(meta.querySql)) {
          if (refreshResolvedPins.nonEmpty)
            // Frozen sources keyed by the RESOLVED operational source (a
            // `meta.sourceTables` entry), matched by physical Delta identity so a
            // Fabric alias freezes the correct encoded source.
            refreshResolvedPins.map(pin => pin.emitsResolved -> pin.pin.clause).toMap
          else {
            // Fallback (pins could not be physically associated): preserve the
            // suffix-match freeze. Fail closed: a pin that does not bind to
            // exactly one tracked source would leave that relation maintained
            // from live rows while the user believes it is frozen.
            val unresolved = SparkTimeTravelSql.unresolvedPins(meta.querySql, meta.sourceTables)
            if (unresolved.nonEmpty) {
              throw new IllegalStateException(
                s"[openivm-mv] refresh view='${sqlIdent(name)}' cannot maintain snapshot-pinned sources: " +
                  s"${unresolved.mkString("; ")}. Recreate the view with pins that name tracked sources."
              )
            }
            SparkTimeTravelSql.pinsByQualifiedSource(meta.querySql, meta.sourceTables)
          }
        } else Map.empty
      val frozenSources: Set[String] = snapshotPinsByQualified.keySet.map(_.toLowerCase)
      // A frozen CDF range was not consumed into the MV. Do not collect or
      // advance its cursor just to suppress repeated no-op observations.
      // Intercept staging can still be pruned: ADVANCE derives its exact signed
      // interval independently from immutable Delta snapshots.
      val changeFeedSources =
        if (propagation.mode == ChangeFeedMode.Cdf)
          meta.sourceTables.filter(source => !frozenSources.contains(source.toLowerCase))
        else meta.sourceTables
      val executionSnapshotPinsByQualified: Map[String, String] =
        preparedSourceAdvance
          .map(_.repin.targetVersions.map { case (source, version) => source -> s"VERSION AS OF $version" })
          .getOrElse(snapshotPinsByQualified)
      val sourceSnapshotAdvanceOldVersions: Map[String, Long] =
        preparedSourceAdvance
          .map(_.changeBatches.map(batch => batch.baseTable -> batch.startVersionInclusive).toMap)
          .getOrElse(Map.empty)

      // A restarted driver restores the newest published state snapshot, which can predate a
      // refresh that already committed MV data; incremental apply would then replay its deltas.
      lazy val initialTarget = DeltaTableVersion.requireSnapshot(spark, meta.location)
      def checkStateLag(): Option[MvStateLag] =
        profile.timeObservedStep("state_lag_check") {
          if (preparedSourceAdvance.nonEmpty) None
          else
            MvStateLag.detect(spark, meta, initialTarget).orElse {
              staleWitness
                .filterNot(_ => witnessRestored)
                .map(_ => MvStateLag(DeltaTableVersion.requireLatest(spark, meta.location)))
            }
        }
      val lagBeforeCollection = if (restoreAfterCut) None else checkStateLag()
      if (meta.properties.contains(DeltaSourcePolicy.Property)) {
        require(
          !forcedFull && clocked && !initializingPolicy && refreshResolvedPins.isEmpty,
          "Delta subscription has no incremental baseline"
        )
        val query = evidenceQuery.getOrElse(spark.sql(meta.querySql).queryExecution.analyzed)
        evidenceQuery = Some(query)
        val completed =
          try
            DeltaInputRefresh.run(
              spark,
              meta,
              query,
              lagBeforeCollection,
              profile,
              approval,
              requireStrictFileReads,
              recordFingerprint,
              staging,
              subscriptionDrift
            )
          catch {
            case refused: DeltaInputRefresh.UnprovenTarget =>
              decisionReason = Some(refused.reason)
              val strict =
                refused.reason == DeltaInputRefresh.StateLag && meta.refreshPolicy == RefreshPolicy.IncrementalStrict
              emitEnd(if (strict) "incremental_strict_rejected" else "refresh_failed", meta.refreshTypeName, 0)
              throw refused
          }
        if (propagation.requiresDmlInterception && completed.meta.lastVersion > meta.lastVersion)
          DeltaInputRefresh.publishInterceptCascade(spark, meta, completed)
        evidenceCapture = Some(completed.inputs)
        decisionReason = completed.reason
        val observed = completed.inputs.sources.map { source =>
          OpenIvmTelemetryContract.SourceVersion(source.name, watermarksBySource(source.name), source.version)
        }
        OpenIvmExecutionSpan.recordActiveSourceVersions(observed)
        OpenIvmInsightEvents.sourceVersions(
          spark,
          refreshId,
          viewMeta,
          org.openivm.spark.insights.OpenIvmInsightsContract.Operation.Refresh,
          "pending_source_versions",
          observed
        )
        if (!completed.republish) profile.timeStep("metadata_post_sql", "phase=post_cleanup") {
          postRefreshCleanup(
            spark,
            name,
            meta,
            completed.intervals,
            viewNameStr,
            profile,
            sqlLog,
            qlogOrder,
            Some(completed.meta.lastVersion),
            Some(completed.meta)
          )
          DeltaInputPlan.remember(approval, completed.meta, completed.outcome, completed.reason)
        }
        emitEnd(completed.outcome, meta.refreshTypeName, completed.intervals.size)
        return Seq.empty
      }
      // Capture base-table commits no staging record describes (native streaming appends, writes
      // without the extension, records lost to a state restore) before collecting changes.
      val distinctPresence              = meta.properties.get(DistinctPresence.Property).contains("true")
      var distinctPresenceStagedVersion = Option.empty[Long]
      if (!forcedFull && propagation.requiresDmlInterception && !distinctPresence)
        profile.timeStep("metadata_pre_sql", "phase=reconcile_sources") {
          SourceChangeLedger.reconcile(spark, changeFeedSources)
        }

      // Reuse one catalog listing for schema resolution and cascade decisions.
      lazy val allMvsListing: Option[Seq[MvMetadata]] =
        try Some(MvCatalog.list(spark))
        catch { case NonFatal(_) => None }
      lazy val allMvsCached: Seq[MvMetadata] = allMvsListing.getOrElse {
        if (forcedFull || initializingPolicy)
          throw new IllegalStateException(s"Cannot enumerate consumers of $viewLabel")
        Seq.empty
      }

      // Retain the snapshots that determined the change ranges, including quiet
      // inputs. A later lookup can observe a commit outside this refresh, or a
      // name that now resolves to another physical table.
      val collectInputs = propagation.mode == ChangeFeedMode.Cdf && !clocked && !forcedFull &&
        !initializingPolicy && lagBeforeCollection.isEmpty && meta.refreshType != RefreshTypeCode.FullRefresh &&
        (meta.queryHasJoin || (meta.refreshType == RefreshTypeCode.SimpleProjection && preparedSourceAdvance.isEmpty))
      val collectJoin    = collectInputs && meta.queryHasJoin
      val inputSnapshots = Map.newBuilder[String, Snapshot]

      // Resolve a managed CDF input once under its upstream read lock. Only the exact
      // physical table named by the dependency is reusable, and only for this refresh.
      val plainFull = forcedFull && meta.refreshType == RefreshTypeCode.FullRefresh
      val canBindCdf = propagation.mode == ChangeFeedMode.Cdf && !initializingPolicy &&
        lagBeforeCollection.isEmpty && preparedSourceAdvance.isEmpty && refreshResolvedPins.isEmpty
      // A clocked refresh evaluates its inputs at the versions that bounded its change ranges.
      val collectClocked = canBindCdf && !forcedFull && clocked
      val collectCut     = collectInputs || collectClocked
      lazy val resolvedCdf = if (canBindCdf && lockedUpstreams.nonEmpty && (!forcedFull || plainFull)) {
        val locked = lockedUpstreams.map(dep => qualifiedSourceKey(spark, dep.key) -> dep).toMap
        changeFeedSources.distinct.flatMap { source =>
          locked.get(qualifiedSourceKey(spark, source)).flatMap { dep =>
            Try {
              val rows = spark.table(source)
              val plan = rows.queryExecution.analyzed
              for {
                _   <- WindowRefreshSources.identifier(plan)
                log <- DeltaTableVersion.deltaLogFromPlan(plan)
                if normalizeDeltaPath(log.dataPath) == dep.deltaLogDataPath
                // The upstream's read lock is held, so the snapshot analysis loaded is still its latest.
                snapshot = DeltaTableVersion.loadedSnapshot(log)
                if snapshot.metadata.id == dep.deltaTableMetadataId && snapshot.version >= 0L
              } yield {
                inputSnapshots += source -> snapshot
                source                   -> CdfChangePropagation.ResolvedSource(rows, log, snapshot.version)
              }
            }.toOption.flatten
          }
        }.toMap
      } else Map.empty[String, CdfChangePropagation.ResolvedSource]
      // Admission proved each upstream's published cut under its lock, but an external append
      // takes no reader lock. Prove the cut actually collected, on the snapshot that was read:
      // past the published version, only commits that leave the upstream's rows unchanged.
      val collectedSnapshots = scala.collection.mutable.Map.empty[String, Snapshot]
      def verifyUpstreamCut(batches: Seq[ChangeBatch]): Unit =
        batches.collect { case batch: CdfChangeBatch => batch }.foreach { batch =>
          val read = collectedSnapshots
            .get(batch.baseTable)
            .orElse(resolvedCdf.get(batch.baseTable).map(input => DeltaTableVersion.loadedSnapshot(input.log)))
          read.foreach { loaded =>
            val log = loaded.deltaLog
            upstreamCuts.filter(_._1.deltaLogDataPath == normalizeDeltaPath(log.dataPath)).foreach {
              case (dep, published) =>
                val end = batch.endVersionInclusive
                val id  = if (loaded.version == end) loaded.metadata.id else log.getSnapshotAt(end).metadata.id
                // The legacy test injection waives only the acknowledgement, never the identity.
                require(
                  id == dep.deltaTableMetadataId &&
                    (end <= published || CommandConcurrencyInjection.legacyUpstreamReads ||
                      DeltaCommitClassifier.unchangedSuffixStart(log, published, end).isDefined),
                  s"Materialized view $viewLabel cannot read upstream '${dep.key}' at version $end: its table has " +
                    s"unpublished changes after version $published. Refresh the upstream first."
                )
            }
          }
        }
      // Capture the public view definitions before writing. When every input is
      // locked, the same analysis can serve the incremental planner too.
      lazy val pinnedQuery = SparkTimeTravelSql.hasSnapshotPin(meta.querySql)
      lazy val lockedDefinition =
        if (!forcedFull && resolvedCdf.nonEmpty && meta.sourceTables.forall(resolvedCdf.contains) && !pinnedQuery)
          profile.timeObservedStep("locked_definition_analysis") {
            val inputs = resolvedCdf.iterator.map { case (source, input) => source -> input.rows }.toMap
            AppendOnlyProjection.analyzeWithResolvedSources(spark, meta.querySql, inputs)
          }
        else None
      if (profile.isActive)
        evidenceQuery = lockedDefinition.orElse(RefreshEvidence.analyzedQuery(spark, profile, meta))
      // Keep unlocked handles local to this refresh and separate from resolvedCdf.
      // The schema check resolves the name again. A proven append still
      // requires both the original path and the table identity to match.
      lazy val appendUnion = meta.refreshType == RefreshTypeCode.SimpleProjection &&
        spark.sparkContext.getConf.getBoolean(AppendOnlyProjection.CdfUnionEnabledKey, true) &&
        AppendOnlyProjection.hasUnionAll(meta.querySql) && !SparkTimeTravelSql.hasSnapshotPin(meta.querySql)
      lazy val collectUnion = canBindCdf && !forcedFull && changeFeedSources.size > 1 && appendUnion
      lazy val scopeQuery =
        evidenceQuery.orElse(lockedDefinition).getOrElse(spark.sql(meta.querySql).queryExecution.analyzed)
      // The columns of a source the view reads: only their physical identity decides whether its change feed applies.
      def readColumns(source: String): Option[Set[String]] =
        Try(scopeQuery).toOption.flatMap(SourceColumnIdentity.referenced(_, source))
      lazy val joinedGroup = meta.refreshType == RefreshTypeCode.GroupRecompute && meta.queryHasJoin &&
        WindowPartitionKeys.joinedGroup(scopeQuery)
      // A projection between DISTINCT and UNION can make each native change probe
      // include all the other arms. Leave direct UNION DISTINCT on its existing path.
      lazy val distinctUnion = meta.refreshType == RefreshTypeCode.GroupRecompute && !meta.queryHasJoin &&
        !meta.usesBackingDataTable && WindowPartitionKeys.projectedDistinctUnion(scopeQuery)
      lazy val nullableInputs =
        if (meta.refreshType == RefreshTypeCode.SimpleProjection && meta.queryHasJoin)
          LeftJoinAffectedKeys.nullableKeyWidths(spark, scopeQuery, meta.sourceTables)
        else Map.empty[String, Int]
      val ordinaryCdfCut = propagation.mode == ChangeFeedMode.Cdf && !clocked && !initializingPolicy &&
        preparedSourceAdvance.isEmpty && executionSnapshotPinsByQualified.isEmpty
      // A refresh that restores an unpublished commit decides its lag only after the cut.
      lazy val exactText = ordinaryCdfCut && !restoreAfterCut && !forcedFull && lagBeforeCollection.isEmpty &&
        (ExactTextCdf.applies(meta, scopeQuery) || ExactTextCdf.window(meta, scopeQuery))
      val requireCommittedCut = ordinaryCdfCut && meta.refreshPolicy == RefreshPolicy.IncrementalStrict &&
        (meta.refreshType == RefreshTypeCode.WindowPartition || joinedGroup || distinctUnion || nullableInputs.nonEmpty)
      // A later STRICT promotion keeps the current rows and source versions.
      val interceptProjection =
        propagation.requiresDmlInterception && meta.refreshType == RefreshTypeCode.SimpleProjection
      val promotableSettings =
        if (
          interceptProjection || (ordinaryCdfCut && meta.refreshPolicy != RefreshPolicy.IncrementalStrict &&
            (meta.refreshType == RefreshTypeCode.GroupRecompute || meta.refreshType == RefreshTypeCode.SimpleProjection))
        )
          meta.properties.get(WindowPartitionKeys.SettingsKey)
        else None
      // ADVANCE needs an authoritative cut for live peers, even when REFRESH writes no MV rows.
      val mixedPinnedCdf = propagation.mode == ChangeFeedMode.Cdf && !clocked && !initializingPolicy && !forcedFull &&
        lagBeforeCollection.isEmpty && meta.refreshType != RefreshTypeCode.FullRefresh &&
        preparedSourceAdvance.isEmpty && executionSnapshotPinsByQualified.nonEmpty && changeFeedSources.nonEmpty
      val recordCommittedCut = requireCommittedCut || (ordinaryCdfCut && promotableSettings.nonEmpty) || mixedPinnedCdf
      var quietCdfRepair     = Map.empty[String, Long]
      val unionLogs          = Map.newBuilder[String, DeltaLog]
      def collectRegular(): Seq[ChangeBatch] = propagation match {
        case cdf: CdfChangePropagation =>
          if (resolvedCdf.nonEmpty)
            profile.appendStep("cdf_resolved_inputs", s"count=${resolvedCdf.size}", 0L)
          var verifiedLookups = Set.empty[String]
          val (pending, lagging) = cdf.collectChangesAt(
            spark,
            viewNameStr,
            changeFeedSources,
            sourceWatermarks,
            resolvedCdf,
            (source, snapshot) => {
              collectedSnapshots(source) = snapshot
              if (collectUnion) unionLogs += source -> snapshot.deltaLog
              inputSnapshots += source              -> snapshot
              // ADVANCE applies only pinned deltas. A quiet live input must still be the
              // table at the consumed cut, not a replacement with restarted versions.
              if (
                preparedSourceAdvance.nonEmpty && watermarksBySource.get(source).contains(snapshot.version) &&
                CdfCreateSnapshots.trackedAtCreate(
                  meta.properties,
                  source,
                  snapshot.deltaLog.dataPath.toString,
                  snapshot.metadata.id,
                  snapshot.version
                )
              ) verifiedLookups += source
            },
            requireCommittedCut = requireCommittedCut,
            replayFromCommittedCut = mixedPinnedCdf
          )
          verifyUpstreamCut(pending)
          if (preparedSourceAdvance.nonEmpty)
            changeFeedSources.find(s => !verifiedLookups.contains(s)).foreach { source =>
              throw new IllegalStateException(
                s"Cannot advance source versions for ${sqlIdent(name)}: unpinned source $source changed or " +
                  "cannot be verified; run REFRESH MATERIALIZED VIEW first"
              )
            }
          // A consumed batch publishes its own end. Never overwrite it with an older repair.
          if (lagging.nonEmpty) quietCdfRepair = lagging -- pending.map(_.baseTable)
          pending
        case _ => propagation.collectChanges(spark, viewNameStr, changeFeedSources, collectWatermarks)
      }
      val collectedChangeBatches = profile.timeStep("metadata_pre_sql", "phase=collect_staging") {
        RefreshPerf.timePhase(refreshId, viewLabel, "collect_staging") {
          if (distinctPresence && !forcedFull && propagation.requiresDmlInterception) {
            require(changeFeedSources.size == 1, "DISTINCT presence state requires one source")
            // Capture the source snapshot and its staged changes under the same mutation lock.
            PolicyBaselineLocks.withLocks(changeFeedSources) {
              distinctPresenceStagedVersion =
                SourceChangeLedger.reconcileLocked(spark, changeFeedSources.head).map(_.version)
              propagation.collectChanges(spark, viewNameStr, changeFeedSources, collectWatermarks)
            }
          } else if (initializingPolicy && !propagation.requiresDmlInterception) Seq.empty[ChangeBatch]
          else
            preparedSourceAdvance match {
              case Some(advance) =>
                val pendingRegular = collectRegular()
                val pinnedSources  = advance.repin.currentVersions.keySet.map(_.toLowerCase)
                val unpinnedPending =
                  pendingRegular.filterNot(batch => pinnedSources.contains(batch.baseTable.toLowerCase))
                if (unpinnedPending.nonEmpty)
                  throw new IllegalStateException(
                    s"Cannot advance source versions for ${sqlIdent(name)} while unpinned sources have pending " +
                      s"changes (${unpinnedPending.map(_.baseTable).distinct.sorted.mkString(", ")}); " +
                      "run REFRESH MATERIALIZED VIEW first"
                  )
                advance.retainFrozenStaging(pendingRegular)
                advance.changeBatches
              case None => collectRegular()
            }
        }
      }

      // Projection and join reads bind their own inputs; a clocked refresh binds only its capture.
      val feedEnds     = inputSnapshots.result()
      val collectedCut = if (collectCut || exactText) feedEnds else Map.empty[String, Snapshot]
      val inputCut     = if (collectInputs || exactText) collectedCut else Map.empty[String, Snapshot]
      val clockedCut   = if (collectClocked) collectedCut else Map.empty[String, Snapshot]
      // Recompute the selected partitions at the same end version as their signed images.
      val bindCurrent = collectJoin || (exactText && meta.refreshType == RefreshTypeCode.WindowPartition)
      val joinedCut   = new JoinedCdfCut(spark, if (bindCurrent) inputCut else Map.empty)
      // Check the full cut: quiet aliases have no batch and locked inputs are filtered out before capture.
      if (clockedCut.size > 1) ClockedCdf.verifyCollectedAliases(clockedCut)
      val stateLag =
        if (restoreAfterCut) {
          witnessed match {
            case Some(state) =>
              val restored = recoverTarget(collectedChangeBatches, state)
              witnessRestored = restored ne state
              if (witnessRestored) meta = restored
            case None => meta = recoverTarget(collectedChangeBatches)
          }
          checkStateLag()
        } else lagBeforeCollection
      // A refresh that did not restore its view's commits after the recorded version recomputes or replays that interval,
      // so the stages their refreshes left for downstream views go first. STRICT refuses a state lag below, unchanged.
      if (
        propagation.requiresDmlInterception && (advanced eq loadedMeta) && sourceVersionAdvance.isEmpty &&
        (stateLag.isEmpty || meta.refreshPolicy != RefreshPolicy.IncrementalStrict || initializingPolicy)
      )
        profile.timeObservedStep("unrecovered_refresh_stages") {
          UnpublishedRefreshRecovery.withdrawUnrecoveredStages(spark, name, meta)
        }
      // The lag check classified the target up to this snapshot. Any later commit must be this refresh's.
      val publicationBase = initialTarget
      stateLag.foreach { lag =>
        logWarning(
          s"[openivm-mv] refresh view='${sqlIdent(name)}' outcome='${lag.reason}_full_refresh' " +
            s"recorded_version=${meta.lastVersion} live_version=${lag.liveVersion}"
        )
      }
      if (collectJoin) {
        require(joinedCut.snapshots.keySet == changeFeedSources.toSet, "Incomplete joined CDF input cut")
        require(
          meta.sourceTables.map(_.split("\\.").last.toLowerCase(java.util.Locale.ROOT)).distinct.size ==
            meta.sourceTables.distinct.size,
          "Ambiguous joined CDF input names"
        )
      }
      CommandConcurrencyInjection.maybePauseAfterRefreshCollect()
      if (collectedChangeBatches.nonEmpty) {
        CdfCreateSnapshots.verifyCollected(spark, inputCut)
        // The lag classifier alone cannot exclude a schema or feed change.
        if (stateLag.isEmpty && !forcedFull && !initializingPolicy)
          MvStateLag.verifyBeforeApply(spark, name, meta)
      }

      // A tracked source that is now a different physical Delta table (dropped and recreated) has no
      // change rows relative to the view's rows, and its restarted versions can sit at or below the
      // consumed version. Report its current snapshot as a batch without a baseline so the refresh
      // recomputes the view from captured snapshots instead of applying the new table's changes.
      val replacedSources: Map[String, Long] =
        if (
          propagation.mode == ChangeFeedMode.Cdf && !forcedFull && !initializingPolicy &&
          preparedSourceAdvance.isEmpty && meta.refreshType != RefreshTypeCode.FullRefresh &&
          meta.refreshType != RefreshTypeCode.Static
        )
          profile.timeObservedStep("source_identity_check") {
            CdfCreateSnapshots.replacedSources(spark, meta.properties, changeFeedSources, resolvedCdf, inputCut)
          }
        else Map.empty
      // Log cleanup can remove the commit of a source version this view consumed while every later commit
      // remains. Commits that change no rows, metadata or protocol then lead to a readable version with the same
      // rows, which the refresh reads instead (#315).
      def afterLogCleanup(batch: ChangeBatch): ChangeBatch = batch match {
        case cdf: CdfChangeBatch
            if ordinaryCdfCut && cdf.hasBaseline && cdf.startVersionExclusive < cdf.endVersionInclusive =>
          feedEnds
            .get(cdf.baseTable)
            .map(_.deltaLog)
            .orElse(resolvedCdf.get(cdf.baseTable).map(_.log))
            .filter(DeltaCommitClassifier.commitRemoved(_, cdf.startVersionExclusive))
            .flatMap(DeltaCommitClassifier.cleanedEquivalent(_, cdf.startVersionExclusive, cdf.endVersionInclusive))
            .fold(batch)(start => cdf.copy(startVersionExclusive = start))
        case other => other
      }
      val identityCheckedBatches =
        if (replacedSources.isEmpty) collectedChangeBatches.map(afterLogCleanup)
        else {
          val replaced = replacedSources.keySet.map(_.toLowerCase(java.util.Locale.ROOT))
          collectedChangeBatches
            .filterNot(b => replaced.contains(b.baseTable.toLowerCase(java.util.Locale.ROOT)))
            .map(afterLogCleanup) ++
            replacedSources.toSeq.sortBy(_._1).map { case (source, version) =>
              CdfChangeBatch(source, CdfChangeBatch.NoBaseline, version)
            }
        }

      // Deltas staged against a frozen (version-pinned) source are consumed
      // without being applied: applying them would move the view off the pinned
      // snapshot, and leaving them staged would grow staging without bound.
      val (frozenChangeBatches, changeBatches) =
        if (frozenSources.isEmpty) (Seq.empty[ChangeBatch], identityCheckedBatches)
        else
          identityCheckedBatches.partition {
            case _: SourceVersionChangeBatch => false
            case batch                       => frozenSources.contains(batch.baseTable.toLowerCase)
          }
      RefreshCommitEvidence.tag(
        spark,
        commitBinding,
        loadedMeta.sourceTables,
        Some(changeBatches),
        targetIdentity,
        refreshId,
        interceptCut,
        commitToken
      )
      // A pending record whose staged data is gone cannot be applied. The refresh recomputes the
      // view and consumes it instead; INCREMENTAL STRICT refuses that recompute.
      lazy val missingStages: Seq[StagingDelta] =
        if (!propagation.requiresDmlInterception) Seq.empty
        else
          StagingCatalog.missingStages(spark, changeBatches.collect { case b: StagingChangeBatch => b.deltas }.flatten)
      // Only discard intercepted staging for frozen sources, not numeric CDF
      // consumption cursors. Defer this until the pinned-identity gate passes.
      var frozenConsumed = false
      def consumeFrozenSourceDeltas(): Unit =
        if (!frozenConsumed && frozenChangeBatches.nonEmpty) {
          propagation.markConsumed(
            spark,
            viewNameStr,
            frozenChangeBatches.collect { case batch: StagingChangeBatch =>
              batch
            }
          )
          frozenConsumed = true
          logInfo(
            s"[openivm-mv] refresh view='${sqlIdent(name)}' outcome='frozen_source_deltas_skipped' " +
              s"sources='${frozenSources.toSeq.sorted.mkString(",")}' batches='${frozenChangeBatches.size}'"
          )
        }

      // The write-ahead operation guard (written BEFORE the mutation) is the
      // durable block. On any rollback-path failure below we leave the guard set
      // and throw a coherent, non-retryable exception; requirePinBinding then
      // refuses every later REFRESH/ADVANCE/idempotent CREATE until DROP+recreate.
      def markRepairRequiredAndCoherent(
          rebind: SourceIdentityRebindingException,
          failureDetail: String
      ): SourceIdentityRebindingException = {
        val coherent = new SourceIdentityRebindingException(
          s"${rebind.getMessage}; ROLLBACK FAILED ($failureDetail); the recovery guard is left set — the " +
            "materialized view is repair-required and must be dropped and recreated before any further REFRESH " +
            "or ADVANCE"
        )
        coherent.initCause(rebind)
        coherent
      }

      // The single authoritative post-apply pinned-source identity gate. Runs
      // immediately after the final source-consuming MV data mutation and BEFORE
      // every cascade write, MV_VIEW_DELTA/staging record, source markConsumed,
      // watermark/offset update, and metadata/catalog publication. On a rebind it
      // rolls the MV data back to its pre-refresh version (if the apply advanced
      // it), synchronizes the tracked version to the RESTORE commit while
      // preserving pre-refresh pins, and throws OUTSIDE every retry/demotion
      // handler. A failed rollback persists the repair-required journal and
      // surfaces both the identity mismatch and the rollback failure coherently.
      def enforcePinnedSourceIdentityGate(cleanupMeta: MvMetadata): Unit = {
        CommandConcurrencyInjection.maybePauseBeforeRefreshFinalize()
        if (refreshPinnedIdentities.isEmpty) return
        val mismatch: Option[SourceIdentityRebindingException] =
          try {
            MvCommandHelper.verifyPinnedSourceIdentitiesAtPath(spark, name, refreshPinnedIdentities)
            None
          } catch { case r: SourceIdentityRebindingException => Some(r) }
        mismatch.foreach { rebind =>
          if (preRefreshMvVersionForPinGuard >= 0L) {
            // Fail-closed: if we cannot read the current version we cannot prove
            // the MV is un-mutated, so treat it as a rollback failure.
            val currentVersion =
              try {
                val live = DeltaTableVersion.requireLatest(spark, cleanupMeta.location)
                if (CommandConcurrencyInjection.forceVersionBelowPre) preRefreshMvVersionForPinGuard - 1L else live
              } catch {
                case NonFatal(readFailure) =>
                  throw markRepairRequiredAndCoherent(
                    rebind,
                    s"pre-rollback version read failed: ${readFailure.getMessage}"
                  )
              }
            // Only RESTORE if the apply actually advanced the MV. A regression
            // below the pre-refresh version is an unrecoverable inconsistency:
            // leave the guard set and fail. Equality means no mutation to roll back.
            if (currentVersion < preRefreshMvVersionForPinGuard)
              throw markRepairRequiredAndCoherent(
                rebind,
                s"the backing MV version regressed below its pre-refresh version " +
                  s"(pre=$preRefreshMvVersionForPinGuard, current=$currentVersion): unrecoverable inconsistency"
              )
            else if (currentVersion > preRefreshMvVersionForPinGuard) {
              try {
                CommandConcurrencyInjection.maybeFailPinRollbackRestore()
                MvCommandHelper.restoreMvToVersion(spark, cleanupMeta.location, preRefreshMvVersionForPinGuard)
              } catch {
                case NonFatal(restoreFailure) =>
                  throw markRepairRequiredAndCoherent(rebind, s"rollback RESTORE failed: ${restoreFailure.getMessage}")
              }
              // RESTORE created a new Delta commit; require the EXACT new latest
              // version and sync the tracked version to it (preserving pre-refresh
              // pins). NEVER substitute the old pre-refresh version — that would
              // recreate the lastVersion divergence.
              val restoredVersion =
                try {
                  CommandConcurrencyInjection.maybeFailPostRestoreVersionRead()
                  DeltaTableVersion.requireLatest(spark, cleanupMeta.location)
                } catch {
                  case NonFatal(readFailure) =>
                    throw markRepairRequiredAndCoherent(
                      rebind,
                      s"post-restore version read failed: ${readFailure.getMessage}"
                    )
                }
              try {
                CommandConcurrencyInjection.maybeFailCatalogRepairMarkerUpsert()
                MvCatalog.upsert(spark, previous.copy(lastVersion = restoredVersion))
              } catch {
                case NonFatal(syncFailure) =>
                  throw markRepairRequiredAndCoherent(rebind, s"version sync failed: ${syncFailure.getMessage}")
              }
            }
          }
          throw rebind
        }
      }

      pendingDeltasForFailure = changeBatches.size
      val observedSourceVersions =
        if (OpenIvmExecutionSpan.hasActiveExport || OpenIvmInsightsBroker.hasActiveCapture(spark)) {
          val versionBatchesBySource =
            changeBatches.groupBy(_.baseTable.toLowerCase(java.util.Locale.ROOT))
          meta.sourceTables.flatMap { source =>
            val versionBatches =
              versionBatchesBySource.getOrElse(source.toLowerCase(java.util.Locale.ROOT), Seq.empty)
            val starts = versionBatches.flatMap {
              case batch: CdfChangeBatch if batch.hasBaseline => Some(batch.startVersionExclusive)
              case batch: CdfChangeBatch                      => Some(batch.endVersionInclusive)
              case batch: SourceVersionChangeBatch            => Some(batch.startVersionInclusive)
              case _                                          => None
            }
            val ends = versionBatches.flatMap {
              case batch: CdfChangeBatch           => Some(batch.endVersionInclusive)
              case batch: SourceVersionChangeBatch => Some(batch.endVersionInclusive)
              case _                               => None
            }
            if (starts.nonEmpty && ends.nonEmpty)
              Some(OpenIvmTelemetryContract.SourceVersion(source, starts.min, ends.max))
            else
              sourceWatermarks.get(source).collect { case ChangeWatermark.DeltaVersion(version) =>
                OpenIvmTelemetryContract.SourceVersion(source, version, version)
              }
          }
        } else Seq.empty
      OpenIvmExecutionSpan.recordActiveSourceVersions(observedSourceVersions)
      if (observedSourceVersions.nonEmpty)
        OpenIvmInsightEvents.sourceVersions(
          spark,
          refreshId,
          viewMeta,
          org.openivm.spark.insights.OpenIvmInsightsContract.Operation.Refresh,
          "pending_source_versions",
          observedSourceVersions
        )
      OpenIvmInsightEvents.pendingDeltas(
        spark,
        refreshId,
        viewMeta,
        org.openivm.spark.insights.OpenIvmInsightsContract.Operation.Refresh,
        changeBatches.size,
        changeBatches.groupBy(_.baseTable).map { case (source, batches) => source -> batches.size }
      )

      val staticSettings =
        if (meta.refreshType == RefreshTypeCode.Static)
          Some(
            FullSourceSnapshot.settingsCandidates(
              spark,
              ignoreBinaryOutputStyle =
                meta.properties.get(FullSourceSnapshot.StaticIgnoresBinaryStyleKey).contains("true")
            )
          )
        else None
      val staticSettingsChanged = staticSettings.exists { settings =>
        !meta.properties.get(FullSourceSnapshot.StaticSettingsKey).exists(settings.contains)
      }

      val cdfChangeBatches   = changeBatches.collect { case b: CdfChangeBatch => b }
      lazy val layoutBatches = RefreshPolicyTransition.layoutBoundaries(spark, cdfChangeBatches, allMvsCached)
      lazy val wrapperResets = RefreshPolicyTransition.wrapperResets(spark, cdfChangeBatches, allMvsCached)
      def unboundSource(source: String, cause: AnalysisException): IllegalArgumentException =
        new IllegalArgumentException(
          s"CDF source '$source' must be a whole Delta relation or a verified public MV projection",
          cause
        )
      // Matching a legacy registration analyzes the source, so a substitute that no longer analyzes is unbound.
      // Source fingerprints keep this binding by stored name, the one CREATE recorded them with.
      lazy val namedUpstreamBySource = meta.sourceTables.iterator.flatMap { source =>
        try upstreamMvsByQualifiedSource(spark, Seq(source), allMvsCached)
        catch { case e: AnalysisException => throw unboundSource(source, e) }
      }.toMap
      // A managed lakehouse records a peer under the internal database it reports, which the peer's row does not
      // spell; the catalog entry both names resolve to binds it.
      lazy val upstreamBySource =
        namedUpstreamBySource ++ entryBoundUpstreams(spark, meta.sourceTables, allMvsCached, namedUpstreamBySource)
      // A quiet registered HAVING/Top-K view has no change rows to read, only a definition to verify.
      lazy val quietWrappers =
        if (collectInputs && meta.refreshType == RefreshTypeCode.SimpleProjection) {
          val changed = cdfChangeBatches.map(_.baseTable).toSet
          inputCut.collect {
            case (source, end)
                if !changed
                  .contains(source) && upstreamBySource.get(source).exists(RefreshPolicyTransition.isWrapped) =>
              source -> end
          }
        } else Map.empty[String, Snapshot]
      lazy val projectionFeeds =
        if (collectInputs && meta.refreshType == RefreshTypeCode.SimpleProjection) {
          require(inputCut.keySet == changeFeedSources.toSet, "Incomplete projection CDF input cut")
          // A known HAVING/Top-K wrapper uses a signed snapshot diff or a reset, not the raw log feed.
          inputCut.filterNot { case (source, _) =>
            layoutBatches.get(source).exists(_.wrapped.nonEmpty) || wrapperResets.contains(source) ||
            quietWrappers.contains(source)
          }
        } else Map.empty[String, Snapshot]
      // A substitute whose inputs changed under it can fail analysis in any way, none of which proves it.
      def boundRows(source: String): DataFrame =
        try {
          val rows = spark.table(source)
          rows.queryExecution.analyzed
          rows
        } catch { case e: AnalysisException => throw unboundSource(source, e) }
      def projectionSource(source: String, end: Snapshot, rows: DataFrame): DataFrame = {
        CdfCreateSnapshots.verifyProjectionFeed(source, rows, end, upstreamBySource.get(source))
        rows
      }
      def verifyQuietWrappers(): Unit =
        quietWrappers.foreach { case (source, end) =>
          val upstream = upstreamBySource(source)
          val stored = MvCatalog.lookupStored(spark, upstream.name).getOrElse {
            throw new IllegalArgumentException(s"CDF source '$source' is no longer a registered materialized view")
          }
          RefreshPolicyTransition.verifyQuietWrapper(spark, source, boundRows(source), end, stored)
        }
      def verifyProjectionBinding(): Unit = {
        if (!collectJoin && inputCut.nonEmpty) CdfCreateSnapshots.verifyCollected(spark, inputCut)
        projectionFeeds.foreach { case (source, end) => projectionSource(source, end, boundRows(source)) }
        verifyQuietWrappers()
      }

      lazy val directTextCut = {
        // A query that now reads a column its prior snapshot lacks cannot bind to it: refuse that as a schema change.
        SourceFingerprint.widened(meta, scopeQuery).foreach(widened => throw widenedSchema(widened))
        val schemas = collectSourceSchemas(scopeQuery)._2
        // Even a locked lookup may have a newer physical head after collection.
        val held =
          if (meta.sourceTables.size == 1) resolvedCdf
          else {
            require(inputCut.keySet == meta.sourceTables.toSet, "Incomplete CDF text input snapshots")
            ClockedCdf.verifyCollectedAliases(inputCut)
            Map.empty[String, CdfChangePropagation.ResolvedSource]
          }
        val captured = CdfCreateSnapshots.capture(
          spark,
          meta.sourceTables,
          schemas,
          Nil,
          scopeQuery,
          held,
          inputCut -- held.keySet
        )
        new ExactTextCdf.Cut(meta, captured)
      }
      // The stored rows of the recorded version, read where proven maintenance kept them after log cleanup (#315).
      lazy val textTargetVersion = MvStateLag.readVersion(meta, refreshStartHeads.head(meta.location))

      // A quiet exit can record target maintenance before it repairs a cursor. Guard both writes up front.
      if (quietCdfRepair.nonEmpty) {
        requireStrictFileReads()
        if (exactText && cdfChangeBatches.isEmpty)
          directTextCut.verifyBatches(spark, scopeQuery, viewNameStr, Nil, textTargetVersion)
      }

      // The receipt uses max(saved, secondary). A higher offset alone isn't proof
      // that this MV consumed the missing interval, even on an otherwise quiet input.
      // None: a peer this proof cannot cover, so nothing may be advanced.
      def checkedQuietRepairs(publishing: Boolean): Option[Map[String, Long]] = {
        val active  = changeBatches.iterator.map(_.baseTable).toSet
        val peers   = meta.sourceTables.distinct.filterNot(active)
        val offsets = CdfWatermarkCatalog.getAll(spark, viewNameStr, peers)
        // Peers whose generated layout the stored row could not be bound to prove.
        val unproved = scala.collection.mutable.Set.empty[String]
        // The backing log a peer's name resolves to now, whatever object carries it. A bare stored key says
        // nothing about the database of its view, so the recorded identity places the peer, not its name.
        val identities = scala.collection.mutable.Map.empty[String, Option[(String, String)]]
        def currentIdentity(source: String): Option[(String, String)] =
          identities.getOrElseUpdate(
            source,
            try {
              val plan    = spark.table(source).queryExecution.analyzed
              val backing = MvProjectionSource.projection(plan).fold(plan)(_.child)
              DeltaTableVersion
                .registeredDeltaLogOption(backing)
                .map(log => (normalizeDeltaPath(log.dataPath), log.update().metadata.id))
            } catch { case NonFatal(_) => None }
          )
        def boundUpstreams(source: String): Seq[DirectMvDependency] =
          currentIdentity(source).fold(Seq.empty[DirectMvDependency]) { identity =>
            lockedUpstreams.filter(dep => (dep.deltaLogDataPath, dep.deltaTableMetadataId) == identity)
          }
        // Two locked upstreams on one backing log leave the peer without a proven owner.
        def ambiguous(source: String): Boolean = boundUpstreams(source).size > 1
        // A peer whose backing log changed, such as after a refresh policy switch, still matches by name; its
        // layout and identity are checked against the recorded row before anything is credited.
        def lockedUpstream(source: String): Option[DirectMvDependency] =
          boundUpstreams(source) match {
            case Seq(bound) => Some(bound)
            case Seq() =>
              val key = qualifiedSourceKey(spark, source)
              lockedUpstreams.find(dep => qualifiedSourceKey(spark, dep.key) == key)
            case _ => None
          }
        // The row is read under the key it was stored with. A name lookup may expand the peer's view, which
        // has not been checked and can fail after the refresh already committed.
        def upstreamRow(dep: DirectMvDependency): Option[MvMetadata] =
          MvCatalog.lookupStored(spark, spark.sessionState.sqlParser.parseTableIdentifier(dep.key))
        // A HAVING or Top-K view applies its filter or limit when read, which the generated-layout proof omits.
        def filteredPublicView(source: String): Boolean =
          lockedUpstream(source).flatMap(upstreamRow).exists { upstream =>
            upstream.usesBackingDataTable && RefreshPolicyTransition.wrapper(upstream) != ((None, None))
          }
        // A pinned body binds no input before collection, so a public projection has no earlier lookup to
        // compare with. The stored catalog row of the locked upstream proves its layout instead.
        // Why the peer's backing and public view do not prove its layout, or None when they do.
        def peerLayoutGap(source: String, view: Option[View], head: Snapshot): Option[String] =
          lockedUpstream(source) match {
            case None => view.map(projection => s"view ${projection.desc.identifier} has no locked upstream")
            case Some(dep) =>
              val live = (normalizeDeltaPath(head.deltaLog.dataPath), head.metadata.id)
              if (live != ((dep.deltaLogDataPath, dep.deltaTableMetadataId)))
                Some(s"its backing $live is not locked upstream ${dep.key}")
              else
                upstreamRow(dep) match {
                  case None => Some(s"locked upstream ${dep.key} has no catalog row")
                  case Some(upstream) =>
                    val stored = mvBackingIdentity(spark, upstream)
                    if (!stored.contains(live)) Some(s"the catalog row of ${dep.key} stores backing $stored")
                    else
                      view match {
                        case None =>
                          if (upstream.usesBackingDataTable) Some(s"${dep.key} reads through a view, not its table")
                          else None
                        case Some(projection) =>
                          PublicProjectionLayout.verdict(spark, projection, upstream) match {
                            case PublicProjectionLayout.Generated => None
                            case PublicProjectionLayout.Unproved  => unproved += source; None
                            case PublicProjectionLayout.Substituted(reason) =>
                              Some(s"view ${projection.desc.identifier} is not the generated projection: $reason")
                          }
                      }
                }
          }
        def resolvePeer(source: String): Either[IllegalStateException, (DataFrame, Snapshot)] = {
          def gap(reason: String, cause: Throwable = null) = Left(new IllegalStateException(reason, cause))
          // The locked upstream's catalog row, not the object found now, says whether the peer is a view,
          // so a substitute is rejected before Spark expands its SQL.
          val expectsView =
            lockedUpstream(source).fold(Option(false))(dep => upstreamRow(dep).map(_.usesBackingDataTable))
          val started = resolvedCdf.get(source)
          val previous =
            started.flatMap(s => MvProjectionSource.projection(s.rows.queryExecution.analyzed))
          var expanded = false
          val (rows, plan) =
            try {
              val state = spark.sessionState
              val parts = state.sqlParser.parseMultipartIdentifier(source)
              state.executePlan(UnresolvedTableOrView(parts, "REFRESH MATERIALIZED VIEW", true)).analyzed match {
                case _: ResolvedTable if expectsView.contains(false) && previous.isEmpty => ()
                case _: ResolvedPersistentView
                    if expectsView.contains(true) && (previous.nonEmpty || started.isEmpty) =>
                  expanded = true
                case other =>
                  val expected = expectsView.fold("no catalog row")(isView => if (isView) "a view" else "a table")
                  return gap(s"it resolves to ${other.nodeName} where its catalog row expects $expected")
              }
              val current = spark.table(source)
              current -> current.queryExecution.analyzed
            } catch {
              // A view whose inputs changed under it can fail analysis in any way, none of which proves it.
              case e: AnalysisException if expanded || peerBindingFailure(e) => return gap("it no longer analyzes", e)
            }
          val view = MvProjectionSource.projection(plan)
          val backing = view match {
            case Some(projection) if previous.forall(_.desc == projection.desc) => projection.child
            case None if previous.isEmpty && !plan.exists(_.isInstanceOf[View]) => plan
            case _ => return gap("its view is not the one the input cut read")
          }
          DeltaTableVersion.registeredDeltaLogOption(backing) match {
            case None => gap("it has no registered Delta backing")
            case Some(log) =>
              val head = log.update()
              peerLayoutGap(source, view, head)
                .fold[Either[IllegalStateException, (DataFrame, Snapshot)]](Right(rows -> head))(gap(_))
          }
        }
        def preservesCut(rows: DataFrame, head: Snapshot, batch: CdfChangeBatch): Boolean =
          try unchangedCdfInterval(spark, rows, head, batch)
          catch {
            case _: CdfCreateSnapshots.UnverifiedHistory if !publishing => false
            case error: org.apache.spark.SparkThrowable
                if !publishing && SparkCommandCompat
                  .errorCondition(error)
                  .exists(CdfChangeAvailability.isMissingDeltaHistory) =>
              false
          }
        // Why a peer is not proven quiet since its saved cut, or None when it is.
        def unverified(source: String): Option[IllegalStateException] = {
          def gap(reason: String) = Some(new IllegalStateException(reason))
          watermarksBySource.get(source) match {
            case None => gap("it has no recorded change watermark")
            case Some(saved) =>
              val offset  = offsets.getOrElse(source, saved)
              val through = math.max(saved, offset)
              if (offset < 0L || saved < 0L) gap(s"its watermark $saved or cursor $offset is negative")
              else if (wrapperProven(source)) None
              else if (frozenSources.contains(source.toLowerCase)) {
                if (through == saved) None else gap(s"it is pinned at $saved with a cursor at $offset")
              } else if (ambiguous(source)) { unproved += source; None }
              else
                resolvePeer(source) match {
                  case Left(missing) => Some(missing)
                  case Right((rows, head)) =>
                    if (head.version < through) gap(s"its backing version ${head.version} is behind cursor $through")
                    else if (
                      !CdfCreateSnapshots
                        .trackedAtCreate(
                          meta.properties,
                          source,
                          head.deltaLog.dataPath.toString,
                          head.metadata.id,
                          saved
                        )
                    ) gap(s"its backing ${head.deltaLog.dataPath} (${head.metadata.id}) is not tracked at CREATE")
                    else if (through != saved && !preservesCut(rows, head, CdfChangeBatch(source, saved, through)))
                      gap(s"versions $saved to $through are not proven unchanged")
                    else None
                }
          }
        }
        // On publication verifyProjectionBinding already proved a quiet wrapper's registered definition and
        // backing at its cut. A cursor already at that cut leaves no interval this proof must cover.
        def wrapperProven(source: String): Boolean =
          publishing && quietWrappers.get(source).exists { end =>
            watermarksBySource.get(source).exists { saved =>
              saved >= end.version && offsets.getOrElse(source, saved) == saved
            }
          }
        def covered(source: String): Boolean =
          frozenSources.contains(source.toLowerCase) || !filteredPublicView(source) || wrapperProven(source)
        peers.iterator
          .filter(covered)
          .map(source => source -> unverified(source))
          .collectFirst { case (source, Some(gap)) => source -> gap } match {
          case Some((source, gap)) if publishing =>
            throw new IllegalArgumentException(
              s"Cannot verify the committed CDF source $source for $viewLabel: ${gap.getMessage}",
              gap
            )
          case Some(_) => None
          case None if peers.exists(source => !covered(source) || unproved(source)) =>
            logInfo(s"[openivm-mv] refresh view='${sqlIdent(name)}' quiet_peer='uncovered' state='unchanged'")
            None
          case None => Some(quietCdfRepair.filter { case (source, version) => offsets.get(source).exists(_ < version) })
        }
      }

      // On a non-empty refresh a peer repair is optional. Its identity may have
      // changed at the finalization gate, even when its version number did not.
      def repairQuietCursors(): Unit =
        if (quietCdfRepair.nonEmpty)
          checkedQuietRepairs(publishing = false).filter(_.nonEmpty).foreach { repairs =>
            CdfWatermarkCatalog.putAll(spark, viewNameStr, repairs)
          }

      def finalizeNoPending(): Unit = {
        enforcePinnedSourceIdentityGate(meta)
        val cdf      = propagation.mode == ChangeFeedMode.Cdf
        val targetId = meta.properties.get(MvMetadata.TargetDeltaTableIdKey)
        val legacy   = targetId.isEmpty || (cdf && !meta.properties.contains(CdfCreateSnapshots.Property))
        // A clocked Unchanged result already proved row equivalence, including ordinary
        // property updates. Those can retain the old pin, but cannot promote it.
        def keepClockPin: Boolean = clocked && initialTarget.version > meta.lastVersion &&
          !DeltaInputRefresh.provesTargetInterval(initialTarget.deltaLog, meta.lastVersion, initialTarget.version, None)
        if (expectedQueryHash.isEmpty && (legacy || keepClockPin)) {
          val head = DeltaTableVersion.requireSnapshot(spark, meta.location)
          require(
            head.version == initialTarget.version && head.metadata.id == initialTarget.metadata.id &&
              targetId.forall(_ == head.metadata.id),
            s"Target changed for $viewLabel"
          )
          consumeFrozenSourceDeltas()
          return
        }
        val maintenance = MvStateLag.maintenanceVersion(spark, name, meta)
        if (maintenance.nonEmpty || quietCdfRepair.nonEmpty) verifyProjectionBinding()
        // A peer the proof cannot cover leaves the ordinary no-op: no promotion and no repair.
        val repairs =
          if (cdf && (maintenance.nonEmpty || quietCdfRepair.nonEmpty)) checkedQuietRepairs(publishing = true)
          else Some(Map.empty[String, Long])
        consumeFrozenSourceDeltas()
        repairs.foreach { cursors =>
          maintenance.foreach { version =>
            postRefreshCleanup(
              spark,
              name,
              meta,
              Nil,
              viewNameStr,
              profile,
              committedDataVersion = Some(version),
              suppressNonCascadeTrigger = true
            )
            require(
              MvCatalog.lookupStored(spark, meta.name).exists(_.lastVersion == version),
              s"Catalog did not commit target maintenance for $viewLabel"
            )
          }
          if (cursors.nonEmpty) CdfWatermarkCatalog.putAll(spark, viewNameStr, cursors)
        }
      }

      // Defensive backstop: the cheap existence probe above and the full collect
      // can diverge if another refresh consumes the same rows before we collect.
      if (
        !initializingPolicy && !forcedFull && meta.refreshType != RefreshTypeCode.FullRefresh && changeBatches.isEmpty &&
        stateLag.isEmpty && !staticSettingsChanged && !clocked
      ) {
        // No source-consuming mutation, but the frozen deltas are still consumed
        // here: gate on pinned identity first so a rebound pinned MV never reports
        // a clean no-op or consumes frozen state.
        finalizeNoPending()
        logInfo(
          s"[openivm-mv] refresh view='${sqlIdent(name)}' refresh_type='${meta.refreshTypeName}' " +
            "outcome='no_pending_deltas'"
        )
        profile.appendObservedSkip(
          "execute_refresh_sql_attempt",
          "work_class=refresh_sql_skipped;reason=no_pending_deltas;origin_class=unknown;credit_ns=0"
        )
        emitEnd("no_pending_deltas", meta.refreshTypeName, 0)
        return Seq.empty
      }

      // A FULL recompute of unchanged Delta sources would reproduce the view's rows exactly.
      if (
        forcedFull && policyChange.isEmpty && sourceVersionAdvance.isEmpty && preparedSourceAdvance.isEmpty &&
        staleWitness.isEmpty && changeBatches.isEmpty && stateLag.isEmpty &&
        FullSourceSnapshot.unchanged(
          spark,
          meta,
          MvCommandHelper
            .pathBindUserFullQuery(name, meta.querySql, refreshBinding, meta.sourceTables, refreshResolvedPins)
        )
      ) {
        enforcePinnedSourceIdentityGate(meta)
        consumeFrozenSourceDeltas()
        repairQuietCursors()
        decisionReason = Some("policy_full")
        logInfo(
          s"[openivm-mv] refresh view='${sqlIdent(name)}' refresh_type='${meta.refreshTypeName}' " +
            "outcome='no_pending_deltas' reason='policy_full'"
        )
        profile.appendObservedSkip(
          "execute_refresh_sql_attempt",
          "work_class=refresh_sql_skipped;reason=no_pending_deltas;origin_class=unknown;credit_ns=0"
        )
        emitEnd("no_pending_deltas", meta.refreshTypeName, 0)
        return Seq.empty
      }

      // A keyed plan also stores a clock. Allow only an empty cut to reach its validated Unchanged exit.
      val lenientCdf = lenientFileReads && propagation.mode == ChangeFeedMode.Cdf
      if (lenientCdf && (!clocked || initializingPolicy || forcedFull || stateLag.nonEmpty || changeBatches.nonEmpty))
        refuseLenientFileReads()

      // Validate before even a memoized net-zero decision, then reuse the checked relation for feed reads.
      val projectionRows = projectionFeeds.map { case (source, end) =>
        source -> projectionSource(source, end, resolvedCdf.get(source).map(_.rows).getOrElse(spark.table(source)))
      }
      verifyQuietWrappers()
      lazy val ordinaryCdf = cdfChangeBatches.filterNot(b => layoutBatches.contains(b.baseTable))

      // A CDF source whose change rows cannot be applied on top of the view's rows -- no consumed
      // version is known, Delta no longer holds the range (VACUUM, log cleanup), or a column the view
      // reads changed physical identity (dropped and added again, swapped or renamed away and back) --
      // routes this refresh to the full recompute below, which re-baselines the source at the snapshot
      // it reads.
      // Checked before anything is applied, so an unreadable change feed is never partially applied.
      // A refresh that already recomputes reads no change rows and needs no check.
      val tryCheckedUnionAppend =
        cdfChangeBatches.size > 1 &&
          cdfChangeBatches.size == changeBatches.size && !initializingPolicy && !forcedFull &&
          policyChange.isEmpty && preparedSourceAdvance.isEmpty && executionSnapshotPinsByQualified.isEmpty &&
          propagation.requiresMvCdf && !propagation.requiresDmlInterception && !staticSettingsChanged &&
          appendUnion
      val appendLogs = if (tryCheckedUnionAppend) unionLogs.result() else Map.empty[String, DeltaLog]
      val readsCdf = meta.refreshType != RefreshTypeCode.FullRefresh ||
        (!forcedFull && !initializingPolicy && (meta.properties.contains(RollingSetAppend.Property) ||
          meta.properties.contains(RangeAggregateState.Property) ||
          (meta.sourceTables.size == 1 && spark.sparkContext.getConf
            .getBoolean(AppendOnlyProjection.EnabledKey, false))))
      // Even a single-source child binds its parent's public projection at the consumed
      // watermark during SQL rewriting. That version can be old while the first change is fresh.
      def readsPrior(source: String): Boolean =
        clocked || meta.queryHasJoin || meta.refreshType == RefreshTypeCode.WindowPartition ||
          meta.refreshType == RefreshTypeCode.GroupRecompute || upstreamBySource
            .get(source)
            .exists(_.usesBackingDataTable)
      val checkedCdf =
        if (cdfChangeBatches.isEmpty || !readsCdf || stateLag.nonEmpty)
          CdfChangeAvailability.Checked(Map.empty, Map.empty)
        else
          profile.timeStep(
            "metadata_pre_sql",
            s"phase=cdf_change_availability;source_count=${cdfChangeBatches.map(_.baseTable).distinct.size}"
          ) {
            RefreshPerf.timePhase(refreshId, viewLabel, "cdf_change_availability") {
              CdfChangeAvailability.check(
                spark,
                ordinaryCdf,
                proveAppend = tryCheckedUnionAppend,
                resolved = if (collectInputs) inputCut.map { case (s, end) => s -> end.deltaLog }
                else resolvedCdf.map { case (s, r) => s -> r.log } ++ appendLogs,
                columns = readColumns,
                prior = readsPrior
              )
            }
          }
      val cdfRebaselineReasons: Map[String, String] =
        checkedCdf.reasons ++ replacedSources.map { case (source, _) => source -> "source_identity_changed" }
      def refuseLostHistory(input: String, error: Throwable): Nothing = {
        decisionReason = Some("cdf_rebaseline")
        if (meta.refreshPolicy == RefreshPolicy.IncrementalStrict)
          emitEnd("incremental_strict_rejected", meta.refreshTypeName, changeBatches.size)
        throw new IllegalStateException(
          s"cdf_rebaseline: $input disappeared during refresh of ${sqlIdent(name)}. No rows or cursors advanced; " +
            "retry under AUTO to recover from current snapshots.",
          error
        )
      }
      // A file that disappears after admission must fail this attempt, not turn
      // the same stale cut into a recompute or a partially applied refresh.
      val agedFeeds: AgedCdf.Feeds =
        if (
          !readsCdf || forcedFull || initializingPolicy || stateLag.nonEmpty ||
          cdfRebaselineReasons.nonEmpty || wrapperResets.nonEmpty
        ) Map.empty
        else
          ordinaryCdf.flatMap { batch =>
            val source = batch.baseTable
            val end    = feedEnds(source)
            try {
              staging
                .collect(
                  spark,
                  batch,
                  end,
                  projectionRows.getOrElse(source, boundRows(source)),
                  readColumns,
                  readsPrior = readsPrior(source)
                )
                .map(batch -> _)
            } catch {
              case NonFatal(error) if CdfChangeAvailability.isChangeDataUnavailable(error) =>
                refuseLostHistory(
                  s"change history for '$source' in (${batch.startVersionExclusive},${end.version}]",
                  error
                )
            }
          }.toMap
      val checkedUnionAppends =
        if (
          checkedCdf.appends.size == cdfChangeBatches.size && checkedCdf.appends.nonEmpty && wrapperResets.isEmpty &&
          cdfRebaselineReasons.isEmpty
        ) checkedCdf.appends
        else Map.empty[String, CdfChangeAvailability.ProvenAppend]
      if (cdfRebaselineReasons.nonEmpty) {
        val rebaselined = cdfRebaselineReasons.toSeq.sortBy(_._1)
        rebaselined.foreach { case (source, reason) =>
          logWarning(
            s"[openivm-mv] refresh view='${sqlIdent(name)}' outcome='cdf_rebaseline_full_refresh' " +
              s"source='$source' reason='$reason'"
          )
        }
        profile.appendStep(
          "cdf_rebaseline",
          rebaselined.map { case (source, reason) => s"$source=$reason" }.mkString(";"),
          0L
        )
        RefreshPerf.emit(
          refreshId,
          viewLabel,
          "cdf_rebaseline",
          s"outcome='cdf_rebaseline_full_refresh' sources='${rebaselined.map(_._1).mkString(",")}'"
        )
      }

      // An unchanged join input has the same before and after image at collection,
      // not at the later instant when the native SQL is assembled.
      lazy val sourceSnapshotWatermarks: Map[String, ChangeWatermark] =
        if (cdfChangeBatches.nonEmpty || joinedCut.snapshots.nonEmpty) {
          val changed = cdfChangeBatches
            .groupBy(_.baseTable)
            .map { case (source, batches) =>
              source -> ChangeWatermark.DeltaVersion(batches.map(_.startVersionExclusive).min)
            }
          val current =
            if (collectJoin) joinedCut.snapshots.map { case (s, end) => s -> ChangeWatermark.DeltaVersion(end.version) }
            else propagation.currentWatermarks(spark, changeFeedSources.filterNot(changed.contains))
          current ++ sourceWatermarks.filter { case (source, _) =>
            frozenSources.contains(source.toLowerCase)
          } ++ changed
        } else sourceWatermarks

      val classifierFailedSources = scala.collection.mutable.Set.empty[String]
      def classifyCommits(source: String, startVersion: Long): BatchVerdict =
        collectedCut.get(source).orElse(resolvedCdf.get(source).map(_.log.update())) match {
          case Some(end) => DeltaCommitClassifier.classify(end, startVersion)
          case None      => DeltaCommitClassifier.classify(spark, source, startVersion)
        }
      lazy val cdfBatchVerdicts: Map[String, BatchVerdict] =
        cdfChangeBatches
          .groupBy(_.baseTable)
          .map { case (source, batches) =>
            val startVersion = batches.map(_.startVersionExclusive).min
            val verdict =
              if (replacedSources.contains(source)) BatchVerdict.Replace
              else if (layoutBatches.contains(source)) BatchVerdict.Mutating
              else if (cdfRebaselineReasons.contains(source) || wrapperResets.contains(source)) BatchVerdict.Replace
              else
                try
                  profile.timeObservedStep("cdf_commit_classify", s"source=$source") {
                    classifyCommits(source, startVersion)
                  }
                catch {
                  case _: Throwable =>
                    classifierFailedSources += source
                    BatchVerdict.Replace
                }
            source -> verdict
          }

      lazy val groupRepairEnabled = CalendarKeyed.groupProjectionEnabled(spark)
      lazy val bindSnapshotFiles =
        (meta.refreshType == RefreshTypeCode.WindowPartition && FeatureGate.windowSnapshotCacheEnabled(spark)) ||
          (groupRepairEnabled && (meta.refreshType == RefreshTypeCode.GroupRecompute ||
            meta.refreshType == RefreshTypeCode.AggregateGroup)) ||
          (meta.refreshType == RefreshTypeCode.SimpleProjection && meta.queryHasJoin)
      lazy val lockedInputs =
        if (layoutBatches.isEmpty && cdfRebaselineReasons.isEmpty && wrapperResets.isEmpty && !forcedFull)
          resolvedCdf.iterator.map { case (source, input) =>
            val rows = if (bindSnapshotFiles) LockedDeltaScan.bind(input) else input.rows
            if (rows ne input.rows) profile.appendStep("locked_snapshot_files", "", 0L)
            source -> (if (rows eq input.rows) joinedCut.rows(source, rows) else rows)
          }.toMap
        else Map.empty[String, DataFrame]
      lazy val originalAnalyzed = joinedCut.bind(
        if (lockedInputs.isEmpty || pinnedQuery)
          spark.sql(meta.querySql).queryExecution.analyzed
        else
          (if (bindSnapshotFiles) None else lockedDefinition)
            .orElse(AppendOnlyProjection.analyzeWithResolvedSources(spark, meta.querySql, lockedInputs))
            .getOrElse(spark.sql(meta.querySql).queryExecution.analyzed)
      )
      val textCut =
        if (
          exactText && cdfChangeBatches.nonEmpty && cdfChangeBatches.forall(_.hasBaseline) &&
          layoutBatches.isEmpty && wrapperResets.isEmpty
        ) {
          directTextCut.verifyBatches(spark, scopeQuery, viewNameStr, cdfChangeBatches, textTargetVersion)
          if (cdfRebaselineReasons.isEmpty) Some(directTextCut) else None
        } else None
      lazy val textSchemas = ClockedCdf.projectedSchemas(spark, scopeQuery, meta.sourceTables)
      def preparedChanges(batch: CdfChangeBatch): Option[DataFrame] = textCut
        .map { cut =>
          val source = cut.source(batch)
          ClockedCdf.readChanges(
            spark,
            source,
            textSchemas(source),
            batch,
            resolvedCdf,
            byteExact = true,
            includeTimestamp = true,
            staged = agedFeeds.get(batch)
          )
        }
        .orElse(agedFeeds.get(batch).map(_.rows(byteExact = false)))
      def rememberText(version: Long): Unit =
        textCut.foreach(_.remember(version))
      val sourcesOnlyConsume =
        !initializingPolicy && !forcedFull && stateLag.isEmpty && layoutBatches.isEmpty && wrapperResets.isEmpty &&
          meta.refreshType != RefreshTypeCode.FullRefresh &&
          cdfChangeBatches.size == changeBatches.size &&
          cdfChangeBatches.nonEmpty
      val canConsumeCdfWithoutWrite = sourcesOnlyConsume && !clocked
      // A clocked program without a clock in its query changes only through its sources.
      lazy val canConsumeNetZeroCdf =
        sourcesOnlyConsume && (!clocked || !ClockedCdf.timed(spark.sql(meta.querySql).queryExecution.analyzed))
      val noWriteOutcome =
        if (checkedUnionAppends.nonEmpty) None // These bounded CDF ranges contain inserts.
        else if (
          canConsumeCdfWithoutWrite && FeatureGate.noopFastExitEnabled(spark) &&
          cdfBatchVerdicts.values.forall(_ == BatchVerdict.Noop)
        ) Some("noop_fast_exit")
        // An upstream MV that rewrites whole partitions (REPLACE WHERE, delete +
        // reinsert) publishes every rewritten row through CDF even when its content
        // is unchanged. When the signed CDF rows of every source cancel exactly, all
        // sources are identical to the snapshot this MV last consumed, so the MV is
        // unchanged and the refresh only has to consume the batches.
        else if (
          FeatureGate.runtimeEmptyDeltaSkipEnabled(spark) && canConsumeNetZeroCdf &&
          !propagation.requiresDmlInterception && cdfRebaselineReasons.isEmpty &&
          preparedSourceAdvance.isEmpty &&
          !cdfBatchVerdicts.values.exists(_ == BatchVerdict.InsertOnly) && {
            val hasNetChanges = profile.timeStep(
              "metadata_pre_sql",
              s"phase=cdf_net_change_probe;sources=${cdfChangeBatches.map(_.baseTable).distinct.size}"
            ) {
              RefreshPerf.timePhase(refreshId, viewLabel, "cdf_net_change_probe") {
                val observed =
                  if (
                    meta.refreshType == RefreshTypeCode.WindowPartition &&
                    meta.sourceTables.size == 1 && meta.querySql.toLowerCase(java.util.Locale.ROOT).contains("distinct")
                  )
                    // Lineage only: file-bound locked scans need not resolve back to the source.
                    Try(
                      CdfNetChangeGrouping.windowColumns(
                        spark,
                        spark.sql(meta.querySql).queryExecution.analyzed,
                        meta.sourceTables.head
                      )
                    ).getOrElse(Map.empty[String, Set[String]])
                  else Map.empty[String, Set[String]]
                cdfSourceBatchesHaveNetChanges(
                  spark,
                  cdfChangeBatches,
                  inputCut,
                  observed,
                  byteExactText = recordCommittedCut || textCut.nonEmpty,
                  resolved = projectionRows,
                  aged = agedFeeds
                )
              }
            }
            !hasNetChanges
          }
        ) Some("cdf_net_zero_skip")
        else None

      // A skipped cut is still committed progress. Publish it before the secondary
      // ledger, even when no Delta target version was created.
      lazy val consumedCut = MvMetadata.changeWatermarkProperties(
        CdfChangePropagation.consumedVersions(changeBatches).map { case (s, v) => s -> ChangeWatermark.DeltaVersion(v) }
      )
      def verifySkippedCut(): Long = {
        // No MV mutation to roll back. Reject a stale cut before taking the publication guard.
        CommandConcurrencyInjection.maybePauseBeforeRefreshFinalize()
        MvCommandHelper.verifyPinnedSourceIdentitiesAtPath(spark, name, refreshPinnedIdentities)
        verifyProjectionBinding()
        if (mixedPinnedCdf) {
          CdfCreateSnapshots.verifyCollected(spark, joinedCut.snapshots)
          MvStateLag.maintenanceVersion(spark, name, meta).getOrElse(meta.lastVersion)
        } else DeltaTableVersion.requireLatest(spark, meta.location)
      }

      def publishSkippedCut(properties: Map[String, String]): Unit =
        if (recordCommittedCut && consumedCut.nonEmpty)
          MvCatalog.updateProperties(spark, meta.name, properties ++ consumedCut)

      if (noWriteOutcome.nonEmpty) {
        val outcome = noWriteOutcome.get
        verifySkippedCut()
        consumeFrozenSourceDeltas()
        publishSkippedCut(meta.properties)
        propagation.markConsumed(spark, viewNameStr, changeBatches)
        // Clocked programs verify the watermarks stored with the view, not the
        // consumption cursor, so persist the advance a net-zero skip makes.
        if (clocked) {
          val advanced = CdfChangePropagation.consumedVersions(changeBatches).map { case (source, version) =>
            source -> ChangeWatermark.DeltaVersion(version)
          }
          MvCatalog.updateProperties(spark, name, meta.properties ++ MvMetadata.changeWatermarkProperties(advanced))
        }
        rememberText(meta.lastVersion)
        repairQuietCursors()
        logInfo(
          s"[openivm-mv] refresh view='${sqlIdent(name)}' refresh_type='${meta.refreshTypeName}' " +
            s"outcome='$outcome'"
        )
        profile.appendObservedSkip(
          "execute_refresh_sql_attempt",
          s"work_class=refresh_sql_skipped;reason=$outcome;origin_class=unknown;credit_ns=0"
        )
        emitEnd(outcome, meta.refreshTypeName, changeBatches.size)
        return Seq.empty
      }

      var policyLayoutChanged      = false
      var policyBaselineProperties = Map.empty[String, String]
      var refreshProperties        = meta.properties
      var settledSettingsDrift     = Option.empty[Set[String]]
      var identityResetSources     = Set.empty[String]
      var recomputeRetired         = Seq.empty[ChangeBatch]
      var fullSourceSnapshot       = Option.empty[FullSourceSnapshot.Snapshot]
      var calendarRefreshWitness   = Option.empty[(AppendOnlyProjection.DateSnapshot, Long, String)]
      var statementClock           = Option.empty[StatementClockProjection.Proof]
      var rewrittenClock           = Option.empty[String]
      var clockedTextWindow        = Option.empty[ExactTextCdf.ClockedWindow]
      var calendarSet              = Option.empty[RollingSetAppend.Plan]
      var runningWindowStateUpdate = Option.empty[RunningWindowStateCache.Update]
      var groupedWindowStateUpdate = Option.empty[GroupedWindowStatePlan.Refresh]
      var projectionOutput         = Option.empty[MvStateLag.ProjectionTarget]

      def finalizeRefresh(): Unit = {
        // A partial refresh can leave rows from both sessions. Only a captured
        // snapshot can establish a new baseline, not a later policy change.
        val capturedSettings = WindowPartitionKeys.SettingsKeys.filter(policyBaselineProperties.contains)
        val staleSettings = WindowPartitionKeys.SettingsKeys.filter { key =>
          if (capturedSettings.nonEmpty) !capturedSettings.contains(key)
          else
            settledSettingsDrift.fold(
              refreshProperties
                .get(key)
                .exists(saved => !WindowPartitionKeys.matchesSettings(spark, saved, originalAnalyzed))
            )(_.contains(key))
        }
        val invalidateSettings = staleSettings.exists(refreshProperties.contains)
        val cleanupMeta        = meta.copy(properties = refreshProperties -- staleSettings)
        // The authoritative pinned-identity gate has already run at the boundary
        // immediately after the final source-consuming MV data mutation (before
        // any cascade/staging write), so by here identity is proven. Consume the
        // deferred frozen-source deltas as part of the commit, then publish.
        // Mark the point past which publication may leak durable cascade/marker
        // state: a failure from here on keeps the write-ahead guard set, since an
        // in-process advance rollback can no longer prove a clean revert.
        CommandConcurrencyInjection.maybePauseBeforeRefreshPublication()
        // The recorded downstream changes describe only this refresh's commits. Withdraw them
        // rather than publish a target another writer changed since. Publish exactly the proven head.
        val ownedTarget =
          try {
            val head = projectionOutput.fold(publicationBase.deltaLog.update())(_.publication())
            MvStateLag.requireOwnedHead(name, publicationBase, head, targetWrites.transactions.keySet)
          } catch {
            case NonFatal(unproven) =>
              try StagingCatalog.withdrawProducedBy(spark, Set(refreshId))
              catch { case NonFatal(e) => unproven.addSuppressed(e) }
              throw unproven
          }
        preparedSourceAdvance.foreach(_.markFinalizeStarted())
        profile.timeObservedStep("finalize_consume_frozen_sources") {
          consumeFrozenSourceDeltas()
        }
        // The commit lookup already has the checksum. Never scan a table to report file counts.
        val dataSnapshot = profile
          .timeObservedStepWith("finalize_data_version", "") {
            ownedTarget
          } { snapshot =>
            snapshot.checksumOpt.fold("")(crc => s"target_files=${crc.numFiles};target_bytes=${crc.tableSizeBytes}")
          }
        val dataVersion = dataSnapshot.version
        if (policyChange.contains(RefreshPolicy.Full) && previous.refreshType == RefreshTypeCode.WindowPartition)
          WindowStateCatalog.retireDerivedState(spark, viewNameStr)
        runningWindowStateUpdate.foreach { update =>
          profile.timeStep("window_running_state_commit", s"version=$dataVersion") { update.commit(dataVersion) }
        }
        groupedWindowStateUpdate.foreach { update =>
          profile.timeStep("window_grouped_state_commit", s"version=$dataVersion") { update.commit(dataVersion) }
        }
        if (
          policyBaselineProperties.isEmpty &&
          (invalidateSettings || (recordCommittedCut && dataVersion == cleanupMeta.lastVersion))
        )
          policyBaselineProperties = consumedCut
        if (policyChange.nonEmpty)
          policyBaselineProperties += RefreshPolicyTransition.LayoutVersionKey -> dataVersion.toString
        if (
          policyChange.nonEmpty &&
          RefreshPolicyTransition.wrapper(previous) != RefreshPolicyTransition.wrapper(cleanupMeta)
        )
          policyBaselineProperties += RefreshPolicyTransition.WrapperVersionKey -> dataVersion.toString
        val snapshotMeta = cleanupMeta.copy(properties =
          fullSourceSnapshot.fold(
            cleanupMeta.properties - FullSourceSnapshot.Key
          )(snapshot =>
            cleanupMeta.properties + (FullSourceSnapshot.Key -> FullSourceSnapshot.encode(dataVersion, snapshot))
          ) - AppendOnlyProjection.DateSnapshotKey - StatementClockProjection.Property - ForwardedClock.Property - RollingSetAppend.Property ++
            calendarSet.filter(_.day.stillToday).map(p => RollingSetAppend.Property -> p.atVersion(dataVersion)) ++
            statementClock
              .filter(_.day.forall(_.stillToday))
              .map(p => StatementClockProjection.Property -> p.atVersion(dataVersion)) ++
            rewrittenClock.flatMap(c => ForwardedClock.marker(meta, dataVersion, c)) ++
            calendarRefreshWitness.map { case (date, sourceVersion, sourceId) =>
              AppendOnlyProjection.DateSnapshotKey -> date.atVersion(dataVersion, sourceVersion, sourceId)
            }
        )
        val replacementMeta = preparedSourceAdvance.map(_.updatedMeta(snapshotMeta, dataVersion)).orElse {
          if (policyChange.isDefined || forcedFull || invalidateSettings || policyBaselineProperties.nonEmpty) {
            val committed = MvMetadata.committedWatermarks(policyBaselineProperties, dataSnapshot.metadata.id)
            Some(snapshotMeta.copy(properties = snapshotMeta.properties -- legacyCutKeys ++ committed))
          } else None
        }
        val consumedBatches = preparedSourceAdvance
          .map(_.consumedBatches)
          .getOrElse(
            (changeBatches ++ recomputeRetired).filterNot(b =>
              identityResetSources(b.baseTable.toLowerCase(java.util.Locale.ROOT))
            )
          )
        postRefreshCleanup(
          spark,
          name,
          cleanupMeta,
          consumedBatches,
          viewNameStr,
          profile,
          sqlLog,
          qlogOrder,
          Some(dataVersion),
          replacementMeta,
          suppressNonCascadeTrigger = preparedSourceAdvance.nonEmpty
        )
        rememberText(dataVersion)
        clockedTextWindow.foreach(_.remember(dataVersion))
        repairQuietCursors()
        preparedSourceAdvance.foreach(_.markCommitted())
      }

      // Once we know we'll be doing real work, record the user-supplied CREATE-MV
      // body as the leading row of this refresh's query log. Not executed by us
      // (stmt_order = -1, duration_ms = -1) but invaluable for the benchmarker
      // because it pins "what the user asked for" alongside "what we actually ran"
      // in a single refresh-id folder.
      sqlLog.record(
        category = "original_query",
        stmtOrder = -1,
        attemptIdx = 0,
        stmtKind = "select",
        sql = meta.querySql,
        durationMs = -1L
      )

      logInfo(
        s"[openivm-mv] refresh view='${sqlIdent(name)}' refresh_type='${meta.refreshTypeName}' " +
          s"pending_deltas=${changeBatches.size} source_tables=${meta.sourceTables.mkString(",")}"
      )
      RefreshPerf.emit(
        refreshId,
        viewLabel,
        "deltas_resolved",
        s"refresh_type='${meta.refreshTypeName}' pending_deltas=${changeBatches.size}"
      )
      profile.appendStep(
        "generate_refresh_sql.dispatch",
        s"refresh_type=${meta.refreshTypeName};pending_deltas=${changeBatches.size}",
        0L
      )

      // Resolve current source schemas and check for schema drift. Include
      // upstream MV identity hashes so a DROP + recreate-with-same-schema
      // upstream is also caught.
      lazy val recordedRead = SourceReadColumns.recorded(meta).map(_.read)
      val (freshSchemas, currentSourceRelations, freshIdentities) =
        profile.timeStep("metadata_pre_sql", "phase=schema_resolve") {
          RefreshPerf.timePhase(refreshId, viewLabel, "schema_resolve") {
            val relations = Map.newBuilder[String, DataFrame]
            val schemas = meta.sourceTables.map { source =>
              val schema = preparedSourceAdvance
                .flatMap(_.batchFor(source))
                .map { batch =>
                  val expected = SourceVersionDelta.schemaAt(spark, source, batch.startVersionInclusive)
                  SourceVersionDelta.validate(spark, batch, expected, recordedRead.flatMap(_.get(source)))
                }
                .getOrElse {
                  val relation = projectionRows
                    .get(source)
                    .orElse(resolvedCdf.get(source).map(_.rows))
                    .getOrElse(spark.table(source))
                  relations += source -> joinedCut.rows(source, relation)
                  relation.schema
                }
              source -> schema
            }.toMap
            val identityMap: Map[String, String] = {
              namedUpstreamBySource.map { case (source, upstream) => source -> MvCatalog.mvIdentity(upstream) }
            }
            (schemas, relations.result(), identityMap)
          }
        }
      val sourceRead = SourceFingerprint.verify(
        spark,
        meta,
        freshSchemas,
        freshIdentities,
        () => spark.sql(meta.querySql).queryExecution.analyzed
      ) match {
        case SourceFingerprint.Changed(freshFingerprint) =>
          emitEnd("schema_drift", meta.refreshTypeName, changeBatches.size)
          throw new AnalysisException(
            "INCOMPATIBLE_VIEW_SCHEMA_CHANGE",
            Map(
              "viewName"    -> sqlIdent(name),
              "colName"     -> "source schema fingerprint",
              "expectedNum" -> meta.sourceSchemaFingerprint,
              "actualCols"  -> freshFingerprint,
              "suggestion"  -> "DROP and recreate the materialized view"
            )
          )
        case widened: SourceFingerprint.Widened => throw widenedSchema(widened)
        case SourceFingerprint.Current(freshFingerprint, properties, read) =>
          if (freshFingerprint != meta.sourceSchemaFingerprint || properties.nonEmpty)
            recordFingerprint(meta.name, meta.sourceSchemaFingerprint, freshFingerprint, properties)
          read
      }
      def verdictForSource(source: String): Option[BatchVerdict] =
        cdfBatchVerdicts
          .get(source)
          .orElse {
            val short = source.split("\\.").last
            cdfBatchVerdicts.collectFirst {
              case (candidate, verdict) if candidate.split("\\.").last == short => verdict
            }
          }

      lazy val stagingBatchShapes: Map[String, DeltaShape] =
        changeBatches
          .collect { case b: StagingChangeBatch => b }
          .map { batch =>
            val insertOnly = batch.deltas.nonEmpty && batch.deltas.forall(_.opType == StagingDelta.OpTypes.Insert)
            batch.baseTable -> (if (insertOnly) DeltaShape.InsertOnly else DeltaShape.General)
          }
          .toMap

      def stagingShapeForSource(source: String): Option[DeltaShape] =
        stagingBatchShapes
          .get(source)
          .orElse {
            val short = source.split("\\.").last
            stagingBatchShapes.collectFirst { case (candidate, shape) if candidate.split("\\.").last == short => shape }
          }

      lazy val sourceDeltaShape: Map[String, DeltaShape] =
        if (preparedSourceAdvance.nonEmpty) {
          val changed = changeBatches.collect { case batch: SourceVersionChangeBatch => batch.baseTable }.toSet
          meta.sourceTables.map { source =>
            source -> (if (changed.contains(source)) DeltaShape.General else DeltaShape.Unchanged)
          }.toMap
        } else if (cdfChangeBatches.nonEmpty) {
          meta.sourceTables.map { source =>
            source -> verdictForSource(source).map(DeltaCommitClassifier.shapeOf).getOrElse(DeltaShape.Unchanged)
          }.toMap
        } else if (stagingBatchShapes.nonEmpty) {
          meta.sourceTables.map { source =>
            source -> stagingShapeForSource(source).getOrElse(DeltaShape.Unchanged)
          }.toMap
        } else Map.empty

      lazy val batchInsertOnly: Boolean =
        sourceDeltaShape.nonEmpty &&
          sourceDeltaShape.values.exists(_ == DeltaShape.InsertOnly) &&
          sourceDeltaShape.values.forall(_ != DeltaShape.General)

      // A consumer records this view under the name its query resolved, which a managed lakehouse spells under the
      // internal database it reports.
      lazy val namesThisMv = new SourceNames(spark, metaName(name))
      def downstreamSourceKeysForThisMv: Set[String] = {
        if (forcedFull || initializingPolicy) return RefreshPolicyTransition.consumers(spark, previous, allMvsCached)
        val target = qualifiedSourceKey(spark, metaName(name))
        allMvsCached
          .filterNot(_.refreshPolicy == RefreshPolicy.Full)
          .filter(other => qualifiedSourceKey(spark, metaName(other.name)) != target)
          .flatMap(_.sourceTables.filter(namesThisMv))
          .toSet
      }

      // Eliding a cascade delta requires a successful catalog read
      // that proves this MV has no consumer.
      lazy val provenTerminal: Boolean =
        provenTerminalMv(allMvsListing, Set(metaName(name), metaName(meta.name)), name.identifier)

      // In a guarded CDF refresh the ownership check has already resolved this
      // exact target under its write lock. Only a direct Delta table or a
      // certified public projection can supply the feed. Re-read the Delta
      // configuration when checking CDF, never reuse a previous command's plan.
      lazy val targetLog = guardedTarget.filter(_ => canBindCdf && (meta eq loadedMeta) && !forcedFull)
      def targetHasCdf: Boolean = targetLog.fold(CdfChangePropagation.tableHasCdf(spark, sqlIdent(name)))(
        CdfChangePropagation.logHasCdf
      )
      lazy val filteredBackingCascade: Boolean =
        meta.usesBackingDataTable && targetLog.isEmpty && !MvProjectionSource.isProjection(spark, sqlIdent(name))
      lazy val publicAggregateCascade: Boolean =
        !distinctPresence && propagation.requiresDmlInterception && meta.refreshType == RefreshTypeCode.AggregateGroup &&
          meta.emitsCascadeViewDelta && meta.usesBackingDataTable && !filteredBackingCascade &&
          downstreamSourceKeysForThisMv.nonEmpty
      lazy val appendPublicAggregate: Boolean =
        spark.sparkContext.getConf.getBoolean("spark.openivm.refresh.appendPublicAggregate.enabled", false) &&
          publicAggregateCascade && preparedSourceAdvance.isEmpty && stateLag.isEmpty && layoutBatches.isEmpty &&
          executionSnapshotPinsByQualified.isEmpty && targetHasCdf

      // Row-local UNION ALL branches preserve inserts from each input.
      // Appends to one side of an outer join can retract NULL-padded input rows.
      // The insert-only program omits the source repair that keeps floating-point sums exact.
      lazy val insertOnlyAggregateShapeCandidate: Boolean =
        (!propagation.requiresDmlInterception || provenTerminal || appendPublicAggregate) &&
          meta.refreshType == RefreshTypeCode.AggregateGroup &&
          !meta.queryHasJoin &&
          (meta.sourceTables.size == 1 ||
            (groupRepairEnabled && propagation.requiresMvCdf && !propagation.requiresDmlInterception &&
              batchInsertOnly && cdfChangeBatches.size == changeBatches.size && layoutBatches.isEmpty &&
              wrapperResets.isEmpty && cdfChangeBatches
                .forall(b => b.hasBaseline && cdfBatchVerdicts.get(b.baseTable).contains(BatchVerdict.InsertOnly)) &&
              AppendOnlyProjection.hasUnionAll(meta.querySql) &&
              Try(AppendOnlyProjection.appendAggregate(originalAnalyzed)).getOrElse(false))) &&
          !floatingSums(originalAnalyzed)

      // Commit metrics classify most insert-only MERGEs without reading CDF.
      // For an otherwise eligible aggregate, retain a bounded fallback
      // for older Delta writers that omit those metrics. Failure is conservative.
      lazy val cdfRowsInsertOnly: Boolean =
        insertOnlyAggregateShapeCandidate &&
          !batchInsertOnly && layoutBatches.isEmpty &&
          cdfRebaselineReasons.isEmpty &&
          cdfChangeBatches.nonEmpty &&
          cdfChangeBatches.size == changeBatches.size &&
          profile.timeStep(
            "generate_refresh_sql.cdf_insert_only_probe",
            s"sources=${cdfChangeBatches.map(_.baseTable).distinct.size}"
          ) {
            RefreshPerf.timePhase(refreshId, viewLabel, "cdf_insert_only_probe") {
              cdfBatchesContainOnlyInserts(spark, cdfChangeBatches, agedFeeds)
            }
          }

      lazy val insertOnlyAggregate: Boolean =
        insertOnlyAggregateShapeCandidate &&
          (batchInsertOnly || cdfRowsInsertOnly) &&
          changeBatches.nonEmpty

      def logCompilerEligibility(): Unit = {
        if (!forcedFull && !initializingPolicy)
          profile.appendStep(
            "generate_refresh_sql.eligibility",
            s"batch_insert_only=$batchInsertOnly;cdf_rows_insert_only=$cdfRowsInsertOnly;" +
              s"insert_only_aggregate_shape_candidate=$insertOnlyAggregateShapeCandidate;" +
              s"insert_only_aggregate=$insertOnlyAggregate;" +
              s"requires_dml_interception=${propagation.requiresDmlInterception};" +
              s"proven_intercept_terminal=${propagation.requiresDmlInterception && provenTerminal};" +
              s"source_delta_shape=${sourceDeltaShape.toSeq.sortBy(_._1).mkString("|")};" +
              s"downstream_sources=${downstreamSourceKeysForThisMv.toSeq.sorted.mkString("|")}",
            0L
          )
      }
      if (checkedUnionAppends.isEmpty) logCompilerEligibility()

      lazy val compileSchemas: Map[String, StructType] = freshSchemas.map { case (q, schema) =>
        q.split("\\.").last -> schema
      }
      lazy val shortToQual: Map[String, String] = MvCommandHelper.friendlyShortToQual(
        refreshResolvedPins,
        freshSchemas.map { case (q, _) => q.split("\\.").last -> q }
      )
      lazy val currentSourceSchemas = freshSchemas.filterNot { case (source, _) =>
        refreshResolvedPins.exists(_.operationalSource.alias.equalsIgnoreCase(source)) ||
        preparedSourceAdvance.flatMap(_.batchFor(source)).nonEmpty
      }
      lazy val constraintFacts = WorkloadFactsRegistry
        .forRefresh()
        .discover(spark, meta.sourceTables, resolvedSourceSchemas = currentSourceSchemas)
      // GROUP_RECOMPUTE refreshes its target by affected-key DELETE + INSERT; its signed
      // view delta only feeds downstream MVs, so a terminal one skips that snapshot too.
      // A source-version advance still requires a signed-delta program, so it keeps the cascade.
      lazy val unconsumedCascade =
        (meta.refreshType == RefreshTypeCode.AggregateGroup || meta.refreshType == RefreshTypeCode.AggregateHaving ||
          (meta.refreshType == RefreshTypeCode.GroupRecompute && preparedSourceAdvance.isEmpty)) &&
          provenTerminal
      lazy val groupSnapshotMergeEnabled =
        meta.refreshType == RefreshTypeCode.GroupRecompute &&
          spark.sparkContext.getConf.getBoolean("spark.openivm.refresh.terminalCurrentDiffMerge.enabled", false) &&
          preparedSourceAdvance.isEmpty && stateLag.isEmpty && layoutBatches.isEmpty &&
          executionSnapshotPinsByQualified.isEmpty && meta.lastVersion >= 0L
      lazy val cdfCurrentDiffMerge =
        groupSnapshotMergeEnabled && !propagation.requiresDmlInterception && propagation.requiresMvCdf &&
          cdfChangeBatches.nonEmpty && cdfChangeBatches.size == changeBatches.size && cdfRebaselineReasons.isEmpty &&
          !filteredBackingCascade && targetHasCdf
      lazy val cacheTierFacts = WorkloadFacts(
        // Delta CDF supplies pre/post images to downstream consumers of these grouped aggregates.
        forceViewDeltaCascade = !insertOnlyAggregate && !unconsumedCascade && !cdfCurrentDiffMerge,
        runningWindowIncremental = FeatureGate.windowRunningIncrementalEnabled(spark),
        assumeInsertOnly = insertOnlyAggregate ||
          (FeatureGate.windowRunningIncrementalEnabled(spark) &&
            meta.refreshType == RefreshTypeCode.WindowPartition && batchInsertOnly),
        // A non-running CDF window compiles a signed program over every source.
        // Leave the native request at the CREATE shape. Runtime selection, source
        // binding and rewriting still use each batch's actual changes.
        deltaShape =
          if (
            meta.refreshType == RefreshTypeCode.WindowPartition &&
            canBindCdf && !FeatureGate.windowRunningIncrementalEnabled(spark) &&
            FeatureGate.compileClassificationCacheEnabled(spark) &&
            layoutBatches.isEmpty && cdfRebaselineReasons.isEmpty && wrapperResets.isEmpty &&
            cdfChangeBatches.size == changeBatches.size
          ) Map.empty
          else sourceDeltaShape,
        fkRelations = constraintFacts.fkRelations,
        uniqueKeys = constraintFacts.uniqueKeys
      )
      lazy val compiler = profile.timeStep("generate_refresh_sql.compiler_context", "native_session_compiler") {
        OpenIvmCompilers.forSession(compilerSession)
      }
      lazy val compilerBody = {
        val body = SharedUnmatchedLookup.rewrite(spark, meta.querySql, originalAnalyzed)
        if (body.isDefined) profile.appendStep("shared_unmatched_lookup", "", 0L)
        body
      }
      lazy val originalCompileRequest = CompileRequest(
        viewName = name.table,
        viewSql = compilerBody.fold(meta.querySql)(_._1),
        sources = compileSchemas,
        sourceQualifiedNames = shortToQual,
        sourceSnapshotPinnedPaths = MvCommandHelper.pinnedPathByShort(refreshBinding),
        facts = cacheTierFacts
      )
      lazy val originalCompileTier = compiler.compileCacheTier(originalCompileRequest)
      lazy val expressionBridge = SparkExpressionPrepass.prepare(
        originalCompileRequest.viewSql,
        spark.sessionState.conf.caseSensitiveAnalysis,
        Some(originalCompileTier.split(":").last),
        Some(compilerBody.fold(originalAnalyzed)(_._2))
      )
      lazy val compileRequest = originalCompileRequest.copy(viewSql = expressionBridge.nativeSql)

      // -----------------------------------------------------------------------
      // FullRefresh path — recompute INSERT OVERWRITE from the live tables.
      // A REPLACE/OVERWRITE/TRUNCATE on any source invalidates incremental
      // semantics for THIS batch, so route it through a full recompute (the MV
      // stays incremental for subsequent append batches). Classifier consulted
      // once; conservative (failure => treat as Replace).
      //
      // Both propagation modes reach this the same way: a CDF `Replace` verdict
      // and an intercepted OVERWRITE staging row are the same event seen
      // through two transports. The intercepted form is what an upstream MV
      // that cannot cascade leaves behind for its dependents
      // (`postRefreshCleanup`), and honouring it here is what makes a dependent
      // of a non-cascade upstream correct WITHOUT permanently demoting it to
      // FULL_REFRESH at CREATE.
      lazy val replaceBatch: Boolean =
        hasReplacementBatch(changeBatches, cdfBatchVerdicts.values)

      // The typed reasons that let an INCREMENTAL STRICT view recompute from captured snapshots
      // (`spark.openivm.refresh.strictRepair.enabled`): every replaced source has one, and nothing
      // else in this refresh requires a recompute.
      lazy val strictRepairReasons: Option[Seq[String]] = {
        val replaced = cdfBatchVerdicts.collect { case (source, BatchVerdict.Replace) => source }.toSeq.sorted
        val typed = replaced.map { source =>
          cdfRebaselineReasons.get(source).map(_.takeWhile(c => c != ' ' && c != '(')).orElse {
            if (classifierFailedSources.contains(source)) None else Some("source_replaced")
          }
        }
        lazy val needsOverwrite = !clocked && (joinedGroup || distinctUnion || nullableInputs.nonEmpty ||
          (meta.refreshType == RefreshTypeCode.WindowPartition && WindowPartitionKeys.partitioned(originalAnalyzed)))

        if (
          FeatureGate.strictRepairEnabled(spark) && propagation.mode == ChangeFeedMode.Cdf && !forcedFull &&
          !initializingPolicy && stateLag.isEmpty && !staticSettingsChanged && preparedSourceAdvance.isEmpty &&
          policyChange.isEmpty && layoutBatches.isEmpty && wrapperResets.isEmpty &&
          meta.refreshType != RefreshTypeCode.FullRefresh &&
          meta.refreshType != RefreshTypeCode.Static && cdfChangeBatches.size == changeBatches.size &&
          replaced.nonEmpty && typed.forall(_.nonEmpty) &&
          (!needsOverwrite ||
            (typed.forall(_.contains("source_replaced")) &&
              replaced.forall(WindowPartitionKeys.overwritten(spark, meta, cdfChangeBatches, _))))
        ) Some(typed.flatten.distinct.sorted)
        else None
      }
      lazy val ordinaryCdfState =
        !forcedFull && !initializingPolicy && policyChange.isEmpty &&
          propagation.requiresMvCdf && !propagation.requiresDmlInterception &&
          preparedSourceAdvance.isEmpty && executionSnapshotPinsByQualified.isEmpty &&
          !SparkTimeTravelSql.hasSnapshotPin(meta.querySql)

      lazy val cdfStateAllowed  = ordinaryCdfState && layoutBatches.isEmpty && targetHasCdf
      lazy val cleanCdfCut      = cdfRebaselineReasons.isEmpty && stateLag.isEmpty
      lazy val cdfAppendAllowed = cleanCdfCut && cdfStateAllowed

      lazy val cdfAppendEligible = batchInsertOnly && cdfAppendAllowed

      lazy val appendCdfBatch =
        if (
          spark.sparkContext.getConf.getBoolean(AppendOnlyProjection.EnabledKey, true) &&
          cdfChangeBatches.size == 1 && changeBatches.size == 1 && cdfChangeBatches.head.hasBaseline &&
          cdfAppendEligible && readsCdf
        ) Some(cdfChangeBatches.head)
        else None

      def readCdfAppends(batch: CdfChangeBatch, log: DeltaLog, tableId: String): Option[DataFrame] =
        if (log.getSnapshotAt(batch.endVersionInclusive).metadata.id != tableId) None
        else if (textCut.nonEmpty || agedFeeds.contains(batch))
          preparedChanges(batch).map(
            _.filter("_change_type = 'insert'").drop("_change_type", "_commit_timestamp", "_commit_version")
          )
        else {
          val source = batch.baseTable
          val raw = inputCut
            .get(source)
            .fold(
              spark.read
                .format("delta")
                .option("readChangeFeed", "true")
                .option("startingVersion", batch.startVersionExclusive + 1L)
                .option("endingVersion", batch.endVersionInclusive)
                .load(log.dataPath.toString)
            ) { end =>
              require(
                end.version == batch.endVersionInclusive && end.metadata.id == tableId &&
                  normalizeDeltaPath(end.deltaLog.dataPath) == normalizeDeltaPath(log.dataPath),
                s"Source '$source' did not bind the collected CDF range: appends end at " +
                  s"${batch.endVersionInclusive} of ${log.dataPath} (id=$tableId), collected ${end.version} of " +
                  s"${end.deltaLog.dataPath} (id=${end.metadata.id})"
              )
              CollectedChangeFeed.read(spark, source, batch.startVersionExclusive + 1L, end)
            }
            .filter("_change_type = 'insert'")
          Some(
            MvProjectionSource.project(
              raw,
              freshSchemas(source),
              names = currentSourceRelations
                .get(source)
                .map(rows => MvProjectionSource.outputNames(rows.queryExecution.analyzed))
                .getOrElse(MvProjectionSource.outputNames(spark, source))
            )
          )
        }

      // Read a projection's appends from the snapshot collection checked, not from a later name lookup.
      def projectionAppends(batch: CdfChangeBatch)(byName: => Option[DataFrame]): Option[DataFrame] =
        if (!collectInputs) byName
        else
          inputCut.get(batch.baseTable).filter(_.version == batch.endVersionInclusive).flatMap { end =>
            val proven = checkedUnionAppends.get(batch.baseTable)
            if (proven.exists(p => p.dataPath != end.deltaLog.dataPath.toString || p.tableId != end.metadata.id)) None
            else readCdfAppends(batch, end.deltaLog, end.metadata.id)
          }

      // `state` is read after the write, which may measure it.
      def applyBoundedCdf(
          batches: Seq[CdfChangeBatch],
          step: String,
          state: => Map[String, String] = Map.empty,
          projectionAppend: Boolean = false
      )(write: => Unit): Seq[Row] = {
        verifyProjectionBinding()
        beginPinnedGuardBeforeMutation()
        profile.timeStep(step) {
          CommandLocalState.withDmlBypass {
            def run(): Unit =
              RetryPolicy.DeltaConflicts.executeWithAttempt { _ =>
                withPlanTimeBroadcastDisabled { write }
              }
            // Direct appends bypass executeSqlAt. Give all attempts of this one write the same transaction.
            if (projectionAppend) {
              val output = new MvStateLag.ProjectionTarget(spark, name, meta)
              output.write(run())
              projectionOutput = Some(output)
            } else run()
          }
        }
        enforcePinnedSourceIdentityGate(meta)
        policyBaselineProperties = MvMetadata.changeWatermarkProperties(
          batches.map(batch => batch.baseTable -> ChangeWatermark.DeltaVersion(batch.endVersionInclusive)).toMap
        ) ++ state
        profile.timeStep("metadata_post_sql", "phase=post_cleanup") { finalizeRefresh() }
        clearPinnedGuardOnSuccess()
        decisionReason = Some(step)
        emitEnd("incremental_executed", meta.refreshTypeName, changeBatches.size)
        Seq.empty
      }

      def overwriteKeySlice(
          current: DataFrame,
          filter: String,
          grid: Boolean = false,
          stagedSingleWriter: Boolean = false
      ): Unit =
        if (filter != "false") {
          val selected     = current.where(filter)
          var singleWriter = stagedSingleWriter
          val rows =
            if (grid) CumulativeGridJoin.restrictInputs(selected)
            else if (singleWriter) {
              profile.appendStep("slice_compact_writers", "writers=1", 0L)
              selected.coalesce(1)
            } else
              CompactCdfWrite(
                selected,
                Some((label, bytes) => profile.appendStep(label, s"estimated_bytes=$bytes", 0L))
              ) { writers =>
                singleWriter = writers == 1
                profile.appendStep("slice_compact_writers", s"writers=$writers", 0L)
              }
          // A clocked slice includes expired keys too. Only use the small
          // write after bounding the result and probing that exact slice.
          val written = (!clocked || singleWriter) && !grid && filter != "true" && batchInsertOnly &&
            CompactCdfWrite.trySlice(
              rows,
              meta,
              filter,
              singleWriter,
              files => profile.appendStep("slice_file_replacement", s"files=$files", 0L)
            )
          if (!written) {
            // Dense cumulative grids can contain millions of repeated cells
            // even when the compressed target fits the copy-on-write budget.
            val overrides =
              if (grid) Map.empty[String, String] else smallTargetWriteConf(rows.sparkSession, meta.location, "delete")
            // Keep the affected-key filter on both grid inputs. When every old
            // row is covered, Delta can derive the feed from file actions
            // without materializing another copy of each cell in CDC files.
            val covered = grid && profile.timeStep("grid_check_coverage") {
              StatementClockProjection.coversTarget(rows.sparkSession, meta, filter)
            }
            val output =
              if (!covered) rows
              else {
                profile.appendStep("grid_target_covered", "", 0L)
                CompactCdfWrite.forCoveredGrid(rows, meta) { writers =>
                  profile.appendStep("grid_compact_writers", s"writers=$writers", 0L)
                }
              }
            // Without data-column CDF, Delta can publish only the deletes of a keyed overwrite.
            val predicate = if (covered) "true" else filter
            val cdf       = DeltaSQLConf.REPLACEWHERE_DATACOLUMNS_WITH_CDF_ENABLED
            val writeConf =
              if (predicate == "true" || output.sparkSession.sessionState.conf.getConf(cdf)) overrides
              else overrides.updated(cdf.key, "true")
            withSessionConf(output.sparkSession, writeConf) {
              output.write
                .format("delta")
                .option(
                  "userMetadata",
                  DeltaCommitClassifier.tagged(spark, DeltaCommitClassifier.WindowCdfCommit)
                )
                .mode("overwrite")
                .option("replaceWhere", predicate)
                .save(meta.location)
            }
          }
        }

      lazy val scratchColumnMapping = DeltaTableVersion.committedColumnMappingMode(spark, meta.location)
      def writeDeltaStage(rows: DataFrame, path: String, overwriteSchema: Boolean = false): Unit = {
        val writer = rows.write.format("delta").mode("overwrite")
        scratchColumnMapping.foreach(mode => writer.option("delta.columnMapping.mode", mode))
        if (overwriteSchema) writer.option("overwriteSchema", "true")
        writer.save(path)
      }

      lazy val clockedProgram =
        if (clocked) profile.timeStep("clocked_plan") {
          ClockedCdf.prepare(spark, meta.querySql, originalAnalyzed, meta.sourceTables, registered = Some(meta))
        }
        else None

      def executeFull(reason: String): Seq[Row] = {
        decisionReason = Some(reason)
        val strictRepair =
          if (meta.refreshPolicy != RefreshPolicy.IncrementalStrict || initializingPolicy) None
          else if (reason == "cdf_rebaseline" || reason == "replacement_or_unavailable_classifier")
            strictRepairReasons
          else None
        strictRepair.foreach { reasons =>
          decisionReason = Some(s"strict_repair:${reasons.mkString(",")}")
          logWarning(
            s"[openivm-mv] refresh view='${sqlIdent(name)}' outcome='correctness_repair' " +
              s"reasons='${reasons.mkString(",")}'"
          )
        }
        val missingDetail =
          if (reason != "missing_staged_changes") ""
          else {
            val stages = missingStages.map(d => s"${d.baseTable} at ${d.stagingPath}").distinct.mkString(", ")
            logWarning(
              s"[openivm-mv] refresh view='${sqlIdent(name)}' outcome='missing_staged_changes' stages='$stages'"
            )
            s" (staged changes of $stages no longer exist; recompute the view with ALTER MATERIALIZED VIEW " +
              s"${sqlIdent(name)} SET REFRESH POLICY FULL, then set its policy back)"
          }
        if (meta.refreshPolicy == RefreshPolicy.IncrementalStrict && !initializingPolicy && strictRepair.isEmpty) {
          emitEnd("incremental_strict_rejected", meta.refreshTypeName, changeBatches.size)
          val sources = cdfRebaselineReasons.toSeq.sorted.map { case (source, why) => s"$source: $why" }
          val remedy =
            if (reason == "state_lag")
              s". Rebuild it in place with ALTER MATERIALIZED VIEW ${sqlIdent(name)} SET REFRESH POLICY FULL, then " +
                "SET REFRESH POLICY INCREMENTAL STRICT"
            else if (reason == MvStateLag.HistoryUnavailable)
              s" (Delta log cleanup removed history of the view's table that proves its rows since version " +
                s"${meta.lastVersion}, its last refresh). Recompute it in place with ALTER MATERIALIZED VIEW " +
                s"${sqlIdent(name)} SET REFRESH POLICY FULL, then ALTER MATERIALIZED VIEW ${sqlIdent(name)} SET " +
                "REFRESH POLICY INCREMENTAL STRICT"
            else if (sources.isEmpty && reason != "replacement_or_unavailable_classifier") ""
            else
              s". Recreate the view, or run ALTER MATERIALIZED VIEW ${sqlIdent(name)} SET REFRESH POLICY " +
                "INCREMENTAL so a refresh can recompute it"
          // Name where the view's own table stopped being provable.
          val lagDetail =
            if (reason != "state_lag") ""
            else {
              val head = DeltaTableVersion.requireSnapshot(spark, meta.location)
              s" (${DeltaInputRefresh.unprovenCommit(head.deltaLog, meta.lastVersion, head)} is not proven to keep " +
                s"the rows of version ${meta.lastVersion})"
            }
          throw new IllegalStateException(
            s"INCREMENTAL STRICT refuses a full refresh of ${sqlIdent(name)}: $reason$lagDetail$missingDetail" +
              (if (sources.isEmpty) "" else sources.mkString(" (", "; ", ")")) + remedy
          )
        }
        if (reason == "replacement_or_unavailable_classifier")
          logInfo(
            s"[openivm-mv] refresh view='${sqlIdent(name)}' outcome='replace_full_refresh' reason='source_overwritten'"
          )
        // An incremental MV (e.g. AGGREGATE_GROUP count-monoid) routed here by
        // `replaceBatch` has hidden bookkeeping columns (e.g. openivm_count_star)
        // in its data table, created from the openivm initial-load SQL. The raw
        // user query (`meta.querySql`) omits those columns, so an
        // `INSERT OVERWRITE ... SELECT *` from it trips
        // DELTA_INSERT_COLUMN_ARITY_MISMATCH. Use the compiled initial-load SQL
        // (which reproduces the hidden columns) for any non-FULL_REFRESH MV; a
        // genuinely FULL_REFRESH MV has no hidden columns and uses its body.
        val executionPins = refreshResolvedPins.map { pin =>
          preparedSourceAdvance
            .flatMap(_.repin.targetVersions.get(pin.emitsResolved))
            .map(v => pin.copy(pin = pin.pin.copy(clause = s"VERSION AS OF $v")))
            .getOrElse(pin)
        }
        val fullRefreshSql = {
          val persistedInitialLoad = meta.properties.get(MvMetadata.CompiledInitialLoadSqlKey).filter(_.nonEmpty)
          val cachedInitialLoad    = MvMetadata.anyCachedInitialLoadSql(meta.properties, meta.sourceSchemaFingerprint)
          val initialLoad          = persistedInitialLoad.orElse(cachedInitialLoad).getOrElse("")
          val restoredInitialLoad  = meta.properties.get(SparkExpressionPrepass.RestoredInitialLoadProperty)
          // ADVANCE SOURCE VERSIONS changes the pinned query but not CREATE's stored initial load.
          val recompileBridge =
            if (
              !clocked && !initializingPolicy && meta.refreshType != RefreshTypeCode.FullRefresh &&
              meta.refreshType != RefreshTypeCode.Static &&
              (restoredInitialLoad.isEmpty || refreshResolvedPins.nonEmpty) &&
              ((expressionBridge.supportsNativeCompile && expressionBridge.sql != meta.querySql) ||
                refreshResolvedPins.nonEmpty)
            )
              Some(expressionBridge)
            else None
          recompileBridge match {
            case Some(bridge) =>
              val compiled = compiler.compile(compileRequest, profile.compilerTrace)
              if (compiled.refreshType != meta.refreshType || compiled.initialLoadSql.isEmpty)
                throw new IllegalStateException(
                  s"Cannot rebaseline ${sqlIdent(name)}: recompiled initial load is incompatible with its refresh type"
                )
              val restored = bridge.markers.restore(
                org.openivm.spark.compiler.LptsSparkDialect.translate(compiled.initialLoadSql)
              )
              bridge.markers.requireAllSeen(
                excludePublicationHaving =
                  publishesHaving(meta.refreshType, meta.properties.contains("_ivm_having_pred"))
              )
              val bound        = OpenIvmCompiler.reattachBareInitialLoadSources(restored, compileRequest)
              val resultSchema = spark.sql(bound).schema
              val targetSchema = spark.read.format("delta").load(meta.location).schema
              if (
                resultSchema.fieldNames.toSeq != targetSchema.fieldNames.toSeq ||
                !org.apache.spark.sql.types.DataType.equalsIgnoreNullability(resultSchema, targetSchema)
              )
                throw new IllegalStateException(
                  s"Cannot rebaseline ${sqlIdent(name)}: recompiled initial load does not match the stored data schema"
                )
              bound
            case None if meta.refreshType != RefreshTypeCode.FullRefresh && initialLoad.nonEmpty =>
              restoredInitialLoad.getOrElse(org.openivm.spark.compiler.LptsSparkDialect.translate(initialLoad))
            case None =>
              // UserFullQuery surface at REFRESH: path-bind the user body's pinned
              // reads to their verified Delta paths so the recompute reads the frozen
              // snapshot directly rather than re-resolving the alias.
              MvCommandHelper.pathBindUserFullQuery(
                name,
                preparedSourceAdvance.map(_.repin.querySql).getOrElse(meta.querySql),
                refreshBinding.copy(resolvedPins = executionPins),
                meta.sourceTables,
                executionPins
              )
          }
        }
        lazy val fullRefreshRows = spark.sql(fullRefreshSql)
        // Bind qualified input names from this command's schema check. The policy
        // baseline still pins each read and verifies the live identities after writing.
        lazy val policyInputs =
          if (plainFull && canBindCdf && wrapperResets.isEmpty && !SparkTimeTravelSql.hasSnapshotPin(fullRefreshSql))
            currentSourceRelations.filter { case (_, df) =>
              WindowRefreshSources.identifier(df.queryExecution.analyzed).isDefined
            }
          else Map.empty[String, DataFrame]
        lazy val fullRefreshPlan =
          if (clocked)
            clockedProgram.getOrElse(throw new IllegalStateException("Clocked CDF plan no longer valid")).plan.frozen
          else if (policyInputs.isEmpty) fullRefreshRows.queryExecution.analyzed
          else
            AppendOnlyProjection
              .analyzeWithResolvedSources(spark, fullRefreshSql, policyInputs)
              .getOrElse(fullRefreshRows.queryExecution.analyzed)
        val datedQuery =
          if (
            !forcedFull && !initializingPolicy && meta.refreshType == RefreshTypeCode.FullRefresh &&
            meta.sourceTables.size == 1 && propagation.requiresMvCdf && !propagation.requiresDmlInterception &&
            preparedSourceAdvance.isEmpty && executionSnapshotPinsByQualified.isEmpty &&
            cdfRebaselineReasons.isEmpty && !SparkTimeTravelSql.hasSnapshotPin(
              meta.querySql
            ) && layoutBatches.isEmpty &&
            spark.sparkContext.getConf.getBoolean(AppendOnlyProjection.EnabledKey, true)
          )
            Try {
              val query = fullRefreshPlan
              val date  = AppendOnlyProjection.dateSnapshot(spark, query)
              AppendOnlyProjection
                .dateFilteredPlan(spark, query, meta.sourceTables.head, date)
                .map(date -> _)
            }.toOption.flatten
          else None
        val dateSource = datedQuery.flatMap { _ =>
          Try(
            DeltaTableVersion.deltaLogOption(spark, meta.sourceTables.head).map(log => log -> log.update())
          ).toOption.flatten
        }
        val dateSourceSnapshot = dateSource.map(_._2)
        val stableDateBaseline = stateLag.isEmpty && (for {
          date     <- datedQuery.map(_._1)
          snapshot <- dateSourceSnapshot
          sourceVersion <- cdfChangeBatches.headOption
            .map(_.startVersionExclusive)
            .orElse(sourceWatermarks.get(meta.sourceTables.head).collect { case ChangeWatermark.DeltaVersion(v) => v })
          if changeBatches.nonEmpty || sourceVersion == snapshot.version
          if meta.properties
            .get(AppendOnlyProjection.DateSnapshotKey)
            .exists(date.recordedAt(meta.lastVersion, sourceVersion, snapshot.metadata.id).contains)
        } yield ()).isDefined && Try(DeltaTableVersion.requireLatest(spark, meta.location) == meta.lastVersion)
          .getOrElse(false)

        if (datedQuery.isDefined) {
          profile.appendStep("calendar_filter_candidate", "", 0L)
          if (!stableDateBaseline) profile.appendStep("calendar_filter_baseline_mismatch", "", 0L)
        }

        if (stableDateBaseline && changeBatches.isEmpty) {
          enforcePinnedSourceIdentityGate(meta)
          consumeFrozenSourceDeltas()
          repairQuietCursors()
          decisionReason = Some("calendar_filter_unchanged")
          emitEnd("no_pending_deltas", meta.refreshTypeName, 0)
          return Seq.empty
        }
        val dateAppends =
          if (stableDateBaseline)
            appendCdfBatch.flatMap { batch =>
              Try {
                val (log, snapshot) = dateSource.get
                readCdfAppends(batch, log, snapshot.metadata.id).flatMap(rows =>
                  AppendOnlyProjection.projectCdfAppends(spark, datedQuery.get._2, batch.baseTable, rows)
                )
              }.toOption.flatten
            }
          else None
        if (stableDateBaseline && dateAppends.isEmpty)
          profile.appendStep("calendar_filter_delta_ineligible", "", 0L)
        if (dateAppends.isDefined) {
          val batch = appendCdfBatch.get
          calendarRefreshWitness = for {
            date     <- datedQuery.map(_._1)
            snapshot <- dateSourceSnapshot
          } yield (date, batch.endVersionInclusive, snapshot.metadata.id)
          return applyBoundedCdf(Seq(batch), "calendar_filter_append") {
            dateAppends.get.write.format("delta").mode("append").save(meta.location)
          }
        }
        profile.appendStep(
          "full_refresh_decision",
          s"reason_code=$reason;state_lag=${stateLag.nonEmpty};" +
            s"cdf_rebaseline=${cdfRebaselineReasons.nonEmpty}",
          0L
        )
        val fullRefreshTarget =
          if (meta.usesBackingDataTable) dataTableId(name) else name
        val input = AssemblyInput(
          refreshType = RefreshTypeCode.FullRefresh,
          refreshTypeName = "FULL_REFRESH",
          deltaSql = fullRefreshSql,
          mvName = metaName(fullRefreshTarget),
          mvLocation = meta.location
        )
        // Delta treats a full-table INSERT OVERWRITE as a table replacement for
        // domain metadata, so clustered tables lose their `delta.clustering`
        // binding unless the writer provides a fresh CLUSTER BY spec.  REFRESH
        // is only replacing rows in the existing MV data table; use a
        // DataFrameWriter replaceWhere option rather than Spark SQL's literal
        // `REPLACE WHERE true`, which some runtimes lower back to an ordinary
        // overwrite before Delta sees a predicate-scoped writer.
        val assembled = SparkMergeAssembler
          .assemble(input)
          .copy(
            statements = Seq(
              MvCommandHelper.fullRefreshReplaceWhereWriterLog(meta.location, fullRefreshSql)
            )
          )
        var stmtCounter     = 0
        var journalPath     = Option.empty[String]
        var rangeRebaseline = Option.empty[RangeAggregateState.Prepared]
        var promotionLoad   = Option.empty[(CreateLoadLease.Lease, String)]
        var promotionView   = Option.empty[CreateLoadLease.Lease]
        try {
          // The signed view-delta of this recompute. Produced for THIS view,
          // not merely for cascade propagation: a FULL_REFRESH MV that
          // advertises `_ivm_emits_cascade_view_delta` — verified at CREATE
          // against openivm's split-safe FULL_REFRESH companion — is reported
          // as SIGNED_DELTA_RECOMPUTE, so the exact `old x -1 / new x +1` pair
          // must actually be computed and persisted on every refresh, including
          // for a terminal view with no upstream and no consumer (the
          // `SELECT CAST(CURRENT_TIMESTAMP() AS TIMESTAMP)` shape). Downstream
          // MVs additionally get one `MV_VIEW_DELTA` staging row each, so they
          // stay incremental. Pin the pre-refresh version BEFORE the recompute
          // mutates the data table; the delta itself is written afterwards from
          // Delta time travel.
          //
          // Intercept mode only: under CDF the MV data table itself carries
          // `delta.enableChangeDataFeed = true` (FeatureGate
          // .buildMvDataTblProperties), so Delta already records the recompute
          // as the old snapshot deleted and the new snapshot inserted — the
          // same signed pair, durably, without a second write. Every consumer
          // discovers the recompute through that change feed; a tagged data-only
          // commit can be consumed without treating it as a replacement.
          val emitsSignedDelta: Boolean =
            propagation.requiresDmlInterception && meta.emitsCascadeViewDelta
          val cascadeKeys: Set[String] =
            if (emitsSignedDelta) downstreamSourceKeysForThisMv else Set.empty
          // Consumers reflect this MV at its recorded version, which a state lag places before the
          // live one, so the signed delta starts there.
          val cascadePreRefreshVersion: Option[Long] =
            if (!emitsSignedDelta || ((forcedFull || initializingPolicy) && cascadeKeys.isEmpty)) None
            else
              Some(profile.timeStep("pin_full_refresh_cascade_version", "source=delta_log_snapshot") {
                if (stateLag.nonEmpty) meta.lastVersion else DeltaTableVersion.requireLatest(spark, meta.location)
              })
          // Write-ahead guard BEFORE the recompute INSERT OVERWRITE (the first
          // source-consuming MV write); abort before mutation if it can't be set.
          val warehouse   = spark.conf.get("spark.sql.warehouse.dir").stripSuffix("/")
          val safeMvName  = viewDeltaNamespace(meta.name)
          val cascadePath = s"$warehouse/_ivm/view_deltas/$safeMvName/${UUID.randomUUID()}"
          CommandConcurrencyInjection.maybePauseBeforeRefreshCapture()
          fullSourceSnapshot =
            if (forcedFull)
              FullSourceSnapshot.capture(spark, meta.sourceTables, fullRefreshPlan)
            else None
          // Under CDF, a recompute of an incrementally maintained view reads one captured snapshot per
          // source and records it as the consumed version; reading live sources while recording the
          // collected version would apply a commit that lands in between a second time.
          val snapshotBoundRecompute = propagation.mode == ChangeFeedMode.Cdf && preparedSourceAdvance.isEmpty &&
            meta.refreshType != RefreshTypeCode.FullRefresh && meta.refreshType != RefreshTypeCode.Static
          require(
            strictRepair.isEmpty || snapshotBoundRecompute,
            "A STRICT repair must recompute from captured source snapshots"
          )
          // Under interception the same race reaches staging: a write staged after collection would be read
          // by a live recompute and still be pending. Capture each live source under its mutation lock, where
          // the ledger proves that staging describes exactly the captured version, recompute from those
          // snapshots and retire every change they include. A later write stays pending, and a commit made
          // outside interception refuses the recompute before it writes.
          val interceptCut =
            if (
              propagation.requiresDmlInterception && !forcedFull && !initializingPolicy && !clocked &&
              preparedSourceAdvance.isEmpty && meta.refreshType != RefreshTypeCode.FullRefresh &&
              meta.refreshType != RefreshTypeCode.Static
            ) {
              val live = changeFeedSources.filterNot(source => frozenSources.contains(source.toLowerCase))
              val collected = (changeBatches ++ frozenChangeBatches).flatMap {
                case batch: StagingChangeBatch => batch.deltas.map(_.stagingPath)
                case _                         => Nil
              }.toSet
              val upstreams = lockedUpstreams.map(dep => dep.deltaLogDataPath -> dep.deltaTableMetadataId).toSet
              val (cut, retired) = PolicyBaselineLocks.withLocks(live) {
                SourceChangeLedger.reconcile(spark, live)
                CommandConcurrencyInjection.maybePauseDuringRecomputeCapture()
                val captured =
                  CdfCreateSnapshots.capture(spark, meta.sourceTables, freshSchemas, executionPins, fullRefreshPlan)
                val covered = captured.sources.filter(s => s.tracked && live.contains(s.name)).forall { s =>
                  upstreams.contains(normalizeDeltaPath(new Path(s.dataPath)) -> s.tableId) ||
                  StagingCatalog.ledger(spark, s.name).contains(SourceLedgerEntry(s.tableId, s.version))
                }
                require(covered, s"Sources of $viewLabel changed outside OpenIVM during its recompute; retry REFRESH")
                val pending = propagation.collectChanges(spark, viewNameStr, live, sourceWatermarks)
                captured -> pending.collect {
                  case batch: StagingChangeBatch if batch.deltas.exists(d => !collected(d.stagingPath)) =>
                    batch.copy(deltas = batch.deltas.filterNot(d => collected(d.stagingPath)))
                }
              }
              recomputeRetired = retired
              Some(cut)
            } else None
          val canSeed = meta.refreshType == RefreshTypeCode.FullRefresh &&
            !staticSettingsChanged && wrapperResets.isEmpty && cdfStateAllowed
          val checkClock = canSeed && lockedUpstreams.nonEmpty &&
            lockedUpstreams.size == meta.sourceTables.distinct.size && StatementClockProjection.candidate(
              fullRefreshPlan
            )
          val checkSet = canSeed && RollingSetAppend.candidate(spark, fullRefreshPlan)
          val checkRange =
            (canSeed && meta.properties.contains(RangeAggregateState.Property)) || clockedProgram.exists(_.usesRanges)
          val forcedCdf = forcedFull && propagation.mode == ChangeFeedMode.Cdf
          // A FULL view is no reader until its incremental registration commits. Keep every stage of its
          // sources from before its baseline cut until the promotion commits or rolls back. Its lifecycle
          // keeps another driver's command of the same name from writing its edges meanwhile.
          if (
            initializingPolicy && previous.refreshPolicy == RefreshPolicy.Full && !forcedFull &&
            propagation.requiresDmlInterception && !FeatureGate.deltaCatalogEnabled(spark)
          ) {
            promotionView = MvCatalog.holdLifecycle(spark, meta.name)
            val loadId = UUID.randomUUID().toString
            val lease  = CreateLoadLease.acquire(spark, loadId)
            val edge = InterceptLoadEdge.encode(
              UUID.randomUUID().toString,
              loadId,
              meta.location,
              meta.sourceTables,
              adoptable = false
            )
            promotionLoad = Some(lease -> edge)
            MvCatalog.protectLoad(spark, meta.name, meta.sourceTables, edge)
          }
          val baseline =
            if (clocked || initializingPolicy || snapshotBoundRecompute || forcedCdf)
              Some(
                RefreshPolicyTransition
                  .baseline(spark, meta, freshSchemas, executionPins, fullRefreshPlan, policyInputs)
              )
            else if (interceptCut.nonEmpty)
              interceptCut.map(cut =>
                RefreshPolicyTransition.Baseline(cut.initialRows(spark, fullRefreshPlan), cut, Map.empty)
              )
            else if (datedQuery.isDefined || checkClock || checkSet || checkRange)
              Try(RefreshPolicyTransition.baseline(spark, meta, freshSchemas, executionPins, fullRefreshPlan)).toOption
            else None
          evidenceCapture = baseline.map(_.capture)
          if (checkClock) {
            val locked = lockedUpstreams.map(dep => dep.deltaLogDataPath -> dep.deltaTableMetadataId).toSet
            statementClock = baseline.flatMap { pinned =>
              StatementClockProjection
                .capture(spark, meta.querySql, pinned.rows.queryExecution.analyzed, pinned.capture)
                .filter(_.snapshot.sources.map(s => s.path -> s.tableId).toSet == locked)
            }
          }
          if (checkSet)
            calendarSet = baseline.flatMap(b =>
              RollingSetAppend.capture(spark, meta.querySql, b.rows.queryExecution.analyzed, b.capture)
            )
          if (checkRange)
            rangeRebaseline = baseline.flatMap { pinned =>
              profile.timeStep("range_input_groups_rebaseline") {
                RangeAggregateState.attempt(spark, meta.location, fullRefreshPlan, pinned.capture, None, Nil)
              }
            }
          require(!clockedProgram.exists(_.usesRanges) || rangeRebaseline.nonEmpty, "Could not reseed range groups")
          policyBaselineProperties = baseline.map(_.properties).getOrElse {
            if (forcedFull && propagation.requiresDmlInterception)
              MvMetadata.changeWatermarkProperties(changeBatches.collect { case b: StagingChangeBatch =>
                b.baseTable -> b.endWatermark
              }.toMap)
            else Map.empty
          }
          policyBaselineProperties ++= rangeRebaseline.map(update => RangeAggregateState.Property -> update.stamp)
          if (snapshotBoundRecompute || propagation.requiresDmlInterception)
            policyBaselineProperties ++= WindowPartitionKeys.baselineSettings(
              spark,
              meta.refreshType,
              clocked,
              fullRefreshPlan,
              projectedUnion = distinctUnion,
              // A rebaseline may have captured a replacement table. Inspect the public
              // query's casts without binding it to the old incremental input identities.
              repairQuery = if (reason == "cdf_rebaseline") {
                val parsed = spark.sessionState.sqlParser.parseQuery(meta.querySql)
                Some(spark.sessionState.executePlan(parsed).analyzed)
              } else Some(originalAnalyzed)
            )
          policyBaselineProperties ++= staticSettings.map(settings =>
            FullSourceSnapshot.StaticSettingsKey -> settings.head
          )
          policyBaselineProperties ++= clockedProgram.toSeq.flatMap(_.state)
          val publicSchema = spark.table(sqlIdent(name)).schema
          val publicNames  = PublicOutputNames.of(meta.properties)
          // HAVING and Top-K change the public view's filter or limit together with the backing rows.
          val wrapperChange = policyChange.nonEmpty && preparedSourceAdvance.isEmpty && meta.usesBackingDataTable &&
            RefreshPolicyTransition.wrapper(previous) != RefreshPolicyTransition.wrapper(meta)
          if ((policyChange.nonEmpty || forcedFull) && preparedSourceAdvance.isEmpty) {
            // The existing restore journal protects both backing schema and rows. Its presence
            // also prevents a downstream fingerprint from accepting an uncommitted cascade.
            val pinVersion = DeltaTableVersion.requireLatest(spark, previous.location)
            val preVersion = if (stateLag.nonEmpty) previous.lastVersion else pinVersion
            val journal = previous.properties ++ Map(
              MvMetadata.SourceVersionAdvancePreMvVersionKey -> preVersion.toString,
              MvMetadata.SourceVersionAdvanceCascadePathKey  -> cascadePath
            ) ++ (if (wrapperChange) Map(RefreshPolicyTransition.ViewPinVersionKey -> pinVersion.toString)
                  else Map.empty)
            MvCatalog.upsert(spark, previous.copy(properties = journal))
            journalPath = Some(cascadePath)
            if (wrapperChange) RefreshPolicyTransition.pinView(spark, name, previous, publicSchema, pinVersion)
          }
          beginPinnedGuardBeforeMutation()
          preparedSourceAdvance.foreach { advance => advance.trackPath(cascadePath); advance.begin(spark, meta) }
          val fullRefreshClockMicros = EvaluationClock.now()
          CommandLocalState.withDmlBypass {
            assembled.statements.foreach { writerLog =>
              val kind     = RefreshPerf.classify(writerLog, "")
              val sqlBytes = writerLog.length
              val qOrder   = qlogOrder.getAndIncrement()
              profile.timeStep(
                "execute_full_refresh_writer",
                s"statement=${stmtCounter + 1}/${assembled.statements.size};bytes=$sqlBytes;stmt_kind=$kind;" +
                  "writer_metrics=unavailable"
              ) {
                RefreshPerf.timeStmt(refreshId, viewLabel, stmtCounter, kind) {
                  profile.timeObservedStep(
                    "execute_full_refresh_retry",
                    s"statement=${stmtCounter + 1};query_log_order=$qOrder;work_class=full_refresh_retry"
                  ) {
                    RetryPolicy.DeltaConflicts.executeWithAttempt { attempt =>
                      val t0 = System.nanoTime()
                      try {
                        profile.timeObservedStep(
                          "execute_full_refresh_attempt",
                          s"statement=${stmtCounter + 1};query_log_order=$qOrder;attempt=${attempt - 1};" +
                            s"stmt_kind=$kind;work_class=full_refresh_writer;segment=statement;" +
                            s"action_id=$qOrder:${attempt - 1}:statement;origin_class=executor_helper;credit_ns=0"
                        ) {
                          withPlanTimeBroadcastDisabled {
                            val fresh =
                              rangeRebaseline.map(_.rows).orElse(baseline.map(_.rows)).getOrElse(fullRefreshRows)
                            // The evidence holds only if the plan written read the view definitions it recorded.
                            val written = fresh.queryExecution.analyzed
                            evidenceQuery = evidenceQuery.filter(RefreshEvidence.readsRecordedViews(_, written))
                            val reused =
                              if (
                                statementClock.nonEmpty && cdfAppendAllowed && changeBatches.size == cdfChangeBatches.size
                              )
                                statementClock.flatMap(_.prior(spark, meta, fresh, cdfChangeBatches))
                              else None
                            rewrittenClock = statementClock
                              .filter(p => reused.nonEmpty && changeBatches.isEmpty && p.day.isEmpty)
                              .map(_.column)
                            if (reused.isDefined)
                              profile.appendStep(
                                if (changeBatches.isEmpty) "full_refresh_clock_projection"
                                else "full_refresh_forwarded_clock",
                                "",
                                0L
                              )
                            val (original, clock) =
                              EvaluationClock.bindFrame(spark, reused.getOrElse(fresh), fullRefreshClockMicros)
                            evaluationClock = clock
                            val ranked = RankLimitBeforeLookups(spark, original)
                            if (ranked ne original) profile.appendStep("full_refresh_lookup_rank_limit", "", 0L)
                            val distinct = DistinctCountPredicates(spark, ranked)
                            if (distinct ne ranked)
                              profile.appendStep("full_refresh_distinct_count_predicates", "", 0L)
                            val grouped = GroupedIntegerCount(distinct)
                            if (grouped ne distinct) profile.appendStep("full_refresh_grouped_integer_count", "", 0L)
                            val df = FixedDurationAdd(grouped)
                            if (df ne grouped) profile.appendStep("full_refresh_fixed_duration", "", 0L)
                            val writer = df.write.format("delta").mode("overwrite")
                            val schemaChange = policyChange.nonEmpty &&
                              !DataType.equalsIgnoreNullability(
                                df.schema,
                                spark.read.format("delta").load(meta.location).schema
                              )
                            if (schemaChange) {
                              require(meta.usesBackingDataTable, s"Cannot change the public Delta schema of $viewLabel")
                              val target = DeltaLog.forTable(spark, new Path(meta.location)).update().metadata
                              require(
                                target.partitionColumns.isEmpty && meta.clusterColumns.isEmpty &&
                                  !target.schema.fields.exists(!_.nullable) && !target.configuration.keys
                                    .exists(_.startsWith("delta.constraints.")),
                                s"Cannot change the backing schema of $viewLabel without preserving its physical constraints"
                              )
                              writer.option("overwriteSchema", "true")
                            } else {
                              writer.option("replaceWhere", "true")
                              if (propagation.mode == ChangeFeedMode.Cdf)
                                writer.option(
                                  "userMetadata",
                                  DeltaCommitClassifier.tagged(spark, DeltaCommitClassifier.FullRecomputeCdfCommit)
                                )
                            }
                            writer.save(meta.location)
                            policyLayoutChanged = schemaChange
                            sqlLog.recordExecutedStatement(fullRefreshSql)
                          }
                        }
                        OpenIvmMetrics.recordWriterMetricsUnavailable(kind)
                        val ms = (System.nanoTime() - t0) / 1000000L
                        sqlLog.record("full_refresh_stmt", qOrder, attempt - 1, kind, writerLog, ms)
                        Seq.empty[Row]
                      } catch {
                        case t: Throwable =>
                          val ms = (System.nanoTime() - t0) / 1000000L
                          sqlLog.record(
                            "full_refresh_stmt",
                            qOrder,
                            attempt - 1,
                            kind,
                            writerLog,
                            ms,
                            succeeded = false
                          )
                          throw t
                      }
                    }
                  }
                }
              }
              stmtCounter += 1
            }
          }
          // Authoritative post-apply pinned-identity gate: immediately after the
          // final source-consuming MV write (the recompute INSERT OVERWRITE) and
          // BEFORE the cascade write, staging record, markConsumed, watermark, and
          // metadata publication below. On a rebind it rolls the MV back and
          // throws (as SourceIdentityRebindingException, rethrown as-is by the
          // catch below — never wrapped/retried/demoted).
          enforcePinnedSourceIdentityGate(meta)
          // Strict ordering (mirrors the incremental path): the view-delta and
          // any `MV_VIEW_DELTA` staging rows are published BEFORE
          // markConsumed / MvCatalog.advance, so a crash in between leaves an
          // orphan delta the Phase-7 sweep collects — never a consumed source
          // batch whose downstream feed was lost. A terminal view records no
          // staging row, so its delta is always swept; it is still written
          // because it is the audit record of what this refresh changed.
          if (policyLayoutChanged) {
            spark.catalog.refreshTable(sqlIdent(fullRefreshTarget))
            spark.catalog.refreshTable(sqlIdent(name))
            require(
              DataType.equalsIgnoreNullability(publicSchema, spark.table(sqlIdent(name)).schema),
              s"Policy transition changed the public schema of $viewLabel"
            )
          }
          baseline.foreach(_.capture.verify(spark))
          if (wrapperChange) {
            RefreshPolicyTransition.publishView(spark, name, meta, publicSchema)
            require(
              DataType.equalsIgnoreNullability(publicSchema, spark.table(sqlIdent(name)).schema),
              s"Policy transition changed the public schema of $viewLabel"
            )
          }
          if (preparedSourceAdvance.nonEmpty) RefreshFailureInjection.maybeFailSourceVersionAdvanceBeforeCommit(spark)
          cascadePreRefreshVersion.foreach { preVersion =>
            val targetSchema = spark.table(sqlIdent(fullRefreshTarget)).schema
            val exactDiff    = supportsExactDiffCascade(targetSchema)
            val cascadeSelect = buildFullRefreshCascadeSql(
              dataPath = meta.location,
              targetColumns = targetSchema.fieldNames.toSeq,
              preRefreshVersion = preVersion,
              exactDiff = exactDiff
            )
            var cascadeOpType = StagingDelta.OpTypes.MvViewDelta
            profile.timeStep(
              "full_refresh_cascade_snapshot",
              s"pre_version=$preVersion;exact_diff=$exactDiff;consumers=${cascadeKeys.size}"
            ) {
              val qOrder           = qlogOrder.getAndIncrement()
              val t0               = System.nanoTime()
              var cascadeSucceeded = false
              try {
                try {
                  val signed = if (forcedFull || initializingPolicy) {
                    val oldRows =
                      RefreshPolicyTransition.publicSnapshot(spark, previous, publicSchema, publicNames, preVersion)
                    val newRows = spark.table(sqlIdent(name))
                    RefreshPolicyTransition.signedRows(oldRows, newRows)
                  } else spark.sql(cascadeSelect)
                  writeDeltaStage(signed, cascadePath)
                } catch {
                  // The lagging recorded version may no longer be readable (e.g. vacuumed); an
                  // empty OVERWRITE makes every consumer recompute instead.
                  case NonFatal(unreadable) if stateLag.nonEmpty && !forcedFull && !initializingPolicy =>
                    logWarning(
                      s"[openivm-mv] refresh view='${sqlIdent(name)}' cannot diff from recorded version " +
                        s"$preVersion; consumers refresh fully",
                      unreadable
                    )
                    writeDeltaStage(spark.sql(s"SELECT * FROM ${sqlIdent(fullRefreshTarget)} WHERE 1 = 0"), cascadePath)
                    cascadeOpType = StagingDelta.OpTypes.Overwrite
                }
                cascadeSucceeded = true
              } finally {
                sqlLog.record(
                  category = "full_refresh_cascade",
                  stmtOrder = qOrder,
                  attemptIdx = 0,
                  stmtKind = "insert_overwrite",
                  sql = "-- synthetic representation of the full-refresh signed view-delta write\n" +
                    s"INSERT OVERWRITE delta.`$cascadePath`\n$cascadeSelect",
                  durationMs = (System.nanoTime() - t0) / 1000000L,
                  succeeded = cascadeSucceeded
                )
              }
            }
            profile.timeStep("metadata_post_sql", "phase=record_cascade") {
              RefreshPerf.timePhase(refreshId, viewLabel, "record_cascade") {
                val txnTs = new Timestamp(System.currentTimeMillis())
                cascadeKeys.foreach { triggerKey =>
                  StagingCatalog.record(
                    spark,
                    StagingDelta(
                      baseTable = triggerKey,
                      opType = cascadeOpType,
                      stagingPath = cascadePath,
                      txnTs = txnTs,
                      consumedBy = Seq.empty,
                      producerRefreshId = Some(refreshId)
                    )
                  )
                }
              }
            }
            logInfo(
              s"[openivm-mv] refresh view='${sqlIdent(name)}' outcome='signed_delta_recorded' " +
                s"exact_diff='$exactDiff' consumers='${cascadeKeys.size}' " +
                s"downstream_sources='${cascadeKeys.toSeq.sorted.mkString(",")}'"
            )
          }
          calendarRefreshWitness = datedQuery.map(_._1).filter(_.stillToday).flatMap { date =>
            baseline.flatMap(_.capture.sources.find(_.tracked)).map(source => (date, source.version, source.tableId))
          }
          // A replaced source restarts its versions: drop its consumed version before the metadata
          // records the recomputed snapshot, so neither can hide commits of the new table. This includes
          // a source replaced after the identity check, which the recompute read as the new table.
          val resetSources = replacedSources.keySet ++ baseline
            .filter(_ => propagation.mode == ChangeFeedMode.Cdf && preparedSourceAdvance.isEmpty)
            .toSeq
            .flatMap(b => CdfCreateSnapshots.changedIdentities(previous.properties, b.capture))
          if (resetSources.nonEmpty) {
            quietCdfRepair --= resetSources
            CdfWatermarkCatalog.removeSources(spark, viewNameStr, resetSources.toSeq.sorted)
          }
          identityResetSources = resetSources.map(_.toLowerCase(java.util.Locale.ROOT))
          profile.timeStep("metadata_post_sql", "phase=post_cleanup") {
            RefreshPerf.timePhase(refreshId, viewLabel, "post_cleanup") {
              finalizeRefresh()
            }
          }
          rangeRebaseline.foreach(_ => RangeAggregateState.retireStored(spark, meta))
          rangeRebaseline = None
          // Full success: identity gate passed, cascade + markConsumed + metadata
          // commit all succeeded -> clear the write-ahead guard.
          clearPinnedGuardOnSuccess()
          emitEnd(
            if (strictRepair.nonEmpty) "correctness_repair_executed" else "full_refresh_executed",
            meta.refreshTypeName,
            changeBatches.size
          )
        } catch {
          // A POST-apply pin rebind (detected in finalizeRefresh, after the MV was
          // already RESTORED to its pre-apply version) is a distinct, non-retryable
          // failure: propagate it as-is so it is never wrapped, retried, or demoted.
          case r: SourceIdentityRebindingException =>
            emitEnd("full_refresh_failed", meta.refreshTypeName, changeBatches.size)
            throw r
          case t: Throwable =>
            journalPath.foreach { path =>
              try
                MvCatalog
                  .lookup(spark, name)
                  .filter(_.properties.get(MvMetadata.SourceVersionAdvanceCascadePathKey).contains(path))
                  .foreach { pending =>
                    val recovered = recoverInterruptedSourceVersionAdvance(spark, pending)
                    if (interceptWitnessEnabled(spark)) {
                      StagingCatalog.completedRefreshWitness(spark, viewMeta).foreach { witness =>
                        if (recovered.properties.get(StagingCatalog.CompletedRefreshTokenKey).contains(witness.token))
                          StagingCatalog.recordCompletedRefresh(
                            spark,
                            viewMeta,
                            witness.token,
                            recovered.lastVersion,
                            witness.tableId
                          )
                      }
                    }
                    if (refreshPinnedIdentities.nonEmpty && MvCommandHelper.hasPinnedOperationGuard(spark, name))
                      MvCommandHelper.releasePinnedOperationGuard(spark, name, pinnedOpToken)
                  }
              catch { case NonFatal(recoveryFailure) => t.addSuppressed(recoveryFailure) }
            }
            emitEnd("full_refresh_failed", meta.refreshTypeName, changeBatches.size)
            val sqlSnippet = assembled.statements.mkString(";\n---\n")
            throw new RuntimeException(
              s"Full refresh of '${sqlIdent(name)}' failed: ${t.getMessage}\nAssembled SQL:\n$sqlSnippet",
              t
            )
        } finally {
          try {
            rangeRebaseline.foreach(_.discardIfUnpublished(meta))
            promotionLoad.foreach { case (lease, edge) =>
              try MvCatalog.expirePreparation(spark, meta.name, meta.sourceTables, edge)
              catch {
                case NonFatal(error) =>
                  logWarning(
                    s"[openivm] ${sqlIdent(name)} keeps its promotion edges until a prune retires them: $error"
                  )
              } finally lease.release()
            }
          } finally promotionView.foreach(_.release())
        }
        Seq.empty
      }
      def publishRanges(
          pinned: CdfCreateSnapshots.Captured,
          update: RangeAggregateState.Prepared,
          state: Map[String, String]
      ): Seq[Row] =
        try {
          val result = applyBoundedCdf(
            cdfChangeBatches,
            "range_input_groups_apply",
            state.updated(RangeAggregateState.Property, update.stamp)
          ) {
            pinned.verify(spark)
            update.rows.write
              .format("delta")
              .mode("overwrite")
              .option("replaceWhere", "true")
              .option(
                "userMetadata",
                DeltaCommitClassifier.tagged(update.rows.sparkSession, DeltaCommitClassifier.WindowCdfCommit)
              )
              .save(meta.location)
          }
          update.committed()
          result
        } catch {
          case NonFatal(e) =>
            update.discardIfUnpublished(meta)
            throw e
        }

      if (clocked && !initializingPolicy) {
        def writeSlice(current: MvMetadata, slice: ClockedCdf.KeySlice): Boolean =
          profile.timeStep("clocked_slice_keys") {
            slice.predicate(hashedKeyPredicate).filter(_.length <= WindowReplaceMaxPredicateBytes)
          } match {
            case Some(filter) if slice.clock.nonEmpty =>
              profile.timeStep("clocked_slice_carry") {
                overwriteKeySlice(slice.withClock(spark, current, filter), "true")
              }
              true
            case Some("false") =>
              profile.appendStep("clocked_slice_empty", "", 0L)
              true
            case Some(filter) =>
              profile.timeStep("clocked_slice_replace") {
                if (clockedProgram.exists(p => ClockedUnionPartition.coversTarget(p.plan, spark, current, filter))) {
                  profile.appendStep("clocked_tag_all_matched", "", 0L)
                  val rows = CompactCdfWrite.forTaggedUnion(slice.selected(filter).where(filter), current) { writers =>
                    profile.appendStep("slice_compact_writers", s"writers=$writers", 0L)
                  }
                  overwriteKeySlice(rows, "true")
                } else {
                  val rows = slice.selected(filter)
                  val written = clockedProgram.exists(p => CalendarKeyed.dateLookups(p.plan)) &&
                    CompactCdfWrite.tryLookupSlice(
                      rows,
                      current,
                      filter,
                      files => profile.appendStep("clocked_lookup_replacement", s"files=$files", 0L)
                    )
                  if (!written) overwriteKeySlice(rows, filter)
                }
              }
              true
            case None =>
              profile.appendStep("clocked_slice_relational", "", 0L)
              false
          }
        val eligible = cdfAppendAllowed && wrapperResets.isEmpty && cdfChangeBatches.size == changeBatches.size &&
          (checkedUnionAppends.nonEmpty || !replaceBatch)
        if (lenientCdf && (!eligible || !clockedProgram.exists(_.idle(meta))))
          refuseLenientFileReads()
        val result =
          if (eligible)
            try
              profile.timeStep("clocked_inputs") {
                clockedProgram.flatMap(
                  _.refresh(
                    spark,
                    meta,
                    freshSchemas,
                    cdfChangeBatches,
                    checkedUnionAppends,
                    batchInsertOnly,
                    writeSlice,
                    resolvedCdf,
                    keys => profile.timeStep("ordinal_scope_keys") { hashedKeyPredicate(keys) },
                    // A locked upstream keeps its live version check, even through another name.
                    collected = clockedCut.filterNot { case (source, end) =>
                      resolvedCdf.contains(source) ||
                      lockedUpstreams.exists(_.deltaLogDataPath == normalizeDeltaPath(end.deltaLog.dataPath))
                    },
                    // Without a catalog listing, assume a consumer may decode this change feed.
                    checkOutput = clockedProgram.exists(p => LatestDistinctSnapshot.textOutput(p.plan)) &&
                      allMvsListing.forall(views => RefreshPolicyTransition.consumers(spark, meta, views).nonEmpty),
                    aged = agedFeeds,
                    staging = Some(staging)
                  )
                )
              }
            catch {
              case missing: ClockedCdf.MissingPriorInputFile if missing.raced =>
                refuseLostHistory(s"prior image of '${missing.source}'", missing.cause)
              case _: ClockedCdf.MissingPriorInputFile => return executeFull("cdf_rebaseline")
            }
          else None
        result match {
          case Some(ClockedCdf.Unchanged) =>
            finalizeNoPending()
            emitEnd("no_pending_deltas", meta.refreshTypeName, 0)
            return Seq.empty
          case Some(update: ClockedCdf.Update) =>
            rewrittenClock = update.uniformClock
            clockedTextWindow = update.textWindow
            return applyBoundedCdf(cdfChangeBatches, update.step, clockedProgram.get.state)(update.write())
          case Some(ClockedCdf.RangeUpdate(pinned, update)) =>
            return publishRanges(pinned, update, clockedProgram.get.state)
          case None => return executeFull("clocked_cdf_plan_unavailable")
        }
      }
      if (
        meta.properties.contains(RollingSetAppend.Property) &&
        meta.refreshType == RefreshTypeCode.FullRefresh && cdfAppendEligible &&
        !staticSettingsChanged && wrapperResets.isEmpty && cdfChangeBatches.nonEmpty &&
        cdfChangeBatches.size == changeBatches.size && !replaceBatch &&
        lockedUpstreams.size == meta.sourceTables.distinct.size &&
        cdfChangeBatches.forall(b => cdfBatchVerdicts.get(b.baseTable).contains(BatchVerdict.InsertOnly))
      ) {
        val result = Try {
          val query  = spark.sql(meta.querySql).queryExecution.analyzed
          val pinned = CdfCreateSnapshots.capture(spark, meta.sourceTables, freshSchemas, Nil, query)
          val locks  = lockedUpstreams.map(dep => dep.deltaLogDataPath -> dep.deltaTableMetadataId).toSet
          for {
            plan <- RollingSetAppend.capture(spark, meta.querySql, query, pinned)
            rows <- plan.changes(
              spark,
              meta,
              cdfChangeBatches,
              locks,
              batch => {
                val log = DeltaTableVersion.deltaLogOption(spark, batch.baseTable).get
                readCdfAppends(batch, log, pinned.sources.find(_.name == batch.baseTable).get.tableId)
              }
            )
          } yield (plan, rows)
        }.toOption.flatten
        if (result.isDefined) {
          val (plan, rows) = result.get
          calendarSet = Some(plan)
          return applyBoundedCdf(cdfChangeBatches, "calendar_set_append") {
            rows.write.format("delta").mode("append").save(meta.location)
          }
        }
      }
      if (
        meta.properties.contains(RangeAggregateState.Property) &&
        meta.refreshType == RefreshTypeCode.FullRefresh && cdfAppendAllowed &&
        !staticSettingsChanged && wrapperResets.isEmpty &&
        cdfChangeBatches.size == changeBatches.size && !replaceBatch
      ) {
        val query  = spark.sql(meta.querySql).queryExecution.analyzed
        val pinned = CdfCreateSnapshots.capture(spark, meta.sourceTables, freshSchemas, Nil, query)
        val pending = profile.timeStep("range_input_groups_delta") {
          RangeAggregateState.attempt(
            spark,
            meta.location,
            query,
            pinned,
            meta.properties.get(RangeAggregateState.Property),
            cdfChangeBatches,
            aged = agedFeeds
          )
        }
        if (pending.nonEmpty) return publishRanges(pinned, pending.get, Map.empty)
      }
      // Retained rows of CAST(ts AS DATE) use the recorded session time zone. Rather than merge them
      // with rows evaluated in another zone, a permissive policy recomputes the view and records the
      // new baseline. STRICT refuses below.
      lazy val settingsDrift = WindowPartitionKeys.driftedSettings(spark, meta.properties, scopeQuery)
      lazy val sqlSettingsChanged =
        meta.refreshPolicy != RefreshPolicy.IncrementalStrict && !clocked && preparedSourceAdvance.isEmpty &&
          settingsDrift.nonEmpty && WindowPartitionKeys.readsSessionZone(scopeQuery)
      if (
        forcedFull || initializingPolicy || meta.refreshType == RefreshTypeCode.FullRefresh ||
        stateLag.nonEmpty || staticSettingsChanged || sqlSettingsChanged ||
        (checkedUnionAppends.isEmpty && replaceBatch) || missingStages.nonEmpty
      ) {
        val reason =
          if (forcedFull) "policy_full"
          else if (initializingPolicy) "policy_initialization"
          else if (stateLag.nonEmpty) stateLag.get.reason
          else if (staticSettingsChanged) "static_settings_changed"
          else if (sqlSettingsChanged) "sql_settings_changed"
          else if (meta.refreshType == RefreshTypeCode.FullRefresh) "persisted_full_refresh"
          else if (missingStages.nonEmpty) "missing_staged_changes"
          else if (cdfRebaselineReasons.nonEmpty) "cdf_rebaseline"
          else "replacement_or_unavailable_classifier"
        return executeFull(reason)
      }
      // Decide before any write. An input replaced after the write must not be analyzed again.
      settledSettingsDrift = Some(settingsDrift)

      // Direct writers bypass the scoped planner. An append cannot repair
      // retained rows produced under different SQL settings before promotion.
      def requireWriterSettings(): Unit =
        try WindowPartitionKeys.requireSettings(spark, meta, scopeQuery)
        catch {
          case e: WindowPartitionKeys.Unproven =>
            decisionReason = Some(s"${WindowPartitionKeys.kind(meta.refreshType)}_scope_unproven")
            emitEnd("incremental_strict_rejected", meta.refreshTypeName, changeBatches.size)
            throw e
        }
      if (requireCommittedCut && nullableInputs.nonEmpty) requireWriterSettings()
      // Every incremental writer below merges retained rows with rows evaluated now.
      // STRICT refuses unless both use the same SQL settings, such as the session time zone.
      if (meta.refreshPolicy == RefreshPolicy.IncrementalStrict)
        checkSqlSettings(WindowPartitionKeys.requireSettings(spark, meta, scopeQuery))

      // A row-local CDF projection writes its signed append directly to the
      // public backing Delta table. No native program or scratch CDF is required.
      val directCdfAppend =
        if (meta.refreshType == RefreshTypeCode.SimpleProjection && !filteredBackingCascade)
          appendCdfBatch.flatMap { batch =>
            Try {
              // Preserve native physical columns such as the LEFT JOIN repair
              // key. CREATE already checked this restored projection.
              val physicalSql =
                meta.properties.getOrElse(SparkExpressionPrepass.RestoredInitialLoadProperty, meta.querySql)
              val query   = joinedCut.bind(spark.sql(physicalSql).queryExecution.analyzed)
              val lookups = meta.sourceTables.filterNot(_ == batch.baseTable)
              for {
                log <- DeltaTableVersion.deltaLogOption(spark, batch.baseTable)
                if lookups.forall(source =>
                  MvCatalog
                    .lookupForRelation(spark, spark.sessionState.sqlParser.parseTableIdentifier(source))
                    .isDefined
                )
                if MvDeterminism.varyingExpressions(query).isEmpty &&
                  !query.exists(_.expressions.exists(_.exists(FullSourceSnapshot.changesWithoutCommit)))
                inserts <- projectionAppends(batch)(readCdfAppends(batch, log, log.update().metadata.id))
                rows    <- AppendOnlyProjection.projectCdfAppends(spark, query, batch.baseTable, inserts, lookups)
                target = spark.read.format("delta").load(meta.location).schema
                if rows.schema.fields.map(f => f.name -> f.dataType).toSeq ==
                  target.fields.map(f => f.name -> f.dataType).toSeq
              } yield batch -> rows
            }.toOption.flatten
          }
        else None
      if (directCdfAppend.isDefined) {
        val (batch, rows) = directCdfAppend.get
        return applyBoundedCdf(Seq(batch), "direct_cdf_projection_append", projectionAppend = true) {
          rows.write.format("delta").mode("append").save(meta.location)
        }
      }

      // Both projection writers count surviving copies in the pre-delete bag. Pin only
      // that read, not the catalog or source cut. Inserts into a join can retract rows.
      lazy val projectionTarget =
        if (
          canBindCdf && meta.refreshType == RefreshTypeCode.SimpleProjection && cdfChangeBatches.nonEmpty &&
          (meta.queryHasJoin || !batchInsertOnly)
        ) Some(new MvStateLag.ProjectionTarget(spark, name, meta))
        else None
      lazy val preApplyVersion =
        projectionTarget.fold(MvStateLag.readVersion(meta, refreshStartHeads.head(meta.location)))(_.readVersion)

      // The CDF can contain retractions even when the projected bag only grows.
      lazy val changedInputs = cdfChangeBatches.map(batch => batch.baseTable -> batch).toMap
      // Reuse resolved schema inputs for analysis only. A direct Delta source
      // is never a locked dependency: replace every such leaf with its bounded
      // change feed or its verified end-version snapshot before reading it.
      lazy val projectionInputs = currentSourceRelations.filterNot { case (_, df) =>
        df.queryExecution.analyzed.exists(_.isInstanceOf[View])
      } ++ lockedInputs
      def analyzeForRepair(sql: String): LogicalPlan = {
        val known =
          if (canBindCdf && projectionInputs.nonEmpty && !SparkTimeTravelSql.hasSnapshotPin(sql))
            AppendOnlyProjection.analyzeWithResolvedSources(spark, sql, projectionInputs)
          else None
        joinedCut.bind(known.getOrElse(spark.sql(sql).queryExecution.analyzed))
      }
      lazy val signedPlan =
        if (canBindCdf && projectionInputs.size > lockedInputs.size) analyzeForRepair(meta.querySql)
        else originalAnalyzed
      // The ownership proof and the scoped replay use the same locked input cut.
      // Reuse only this refresh's analysis, never rows or a previous version.
      lazy val repairInitialLoad =
        meta.properties.get(SparkExpressionPrepass.RestoredInitialLoadProperty).map(analyzeForRepair)
      def recordSmallGroup(bytes: Long): Unit =
        profile.appendStep("coalesced_cdf_group", s"estimated_bytes=$bytes", 0L)
      def feedInput(source: String): Option[DataFrame] =
        if (collectJoin) currentSourceRelations.get(source)
        else projectionRows.get(source).orElse(resolvedCdf.get(source).map(_.rows))
      def changedRows(source: String): DataFrame =
        preparedChanges(changedInputs(source)).getOrElse(
          cdfRows(
            spark,
            source,
            Seq(changedInputs(source)),
            projectionRows.get(source).orElse(if (canBindCdf) projectionInputs.get(source) else None),
            inputCut.get(source)
          )
        )

      val unionCdfAppend =
        if (spark.sparkContext.getConf.getBoolean(AppendOnlyProjection.CdfUnionEnabledKey, true)) {
          def refused(reason: String): Option[DataFrame] = {
            if (AppendOnlyProjection.hasUnionAll(meta.querySql))
              profile.appendStep(s"direct_cdf_union_refused_$reason", "", 0L)
            None
          }
          if (meta.refreshType != RefreshTypeCode.SimpleProjection || filteredBackingCascade) refused("projection")
          else if (
            !meta.querySql.toUpperCase(java.util.Locale.ROOT).contains("UNION") &&
            !meta.properties
              .get(SparkExpressionPrepass.RestoredInitialLoadProperty)
              .exists(
                _.toUpperCase(java.util.Locale.ROOT).contains("UNION")
              )
          ) None
          else if (
            cdfChangeBatches.isEmpty || cdfChangeBatches.size != changeBatches.size ||
            cdfChangeBatches.map(_.baseTable).distinct.size != cdfChangeBatches.size ||
            !cdfChangeBatches.forall(batch => batch.hasBaseline && meta.sourceTables.contains(batch.baseTable))
          ) refused("feed_coverage")
          else if (
            checkedUnionAppends.isEmpty && !cdfChangeBatches.forall(batch =>
              cdfBatchVerdicts.get(batch.baseTable).exists(v => v == BatchVerdict.InsertOnly || v == BatchVerdict.Noop)
            )
          ) refused("feed_shape")
          else if (!(if (checkedUnionAppends.nonEmpty) cdfAppendAllowed else cdfAppendEligible)) refused("safety")
          else
            Try {
              val physical =
                meta.properties.getOrElse(SparkExpressionPrepass.RestoredInitialLoadProperty, meta.querySql)
              val query = profile.timeStep("cdf_union_analyze_query") {
                val bound =
                  if (AppendOnlyProjection.hasUnionAll(meta.querySql))
                    AppendOnlyProjection.analyzeWithResolvedSources(spark, physical, currentSourceRelations)
                  else None
                bound.foreach(_ => profile.appendStep("cdf_union_reuse_analysis", "", 0L))
                joinedCut.bind(bound.getOrElse(spark.sql(physical).queryExecution.analyzed))
              }
              val changed = cdfChangeBatches.map(_.baseTable).toSet
              val lookups = meta.sourceTables
                .filterNot(changed)
                .filter(source =>
                  MvCatalog
                    .lookupForRelation(spark, spark.sessionState.sqlParser.parseTableIdentifier(source))
                    .isDefined
                )
              if (
                MvDeterminism.varyingExpressions(query).nonEmpty ||
                query.exists(_.expressions.exists(_.exists(FullSourceSnapshot.changesWithoutCommit)))
              ) refused("varying_expression")
              else {
                val inputs = cdfChangeBatches.flatMap { batch =>
                  val source = batch.baseTable
                  val rows = projectionAppends(batch)(checkedUnionAppends.get(source) match {
                    case Some(proof) =>
                      currentSourceRelations
                        .get(source)
                        .flatMap(relation => DeltaTableVersion.deltaLogFromPlan(relation.queryExecution.analyzed))
                        .filter(log =>
                          log.dataPath.toString == proof.dataPath && log.update().metadata.id == proof.tableId
                        )
                        .flatMap(log => readCdfAppends(batch, log, proof.tableId))
                    case None =>
                      DeltaTableVersion
                        .deltaLogOption(spark, source)
                        .flatMap(log => readCdfAppends(batch, log, log.update().metadata.id))
                  })
                  rows.map(source -> _)
                }
                if (inputs.size != cdfChangeBatches.size) refused("feed_read")
                else
                  AppendOnlyProjection
                    .projectCdfUnionAppends(spark, query, meta.sourceTables, inputs.toMap, lookups)
                    .filter { rows =>
                      val target = spark.read.format("delta").load(meta.location).schema
                      rows.schema.fields.map(f => f.name -> f.dataType).toSeq ==
                        target.fields.map(f => f.name -> f.dataType).toSeq
                    }
                    .orElse(refused("query_shape_or_schema"))
              }
            }.getOrElse(refused("analysis"))
        } else None
      if (unionCdfAppend.isDefined) {
        if (checkedUnionAppends.nonEmpty) {
          val reused = checkedUnionAppends.keysIterator.count(appendLogs.contains)
          profile.appendStep(
            "direct_cdf_union_checked_appends",
            s"source_count=${checkedUnionAppends.size};reused_logs=$reused",
            0L
          )
        }
        return applyBoundedCdf(cdfChangeBatches, "direct_cdf_union_append", projectionAppend = true) {
          unionCdfAppend.get.write.format("delta").mode("append").save(meta.location)
        }
      }
      // An unsupported UNION shape keeps the normal replacement and compiler decisions.
      if (checkedUnionAppends.nonEmpty) {
        logCompilerEligibility()
        if (replaceBatch) return executeFull("replacement_or_unavailable_classifier")
      }

      lazy val strictDistinctUnion = requireCommittedCut && distinctUnion

      val unionGroups = meta.refreshType == RefreshTypeCode.GroupRecompute && !meta.queryHasJoin &&
        meta.querySql.toUpperCase(java.util.Locale.ROOT).contains("UNION")
      if (
        ((meta.refreshType == RefreshTypeCode.AggregateGroup && meta.usesBackingDataTable) ||
          (unionGroups && !meta.usesBackingDataTable && AppendOnlyProjection.hasUnionAll(meta.querySql))) &&
        !meta.queryHasJoin && !distinctPresence && !filteredBackingCascade && meta.lastVersion >= 0L &&
        spark.sparkContext.getConf.getBoolean(DistinctPresence.SignedProjectionEnabledKey, true) &&
        meta.querySql.toLowerCase(java.util.Locale.ROOT).contains("distinct") &&
        wrapperResets.isEmpty && cdfAppendAllowed &&
        changedInputs.nonEmpty && changedInputs.size == changeBatches.size &&
        changedInputs.keySet == meta.sourceTables.toSet && cdfChangeBatches.forall(_.hasBaseline)
      ) {
        val direct = profile.timeStep("cdf_distinct_analysis") {
          DistinctPresence.cdfWrite(
            spark,
            signedPlan,
            meta.sourceTables,
            meta,
            batchInsertOnly,
            changedRows,
            recordSmallGroup,
            keys => hashedKeyPredicate(keys)
          )
        }
        if (direct.nonEmpty) {
          if (strictDistinctUnion) requireWriterSettings()
          if (meta.usesBackingDataTable) profile.appendStep("counted_distinct_projection", "direct_cdf", 0L)
          return applyBoundedCdf(cdfChangeBatches, direct.get.step)(direct.get.run())
        }
      }
      lazy val unlockedInputs = {
        val locked = lockedUpstreams.map(dep => dep.deltaLogDataPath -> dep.deltaTableMetadataId).toSet
        meta.sourceTables.distinct
          .filterNot(resolvedCdf.contains)
          .map(s => s -> deltaPhysicalIdentity(spark, s).get)
          .filterNot { case (_, id) => locked.contains(id) }
      }

      def bindInput(source: String, id: (String, String)): BoundedLeftJoinFact = {
        val fact = BoundedLeftJoinFact.capture(
          spark,
          meta,
          viewNameStr,
          source,
          id,
          changedInputs.get(source),
          cdfBatchVerdicts.get(source),
          bindSnapshotFiles,
          projectionInputs.get(source),
          changedInputs.get(source).flatMap(preparedChanges)
        )
        if (fact.filesBound) profile.appendStep("pinned_snapshot_files", "", 0L)
        fact
      }

      if (
        meta.refreshType == RefreshTypeCode.WindowPartition && FeatureGate.runtimeEmptyDeltaSkipEnabled(spark) &&
        AppendOnlyProjection.hasUnionAll(meta.querySql) && !filteredBackingCascade &&
        meta.lastVersion >= 0L && cdfAppendAllowed && !staticSettingsChanged &&
        wrapperResets.isEmpty && changedInputs.nonEmpty &&
        changedInputs.size == changeBatches.size && cdfChangeBatches.forall(_.hasBaseline) &&
        profile.timeStep("window_empty_input_probe") {
          lazy val identities = unlockedInputs.toMap
          EmptyWindowInputs.unchanged(spark, meta, signedPlan, source => bindInput(source, identities(source)))
        }
      ) return applyBoundedCdf(cdfChangeBatches, "window_empty_input_skip") { () }

      // Prove the key directly on the query before compiling a separate
      // affected-row program for each occurrence of each UNION input.
      lazy val compiledUnion = groupRepairEnabled && AppendOnlyProjection.hasUnionAll(meta.querySql) &&
        wrapperResets.isEmpty && meta.properties.contains(SparkExpressionPrepass.RestoredInitialLoadProperty)
      // Only fully locked feeds may supply a repair without direct source pins.
      lazy val feedRepairAllowed = groupRepairEnabled && wrapperResets.isEmpty &&
        resolvedCdf.keySet == meta.sourceTables.toSet
      lazy val hasUnion     = AppendOnlyProjection.hasUnionAll(meta.querySql)
      val partitionedWindow = meta.refreshType == RefreshTypeCode.WindowPartition
      val strictCdf = meta.refreshPolicy == RefreshPolicy.IncrementalStrict &&
        propagation.requiresMvCdf && !propagation.requiresDmlInterception
      lazy val strictWindow = partitionedWindow && strictCdf && WindowPartitionKeys.partitioned(signedPlan)
      lazy val strictGroup  = strictCdf && joinedGroup
      lazy val batchTouchesOuterNullableSource = nullableInputs.nonEmpty && changeBatches.exists { batch =>
        nullableInputs.contains(batch.baseTable) || !meta.sourceTables.contains(batch.baseTable)
      }
      // A single equality can still read a joined lookup whose old key
      // cannot be found by probing its current matches.
      lazy val hasJoinedLookup = LeftJoinAffectedKeys.joinedLookup(originalAnalyzed)
      lazy val leftJoinKeysEnabled = spark.sparkContext.getConf.getBoolean(LeftJoinAffectedKeys.EnabledKey, false) &&
        (!requireCommittedCut || (layoutBatches.isEmpty && !hasJoinedLookup && changeBatches.forall { batch =>
          meta.sourceTables.contains(batch.baseTable) && nullableInputs.get(batch.baseTable).forall(_ == 1)
        }))
      lazy val strictLookup           = requireCommittedCut && batchTouchesOuterNullableSource && !leftJoinKeysEnabled
      lazy val projectedLayoutAllowed = strictLookup || (strictDistinctUnion && !filteredBackingCascade)

      // A composite lookup cannot use the native single-key repair. With
      // complete physical feeds we can consume the same verified cut here,
      // before materializing or compiling an unused change program.
      lazy val compositeLookup = strictLookup && !filteredBackingCascade && !hasJoinedLookup &&
        nullableInputs.values.forall(_ > 0) && changeBatches.exists(b =>
          nullableInputs.get(b.baseTable).exists(_ > 1)
        ) &&
        wrapperResets.isEmpty && policyChange.isEmpty &&
        cdfRebaselineReasons.isEmpty && !SparkTimeTravelSql.hasSnapshotPin(meta.querySql) &&
        meta.usesBackingDataTable && meta.properties.contains(SparkExpressionPrepass.RestoredInitialLoadProperty) &&
        spark.read.format("delta").load(meta.location).schema.fieldNames.contains("openivm_left_key")
      def applyScopedKeys(
          target: String,
          feeds: Map[String, DataFrame],
          strategy: Option[String] = None,
          joinedOwner: Set[String] = Set.empty
      ): Seq[Row] = {
        val kind = WindowPartitionKeys.kind(meta.refreshType)
        // Top-K limits the public view, not the keyed table the compiler maintains.
        def scopedTargetHasCdf =
          if (filteredBackingCascade)
            meta.backingViewSuffix.nonEmpty && meta.properties.contains(
              SparkExpressionPrepass.RestoredInitialLoadProperty
            ) &&
            CdfChangePropagation.tableHasCdf(spark, target)
          else targetHasCdf
        val writable =
          if (projectedLayoutAllowed)
            cleanCdfCut && ordinaryCdfState && layoutBatches.values.forall(_.projectedVersion.nonEmpty) &&
            scopedTargetHasCdf
          else cdfAppendAllowed && !filteredBackingCascade
        if (
          !writable || wrapperResets.nonEmpty || staticSettingsChanged ||
          spark.sessionState.conf.ignoreMissingFiles || spark.sessionState.conf.ignoreCorruptFiles ||
          replaceBatch || meta.lastVersion < 0L || changedInputs.isEmpty || changedInputs.size != changeBatches.size ||
          feeds.keySet != changedInputs.keySet ||
          !cdfChangeBatches.forall(b => b.hasBaseline && meta.sourceTables.contains(b.baseTable))
        ) {
          emitEnd("incremental_strict_rejected", meta.refreshTypeName, changeBatches.size)
          throw new IllegalStateException(s"INCREMENTAL STRICT requires a complete signed $kind input cut")
        }
        val query = if (meta.usesBackingDataTable) repairInitialLoad.getOrElse(signedPlan) else signedPlan
        val reason =
          if (strictGroup || strictDistinctUnion) "group_recompute_keys"
          else if (strictLookup) "left_join_affected_keys"
          else WindowPartitionKeys.Step
        try
          applyBoundedCdf(cdfChangeBatches, reason) {
            WindowPartitionKeys.refresh(
              spark,
              meta,
              viewNameStr,
              target,
              query,
              freshSchemas,
              resolvedCdf,
              changedInputs,
              feeds,
              layoutBatches,
              compositeLookup && layoutBatches.isEmpty && batchInsertOnly,
              profile,
              joinedOwner,
              aged = agedFeeds
            ) { (keys, rows, singleWriter) =>
              // A tuple of independent IN lists is a Cartesian superset, not the exact
              // keys used to select these rows. Keep composite or wide sets relational.
              val fields = keys.schema.fields
              val predicate =
                if (
                  fields.length == 1 && (fields.head.dataType == StringType || fields.head.dataType == DateType ||
                    fields.head.dataType == IntegerType || fields.head.dataType == LongType)
                )
                  boundedKeyPredicate(keys, fields, "")
                else None
              predicate match {
                case Some(filter) =>
                  profile.timeStep(strategy.getOrElse(s"${kind}_slice_replace")) {
                    overwriteKeySlice(rows, filter, stagedSingleWriter = singleWriter)
                  }
                case None =>
                  val step = strategy.fold(s"${kind}_slice_merge")(s => if (s == "union_rank_keys") s + "_merge" else s)
                  profile.timeStep(step) { WindowActiveKeys.replaceKeys(target, keys, rows) }
              }
            }
          }
        catch {
          case e: WindowPartitionKeys.Unproven =>
            decisionReason = Some(s"${kind}_scope_unproven")
            emitEnd("incremental_strict_rejected", meta.refreshTypeName, changeBatches.size)
            throw e
          // AUTO reads the same commit through the ordinary change feed checks, or recomputes the view.
          case e: WindowPartitionKeys.UnverifiedInput =>
            decisionReason = Some(WindowPartitionKeys.UnverifiedInputReason)
            emitEnd("incremental_strict_rejected", meta.refreshTypeName, changeBatches.size)
            throw new IllegalStateException(
              s"INCREMENTAL STRICT refuses a full refresh of ${sqlIdent(name)}: " +
                s"${WindowPartitionKeys.UnverifiedInputReason} (${e.getMessage}). ALTER MATERIALIZED VIEW " +
                s"${sqlIdent(name)} SET REFRESH POLICY AUTO lets the next refresh apply it; set INCREMENTAL STRICT " +
                "again afterwards. No source cursor or target rows were advanced.",
              e
            )
        }
      }

      // A layout boundary needs the registered public snapshot diff, not the physical CDF.
      if (layoutBatches.isEmpty && (strictDistinctUnion || compositeLookup)) {
        val feeds = changedInputs.keysIterator.map(s => s -> changedRows(s)).toMap
        return applyScopedKeys(sqlIdent(if (meta.usesBackingDataTable) dataTableId(name) else name), feeds)
      }

      // A rank or grouped lookup may read a direct fact alongside locked MVs.
      // Pin the fact and derive both the current rows and CDF at the same end version.
      lazy val singleDirectInput = groupRepairEnabled && wrapperResets.isEmpty && resolvedCdf.nonEmpty &&
        (meta.sourceTables.toSet -- resolvedCdf.keySet).size == 1
      val unionRank =
        partitionedWindow && !meta.usesBackingDataTable && hasUnion && (
          (!meta.queryHasJoin && (feedRepairAllowed || singleDirectInput)) ||
            (meta.queryHasJoin && groupRepairEnabled && wrapperResets.isEmpty && resolvedCdf.nonEmpty &&
              originalAnalyzed.exists(_.isInstanceOf[org.apache.spark.sql.catalyst.plans.logical.Union]))
        )
      // The physical projection includes any hidden grouping keys and counts.
      val unionGroup = unionGroups && feedRepairAllowed && (!meta.usesBackingDataTable ||
        meta.properties
          .get(SparkExpressionPrepass.RestoredInitialLoadProperty)
          .exists(AppendOnlyProjection.hasUnionAll))
      // A projected aggregate may store its grouping key under an alias in
      // the public output. Other projections carry the group and hidden state
      // in the restored physical query. Restrict both from signed CDF images.
      // Nested extrema can compile as GROUP_RECOMPUTE. Trace the outer key
      // through each grouping level on the same locked input.
      val groupedWinner = !meta.queryHasJoin && meta.sourceTables.size == 1 &&
        (meta.refreshType == RefreshTypeCode.AggregateGroup ||
          (meta.refreshType == RefreshTypeCode.GroupRecompute && meta.usesBackingDataTable && feedRepairAllowed)) &&
        groupRepairEnabled && wrapperResets.isEmpty && !hasUnion &&
        meta.properties.get(SparkExpressionPrepass.RestoredInitialLoadProperty).exists { sql =>
          val normalized = sql.toLowerCase(java.util.Locale.ROOT)
          normalized.contains("max_by") || (meta.usesBackingDataTable &&
            (normalized.contains("max(") || normalized.contains("min(")))
        }
      // With unchanged lookups only the fact's group keys can move. The
      // physical plan must still prove that a visible key reaches the feed.
      val groupedLookup = meta.refreshType == RefreshTypeCode.GroupRecompute && meta.usesBackingDataTable &&
        meta.queryHasJoin && !hasUnion && singleDirectInput && !changedInputs.keys.exists(resolvedCdf.contains) &&
        meta.properties.contains(SparkExpressionPrepass.RestoredInitialLoadProperty)
      val directRankedGroup = partitionedWindow && !meta.usesBackingDataTable && meta.queryHasJoin && !hasUnion &&
        singleDirectInput && changedInputs.keys.count(resolvedCdf.contains) <= 1 &&
        changedInputs.keys.exists(s => !resolvedCdf.contains(s)) &&
        originalAnalyzed.exists(_.isInstanceOf[org.apache.spark.sql.catalyst.plans.logical.Aggregate])
      // A dense cumulative grid has a compact representation independent of
      // optional grouped-projection repairs. Require a fully locked CDF cut.
      lazy val grid =
        if (
          partitionedWindow && !meta.usesBackingDataTable && meta.queryHasJoin && hasUnion &&
          !staticSettingsChanged && wrapperResets.isEmpty && cdfAppendAllowed && changedInputs.nonEmpty &&
          resolvedCdf.keySet == meta.sourceTables.toSet && signedPlan.exists(_.isInstanceOf[Generate])
        )
          CumulativeGridJoin.rewrite(
            org.apache.spark.sql.openivm.StreamingDatasetAccess.ofRows(spark, signedPlan),
            DeltaTableVersion.deltaLogOption(spark, meta.location).exists(_.update().metadata.partitionColumns.isEmpty)
          )
        else None
      val projectedUnion = meta.refreshType == RefreshTypeCode.SimpleProjection && !meta.queryHasJoin &&
        !meta.usesBackingDataTable && !batchInsertOnly && hasUnion && feedRepairAllowed
      val dateUnion = projectedUnion && originalAnalyzed.output.exists(_.dataType == DateType)
      val keyedFeed =
        (projectedUnion && !dateUnion) || grid.isDefined || directRankedGroup || groupedLookup || groupedWinner || unionGroup || unionRank || ((partitionedWindow || meta.refreshType == RefreshTypeCode.AggregateGroup) &&
          meta.queryHasJoin && !hasUnion && feedRepairAllowed &&
          (if (meta.usesBackingDataTable) meta.properties.contains(SparkExpressionPrepass.RestoredInitialLoadProperty)
           else
             partitionedWindow && originalAnalyzed.exists(
               _.isInstanceOf[org.apache.spark.sql.catalyst.plans.logical.Aggregate]
             )))
      val groupedWindow =
        meta.refreshType == RefreshTypeCode.WindowPartition && meta.usesBackingDataTable && compiledUnion
      val unionLookup = meta.refreshType == RefreshTypeCode.SimpleProjection && meta.queryHasJoin &&
        lockedUpstreams.isEmpty && compiledUnion
      if (
        ((meta.refreshType == RefreshTypeCode.GroupRecompute && !meta.usesBackingDataTable) || keyedFeed || groupedWindow || unionLookup || dateUnion) &&
        (groupRepairEnabled || grid.isDefined) && meta.lastVersion >= 0L && !filteredBackingCascade && cdfAppendAllowed &&
        changedInputs.nonEmpty && changedInputs.size == changeBatches.size &&
        cdfChangeBatches.forall(batch => batch.hasBaseline && meta.sourceTables.contains(batch.baseTable))
      ) {
        val groupTarget = sqlIdent(if (meta.usesBackingDataTable) dataTableId(name) else name)
        val strategy =
          if (grid.isDefined) "window_cumulative_grid"
          else if (groupedWinner) "group_winner_keys"
          else if (groupedLookup || (keyedFeed && meta.refreshType == RefreshTypeCode.AggregateGroup))
            "joined_aggregate_keys"
          else if (unionGroup) "union_group_keys"
          else if (unionRank) "union_rank_keys"
          else if (projectedUnion && !dateUnion) "union_projection_keys"
          else if (keyedFeed) "joined_window_keys"
          else if (groupedWindow) "group_window_affected_keys"
          else if (unionLookup) "union_lookup_affected_keys"
          else if (dateUnion) "union_date_affected_keys"
          else "group_projection_affected_keys"
        val repair = profile.timeStep(strategy + "_analysis") {
          val direct = () => unlockedInputs.map { case (source, id) => bindInput(source, id) }
          val plan =
            if (keyedFeed || groupedWindow || unionLookup || dateUnion)
              UnionRepairKeys.repair(
                spark,
                if ((keyedFeed && !meta.usesBackingDataTable) || dateUnion) signedPlan
                else repairInitialLoad.get,
                meta.sourceTables,
                changedInputs.keySet,
                if ((keyedFeed && feedRepairAllowed) || dateUnion) Nil else direct(),
                if (keyedFeed && collectJoin) lockedInputs
                else if (keyedFeed || dateUnion) resolvedCdf.map { case (s, r) => s -> r.rows }
                else Map.empty,
                changedRows,
                grid = grid.isDefined
              )
            else
              WindowActiveKeys.projectionGroup(
                spark,
                meta.querySql,
                meta.sourceTables,
                changedInputs.keySet,
                direct(),
                changedRows,
                () => profile.appendStep("group_projection_lookup_union", "", 0L),
                joinedCut.bind
              )
          plan.flatMap { case candidate @ (keys, rows) =>
            if (UnionRepairKeys.matches(keys, rows, spark.table(groupTarget).schema)) Right(candidate)
            else Left("target_schema")
          }
        }
        repair match {
          case Left(reason) => profile.appendStep(strategy + "_rejected", reason, 0L)
          // A filter on the result need not constrain the input to a window or aggregate.
          case Right((keys, _)) if (strictWindow && grid.isEmpty) || (groupedLookup && strictGroup) =>
            val feeds = changedInputs.keysIterator.map(s => s -> changedRows(s)).toMap
            val owner = if (strategy == "joined_window_keys") keys.columns.toSet else Set.empty[String]
            return applyScopedKeys(groupTarget, feeds, Some(strategy), owner)
          case Right((keys, candidate)) =>
            val oneArm = if (unionLookup) UnionKeyLookups.singleArm(candidate.queryExecution.analyzed) else None
            val shared =
              if (projectedUnion && !dateUnion && meta.sourceTables.size == 1)
                SharedProjectionUnion.shareReads(candidate)
              else None
            if (shared.nonEmpty) profile.appendStep("union_projection_single_scan", "", 0L)
            val current = oneArm
              .map { plan =>
                profile.appendStep("union_lookup_single_arm", "", 0L)
                org.apache.spark.sql.openivm.StreamingDatasetAccess.ofRows(spark, plan)
              }
              .orElse(shared)
              .getOrElse(grid.map(_.rows).getOrElse(candidate))
            if (!keyedFeed) profile.appendStep("group_projection_key_count", s"columns=${keys.columns.length}", 0L)
            val predicate = profile.timeStep(strategy + "_predicate") {
              val fields = keys.schema.fields
              // The lineage proof admits only lossless key types. The same hash on
              // both sides also bounds a mixed tuple. Prefer an existing date slice.
              if (grid.isDefined) hashedKeyPredicate(keys, keepDistinct = true)
              else if (keyedFeed && !unionRank && !fields.exists(_.dataType == DateType)) {
                val parent = for {
                  _      <- shared
                  batch  <- cdfChangeBatches.headOption
                  source <- resolvedCdf.get(batch.baseTable)
                  groups <- SharedProjectionUnion.replacementGroups(keys, batch, source)
                  filter <- hashedKeyPredicate(groups, keepDistinct = true)
                } yield {
                  profile.appendStep("union_projection_parent_groups", s"columns=${groups.columns.length}", 0L)
                  filter
                }
                parent.orElse(hashedKeyPredicate(keys)).orElse {
                  // If the row keys exceed the local budget, a projection onto
                  // all physical partition columns can still be small. Replace
                  // that same superset on both sides, including unchanged siblings.
                  val partitions = DeltaLog.forTable(spark, new Path(meta.location)).update().metadata.partitionColumns
                  val layout     = fields.filter(f => partitions.contains(f.name) && f.dataType == StringType)
                  if (layout.isEmpty || layout.length != partitions.size) None
                  else {
                    val groups = keys.select(layout.map(f => col(quoteCol(f.name))).toSeq: _*).distinct()
                    boundedKeyPredicate(groups, layout, "").map { result =>
                      profile.appendStep(strategy + "_partition_keys", "", 0L)
                      result
                    }
                  }
                }
              } else if (unionRank && fields.forall(_.dataType == StringType)) boundedKeyPredicate(keys, fields, "")
              else
                fields.find(_.dataType == DateType).flatMap { day =>
                  // Projecting a proved repair key onto the date gives a superset.
                  // Re-read that entire slice, including unchanged rows and duplicates.
                  val days = keys.select(col(quoteCol(day.name))).distinct()
                  boundedKeyPredicate(days, Array(day), "")
                }
            }
            predicate match {
              case Some(filter) =>
                return applyBoundedCdf(cdfChangeBatches, strategy) {
                  overwriteKeySlice(current, filter, grid.isDefined)
                }
              case None if dateUnion => () // Keep the standard signed projection program.
              case None              =>
                // Keep wide sets relational. The same changed keys restrict the
                // current input and drive one atomic delete/insert.
                return applyBoundedCdf(cdfChangeBatches, if (keyedFeed) strategy + "_merge" else strategy) {
                  WindowActiveKeys.replaceKeys(groupTarget, keys, UnionRepairKeys.restrict(current, keys))
                }
            }
        }
      }

      // Let a UNION reuse its parent's replacement groups before projecting every signed row.
      if (
        meta.refreshType == RefreshTypeCode.SimpleProjection && !meta.queryHasJoin &&
        !meta.usesBackingDataTable && !filteredBackingCascade && meta.sourceTables.size == 1 &&
        spark.sparkContext.getConf.getBoolean(AppendOnlyProjection.EnabledKey, true) &&
        cdfChangeBatches.size == 1 && changeBatches.size == 1 && cdfChangeBatches.head.hasBaseline &&
        !batchInsertOnly && cdfAppendAllowed && wrapperResets.isEmpty && meta.lastVersion >= 0L
      ) {
        val batch = cdfChangeBatches.head
        val signed = profile.timeStep("projection_cdf_analysis") {
          NetProjection.signedChanges(
            spark,
            signedPlan,
            batch.baseTable,
            meta.location,
            changedRows(batch.baseTable)
          )
        }
        if (signed.nonEmpty)
          return applyBoundedCdf(cdfChangeBatches, "projection_cdf_net") {
            def snapshot = for {
              input <- resolvedCdf.get(batch.baseTable)
              if input.version == batch.endVersionInclusive
              rows = LockedDeltaScan.bind(input)
              if rows ne input.rows
              current <- Try(
                AppendOnlyProjection.projectCdfAppends(spark, signedPlan, batch.baseTable, rows)
              ).toOption.flatten
            } yield {
              profile.appendStep("signed_projection_snapshot", "", 0L)
              current
            }
            CompactCdfWrite.priorState(signed.get, meta, provenTerminal) match {
              case Some(old) =>
                profile.timeStep("terminal_projection_fold") {
                  val next = NetProjection.replacement(old, signed.get, recordSmallGroup)
                  CompactCdfWrite.publishTerminal(next, meta, profile)
                }
              case None =>
                projectionOutput = projectionTarget
                NetProjection.write(
                  NetProjection.consolidateChanges(signed.get, recordSmallGroup),
                  sqlIdent(name),
                  meta.location,
                  preApplyVersion,
                  snapshot,
                  projectionOutput
                ) { (keys, size) =>
                  if (size > MaxHashedRepairKeys) None
                  else
                    hashedKeyPredicate(keys).map { filter =>
                      profile.appendStep("signed_projection_replace", "", 0L)
                      filter
                    }
                }
            }
          }
      }

      // The preserved key can be a hidden column or an unchanged fact column
      // in the public output. Prove its lineage before the one-commit repair.
      if (
        meta.refreshType == RefreshTypeCode.SimpleProjection && meta.queryHasJoin && !filteredBackingCascade &&
        leftJoinKeysEnabled &&
        spark.conf
          .getOption(NestedLeftJoinAffectedKeys.PhysicalKeysEnabled)
          .fold(spark.sparkContext.getConf.getBoolean(NestedLeftJoinAffectedKeys.PhysicalKeysEnabled, false))(
            _ == "true"
          ) &&
        policyChange.isEmpty && propagation.requiresMvCdf && !propagation.requiresDmlInterception &&
        preparedSourceAdvance.isEmpty && executionSnapshotPinsByQualified.isEmpty && layoutBatches.isEmpty &&
        cdfRebaselineReasons.isEmpty && !SparkTimeTravelSql.hasSnapshotPin(meta.querySql) &&
        cdfChangeBatches.nonEmpty && cdfChangeBatches.size == changeBatches.size &&
        cdfChangeBatches.map(_.baseTable).distinct.size == cdfChangeBatches.size &&
        cdfChangeBatches.forall(batch => batch.hasBaseline && meta.sourceTables.contains(batch.baseTable)) &&
        lockedUpstreams.nonEmpty && lockedUpstreams.size + 1 >= meta.sourceTables.distinct.size &&
        targetHasCdf
      ) {
        val views      = scala.collection.mutable.ArrayBuffer.empty[String]
        var cachedKeys = Option.empty[DataFrame]
        try {
          val repair = profile.timeStep("left_join_typed_repair_plan") {
            Try {
              val target = spark.read.format("delta").load(meta.location).schema
              val physical =
                if (target.fieldNames.contains("openivm_left_key"))
                  meta.properties.getOrElse(SparkExpressionPrepass.RestoredInitialLoadProperty, meta.querySql)
                else meta.querySql
              val query = profile.timeStep("left_join_typed_query_analysis") {
                // Both key discovery and the replacement scan the locked lookups.
                val inputs = currentSourceRelations ++ lockedInputs
                val bound  = AppendOnlyProjection.analyzeWithResolvedSources(spark, physical, inputs)
                bound.foreach(_ => profile.appendStep("left_join_typed_reuse_analysis", "", 0L))
                InlineCTE(alwaysInline = true)(
                  joinedCut.bind(bound.getOrElse(spark.sql(physical).queryExecution.analyzed))
                )
              }
              if (
                query.output.map(a => a.name -> a.dataType) != target.fields.toSeq.map(f => f.name -> f.dataType) ||
                MvDeterminism.varyingExpressions(query).nonEmpty ||
                query.exists(_.expressions.exists(_.exists(FullSourceSnapshot.changesWithoutCommit)))
              ) None
              else {
                val changed = changedInputs
                require(unlockedInputs.size <= 1)
                val fact = unlockedInputs.headOption.map { case (source, id) => bindInput(source, id) }
                val derived = NestedLeftJoinAffectedKeys.derive(
                  spark,
                  query,
                  meta.sourceTables,
                  changed.keySet,
                  lineage = None,
                  isCdf = true,
                  lookupRetractions = sourceDeltaShape.collect { case (s, DeltaShape.General) => s }.toSet,
                  typedReplacement = true,
                  directFact = fact,
                  prepareChangeViews = () =>
                    profile.timeStep("left_join_typed_register_changes") {
                      for ((source, batch) <- changed if !fact.exists(_.name == source)) {
                        views += StagingDeltaView.deltaViewName(source)
                        views += "_openivm_cdf_raw_" + source.split("\\.").last
                        propagation match {
                          case cdf: CdfChangePropagation =>
                            cdf.registerSourceDeltaWithCoverage(
                              spark,
                              source,
                              freshSchemas(source),
                              Seq(batch),
                              feedInput(source),
                              joinedCut.snapshots.get(source),
                              preparedChanges(batch)
                            )
                          case _ =>
                            propagation.registerSourceDeltaView(
                              spark,
                              source,
                              freshSchemas(source),
                              Seq(batch),
                              sourceRead.get(source)
                            )
                        }
                      }
                    },
                  appendOnlySources =
                    if (spark.sparkContext.getConf.getBoolean(AppendOnlyProjection.EnabledKey, true))
                      cdfBatchVerdicts.collect { case (source, BatchVerdict.InsertOnly) => source }.toSet
                    else Set.empty
                )
                if (fact.nonEmpty && derived.nonEmpty) profile.appendStep("left_join_pinned_fact", "", 0L)
                derived
              }
            }.recover { case NonFatal(error) =>
              logDebug("Retaining native SQL after typed left-join planning failed", error)
              None
            }.get
          }
          if (repair.isDefined) {
            val plan = repair.get
            plan.probeStep.foreach(step => profile.appendStep(step, "", 0L))
            val subset = plan.snapshot.flatMap { case (keys, current) =>
              profile.timeStep("left_join_group_predicate") {
                hashedKeyPredicate(keys).map(filter => current -> filter)
              }
            }
            if (subset.nonEmpty) {
              val (current, filter) = subset.get
              return applyBoundedCdf(cdfChangeBatches, "left_join_group_replace") {
                overwriteKeySlice(current, filter)
              }
            }
            // The MERGE below compares all stored and replacement rows of a key.
            // Run it only when the measured key groups bound that work.
            def cacheKeys(): Unit =
              if (plan.keys.storageLevel == org.apache.spark.storage.StorageLevel.NONE) {
                cachedKeys = Some(plan.keys.persist())
                profile.appendStep("left_join_typed_cache_keys", "", 0L)
              }
            val guardStart = System.nanoTime()
            val guard = Try {
              LeftJoinKeyedRepairGuard.evaluate(
                spark.read.format("delta").load(meta.location),
                plan.targetKey,
                plan.keys
              )(cacheKeys())
            }.recover { case NonFatal(error) =>
              logDebug("Retaining native SQL after the keyed left-join guard failed", error)
              LeftJoinKeyedRepairGuard.Decision(keyed = false, "unmeasured", -1L)
            }.get
            profile.appendStep(
              LeftJoinKeyedRepairGuard.StepName,
              guard.detail,
              (System.nanoTime() - guardStart) / 1000000L
            )
            if (guard.keyed) {
              if (plan.targetKey != "openivm_left_key") profile.appendStep("left_join_projected_fact_key", "", 0L)
              if (plan.appendedFacts) profile.appendStep("left_join_typed_append_facts", "", 0L)
              if (plan.membershipJoins > 0)
                profile.appendStep("left_join_distinct_membership", s"count=${plan.membershipJoins}", 0L)
              val rows     = plan.scopedRows.get
              val suffix   = UUID.randomUUID().toString.replace("-", "")
              val keysView = s"openivm_typed_left_keys_$suffix"
              val rowsView = s"openivm_typed_left_rows_$suffix"
              views ++= Seq(keysView, rowsView)
              // The DELETE markers and the scoped replacement read the same key bag.
              // Reuse it when deriving the keys involves more than one changed input.
              if (cdfChangeBatches.size > 1) cacheKeys()
              plan.keys.createOrReplaceTempView(keysView)
              rows.createOrReplaceTempView(rowsView)
              val marker    = quoteCol(s"openivm_insert_$suffix")
              val target    = s"delta.${quoteCol(meta.location)}"
              val columns   = rows.columns.toSeq.map(quoteCol)
              val select    = columns.mkString(", ")
              val targetKey = quoteCol(plan.targetKey)
              val tombstones = columns
                .map { column =>
                  if (column == targetKey) s"openivm_left_key AS $column" else s"NULL AS $column"
                }
                .mkString(", ")
              val values = columns.map(c => s"d.$c").mkString(", ")
              return applyBoundedCdf(cdfChangeBatches, "left_join_typed_keyed_replace") {
                spark
                  .sql(s"""MERGE INTO $target AS v USING (
                 |SELECT $tombstones, FALSE AS $marker FROM ${quoteCol(keysView)}
                 |UNION ALL SELECT $select, TRUE AS $marker FROM ${quoteCol(rowsView)}
                 |) AS d ON v.$targetKey <=> d.$targetKey AND NOT d.$marker
                 |WHEN MATCHED THEN DELETE
                 |WHEN NOT MATCHED AND d.$marker THEN INSERT ($select) VALUES ($values)""".stripMargin)
                  .collect()
              }
            }
          }
        } finally {
          try cachedKeys.foreach(_.unpersist())
          finally views.reverseIterator.foreach(spark.catalog.dropTempView)
        }
      }

      // A join projection may recompute its rows and write only those that differ
      // from the stored ones (RecomputeDiff) instead of running its program.
      lazy val recomputeDiffEligible =
        meta.refreshType == RefreshTypeCode.SimpleProjection && meta.queryHasJoin && canBindCdf &&
          meta.refreshPolicy != RefreshPolicy.IncrementalStrict &&
          !filteredBackingCascade && policyChange.isEmpty && propagation.requiresMvCdf &&
          !propagation.requiresDmlInterception && preparedSourceAdvance.isEmpty &&
          executionSnapshotPinsByQualified.isEmpty && layoutBatches.isEmpty && cdfRebaselineReasons.isEmpty &&
          !clocked && !SparkTimeTravelSql.hasSnapshotPin(meta.querySql) && cdfChangeBatches.nonEmpty &&
          cdfChangeBatches.size == changeBatches.size && meta.lastVersion >= 0L && targetHasCdf
      def recomputeDiffPlan(detail: String): Option[(DataFrame, StructType)] = {
        val target = spark.read.format("delta").load(meta.location).schema
        val physical =
          if (target.fieldNames.contains("openivm_left_key"))
            meta.properties.getOrElse(SparkExpressionPrepass.RestoredInitialLoadProperty, meta.querySql)
          else meta.querySql
        profile
          .timeStep("recompute_diff_analysis", detail) {
            Try {
              val plan = InlineCTE(alwaysInline = true)(analyzeForRepair(physical))
              RecomputeDiff.atCollectedCut(spark, meta, viewNameStr, plan, freshSchemas, resolvedCdf, changedInputs)
            }.toOption
          }
          .filter { plan =>
            plan.output.map(a => a.name -> a.dataType) == target.fields.toSeq.map(f => f.name -> f.dataType) &&
            RecomputeDiff.supports(target) && MvDeterminism.varyingExpressions(plan).isEmpty &&
            !plan.exists(_.expressions.exists(_.exists(FullSourceSnapshot.changesWithoutCommit)))
          }
          .map(plan => org.apache.spark.sql.openivm.StreamingDatasetAccess.ofRows(spark, plan) -> target)
      }
      // The diff's prior image and its MERGE must start from one proven target cut, and
      // publication must find only that MERGE after it. A retry proves the cut again.
      def writeRecomputeDiff(current: DataFrame, target: StructType): Unit = {
        val output  = new MvStateLag.ProjectionTarget(spark, name, meta)
        val prior   = spark.read.format("delta").option("versionAsOf", output.readVersion).load(meta.location)
        val changed = RecomputeDiff.changes(current, prior, target).persist()
        try {
          val (shrunk, appended) = RecomputeDiff.write(spark, meta.location, changed, target, Some(output))
          projectionOutput = Some(output)
          profile.appendStep("recompute_diff", s"shrunk_rows=$shrunk;appended_rows=$appended", 0L)
        } finally changed.unpersist()
      }
      // Each choice records its cost: the program's compile and run (or the estimate
      // that ruled it out), and the recompute's write. With both recorded, the next
      // refresh takes the cheaper one before compiling anything.
      val changedSourceCount = cdfChangeBatches.map(_.baseTable).distinct.size
      val programStartNs     = System.nanoTime()
      var programEstimateMs  = Option.empty[Long]
      var beforeMergeMs      = Option.empty[Long]
      var recomputeDiffMs    = Option.empty[Long]
      val measuredRecompute =
        if (recomputeDiffEligible)
          RecomputeDiff.measuredChoice(meta.properties, changedSourceCount).flatMap { case (program, recompute) =>
            recomputeDiffPlan(s"program_ms=$program;recompute_ms=$recompute;sources=$changedSourceCount")
          }
        else None
      if (measuredRecompute.isDefined) {
        val (current, target) = measuredRecompute.get
        return applyBoundedCdf(
          cdfChangeBatches,
          "recompute_diff_measured",
          recomputeDiffMs.map(ms => RecomputeDiff.RecomputeMsProperty -> ms.toString).toMap
        ) {
          val t0 = System.nanoTime()
          writeRecomputeDiff(current, target)
          recomputeDiffMs = Some((System.nanoTime() - t0) / 1000000L)
        }
      }

      // -----------------------------------------------------------------------
      // Incremental path — recompile, register source temp views, rewrite the
      // openivm-emitted multi-statement program, execute it.
      // -----------------------------------------------------------------------
      if (!expressionBridge.supportsNativeCompile && preparedSourceAdvance.isEmpty)
        return executeFull("runtime_compile_failed")
      val compileCacheEnabled = FeatureGate.compileClassificationCacheEnabled(spark)
      val compileCacheTier    = compiler.compileCacheTier(compileRequest)
      if (compileCacheEnabled)
        refreshProperties = MvMetadata.withCompileCacheGeneration(meta.properties, compiler.cacheGeneration)
      // Quantitative statistics are consumed by Spark's cost model. The native
      // compiler receives shape and constraint facts, so row counts do not
      // invalidate a reusable SQL program.
      lazy val refreshCostFacts = {
        val stats = SparkDeltaStatsService.forRefresh().workloadFactsFor(spark, meta.sourceTables, changeBatches)
        cacheTierFacts.copy(
          tableStats = stats.tableStats,
          columnStats = stats.columnStats,
          deltaStats = stats.deltaStats
        )
      }
      // The execution session is a fresh clone with its own temporary views.
      // Compile programs belong to the caller's session so they survive across refreshes.
      lazy val sessionCompiler = OpenIvmCompilers.session(compilerSession)
      val reuseInSession       = preparedSourceAdvance.isEmpty && refreshResolvedPins.isEmpty

      // Store the native program before rewriting it for this invocation's
      // Delta versions, temporary views, and output paths.
      val persisted =
        if (compileCacheEnabled)
          for {
            sql <- MvMetadata.cachedCompiledSql(refreshProperties, meta.sourceSchemaFingerprint, compileCacheTier)
            classification <- MvMetadata.cachedCompiledClassification(
              refreshProperties,
              meta.sourceSchemaFingerprint,
              compileCacheTier
            )
          } yield CompiledRefresh(
            refreshType = classification._1,
            refreshTypeName = classification._2,
            sql = sql,
            initialLoadSql = MvMetadata
              .cachedInitialLoadSql(refreshProperties, meta.sourceSchemaFingerprint, compileCacheTier)
              .getOrElse(""),
            planningViewAlias = compileRequest.planningViewAlias
          )
        else None
      // With the persisted cache enabled, its exact request tier is authoritative:
      // falling back to the session LRU on a persisted miss would mask invalidated
      // or legacy-tier entries and report a cache hit without migrating the key.
      val cached =
        persisted.orElse(
          if (reuseInSession && !compileCacheEnabled) sessionCompiler.cachedRefresh(compileRequest)
          else None
        )
      val compileCacheHit = cached.isDefined
      OpenIvmMetrics.recordCompileCache(compileCacheHit)
      val compiled =
        try
          profile.timeStep(
            "generate_refresh_sql.compile",
            s"compile_cache_hit=$compileCacheHit;compile_cache_tier=$compileCacheTier"
          ) {
            RefreshPerf.timePhase(
              refreshId,
              viewLabel,
              "compile",
              s"compile_cache_hit=$compileCacheHit compile_cache_tier=$compileCacheTier"
            ) {
              cached.getOrElse {
                val fresh = sessionCompiler.compiler.compile(compileRequest, profile.compilerTrace)
                if (reuseInSession) sessionCompiler.rememberRefresh(compileRequest, fresh)
                fresh
              }
            }
          }
        catch {
          case _: org.openivm.spark.compiler.OpenIvmCompileException
              if meta.refreshPolicy == RefreshPolicy.Incremental && preparedSourceAdvance.isEmpty =>
            return executeFull("runtime_compile_failed")
        }
      // Persist cache-generation invalidation even when the per-session LRU
      // supplied the program. Otherwise stale persisted entries survive a
      // successful refresh and the metadata continues advertising the old
      // compiler generation.
      if (
        (meta.refreshPolicy == RefreshPolicy.IncrementalStrict || meta.refreshPolicy == RefreshPolicy.Incremental) &&
        preparedSourceAdvance.isEmpty && (compiled.refreshType == RefreshTypeCode.FullRefresh || compiled.sql.trim.isEmpty)
      )
        return executeFull("runtime_incremental_program_unavailable")
      if (compileCacheEnabled && compiled.sql.nonEmpty && (cached.isEmpty || refreshProperties != meta.properties)) {
        val backfilled = refreshProperties ++
          MvMetadata.compiledProperties(
            meta.sourceSchemaFingerprint,
            compileCacheTier,
            compiled.sql,
            compiled.initialLoadSql,
            compiled.refreshType,
            compiled.refreshTypeName
          )
        try {
          MvCatalog.updateProperties(spark, name, backfilled)
          refreshProperties = backfilled
        } catch {
          case t: Throwable =>
            logWarning(
              s"[openivm-mv] refresh view='${sqlIdent(name)}' compile_cache_backfill_failed: " +
                s"${t.getClass.getName}: ${t.getMessage}"
            )
        }
      }
      if (profile.isActive && sqlLog.isActive) {
        compiled.nativeSql.foreach { nativeSql =>
          sqlLog.record(
            category = "compiler_program_native",
            stmtOrder = -3,
            attemptIdx = 0,
            stmtKind = "compiler_program",
            sql = nativeSql,
            durationMs = -1L,
            emitInsight = false
          )
        }
      }
      if (profile.isActive && sqlLog.isActive) {
        sqlLog.record(
          category = "compiler_program_normalized",
          stmtOrder = -2,
          attemptIdx = 0,
          stmtKind = "compiler_program",
          sql = compiled.sql,
          durationMs = -1L,
          emitInsight = false
        )
      }
      if (
        preparedSourceAdvance.nonEmpty &&
        (compiled.refreshType == RefreshTypeCode.FullRefresh ||
          !SparkRefreshRewriter.hasRealDelta(compiled.sql, compiled.maintenanceViewName(name.table)))
      )
        throw new IllegalStateException(
          s"Cannot advance source versions for ${sqlIdent(name)}: the current compile does not expose an " +
            "incremental signed-delta program; refusing to recompute the materialized-view output"
        )

      // Per-refresh view-delta path under a STABLE per-MV namespace
      // (`<warehouse>/_ivm/view_deltas/<safe-qualified-mv-name>/<txn-ts-uuid>`).
      // The path is uniquely named per refresh, but the parent directory is
      // shared across all of this MV's refreshes — so the Phase-7 orphan sweep
      // and the MV's DROP path can clean up the entire namespace at once.
      //
      // The fully-qualified MV name (db.table) is used (not just the short
      // name) so two MVs with the same short name in different databases
      // don't collide on disk.
      val warehouse     = spark.conf.get("spark.sql.warehouse.dir").stripSuffix("/")
      val safeMvName    = viewDeltaNamespace(meta.name)
      val viewDeltaPath = s"$warehouse/_ivm/view_deltas/$safeMvName/${java.util.UUID.randomUUID()}"
      preparedSourceAdvance.foreach(_.trackPath(viewDeltaPath))
      // Delta caches the log of every path it opens, with the latest snapshot and through it this
      // refresh's session. Paths named for one refresh are never opened by a later refresh of this
      // view, so their logs are dropped from that cache once this refresh no longer reads them.
      def forgetDeltaLog(pathStr: String): Unit =
        try DeltaLog.invalidateCache(spark, new Path(pathStr))
        catch { case NonFatal(_) => () }

      val byTable            = changeBatches.groupBy(_.baseTable)
      val tempViewShortNames = scala.collection.mutable.ArrayBuffer[String]()
      val registeredCdfDeltaViews =
        scala.collection.mutable.Map.empty[CdfChangeBatch, CdfChangePropagation.RegisteredDeltaView]
      var checkedWinners = Option.empty[SharedMaxByAggregateRule.CheckedWinners]

      val sourceSnapshotTempViews                        = scala.collection.mutable.ArrayBuffer[String]()
      var fusedScratchView: Option[String]               = None
      var fusedScratchRecordedForCascade: Boolean        = false
      var materializedWindowAffectedView: Option[String] = None
      var cascadeProducedChanges: Boolean                = true
      var exactStagedPublicCascade                       = false

      def releaseWindowAffectedKeys(): Unit = {
        materializedWindowAffectedView.foreach { affectedView =>
          try spark.catalog.uncacheTable(affectedView)
          catch { case _: Throwable => () }
          try spark.catalog.dropTempView(affectedView)
          catch { case _: Throwable => () }
        }
        materializedWindowAffectedView = None
      }

      CommandLocalState.withDmlBypass {
        try {
          // Register a delta temp view for every source table.  Tables that have
          // pending staging deltas get a real view; tables with no pending deltas
          // get an empty view so that multi-source compiled SQL (e.g. UNION DISTINCT
          // across two tables) can reference all delta views without a NOT_FOUND error.
          profile.timeStep("metadata_pre_sql", "phase=register_views") {
            RefreshPerf.timePhase(refreshId, viewLabel, "register_views") {
              for (qualTable <- meta.sourceTables) {
                val schema             = freshSchemas(qualTable)
                val tableBatches       = byTable.getOrElse(qualTable, Seq.empty)
                val t0                 = System.nanoTime()
                val sourceVersionBatch = tableBatches.collectFirst { case batch: SourceVersionChangeBatch => batch }
                val diagnosticSql = sourceVersionBatch
                  .map(SourceVersionDelta.buildBagDiffSql(_, schema))
                  .getOrElse(propagation.buildSourceDeltaViewSql(qualTable, schema, tableBatches))
                var registrationSucceeded = false
                try {
                  sourceVersionBatch match {
                    case Some(batch) =>
                      SourceVersionDelta.registerSourceDeltaView(
                        spark,
                        batch,
                        schema,
                        recordedRead.flatMap(_.get(qualTable))
                      )
                    case None =>
                      propagation match {
                        case _: CdfChangePropagation if layoutBatches.contains(qualTable) =>
                          val layout   = layoutBatches(qualTable)
                          val coverage = RefreshPolicyTransition.registerLayoutDelta(spark, layout, schema)
                          if (
                            projectedLayoutAllowed && tableBatches == Seq(
                              layout.batch
                            ) && layout.projectedVersion.nonEmpty
                          )
                            registeredCdfDeltaViews(layout.batch) = coverage
                        case cdf: CdfChangePropagation =>
                          val (_, coverage) = cdf.registerSourceDeltaWithCoverage(
                            spark,
                            qualTable,
                            schema,
                            tableBatches,
                            feedInput(qualTable),
                            inputCut.get(qualTable),
                            tableBatches.collectFirst { case b: CdfChangeBatch => b }.flatMap(preparedChanges)
                          )
                          if (partitionedWindow || strictGroup || projectedLayoutAllowed)
                            coverage.foreach(view => registeredCdfDeltaViews(view.batch) = view)
                        case _ =>
                          propagation.registerSourceDeltaView(
                            spark,
                            qualTable,
                            schema,
                            tableBatches,
                            sourceRead.get(qualTable)
                          )
                      }
                  }
                  registrationSucceeded = true
                } finally {
                  val ms = (System.nanoTime() - t0) / 1000000L
                  sqlLog.record(
                    category = "register_source_delta",
                    stmtOrder = qlogOrder.getAndIncrement(),
                    attemptIdx = 0,
                    stmtKind = "temp_view",
                    sql = diagnosticSql,
                    durationMs = ms,
                    succeeded = registrationSucceeded
                  )
                }
                tempViewShortNames += qualTable.split("\\.").last

                if (diagnosticsEnabled) {
                  val short = qualTable.split("\\.").last
                  try {
                    val counts = spark
                      .sql(s"""SELECT
                        |  COUNT(*) AS total,
                        |  COUNT(CASE WHEN `openivm_multiplicity` > 0 THEN 1 END) AS pos,
                        |  COUNT(CASE WHEN `openivm_multiplicity` < 0 THEN 1 END) AS neg
                        |FROM `openivm_delta_$short`""".stripMargin)
                      .head()
                    logInfo(
                      s"[openivm-mv-diag] refresh view='${sqlIdent(name)}' source_delta source='$qualTable' " +
                        s"deltas=${tableBatches.size} total=${counts.getLong(0)} " +
                        s"pos=${counts.getLong(1)} neg=${counts.getLong(2)}"
                    )
                  } catch {
                    case t: Throwable =>
                      logInfo(
                        s"[openivm-mv-diag] refresh view='${sqlIdent(name)}' source_delta source='$qualTable' " +
                          s"error='${t.getClass.getSimpleName}: ${t.getMessage}'"
                      )
                  }
                }
              }
            }
          }

          verifyProjectionBinding()
          def registeredFeeds = changedInputs.flatMap { case (s, b) =>
            registeredCdfDeltaViews
              .get(b)
              .filter(v => tempViewShortNames.count(short => v.name.equalsIgnoreCase(s"openivm_delta_$short")) == 1)
              .map(v => s -> spark.table(quoteCol(v.name)))
          }
          if (strictDistinctUnion) return applyScopedKeys(sqlIdent(name), registeredFeeds)

          if (FeatureGate.costModelEnabled(spark)) {
            val facts    = refreshCostFacts
            val estimate = RefreshCostModel.estimate(facts)
            val decision = RefreshIntelligence.decide(facts, estimate, runtimeDeltaSize = None)
            OpenIvmInsightEvents.refreshDecision(spark, refreshId, viewMeta, decision)
            val updated = refreshProperties + (MvMetadata.LastCostModelHintKey -> estimate.hint)
            try {
              MvCatalog.updateProperties(spark, name, updated)
              refreshProperties = updated
            } catch {
              case t: Throwable =>
                logWarning(
                  s"[openivm-mv] refresh view='${sqlIdent(name)}' refresh_intelligence_property_update_failed: " +
                    s"${t.getClass.getName}: ${t.getMessage}"
                )
            }
          }

          if (FeatureGate.runtimeEmptyDeltaSkipEnabled(spark)) {
            val projectedUnionUnchanged =
              if (
                spark.sparkContext.getConf.getBoolean(AppendOnlyProjection.UnionNetZeroEnabledKey, false) &&
                meta.refreshType == RefreshTypeCode.GroupRecompute && !meta.queryHasJoin && !batchInsertOnly &&
                propagation.requiresDmlInterception && preparedSourceAdvance.isEmpty && stateLag.isEmpty &&
                layoutBatches.isEmpty && executionSnapshotPinsByQualified.isEmpty && cdfRebaselineReasons.isEmpty &&
                changeBatches.forall {
                  case batch: StagingChangeBatch =>
                    batch.deltas.forall { delta =>
                      import StagingDelta.OpTypes._
                      delta.opType match {
                        case Insert | Delete | UpdateBefore | UpdateAfter | MvViewDelta => true
                        case _                                                          => false
                      }
                    }
                  case _ => false
                }
              ) profile.timeStep("union_projected_net_zero_probe") {
                AppendOnlyProjection.projectedUnionIsUnchanged(spark, meta.querySql, meta.sourceTables)
              }
              else None
            def anyDeltaRows: Boolean = {
              val useStageStats = propagation.requiresDmlInterception && preparedSourceAdvance.isEmpty &&
                layoutBatches.isEmpty && spark.sparkContext.getConf.getBoolean(
                  "spark.openivm.refresh.stagedRowPresence.enabled",
                  false
                )
              val unresolved = Vector.newBuilder[String]
              val knownPresent = useStageStats && meta.sourceTables.exists { qualTable =>
                StagingDeltaView.sourceHasRowsFromStats(spark, byTable.getOrElse(qualTable, Seq.empty)) match {
                  case Some(hasRows) =>
                    profile.appendStep("staged_delta_row_presence", s"source=$qualTable;has_rows=$hasRows", 0L)
                    hasRows
                  case None =>
                    unresolved += qualTable
                    false
                }
              }
              knownPresent || (if (useStageStats) unresolved.result() else meta.sourceTables).exists { qualTable =>
                profile.timeStep("source_delta_presence_scan", s"source=$qualTable") {
                  val deltaView = StagingDeltaView.deltaViewName(qualTable)
                  spark.sql(s"SELECT 1 FROM ${quoteCol(deltaView)} LIMIT 1").head(1).nonEmpty
                }
              }
            }
            val skipSignal = projectedUnionUnchanged match {
              case Some(true)  => Some("projected_union_net_zero")
              case Some(false) => None
              case None =>
                val hasRows = profile.timeStep("metadata_pre_sql", "phase=source_delta_presence") { anyDeltaRows }
                if (hasRows) None else Some("limit1_empty")
            }
            if (skipSignal.isDefined) {
              val signal = skipSignal.get
              profile.appendStep(
                "runtime_empty_delta_skip",
                s"sources=${meta.sourceTables.mkString(",")};signal=$signal",
                0L
              )
              RefreshPerf.emit(
                refreshId,
                viewLabel,
                "fast_path",
                s"outcome='runtime_empty_delta_skip' signal='$signal'"
              )
              val reason = if (signal == "limit1_empty") "all_source_delta_views_empty" else signal
              logInfo(
                s"[openivm-mv] refresh view='${sqlIdent(name)}' outcome='runtime_empty_delta_skip' reason='$reason'"
              )
              // Gate on pinned identity before consuming changes or publishing
              // any (source-advance) metadata for this no-MV-write skip.
              val unchangedVersion = verifySkippedCut()
              beginPinnedGuardBeforeMutation()
              // Mark the point past which this no-MV-write skip begins durable
              // publication (frozen-delta consume, source-advance metadata/version
              // publish, change-consume): a failure from here keeps the write-ahead
              // guard set, since an in-process advance rollback can no longer prove
              // a clean revert.
              preparedSourceAdvance.foreach(_.markFinalizeStarted())
              consumeFrozenSourceDeltas()
              preparedSourceAdvance match {
                case Some(advance) =>
                  MvCatalog.upsert(
                    spark,
                    advance.updatedMeta(meta.copy(properties = refreshProperties), unchangedVersion)
                  )
                  consumeRefreshChangesWithoutMvWrite(spark, viewNameStr, advance.consumedBatches)
                  advance.markCommitted()
                case None =>
                  publishSkippedCut(refreshProperties)
                  consumeRefreshChangesWithoutMvWrite(spark, viewNameStr, changeBatches)
                  repairQuietCursors()
              }
              profile.appendObservedSkip(
                "execute_refresh_sql_attempt",
                "work_class=refresh_sql_skipped;reason=runtime_empty_delta_skip;origin_class=unknown;credit_ns=0"
              )
              emitEnd("runtime_empty_delta_skip", meta.refreshTypeName, changeBatches.size)
              // Total successful completion of this pinned no-op skip: release this
              // operation's OWN write-ahead guard so the next operation proceeds.
              clearPinnedGuardOnSuccess()
              return Seq.empty
            }
          }

          // For AGGREGATE_HAVING the user-facing object is a Spark VIEW; the actual
          // Delta data lives in a sibling table that stores ALL groups (no HAVING
          // filter). Redirect MERGE/DELETE statements to the sibling table so a
          // group whose aggregate later crosses the threshold can be re-promoted
          // back into the HAVING-passing set incrementally.
          val mergeTargetId: TableIdentifier =
            if (meta.usesBackingDataTable) dataTableId(name) else name

          // The exact scalar value to retract must be pinned before any refresh SQL
          // mutates the target. Intercept mode needs an explicit signed cascade
          // table; CDF mode obtains the same pre/post images from Delta CDF.
          val simpleAggregateVersionBeforeRefresh: Option[Long] =
            if (
              propagation.requiresDmlInterception &&
              meta.refreshType == RefreshTypeCode.SimpleAggregate &&
              meta.emitsCascadeViewDelta &&
              downstreamSourceKeysForThisMv.nonEmpty
            )
              Some(
                profile.timeStep("pin_simple_aggregate_version", "source=delta_history") {
                  refreshStartHeads.latest(meta.location)
                }
              )
            else None

          // Native grouped-aggregate deltas are additive maintenance state, not
          // old/new public rows. A logical projection boundary needs actual row
          // changes from the backing table, just as CDF consumers receive.
          val publicAggregateVersionBeforeRefresh: Option[Long] =
            if (publicAggregateCascade) Some(refreshStartHeads.latest(meta.location))
            else None
          // A consumer of a filtered or limited public view sees only the rows the wrapper keeps, so
          // it needs the public diff instead of the backing table's maintenance delta.
          val publicWrapperVersionBeforeRefresh: Option[Long] =
            if (
              !distinctPresence && propagation.requiresDmlInterception && meta.emitsCascadeViewDelta && filteredBackingCascade &&
              downstreamSourceKeysForThisMv.nonEmpty
            )
              Some(refreshStartHeads.latest(meta.location))
            else None

          // Workload-aware insert-only fast path. For a SIMPLE_PROJECTION on the
          // recompute path (DELETE by openivm_left_key + recompute), when this batch
          // changes NO existing MV row, openivm's view-delta is purely net-new rows,
          // so the correct refresh is to INSERT the view-delta and SKIP the DELETE +
          // recompute tail — which otherwise deletes+recomputes the entire
          // LEFT-JOIN-key group (e.g. a whole `sk_company_id`) for a few appended
          // fact rows, a near-FULL recompute.
          //
          // "Changes no existing MV row" is proven by THREE conditions, checked at
          // the use site:
          //   (1) the view-delta has only nonnegative, non-NULL multiplicities (`!hasNonAppendRowsHere`)
          //       — an INNER-side DELETE/UPDATE retracts rows ⇒ negatives;
          //   (2) no changed source is on the NULL-producing side of an outer join
          //       (`!batchTouchesOuterNullableSource`) — an insert there re-affects
          //       existing rows (NULL→value) which openivm does NOT emit as a negative;
          //   (3) no source was overwritten/replaced (`!batchHasReplace`) — a REPLACE
          //       invalidates incremental semantics wholesale.
          // The classifier is consulted ONLY for (3); a MERGE/append commit (e.g. a
          // dimension MV refreshing) does not block the fast path, because the
          // view-delta sign (1) is the authoritative signal for the FACT.
          lazy val batchHasReplace: Boolean =
            hasReplacementBatch(changeBatches, cdfBatchVerdicts.values)

          val currentRelations = joinedCut.snapshots.keysIterator.map { source =>
            val view = s"openivm_source_snapshot_${source.split("\\.").last}"
            currentSourceRelations(source).createOrReplaceTempView(view)
            sourceSnapshotTempViews += view
            source -> quoteCol(view)
          }.toMap

          lazy val selectiveBroadcastTables: Seq[SparkRefreshRewriter.SelectiveBroadcastTable] =
            if (!FeatureGate.selectiveBroadcastEnabled(spark)) Seq.empty
            else {
              val key = "spark.sql.autoBroadcastJoinThreshold"
              val thresholdBytes = FeatureGate.adaptiveBroadcastThresholdBytes(
                spark.sparkContext.getConf,
                spark.conf.getOption(key).flatMap(v => scala.util.Try(v.toLong).toOption)
              )
              val stats = SparkDeltaStatsService.forRefresh()
              freshSchemas.keys.toSeq.flatMap { qualifiedName =>
                scala.util.Try(stats.statsFor(spark, qualifiedName)).toOption.flatMap { sourceStats =>
                  val sizeBytes = sourceStats.tableStats.sizeBytes
                  if (sizeBytes <= thresholdBytes)
                    Some(
                      SparkRefreshRewriter.SelectiveBroadcastTable(
                        shortName = currentRelations.getOrElse(qualifiedName, qualifiedName.split("\\.").last),
                        qualifiedName = qualifiedName,
                        sizeBytes = sizeBytes
                      )
                    )
                  else None
                }
              }
            }

          def refreshPostProcess(sql: String): String = {
            val translated = LptsSparkDialect.translate(compiled.restoreMaintenanceViewName(sql, name.table))
            val withSelectiveBroadcast =
              SparkRefreshRewriter.injectSelectiveBroadcastHints(translated, selectiveBroadcastTables)
            val processed =
              if (FeatureGate.scd2RangeAccelEnabled(spark))
                SparkRefreshRewriter.injectScd2RangeAcceleration(withSelectiveBroadcast)
              else
                withSelectiveBroadcast
            expressionBridge.markers.restore(processed)
          }

          val fkTermPruneEnabled = FeatureGate.fkTermPruneEnabled(spark)
          val rewriteConstraintFacts =
            if (fkTermPruneEnabled) constraintFacts
            else WorkloadConstraintFacts()

          // Even a preserved-only append reads the optional side. Verify the entire
          // staged cut before choosing a writer, then bind every unlocked scan to it.
          def lockedLookup(s: CdfCreateSnapshots.Source): Boolean =
            lockedUpstreams.exists(dep =>
              dep.deltaTableMetadataId == s.tableId &&
                dep.deltaLogDataPath == normalizeDeltaPath(new Path(s.dataPath))
            )
          val lookupCut =
            if (interceptProjection && preparedSourceAdvance.isEmpty && nullableInputs.nonEmpty) {
              WindowPartitionKeys.requireSettings(spark, meta, scopeQuery)
              val live = changeFeedSources.filterNot(executionSnapshotPinsByQualified.contains)
              val cut = PolicyBaselineLocks.withLocks(live) {
                val captured =
                  CdfCreateSnapshots.capture(spark, meta.sourceTables, freshSchemas, refreshResolvedPins, scopeQuery)
                val pending = propagation.collectChanges(spark, viewNameStr, live, sourceWatermarks)
                val covered = captured.sources.forall { s =>
                  s.tracked && (executionSnapshotPinsByQualified.contains(s.name) || lockedLookup(s) ||
                    StagingCatalog.ledger(spark, s.name).contains(SourceLedgerEntry(s.tableId, s.version)))
                }
                require(
                  covered && pending.groupBy(_.baseTable) == byTable,
                  "Staged lookup cut changed after collection; retry REFRESH"
                )
                captured
              }
              Some(cut)
            } else None
          val lookupRelations = lookupCut.toSeq
            .flatMap(_.sources)
            .collect {
              case s if !executionSnapshotPinsByQualified.contains(s.name) && !lockedLookup(s) =>
                val short = s.name.split("\\.").last
                val alias = s"openivm_source_snapshot_$short"
                CdfCreateSnapshots.readSnapshot(spark, s).createTempView(alias)
                sourceSnapshotTempViews += alias
                short -> alias
            }
            .toMap
          lookupCut.foreach(_.verify(spark))

          val rewrittenBase = profile.timeStep(
            "generate_refresh_sql.assembly",
            s"compiled_sql_bytes=${compiled.sql.length}"
          ) {
            RefreshPerf.timePhase(refreshId, viewLabel, "rewrite") {
              // Keep the compiler's signed old-state union for staged inputs. Substituting
              // VERSION AS OF would reopen history that Delta refuses solely for age.
              val stagedSources = agedFeeds.keysIterator.map(_.baseTable).toSet
              val snapshotVersions = sourceSnapshotWatermarks.collect {
                case (source, ChangeWatermark.DeltaVersion(version)) if !stagedSources(source) => source -> version
              }
              val snapshotRelations = (snapshotVersions ++ sourceSnapshotAdvanceOldVersions).flatMap {
                case (source, version) =>
                  if (executionSnapshotPinsByQualified.keys.exists(_.equalsIgnoreCase(source))) None
                  else if (joinedCut.snapshots.get(source).exists(_.version == version))
                    Some(source -> currentRelations(source))
                  else {
                    val relation = currentSourceRelations.get(source).orElse {
                      try Some(spark.table(source))
                      catch { case _: AnalysisException => None }
                    }
                    relation
                      .flatMap(MvProjectionSource.readProjection(spark, _, Map("versionAsOf" -> version.toString)))
                      .orElse(layoutBatches.get(source).flatMap(_.wrapped).map { upstream =>
                        val names = PublicOutputNames.of(upstream.properties)
                        RefreshPolicyTransition
                          .publicSnapshot(spark, upstream, spark.table(source).schema, names, version)
                      })
                      .map { snapshot =>
                        val prefix   = if (bindCurrent) "openivm_source_before" else "openivm_source_snapshot"
                        val tempName = s"${prefix}_${source.split("\\.").last}"
                        snapshot.createOrReplaceTempView(tempName)
                        sourceSnapshotTempViews += tempName
                        source -> quoteCol(tempName)
                      }
                      .orElse(joinedCut.snapshots.get(source).map { end =>
                        source -> s"delta.${quoteCol(end.deltaLog.dataPath.toString)} VERSION AS OF $version"
                      })
                  }
              }
              SparkRefreshRewriter.rewrite(
                compiledSql = compiled.sql,
                mvName = mergeTargetId,
                mvLocation = meta.location,
                viewLogicalName = compiled.maintenanceViewName(name.table),
                sourceTempViews = tempViewShortNames.map(n => n -> s"openivm_delta_$n").toMap,
                viewDeltaPath = viewDeltaPath,
                postProcess = refreshPostProcess,
                // Pass the user-facing column list for each source so the rewriter can
                // expand DuckDB-style `SELECT * EXCEPT (openivm_multiplicity, openivm_timestamp)`
                // into an explicit column list (Spark 3.5 does not support that syntax).
                sourceSchemas = freshSchemas.map { case (qual, schema) =>
                  qual.split("\\.").last -> schema.fieldNames.toSeq
                },
                deltaShape = sourceDeltaShape,
                semiJoinPruneEnabled = FeatureGate.semiJoinPruneEnabled(spark),
                fkTermPruneEnabled = fkTermPruneEnabled,
                fkRelations = rewriteConstraintFacts.fkRelations,
                // Pass the short → qualified source name map so the rewriter can
                // expand `memory.main.<short>` to the fully-qualified Spark name
                // when the user's view body referenced a Hive-qualified table.
                // Live-source refs would otherwise hit DELTA_TABLE_NOT_FOUND because
                // Spark would resolve `<short>` against the current_schema.
                sourceQualifiedNames = shortToQual ++ lookupRelations,
                // Re-apply snapshot pins to openivm's live-source reads. A normal
                // refresh uses the persisted user pin; source advancement uses
                // the supplied target pin and passes the old version separately
                // for old-state CTE reconstruction.
                sourceSnapshotPins = executionSnapshotPinsByQualified.map { case (qual, clause) =>
                  qual.split("\\.").last -> clause
                },
                // Verified Delta path per pinned source so every emitted pinned
                // read (new-state AND the ADVANCE old-state union) binds to
                // `delta.`<verifiedPath>` <clause>` instead of a rebindable alias.
                // Path is stable across ADVANCE; the clause/old-version above and
                // sourceSnapshotAdvanceOldVersions below carry the version.
                sourceSnapshotPinnedPaths = MvCommandHelper.pinnedPathByShort(refreshBinding),
                sourceSnapshotVersions = snapshotVersions,
                sourceSnapshotAdvanceOldVersions = sourceSnapshotAdvanceOldVersions,
                mvVersionBeforeRefresh = Some(preApplyVersion),
                sourceSnapshotRelations = snapshotRelations,
                sourceCurrentRelations = currentRelations,
                // Keep the signed old/new cascade recognizable so the CDF path can
                // replace it with the target's single Delta commit.
                reusePublishedSnapshotForCascade = propagation.requiresDmlInterception ||
                  meta.refreshType != RefreshTypeCode.WindowPartition ||
                  !FeatureGate.windowSinglePassReplaceEnabled(spark),
                lineageCapture =
                  if (profile.isActive)
                    Some(RewriteLineage.captureCompilerOutput(compiled.sql, compiled.nativeSql))
                  else None,
                lineagePostProcessRules =
                  if (profile.isActive)
                    Some(
                      Seq(
                        RewriteLineage.RewriteRule("lpts-spark-dialect", "1", RewriteLineage.Unknown),
                        RewriteLineage.RewriteRule("selective-broadcast-hints", "1", RewriteLineage.Unknown)
                      ) ++
                        (if (FeatureGate.scd2RangeAccelEnabled(spark))
                           Seq(RewriteLineage.RewriteRule("scd2-range-acceleration", "1", RewriteLineage.Unknown))
                         else Seq.empty) ++
                        Seq(RewriteLineage.RewriteRule("expression-marker-restore", "1", RewriteLineage.Unknown))
                    )
                  else None,
                caseSensitive = spark.sessionState.conf.caseSensitiveAnalysis,
                floatingColumns =
                  if (meta.refreshType == RefreshTypeCode.SimpleProjection)
                    SparkRefreshRewriter.floatingColumns(spark.table(sqlIdent(mergeTargetId)).schema)
                  else Set.empty
              )
            }
          }
          expressionBridge.markers.requireAllSeen(excludePublicationHaving =
            publishesHaving(meta.refreshType, meta.properties.contains("_ivm_having_pred"))
          )
          var literalPruneApplied = false
          val rewrittenPruned =
            if (FeatureGate.regularNtermLiteralPruneEnabled(spark)) {
              val pruning  = rewrittenBase.statements.map(SparkRefreshRewriter.planRegularNtermPruning)
              val requests = pruning.flatMap(_.requests).distinct
              val literals = collectRegularNtermLiteralKeys(spark, requests, freshSchemas)
              if (literals.nonEmpty) {
                logInfo(
                  s"[openivm-mv] refresh view='${sqlIdent(name)}' " +
                    s"outcome='regular_nterm_literal_prune' key_sets='${literals.size}'"
                )
                literalPruneApplied = true
                rewrittenBase.copy(statements = pruning.map(_.withLiteralKeys(literals)))
              } else rewrittenBase
            } else rewrittenBase
          // Recompute every changed group of a floating-point SUM or AVG from its source,
          // not only the NaN and infinite ones. Each such refresh rereads those groups' rows.
          val floatingRepair        = rewrittenPruned.statements.map(SparkRefreshRewriter.repairChangedFloatingGroups)
          val floatingRepairApplied = floatingRepair.exists(_.isDefined)
          val rewrittenLiteral =
            if (!floatingRepairApplied) rewrittenPruned
            else
              rewrittenPruned.copy(statements = rewrittenPruned.statements.zip(floatingRepair).map {
                case (statement, repair) => repair.getOrElse(statement)
              })
          lazy val groupedWindowRefresh =
            if (
              FeatureGate.groupedWindowStateEnabled(spark) && meta.refreshType == RefreshTypeCode.WindowPartition &&
              propagation.requiresMvCdf && !propagation.requiresDmlInterception && preparedSourceAdvance.isEmpty &&
              refreshResolvedPins.isEmpty && layoutBatches.isEmpty && cdfChangeBatches.size == changeBatches.size
            )
              profile.timeStep("window_grouped_prepare") {
                GroupedWindowStatePlan.load(spark, viewNameStr, meta, freshSchemas).flatMap { plan =>
                  val deltas = meta.sourceTables.map { source =>
                    source -> spark.table(quoteCol(StagingDeltaView.deltaViewName(source)))
                  }.toMap
                  plan.refresh(meta, cdfChangeBatches, deltas)
                }
              }
            else None
          // The native probe can contain only matching additions. Scope the replacement
          // by the complete preserved tuple before staging a coarser key or a full diff.
          lazy val leftJoinSource =
            SparkRefreshRewriter.leftJoinRepairSource(rewrittenLiteral.statements, viewDeltaPath)
          if ((strictWindow || strictGroup || strictLookup) && !rewrittenLiteral.hasRunningWindowProgram) {
            val statements = rewrittenLiteral.statements.map(SparkRefreshRewriter.stripExecutionMarker)
            val target     = sqlIdent(mergeTargetId)
            val needsScope =
              if (strictLookup) leftJoinSource.isDefined
              else if (strictGroup) {
                val stages = SparkRefreshRewriter.nativeRefreshSnapshots(statements)
                SparkRefreshRewriter.currentDiffStages(statements, name.table, stages).nonEmpty
              } else
                (statements.exists(isWholeWindowDeleteSql(_, mergeTargetId)) ||
                  WindowResultDiffProgram.affectedSnapshot(statements, name.table, target).nonEmpty) &&
                groupedWindowRefresh.isEmpty
            if (needsScope) return applyScopedKeys(target, registeredFeeds)
          }
          // A native result-diff window scope re-evaluates the whole query in each statement and
          // diffs the whole target; on Spark the whole-target program is strictly cheaper.
          val rewritten =
            if (
              meta.refreshType == RefreshTypeCode.WindowPartition && !rewrittenLiteral.hasRunningWindowProgram &&
              spark.sparkContext.getConf.getBoolean(WindowResultDiffWholeTargetKey, false)
            )
              WindowResultDiffProgram
                .wholeTarget(rewrittenLiteral.statements, name.table, MvCommandHelper.sqlIdent(mergeTargetId))
                .map { statements =>
                  profile.appendStep("window_result_diff_whole_target", s"statements=${statements.size}", 0L)
                  rewrittenLiteral.copy(statements = statements)
                }
                .getOrElse(rewrittenLiteral)
            else rewrittenLiteral

          // Resolved before the program writes: a definition that no longer analyzes
          // fails the refresh before it changes the view.
          val countMonoidCleanup: Option[String] =
            if (!distinctPresence && isCountMonoid(meta.refreshType) && !insertOnlyAggregate)
              countMonoidColumn(spark, mergeTargetId, scopeQuery)
            else None

          var preserveViewDeltaOnFailure = false
          def deletePathIfExists(pathStr: String): Unit = {
            try {
              val hadoopPath = new Path(pathStr)
              val fs         = hadoopPath.getFileSystem(spark.sessionState.newHadoopConf())
              if (fs.exists(hadoopPath)) fs.delete(hadoopPath, /* recursive = */ true)
            } catch { case _: Throwable => () }
            forgetDeltaLog(pathStr)
          }
          // A child must never collect a record whose staged data is gone. A failed refresh withdraws
          // the records it staged and leaves their location to reclamation, which keeps it until no
          // published state references it. If the withdrawal fails, the data stays for its records.
          def discardViewDelta(failure: Throwable): Unit =
            if (!preserveViewDeltaOnFailure) {
              val withdrawn =
                try Some(StagingCatalog.withdrawProducedBy(spark, Set(refreshId)))
                catch { case NonFatal(e) => failure.addSuppressed(e); None }
              if (withdrawn.exists(!_.contains(viewDeltaPath))) deletePathIfExists(viewDeltaPath)
            }

          // Pinned inputs need the compiler's path-bound replacement. Its key probe can
          // omit retractions, so publish the public row diff after the pin identity check.
          val keyedLookup        = lookupCut.nonEmpty && batchTouchesOuterNullableSource && leftJoinSource.nonEmpty
          val keyedLookupCascade = keyedLookup && meta.emitsCascadeViewDelta && !provenTerminal
          val joinedLookup       = keyedLookup && hasJoinedLookup
          val publicSnapshotCascadeVersion = publicWrapperVersionBeforeRefresh.orElse {
            if (keyedLookupCascade && preRefreshMvVersionForPinGuard >= 0L) Some(preRefreshMvVersionForPinGuard)
            else None
          }
          val signedLookupCascade = keyedLookupCascade && publicSnapshotCascadeVersion.isEmpty

          val recomputeSnapshotPaths = scala.collection.mutable.ArrayBuffer.empty[String]
          // A joined lookup can still fail its owner proof. Acquire its guard
          // immediately before the MERGEs, not before the proof.
          if (!joinedLookup) beginPinnedGuardBeforeMutation()
          preparedSourceAdvance.foreach(_.begin(spark, meta.copy(properties = refreshProperties)))

          // Snapshot companions write the cascade delta after target mutation, not before it.
          val leadingProjectionDelta =
            if (meta.refreshType == RefreshTypeCode.SimpleProjection)
              rewritten.statements.headOption.flatMap(stmt =>
                SparkRefreshRewriter
                  .extractViewDeltaCtasBody(SparkRefreshRewriter.stripExecutionMarker(stmt), viewDeltaPath)
              )
            else None
          val fuseEligible =
            (FeatureGate.fuseScratchEnabled(spark) || !propagation.requiresDmlInterception) &&
              preparedSourceAdvance.isEmpty
          // The fused path reads the analyzed delta SQL; analyzing it first also measures it.
          lazy val analyzedDelta: Option[(DataFrame, Long)] =
            if (fuseEligible) leadingProjectionDelta.flatMap { body =>
              val t0 = System.nanoTime()
              Try(spark.sql(body)).toOption.map(_ -> (System.nanoTime() - t0) / 1000000L)
            }
            else None
          lazy val recomputeDiff: Option[(DataFrame, StructType)] =
            if (recomputeDiffEligible)
              for {
                loadMs <- RecomputeDiff
                  .recorded(meta.properties, RecomputeDiff.LoadMsProperty)
                  .flatMap(ms => Try(ms.toLong).toOption)
                analysisMs <- analyzedDelta.map(_._2)
                if RecomputeDiff.worthwhile(analysisMs, loadMs)
                planned <- recomputeDiffPlan(s"analysis_ms=$analysisMs;load_ms=$loadMs")
              } yield {
                programEstimateMs = Some(
                  analysisMs * RecomputeDiff.PlanningPerAnalysis * RecomputeDiff.ProgramPerPlanning
                )
                planned
              }
            else None

          try {

            val directAggregateMerge: Option[String] =
              if (insertOnlyAggregate && rewritten.statements.size == 2)
                SparkRefreshRewriter.inlineViewDeltaCtasIntoMerge(
                  rewritten.statements.head,
                  rewritten.statements(1),
                  viewDeltaPath
                )
              else None

            // Log the rewritten SQL at DEBUG so cascade-related issues are
            // observable when -Dlog4j2.logger.org.openivm.spark.commands=DEBUG
            // is set, without polluting the default INFO output.
            rewritten.statements.zipWithIndex.foreach { case (stmt, i) =>
              val sql = SparkRefreshRewriter.stripExecutionMarker(stmt)
              val limit =
                try {
                  sys.env
                    .get("OPENIVM_LOG_SQL_LIMIT")
                    .orElse(sys.props.get("openivm.log.sql.limit"))
                    .map(_.toInt)
                    .getOrElse(4000)
                } catch { case _: Throwable => 4000 }
              logInfo(
                s"[openivm-mv] refresh view='${sqlIdent(name)}' stmt[$i]=" +
                  sql.replace('\n', ' ').take(limit)
              )
            }
            // Emits an `[openivm-perf] phase='stmt'` line with a kind classifier
            // plus elapsed_ms so a parser can attribute time to view-delta CTAS /
            // MERGE / DELETE / INSERT OVERWRITE / etc. Incremental data-apply
            // statements intentionally do NOT auto-retry here: a fresh retry must
            // re-read source watermarks, staging snapshots, and temp-view state
            // from the top of the command, never by replaying the same rewritten
            // statement in place after a sibling attempt may already have applied
            // the batch. The stmt_idx is monotonic across all statements executed
            // by this refresh (rewritten + any fallback + count-monoid cleanup).
            val stmtCounter = new java.util.concurrent.atomic.AtomicInteger(0)
            def advanceStmtCounterPast(stmtIdx: Int): Unit = {
              var done = false
              while (!done) {
                val current = stmtCounter.get()
                done = current > stmtIdx || stmtCounter.compareAndSet(current, stmtIdx + 1)
              }
            }
            def lineageDetail(
                sourceIndex: Option[Int],
                executed: String,
                dispatchRule: String = "strip-execution-marker@1",
                digestKind: String = "sql_utf8",
                extraRules: Seq[String] = Nil
            ): String =
              sourceIndex
                .flatMap { index =>
                  rewritten.lineage.flatMap { lineage =>
                    lineage.outputs.lift(index).map { source =>
                      val pipeline = source.additionalRewriteRules.map(rule => s"${rule.name}@${rule.version}") ++
                        (if (literalPruneApplied) Seq("regular-nterm-literal-prune@1") else Seq.empty) ++
                        (if (floatingRepair.lift(index).exists(_.isDefined)) Seq("floating-sum-repair-scope@1")
                         else Seq.empty) ++
                        Seq(dispatchRule) ++ extraRules
                      s";compiler_program_digest=${lineage.compilerProgramDigest};" +
                        s"compiler_program_digest_kind=${lineage.compilerProgramDigestKind};" +
                        s"normalized_program_digest=${lineage.normalizedProgramDigest};" +
                        "source_ordinal_basis=zero_based_compiler_program_split;" +
                        "source_digest_basis=split_statement_utf8_without_delimiter;" +
                        s"source_ordinal=${source.sourceOrdinal};source_digest=${source.sourceStatementDigest};" +
                        s"rewrite_rule=${source.rewriteRuleName};rewrite_version=${source.rewriteRuleVersion};" +
                        s"rewrite_pipeline=${pipeline.mkString(",")};executed_digest_kind=$digestKind;" +
                        s"executed_digest=${RewriteLineage.sha256Utf8(executed)}"
                    }
                  }
                }
                .getOrElse("")

            def fusedAggregateLineageDetail(indices: Seq[Int], executed: String): String =
              rewritten.lineage
                .flatMap { lineage =>
                  val outputs = indices.flatMap(index => lineage.outputs.lift(index).toSeq)
                  if (
                    outputs.size != indices.size || outputs.isEmpty ||
                    outputs.exists(_.additionalRewriteRules != outputs.head.additionalRewriteRules)
                  ) None
                  else {
                    val rules = outputs.map(out => s"${out.rewriteRuleName}@${out.rewriteRuleVersion}")
                    val pipeline = outputs.head.additionalRewriteRules.map(rule => s"${rule.name}@${rule.version}") ++
                      (if (literalPruneApplied) Seq("regular-nterm-literal-prune@1") else Seq.empty) ++
                      Seq("inline-view-delta-ctas-into-merge@1")
                    Some(
                      s";compiler_program_digest=${lineage.compilerProgramDigest};" +
                        s"compiler_program_digest_kind=${lineage.compilerProgramDigestKind};" +
                        s"normalized_program_digest=${lineage.normalizedProgramDigest};" +
                        "source_ordinal_basis=zero_based_compiler_program_split;" +
                        "source_digest_basis=split_statement_utf8_without_delimiter;" +
                        s"source_output_indices=${indices.mkString(",")};" +
                        s"source_ordinals=${outputs.map(_.sourceOrdinal).mkString(",")};" +
                        s"source_digests=${outputs.map(_.sourceStatementDigest).mkString(",")};" +
                        s"source_rewrite_rules=${rules.mkString(",")};rewrite_pipeline=${pipeline.mkString(",")};" +
                        s"executed_digest_kind=sql_utf8;executed_digest=${RewriteLineage.sha256Utf8(executed)}"
                    )
                  }
                }
                .getOrElse("")

            def ownsScratchPath(path: String): Boolean =
              path == viewDeltaPath || rewritten.aggregateInputPath.contains(path) || recomputeSnapshotPaths.contains(
                path
              )
            val bareNullProjection = "(?i)(?:\\bSELECT\\s+|,\\s*)NULL\\s*(?=,|AS\\b|FROM\\b)".r
            lazy val targetStageTypes = spark
              .table(sqlIdent(mergeTargetId))
              .schema
              .fields
              .map { field =>
                field.name -> field.dataType
              }
              .toMap
            // A scalar aggregate can leave derived outputs blank in its raw stage. The
            // signed old/new rows appended later carry the backing table's actual types.
            def typeScalarDeltaStage(sql: String): Option[String] = {
              if (meta.refreshType != RefreshTypeCode.SimpleAggregate) return None
              SparkRefreshRewriter
                .extractViewDeltaCtasBody(sql, viewDeltaPath)
                .filter(body => bareNullProjection.findFirstIn(body).nonEmpty)
                .flatMap { body =>
                  val fields = spark.sql(body).schema.fields
                  val casts = fields.collect {
                    case field if field.dataType == NullType && targetStageTypes.contains(field.name) =>
                      field.name -> targetStageTypes(field.name)
                  }.toMap
                  if (casts.isEmpty) None
                  else {
                    val projection = fields
                      .map { field =>
                        val col = quoteCol(field.name)
                        casts.get(field.name).fold(col)(tpe => s"CAST($col AS ${tpe.sql}) AS $col")
                      }
                      .mkString(", ")
                    val prefix = SparkRefreshRewriter.stripExecutionMarker(sql).trim.stripSuffix(body)
                    Some(s"${prefix}SELECT $projection FROM ($body) openivm_typed_delta")
                  }
                }
            }
            def executeSqlAt(
                sql: String,
                stmtIdx: Int,
                sourceIndex: Option[Int] = None,
                fusedAggregateSources: Seq[Int] = Seq.empty,
                sourceDispatchRule: String = "strip-execution-marker@1"
            ): Unit = {
              def run(): Unit = {
                executeSqlRowsAt(sql, stmtIdx, sourceIndex, fusedAggregateSources, sourceDispatchRule)
                ()
              }
              // The projection program also creates a signed scratch table and
              // a temporary net view. Neither is a target transaction.
              projectionOutput match {
                case Some(output) if SparkRefreshRewriter.isMergeStatement(sql) || sql.startsWith("INSERT INTO ") =>
                  output.write(run())
                case _ => run()
              }
            }
            def executeSqlRowsAt(
                plannedSql: String,
                stmtIdx: Int,
                sourceIndex: Option[Int] = None,
                fusedAggregateSources: Seq[Int] = Seq.empty,
                sourceDispatchRule: String = "strip-execution-marker@1"
            ): Array[Row] = {
              val typedSql = typeScalarDeltaStage(plannedSql)
              val stageSql = typedSql.getOrElse(plannedSql)
              val mappedSql = SparkRefreshRewriter.scratchDeltaCtasWithColumnMapping(
                stageSql,
                ownsScratchPath,
                scratchColumnMapping
              )
              val sql = mappedSql.getOrElse(stageSql)
              advanceStmtCounterPast(stmtIdx)
              val kind   = RefreshPerf.classify(sql, viewDeltaPath)
              val origin = "origin_class=unknown;credit_reason=unverified_mixed_interval"
              val lineage =
                if (fusedAggregateSources.nonEmpty) fusedAggregateLineageDetail(fusedAggregateSources, sql)
                else {
                  val stageRules = typedSql.toSeq.map(_ => "scalar-delta-placeholder-types@1") ++
                    mappedSql.toSeq.map(_ => "delta-stage-column-mapping@1")
                  lineageDetail(sourceIndex, sql, sourceDispatchRule, extraRules = stageRules)
                }
              val sqlBytes = sql.length
              val qOrder   = qlogOrder.getAndIncrement()
              val traceAction =
                if (
                  spark.sparkContext.getConf.getBoolean(
                    org.openivm.spark.telemetry.BoundedTelemetryQueue.EnabledKey,
                    false
                  )
                )
                  Some(s"$refreshId/$qOrder/0/statement")
                else None
              profile.timeStep(
                "execute_refresh_sql_stmt",
                s"statement=${stmtIdx + 1};bytes=$sqlBytes;stmt_kind=$kind"
              ) {
                RefreshPerf.timeStmt(refreshId, viewLabel, stmtIdx, kind) {
                  val t0 = System.nanoTime()
                  try {
                    val (df, r) = profile.timeObservedStep(
                      "execute_refresh_sql_attempt",
                      s"statement=${stmtIdx + 1};query_log_order=$qOrder;attempt=0;stmt_kind=$kind;" +
                        s"work_class=incremental_sql;segment=statement;action_id=$qOrder:0:statement;" +
                        s"$origin;credit_ns=0$lineage"
                    ) {
                      val result = profile.timeObservedStep("spark_sql", s"query_log_order=$qOrder;attempt=0") {
                        GeneratedActionOwnership.withTrace(spark, traceAction, "sql")(
                          TempViewSql.execute(spark, refreshStartHeads.bind(sql))
                        )
                      }
                      val rows = profile.timeObservedStep("spark_collect", s"query_log_order=$qOrder;attempt=0") {
                        GeneratedActionOwnership.withTrace(spark, traceAction, "collect")(result.collect())
                      }
                      result -> rows
                    }
                    recordPlanMetrics(df, kind)
                    val ms = (System.nanoTime() - t0) / 1000000L
                    sqlLog.recordExecutedStatement(sql, Some(kind -> ms))
                    sqlLog.record("rewritten_stmt", qOrder, 0, kind, sql, ms)
                    if (sqlLog.isActive && FeatureGate.explainCaptureEnabled(spark)) {
                      try
                        sqlLog.record(
                          "explain_formatted",
                          qOrder,
                          0,
                          kind,
                          df.queryExecution.explainString(org.apache.spark.sql.execution.FormattedMode),
                          0L
                        )
                      catch { case _: Throwable => () }
                    }
                    r
                  } catch {
                    case t: Throwable =>
                      val ms = (System.nanoTime() - t0) / 1000000L
                      sqlLog.record("rewritten_stmt", qOrder, 0, kind, sql, ms, succeeded = false)
                      throw t
                  }
                }
              }
            }
            def executeSql(sql: String): Unit = {
              val idx = stmtCounter.getAndIncrement()
              executeSqlAt(sql, idx)
            }
            def executeCdfWindowWrite(sql: String, idx: Int): Unit = {
              val key      = DeltaCommitClassifier.CommitUserMetadataKey
              val previous = spark.conf.getOption(key)
              spark.conf.set(key, DeltaCommitClassifier.tagged(spark, DeltaCommitClassifier.WindowCdfCommit))
              try executeSqlAt(sql, idx)
              finally
                previous match {
                  case Some(value) => spark.conf.set(key, value)
                  case None        => spark.conf.unset(key)
                }
            }
            def logSkippedStmt(stmtIdx: Int, kind: String): Unit = {
              advanceStmtCounterPast(stmtIdx)
              RefreshPerf.logStmt(refreshId, viewLabel, stmtIdx, kind, 0L)
              profile.appendStep(
                "execute_refresh_sql_stmt",
                s"statement=${stmtIdx + 1};stmt_kind=$kind",
                0L
              )
              profile.appendObservedSkip(
                "execute_refresh_sql_attempt",
                s"statement=${stmtIdx + 1};stmt_kind=$kind;work_class=incremental_sql;segment=statement;" +
                  "origin_class=unknown;credit_ns=0"
              )
            }

            val appendOnlyProjection =
              if (
                spark.sparkContext.getConf.getBoolean(AppendOnlyProjection.EnabledKey, true) &&
                meta.refreshType == RefreshTypeCode.SimpleProjection && !meta.usesBackingDataTable &&
                meta.sourceTables.size == 1 && changeBatches.size == 1 && batchInsertOnly &&
                preparedSourceAdvance.isEmpty && stateLag.isEmpty && layoutBatches.isEmpty &&
                executionSnapshotPinsByQualified.isEmpty && !SparkTimeTravelSql.hasSnapshotPin(meta.querySql) &&
                cdfRebaselineReasons.isEmpty && cdfChangeBatches.forall(_.hasBaseline)
              )
                AppendOnlyProjection.project(spark, meta.querySql, meta.sourceTables.head).filter { projection =>
                  val target = spark.table(sqlIdent(mergeTargetId)).schema
                  projection.schema.fields.map(f => f.name -> f.dataType).toSeq ==
                    target.fields.map(f => f.name -> f.dataType).toSeq
                }
              else None
            val appendDistinctUnion =
              if (
                meta.refreshType == RefreshTypeCode.GroupRecompute && !meta.queryHasJoin &&
                spark.sparkContext.getConf.getBoolean(AppendOnlyProjection.DistinctUnionEnabledKey, false) &&
                propagation.requiresDmlInterception && preparedSourceAdvance.isEmpty &&
                stateLag.isEmpty && layoutBatches.isEmpty && executionSnapshotPinsByQualified.isEmpty
              ) {
                val signedInputs =
                  if (
                    !batchInsertOnly &&
                    spark.sparkContext.getConf.getBoolean(AppendOnlyProjection.SignedUnionEnabledKey, false)
                  )
                    AppendOnlyProjection.signedUnionInputs(changeBatches)
                  else Seq.empty
                if (!batchInsertOnly && signedInputs.isEmpty) None
                else
                  for {
                    query <- SparkRefreshRewriter.distinctGroupSnapshot(rewritten.statements, name.table)
                    rows <- AppendOnlyProjection.distinctUnion(
                      spark,
                      meta.querySql,
                      query,
                      meta.sourceTables,
                      spark.table(sqlIdent(mergeTargetId))
                    )
                    if batchInsertOnly || profile.timeStep("append_signed_distinct_union_probe") {
                      AppendOnlyProjection.signedUnionIsAppendOnly(spark, signedInputs)
                    }
                  } yield rows
              } else None
            val appendRows          = appendOnlyProjection.orElse(appendDistinctUnion)
            var stagedInsertOnly    = false
            var appliedCountCleanup = false

            val countedDistinctWrites =
              if (
                !distinctPresence && meta.refreshType == RefreshTypeCode.AggregateGroup &&
                spark.sparkContext.getConf.getBoolean("spark.openivm.refresh.countedDistinctWrites.enabled", false) &&
                preparedSourceAdvance.isEmpty && stateLag.isEmpty && layoutBatches.isEmpty &&
                executionSnapshotPinsByQualified.isEmpty
              ) SparkRefreshRewriter.countedDistinctWrites(rewritten.statements, mergeTargetId, viewDeltaPath)
              else None
            val cdfCountedAggregate = propagation.requiresMvCdf && meta.refreshType == RefreshTypeCode.AggregateGroup
            val countedProjection =
              if (
                !filteredBackingCascade && preparedSourceAdvance.isEmpty &&
                stateLag.isEmpty && layoutBatches.isEmpty && executionSnapshotPinsByQualified.isEmpty &&
                spark.sparkContext.getConf.getBoolean(DistinctPresence.SignedProjectionEnabledKey, true) && (
                  (propagation.requiresDmlInterception && changeBatches.forall(_.isInstanceOf[StagingChangeBatch])) ||
                    (propagation.requiresMvCdf &&
                      (meta.refreshType == RefreshTypeCode.GroupRecompute || cdfCountedAggregate) &&
                      cdfChangeBatches.size == changeBatches.size && cdfRebaselineReasons.isEmpty &&
                      CdfChangePropagation.tableHasCdf(spark, sqlIdent(mergeTargetId)))
                )
              ) {
                val recomputeSnapshot =
                  if (meta.refreshType == RefreshTypeCode.GroupRecompute)
                    SparkRefreshRewriter.distinctGroupSnapshot(rewritten.statements, name.table)
                  else None
                // For CDF, the aggregate DISTINCT layout stores exact counts and the
                // target commit itself supplies public changes to downstream views.
                if (countedDistinctWrites.isDefined || recomputeSnapshot.isDefined || cdfCountedAggregate)
                  DistinctPresence.countChanges(
                    spark,
                    meta.querySql,
                    meta.sourceTables,
                    spark.table(sqlIdent(mergeTargetId)),
                    recomputeSnapshot
                  )
                else None
              } else None

            def terminalCurrentDiffMerge(): Option[(String, Seq[String], Option[DataFrame])] =
              if (
                groupSnapshotMergeEnabled && (cdfCurrentDiffMerge || (propagation.requiresDmlInterception && unconsumedCascade))
              ) {
                SparkRefreshRewriter
                  .terminalCurrentDiff(rewritten.statements, mergeTargetId, name.table, meta.location, meta.lastVersion)
                  .flatMap { case (snapshot, keys, affected) =>
                    val frame   = spark.sql(snapshot.body)
                    val current = frame.queryExecution.optimizedPlan
                    val target  = spark.table(sqlIdent(mergeTargetId)).schema.fields.toSeq
                    val fields  = current.output.map(a => a.name -> a.dataType)
                    val keySet  = current.output.filter(a => keys.contains(a.name))
                    val unique  = current.distinctKeys.exists(_.forall(k => keySet.exists(_.semanticEquals(k))))
                    if (
                      keySet.size != keys.size || !keySet
                        .forall(a => CdfNetChangeGrouping.lossless(a.dataType)) ||
                      fields != target.map(f => f.name -> f.dataType) ||
                      !target.forall(f => CdfNetChangeGrouping.supports(f.dataType)) ||
                      DeltaTableVersion.requireLatest(spark, meta.location) != meta.lastVersion
                    ) None
                    else if (!unique && cdfCurrentDiffMerge) {
                      val predicate = keys
                        .map { key =>
                          val column = quoteCol(key)
                          s"n.$column <=> a.$column"
                        }
                        .mkString(" AND ")
                      val replacement = s"SELECT n.* FROM ${quoteCol(snapshot.name)} n LEFT SEMI JOIN " +
                        s"${quoteCol(affected)} a ON $predicate"
                      val schema = StructType(target)
                      Try(
                        WindowActiveKeys.keyedReplaceMerge(
                          sqlIdent(mergeTargetId),
                          schema,
                          schema,
                          replacement,
                          affected,
                          keys
                        )
                      ).toOption.map { merge =>
                        val reduced =
                          if (snapshot.body.toUpperCase(java.util.Locale.ROOT).contains("ANTI JOIN"))
                            Try(GroupRecomputeAntiJoin(frame)).toOption.flatten
                          else None
                        (merge, Seq(snapshot.name, affected), reduced)
                      }
                    } else if (unique) {
                      val condition = keys
                        .map { key =>
                          val name = quoteCol(key)
                          s"v.$name <=> d.$name"
                        }
                        .mkString(" AND ")
                      val changed = target
                        .filterNot(f => keys.contains(f.name))
                        .map { field =>
                          val name = quoteCol(field.name)
                          val same = s"NOT (v.$name <=> d.$name)"
                          if (field.dataType == DoubleType || field.dataType == FloatType)
                            // Equality hides NaN payloads and signed zeros. Refresh these values too.
                            s"$same OR (v.$name = 0 AND d.$name = 0) OR (isnan(v.$name) AND isnan(d.$name))"
                          else same
                        }
                        .mkString(" OR ")
                      val update = if (changed.isEmpty) "" else s"WHEN MATCHED AND ($changed) THEN UPDATE SET *\n"
                      val merge =
                        s"MERGE INTO ${sqlIdent(mergeTargetId)} AS v USING (${snapshot.body}) AS d ON $condition\n" +
                          update + "WHEN NOT MATCHED THEN INSERT *\nWHEN NOT MATCHED BY SOURCE THEN DELETE"
                      Some((merge, Seq.empty[String], None))
                    } else None
                  }
              } else None

            val leftJoinRepair =
              if (
                appendOnlyProjection.isEmpty &&
                meta.refreshType == RefreshTypeCode.SimpleProjection &&
                (leftJoinKeysEnabled || signedLookupCascade) &&
                (propagation.requiresDmlInterception ||
                  (propagation.requiresMvCdf && cdfChangeBatches.size == changeBatches.size)) &&
                preparedSourceAdvance.isEmpty && stateLag.isEmpty && layoutBatches.isEmpty &&
                executionSnapshotPinsByQualified.isEmpty
              ) {
                lazy val publicRepair = profile.timeStep("left_join_public_plan") {
                  InlineCTE(alwaysInline = true)(originalAnalyzed)
                }
                for {
                  source <- leftJoinSource
                  simple = LeftJoinAffectedKeys.query(spark, publicRepair, meta.sourceTables, byTable.keySet, source)
                  nested =
                    if (simple.isEmpty) {
                      val isCdf       = !propagation.requiresDmlInterception
                      val retractions = sourceDeltaShape.collect { case (source, DeltaShape.General) => source }.toSet
                      def repair(analyzed: => LogicalPlan, physicalProjection: Boolean) =
                        NestedLeftJoinAffectedKeys
                          .derive(
                            spark,
                            analyzed,
                            meta.sourceTables,
                            byTable.keySet,
                            source.lineage,
                            isCdf,
                            retractions,
                            physicalProjection,
                            lookupCut = lookupCut
                          )
                          .flatMap(r => source.scopedBy(quoteCol(r.baseKey), quoteCol(r.targetKey)).map(r -> _))
                      repair(publicRepair, physicalProjection = false).orElse {
                        // The compiler can normalize RIGHT to LEFT and expose its repair key
                        // only in the physical projection. Staged consumers still need both signs.
                        if (
                          source.lineage.nonEmpty && (signedLookupCascade ||
                            (isCdf && spark.sparkContext.getConf.getBoolean(
                              NestedLeftJoinAffectedKeys.PhysicalKeysEnabled,
                              false
                            )))
                        )
                          meta.properties
                            .get(SparkExpressionPrepass.RestoredInitialLoadProperty)
                            .flatMap { physical =>
                              repair(
                                profile.timeStep("left_join_physical_analysis") {
                                  InlineCTE(alwaysInline = true)(
                                    joinedCut.bind(spark.sql(physical).queryExecution.analyzed)
                                  )
                                },
                                physicalProjection = true
                              )
                            }
                        else None
                      }
                    } else None
                  if simple.isDefined || nested.isDefined
                  if meta.lastVersion >= 0L
                } yield {
                  val columns       = spark.table(sqlIdent(mergeTargetId)).columns.map(quoteCol).toSeq
                  val select        = columns.mkString(", ")
                  val prior         = s"delta.${quoteCol(meta.location)} VERSION AS OF $preApplyVersion"
                  val delta         = s"delta.${quoteCol(viewDeltaPath)}"
                  val probeViewName = s"openivm_left_join_probe_${UUID.randomUUID().toString.replace("-", "")}"
                  if (nested.exists(_._1.compactedLookups))
                    profile.appendStep("left_join_compacted_lookup", "", 0L)
                  nested.flatMap(_._1.probeStep).foreach(step => profile.appendStep(step, "", 0L))
                  val keys      = simple.getOrElse(s"SELECT openivm_left_key FROM `$probeViewName`")
                  val targetKey = quoteCol(nested.map { case (r, _) => r.targetKey }.getOrElse("openivm_left_key"))
                  val current   = nested.map(_._2).getOrElse(source.body)
                  val negative  = columns.map(c => s"old.$c").mkString(", ")
                  val stage =
                    s"""CREATE OR REPLACE TABLE $delta USING DELTA AS
                     |WITH openivm_affected AS ($keys)
                     |SELECT $negative, CAST(-1 AS BIGINT) AS openivm_multiplicity
                     |FROM $prior AS old
                     |LEFT SEMI JOIN openivm_affected AS affected ON old.$targetKey <=> affected.openivm_left_key
                     |UNION ALL
                     |SELECT $select, CAST(1 AS BIGINT) AS openivm_multiplicity
                     |FROM ($current) AS current_rows""".stripMargin
                  val delete = nested
                    .map { _ =>
                      s"MERGE INTO ${sqlIdent(mergeTargetId)} AS v USING (SELECT DISTINCT $targetKey FROM $delta) AS d " +
                        s"ON v.$targetKey <=> d.$targetKey WHEN MATCHED THEN DELETE"
                    }
                    .getOrElse(SparkRefreshRewriter.stripExecutionMarker(rewritten.statements(1)))
                  val insert = s"INSERT INTO ${sqlIdent(mergeTargetId)} ($select) " +
                    s"SELECT $select FROM $delta WHERE openivm_multiplicity > 0"
                  val atomic =
                    if (
                      !propagation.requiresDmlInterception && propagation.requiresMvCdf &&
                      cdfRebaselineReasons.isEmpty && !filteredBackingCascade &&
                      targetHasCdf
                    ) {
                      val marker = quoteCol(s"${probeViewName}_insert")
                      val tombstones = columns
                        .map { column =>
                          if (column == targetKey) s"openivm_left_key AS $column" else s"NULL AS $column"
                        }
                        .mkString(", ")
                      val values = columns.map(c => s"d.$c").mkString(", ")
                      // Each affected key has one delete marker. Replacement rows
                      // never match the target, so the MERGE preserves duplicates.
                      Some(s"""MERGE INTO ${sqlIdent(mergeTargetId)} AS v USING (
                       |WITH openivm_affected AS ($keys)
                       |SELECT $tombstones, FALSE AS $marker FROM openivm_affected
                       |UNION ALL
                       |SELECT $select, TRUE AS $marker FROM ($current) AS current_rows
                       |) AS d ON v.$targetKey <=> d.$targetKey AND NOT d.$marker
                       |WHEN MATCHED THEN DELETE
                       |WHEN NOT MATCHED AND d.$marker THEN INSERT ($select) VALUES ($values)""".stripMargin)
                    } else None
                  (stage, delete, insert, nested.map { case (r, _) => probeViewName -> r.keys }, atomic)
                }
              } else None

            if (distinctPresence) {
              require(
                preparedSourceAdvance.isEmpty && executionSnapshotPinsByQualified.isEmpty && layoutBatches.isEmpty,
                "DISTINCT presence state requires an unpinned source with a stable layout"
              )
              val source = meta.sourceTables.head
              val version = distinctPresenceStagedVersion
                .orElse(cdfChangeBatches.headOption.map(_.endVersionInclusive))
                .getOrElse(throw new IllegalStateException("No source snapshot for DISTINCT presence state"))
              val target = sqlIdent(mergeTargetId)
              val rows =
                DistinctPresence.changes(spark, meta.querySql, source, spark.table(target), batchInsertOnly, version)
              val temporary = s"openivm_distinct_rows_${java.util.UUID.randomUUID().toString.replace("-", "_")}"
              rows.createOrReplaceTempView(temporary)
              sourceSnapshotTempViews += temporary
              val staged = propagation.requiresDmlInterception && meta.emitsCascadeViewDelta && !provenTerminal
              val delta = if (staged) {
                val path = s"delta.${quoteCol(viewDeltaPath)}"
                executeSqlAt(s"CREATE OR REPLACE TABLE $path USING DELTA AS SELECT * FROM ${quoteCol(temporary)}", 0)
                stagedInsertOnly = batchInsertOnly
                path
              } else {
                cascadeProducedChanges = false
                quoteCol(temporary)
              }
              val columns       = rows.columns.filterNot(_ == DistinctPresence.SignColumn).map(quoteCol).toSeq
              val targetColumns = (columns :+ quoteCol(DistinctPresence.CountColumn)).mkString(", ")
              // Presence views store one row per key. A retraction rechecks the key against
              // the source snapshot in DistinctPresence.changes and never decrements this count.
              val values = (columns.map(c => s"d.$c") :+ "CAST(1 AS BIGINT)").mkString(", ")
              val write = if (batchInsertOnly) {
                s"INSERT INTO $target ($targetColumns) SELECT $values FROM $delta d"
              } else {
                val matchKeys = columns.map(c => s"t.$c <=> d.$c").mkString(" AND ")
                val sign      = quoteCol(DistinctPresence.SignColumn)
                s"""MERGE INTO $target t USING $delta d ON $matchKeys
                   |WHEN MATCHED AND d.$sign < 0 THEN DELETE
                   |WHEN NOT MATCHED AND d.$sign > 0 THEN INSERT ($targetColumns) VALUES ($values)""".stripMargin
              }
              executeSqlAt(write, if (staged) 1 else 0)
              profile.appendStep("distinct_presence", s"append_only=$batchInsertOnly;staged=$staged", 0L)
            } else if (groupedWindowRefresh.nonEmpty) {
              val update = groupedWindowRefresh.get
              val select = update.register(); sourceSnapshotTempViews += update.temporaryView
              executeCdfWindowWrite(
                s"INSERT INTO TABLE delta.`${meta.location.replace("`", "``")}` REPLACE WHERE true $select",
                0
              )
              groupedWindowStateUpdate = Some(update)
              profile.appendStep("window_grouped_applied", s"hits=${update.hits};misses=${update.misses}", 0L)
              RefreshPerf.emit(
                refreshId,
                viewLabel,
                "fast_path",
                s"outcome='grouped_window_state' hits=${update.hits} misses=${update.misses}"
              )
            } else if (directAggregateMerge.isDefined) {
              advanceStmtCounterPast(0)
              RefreshPerf.logStmt(refreshId, viewLabel, 0, "view_delta_inlined", 0L)
              profile.appendStep(
                "execute_refresh_sql_stmt",
                "statement=1;stmt_kind=view_delta_inlined;insert_only=true",
                0L
              )
              profile.appendObservedSkip(
                "execute_refresh_sql_attempt",
                "statement=1;stmt_kind=view_delta_inlined;work_class=incremental_sql;segment=statement;" +
                  "origin_class=unknown;credit_ns=0"
              )
              RefreshPerf.emit(refreshId, viewLabel, "fast_path", "outcome='direct_insert_only_aggregate'")
              logInfo(
                s"[openivm-mv] refresh view='${sqlIdent(name)}' " +
                  "outcome='direct_insert_only_aggregate' reason='insert_only_batch'"
              )
              val merge = directAggregateMerge.get
              val prunedMerge = profile.timeStep("prune_insert_only_aggregate_target") {
                pruneInsertOnlyAggregateTarget(
                  spark,
                  meta.location,
                  merge,
                  rewritten.statements.head,
                  viewDeltaPath,
                  cdfChangeBatches
                )
              }
              withPlanTimeBroadcastDisabled {
                withSessionConf(spark, smallTargetWriteConf(spark, meta.location, "merge")) {
                  executeSqlAt(prunedMerge, 1, fusedAggregateSources = Seq(0, 1))
                }
              }
              if (appendPublicAggregate) profile.appendStep("public_aggregate_append_merge", "", 0L)
            } else if (appendRows.isDefined) {
              val projection = appendRows.get
              val union      = appendDistinctUnion.isDefined
              val prefix     = if (union) "openivm_append_union" else "openivm_append"
              val temporary  = s"${prefix}_${java.util.UUID.randomUUID().toString.replace("-", "_")}"
              projection.createOrReplaceTempView(temporary)
              sourceSnapshotTempViews += temporary
              val columns       = projection.columns.map(quoteCol).mkString(", ")
              val projectedRows = s"SELECT $columns FROM ${quoteCol(temporary)}"
              stagedInsertOnly = propagation.requiresDmlInterception && meta.emitsCascadeViewDelta && !provenTerminal
              def appendProjectedRows(): Unit = {
                val targetRows =
                  if (stagedInsertOnly) {
                    val delta = s"delta.${quoteCol(viewDeltaPath)}"
                    executeSqlAt(s"CREATE OR REPLACE TABLE $delta USING DELTA AS $projectedRows", 0)
                    s"SELECT $columns FROM $delta"
                  } else {
                    cascadeProducedChanges = false
                    projectedRows
                  }
                executeSqlAt(
                  s"INSERT INTO ${sqlIdent(mergeTargetId)} ($columns) $targetRows",
                  if (stagedInsertOnly) 1 else 0,
                  sourceDispatchRule = if (union) "append-distinct-union@1" else "append-only-projection@1"
                )
              }
              if (union) withPlanTimeBroadcastDisabled { appendProjectedRows() }
              else appendProjectedRows()
              profile.appendStep(
                if (union) "append_distinct_union" else "append_only_projection",
                s"staged=$stagedInsertOnly",
                0L
              )
            } else if (countedProjection.isDefined) {
              val rows      = countedProjection.get
              val temporary = s"openivm_count_projection_${java.util.UUID.randomUUID().toString.replace("-", "_")}"
              rows.createOrReplaceTempView(temporary)
              sourceSnapshotTempViews += temporary
              val target  = sqlIdent(mergeTargetId)
              val staged  = propagation.requiresDmlInterception
              val stage   = if (staged) s"delta.${quoteCol(viewDeltaPath)}" else quoteCol(temporary)
              val count   = quoteCol(DistinctPresence.CountColumn)
              val columns = rows.columns.filterNot(_ == DistinctPresence.SignColumn).map(quoteCol).toSeq
              val keys    = columns.filterNot(_ == count)
              val on      = keys.map(c => s"v.$c <=> d.$c").mkString(" AND ")
              val values  = columns.map(c => s"d.$c").mkString(", ")
              withPlanTimeBroadcastDisabled {
                if (staged)
                  executeSqlAt(s"CREATE OR REPLACE TABLE $stage USING DELTA AS SELECT * FROM ${quoteCol(temporary)}", 0)
                executeSqlAt(
                  s"""MERGE INTO $target v USING $stage d ON $on
                     |WHEN MATCHED AND d.$count = 0 THEN DELETE
                     |WHEN MATCHED THEN UPDATE SET $count = d.$count
                     |WHEN NOT MATCHED AND d.$count > 0 THEN INSERT (${columns.mkString(
                      ", "
                    )}) VALUES ($values)""".stripMargin,
                  if (staged) 2 else 0
                )
              }
              exactStagedPublicCascade = staged
              profile.appendStep("counted_distinct_projection", "", 0L)
            } else if (countedDistinctWrites.isDefined) {
              val (stage, apply) = countedDistinctWrites.get
              withPlanTimeBroadcastDisabled {
                executeSqlAt(stage, 0)
                logSkippedStmt(1, "counted_distinct_companion_folded")
                executeSqlAt(apply, 2)
                logSkippedStmt(3, "counted_distinct_cleanup_folded")
              }
              profile.appendStep("counted_distinct_writes", "", 0L)
            } else if (leftJoinRepair.isDefined) {
              projectionOutput = projectionTarget
              val (stage, delete, insert, probe, atomic) = leftJoinRepair.get
              probe.foreach { case (name, keys) => keys.createOrReplaceTempView(name) }
              try
                withPlanTimeBroadcastDisabled {
                  atomic match {
                    case Some(merge) =>
                      executeSqlAt(merge, 0, sourceIndex = Some(0), sourceDispatchRule = "left-join-keyed-replace@1")
                      cascadeProducedChanges = false
                    case None =>
                      executeSqlAt(stage, 0, sourceIndex = Some(0), sourceDispatchRule = "left-join-affected-keys@1")
                      executeSqlAt(delete, 1, sourceIndex = Some(1))
                      executeSqlAt(insert, 2, sourceIndex = Some(2), sourceDispatchRule = "left-join-staged-insert@1")
                  }
                }
              finally probe.foreach { case (name, _) => spark.catalog.dropTempView(name) }
              profile.appendStep("left_join_affected_keys", if (probe.isDefined) "scope=nested" else "", 0L)
              if (atomic.isDefined) profile.appendStep("left_join_keyed_replace", "cascade=cdf", 0L)
            } else if (recomputeDiff.isDefined) {
              val (current, target) = recomputeDiff.get
              // A joined lookup defers its pin guard to the writer that mutates.
              if (joinedLookup) beginPinnedGuardBeforeMutation()
              val t0 = System.nanoTime()
              profile.timeStep("recompute_diff_write")(writeRecomputeDiff(current, target))
              recomputeDiffMs = Some((System.nanoTime() - t0) / 1000000L)
              // Downstream views read this view's change feed.
              cascadeProducedChanges = false
            } else if (signedLookupCascade || joinedLookup) {
              // A native probe can miss the withdrawn key of a nested lookup.
              // Supply both owner images to its MERGEs, never to the consumer.
              require(
                executionSnapshotPinsByQualified.keySet == refreshResolvedPins.map(_.emitsResolved).toSet &&
                  meta.lastVersion >= 0L && (!signedLookupCascade || !filteredBackingCascade) &&
                  !spark.sessionState.conf.ignoreMissingFiles && !spark.sessionState.conf.ignoreCorruptFiles,
                "Cannot prove a signed outer join cascade"
              )
              val physical =
                if (refreshResolvedPins.nonEmpty) restoreSparkInitialLoad(compiled, expressionBridge, compileRequest)
                else
                  meta.properties.getOrElse(
                    SparkExpressionPrepass.RestoredInitialLoadProperty,
                    throw new WindowPartitionKeys.Unproven("Missing physical lookup definition")
                  )
              val query  = InlineCTE(alwaysInline = true)(analyzeForRepair(physical))
              val schema = spark.table(sqlIdent(name)).schema
              if (signedLookupCascade) {
                RefreshPolicyTransition.requireSignedColumns(schema)
                require(
                  supportsExactDiffCascade(schema) && RowOrdering.isOrderable(schema),
                  "Cannot compare public outer join rows for a signed cascade"
                )
              }
              val names = PublicOutputNames.of(meta.properties)
              val probe = s"openivm_left_join_owners_${UUID.randomUUID().toString.replace("-", "")}"
              WindowPartitionKeys.withStagedLookupKeys(
                spark,
                meta,
                lookupCut.get,
                byTable.keySet,
                refreshResolvedPins,
                query,
                spark.table(sqlIdent(mergeTargetId)).schema
              ) { (keys, current) =>
                def visible(): DataFrame = {
                  val version = DeltaTableVersion.requireLatest(spark, meta.location)
                  val raw     = spark.read.format("delta").option("versionAsOf", version).load(meta.location)
                  MvProjectionSource.project(UnionRepairKeys.restrict(raw, keys), schema, names = names)
                }
                val old         = if (signedLookupCascade) Some(visible()) else None
                val replacement = s"${probe}_rows"
                val delete = SparkRefreshRewriter.substituteViewDeltaPath(
                  SparkRefreshRewriter.stripExecutionMarker(rewritten.statements(1)),
                  viewDeltaPath,
                  probe
                )
                val insert = leftJoinSource.get.insertFrom(quoteCol(replacement))
                try
                  withPlanTimeBroadcastDisabled {
                    keys.createOrReplaceTempView(probe)
                    current.createOrReplaceTempView(replacement)
                    logSkippedStmt(0, "left_join_owner_keys")
                    if (joinedLookup) beginPinnedGuardBeforeMutation()
                    executeSqlAt(delete, 1)
                    executeSqlAt(insert, 2)
                  }
                finally {
                  spark.catalog.dropTempView(replacement)
                  spark.catalog.dropTempView(probe)
                }
                old.foreach { before =>
                  profile.timeStep("public_lookup_cascade") {
                    writeDeltaStage(RefreshPolicyTransition.signedRows(before, visible()), viewDeltaPath)
                  }
                }
                if (provenTerminal) cascadeProducedChanges = false
              }
            } else if (leadingProjectionDelta.isDefined) {
              projectionOutput = projectionTarget
              // ── Scratch-CTAS fuse fast path ────────────────────────────────────
              //
              // openivm emits stmt[0] as `CREATE OR REPLACE TABLE delta.\`<path>\`
              // USING DELTA AS WITH … SELECT … openivm_multiplicity FROM …` and
              // stmt[1] as `INSERT INTO mv SELECT … FROM delta.\`<path>\` …`
              // (the value-equality DELETE MERGE is stmt[2] when negatives exist).
              //
              // Materialising the scratch as a cached global-temp view skips the
              // per-table Delta commit overhead AND keeps subsequent DELETE/INSERT
              // reads in-memory. If downstream MVs exist, the global-temp view name
              // is recorded as an MV_VIEW_DELTA staging ref so the cascade input is
              // still readable without writing the scratch to disk.
              val fusedScratch =
                if (fuseEligible)
                  leadingProjectionDelta.flatMap { selectBody =>
                    val scratchView = s"openivm_scratch_${java.util.UUID.randomUUID().toString.replace("-", "_")}"
                    val qOrder      = qlogOrder.getAndIncrement()
                    val t0          = System.nanoTime()
                    try {
                      val (rowCount, scratch) = withPlanTimeBroadcastDisabled {
                        val d = profile.timeObservedStep(
                          "execute_refresh_sql_attempt",
                          s"statement=1;query_log_order=$qOrder;attempt=0;stmt_kind=view_delta_ctas;" +
                            s"work_class=incremental_sql;segment=fused_analysis;action_id=$qOrder:0:fused_analysis;" +
                            "origin_class=executor_helper;credit_ns=0;credit_reason=analysis" +
                            lineageDetail(Some(0), selectBody, "extract-view-delta-ctas-body@1")
                        ) {
                          val rows = analyzedDelta.map(_._1).getOrElse(spark.sql(selectBody))
                          if (
                            propagation.requiresMvCdf && !propagation.requiresDmlInterception &&
                            meta.sourceTables.size == 1 && cdfChangeBatches.size == 1 &&
                            cdfRebaselineReasons.isEmpty && stateLag.isEmpty && layoutBatches.isEmpty &&
                            executionSnapshotPinsByQualified.isEmpty && AppendOnlyProjection.hasUnionAll(selectBody)
                          ) {
                            SharedProjectionUnion
                              .fromSignedInput(rows, originalAnalyzed, meta.sourceTables.head)
                              .fold(rows) { shared =>
                                profile.appendStep("shared_projection_union", "", 0L)
                                shared
                              }
                          } else rows
                        }
                        profile.timeObservedStep(
                          "execute_refresh_fused_setup",
                          s"statement=1;query_log_order=$qOrder;attempt=0;" +
                            s"work_class=incremental_auxiliary;segment=fused_setup;action_id=$qOrder:0:fused_setup;" +
                            "origin_class=executor_helper;credit_ns=0;credit_reason=cache_registration"
                        ) {
                          d.createOrReplaceGlobalTempView(scratchView)
                          spark.catalog.cacheTable(s"global_temp.$scratchView")
                        }
                        val weight = col("openivm_multiplicity")
                        val actionLineage = lineageDetail(
                          Some(0),
                          s"spark.table(global_temp.$scratchView).agg(rows,negativeOrNull,zero,nonUnit).head()",
                          "fused-cache-weight-statistics@1",
                          "action_descriptor_utf8"
                        )
                        // The action fills the scratch cache, so its plan summary describes the view delta.
                        // A global aggregate has one row: collect() runs the action's own plan, which is then
                        // summarized after the step's timer stops without planning or running anything.
                        val (stats, _) = profile.timeObservedStepWith(
                          "execute_refresh_sql_attempt",
                          s"statement=1;query_log_order=$qOrder;attempt=0;stmt_kind=view_delta_ctas;" +
                            s"work_class=incremental_sql;segment=fused_action;action_id=$qOrder:0:fused_action;" +
                            "origin_class=unknown;credit_ns=0;credit_reason=mixed_cache_materialization" +
                            actionLineage
                        ) {
                          val action = spark
                            .table(s"global_temp.$scratchView")
                            .agg(
                              count(lit(1)),
                              count(when(weight.isNull || weight < lit(0), lit(1))),
                              count(when(weight === lit(0), lit(1))),
                              sum(when(weight > lit(0), weight.cast("long")))
                            )
                          (action.collect().head, action.queryExecution.executedPlan)
                        } { case (_, executed) => PhysicalPlanSummary.describe(executed) }
                        val rows        = stats.getLong(0)
                        val hasRetracts = stats.getLong(1) != 0L
                        val allPositive = !hasRetracts && stats.getLong(2) == 0L
                        // Rows the direct append writes: each positive weight expands to that many rows.
                        val appended   = if (stats.isNullAt(3)) 0L else stats.getLong(3)
                        val partitions = if (hasRetracts) None else compactAppendPartitions(d.schema, appended)
                        (rows, FusedProjectionScratch(scratchView, hasRetracts, allPositive, partitions))
                      }
                      val elapsedMs = (System.nanoTime() - t0) / 1000000L
                      sqlLog.recordExecutedStatement(selectBody)
                      advanceStmtCounterPast(0)
                      RefreshPerf.logStmt(
                        refreshId,
                        viewLabel,
                        0,
                        "view_delta_ctas",
                        elapsedMs,
                        extra = Some(s"fused='true' rows=$rowCount")
                      )
                      profile.appendStep(
                        "execute_refresh_sql_stmt",
                        s"statement=1;stmt_kind=view_delta_ctas;fused=true;rows=$rowCount",
                        elapsedMs
                      )
                      sqlLog.record(
                        category = "fused_view_delta_select",
                        stmtOrder = qOrder,
                        attemptIdx = 0,
                        stmtKind = "view_delta_ctas",
                        sql = selectBody,
                        durationMs = elapsedMs
                      )
                      fusedScratchView = Some(scratchView)
                      Some(scratch)
                    } catch {
                      case t: Throwable =>
                        sqlLog.record(
                          category = "fused_view_delta_select",
                          stmtOrder = qOrder,
                          attemptIdx = 0,
                          stmtKind = "view_delta_ctas",
                          sql = selectBody,
                          durationMs = (System.nanoTime() - t0) / 1000000L,
                          succeeded = false
                        )
                        // Best-effort cleanup and fall through to the on-disk path
                        try spark.catalog.uncacheTable(s"global_temp.$scratchView")
                        catch { case _: Throwable => () }
                        try spark.catalog.dropGlobalTempView(scratchView)
                        catch { case _: Throwable => () }
                        logInfo(
                          s"[openivm-mv] refresh view='${sqlIdent(name)}' fused_fallback='${t.getClass.getSimpleName}: ${t.getMessage}'"
                        )
                        None
                    }
                  }
                else None

              val fusedView = fusedScratch.map(_.viewName)
              lazy val hasNonAppendRowsHere =
                fusedScratch.fold(hasNonAppendSimpleProjectionRows(spark, viewDeltaPath))(_.hasNonAppendRows)

              if (fusedView.isEmpty) {
                withPlanTimeBroadcastDisabled {
                  executeSqlAt(
                    SparkRefreshRewriter.stripExecutionMarker(rewritten.statements.head),
                    0,
                    sourceIndex = Some(0)
                  )
                }
                logViewDeltaDiagnostics(spark, name, viewDeltaPath, 0)
              }

              // Insert-only fast path SQL (see `batchInsertOnly`). Built only for a
              // proven append-only batch: the view-delta (already materialised by
              // stmt[0] / the fuse) is purely net-new rows, so the correct refresh is
              // to INSERT them (multiplicity-expanded) and skip the DELETE +
              // company-recompute. `None` (e.g. schema mismatch) falls back to the
              // general program. stmt[0] still runs, so cascade view-deltas are intact.
              val bagProjection = rewritten.statements.exists(SparkRefreshRewriter.isSimpleProjectionDeleteMerge)
              val reusePositiveBag = bagProjection && spark.sparkContext.getConf.getBoolean(
                "spark.openivm.refresh.reusePositiveProjection.enabled",
                true
              )
              val insertOnlyInsertSql: Option[String] =
                if (
                  batchHasReplace || batchTouchesOuterNullableSource || hasNonAppendRowsHere ||
                  (bagProjection && !reusePositiveBag)
                ) None
                else
                  try {
                    val src = fusedView match {
                      case Some(view) => StagingDeltaView.CachedViewDeltaRef.sqlRef(view)
                      case None       => s"delta.`${viewDeltaPath.replace("`", "``")}`"
                    }
                    val deltaRows =
                      fusedView match {
                        case Some(view) => spark.table(s"global_temp.$view")
                        case None       => spark.read.format("delta").load(viewDeltaPath)
                      }
                    val deltaCols = deltaRows.columns.toSet
                    val mvCols    = spark.table(sqlIdent(mergeTargetId)).columns.toSeq
                    if (
                      deltaCols
                        .contains("openivm_multiplicity") && mvCols.nonEmpty && mvCols.forall(deltaCols.contains) &&
                      // The bag marker and the signed-row probe above prove that the
                      // stage contains complete nonnegative rows. Ignore zero weights.
                      // Other programs still require the stronger positive-row check.
                      (reusePositiveBag || fusedScratch.fold(
                        deltaRows.filter("openivm_multiplicity IS NULL OR openivm_multiplicity <= 0").head(1).isEmpty
                      )(_.allPositive))
                    ) {
                      val colList = mvCols.map(quoteCol).mkString(", ")
                      val hint    = fusedScratch.flatMap(_.appendPartitions).fold("")(n => s"/*+ COALESCE($n) */ ")
                      val marker  = if (reusePositiveBag) "/* openivm_positive_projection */ " else ""
                      Some(
                        s"""|INSERT INTO ${sqlIdent(mergeTargetId)} ($colList)
                        |SELECT $hint$marker$colList FROM $src
                        |LATERAL VIEW EXPLODE(SEQUENCE(CAST(1 AS BIGINT), CAST(`openivm_multiplicity` AS BIGINT)))
                        |  _ivm_lv AS _ivm_i
                        |WHERE `openivm_multiplicity` > 0""".stripMargin
                      )
                    } else None
                  } catch { case _: Throwable => None }

              if (insertOnlyInsertSql.isDefined) {
                RefreshPerf.emit(refreshId, viewLabel, "fast_path", "outcome='insert_only_simple_projection'")
                logInfo(
                  s"[openivm-mv] refresh view='${sqlIdent(name)}' " +
                    "outcome='insert_only_simple_projection' reason='additive_view_delta' " +
                    s"skipped_tail_stmts=${rewritten.statements.size - 1}"
                )
                withPlanTimeBroadcastDisabled {
                  executeSqlAt(insertOnlyInsertSql.get, 1)
                }
              } else {
                var atomicApplyInsertIdx = Option.empty[Int]
                rewritten.statements.tail.zipWithIndex.foreach { case (stmt, idx) =>
                  val stmtIdx = 1 + idx
                  val sql     = SparkRefreshRewriter.stripExecutionMarker(stmt)
                  val skipDeleteMerge =
                    SparkRefreshRewriter.isSimpleProjectionDeleteMerge(stmt) && !hasNonAppendRowsHere

                  if (atomicApplyInsertIdx.contains(stmtIdx)) {
                    logSkippedStmt(stmtIdx, "simple_projection_atomic_insert_skipped")
                  } else if (skipDeleteMerge) {
                    logInfo(
                      s"[openivm-mv] refresh view='${sqlIdent(name)}' " +
                        "outcome='skip_simple_projection_delete_merge' reason='no_negative_rows'"
                    )
                    logSkippedStmt(stmtIdx, "merge_skipped")
                  } else {
                    val atomicSql =
                      if (SparkRefreshRewriter.isSimpleProjectionDeleteMerge(stmt)) {
                        val schema   = spark.table(sqlIdent(mergeTargetId)).schema
                        val columns  = schema.fieldNames.toSeq
                        val floating = SparkRefreshRewriter.floatingColumns(schema)
                        rewritten.statements.lift(stmtIdx + 1).flatMap { insert =>
                          SparkRefreshRewriter
                            .fuseSimpleProjectionApply(stmt, insert, mergeTargetId, columns, None, floating)
                            .flatMap { _ =>
                              val predicate =
                                profile.timeStep("simple_projection_target_keys", "source=net_retractions") {
                                  collectSimpleProjectionTargetPredicate(spark, mergeTargetId)
                                }
                              SparkRefreshRewriter.fuseSimpleProjectionApply(
                                stmt,
                                insert,
                                mergeTargetId,
                                columns,
                                predicate,
                                floating
                              )
                            }
                        }
                      } else None
                    val applySql = atomicSql.getOrElse(sql)
                    if (atomicSql.nonEmpty && stmtIdx + 2 == rewritten.statements.size && recomputeDiffEligible)
                      beforeMergeMs = Some((System.nanoTime() - programStartNs) / 1000000L)
                    val sqlForExec = fusedView match {
                      case Some(view) =>
                        SparkRefreshRewriter.substituteViewDeltaPath(applySql, viewDeltaPath, s"global_temp`.`$view")
                      case None => applySql
                    }
                    // Wrap EVERY openivm-emitted MERGE in the SIMPLE_PROJECTION
                    // tail (not just the recompute INSERT MERGE). The value-equality
                    // DELETE MERGE (`WHEN MATCHED THEN DELETE`) on a SCD2-shaped
                    // MV body (e.g. `gold.fact_market_history` joining
                    // `daily_market` × `dim_security` on
                    // `CAST(dm_date AS TIMESTAMP) BETWEEN effective_timestamp
                    // AND end_timestamp`) is rewritten by Delta into a plan that
                    // builds an "affected target files" probe on the outer view
                    // body, which trips Spark's 8 GiB `BroadcastExchangeExec`
                    // cap. See `SparkRefreshRewriter.isMergeStatement` for the
                    // full rationale.
                    // The bag INSERT is a typed compiler output even when its net-view input
                    // reads fused scratch. Do not assign a single source to the composed apply.
                    val mappedBagInsert = fusedView.nonEmpty &&
                      RefreshPerf.classify(sql, viewDeltaPath) == "insert_into" &&
                      rewritten.lineage
                        .flatMap(_.outputs.lift(stmtIdx))
                        .exists(
                          _.rewriteRuleName == "simple-projection-data-insert"
                        )
                    val directSourceIndex =
                      if (atomicSql.isEmpty && (fusedView.isEmpty || mappedBagInsert))
                        Some(stmtIdx)
                      else None
                    val dispatchRule =
                      if (sqlForExec == sql) "strip-execution-marker@1"
                      else "strip-execution-marker@1,substitute-cached-view-delta@1"
                    if (SparkRefreshRewriter.isMergeStatement(sqlForExec)) {
                      withPlanTimeBroadcastDisabled {
                        executeSqlAt(sqlForExec, stmtIdx, sourceIndex = directSourceIndex)
                      }
                    } else {
                      executeSqlAt(
                        sqlForExec,
                        stmtIdx,
                        sourceIndex = directSourceIndex,
                        sourceDispatchRule = dispatchRule
                      )
                    }
                    if (atomicSql.nonEmpty) atomicApplyInsertIdx = Some(stmtIdx + 1)
                  }
                }
              }
            } else if (
              rewritten.statements.exists(stmt =>
                SparkRefreshRewriter.stripExecutionMarker(stmt) == s"CACHE TABLE `openivm_run_result_${name.table}`"
              )
            ) {
              // The native suffix program splits fallback and append partitions.
              // Preserve its target writes and snapshot ordering together rather
              // than applying a whole-partition shortcut to either branch.
              var runningState             = Option.empty[RunningWindowStateCache.State]
              val cacheResultSql           = s"CACHE TABLE `openivm_run_result_${name.table}`"
              val targetCdfSuppliesCascade = !propagation.requiresDmlInterception && propagation.requiresMvCdf
              val cascadeAppend =
                ("(?is)^\\s*INSERT\\s+INTO\\s+delta\\.`" +
                  java.util.regex.Pattern.quote(viewDeltaPath.replace("`", "``")) + "`\\s+SELECT\\b").r
              def executeRunningWindowSql(sql: String, idx: Int): Unit = {
                // The seed aggregate below consumes the entire suffix before
                // target mutation and fills this cache. Avoid an extra eager
                // count-only action when that aggregate is already required.
                val sqlForExec =
                  if (sql == cacheResultSql && runningState.nonEmpty)
                    s"CACHE LAZY TABLE `openivm_run_result_${name.table}`"
                  else sql
                if (
                  SparkRefreshRewriter.isMergeStatement(sql) ||
                  SparkRefreshRewriter.extractViewDeltaCtasBody(sql, viewDeltaPath).isDefined
                ) {
                  withPlanTimeBroadcastDisabled { executeSqlAt(sqlForExec, idx) }
                } else executeSqlAt(sqlForExec, idx)
                if (sql.startsWith(s"CREATE OR REPLACE TEMPORARY VIEW openivm_run_state_${name.table} AS")) {
                  runningState = profile.timeStep("window_running_state_load", "backend=rocksdb") {
                    RunningWindowStateCache.load(spark, meta, sql)
                  }
                  runningState.foreach { state =>
                    profile.appendStep(
                      "window_running_state_keys",
                      s"hits=${state.hits};requested=${state.requested}",
                      0L
                    )
                  }
                } else if (sql == cacheResultSql) {
                  runningWindowStateUpdate = runningState.map { state =>
                    profile.timeStep("window_running_state_prepare", "source=cached_suffix") { state.prepareUpdate() }
                  }
                }
              }
              val boundsName = s"openivm_run_bounds_${name.table}"
              val boundsIdx  = rewritten.statements.indexOf(s"CACHE TABLE `$boundsName`")
              require(boundsIdx >= 0, "Running-window suffix program is missing its cached bounds")
              val indexed = rewritten.statements.zipWithIndex
              indexed.take(boundsIdx + 1).foreach { case (stmt, idx) =>
                executeRunningWindowSql(SparkRefreshRewriter.stripExecutionMarker(stmt), idx)
              }
              // One small cached-key scan determines both branches before any
              // target mutation. NULL decisions belong to neither native filter.
              val branches = profile.timeStep("window_running_branch_probe", s"bounds_view=$boundsName") {
                RefreshPerf.timePhase(refreshId, viewLabel, "window_running_branch_probe") {
                  spark
                    .sql(s"""SELECT
                    |COALESCE(MAX(CASE WHEN openivm_running_append THEN 1 ELSE 0 END), 0),
                    |COALESCE(MAX(CASE WHEN NOT openivm_running_append THEN 1 ELSE 0 END), 0)
                    |FROM `${boundsName.replace("`", "``")}`""".stripMargin)
                    .head()
                }
              }
              val hasSuffix   = branches.getInt(0) != 0
              val hasFallback = branches.getInt(1) != 0
              if (hasFallback) runningState = None
              indexed.drop(boundsIdx + 1).foreach { case (stmt, idx) =>
                val sql = SparkRefreshRewriter.stripExecutionMarker(stmt)
                // CDF consumers read the target's committed changes; only
                // intercept consumers need the separate fallback/suffix copy.
                // Match its exact destination so the real target append stays.
                val skipCdfCascade = targetCdfSuppliesCascade && (
                  (stmt.contains(SparkRefreshRewriter.RunningWindowFallbackMarker) &&
                    SparkRefreshRewriter.extractViewDeltaCtasBody(sql, viewDeltaPath).isDefined) ||
                    (stmt.contains(SparkRefreshRewriter.RunningWindowSuffixMarker) &&
                      cascadeAppend.findFirstIn(sql).isDefined)
                )
                if (skipCdfCascade) {
                  logSkippedStmt(idx, "window_target_cdf_cascade_skipped")
                } else if (!hasSuffix && stmt.contains(SparkRefreshRewriter.RunningWindowSuffixMarker)) {
                  logSkippedStmt(idx, "window_running_empty_suffix_skipped")
                } else if (!hasFallback && stmt.contains(SparkRefreshRewriter.RunningWindowFallbackMarker)) {
                  SparkRefreshRewriter.extractViewDeltaCtasBody(sql, viewDeltaPath) match {
                    case Some(body) =>
                      // The suffix cascade APPEND still needs an existing Delta
                      // table with the exact fallback schema. No rows are scanned.
                      val path = viewDeltaPath.replace("`", "``")
                      executeRunningWindowSql(
                        s"CREATE OR REPLACE TABLE delta.`$path` USING DELTA AS SELECT * FROM ($body) openivm_empty_fallback WHERE false",
                        idx
                      )
                    case None => logSkippedStmt(idx, "window_running_empty_fallback_skipped")
                  }
                } else executeRunningWindowSql(sql, idx)
              }
            } else {
              // Native suffix programs already contain both fallback and fast writes.
              // Recompute-only optimizations cannot replace just their fallback half.
              val optimizeWindowRecompute = meta.refreshType == RefreshTypeCode.WindowPartition &&
                !rewritten.hasRunningWindowProgram
              val rewrittenSql = rewritten.statements.map(SparkRefreshRewriter.stripExecutionMarker)
              if (
                profile.isActive && optimizeWindowRecompute && rewrittenSql.exists(
                  isWholeWindowDeleteSql(_, mergeTargetId)
                )
              )
                profile.appendStep("window_recompute_scope", "compiled_scope=whole_target", 0L)
              // Composite partition deletes keep the native program: the single-column
              // replace and cascade-merge rewrites below reject them.
              if (
                profile.isActive && optimizeWindowRecompute && rewrittenSql.exists(sql =>
                  isWindowPartitionDeleteSql(sql, mergeTargetId) && parseWindowDeleteMerge(sql).exists(!_.singleKey)
                )
              )
                profile.appendStep("window_recompute_scope", "compiled_scope=composite_key", 0L)
              lazy val cdfRankedWindowAppend =
                !propagation.requiresDmlInterception && propagation.requiresMvCdf && meta.sourceTables.size > 1 &&
                  cdfChangeBatches.size == changeBatches.size && cdfRebaselineReasons.isEmpty &&
                  cdfChangeBatches
                    .map(_.baseTable.toLowerCase(java.util.Locale.ROOT))
                    .distinct
                    .size == cdfChangeBatches.size &&
                  sourceDeltaShape.values.forall(_ == DeltaShape.InsertOnly) && refreshResolvedPins.isEmpty &&
                  CdfChangePropagation.tableHasCdf(spark, sqlIdent(mergeTargetId))
              val rankedWindowMerge =
                if (
                  optimizeWindowRecompute && FeatureGate.windowTopOneAppendEnabled(spark) &&
                  batchInsertOnly && layoutBatches.isEmpty &&
                  preparedSourceAdvance.isEmpty && stateLag.isEmpty &&
                  ((propagation.requiresDmlInterception && provenTerminal) || cdfRankedWindowAppend)
                ) buildWindowKeyedMerge(spark, meta, mergeTargetId, rewrittenSql, viewDeltaPath)
                else None
              val appendWinners =
                rankedWindowMerge.flatMap(buildWindowAppendWinner(spark, meta, rewrittenSql, _))
              if (
                profile.isActive && meta.refreshType == RefreshTypeCode.WindowPartition &&
                propagation.requiresDmlInterception && FeatureGate.windowTopOneAppendEnabled(spark)
              ) {
                val eligibility =
                  if (appendWinners.isDefined) "eligible"
                  else if (!optimizeWindowRecompute) "native_program"
                  else if (!batchInsertOnly) "not_insert_only"
                  else if (!provenTerminal) "terminal_unproven"
                  else if (layoutBatches.nonEmpty || preparedSourceAdvance.nonEmpty || stateLag.nonEmpty)
                    "nonstandard_batch"
                  else if (rankedWindowMerge.isEmpty) "snapshot_program"
                  else "append_input"
                profile.appendStep("window_append_eligibility", eligibility, 0L)
              }
              val keyedWindowMerge                  = rankedWindowMerge.filter(_ => appendWinners.isDefined)
              var appendWinnerMerge: Option[String] = None
              // Change-feed refreshes have no intercepted append rows, but an insert-only CDF batch
              // over the MV's single source proves the same monotonicity. Downstream MVs read this
              // target's CDF, so a MERGE that touches only changed winners also serves them.
              // CDF registers `openivm_delta_<source>` for the first change range only, so a
              // fast path that reads it as the complete batch needs exactly one CDF batch.
              lazy val cdfSingleSourceBatch =
                meta.sourceTables.size == 1 && changeBatches.size == 1 && cdfChangeBatches.size == 1 &&
                  cdfChangeBatches.head.baseTable.equalsIgnoreCase(meta.sourceTables.head)
              val cdfAppendWinners: Option[WindowCdfAppendWinner] =
                if (
                  keyedWindowMerge.isEmpty && optimizeWindowRecompute &&
                  FeatureGate.windowTopOneAppendEnabled(spark) &&
                  !propagation.requiresDmlInterception && propagation.requiresMvCdf
                ) {
                  val rejection =
                    if (!batchInsertOnly || !sourceDeltaShape.values.forall(_ == DeltaShape.InsertOnly))
                      Left("not_insert_only")
                    else if (layoutBatches.nonEmpty) Left("layout_batches")
                    else if (preparedSourceAdvance.nonEmpty) Left("prepared_source_advance")
                    else if (stateLag.nonEmpty) Left("state_lag")
                    else if (refreshResolvedPins.nonEmpty) Left("resolved_pins")
                    else if (!cdfSingleSourceBatch) Left("not_single_source_batch")
                    else buildWindowCdfAppendWinner(spark, meta, mergeTargetId, rewrittenSql, viewDeltaPath)
                  profile.appendStep(
                    "window_cdf_append_eligibility",
                    rejection.fold(reason => s"rejected=$reason", _ => "eligible"),
                    0L
                  )
                  rejection.toOption
                } else None
              val deferredCdfAppendDeletes = scala.collection.mutable.ArrayBuffer.empty[(Int, String)]
              val windowStatementFastPath  = keyedWindowMerge.isDefined || cdfAppendWinners.isDefined
              val windowSuffixSql: Option[WindowSuffixSql] =
                if (
                  !windowStatementFastPath && FeatureGate.windowSuffixSkipEnabled(spark) &&
                  optimizeWindowRecompute &&
                  batchInsertOnly
                )
                  buildWindowSuffixSql(spark, meta, mergeTargetId, viewDeltaPath)
                else None
              val windowSuffixSafe =
                windowSuffixSql.isDefined && windowSuffixBatchIsStrictSuffix(spark, meta, mergeTargetId)
              val windowSuffixEmitsCascade =
                windowSuffixSafe && downstreamSourceKeysForThisMv.nonEmpty && meta.emitsCascadeViewDelta
              var windowSuffixCascadeWritten = false
              val boundedRankInsertSql: Option[String] =
                if (
                  !windowSuffixSafe && cdfAppendWinners.isEmpty &&
                  !propagation.requiresDmlInterception &&
                  FeatureGate.boundedRankEnabled(spark) &&
                  optimizeWindowRecompute
                ) buildBoundedRankInsertSql(spark, meta, mergeTargetId)
                else None
              val nativeSnapshots = SparkRefreshRewriter.nativeRefreshSnapshots(rewrittenSql)
              val reusedSnapshots =
                if (meta.refreshType == RefreshTypeCode.GroupRecompute && preparedSourceAdvance.isEmpty)
                  SparkRefreshRewriter.reusedGroupRecomputeSnapshots(
                    rewrittenSql,
                    name.table,
                    reuseCdfStages = propagation.requiresMvCdf && !propagation.requiresDmlInterception
                  )
                else if (
                  meta.refreshType == RefreshTypeCode.WindowPartition &&
                  propagation.requiresMvCdf && !propagation.requiresDmlInterception &&
                  preparedSourceAdvance.isEmpty && !windowStatementFastPath && !windowSuffixSafe &&
                  boundedRankInsertSql.isEmpty && FeatureGate.windowSnapshotCacheEnabled(spark)
                )
                  WindowResultDiffProgram
                    .affectedSnapshot(
                      rewrittenSql.map(SparkRefreshRewriter.stripExecutionMarker),
                      name.table,
                      sqlIdent(mergeTargetId)
                    )
                    .toMap
                else Map.empty[Int, SparkRefreshRewriter.RecomputeSnapshot]
              val signedGroupApply =
                if (
                  spark.sparkContext.getConf.getBoolean("spark.openivm.refresh.signedGroupApply.enabled", false) &&
                  (meta.refreshType == RefreshTypeCode.GroupRecompute || meta.refreshType == RefreshTypeCode.AggregateGroup) &&
                  propagation.requiresDmlInterception &&
                  reusedSnapshots.isEmpty && preparedSourceAdvance.isEmpty && stateLag.isEmpty &&
                  layoutBatches.isEmpty && executionSnapshotPinsByQualified.isEmpty && meta.lastVersion >= 0L
                )
                  SparkRefreshRewriter
                    .signedGroupRecomputeApply(
                      rewrittenSql,
                      mergeTargetId,
                      name.table,
                      meta.location,
                      preApplyVersion,
                      viewDeltaPath,
                      spark.table(sqlIdent(mergeTargetId)).columns.toSeq
                    )
                    // The signed stage may read native snapshots created before the target write.
                    .filter(plan => nativeSnapshots.keysIterator.forall(_ < plan.writeIndex))
                else None
              val signedCurrentSnapshots = signedGroupApply.toSeq.flatMap { plan =>
                SparkRefreshRewriter
                  .reusedCurrentRecomputeSnapshot(rewrittenSql, name.table)
                  .iterator
                  .filter(_._1 < plan.writeIndex)
              }.toMap
              val recomputeSnapshots = nativeSnapshots ++ reusedSnapshots ++ signedCurrentSnapshots
              val terminalUnionApply =
                if (
                  spark.sparkContext.getConf.getBoolean("spark.openivm.refresh.terminalUnionApply.enabled", false) &&
                  meta.refreshType == RefreshTypeCode.GroupRecompute && provenTerminal &&
                  preparedSourceAdvance.isEmpty && layoutBatches.isEmpty && stateLag.isEmpty
                )
                  SparkRefreshRewriter.fuseTerminalUnionApply(
                    rewrittenSql,
                    mergeTargetId,
                    name.table,
                    meta.location,
                    spark.table(sqlIdent(mergeTargetId)).columns.toSeq
                  )
                else None
              val atomicAggregateApply =
                if (
                  meta.refreshType == RefreshTypeCode.AggregateGroup && propagation.requiresDmlInterception &&
                  preparedSourceAdvance.isEmpty &&
                  spark.sparkContext.getConf.getBoolean("spark.openivm.refresh.atomicGroupRecompute.enabled", false)
                ) {
                  rewrittenSql
                    .sliding(3)
                    .zipWithIndex
                    .flatMap {
                      case (Seq(recompute, delete, upsert), start) =>
                        SparkRefreshRewriter
                          .atomicGroupApply(recompute, delete, upsert, mergeTargetId, viewDeltaPath)
                          .map(plan => (start + 1) -> plan)
                      case _ => None
                    }
                    .toSeq
                    .headOption
                } else None
              var atomicAggregateApplied = Option.empty[Int]
              val atomicCountMerge =
                if (
                  strictCdf && meta.refreshType == RefreshTypeCode.AggregateGroup && !clocked && !insertOnlyAggregate &&
                  meta.lastVersion >= 0L && cdfChangeBatches.nonEmpty && cdfChangeBatches.size == changeBatches.size &&
                  cdfChangeBatches.forall(b => b.hasBaseline && meta.sourceTables.contains(b.baseTable)) &&
                  cdfAppendAllowed && !filteredBackingCascade && wrapperResets.isEmpty &&
                  !distinctPresence && !meta.queryHasJoin && meta.sourceTables.size == 1
                )
                  for {
                    column <- countMonoidColumn(targetStageTypes.keySet, scopeQuery)
                    if targetStageTypes(column) == LongType
                    aliases <- additiveCountAliases(originalAnalyzed, column)
                    merge <- EmptyGroupDelete.atomicMerge(
                      rewrittenSql,
                      sqlIdent(mergeTargetId),
                      viewDeltaPath,
                      column,
                      aliases
                    )
                  } yield merge
                else None

              val allowKeyedMaxBy = spark.sparkContext.getConf
                .getBoolean(SharedMaxByAggregateRule.KeyedRecomputeEnabledKey, true)
              val allowStoredMaxBy = spark.sparkContext.getConf
                .getBoolean(SharedMaxByAggregateRule.StoredWinnersEnabledKey, true)
              val keyedMaxBy =
                if (allowKeyedMaxBy || allowStoredMaxBy) {
                  def report(reason: String): Unit = profile.appendStep("max_by_keyed_eligibility", reason, 0L)
                  val rejection =
                    if (meta.refreshType != RefreshTypeCode.GroupRecompute) Some("refresh_type")
                    else if (!provenTerminal) Some("terminal_unproven")
                    else if (!allowKeyedMaxBy && !batchInsertOnly) Some("not_insert_only")
                    else if (!propagation.requiresDmlInterception && !cdfSingleSourceBatch)
                      Some("change_feed_coverage")
                    else if (preparedSourceAdvance.nonEmpty) Some("source_advance")
                    else if (stateLag.nonEmpty) Some("state_lag")
                    else if (layoutBatches.nonEmpty) Some("layout_batch")
                    else if (executionSnapshotPinsByQualified.nonEmpty) Some("snapshot_pin")
                    else if (meta.sourceTables.size != 1) Some("source_count")
                    else None
                  rejection match {
                    case Some(reason) =>
                      report(reason)
                      None
                    case None =>
                      val source = meta.sourceTables.head
                      SparkRefreshRewriter.currentDiffStages(rewrittenSql, name.table, recomputeSnapshots) match {
                        case None =>
                          report("current_diff_stages")
                          None
                        case Some((currentIndex, snapshot, affectedName)) =>
                          val delta = spark.table(s"openivm_delta_${source.split("\\.").last}")
                          val checkWrites = allowStoredMaxBy && batchInsertOnly && cdfSingleSourceBatch &&
                            cdfCurrentDiffMerge && spark.sparkContext.isLocal
                          lazy val winnerState =
                            if (checkWrites)
                              CompactCdfWrite.winnerState(delta, meta, provenTerminal)
                            else None
                          def saved =
                            if (allowStoredMaxBy && batchInsertOnly)
                              Some(
                                winnerState
                                  .map(_._1)
                                  .getOrElse(
                                    spark.read
                                      .format("delta")
                                      .option("versionAsOf", preApplyVersion.toString)
                                      .load(meta.location)
                                  )
                              )
                            else None
                          val grouped =
                            if (allowStoredMaxBy && batchInsertOnly && cdfSingleSourceBatch)
                              CompactCdfWrite.forGrouping(delta, recordSmallGroup)
                            else delta
                          SharedMaxByAggregateRule
                            .keyedRecompute(
                              spark,
                              snapshot.body,
                              spark.table(source),
                              grouped,
                              report,
                              saved,
                              repaired =>
                                profile.appendStep(
                                  "max_by_stored_winners",
                                  if (repaired) "stored_winners_with_repair" else "stored_winners",
                                  0L
                                ),
                              allowKeyedMaxBy,
                              if (checkWrites)
                                Some(
                                  SharedMaxByAggregateRule
                                    .WinnerCheck(winnerState.map(_._2), result => checkedWinners = Some(result))
                                )
                              else None
                            )
                            .map { case (keys, current) =>
                              KeyedMaxByRefresh(
                                currentIndex,
                                snapshot.name,
                                currentIndex + 1,
                                affectedName,
                                keys,
                                current
                              )
                            }
                      }
                  }
                } else None

              val windowCascadeMergeShape: Option[WindowCascadeMergeShape] =
                if (
                  !windowStatementFastPath && FeatureGate.windowCascadeMergeEnabled(spark) &&
                  optimizeWindowRecompute &&
                  !windowSuffixSafe &&
                  boundedRankInsertSql.isEmpty
                )
                  buildWindowCascadeMergeShape(
                    mergeTargetId,
                    rewrittenSql,
                    viewDeltaPath
                  )
                else None
              var windowSinglePassPlan: Option[WindowSinglePassPlan] =
                if (
                  !windowStatementFastPath && windowCascadeMergeShape.isEmpty &&
                  FeatureGate.windowSinglePassReplaceEnabled(spark) &&
                  optimizeWindowRecompute &&
                  !windowSuffixSafe &&
                  boundedRankInsertSql.isEmpty
                )
                  buildWindowSinglePassPlan(
                    spark,
                    meta,
                    mergeTargetId,
                    rewrittenSql,
                    viewDeltaPath,
                    allowFullSnapshot = !propagation.requiresDmlInterception
                  )
                else None
              lazy val refinedWindowAffectedSql: Option[String] =
                windowCascadeMergeShape.filter(_ => preparedSourceAdvance.isEmpty).flatMap { shape =>
                  profile.timeStep("generate_refresh_sql.affected_join_prune") {
                    WindowJoinAffectedKeys
                      .query(spark, meta.querySql, meta.sourceTables, shape.affectedCol, currentRelations)
                      .map(body => s"CREATE OR REPLACE TEMPORARY VIEW ${quoteCol(shape.affectedViewName)} AS\n$body")
                  }
                }
              // Each source's signed CDF rows are registered once, under a unique short name,
              // so the staged-row derivation reads every changed input of the batch.
              lazy val cdfDeltaViewsCoverSources = {
                val bySource = cdfChangeBatches.groupBy(_.baseTable)
                bySource.size == meta.sourceTables.size && bySource.values.forall { batches =>
                  batches.size == 1 && registeredCdfDeltaViews.get(batches.head).exists { view =>
                    tempViewShortNames.count(short => view.name.equalsIgnoreCase(s"openivm_delta_$short")) == 1
                  }
                }
              }
              lazy val derivedWindowKeys =
                if (
                  (propagation.requiresDmlInterception ||
                    (propagation.requiresMvCdf && cdfRebaselineReasons.isEmpty &&
                      cdfChangeBatches.size == changeBatches.size &&
                      (meta.sourceTables.size == 1 || cdfDeltaViewsCoverSources))) && preparedSourceAdvance.isEmpty &&
                  layoutBatches.isEmpty && stateLag.isEmpty && executionSnapshotPinsByQualified.isEmpty
                )
                  windowCascadeMergeShape.flatMap { shape =>
                    shape.affectedStmtIdx
                      .filter { idx =>
                        """(?is)\bAS\s+WITH\s+openivm_window_current\s+AS\s*\(""".r
                          .findFirstIn(rewrittenSql(idx))
                          .isDefined
                      }
                      .flatMap { _ =>
                        WindowActiveKeys.deriveFromStagedRows(
                          spark,
                          meta.querySql,
                          meta.sourceTables,
                          stripSqlIdent(shape.affectedCol),
                          if (propagation.requiresDmlInterception || meta.sourceTables.size != 1) None
                          else
                            meta.sourceTables.headOption.filter { source =>
                              MvCatalog
                                .lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(source))
                                .exists(_.refreshType == RefreshTypeCode.FullRefresh)
                            },
                          joinedCut.bind
                        )
                      }
                  }
                else None
              lazy val compiledCompositeKeys = WindowResultDiffProgram.compositeKeys(
                rewrittenSql.map(SparkRefreshRewriter.stripExecutionMarker),
                name.table,
                sqlIdent(mergeTargetId)
              )
              val compositeKeys =
                if (
                  meta.refreshType == RefreshTypeCode.WindowPartition && propagation.requiresMvCdf &&
                  !propagation.requiresDmlInterception && preparedSourceAdvance.isEmpty && stateLag.isEmpty &&
                  layoutBatches.isEmpty && executionSnapshotPinsByQualified.isEmpty && cdfRebaselineReasons.isEmpty &&
                  cdfChangeBatches.nonEmpty && cdfChangeBatches.size == changeBatches.size &&
                  FeatureGate.windowCascadeMergeEnabled(spark) && !windowStatementFastPath && !windowSuffixSafe &&
                  boundedRankInsertSql.isEmpty && windowSinglePassPlan.isEmpty && windowCascadeMergeShape.isEmpty
                )
                  compiledCompositeKeys
                    .flatMap { plan =>
                      val changed = cdfChangeBatches.map(_.baseTable).toSet
                      // The refresh holds the verified upstream MV locks. External
                      // writes to ordinary tables cannot use the lookup proof.
                      val lockedLookups =
                        if (changed.size <= 1) Set.empty[String]
                        else
                          changed.filter { source =>
                            MvCatalog
                              .lookupForRelation(spark, spark.sessionState.sqlParser.parseTableIdentifier(source))
                              .isDefined
                          }
                      WindowActiveKeys
                        .keysFromChangedWindowInput(
                          spark,
                          meta.querySql,
                          meta.sourceTables,
                          changed,
                          plan.columns,
                          lockedLookups,
                          joinedCut.bind
                        )
                        .map(rows => plan -> rows)
                    }
                else None
              val compositeMerge = compositeKeys.flatMap { case (plan, rows) =>
                val target = spark.table(sqlIdent(mergeTargetId)).schema
                if (
                  !plan.columns
                    .forall(k => target.fields.exists(f => f.name == k && f.dataType == rows.schema(k).dataType))
                ) None
                else
                  Try(
                    WindowActiveKeys.keyedReplaceMerge(
                      sqlIdent(mergeTargetId),
                      target,
                      rows.schema,
                      s"SELECT * FROM ${quoteCol(s"openivm_new_${name.table}")}",
                      plan.view,
                      plan.columns
                    )
                  ).toOption
              }
              val windowCurrentPath = s"$viewDeltaPath-window-current"
              val windowCurrentRef  = s"delta.${quoteCol(windowCurrentPath)}"
              lazy val sharedWindowCurrent =
                if (
                  meta.refreshType == RefreshTypeCode.WindowPartition && reusedSnapshots.nonEmpty &&
                  windowSinglePassPlan.isEmpty && compositeMerge.isEmpty
                )
                  WindowResultDiffProgram.shareCurrent(
                    rewrittenSql.map(SparkRefreshRewriter.stripExecutionMarker),
                    name.table,
                    sqlIdent(mergeTargetId),
                    windowCurrentRef
                  )
                else None
              def stableWindowSnapshot(query: LogicalPlan): Boolean =
                MvDeterminism.varyingExpressions(query).isEmpty &&
                  !query.exists(_.expressions.exists(_.exists(FullSourceSnapshot.changesWithoutCommit)))

              def stageSharedWindowCurrent(idx: Int): Option[WindowResultDiffProgram.SharedCurrent] =
                sharedWindowCurrent
                  .filter(_.affected == idx)
                  .filter { plan =>
                    Try {
                      stableWindowSnapshot(spark.sql(plan.query).queryExecution.analyzed)
                    }.getOrElse(false)
                  }
                  .map { plan =>
                    recomputeSnapshotPaths += windowCurrentPath
                    withPlanTimeBroadcastDisabled {
                      executeSqlAt(
                        s"CREATE TABLE $windowCurrentRef USING DELTA AS ${plan.query}",
                        idx,
                        sourceIndex = Some(idx),
                        sourceDispatchRule = "stage-window-current-snapshot@1"
                      )
                    }
                    profile.appendStep("window_result_diff_shared_current", "", 0L)
                    plan
                  }
              var windowCascadeMergePlan: Option[WindowCascadeMergePlan] = None
              var disjointWindowDelete: Option[Int]                      = None
              val globalWindowSnapshotTarget =
                if (windowSinglePassPlan.isDefined && rewrittenSql.exists(isWholeWindowDeleteSql(_, mergeTargetId)))
                  Some(mergeTargetId)
                else None

              // Resolve only this refresh's generated aliases, directly to the verified
              // end-version frames. A catalog temp view is not proof of a locked input.
              def collectedWindow(sql: String): Option[LogicalPlan] =
                AppendOnlyProjection.analyzeWithResolvedSources(spark, sql, currentSourceRelations, currentRelations)

              // A single-reader window can register the analyzed SELECT so
              // looking up the snapshot and executing the replacement do not each
              // re-resolve the same sources. Keep the normal SQL path for any other form.
              def bindWindowSnapshot(sql: String, idx: Int): Boolean = {
                val snapshot = s"openivm_new_${name.table}"
                val prefix   = s"CREATE OR REPLACE TEMPORARY VIEW $snapshot AS"
                if (!sql.startsWith(prefix) || lockedInputs.isEmpty || SparkTimeTravelSql.hasSnapshotPin(sql))
                  return false
                val body = sql.substring(prefix.length).trim
                val plan =
                  if (currentRelations.nonEmpty) collectedWindow(body)
                  else AppendOnlyProjection.analyzeWithResolvedSources(spark, body, lockedInputs)
                plan.filter(stableWindowSnapshot).exists { query =>
                  val ranked = if (groupRepairEnabled) UnionKeyLookups.ranked(query) else None
                  if (ranked.isDefined) profile.appendStep("window_union_rank_lookup", "", 0L)
                  val rows = org.apache.spark.sql.openivm.StreamingDatasetAccess.ofRows(spark, ranked.getOrElse(query))
                  sourceSnapshotTempViews += snapshot
                  rows.createOrReplaceTempView(snapshot)
                  logSkippedStmt(idx, "window_snapshot_bound")
                  true
                }
              }

              val compactWindowSnapshot = spark.sparkContext.getConf.getBoolean(WindowCompactSnapshot.Config, false) &&
                globalWindowSnapshotTarget.nonEmpty && propagation.requiresMvCdf && !propagation.requiresDmlInterception &&
                changeBatches.size == 1 && cdfChangeBatches.size == 1 && meta.sourceTables == cdfChangeBatches.map(
                  _.baseTable
                ) &&
                layoutBatches.isEmpty && stateLag.isEmpty && preparedSourceAdvance.isEmpty &&
                executionSnapshotPinsByQualified.isEmpty && cdfRebaselineReasons.isEmpty
              def tryCompactWindowSnapshot(idx: Int): Boolean = {
                val batch = cdfChangeBatches.head
                val rows = profile.timeStep("window_compact_snapshot_plan") {
                  freshSchemas.get(batch.baseTable).flatMap { schema =>
                    WindowCompactSnapshot.rows(
                      spark,
                      meta.querySql,
                      batch.baseTable,
                      schema,
                      batch.endVersionInclusive,
                      spark.table(sqlIdent(mergeTargetId)).schema
                    )
                  }
                }
                rows.exists { current =>
                  val snapshot = s"openivm_new_${name.table}"
                  sourceSnapshotTempViews += snapshot
                  current.createOrReplaceTempView(snapshot)
                  logSkippedStmt(idx, "window_compact_snapshot")
                  profile.appendStep("window_compact_snapshot", "", 0L)
                  true
                }
              }

              // The native whole-target fallback can hide a usable key. Only
              // attempt this for snapshots with a complete and pinned CDF.
              def tryWindowSlice(idx: Int): Boolean = {
                if (
                  globalWindowSnapshotTarget.isEmpty || !groupRepairEnabled || !cdfAppendAllowed ||
                  filteredBackingCascade || wrapperResets.nonEmpty || staticSettingsChanged || replaceBatch ||
                  meta.lastVersion < 0L || changedInputs.isEmpty || changedInputs.size != changeBatches.size ||
                  !cdfChangeBatches.forall(b => b.hasBaseline && meta.sourceTables.contains(b.baseTable))
                ) return false
                lazy val query =
                  if (meta.usesBackingDataTable)
                    meta.properties
                      .get(SparkExpressionPrepass.RestoredInitialLoadProperty)
                      .map(analyzeForRepair)
                      .getOrElse(signedPlan)
                  else signedPlan
                val repair = profile.timeStep("window_slice_analysis") {
                  UnionRepairKeys.windowSlices(
                    spark,
                    query,
                    meta.sourceTables,
                    changedInputs.keySet,
                    unlockedInputs.map { case (s, id) => bindInput(s, id) },
                    lockedInputs,
                    changedRows
                  )
                }
                repair match {
                  case Left(reason) =>
                    profile.appendStep("window_slice", s"rejected=$reason", 0L)
                    false
                  case Right(UnionRepairKeys.Slice(keys, current, restrict)) =>
                    val target = sqlIdent(mergeTargetId)
                    if (!UnionRepairKeys.matches(keys, current, spark.table(target).schema)) {
                      profile.appendStep("window_slice", "rejected=target_schema", 0L)
                      return false
                    }
                    val predicate = profile.timeStep("window_slice_predicate") {
                      val probe =
                        if (keys.queryExecution.analyzed.exists(_.isInstanceOf[Join]))
                          CompactCdfWrite.forLookupKeys(keys).map { packed =>
                            profile.appendStep("coalesced_window_keys", "", 0L)
                            packed
                          }
                        else None
                      hashedKeyPredicate(probe.getOrElse(keys))
                    }
                    withPlanTimeBroadcastDisabled {
                      predicate match {
                        case Some(filter) =>
                          profile.timeStep("window_slice_replace") {
                            if (filter != "false") overwriteKeySlice(restrict(filter), filter)
                          }
                        case None =>
                          profile.timeStep("window_slice_merge") {
                            WindowActiveKeys.replaceKeys(target, keys, UnionRepairKeys.restrict(current, keys))
                          }
                      }
                    }
                    advanceStmtCounterPast(idx)
                    true
                }
              }

              // The native program recomputes the whole target when any source, changed or
              // not, lacks a window partition column. Replace only the partitions the changed
              // sources can reach, and among those only the keys whose rows differ.
              def tryWindowActiveKeys(idx: Int): Boolean = {
                val activeKeysEnabled = spark.sparkContext.getConf.getBoolean(WindowActiveKeysEnabledKey, false)
                val duplicateInsertsEnabled =
                  spark.sparkContext.getConf.getBoolean(WindowDuplicateInsertsKey, false)
                if ((!activeKeysEnabled && !duplicateInsertsEnabled) || globalWindowSnapshotTarget.isEmpty)
                  return false
                def reject(reason: String): Boolean = {
                  profile.appendStep("window_active_keys", s"rejected=$reason", 0L)
                  false
                }
                if (propagation.requiresDmlInterception) return reject("dml_interception")
                if (cdfChangeBatches.isEmpty || cdfChangeBatches.size != changeBatches.size)
                  return reject("change_feed_coverage")
                if (
                  layoutBatches.nonEmpty || preparedSourceAdvance.nonEmpty || stateLag.nonEmpty ||
                  refreshResolvedPins.nonEmpty || cdfRebaselineReasons.nonEmpty
                ) return reject("pinned_or_rebaselined")
                val bySource = cdfChangeBatches.groupBy(_.baseTable)
                if (bySource.values.exists(_.size != 1)) return reject("multiple_batches_per_source")
                // The signed delta view of each source covers its whole batch only when its
                // short name is unique among the registered views.
                val deltaViews = bySource.map { case (source, batches) =>
                  source -> registeredCdfDeltaViews.get(batches.head).map(_.name).filter { view =>
                    tempViewShortNames.count(short => view.equalsIgnoreCase(s"openivm_delta_$short")) == 1
                  }
                }
                if (deltaViews.values.exists(_.isEmpty)) return reject("delta_view_coverage")
                val changedSources = profile.timeStep("window_active_keys_sources") {
                  bySource.toSeq.collect {
                    case (source, batches)
                        if !cdfBatchVerdicts.get(source).contains(BatchVerdict.Noop) &&
                          (cdfBatchVerdicts.get(source).contains(BatchVerdict.InsertOnly) ||
                            cdfSourceBatchesHaveNetChanges(
                              spark,
                              batches,
                              joinedCut.snapshots,
                              byteExactText = textCut.nonEmpty,
                              aged = agedFeeds
                            )) =>
                      source
                  }
                }
                // Insertions that only repeat rows their sources already hold cannot change a
                // result that reads those sources through a dedupe: skip the whole program.
                if (
                  duplicateInsertsEnabled && changedSources.nonEmpty &&
                  changedSources.forall(source => cdfBatchVerdicts.get(source).contains(BatchVerdict.InsertOnly))
                ) {
                  val outcome = profile.timeStep("window_duplicate_inserts_check") {
                    WindowDuplicateInserts
                      .plan(spark, meta.querySql, meta.sourceTables, changedSources)
                      .map { arms =>
                        arms.map { arm =>
                          // The source as of the batch end: later commits must not count as held rows.
                          val end = bySource(arm.source).head.endVersionInclusive
                          val current = MvProjectionSource
                            .readProjection(spark, spark.table(arm.source), Map("versionAsOf" -> end.toString))
                            .getOrElse(spark.sql(s"SELECT * FROM ${arm.source} VERSION AS OF $end"))
                          arm -> WindowDuplicateInserts.check(
                            spark,
                            current,
                            deltaViews(arm.source).get,
                            arm.columns,
                            CdfChangePropagation.SignColumn
                          )
                        }
                      }
                  }
                  outcome match {
                    case Right(checks) if checks.forall(_._2.proven) =>
                      profile.appendStep(
                        "window_duplicate_inserts",
                        s"proven;sources=${checks.size};inserted=${checks.map(_._2.insertedRows).sum};" +
                          s"columns=${checks.map(_._1.columns.size).sum}",
                        0L
                      )
                      logSkippedStmt(idx, "window_duplicate_inserts_unchanged")
                      cascadeProducedChanges = false
                      RefreshPerf.emit(refreshId, viewLabel, "fast_path", "outcome='window_duplicate_inserts'")
                      return true
                    case Right(checks) =>
                      val failed = checks.find(!_._2.proven).get
                      profile.appendStep(
                        "window_duplicate_inserts",
                        s"rejected=${failed._2.reason};source=${failed._1.source}",
                        0L
                      )
                    case Left(reason) =>
                      profile.appendStep("window_duplicate_inserts", s"rejected=$reason", 0L)
                  }
                }
                if (!activeKeysEnabled) return false
                val plan = profile.timeStep("window_active_keys_plan") {
                  WindowActiveKeys.plan(spark, meta.querySql, meta.sourceTables, changedSources)
                } match {
                  case Left(reason) => return reject(reason)
                  case Right(p)     => p
                }
                val targetRef = MvCommandHelper.sqlIdent(mergeTargetId)
                val newView   = s"openivm_new_${name.table}"
                if (!spark.catalog.tableExists(newView)) return reject("missing_new_snapshot")
                val targetSchema = spark.table(targetRef).schema
                if (
                  !WindowActiveKeys.comparable(targetSchema, plan.keys) ||
                  spark.table(quoteCol(newView)).schema.fieldNames.toSeq != targetSchema.fieldNames.toSeq
                ) return reject("schema")

                val keysView    = s"openivm_active_keys_${name.table}"
                val scopedView  = s"openivm_active_new_${name.table}"
                val changedView = s"openivm_active_changed_${name.table}"
                sourceSnapshotTempViews ++= Seq(keysView, scopedView, changedView)
                def uncache(view: String): Unit =
                  try spark.catalog.uncacheTable(view)
                  catch { case NonFatal(_) => () }
                try {
                  WindowActiveKeys
                    .keysFrame(
                      spark,
                      plan,
                      source => deltaViews(source).get,
                      netSources = changedSources.filterNot { source =>
                        cdfBatchVerdicts.get(source).contains(BatchVerdict.InsertOnly)
                      }.toSet,
                      signColumn = CdfChangePropagation.SignColumn,
                      timestampColumn = CdfChangePropagation.TimestampColumn
                    )
                    .createOrReplaceTempView(keysView)
                  executeSqlAt(s"CACHE TABLE ${quoteCol(keysView)}", idx)
                  val affected = executeSqlRowsAt(s"SELECT count(*) FROM ${quoteCol(keysView)}", idx).head.getLong(0)
                  // Broadcast only the cached key relation, only when refresh broadcasts are
                  // enabled and its measured size is under the configured threshold; every
                  // other join keeps the refresh policy.
                  val threshold = FeatureGate.adaptiveBroadcastThresholdBytes(
                    spark.sparkContext.getConf,
                    spark.conf
                      .getOption("spark.sql.autoBroadcastJoinThreshold")
                      .flatMap(v => scala.util.Try(v.toLong).toOption)
                  )
                  val broadcast = FeatureGate.adaptiveBroadcastEnabled(spark) &&
                    spark.table(quoteCol(keysView)).queryExecution.optimizedPlan.stats.sizeInBytes <= BigInt(threshold)
                  // Keys that cover most of the target cost more than the whole-target rewrite
                  // they replace (a scoped recompute plus a diff of nearly every row).
                  val storedAffected = withPlanTimeBroadcastDisabled {
                    executeSqlRowsAt(
                      s"SELECT count(*) FROM (${WindowActiveKeys.semiJoinSql(targetRef, keysView, plan.keys, broadcast)})",
                      idx
                    ).head.getLong(0)
                  }
                  val targetRows =
                    scala.util
                      .Try(
                        SparkDeltaStatsService
                          .forRefresh()
                          .statsFor(spark, mergeTargetId.unquotedString)
                          .tableStats
                          .rowCount
                      )
                      .getOrElse(-1L)
                  if (targetRows > 0 && storedAffected.toDouble > WindowActiveKeysMaxFraction * targetRows) {
                    profile.appendStep(
                      "window_active_keys",
                      s"rejected=affected_fraction;affected=$affected;stored_rows=$storedAffected;target_rows=$targetRows",
                      0L
                    )
                    return false
                  }
                  var underWindow = false
                  withPlanTimeBroadcastDisabled {
                    val (scoped, placed) =
                      WindowActiveKeys.scoped(spark, quoteCol(newView), keysView, plan.keys, broadcast)
                    underWindow = placed
                    scoped.createOrReplaceTempView(scopedView)
                    executeSqlAt(s"CACHE TABLE ${quoteCol(scopedView)}", idx)
                    val stored = spark.sql(WindowActiveKeys.semiJoinSql(targetRef, keysView, plan.keys, broadcast))
                    WindowActiveKeys
                      .changedKeys(spark.table(quoteCol(scopedView)), stored, plan.keys)
                      .createOrReplaceTempView(changedView)
                    executeSqlAt(s"CACHE TABLE ${quoteCol(changedView)}", idx)
                  }
                  val changedCount =
                    executeSqlRowsAt(s"SELECT count(*) FROM ${quoteCol(changedView)}", idx).head.getLong(0)
                  val write =
                    if (changedCount == 0) {
                      logSkippedStmt(idx, "window_active_keys_unchanged")
                      cascadeProducedChanges = false
                      "none"
                    } else {
                      val replacement =
                        WindowActiveKeys.semiJoinSql(quoteCol(scopedView), changedView, plan.keys, broadcast)
                      val literal = WindowActiveKeys.literalPredicate(
                        spark.table(quoteCol(changedView)),
                        plan.keys,
                        CdfWindowReplaceMaxLiteralKeys,
                        WindowReplaceMaxPredicateBytes
                      )
                      val (sql, kind) = literal match {
                        case Some(predicate) =>
                          s"""|INSERT INTO delta.`${meta.location.replace("`", "``")}`
                              |REPLACE WHERE $predicate
                              |$replacement""".stripMargin -> "replace_where"
                        case None =>
                          WindowActiveKeys.keyedReplaceMerge(
                            targetRef,
                            targetSchema,
                            spark.table(quoteCol(changedView)).schema,
                            replacement,
                            changedView,
                            plan.keys
                          ) -> "merge"
                      }
                      withPlanTimeBroadcastDisabled {
                        if (propagation.requiresMvCdf) executeCdfWindowWrite(sql, idx)
                        else executeSqlAt(sql, idx)
                      }
                      kind
                    }
                  profile.appendStep(
                    "window_active_keys",
                    s"eligible;keys=${plan.keys.mkString("+")};changed_sources=${changedSources.size};" +
                      s"arms=${plan.arms.size};affected=$affected;stored_rows=$storedAffected;target_rows=$targetRows;" +
                      s"changed=$changedCount;broadcast=$broadcast;" +
                      s"under_window=$underWindow;" +
                      s"write=$write",
                    0L
                  )
                  RefreshPerf.emit(refreshId, viewLabel, "fast_path", s"outcome='window_active_keys_$write'")
                  true
                } finally Seq(changedView, scopedView, keysView).foreach(uncache)
              }

              val windowCascadeCtasIdx =
                rewrittenSql.indexWhere(isRawWindowSnapshotCtas(_, viewDeltaPath, globalWindowSnapshotTarget))
              val windowInsertIdx = rewrittenSql.indexWhere(isWindowNewSnapshotInsertSql(_, mergeTargetId))
              lazy val earlyDisjointWindow =
                if (
                  lockedUpstreams.isEmpty || stateLag.nonEmpty || layoutBatches.nonEmpty ||
                  cdfRebaselineReasons.nonEmpty || executionSnapshotPinsByQualified.nonEmpty ||
                  !spark.sparkContext.getConf.getBoolean("spark.openivm.refresh.windowUpstreamDisjoint.enabled", true)
                ) None
                else
                  for {
                    shared    <- sharedWindowCurrent
                    previous  <- shared.previousQuery
                    composite <- compiledCompositeKeys.filter(_.columns.toSet == previous._2.toSet)
                    if composite.index == shared.affected && composite.delete + 1 == windowInsertIdx
                    stages = Set(shared.affected, shared.old, shared.replacement, composite.delete)
                    // Only the recognized snapshots, two writes, and CDF-owned cascade may be skipped.
                    if rewrittenSql.indices.forall { i =>
                      stages.contains(i) || i == windowInsertIdx || i == windowCascadeCtasIdx ||
                      (i > windowInsertIdx && rewrittenSql(i).trim
                        .toUpperCase(java.util.Locale.ROOT)
                        .startsWith("DROP VIEW IF EXISTS "))
                    }
                    current <- profile.timeStep("window_upstream_disjoint_probe") {
                      Try {
                        val rows =
                          if (currentRelations.isEmpty) Some(spark.sql(shared.query))
                          else
                            collectedWindow(shared.query).map { plan =>
                              org.apache.spark.sql.openivm.StreamingDatasetAccess.ofRows(spark, plan)
                            }
                        rows.filter { input =>
                          val current = input.queryExecution.analyzed
                          val stored  = spark.sql(previous._1)
                          current.output.map(a => a.name -> a.dataType) ==
                            stored.schema.fields.toSeq.map(f => f.name -> f.dataType) &&
                            stableWindowSnapshot(current) &&
                            WindowActiveKeys.disjointUpstreamTimestamps(
                              spark,
                              current,
                              stored,
                              lockedUpstreams.map(_.deltaLogDataPath).toSet
                            )
                        }
                      }.toOption.flatten
                    }
                  } yield (shared.query, stages, current)

              def writeDisjointWindow(idx: Int, read: String)(rows: => DataFrame): Unit = {
                advanceStmtCounterPast(idx)
                val kind      = "replace_where_overwrite"
                val log       = fullRefreshReplaceWhereWriterLog(meta.location, read)
                val order     = qlogOrder.getAndIncrement()
                val started   = System.nanoTime()
                var succeeded = false
                try {
                  profile.timeStep("execute_refresh_sql_stmt", s"statement=${idx + 1};stmt_kind=$kind") {
                    RefreshPerf.timeStmt(refreshId, viewLabel, idx, kind) {
                      withPlanTimeBroadcastDisabled {
                        // The Delta writer preserves clustering metadata on a full replace.
                        val original = rows
                        val compact = IntervalGridJoin.rewrite(
                          original,
                          DeltaTableVersion
                            .deltaLogOption(spark, meta.location)
                            .exists(_.update().metadata.partitionColumns.isEmpty)
                        )
                        if (compact.isDefined) profile.appendStep("window_interval_grid", "", 0L)
                        compact
                          .map(_.rows)
                          .getOrElse(original)
                          .write
                          .format("delta")
                          .mode("overwrite")
                          .option("replaceWhere", "true")
                          .option(
                            "userMetadata",
                            DeltaCommitClassifier.tagged(original.sparkSession, DeltaCommitClassifier.WindowCdfCommit)
                          )
                          .save(meta.location)
                        if (profile.isActive) compact.foreach { grid =>
                          val shape  = CreateLoadShape.parallelismDetail(spark)
                          val layout = CreateLoadShape.outputLayout(spark, meta.location)
                          profile.appendStep("window_grid_writers", s"tasks=${grid.writers};$shape;$layout", 0L)
                        }
                      }
                    }
                  }
                  succeeded = true
                  OpenIvmMetrics.recordWriterMetricsUnavailable(kind)
                  profile.appendStep("window_result_diff_disjoint_replace", "", 0L)
                } finally {
                  val ms = (System.nanoTime() - started) / 1000000L
                  sqlLog.record("rewritten_stmt", order, 0, kind, log, ms, succeeded = succeeded)
                }
              }
              // A direct target write can read the recomputed rows without writing a signed
              // snapshot first when no downstream view or statement consumes that snapshot.
              lazy val unconsumedWindowCascade =
                propagation.requiresDmlInterception && preparedSourceAdvance.isEmpty &&
                  windowCascadeCtasIdx > windowInsertIdx && windowInsertIdx >= 0 && provenTerminal &&
                  !rewrittenSql.zipWithIndex.exists { case (sql, idx) =>
                    idx != windowCascadeCtasIdx && sql.contains(viewDeltaPath)
                  }
              // Under DML interception a consumed cascade snapshot also proves a net-zero
              // replacement, so it takes precedence over caching the new snapshot.
              def useCascadeFirstWindowPlan: Boolean =
                windowSinglePassPlan.exists(_.isInstanceOf[WindowSinglePassWrite]) &&
                  propagation.requiresDmlInterception && !unconsumedWindowCascade &&
                  windowCascadeCtasIdx > windowInsertIdx &&
                  windowInsertIdx >= 0
              var deferredWindowTargetSql: Option[(Int, String)] = None
              val cdfWindowNetChangeProbeEligible =
                !propagation.requiresDmlInterception && layoutBatches.isEmpty &&
                  downstreamSourceKeysForThisMv.nonEmpty &&
                  cdfChangeBatches.size == changeBatches.size &&
                  cdfChangeBatches.nonEmpty &&
                  !cdfBatchVerdicts.values.forall(_ == BatchVerdict.InsertOnly)
              var cdfWindowNetChangeProbeCompleted = false
              var skipCdfWindowRefresh             = false

              // A CDF batch can contain several real commits whose signed source
              // rows cancel exactly. Probe only for a downstream feed and after the
              // bounded-key direct write has been selected: terminal and fallback
              // window plans must not pay for an extra source CDF scan and shuffle.
              def detectNetZeroDirectCdfWindow(): Unit =
                if (
                  !cdfWindowNetChangeProbeCompleted &&
                  cdfWindowNetChangeProbeEligible &&
                  windowSinglePassPlan.exists(_.isInstanceOf[WindowSinglePassWrite])
                ) {
                  cdfWindowNetChangeProbeCompleted = true
                  val hasNetChanges =
                    profile.timeStep("metadata_pre_sql", "phase=cdf_window_net_change_probe") {
                      RefreshPerf.timePhase(refreshId, viewLabel, "cdf_window_net_change_probe") {
                        cdfBatchesHaveNetChanges(
                          spark,
                          cdfChangeBatches,
                          registeredCdfDeltaViews.toMap,
                          tempViewShortNames.toVector
                        )
                      }
                    }
                  if (!hasNetChanges) {
                    skipCdfWindowRefresh = true
                    cascadeProducedChanges = false
                    RefreshPerf.emit(refreshId, viewLabel, "fast_path", "outcome='cdf_net_zero_fast_exit'")
                    logInfo(
                      s"[openivm-mv] refresh view='${sqlIdent(name)}' refresh_type='${meta.refreshTypeName}' " +
                        "outcome='cdf_net_zero_fast_exit'"
                    )
                  }
                }

              def activateMaterializedWindowKeys(shape: WindowCascadeMergeShape, stmtIdx: Int): Unit = {
                MvCommandHelper.pinTempViewPlan(spark, shape.affectedViewName)
                executeSqlAt(s"CACHE TABLE ${quoteCol(shape.affectedViewName)}", stmtIdx)
                materializedWindowAffectedView = Some(shape.affectedViewName)
                windowSinglePassPlan =
                  if (FeatureGate.windowSinglePassReplaceEnabled(spark))
                    withPlanTimeBroadcastDisabled {
                      buildWindowSinglePassPlanFromMaterializedKeys(
                        spark,
                        meta,
                        mergeTargetId,
                        shape.affectedViewName,
                        shape.affectedCol,
                        shape.partitionCol,
                        viewDeltaPath
                      ).orElse {
                        if (!propagation.requiresDmlInterception || unconsumedWindowCascade)
                          buildWindowPartitionMerge(spark, mergeTargetId, shape, rewrittenSql(shape.deleteStmtIdx))
                        else None
                      }
                    }
                  else None
                if (windowSinglePassPlan.isEmpty) {
                  windowCascadeMergePlan = buildWindowCascadeMergePlan(spark, mergeTargetId, shape, viewDeltaPath)
                }
                detectNetZeroDirectCdfWindow()
                logInfo(
                  s"[openivm-mv] refresh view='${sqlIdent(name)}' " +
                    s"outcome='window_affected_keys_materialized' key_view='${shape.affectedViewName}'"
                )
              }

              windowCascadeMergeShape.filter(_.affectedStmtIdx.isEmpty).foreach { shape =>
                executeSqlAt(refinedWindowAffectedSql.getOrElse(shape.affectedCreateSql.get), shape.deleteStmtIdx)
                activateMaterializedWindowKeys(shape, shape.deleteStmtIdx)
              }
              detectNetZeroDirectCdfWindow()

              def registerAppendDelta(input: WindowAppendCandidates, idx: Int): Unit = {
                val rows =
                  if (propagation.requiresDmlInterception) input.rows
                  else
                    profile.timeStep("window_rank_candidates") { WindowRankOne.plannedCandidates(input.rows) }
                rows.createOrReplaceTempView(input.deltaName)
                sourceSnapshotTempViews += input.deltaName
                if (propagation.requiresDmlInterception) executeSqlAt(s"CACHE TABLE ${quoteCol(input.deltaName)}", idx)
              }

              def publishCdfWinners(input: WindowAppendCandidates, target: String, idx: Int)(onTie: => Unit): Unit = {
                val flag    = quoteCol(input.storedFlag)
                val changed = quoteCol(input.changedName)
                def result(outcome: String): Unit = {
                  profile.appendStep("window_cdf_winners", outcome, 0L)
                  if (cdfRankedWindowAppend && outcome != "tie")
                    profile.appendStep("window_cdf_multi_source_append", "", 0L)
                  RefreshPerf.emit(
                    refreshId,
                    viewLabel,
                    "fast_path",
                    s"outcome='window_cdf_append_winners' action=$outcome"
                  )
                }
                def write(stored: String): Unit = {
                  val candidates = profile.timeStep("window_winner_candidates") {
                    spark.sql(
                      WindowRankOne.changedWinnersSql(input.shape, input.columns, stored, input.deltaName, flag)
                    )
                  }
                  WindowRankOne.withStagedChanges(candidates)(publish)
                }
                def publish(winners: DataFrame): Unit = {
                  winners.createOrReplaceTempView(input.changedName)
                  sourceSnapshotTempViews += input.changedName
                  val keys = input.shape.keys.map(quoteCol).mkString(", ")
                  val summary = executeSqlRowsAt(
                    s"SELECT MAX(n), MAX(action) FROM (SELECT count(*) n, MAX($flag) action FROM $changed GROUP BY $keys) ranked",
                    idx
                  ).head
                  if (summary.isNullAt(0)) result("unchanged")
                  else if (summary.getLong(0) > 1 || summary.getInt(1) == 2) {
                    result("tie")
                    onTie
                  } else {
                    val append = summary.getInt(1) == 0
                    val write = if (append) {
                      val cols = input.columns.map(quoteCol).mkString(", ")
                      s"INSERT INTO $target SELECT $cols FROM $changed"
                    } else WindowRankOne.appendMergeSql(target, input.columns, input.shape, input.changedName)
                    val overrides =
                      if (append) Map.empty[String, String] else smallTargetWriteConf(spark, meta.location, "merge")
                    withPlanTimeBroadcastDisabled {
                      withSessionConf(spark, overrides) { executeSqlAt(write, idx) }
                    }
                    result(if (append) "append" else "upsert")
                  }
                }
                if (cdfRankedWindowAppend && spark.sessionState.conf.runtimeFilterBloomFilterEnabled) {
                  WindowRankOne.withStagedChanges(spark.table(quoteCol(input.deltaName))) { changes =>
                    val filtered = profile.timeStep("window_rank_prefilter") {
                      WindowRankOne.filterStored(spark.table(target), changes, input.shape)
                    }
                    filtered.createOrReplaceTempView(input.bestName)
                    sourceSnapshotTempViews += input.bestName
                    changes.createOrReplaceTempView(input.deltaName)
                    write(quoteCol(input.bestName))
                  }
                } else write(target)
              }

              def countTiedAppendKeys(input: WindowAppendCandidates, storedView: String, idx: Int): Long = {
                val bestBody = WindowRankOne.bestCandidatesSql(
                  input.shape,
                  input.columns,
                  storedView,
                  input.deltaName,
                  quoteCol(input.storedFlag)
                )
                executeSqlAt(s"CREATE OR REPLACE TEMPORARY VIEW ${quoteCol(input.bestName)} AS $bestBody", idx)
                sourceSnapshotTempViews += input.bestName
                executeSqlAt(s"CACHE TABLE ${quoteCol(input.bestName)}", idx)
                val keys = input.shape.keys.map(quoteCol).mkString(", ")
                executeSqlRowsAt(
                  s"SELECT count(*) FROM (SELECT $keys FROM ${quoteCol(input.bestName)} " +
                    s"GROUP BY $keys HAVING count(*) > 1) openivm_tied_keys",
                  idx
                ).head.getLong(0)
              }

              def registerAppendWinners(input: WindowAppendCandidates, outputView: String, idx: Int): Unit = {
                val projection = input.columns.map(quoteCol).mkString(", ")
                executeSqlAt(
                  s"CREATE OR REPLACE TEMPORARY VIEW ${quoteCol(outputView)} AS " +
                    s"SELECT $projection FROM ${quoteCol(input.bestName)} WHERE NOT ${quoteCol(input.storedFlag)}",
                  idx
                )
              }

              // A projection of MAX_BY groups joined on the common key has one
              // row per base group. Appends cannot remove a base group, so the
              // repaired groups can replace their prior winners in one write.
              val winnerMerge = keyedMaxBy.filter(_ => cdfCurrentDiffMerge && batchInsertOnly).flatMap { plan =>
                SparkRefreshRewriter
                  .terminalCurrentDiff(rewritten.statements, mergeTargetId, name.table, meta.location, meta.lastVersion)
                  .collect {
                    case (stage, Seq(column), affected)
                        if stage.name == plan.currentName && affected == plan.affectedName &&
                          plan.keys.columns.toSeq == Seq(column) &&
                          CdfNetChangeGrouping.lossless(plan.keys.schema.head.dataType) &&
                          plan.current.schema.map(f => f.name -> f.dataType) ==
                          spark.table(sqlIdent(mergeTargetId)).schema.map(f => f.name -> f.dataType) &&
                          DeltaTableVersion.requireLatest(spark, meta.location) == meta.lastVersion =>
                      val key = quoteCol(column)
                      val sql = s"MERGE INTO ${sqlIdent(mergeTargetId)} AS v USING ${quoteCol(stage.name)} AS d " +
                        s"ON v.$key <=> d.$key WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *"
                      (sql, Seq(stage.name), Some(plan.current))
                  }
              }
              val terminalMerge = if (keyedMaxBy.isEmpty) terminalCurrentDiffMerge() else winnerMerge
              // The stepwise program writes the complete grouped snapshot and the changed
              // keys to Delta, then deletes and reinserts those keys. Comparing the snapshot
              // with the stored rows directly writes only the rows that differ.
              val groupDiff =
                if (
                  keyedMaxBy.isEmpty && terminalMerge.isEmpty && meta.refreshType == RefreshTypeCode.GroupRecompute &&
                  preparedSourceAdvance.isEmpty && stateLag.isEmpty && layoutBatches.isEmpty &&
                  executionSnapshotPinsByQualified.isEmpty && meta.lastVersion >= 0L &&
                  !propagation.requiresDmlInterception && propagation.requiresMvCdf && cdfChangeBatches.nonEmpty &&
                  cdfChangeBatches.size == changeBatches.size && cdfRebaselineReasons.isEmpty &&
                  !filteredBackingCascade && targetHasCdf
                )
                  SparkRefreshRewriter
                    .terminalCurrentDiff(
                      rewritten.statements,
                      mergeTargetId,
                      name.table,
                      meta.location,
                      meta.lastVersion
                    )
                    .flatMap { case (snapshot, _, _) =>
                      val target  = spark.read.format("delta").load(meta.location).schema
                      val current = spark.sql(snapshot.body)
                      if (
                        current.schema.map(f => f.name -> f.dataType) == target.map(f => f.name -> f.dataType) &&
                        RecomputeDiff.supports(target) &&
                        DeltaTableVersion.requireLatest(spark, meta.location) == meta.lastVersion
                      ) Some(current -> target)
                      else None
                    }
                else None
              val checkedWrite = winnerMerge.flatMap(_ => checkedWinners)
              val written = checkedWrite.exists { checked =>
                checked.write match {
                  case SharedMaxByAggregateRule.Unchanged =>
                    profile.appendStep("max_by_unchanged", "", 0L)
                    true
                  case SharedMaxByAggregateRule.Append =>
                    profile.timeStep("max_by_append") {
                      checked.rows.write.format("delta").mode("append").save(meta.location)
                    }
                    true
                  case SharedMaxByAggregateRule.Replace(writers, _) =>
                    profile.timeStep("max_by_checked_winners", s"writers=$writers") {
                      CompactCdfWrite.publishTerminal(checked.rows, meta, profile, writers)
                    }
                    true
                  case SharedMaxByAggregateRule.Merge =>
                    profile.appendStep("max_by_checked_changes", "", 0L)
                    false
                }
              }
              if (written) {
                cascadeProducedChanges = false
              } else if (groupDiff.isDefined) {
                val (current, target) = groupDiff.get
                val output            = new MvStateLag.ProjectionTarget(spark, name, meta)
                val prior   = spark.read.format("delta").option("versionAsOf", output.readVersion).load(meta.location)
                val changed = RecomputeDiff.changes(current, prior, target).persist()
                try {
                  val (shrunk, appended) = profile.timeStep("recompute_diff_write") {
                    RecomputeDiff.write(spark, meta.location, changed, target, Some(output))
                  }
                  projectionOutput = Some(output)
                  profile.appendStep("group_recompute_diff", s"shrunk_rows=$shrunk;appended_rows=$appended", 0L)
                } finally changed.unpersist()
                cascadeProducedChanges = false
              } else if (terminalMerge.isDefined) {
                val (merge, stages, reduced) = terminalMerge.get
                withPlanTimeBroadcastDisabled {
                  stages.zipWithIndex.foreach { case (stage, index) =>
                    sourceSnapshotTempViews += stage
                    if (index == 0 && reduced.isDefined) {
                      profile.timeStep(
                        if (winnerMerge.isDefined) "max_by_keyed_recompute" else "group_recompute_anti_join"
                      ) {
                        val rows = checkedWrite.map(_.rows).getOrElse(reduced.get)
                        rows.createOrReplaceTempView(stage)
                      }
                    } else executeSqlAt(SparkRefreshRewriter.stripExecutionMarker(rewritten.statements(index)), index)
                  }
                  executeSqlAt(
                    merge,
                    2,
                    sourceIndex = Some(2),
                    sourceDispatchRule =
                      if (winnerMerge.isDefined) "max-by-winner-merge@1" else "terminal-current-diff-merge@1"
                  )
                }
                cascadeProducedChanges = false
                profile.appendStep(
                  if (winnerMerge.isDefined) "max_by_winner_merge" else "terminal_current_diff_merge",
                  if (propagation.requiresMvCdf) "cascade=cdf" else "",
                  0L
                )
              } else
                rewritten.statements.zipWithIndex.foreach { case (stmt, idx) =>
                  val sql =
                    if (recomputeSnapshotPaths.contains(windowCurrentPath))
                      sharedWindowCurrent
                        .filter(_.replacement == idx)
                        .map(_.replacementSql)
                        .getOrElse(SparkRefreshRewriter.stripExecutionMarker(stmt))
                    else SparkRefreshRewriter.stripExecutionMarker(stmt)
                  val skipWindowPartitionAux =
                    windowSuffixSafe && isWindowPartitionAuxSql(sql)
                  val skipWindowPartitionDelete =
                    windowSuffixSafe && isWindowPartitionDeleteSql(sql, mergeTargetId)
                  val skipWindowPartitionInsert =
                    windowSuffixSafe && isWindowPartitionInsertSql(sql, mergeTargetId)
                  val replaceWithWindowSuffixCascadeCtas =
                    windowSuffixEmitsCascade && !windowSuffixCascadeWritten &&
                      SparkRefreshRewriter.extractViewDeltaCtasBody(sql, viewDeltaPath).isDefined
                  val skipBoundedRankAux =
                    boundedRankInsertSql.isDefined && isWindowPartitionAuxSql(sql)
                  val replaceWithBoundedRankInsert =
                    boundedRankInsertSql.isDefined && isWindowPartitionInsertSql(sql, mergeTargetId)
                  val skipWindowSinglePassDelete =
                    (isWindowPartitionDeleteSql(sql, mergeTargetId) ||
                      isWholeWindowDeleteSql(sql, mergeTargetId)) &&
                      (windowSinglePassPlan.isDefined || windowCascadeMergePlan.isDefined)
                  val replaceWithWindowCascadeMerge =
                    isWindowPartitionInsertSql(sql, mergeTargetId) && windowCascadeMergePlan.isDefined
                  val replaceWithWindowSinglePassInsert =
                    isWindowPartitionInsertSql(sql, mergeTargetId) && windowSinglePassPlan.isDefined
                  val materializeWindowAffectedKeys =
                    windowCascadeMergeShape.exists(_.affectedStmtIdx.contains(idx))
                  // Under CDF propagation downstream MVs read the target's own change feed, and the
                  // signed snapshot is recorded for them only under DML interception. The plain
                  // delete+insert program reads it nowhere after the target write either.
                  val plainCdfWindowProgram =
                    propagation.requiresMvCdf && windowSinglePassPlan.isEmpty && windowCascadeMergeShape.isEmpty &&
                      windowCascadeMergePlan.isEmpty && deferredWindowTargetSql.isEmpty && !windowSuffixSafe &&
                      keyedWindowMerge.isEmpty
                  // An empty key set publishes no target change. Keep the signed snapshot for
                  // deferred writes, diagnostics and programs with anything left but view cleanup.
                  val emptyCdfWindowCascade =
                    idx == windowCascadeCtasIdx && windowSinglePassPlan.contains(
                      WindowSinglePassNoAffectedPartitions
                    ) &&
                      propagation.requiresMvCdf && preparedSourceAdvance.isEmpty && !diagnosticsEnabled &&
                      windowCascadeMergePlan.isEmpty && deferredWindowTargetSql.isEmpty &&
                      windowInsertIdx >= 0 && idx == windowInsertIdx + 1 &&
                      !rewrittenSql.take(idx).exists(_.contains(viewDeltaPath.replace("`", "``"))) &&
                      rewrittenSql.drop(idx + 1).forall(_.startsWith("DROP VIEW IF EXISTS "))
                  val skipRedundantCdfWindowCascade =
                    !propagation.requiresDmlInterception &&
                      (windowSinglePassPlan.exists(_.isInstanceOf[WindowSinglePassWrite]) || plainCdfWindowProgram ||
                        emptyCdfWindowCascade) &&
                      idx == windowCascadeCtasIdx &&
                      isRawWindowSnapshotCtas(sql, viewDeltaPath, globalWindowSnapshotTarget)

                  val cacheWindowSinglePassSnapshot =
                    isWindowNewSnapshotCreateSql(sql) &&
                      windowSinglePassPlan.isDefined &&
                      !(propagation.requiresMvCdf && windowSinglePassPlan.contains(
                        WindowSinglePassNoAffectedPartitions
                      )) &&
                      !useCascadeFirstWindowPlan &&
                      !recomputeSnapshotPaths.contains(windowCurrentPath) &&
                      FeatureGate.windowSnapshotCacheEnabled(spark)

                  // CDF publishes the replacement, so both a whole and a selective
                  // overwrite have one reader of the new snapshot. A MERGE can
                  // consume its input more than once.
                  val cdfWindowSnapshot = cacheWindowSinglePassSnapshot &&
                    (globalWindowSnapshotTarget.nonEmpty || (lockedInputs.nonEmpty && meta.sourceTables.forall(
                      lockedInputs.contains
                    ))) &&
                    propagation.requiresMvCdf && !propagation.requiresDmlInterception &&
                    windowCascadeCtasIdx > windowInsertIdx && windowInsertIdx > idx
                  val oneWindowReader = cdfWindowSnapshot && windowSinglePassPlan.exists {
                    case p: WindowSinglePassWrite => p.directSql.startsWith("INSERT INTO ")
                    case _                        => false
                  }

                  val atomicApply = atomicAggregateApply.filter(_._1 == idx).map(_._2).filter { candidate =>
                    val current = spark.table(quoteCol(candidate.recompute)).queryExecution.optimizedPlan
                    val keys    = current.output.filter(a => candidate.keys.contains(a.name))
                    keys.size == candidate.keys.size && keys.forall(a => CdfNetChangeGrouping.lossless(a.dataType)) &&
                    current.distinctKeys.exists(_.forall(key => keys.exists(_.semanticEquals(key))))
                  }

                  if (cdfAppendWinners.exists(_.deleteIdxs.contains(idx))) {
                    // Deferred: the stored winners are read before any target write, and a
                    // fallback replays these deletes ahead of the original insert.
                    deferredCdfAppendDeletes += idx -> sql
                    logSkippedStmt(idx, "window_cdf_append_delete_deferred")
                  } else if (cdfAppendWinners.exists(_.insertIdx == idx)) {
                    val plan   = cdfAppendWinners.get
                    val target = MvCommandHelper.sqlIdent(mergeTargetId)
                    def replayOriginalProgram(reason: String): Unit = {
                      RefreshPerf.emit(
                        refreshId,
                        viewLabel,
                        "fast_path",
                        s"outcome='window_cdf_append_fallback' reason='$reason'"
                      )
                      deferredCdfAppendDeletes.sortBy(_._1).foreach { case (deleteIdx, deleteSql) =>
                        withPlanTimeBroadcastDisabled {
                          executeSqlAt(deleteSql, deleteIdx, sourceIndex = Some(deleteIdx))
                        }
                      }
                      executeSqlAt(sql, idx, sourceIndex = Some(idx))
                    }
                    val retracted = executeSqlRowsAt(
                      s"SELECT 1 FROM ${quoteCol(plan.sourceDeltaView)} " +
                        s"WHERE ${quoteCol(CdfChangePropagation.SignColumn)} < 0 LIMIT 1",
                      idx
                    ).nonEmpty
                    if (retracted) replayOriginalProgram("retraction")
                    else {
                      val input = plan.candidates
                      registerAppendDelta(input, idx)
                      publishCdfWinners(input, target, idx)(replayOriginalProgram("tied_keys"))
                    }
                  } else if (terminalUnionApply.isDefined && idx == 1) {
                    withPlanTimeBroadcastDisabled {
                      executeSqlAt(terminalUnionApply.get, idx)
                    }
                    profile.appendStep("terminal_union_apply", "", 0L)
                  } else if (terminalUnionApply.isDefined && idx == 2) {
                    logSkippedStmt(idx, "terminal_union_insert_skipped")
                  } else if (atomicAggregateApplied.contains(idx)) {
                    logSkippedStmt(idx, "atomic_group_recompute_upsert_skipped")
                  } else if (signedGroupApply.exists(_.writeIndex == idx)) {
                    val plan = signedGroupApply.get
                    withPlanTimeBroadcastDisabled {
                      executeSqlAt(plan.stage, idx + 2, sourceIndex = Some(idx + 2))
                      executeSqlAt(
                        plan.merge,
                        idx,
                        sourceIndex = Some(idx),
                        sourceDispatchRule = "signed-group-recompute-apply@1"
                      )
                    }
                    if (diagnosticsEnabled) logViewDeltaDiagnostics(spark, name, viewDeltaPath, idx + 2)
                    // The staged old/new rows are the exact signed replacement.
                    // The count cleanup below can invalidate this if it deletes additional rows.
                    exactStagedPublicCascade = publicAggregateVersionBeforeRefresh.nonEmpty &&
                      spark.sparkContext.getConf
                        .getBoolean("spark.openivm.refresh.reuseSignedGroupCascade.enabled", false)
                    profile.appendStep("signed_group_apply", "", 0L)
                    if (nativeSnapshots.nonEmpty || signedCurrentSnapshots.nonEmpty)
                      profile.appendStep("signed_group_apply_native_snapshot", "", 0L)
                  } else if (signedGroupApply.exists(_.writeIndex + 1 == idx)) {
                    logSkippedStmt(idx, "signed_group_insert_fused")
                  } else if (signedGroupApply.exists(_.writeIndex + 2 == idx)) {
                    // The signed stage was written before the target MERGE.
                    ()
                  } else if (atomicCountMerge.exists(_._1 == idx)) {
                    val (_, merge, keys) = atomicCountMerge.get
                    val schema           = spark.table(sqlIdent(mergeTargetId)).schema
                    val resolver         = spark.sessionState.conf.resolver
                    // With deletion vectors Delta re-tests the null-safe ON condition on null-padded
                    // outer rows. A group whose keys are all NULL and that only one side holds can then
                    // appear matched, and Delta 4.2 fails the MERGE when none of its clauses applies.
                    val copyOnWrite =
                      if (keys.forall(key => schema.find(f => resolver(f.name, key)).forall(_.nullable)))
                        Map("spark.databricks.delta.merge.deletionVectors.persistent" -> "false")
                      else Map.empty[String, String]
                    withPlanTimeBroadcastDisabled {
                      withSessionConf(spark, copyOnWrite) { executeSqlAt(merge, idx) }
                    }
                    appliedCountCleanup = true
                  } else if (appliedCountCleanup && atomicCountMerge.exists(_._1 + 1 == idx)) {
                    logSkippedStmt(idx, "empty_group_delete_folded")
                  } else if (atomicApply.isDefined) {
                    withPlanTimeBroadcastDisabled {
                      executeSqlAt(atomicApply.get.sql, idx, sourceDispatchRule = "atomic-group-recompute-apply@1")
                    }
                    atomicAggregateApplied = Some(idx + 1)
                  } else if (keyedMaxBy.exists(_.currentIndex == idx)) {
                    val plan = keyedMaxBy.get
                    sourceSnapshotTempViews ++= Seq(plan.currentName, plan.affectedName)
                    plan.keys.createOrReplaceTempView(plan.affectedName)
                    plan.current.createOrReplaceTempView(plan.currentName)
                    profile.appendStep("max_by_keyed_recompute", s"statement=${idx + 1}", 0L)
                  } else if (keyedMaxBy.exists(_.affectedIndex == idx)) {
                    logSkippedStmt(idx, "max_by_current_diff_skipped")
                  } else if (appendWinners.exists(_.affectedIdx == idx)) {
                    val plan  = appendWinners.get
                    val input = plan.candidates
                    registerAppendDelta(input, idx)
                    executeSqlAt(
                      s"CREATE OR REPLACE TEMPORARY VIEW ${quoteCol(plan.affectedView)} AS " +
                        s"SELECT DISTINCT ${quoteCol(input.shape.keys.head)} FROM ${quoteCol(input.deltaName)}",
                      idx
                    )
                  } else if (cdfRankedWindowAppend && appendWinners.exists(_.newIdx == idx)) {
                    // The native snapshot is a lazy view used only in the tie fallback.
                    executeSqlAt(sql, idx, sourceIndex = Some(idx))
                  } else if (appendWinners.exists(_.newIdx == idx)) {
                    val input        = appendWinners.get.candidates
                    val newView      = s"openivm_new_${name.table}"
                    val tiedKeyCount = countTiedAppendKeys(input, s"openivm_old_${name.table}", idx)
                    if (tiedKeyCount > 0) {
                      profile.appendStep("window_append_eligibility", "tie_fallback", 0L)
                      RefreshPerf.emit(
                        refreshId,
                        viewLabel,
                        "fast_path",
                        s"outcome='window_append_tie_fallback' tied_keys=$tiedKeyCount"
                      )
                      executeSqlAt(sql, idx, sourceIndex = Some(idx))
                    } else {
                      RefreshPerf.emit(refreshId, viewLabel, "fast_path", "outcome='window_append_winners'")
                      profile.appendStep("window_append_winners", "", 0L)
                      registerAppendWinners(input, newView, idx)
                      appendWinnerMerge = Some(
                        WindowRankOne.appendMergeSql(
                          MvCommandHelper.sqlIdent(mergeTargetId),
                          input.columns,
                          input.shape,
                          newView
                        )
                      )
                    }
                  } else if (keyedWindowMerge.exists(_.skippedStatements.contains(idx))) {
                    logSkippedStmt(idx, "window_keyed_merge_replaces_write")
                  } else if (keyedWindowMerge.exists(_.insertIdx == idx)) {
                    val plan = keyedWindowMerge.get
                    if (cdfRankedWindowAppend) {
                      publishCdfWinners(appendWinners.get.candidates, MvCommandHelper.sqlIdent(mergeTargetId), idx) {
                        withPlanTimeBroadcastDisabled { executeSqlAt(plan.sql, idx) }
                      }
                    } else
                      withPlanTimeBroadcastDisabled {
                        executeSqlAt(appendWinnerMerge.getOrElse(plan.sql), idx)
                      }
                    cascadeProducedChanges = false
                    RefreshPerf.emit(refreshId, viewLabel, "fast_path", "outcome='window_keyed_merge'")
                  } else if (skipCdfWindowRefresh) {
                    logSkippedStmt(idx, "window_cdf_net_zero_skipped")
                  } else if (compositeKeys.exists(_._1.index == idx)) {
                    val (plan, rows) = compositeKeys.get
                    rows.createOrReplaceTempView(plan.view)
                    sourceSnapshotTempViews += plan.view
                    profile.appendStep("window_derived_composite_keys", "", 0L)
                  } else if (compositeMerge.isDefined && compositeKeys.exists(_._1.delete == idx)) {
                    logSkippedStmt(idx, "window_composite_merge_replaces_delete")
                  } else if (compositeMerge.isDefined && compositeKeys.exists(_._1.delete + 1 == idx)) {
                    withPlanTimeBroadcastDisabled { executeCdfWindowWrite(compositeMerge.get, idx) }
                    profile.appendStep("window_composite_merge", "cascade=cdf", 0L)
                  } else if (earlyDisjointWindow.exists(_._2.contains(idx))) {
                    logSkippedStmt(idx, "window_upstream_disjoint_skips_stage")
                  } else if (earlyDisjointWindow.isDefined && idx == windowInsertIdx) {
                    val (read, _, rows) = earlyDisjointWindow.get
                    writeDisjointWindow(idx, read)(rows)
                    profile.appendStep("window_upstream_disjoint_replace", "", 0L)
                  } else if (disjointWindowDelete.contains(idx)) {
                    logSkippedStmt(idx, "window_disjoint_replace_skips_delete")
                  } else if (disjointWindowDelete.exists(_ + 1 == idx)) {
                    val read = s"SELECT * FROM $windowCurrentRef"
                    writeDisjointWindow(idx, read)(spark.sql(read))
                  } else if (materializeWindowAffectedKeys) {
                    val shape = windowCascadeMergeShape.get
                    derivedWindowKeys match {
                      case Some(keys) =>
                        keys.createOrReplaceTempView(shape.affectedViewName)
                        profile.appendStep("window_derived_affected_keys", "", 0L)
                      case None =>
                        val affected = refinedWindowAffectedSql.orElse {
                          stageSharedWindowCurrent(idx).map { plan =>
                            s"CREATE OR REPLACE TEMPORARY VIEW ${quoteCol(shape.affectedViewName)} AS\n${plan.affectedSql}"
                          }
                        }
                        executeSqlAt(affected.getOrElse(sql), idx)
                    }
                    activateMaterializedWindowKeys(shape, idx)
                  } else if (replaceWithWindowSuffixCascadeCtas) {
                    withPlanTimeBroadcastDisabled {
                      executeSqlAt(windowSuffixSql.get.viewDeltaCtasSql, idx)
                    }
                    windowSuffixCascadeWritten = true
                    logViewDeltaDiagnostics(spark, name, viewDeltaPath, idx)
                  } else if (skipWindowPartitionAux) {
                    logSkippedStmt(idx, "window_suffix_aux_skipped")
                  } else if (skipWindowPartitionDelete) {
                    logSkippedStmt(idx, "window_suffix_delete_skipped")
                  } else if (skipWindowPartitionInsert) {
                    RefreshPerf.emit(refreshId, viewLabel, "fast_path", "outcome='window_suffix_skip'")
                    logInfo(
                      s"[openivm-mv] refresh view='${sqlIdent(name)}' " +
                        "outcome='window_suffix_skip' reason='append_only_strict_suffix' " +
                        s"emits_cascade_view_delta='$windowSuffixEmitsCascade'"
                    )
                    if (windowSuffixEmitsCascade && !windowSuffixCascadeWritten) {
                      withPlanTimeBroadcastDisabled {
                        executeSql(windowSuffixSql.get.viewDeltaCtasSql)
                      }
                      windowSuffixCascadeWritten = true
                      logViewDeltaDiagnostics(spark, name, viewDeltaPath, idx)
                    }
                    withPlanTimeBroadcastDisabled {
                      executeSqlAt(
                        if (windowSuffixEmitsCascade) windowSuffixSql.get.insertFromViewDeltaSql
                        else windowSuffixSql.get.insertSql,
                        idx
                      )
                    }
                  } else if (skipBoundedRankAux) {
                    logSkippedStmt(idx, "bounded_rank_aux_skipped")
                  } else if (replaceWithBoundedRankInsert) {
                    RefreshPerf.emit(refreshId, viewLabel, "fast_path", "outcome='bounded_rank_topk'")
                    logInfo(
                      s"[openivm-mv] refresh view='${sqlIdent(name)}' " +
                        "outcome='bounded_rank_topk' reason='topk_rank_partition_recompute'"
                    )
                    withPlanTimeBroadcastDisabled {
                      executeSqlAt(boundedRankInsertSql.get, idx)
                    }
                  } else if (skipWindowSinglePassDelete) {
                    windowCascadeMergePlan match {
                      case Some(_) =>
                        logInfo(
                          s"[openivm-mv] refresh view='${sqlIdent(name)}' " +
                            "outcome='window_target_delete_deferred' reason='reuse_materialized_cascade'"
                        )
                      case None =>
                        logSkippedStmt(idx, "window_replace_delete_skipped")
                    }
                  } else if (replaceWithWindowCascadeMerge) {
                    logInfo(
                      s"[openivm-mv] refresh view='${sqlIdent(name)}' " +
                        "outcome='window_target_insert_deferred' reason='reuse_materialized_cascade'"
                    )
                  } else if (replaceWithWindowSinglePassInsert) {
                    windowSinglePassPlan.get match {
                      case WindowSinglePassNoAffectedPartitions =>
                        logSkippedStmt(idx, "window_replace_empty_skipped")
                      case plan: WindowSinglePassWrite if useCascadeFirstWindowPlan =>
                        deferredWindowTargetSql = Some(idx -> plan.cascadeSql)
                        logInfo(
                          s"[openivm-mv] refresh view='${sqlIdent(name)}' " +
                            "outcome='window_target_write_deferred' reason='reuse_cascade_snapshot'"
                        )
                      case _: WindowSinglePassWrite if tryWindowActiveKeys(idx) => ()
                      case _: WindowSinglePassWrite if tryWindowSlice(idx)      => ()
                      case plan: WindowSinglePassWrite =>
                        RefreshPerf.emit(refreshId, viewLabel, "fast_path", "outcome='window_single_pass_replace'")
                        logInfo(
                          s"[openivm-mv] refresh view='${sqlIdent(name)}' " +
                            "outcome='window_single_pass_replace'"
                        )
                        withPlanTimeBroadcastDisabled {
                          if (propagation.requiresMvCdf) executeCdfWindowWrite(plan.directSql, idx)
                          else executeSqlAt(plan.directSql, idx)
                        }
                    }
                  } else if (
                    idx == windowCascadeCtasIdx && unconsumedWindowCascade &&
                    windowSinglePassPlan.exists(_.isInstanceOf[WindowSinglePassWrite])
                  ) {
                    logSkippedStmt(idx, "window_unconsumed_cascade_skipped")
                    cascadeProducedChanges = false
                  } else if (
                    compactWindowSnapshot && isWindowNewSnapshotCreateSql(sql) && tryCompactWindowSnapshot(idx)
                  ) {
                    ()
                  } else if (skipRedundantCdfWindowCascade) {
                    if (emptyCdfWindowCascade) releaseWindowAffectedKeys()
                    RefreshPerf.emit(refreshId, viewLabel, "fast_path", "outcome='window_target_cdf_cascade_skip'")
                    logInfo(
                      s"[openivm-mv] refresh view='${sqlIdent(name)}' " +
                        "outcome='window_target_cdf_cascade_skip' reason='target_cdf_is_downstream_feed'"
                    )
                    logSkippedStmt(idx, "window_target_cdf_cascade_skipped")
                  } else if (
                    recomputeSnapshots.contains(idx) &&
                    // The one-MERGE group apply reads this stage once and proves its keys
                    // from the stage's own plan, which a materialized copy would hide.
                    !atomicAggregateApply.exists(_._1 == idx + 1)
                  ) {
                    val snapshot = recomputeSnapshots(idx)
                    val path     = s"$viewDeltaPath-recompute-$idx"
                    val relation = s"delta.${quoteCol(path)}"
                    val shared   = stageSharedWindowCurrent(idx)
                    recomputeSnapshotPaths += path
                    withPlanTimeBroadcastDisabled {
                      val signedDiff = for {
                        plan     <- shared
                        previous <- plan.previousQuery
                        keys     <- compiledCompositeKeys.map(_.columns).filter(_.toSet == previous._2.toSet)
                        rows <- Try {
                          val current  = spark.sql(s"SELECT * FROM $windowCurrentRef")
                          val stored   = spark.sql(previous._1)
                          val fields   = current.schema.fields.map(f => f.name -> f.dataType).toSeq
                          val expected = stored.schema.fields.map(f => f.name -> f.dataType).toSeq
                          require(
                            fields == expected && WindowActiveKeys.comparable(current.schema, keys) &&
                              !fields.exists { case (name, _) =>
                                name.equalsIgnoreCase("openivm_active_sign") || name.equalsIgnoreCase(
                                  "openivm_active_net"
                                )
                              },
                            "Window diff snapshots require comparable, matching schemas"
                          )
                          profile.timeStep("window_result_diff_range_probe") {
                            WindowActiveKeys.changedSnapshotKeys(current, stored, keys)
                          }
                        }.toOption
                      } yield {
                        val (affected, disjoint) = rows
                        val signedView           = s"${snapshot.name}_signed"
                        affected.createOrReplaceTempView(signedView)
                        sourceSnapshotTempViews += signedView
                        // Every stored row has a retraction and every current row has an insertion.
                        // Keep the candidate snapshot and publish that same signed update in one commit.
                        if (disjoint) disjointWindowDelete = compiledCompositeKeys.map(_.delete)
                        profile.appendStep(
                          if (disjoint) "window_result_diff_disjoint" else "window_result_diff_signed_keys",
                          "",
                          0L
                        )
                        s"SELECT * FROM ${quoteCol(signedView)}"
                      }
                      val snapshotSql = signedDiff.orElse(shared.map(_.affectedSql)).getOrElse(snapshot.body)
                      executeSqlAt(
                        s"CREATE TABLE $relation USING DELTA AS $snapshotSql",
                        idx,
                        sourceIndex = Some(idx),
                        sourceDispatchRule =
                          if (
                            meta.refreshType == RefreshTypeCode.WindowPartition &&
                            reusedSnapshots.contains(idx)
                          ) "stage-window-result-diff-keys@1"
                          else "stage-group-recompute-snapshot@1"
                      )
                    }
                    executeSqlAt(
                      s"CREATE OR REPLACE TEMPORARY VIEW ${quoteCol(snapshot.name)} AS SELECT * FROM $relation",
                      idx
                    )
                    sourceSnapshotTempViews += snapshot.name
                  } else {
                    // Apply the per-statement plan-time broadcast disable to BOTH
                    // statement shapes that wrap the full MV body, matching the
                    // intent documented at `withPlanTimeBroadcastDisabled` above:
                    //   (a) the view-delta CTAS (refresh stmt[0]) emitted by openivm
                    //       under `force_view_delta_cascade=true` for
                    //       JOIN_DELTA / AGGREGATE_GROUP / WINDOW_PARTITION / GROUP_RECOMPUTE
                    //       cascade producers — this is the on-disk
                    //       `CREATE OR REPLACE TABLE delta.`<viewDeltaPath>` USING
                    //       DELTA AS WITH … <multi-source view-delta join> …` shape;
                    //   (b) every openivm-emitted MERGE (recompute INSERT MERGE,
                    //       value-equality DELETE MERGE, aggregate UPSERT MERGE).
                    //
                    // Without (a), a JOIN_DELTA MV over a SCD2-shaped join (e.g.
                    // `gold.fact_market_history` joining `daily_market` × `dim_security`
                    // on `CAST(dm_date AS TIMESTAMP) BETWEEN effective_timestamp
                    // AND end_timestamp`) explodes through SCD2 multiplicity at
                    // execution and trips Spark's 8 GiB BroadcastExchangeExec cap —
                    // a deterministic failure that `dbt-spark-livy`'s `retry_all`
                    // then loops on for hours.
                    //
                    // Without (b), Delta's MERGE rewrite (specifically its
                    // "find affected target files" subquery) can broadcast the
                    // outer view body even when the USING source itself is tiny.
                    val isViewDeltaCtas =
                      SparkRefreshRewriter.extractViewDeltaCtasBody(stmt, viewDeltaPath).isDefined
                    if (oneWindowReader && bindWindowSnapshot(sql, idx)) {
                      profile.appendStep("window_snapshot_bound", "", 0L)
                    } else if (SparkRefreshRewriter.isMergeStatement(sql) || isViewDeltaCtas) {
                      withPlanTimeBroadcastDisabled {
                        executeSqlAt(sql, idx, sourceIndex = Some(idx))
                      }
                    } else {
                      executeSqlAt(sql, idx, sourceIndex = Some(idx))
                    }
                    if (isViewDeltaCtas && idx == windowCascadeCtasIdx) {
                      val targetWritePending = windowCascadeMergePlan.nonEmpty || deferredWindowTargetSql.nonEmpty
                      val hasNetChanges =
                        !targetWritePending || buildWindowNetChangeProbeSql(spark, mergeTargetId, viewDeltaPath)
                          .forall { probeSql =>
                            withPlanTimeBroadcastDisabled {
                              val probeIdx = stmtCounter.getAndIncrement()
                              executeSqlRowsAt(probeSql, probeIdx).nonEmpty
                            }
                          }
                      if (hasNetChanges) {
                        windowCascadeMergePlan.foreach { plan =>
                          RefreshPerf.emit(refreshId, viewLabel, "fast_path", "outcome='window_cascade_merge'")
                          logInfo(
                            s"[openivm-mv] refresh view='${sqlIdent(name)}' " +
                              "outcome='window_cascade_merge' reason='reuse_materialized_cascade'"
                          )
                          try {
                            withPlanTimeBroadcastDisabled {
                              executeSqlAt(plan.deleteSql, plan.deleteStmtIdx)
                            }
                            RefreshFailureInjection.maybeFailWindowCascadeInsert(spark)
                            withPlanTimeBroadcastDisabled {
                              executeSqlAt(plan.insertSql, plan.insertStmtIdx)
                            }
                          } catch {
                            case targetError: Throwable =>
                              try {
                                withPlanTimeBroadcastDisabled {
                                  executeSqlAt(plan.deleteSql, plan.deleteStmtIdx)
                                  executeSqlAt(plan.restoreSql, plan.insertStmtIdx)
                                }
                                // The compensation restores the recorded rows at a new version;
                                // record it so the next refresh does not mistake it for a state lag.
                                MvCatalog.advance(spark, name, DeltaTableVersion.requireLatest(spark, meta.location))
                                logInfo(
                                  s"[openivm-mv] refresh view='${sqlIdent(name)}' " +
                                    "outcome='window_cascade_compensated' reason='target_write_failed'"
                                )
                              } catch {
                                case compensationError: Throwable =>
                                  preserveViewDeltaOnFailure = true
                                  targetError.addSuppressed(compensationError)
                                  logError(
                                    s"[openivm-mv] refresh view='${sqlIdent(name)}' " +
                                      s"outcome='window_cascade_compensation_failed' cascade_path='$viewDeltaPath'",
                                    compensationError
                                  )
                              }
                              throw targetError
                          }
                        }
                        deferredWindowTargetSql.foreach { case (targetIdx, targetSql) =>
                          RefreshPerf.emit(refreshId, viewLabel, "fast_path", "outcome='window_cascade_first_replace'")
                          logInfo(
                            s"[openivm-mv] refresh view='${sqlIdent(name)}' " +
                              "outcome='window_cascade_first_replace' reason='reuse_materialized_cascade_snapshot'"
                          )
                          withPlanTimeBroadcastDisabled {
                            executeSqlAt(targetSql, targetIdx)
                          }
                        }
                      } else {
                        cascadeProducedChanges = false
                        windowCascadeMergePlan.foreach { plan =>
                          logSkippedStmt(plan.deleteStmtIdx, "window_cascade_noop_skipped")
                          logSkippedStmt(plan.insertStmtIdx, "window_cascade_noop_skipped")
                        }
                        deferredWindowTargetSql.foreach { case (targetIdx, _) =>
                          logSkippedStmt(targetIdx, "window_replace_noop_skipped")
                        }
                        RefreshPerf.emit(refreshId, viewLabel, "fast_path", "outcome='window_cascade_noop'")
                        logInfo(
                          s"[openivm-mv] refresh view='${sqlIdent(name)}' " +
                            "outcome='window_cascade_noop' reason='old_new_bags_equal'"
                        )
                      }
                      deferredWindowTargetSql = None
                      releaseWindowAffectedKeys()
                    }
                    if (cacheWindowSinglePassSnapshot) {
                      val snapshotName = s"openivm_new_${name.table}"
                      val snapshot     = quoteCol(snapshotName)
                      lazy val current = spark.table(snapshot)
                      lazy val stable  = Try(stableWindowSnapshot(current.queryExecution.analyzed)).getOrElse(false)
                      if (oneWindowReader && stable) {
                        Try(PrefixRangeMin(current)).toOption.flatten.foreach { rows =>
                          rows.createOrReplaceTempView(snapshotName)
                          profile.appendStep("window_prefix_range_min", "", 0L)
                        }
                        profile.appendStep("window_single_reader", "", 0L)
                      } else if (
                        cdfWindowSnapshot && materializedWindowAffectedView.nonEmpty &&
                        meta.sourceTables.size == 1 && lockedInputs.size == 1 && stable
                      ) {
                        // The partition MERGE deletes by the staged keys. Populate the cache
                        // on its first read of the new rows, avoiding a separate count job.
                        executeSqlAt(s"CACHE LAZY TABLE $snapshot", idx)
                        profile.appendStep("window_merge_lazy_snapshot", "", 0L)
                      } else executeSqlAt(s"CACHE TABLE $snapshot", idx)
                    }
                    // After any CTAS that wrote to the view-delta path, log a diagnostic
                    // (multiplicity-sign counts + small JSON sample). Cheap: bounded to 8
                    // rows. Gated by OPENIVM_REFRESH_DIAGNOSTICS=1.
                    if (diagnosticsEnabled && sql.contains(s"`$viewDeltaPath`")) {
                      logViewDeltaDiagnostics(spark, name, viewDeltaPath, idx)
                    }
                  }
                }
            }

            // For count-monoid refresh types, the openivm-emitted MERGE leaves
            // zero-count rows behind when a group retracts to 0. Clean them up
            // so the user-visible MV reflects the live aggregate. The column
            // used as the bookkeeping count is either openivm_count_star
            // (added by openivm when the user query has no COUNT(*)) or the
            // definition's first unfiltered COUNT(*) alias.
            if (!appliedCountCleanup && countMonoidCleanup.nonEmpty) {
              // Keep the cleanup when the compiled program has no equivalent delete.
              val programDeleted = (col: String) =>
                EmptyGroupDelete.programDeletesEmptyGroups(rewritten.statements, mergeTargetId.table, col)
              countMonoidCleanup.filterNot(programDeleted).foreach { col =>
                val q         = col.replace("`", "``")
                val deleteSql = s"DELETE FROM ${sqlIdent(mergeTargetId)} WHERE `$q` = 0"
                val idx       = stmtCounter.getAndIncrement()
                val qOrder    = qlogOrder.getAndIncrement()
                profile.timeStep(
                  "execute_refresh_sql_stmt",
                  s"statement=${idx + 1};bytes=${deleteSql.length};stmt_kind=count_monoid_cleanup"
                ) {
                  RefreshPerf.timeStmt(refreshId, viewLabel, idx, "count_monoid_cleanup") {
                    profile.timeObservedStep(
                      "execute_refresh_cleanup_retry",
                      s"statement=${idx + 1};query_log_order=$qOrder;work_class=incremental_cleanup_retry"
                    ) {
                      RetryPolicy.DeltaConflicts.executeWithAttempt { attempt =>
                        val t0 = System.nanoTime()
                        try {
                          val (df, r) = profile.timeObservedStep(
                            "execute_refresh_sql_attempt",
                            s"statement=${idx + 1};query_log_order=$qOrder;attempt=${attempt - 1};" +
                              s"stmt_kind=count_monoid_cleanup;work_class=incremental_cleanup;segment=statement;" +
                              s"action_id=$qOrder:${attempt - 1}:statement;origin_class=executor_helper;" +
                              "credit_ns=0;credit_reason=cleanup"
                          ) {
                            val result = spark.sql(deleteSql)
                            result -> result.collect()
                          }
                          sqlLog.recordExecutedStatement(deleteSql)
                          recordPlanMetrics(df, "delete")
                          val ms = (System.nanoTime() - t0) / 1000000L
                          sqlLog.record(
                            "count_monoid_cleanup",
                            qOrder,
                            attempt - 1,
                            "delete",
                            deleteSql,
                            ms
                          )
                          if (
                            exactStagedPublicCascade &&
                            !(r.length == 1 && r.head.length == 1 && r.head.get(0) == 0L)
                          ) {
                            exactStagedPublicCascade = false
                          }
                          r
                        } catch {
                          case t: Throwable =>
                            val ms = (System.nanoTime() - t0) / 1000000L
                            sqlLog.record(
                              "count_monoid_cleanup",
                              qOrder,
                              attempt - 1,
                              "delete",
                              deleteSql,
                              ms,
                              succeeded = false
                            )
                            throw t
                        }
                      }
                    }
                  }
                }
              }
            }

            // Authoritative post-apply pinned-identity gate: immediately after the
            // final source-consuming MV write (the incremental MERGE program and
            // any count-monoid cleanup) and BEFORE the SIMPLE_AGGREGATE cascade,
            // MV_VIEW_DELTA staging record, markConsumed, watermark, and metadata
            // publication below. On a rebind it rolls the MV back and throws (as
            // SourceIdentityRebindingException, rethrown as-is by the catch below).
            enforcePinnedSourceIdentityGate(meta)

            // Isolated OpenIVM compilation cannot see Spark's downstream MV
            // catalog, so SIMPLE_AGGREGATE does not get OpenIVM's snapshot
            // companion. Build the exact logical delta here: retract the one-row
            // pre-refresh scalar snapshot, then add the post-refresh snapshot.
            // This runs before StagingCatalog.record and before source watermarks
            // or MV metadata advance, so downstream propagation never observes a
            // trigger without its complete signed data.
            simpleAggregateVersionBeforeRefresh.foreach { oldVersion =>
              val targetColumns = spark.table(sqlIdent(mergeTargetId)).columns.toSeq
              val colList = targetColumns
                .map(c => s"`${c.replace("`", "``")}`")
                .mkString(", ")
              val escapedLocation = meta.location.replace("`", "``")
              val escapedDelta    = viewDeltaPath.replace("`", "``")
              val cascadeSql =
                s"""INSERT OVERWRITE TABLE delta.`$escapedDelta`
               |SELECT $colList, CAST(-1 AS INT) AS `openivm_multiplicity`
               |FROM delta.`$escapedLocation` VERSION AS OF $oldVersion
               |UNION ALL
               |SELECT $colList, CAST(1 AS INT) AS `openivm_multiplicity`
               |FROM delta.`$escapedLocation`""".stripMargin
              profile.timeStep("simple_aggregate_cascade_snapshot", s"old_version=$oldVersion") {
                executeSql(cascadeSql)
                if (diagnosticsEnabled)
                  logViewDeltaDiagnostics(spark, name, viewDeltaPath, stmtCounter.get() - 1)
              }
            }

            // MV-over-MV cascade: persist this MV's view-delta as a
            // `StagingDelta` row so any downstream MV's next REFRESH consumes it.
            // Refresh types accepted by RefreshTypeCode.emitsCascadeViewDelta
            // produce a view-delta on disk. Most are emitted by OpenIVM as
            // `INSERT INTO openivm_delta_<view>`; SIMPLE_AGGREGATE is synthesized
            // above from Spark's pinned pre/post snapshots. For all other refresh
            // types there is nothing to persist.
            //
            // Strict ordering for crash safety:
            //   1. refresh program executes (writes data table + view-delta CTAS)
            //   2. countMonoid cleanup
            //   3. record(MV_VIEW_DELTA, viewDeltaPath) — MUST precede step 4
            //   4. postRefreshCleanup → markConsumed → MvCatalog.advance
            //
            // If we crash between (1) and (3): the data table is updated and
            // input staging is still unconsumed (a retry replays it — at-least-once
            // semantics; see PRE-EXISTING idempotency gap). The view-delta on disk
            // is orphan (no catalog row) and is collected by Phase 7's orphan sweep.
            // A failure after (3) inside this block withdraws this refresh's records
            // before the view-delta may go, so no consumer collects a record without data.
            //
            // One MV_VIEW_DELTA row is recorded per distinct downstream
            // `sourceTables` form referencing this MV. Downstream MVs may
            // reference this MV as `db.name` or bare `name` depending on the
            // session's current schema at downstream CREATE time; each form
            // becomes a separate trigger key so `StagingCatalog.collectFor`
            // (which matches `base_table` exactly against the downstream's
            // `meta.sourceTables`) finds it.
            // Only matters for the intercept mode: under CDF the downstream MV
            // discovers our update via the MV data table's own change feed, so
            // there is no need to write an MV_VIEW_DELTA staging row.
            if (exactStagedPublicCascade && publicAggregateVersionBeforeRefresh.nonEmpty)
              profile.appendStep("public_signed_stage_reused", "", 0L)
            val publicProjectionCascadeVersion =
              publicAggregateVersionBeforeRefresh.filterNot(_ => exactStagedPublicCascade)
            if (
              propagation.requiresDmlInterception &&
              meta.emitsCascadeViewDelta &&
              cascadeProducedChanges &&
              publicProjectionCascadeVersion.isEmpty && publicSnapshotCascadeVersion.isEmpty &&
              (preparedSourceAdvance.isEmpty || filteredBackingCascade)
            ) {
              profile.timeStep("metadata_post_sql", "phase=record_cascade") {
                RefreshPerf.timePhase(refreshId, viewLabel, "record_cascade") {
                  val triggerKeys: Set[String] = downstreamSourceKeysForThisMv
                  val keysToRecord =
                    if (
                      triggerKeys.isEmpty &&
                      (meta.refreshType == RefreshTypeCode.SimpleAggregate || directAggregateMerge.isDefined || unconsumedCascade)
                    ) {
                      // A scalar snapshot delta is only needed for concrete current
                      // consumers. A downstream created later absorbs the current
                      // scalar in its initial CTAS and starts from a fresh watermark.
                      // Direct or proven-unconsumed aggregates do not materialize a cascade delta.
                      Set.empty[String]
                    } else if (triggerKeys.isEmpty && fusedScratchView.isEmpty) {
                      // Keep the legacy on-disk breadcrumb for non-fused refreshes.
                      Set(viewNameStr)
                    } else triggerKeys
                  val cascadeCacheOn = FeatureGate.fuseScratchCascadeCacheEnabled(spark)
                  val stagingPathForCascade =
                    fusedScratchView match {
                      case Some(view) if cascadeCacheOn =>
                        // The cached rows are recomputed from this refresh's inputs on re-resolution.
                        StagingDeltaView.CachedViewDeltaRef.registerInputs(
                          view,
                          changeBatches
                            .collect { case batch: StagingChangeBatch => batch.deltas.map(_.stagingPath) }
                            .flatten
                            .toSet
                        )
                        StagingDeltaView.CachedViewDeltaRef.encode(view)
                      case Some(view) if triggerKeys.nonEmpty =>
                        writeDeltaStage(spark.table(s"global_temp.$view"), viewDeltaPath)
                        viewDeltaPath
                      case Some(_) => viewDeltaPath
                      case None    => viewDeltaPath
                    }
                  val txnTs = new Timestamp(System.currentTimeMillis())
                  keysToRecord.foreach { triggerKey =>
                    StagingCatalog.record(
                      spark,
                      StagingDelta(
                        baseTable = triggerKey,
                        opType =
                          if (stagedInsertOnly) StagingDelta.OpTypes.Insert else StagingDelta.OpTypes.MvViewDelta,
                        stagingPath = stagingPathForCascade,
                        txnTs = txnTs,
                        consumedBy = Seq.empty,
                        producerRefreshId = Some(refreshId)
                      )
                    )
                  }
                  fusedScratchRecordedForCascade = fusedScratchView.isDefined && keysToRecord.nonEmpty
                }
              }
            }

            val exactCascadeOldVersion =
              publicProjectionCascadeVersion.orElse(publicSnapshotCascadeVersion).orElse {
                preparedSourceAdvance.filter(_ => !filteredBackingCascade).map(_.preRefreshMvVersion)
              }
            exactCascadeOldVersion.foreach { oldVersion =>
              if (
                propagation.requiresDmlInterception &&
                cascadeProducedChanges
              ) {
                val triggerKeys = downstreamSourceKeysForThisMv
                if (triggerKeys.nonEmpty) {
                  val userSchema = spark.table(sqlIdent(name)).schema
                  if (publicSnapshotCascadeVersion.nonEmpty) {
                    profile.timeStep(
                      if (filteredBackingCascade) "public_wrapper_cascade" else "pinned_lookup_cascade",
                      s"pre_version=$oldVersion;consumers=${triggerKeys.size}"
                    ) {
                      val names = PublicOutputNames.of(meta.properties)
                      val oldRows = RefreshPolicyTransition
                        .publicSnapshot(spark, meta, userSchema, names, oldVersion, refreshStartHeads.bind)
                      val signedRows = RefreshPolicyTransition.signedRows(oldRows, spark.table(sqlIdent(name)))
                      writeDeltaStage(signedRows, viewDeltaPath, overwriteSchema = true)
                    }
                  } else if (publicAggregateVersionBeforeRefresh.nonEmpty) {
                    val endVersion = DeltaTableVersion.requireLatest(spark, meta.location)
                    val source     = metaName(name)
                    val deltaView  = StagingDeltaView.deltaViewName(source)
                    sourceSnapshotTempViews += deltaView
                    profile.timeStep(
                      "public_projection_cascade",
                      s"pre_version=$oldVersion;end_version=$endVersion;consumers=${triggerKeys.size}"
                    ) {
                      SourceVersionDelta.registerSourceDeltaView(
                        spark,
                        SourceVersionChangeBatch(source, oldVersion, endVersion),
                        userSchema,
                        startRows = refreshStartHeads
                          .rows(meta.location, oldVersion)
                          .map(MvProjectionSource.projectRows(spark, source, _))
                      )
                      writeDeltaStage(spark.table(deltaView), viewDeltaPath, overwriteSchema = true)
                    }
                  } else {
                    val exactDiff   = supportsExactDiffCascade(userSchema)
                    val outputNames = MvProjectionSource.outputNames(spark, sqlIdent(name))
                    val cascadeSelect = buildFullRefreshCascadeSql(
                      dataPath = meta.location,
                      targetColumns = userSchema.fieldNames.toSeq.map(outputNames.physical),
                      preRefreshVersion = oldVersion,
                      exactDiff = exactDiff
                    )
                    profile.timeStep(
                      "source_version_advance_cascade",
                      s"pre_version=$oldVersion;exact_diff=$exactDiff;consumers=${triggerKeys.size}"
                    ) {
                      writeDeltaStage(spark.sql(refreshStartHeads.bind(cascadeSelect)), viewDeltaPath)
                    }
                  }
                  val txnTs = new Timestamp(System.currentTimeMillis())
                  triggerKeys.foreach { triggerKey =>
                    StagingCatalog.record(
                      spark,
                      StagingDelta(
                        baseTable = triggerKey,
                        opType = StagingDelta.OpTypes.MvViewDelta,
                        stagingPath = viewDeltaPath,
                        txnTs = txnTs,
                        consumedBy = Seq.empty,
                        producerRefreshId = Some(refreshId)
                      )
                    )
                  }
                }
              }
            }
          } catch {
            // A post-apply pin rebind (detected by the gate above, after the MV
            // was already rolled back to its pre-refresh version) is a distinct,
            // non-retryable failure: clean any orphan view-delta and propagate it
            // as-is so it is never wrapped, retried, or demoted.
            case r: SourceIdentityRebindingException =>
              discardViewDelta(r)
              emitEnd("incremental_failed", meta.refreshTypeName, changeBatches.size)
              throw r
            // An unreadable refresh-start snapshot carries its own retry guidance.
            case refused: RefreshStartUnavailableException =>
              if (!preserveViewDeltaOnFailure) deletePathIfExists(viewDeltaPath)
              emitEnd("incremental_failed", meta.refreshTypeName, changeBatches.size)
              throw refused
            case t: Throwable =>
              // An unrecorded partial view-delta goes now; the orphan sweep is the long-tail safety net.
              discardViewDelta(t)
              emitEnd(
                "incremental_failed",
                meta.refreshTypeName,
                changeBatches.size
              )
              val sqlSnippet = rewritten.statements.zipWithIndex
                .map { case (s, i) => s"[${i + 1}] ${SparkRefreshRewriter.stripExecutionMarker(s)}" }
                .mkString("\n---\n")
              throw new RuntimeException(
                s"Incremental refresh of '${sqlIdent(name)}' failed: ${t.getMessage}\n" +
                  s"Rewritten SQL:\n$sqlSnippet",
                t
              )
          } finally {
            rewritten.aggregateInputPath.foreach(deletePathIfExists)
            recomputeSnapshotPaths.foreach(deletePathIfExists)
          }

          if (preparedSourceAdvance.nonEmpty)
            RefreshFailureInjection.maybeFailSourceVersionAdvanceBeforeCommit(spark)

          if (recomputeDiffEligible) {
            val programMs = programEstimateMs.getOrElse((System.nanoTime() - programStartNs) / 1000000L)
            val cost      = RecomputeDiff.programCost(programMs, changedSourceCount, meta.properties, beforeMergeMs)
            val updated = refreshProperties +
              (RecomputeDiff.ProgramMsProperty -> cost) ++
              recomputeDiffMs.map(ms => RecomputeDiff.RecomputeMsProperty -> ms.toString)
            try {
              MvCatalog.updateProperties(spark, name, updated)
              refreshProperties = updated
            } catch {
              case NonFatal(t) =>
                logWarning(
                  s"[openivm-mv] refresh view='${sqlIdent(name)}' refresh_cost_property_update_failed: " +
                    s"${t.getClass.getName}: ${t.getMessage}"
                )
            }
          }

          profile.timeStep("metadata_post_sql", "phase=post_cleanup") {
            RefreshPerf.timePhase(refreshId, viewLabel, "post_cleanup") {
              finalizeRefresh()
            }
          }
          // Full success: identity gate passed, cascade + markConsumed + metadata
          // commit all succeeded -> clear the write-ahead guard.
          clearPinnedGuardOnSuccess()
          emitEnd(
            "incremental_executed",
            meta.refreshTypeName,
            changeBatches.size
          )
        } finally {
          // A later reader of a kept view delta (a downstream cascade) reopens its log from disk.
          val cleanupStart = System.nanoTime()
          checkedWinners.foreach { saved =>
            try saved.release()
            catch { case NonFatal(_) => () }
          }
          forgetDeltaLog(viewDeltaPath)
          refreshStartHeads.release()
          sourceSnapshotTempViews.foreach { tempName =>
            try spark.catalog.dropTempView(tempName)
            catch { case _: Throwable => () }
          }
          tempViewShortNames.foreach { n =>
            val dropSql       = StagingDeltaView.dropSourceDeltaViewSql(n)
            val t0            = System.nanoTime()
            var dropSucceeded = true
            try spark.catalog.uncacheTable(s"openivm_delta_$n")
            catch { case _: Throwable => () }
            try {
              spark.sql(dropSql)
              sqlLog.recordExecutedStatement(dropSql)
            } catch {
              case _: Throwable =>
                dropSucceeded = false
            } finally {
              val ms = (System.nanoTime() - t0) / 1000000L
              sqlLog.record(
                category = "drop_cleanup",
                stmtOrder = qlogOrder.getAndIncrement(),
                attemptIdx = 0,
                stmtKind = "drop",
                sql = dropSql,
                durationMs = ms,
                succeeded = dropSucceeded
              )
            }
          }
          fusedScratchView.foreach { view =>
            if (!fusedScratchRecordedForCascade) {
              try {
                // Unpersist the cached scratch DataFrame before dropping the global
                // temp view so the SparkSession's cache manager releases storage
                // memory immediately rather than waiting for GC. When a downstream
                // cascade staging row references it, StagingCatalog.pruneConsumed
                // owns this cleanup after every downstream MV has consumed the row.
                spark.catalog.uncacheTable(s"global_temp.$view")
              } catch { case _: Throwable => () }
              try spark.catalog.dropGlobalTempView(view)
              catch { case _: Throwable => () }
            }
          }
          releaseWindowAffectedKeys()
          // emitEnd() above already flushed sqlLog, but drop_cleanup rows
          // are appended after that flush (this finally block runs after the
          // try-body returns). A second flush is required so those rows land
          // in RocksDB before SHOW OPENIVM QUERY LOG observes the lifecycle.
          sqlLog.flush()
          profile.appendStep("release_refresh_inputs", "", (System.nanoTime() - cleanupStart) / 1000000L)
        }
      }

      Seq.empty
    } catch {
      case t: OpenIvmTelemetryExportException =>
        throw t
      case t: Throwable =>
        preparedSourceAdvance match {
          case Some(advance) if advance.isCommitted =>
            emitEnd("committed_with_cleanup_warning", refreshTypeForFailure, pendingDeltasForFailure)
            logWarning(
              s"[openivm-mv] advance_source_versions view='${sqlIdent(name)}' " +
                s"outcome='committed_with_cleanup_warning': ${t.getClass.getName}: ${t.getMessage}"
            )
            Seq.empty
          case Some(advance) =>
            advance.rollback(spark, t)
            emitEnd("refresh_failed", refreshTypeForFailure, pendingDeltasForFailure)
            throw t
          case None =>
            emitEnd("refresh_failed", refreshTypeForFailure, pendingDeltasForFailure)
            throw t
        }
    } finally {
      try {
        staging.release()
        if (!endEmitted) profile.persist()
      } finally profile.timeStep("prepare_query_log") { sqlLog.prepareFinish(queryLogOutcome) }
    }
  }

  // An unmatched LEFT JOIN delta can carry a NULL weight. It identifies an
  // affected key for native recomputation, rather than an appendable row.
  private def hasNonAppendSimpleProjectionRows(spark: SparkSession, viewDeltaPath: String): Boolean = {
    val escapedPath = viewDeltaPath.replace("`", "``")
    spark
      .sql(
        s"""SELECT 1
           |FROM delta.`$escapedPath`
           |WHERE `openivm_multiplicity` < 0 OR `openivm_multiplicity` IS NULL
           |LIMIT 1""".stripMargin
      )
      .head(1)
      .nonEmpty
  }

  private def collectSimpleProjectionTargetPredicate(
      spark: SparkSession,
      targetId: TableIdentifier
  ): Option[String] = {
    val fields = spark
      .table(MvCommandHelper.sqlIdent(targetId))
      .schema
      .fields
      .filter { field =>
        field.dataType match {
          case org.apache.spark.sql.types.ByteType | org.apache.spark.sql.types.ShortType |
              org.apache.spark.sql.types.IntegerType | org.apache.spark.sql.types.LongType =>
            true
          case stringType: org.apache.spark.sql.types.StringType =>
            // Leave non-binary collations on the unpruned path.
            stringType == org.apache.spark.sql.types.StringType
          case _ => false
        }
      }
      .take(4)
    val net = quoteCol(s"openivm_sp_net_${name.table}")
    boundedKeyPredicate(spark.table(net).where("__openivm_net < 0"), fields, "v.")
  }

  // Apply the same predicate to both sides of a replacement. A collision
  // only widens the slice. Grouping still uses the original columns.
  private def hashedKeyPredicate(keys: DataFrame, keepDistinct: Boolean = false): Option[String] = {
    val bucket = keys.columns.map(quoteCol).mkString("xxhash64(", ",", ")")
    val limit  = MaxHashedRepairKeys
    // A duplicate cannot add a bucket. Avoid shuffling wide keys just to
    // eliminate duplicates before the bounded driver collection.
    val input = keys.queryExecution.analyzed match {
      case org.apache.spark.sql.catalyst.plans.logical.Distinct(child) if !keepDistinct =>
        org.apache.spark.sql.openivm.StreamingDatasetAccess.ofRows(keys.sparkSession, child)
      case _ => keys
    }
    val buckets = input.selectExpr(bucket)
    val sample  = buckets.limit(limit + 1).collect()
    val seen    = sample.map(_.getLong(0)).distinct
    val hashes =
      if (sample.length <= limit) seen
      else {
        // A feed may contain many rows for the same owner. Retry with
        // distributed deduplication only if even the smallest possible
        // complete set could still fit in the encoded predicate.
        val encodedBytes = 4 * ((seen.length * java.lang.Long.BYTES + 2) / 3)
        if (keepDistinct || encodedBytes > WindowReplaceMaxPredicateBytes) return None
        val unique = buckets.distinct().limit(limit + 1).collect()
        if (unique.length > limit) return None
        unique.map(_.getLong(0))
      }
    if (hashes.isEmpty) Some("false")
    else if (hashes.length <= CdfWindowReplaceMaxLiteralKeys)
      Some(s"$bucket IN (${hashes.mkString(",")})")
    else {
      // Use one word per key, seven bits per byte so each byte is valid
      // ASCII. Both sides use a positive modulus even for Long.MinValue.
      val bytes = new Array[Byte](hashes.length * java.lang.Long.BYTES)
      val bits  = 7 * bytes.length
      hashes.foreach { h =>
        val i = Math.floorMod(h, bits.toLong).toInt
        bytes(i / 7) = (bytes(i / 7) | (1 << (i % 7))).toByte
      }
      val payload   = java.util.Base64.getEncoder.encodeToString(bytes)
      val slot      = s"cast(pmod($bucket, $bits) AS INT)"
      val value     = s"ascii(substring(unbase64('$payload'), cast($slot DIV 7 AS INT) + 1, 1))"
      val predicate = s"getbit($value, $slot % 7) = 1"
      Option(predicate).filter(_.length <= WindowReplaceMaxPredicateBytes)
    }
  }

  private def boundedKeyPredicate(
      keys: DataFrame,
      fields: Array[StructField],
      qualifier: String
  ): Option[String] = {
    // Bound driver memory before collecting string keys, including a single
    // oversized value. Masked rows force the unpruned fallback, never a partial set.
    val stringFields = fields.filter(_.dataType.isInstanceOf[org.apache.spark.sql.types.StringType])
    val cellBytes =
      WindowReplaceMaxPredicateBytes / (2 * (WindowReplaceMaxLiteralKeys + 1) * math.max(1, fields.length))
    val withinBudget = stringFields
      .map(f => s"COALESCE(LENGTH(CAST(${quoteCol(f.name)} AS BINARY)), 0) <= $cellBytes")
      .mkString(" AND ") match {
      case "" => "true"
      case p  => p
    }
    val values =
      if (fields.isEmpty) Seq("1")
      else
        fields.toSeq.map { f =>
          val value =
            if (f.dataType.isInstanceOf[org.apache.spark.sql.types.StringType])
              s"CAST(${quoteCol(f.name)} AS BINARY)"
            else windowKeyTransport(quoteCol(f.name), f.dataType).getOrElse(quoteCol(f.name))
          s"CASE WHEN $withinBudget THEN $value END"
        }
    val limit = if (fields.isEmpty) 1 else WindowReplaceMaxLiteralKeys + 1
    val rows  = keys.selectExpr((values :+ s"NOT ($withinBudget)"): _*).limit(limit).collect()
    // Raw signed rows can cancel during consolidation. A false target
    // predicate makes a positive-only net batch avoid every target scan.
    if (rows.isEmpty) return Some("false")
    if (fields.isEmpty || rows.length > WindowReplaceMaxLiteralKeys) return None
    if (rows.exists(_.getBoolean(fields.length))) return None
    val predicates = fields.zipWithIndex.map { case (field, i) =>
      val target = qualifier + quoteCol(field.name)
      val values = rows
        .filterNot(_.isNullAt(i))
        .map { r =>
          r.get(i) match {
            // Keep valid UTF-8 bytes exact under either string-literal parser
            // setting; unsafe encodings abandon the entire static predicate.
            case bytes: Array[Byte] => SparkRefreshRewriter.stringTargetKeyLiteral(bytes).getOrElse(return None)
            case value              => windowKeyLiteral(value, field.dataType).getOrElse(return None)
          }
        }
        .distinct
      val arms = (if (values.nonEmpty) Seq(s"$target IN (${values.mkString(", ")})") else Seq.empty) ++
        (if (rows.exists(_.isNullAt(i))) Seq(s"$target IS NULL") else Seq.empty)
      arms.mkString("(", " OR ", ")")
    }
    val predicate = predicates.mkString(" AND ")
    if (predicate.length > WindowReplaceMaxPredicateBytes) None else Some(predicate)
  }

  private def cdfRows(
      spark: SparkSession,
      source: String,
      batches: Seq[CdfChangeBatch],
      resolved: Option[DataFrame] = None,
      cdfEnd: Option[Snapshot] = None
  ): DataFrame =
    MvProjectionSource.read(
      spark,
      source,
      Map(
        "readChangeFeed"  -> "true",
        "startingVersion" -> (batches.map(_.startVersionExclusive).min + 1L).toString,
        "endingVersion"   -> batches.map(_.endVersionInclusive).max.toString
      ),
      resolved.getOrElse(spark.table(source)),
      cdfEnd
    )

  private def cdfBatchesContainOnlyInserts(
      spark: SparkSession,
      batches: Seq[CdfChangeBatch],
      aged: AgedCdf.Feeds
  ): Boolean =
    try {
      batches
        .groupBy(_.baseTable)
        .forall { case (source, sourceBatches) =>
          aged
            .get(sourceBatches.head)
            .fold(cdfRows(spark, source, sourceBatches))(_.rows(byteExact = false))
            .filter("_change_type IS NULL OR _change_type <> 'insert'")
            .head(1)
            .isEmpty
        }
    } catch {
      case NonFatal(error) =>
        logWarning("[openivm-mv] CDF insert-only probe failed; using the conservative refresh path", error)
        false
    }

  private def peerBindingFailure(error: AnalysisException): Boolean =
    SparkCommandCompat.errorCondition(error).exists { condition =>
      condition.takeWhile(_ != '.') match {
        case "TABLE_OR_VIEW_NOT_FOUND" | "VIEW_NOT_FOUND" | "SCHEMA_NOT_FOUND" | "INCOMPATIBLE_VIEW_SCHEMA_CHANGE" |
            "UNRESOLVED_COLUMN" | "UNRESOLVED_FIELD" | "UNRESOLVED_MAP_KEY" | "UNRESOLVED_USING_COLUMN_FOR_JOIN" |
            "AMBIGUOUS_REFERENCE" | "AMBIGUOUS_REFERENCE_TO_FIELDS" | "AMBIGUOUS_COLUMN_OR_FIELD" |
            "AMBIGUOUS_COLUMN_REFERENCE" | "COLUMN_NOT_FOUND" | "FIELD_NOT_FOUND" =>
          true
        case _ => false
      }
    }

  // Older no-write refreshes advanced only the secondary cursor. Accept either
  // a maintenance-only prefix covering the cut or a complete, byte-exact cancelling feed.
  private def unchangedCdfInterval(
      spark: SparkSession,
      rows: DataFrame,
      head: Snapshot,
      batch: CdfChangeBatch
  ): Boolean = {
    val log     = head.deltaLog
    val tableId = head.metadata.id
    val start   = batch.startVersionExclusive
    val end     = batch.endVersionInclusive
    val prefix  = CdfCreateSnapshots.verifyChanges(log, tableId, start, end, allowMaintenance = true)
    val bounded = if (head.version == end) head else log.getSnapshotAt(end)
    val schema  = rows.schema
    // The byte-exact reader uses the end snapshot, not the latest schema. A later append is fine,
    // but projecting a new column or casting an old type could fail or hide a real change.
    if (bounded.version != end || bounded.metadata.id != tableId || bounded.schema != head.schema) return false
    val compatible = MvProjectionSource.projection(rows.queryExecution.analyzed) match {
      case None => DataType.equalsIgnoreNullability(schema, bounded.schema)
      case Some(view) =>
        val names = PublicOutputNames.of(view.desc.properties)
        schema.fields.forall(f => bounded.schema.fields.count(_.name.equalsIgnoreCase(names.physical(f.name))) == 1)
    }
    if (!compatible) false
    else if (prefix == end) true
    else {
      val conf = spark.sessionState.conf
      val path = log.dataPath.toString
      val sign = CdfChangePropagation.SignColumn
      if (
        conf.ignoreMissingFiles || conf.ignoreCorruptFiles ||
        schema.fieldNames.exists(n => n.equalsIgnoreCase(sign) || n.equalsIgnoreCase("_change_type")) ||
        CdfChangeAvailability.unavailableReason(spark, path, start, end).nonEmpty
      ) false
      else {
        val input = CdfCreateSnapshots.Source(batch.baseTable, path, tableId, end, schema, tracked = true)
        val peer  = CdfChangePropagation.ResolvedSource(rows, log, head.version)
        val signed = ClockedCdf
          .readChanges(spark, input, schema, batch, Map(batch.baseTable -> peer), byteExact = true)
          .withColumn(sign, NetProjection.changeWeight)
        CdfNetChangeGrouping.projectionUnchanged(signed, schema.fieldNames.toSet)
      }
    }
  }

  /** Whether the signed change feed of the given source batches nets to any row change. */
  private def cdfSourceBatchesHaveNetChanges(
      spark: SparkSession,
      batches: Seq[CdfChangeBatch],
      snapshots: Map[String, Snapshot],
      observed: Map[String, Set[String]] = Map.empty,
      byteExactText: Boolean = false,
      resolved: Map[String, DataFrame] = Map.empty,
      aged: AgedCdf.Feeds
  ): Boolean =
    try {
      batches
        .groupBy(_.baseTable)
        .exists { case (source, sourceBatches) =>
          val rows   = resolved.getOrElse(source, spark.table(source))
          val schema = rows.schema
          // The projected schema is also part of the memo key. Sibling views
          // reading different columns must never share a net-zero verdict.
          val sourceSchema = observed
            .get(source)
            .filter(_.nonEmpty)
            .flatMap { names =>
              val fields = schema.fields.filter(f => names(f.name))
              if (fields.length == names.size) Some(StructType(fields)) else None
            }
            .getOrElse(schema)
          if (sourceSchema.isEmpty || !sourceSchema.forall(field => CdfNetChangeGrouping.supports(field.dataType))) true
          else {
            val exact = byteExactText && WindowPartitionKeys.containsText(sourceSchema)
            def probe(changes: DataFrame): Boolean = {
              val keys = sourceSchema.fields.toSeq.map(CdfNetChangeGrouping.key)
              val net = Iterator
                .from(0)
                .map(i => s"openivm_cdf_net_multiplicity_$i")
                .find(alias => !sourceSchema.fieldNames.exists(_.equalsIgnoreCase(alias)))
                .get
              val changeType = col("_change_type")
              val sign       = when(changeType.isin("insert", "update_postimage"), lit(1L)).otherwise(lit(-1L))
              changes
                .filter(changeType.isin("insert", "delete", "update_preimage", "update_postimage"))
                .groupBy(keys: _*)
                .agg(sum(sign).as(net))
                .filter(col(net) =!= lit(0L))
                .head(1)
                .nonEmpty
            }
            val captured             = snapshots.get(source)
            def probeFeed(): Boolean = probe(cdfRows(spark, source, sourceBatches, Some(rows), captured))
            CdfNetChangeMemo.source(rows, sourceSchema) match {
              case _ if aged.contains(sourceBatches.head) => probe(aged(sourceBatches.head).rows(exact))
              case Some(feed)
                  if captured
                    .forall(end => feed.path == end.deltaLog.dataPath.toString && feed.tableId == end.metadata.id) =>
                val start = sourceBatches.map(_.startVersionExclusive).min
                val end   = sourceBatches.map(_.endVersionInclusive).max
                CdfNetChangeMemo.getOrCompute(feed, start, end, exact) {
                  if (exact) {
                    val input =
                      CdfCreateSnapshots.Source(source, feed.path, feed.tableId, end, sourceSchema, tracked = true)
                    val batch = CdfChangeBatch(source, start, end)
                    probe(ClockedCdf.readChanges(spark, input, sourceSchema, batch, Map.empty, byteExact = true))
                  } else probeFeed()
                }
              case _ if exact => true
              case _          => probeFeed()
            }
          }
        }
    } catch {
      case NonFatal(error) =>
        logWarning("[openivm-mv] CDF source net-zero probe failed; using the conservative refresh path", error)
        true
    }

  private def cdfBatchesHaveNetChanges(
      spark: SparkSession,
      batches: Seq[CdfChangeBatch],
      registered: Map[CdfChangeBatch, CdfChangePropagation.RegisteredDeltaView],
      registeredShortNames: Seq[String]
  ): Boolean =
    try {
      import CdfChangePropagation.{SignColumn, TimestampColumn}
      import org.apache.spark.sql.types.{IntegerType, TimestampType}

      // Short aliases are shared with generated SQL. Reject shadowing, even by an empty source view.
      val uniqueCoverage = batches.map(_.baseTable).distinct.size == batches.size && batches.forall { batch =>
        registered.get(batch).exists { view =>
          registeredShortNames.count(short => view.name.equalsIgnoreCase(s"openivm_delta_$short")) == 1
        }
      }
      !uniqueCoverage || batches.exists { batch =>
        val view      = registered(batch)
        val rowFields = view.rowSchema.fields.toSeq
        val projection = rowFields.map(field => field.name -> field.dataType) ++
          Seq(TimestampColumn -> TimestampType, SignColumn -> IntegerType)
        val names  = projection.map(_._1)
        val signed = spark.table(quoteCol(view.name))
        if (
          rowFields.isEmpty || !rowFields.forall(field => CdfNetChangeGrouping.lossless(field.dataType)) ||
          names.exists(name => names.count(_.equalsIgnoreCase(name)) != 1) ||
          signed.schema.fields.map(field => field.name -> field.dataType).toSeq != projection
        ) true
        else if ({
          // Rows can only cancel when as many are retracted as inserted. One global
          // sum settles most batches without shuffling the rows by every column.
          val signs = signed.agg(sum(col(quoteCol(SignColumn)).cast("long"))).head()
          !signs.isNullAt(0) && signs.getLong(0) != 0L
        }) true
        else {
          val key = rowFields.map(field => col(quoteCol(field.name)))
          val net = Iterator
            .from(0)
            .map(i => s"openivm_cdf_net_multiplicity_$i")
            .find(alias => !names.exists(_.equalsIgnoreCase(alias)))
            .get
          signed
            .groupBy(key: _*)
            .agg(sum(col(quoteCol(SignColumn)).cast("long")).as(net))
            .filter(col(quoteCol(net)) =!= lit(0L))
            .head(1)
            .nonEmpty
        }
      }
    } catch {
      case NonFatal(error) =>
        logWarning("[openivm-mv] CDF net-zero probe failed; using the conservative refresh path", error)
        true
    }

  /** Diagnostic gated by OPENIVM_REFRESH_DIAGNOSTICS=1 or
    * -Dopenivm.refresh.diagnostics=1. After the view-delta CTAS, log row counts
    * by multiplicity sign + a small sample of rows. Useful when CI surfaces a
    * downstream MV miss and we need to know whether the row is present in the
    * upstream cascade-delta vs dropped by the downstream's inclusion-exclusion
    * CTAS.
    */
  private def diagnosticsEnabled: Boolean = {
    try {
      val raw = sys.env
        .get("OPENIVM_REFRESH_DIAGNOSTICS")
        .orElse(sys.props.get("openivm.refresh.diagnostics"))
        .getOrElse("0")
      raw.trim == "1" || raw.trim.equalsIgnoreCase("true")
    } catch { case _: Throwable => false }
  }

  private def logViewDeltaDiagnostics(
      spark: SparkSession,
      viewName: TableIdentifier,
      viewDeltaPath: String,
      stmtIdx: Int
  ): Unit = {
    if (!diagnosticsEnabled) return
    val escapedPath = viewDeltaPath.replace("`", "``")
    val viewId      = MvCommandHelper.sqlIdent(viewName)
    try {
      // Row counts by multiplicity sign.
      val counts = spark
        .sql(
          s"""SELECT
             |  COUNT(*) AS total,
             |  COUNT(CASE WHEN `openivm_multiplicity` > 0 THEN 1 END) AS pos,
             |  COUNT(CASE WHEN `openivm_multiplicity` < 0 THEN 1 END) AS neg,
             |  COUNT(CASE WHEN `openivm_multiplicity` = 0 THEN 1 END) AS zero
             |FROM delta.`$escapedPath`""".stripMargin
        )
        .head()
      logInfo(
        s"[openivm-mv-diag] refresh view='$viewId' stmt[$stmtIdx]_view_delta " +
          s"path='$viewDeltaPath' total=${counts.getLong(0)} pos=${counts.getLong(1)} " +
          s"neg=${counts.getLong(2)} zero=${counts.getLong(3)}"
      )
      // Sample the first 8 rows as JSON (avoids depending on the view's column shape).
      val sample = spark
        .sql(
          s"""SELECT to_json(struct(*)) AS row_json
             |FROM delta.`$escapedPath`
             |LIMIT 8""".stripMargin
        )
        .collect()
        .map(_.getString(0))
      sample.zipWithIndex.foreach { case (json, idx) =>
        logInfo(
          s"[openivm-mv-diag] refresh view='$viewId' stmt[$stmtIdx]_view_delta " +
            s"sample[$idx]=$json"
        )
      }
    } catch {
      case t: Throwable =>
        logInfo(
          s"[openivm-mv-diag] refresh view='$viewId' stmt[$stmtIdx]_view_delta " +
            s"error='${t.getClass.getSimpleName}: ${t.getMessage}'"
        )
    }
  }

  private case class WindowSuffixShape(sourceShort: String, partitionCols: Seq[String], orderCol: String)

  private case class WindowSuffixSql(insertSql: String, viewDeltaCtasSql: String, insertFromViewDeltaSql: String)

  /** `literals` are exact typed SQL values for one key column. Spark treats `-0.0` and `0.0`
    * as one floating-point key, but Parquet dictionary filters treat them as two values and
    * drop row groups that hold only `-0.0` from an equality. A zero key of type `zeroType`
    * is therefore matched as the closed range from `-0.0` to `0.0`.
    */
  private case class WindowReplaceKeySet(
      targetCol: String,
      literals: Seq[String],
      hasNull: Boolean,
      floating: Boolean = false,
      zeroType: Option[String] = None
  ) {
    def isEmpty: Boolean = literals.isEmpty && zeroType.isEmpty && !hasNull

    def predicate: Option[String] = {
      val arms = (if (literals.nonEmpty) Seq(s"$targetCol IN (${literals.mkString(", ")})") else Nil) ++
        zeroType.map(t => s"($targetCol >= CAST('-0.0' AS $t) AND $targetCol <= CAST('0.0' AS $t))") ++
        (if (hasNull) Seq(s"$targetCol IS NULL") else Nil)
      arms match {
        case Nil      => None
        case Seq(one) => Some(one)
        case many     => Some(many.mkString("(", " OR ", ")"))
      }
    }
  }

  private sealed trait WindowSinglePassPlan

  private case object WindowSinglePassNoAffectedPartitions extends WindowSinglePassPlan

  private case class FusedProjectionScratch(
      viewName: String,
      hasNonAppendRows: Boolean,
      allPositive: Boolean,
      appendPartitions: Option[Int]
  )

  private final class WindowSinglePassWrite(val directSql: String, cascade: => String) extends WindowSinglePassPlan {
    lazy val cascadeSql: String = cascade
  }

  /** `singleKey` is false when the ON clause has more than the parsed comparison, so the
    * delete scopes by a composite key that the single-column rewrites cannot reproduce.
    */
  private case class WindowDeleteMerge(targetCol: String, sourceCol: String, subquery: String, singleKey: Boolean)

  private case class WindowCascadeMergeShape(
      affectedViewName: String,
      affectedStmtIdx: Option[Int],
      affectedCreateSql: Option[String],
      deleteStmtIdx: Int,
      insertStmtIdx: Int,
      partitionCol: String,
      affectedCol: String
  )

  private case class WindowCascadeMergePlan(
      deleteStmtIdx: Int,
      insertStmtIdx: Int,
      deleteSql: String,
      insertSql: String,
      restoreSql: String
  )

  private case class BoundedRankShape(
      sourceShort: String,
      partitionCols: Seq[String],
      orderCol: String,
      orderDirection: String,
      rankFunction: String,
      limit: Int
  )

  private val WindowReplaceMaxLiteralKeys    = 1000
  private val CdfWindowReplaceMaxLiteralKeys = 10000
  private val WindowActiveKeysEnabledKey     = "spark.openivm.refresh.windowActiveKeys.enabled"
  private val WindowDuplicateInsertsKey      = "spark.openivm.refresh.windowDuplicateInserts.enabled"
  private val WindowResultDiffWholeTargetKey = "spark.openivm.refresh.windowResultDiffWholeTarget.enabled"
  private val WindowActiveKeysMaxFraction    = 0.5
  private val RegularNtermMaxLiteralKeys     = 10000
  private val WindowReplaceMaxPredicateBytes = 1024 * 1024
  private val MaxHashedRepairKeys            = WindowReplaceMaxPredicateBytes / java.lang.Long.BYTES

  private def buildWindowNetChangeProbeSql(
      spark: SparkSession,
      targetId: TableIdentifier,
      viewDeltaPath: String
  ): Option[String] = {
    val targetSchema = spark.table(MvCommandHelper.sqlIdent(targetId)).schema
    if (targetSchema.isEmpty || !targetSchema.forall(field => RowOrdering.isOrderable(field.dataType))) None
    else {
      val targetColumns    = targetSchema.fieldNames.toSeq.map(quoteCol).mkString(", ")
      val escapedDeltaPath = viewDeltaPath.replace("`", "``")
      Some(
        s"""|SELECT 1
            |FROM delta.`$escapedDeltaPath`
            |GROUP BY $targetColumns
            |HAVING SUM(CAST(`openivm_multiplicity` AS BIGINT)) <> 0
            |LIMIT 1""".stripMargin
      )
    }
  }

  /** Delta (3.2 to 4.2) writes deletion vectors from a frame that holds the target and source
    * columns, then renames its own `path` column to `filePath`. `withColumnRenamed` renames every
    * column the resolver matches, so a target column named `path` makes `filePath` ambiguous and
    * the MERGE, DELETE or UPDATE fails. Such a target is rewritten copy-on-write instead.
    */
  private[commands] def deletionVectorColumnConflictConf(
      spark: SparkSession,
      targetLocation: String
  ): Map[String, String] = {
    val resolver = spark.sessionState.conf.resolver
    val conflicts =
      try {
        val snapshot = DeltaLog.forTable(spark, new Path(targetLocation)).unsafeVolatileSnapshot
        snapshot.version >= 0 && snapshot.schema.fieldNames.exists(resolver(_, "path"))
      } catch { case NonFatal(_) => false }
    if (!conflicts) Map.empty
    else
      Seq("merge", "delete", "update")
        .map(command => s"spark.databricks.delta.$command.deletionVectors.persistent" -> "false")
        .toMap
  }

  private val CopyOnWriteMaxBytes = 16L * 1024 * 1024

  /** For small targets, copy-on-write avoids Delta's separate deletion-vector
    * job on keyed merges and on the delete inside a replaceWhere.
    */
  private def smallTargetWriteConf(
      spark: SparkSession,
      targetLocation: String,
      operation: String
  ): Map[String, String] = {
    val smallTarget =
      try {
        val snapshot = DeltaLog.forTable(spark, new Path(targetLocation)).unsafeVolatileSnapshot
        snapshot.version >= 0 && snapshot.sizeInBytes <= CopyOnWriteMaxBytes
      } catch { case NonFatal(_) => false }
    if (smallTarget) Map(s"spark.databricks.delta.$operation.deletionVectors.persistent" -> "false")
    else Map.empty
  }

  private def pruneInsertOnlyAggregateTarget(
      spark: SparkSession,
      targetLocation: String,
      merge: String,
      deltaCtas: String,
      deltaPath: String,
      batches: Seq[CdfChangeBatch]
  ): String = {
    // Only spend a Spark job collecting keys when CDF statistics indicate a small
    // delta and there are enough target files to benefit from file skipping.
    val maxKeys = 8
    if (batches.size != 1) return merge
    try {
      val snapshot = DeltaLog.forTable(spark, new Path(targetLocation)).update()
      if (snapshot.numOfFiles <= maxKeys) return merge
      val stats = SparkDeltaStatsService.forRefresh().deltaStatsFor(spark, batches)
      if (!stats.get(batches.head.baseTable).flatMap(_.rowCount).exists(rows => rows > 0 && rows <= 128)) return merge

      def keyColumns(condition: Expression): Seq[String] = condition match {
        case And(left, right) => keyColumns(left) ++ keyColumns(right)
        case EqualNullSafe(v: UnresolvedAttribute, d: UnresolvedAttribute) =>
          (v.nameParts, d.nameParts) match {
            case (Seq("v", target), Seq("d", source)) if target == source => Seq(target)
            case _                                                        => Nil
          }
        case _ => Nil
      }

      val keys = spark.sessionState.sqlParser
        .parsePlan(merge)
        .collect {
          case m: MergeIntoTable if m.notMatchedBySourceActions.isEmpty => keyColumns(m.mergeCondition)
        }
        .flatten
      if (keys.isEmpty) return merge
      val source = SparkRefreshRewriter.extractViewDeltaCtasBody(deltaCtas, deltaPath).map(spark.sql)
      val pruned = for {
        delta <- source
        key <- keys.find(k =>
          delta.schema.fields.exists { field =>
            field.name == k && Set[DataType](ByteType, ShortType, IntegerType, LongType)(field.dataType)
          }
        )
        values = delta.select(col(quoteCol(key))).distinct().limit(maxKeys + 1).collect()
        if values.nonEmpty && values.length <= maxKeys
      } yield {
        val target = s"v.${quoteCol(key)}"
        // Delta reduces an IN list to a min/max range for file skipping.
        val predicate = values
          .map(row => if (row.isNullAt(0)) s"$target IS NULL" else s"$target = ${row.get(0)}")
          .sorted
          .mkString(" OR ")
        SparkRefreshRewriter.restrictAggregateMergeTarget(merge, predicate)
      }
      pruned.getOrElse(merge)
    } catch {
      case NonFatal(e) =>
        logWarning(s"[openivm-mv] aggregate MERGE file pruning skipped: ${e.getMessage}")
        merge
    }
  }

  private def collectRegularNtermLiteralKeys(
      spark: SparkSession,
      requests: Seq[SparkRefreshRewriter.RegularNtermKeyRequest],
      sourceSchemas: Map[String, StructType]
  ): Map[SparkRefreshRewriter.RegularNtermKeyRequest, Seq[String]] = {
    val schemasByShort = sourceSchemas.map { case (table, schema) =>
      table.split("\\.").last.toLowerCase(java.util.Locale.ROOT) -> schema
    }
    // Several join sites can ask for the same source column under different CTE column names.
    val collected = scala.collection.mutable.Map.empty[(String, String), Option[Seq[String]]]
    requests.flatMap { request =>
      val sourceSchema = schemasByShort.get(request.sourceShortName.toLowerCase(java.util.Locale.ROOT))
      val sourceColumn = sourceSchema.flatMap { schema =>
        schema.fieldNames.filter(_.equalsIgnoreCase(request.outputColumn)).toList match {
          case List(field) => Some(field)
          case _           => None
        }
      }
      val safeCastType = request.castType
        .map(_.trim)
        .filter(_.matches("(?i)[A-Z][A-Z0-9_]*(?:\\s*\\([0-9,\\s]+\\))?"))
      sourceColumn.flatMap { column =>
        if (request.castType.isDefined && safeCastType.isEmpty) None
        else {
          val quotedColumn = quoteCol(column)
          val keyExpression = safeCastType
            .map(dataType => s"CAST($quotedColumn AS $dataType)")
            .getOrElse(quotedColumn)
          val deltaView = quoteCol(s"openivm_delta_${request.sourceShortName}")
          collected
            .getOrElseUpdate(
              (deltaView, keyExpression),
              try {
                val keys = spark.sql(
                  s"SELECT DISTINCT $keyExpression AS openivm_nterm_key FROM $deltaView " +
                    s"WHERE $quotedColumn IS NOT NULL LIMIT ${RegularNtermMaxLiteralKeys + 1}"
                )
                keys.persist()
                try
                  // A floating-point IN list would be pushed into the scan, where Parquet
                  // dictionaries separate -0.0 from 0.0. Leave those joins unpruned.
                  collectWindowReplaceKeySet(keys, "openivm_nterm_key", RegularNtermMaxLiteralKeys)
                    .filterNot(_.floating)
                    .map(_.literals)
                finally keys.unpersist()
              } catch {
                case NonFatal(e) =>
                  logWarning(
                    s"[openivm-mv] regular N-term key collection skipped for " +
                      s"${request.sourceShortName}.${request.outputColumn}: ${e.getMessage}"
                  )
                  None
              }
            )
            .map(request -> _)
        }
      }
    }.toMap
  }

  private def buildWindowSinglePassPlan(
      spark: SparkSession,
      meta: MvMetadata,
      targetId: TableIdentifier,
      rewrittenStatements: Seq[String],
      viewDeltaPath: String,
      allowFullSnapshot: Boolean
  ): Option[WindowSinglePassPlan] = {
    val insertIdx = rewrittenStatements.indexWhere(isWindowNewSnapshotInsertSql(_, targetId))
    if (insertIdx < 0) return None

    // Global windows have one affected domain: the entire result. CDF supplies
    // the exact downstream change feed from the single replacement commit, so
    // the old/new cascade table is unnecessary even when consumers exist.
    val wholeDeletes = rewrittenStatements.take(insertIdx).count(isWholeWindowDeleteSql(_, targetId))
    if (
      allowFullSnapshot && wholeDeletes == 1 &&
      rewrittenStatements.exists(isRawWindowSnapshotCtas(_, viewDeltaPath, Some(targetId)))
    ) return Some(windowSinglePassWrite(spark, meta, targetId, "true", viewDeltaPath))

    val deleteSqls = rewrittenStatements.take(insertIdx).filter(isWindowPartitionDeleteSql(_, targetId))
    if (deleteSqls.isEmpty) return None

    val keySets = deleteSqls.flatMap(collectWindowReplaceKeySet(spark, _))
    if (keySets.size != deleteSqls.size || keySets.isEmpty) return None
    buildWindowSinglePassPlanFromKeySets(spark, meta, targetId, keySets, viewDeltaPath)
  }

  private def buildWindowSinglePassPlanFromMaterializedKeys(
      spark: SparkSession,
      meta: MvMetadata,
      targetId: TableIdentifier,
      affectedViewName: String,
      affectedCol: String,
      targetCol: String,
      viewDeltaPath: String
  ): Option[WindowSinglePassPlan] = {
    val affectedRef = quoteCol(affectedViewName)
    val keyRows     = spark.sql(s"SELECT $affectedCol FROM $affectedRef")
    val integralKey = keyRows.schema.fields.exists { field =>
      field.dataType match {
        case org.apache.spark.sql.types.ByteType | org.apache.spark.sql.types.ShortType |
            org.apache.spark.sql.types.IntegerType | org.apache.spark.sql.types.LongType =>
          true
        case _ => false
      }
    }
    val keys = collectWindowReplaceKeySet(
      keyRows,
      targetCol,
      if (integralKey && FeatureGate.changeFeedMode(spark) == ChangeFeedMode.Cdf) CdfWindowReplaceMaxLiteralKeys
      else WindowReplaceMaxLiteralKeys
    ).getOrElse(return None)
    buildWindowSinglePassPlanFromKeySets(spark, meta, targetId, Seq(keys), viewDeltaPath)
  }

  private def buildWindowSinglePassPlanFromKeySets(
      spark: SparkSession,
      meta: MvMetadata,
      targetId: TableIdentifier,
      keySets: Seq[WindowReplaceKeySet],
      viewDeltaPath: String
  ): Option[WindowSinglePassPlan] = {
    if (keySets.forall(_.isEmpty))
      return Some(WindowSinglePassNoAffectedPartitions)

    val predicates = keySets.flatMap(_.predicate)
    if (predicates.isEmpty) return Some(WindowSinglePassNoAffectedPartitions)

    val predicate = predicates.mkString("(", " OR ", ")")
    if (predicate.length > WindowReplaceMaxPredicateBytes) return None

    Some(windowSinglePassWrite(spark, meta, targetId, predicate, viewDeltaPath))
  }

  private def windowSinglePassWrite(
      spark: SparkSession,
      meta: MvMetadata,
      targetId: TableIdentifier,
      predicate: String,
      viewDeltaPath: String
  ): WindowSinglePassWrite = {
    val escapedLocation = meta.location.replace("`", "``")
    // Native snapshot names use the public MV name, including for backing-table layouts.
    val view      = name.table.replace("`", "``")
    val targetRef = MvCommandHelper.sqlIdent(targetId)
    // REPLACE WHERE rejects any row outside the predicate, so repeating it on the snapshot
    // keeps the same rows. As a literal key filter Spark pushes it through the snapshot's
    // window partitions, grouping keys and UNION arms to the scans, unlike the snapshot's
    // EXISTS against the affected keys, which runs above the windows over every source row.
    val keyFilter = if (predicate == "true") "" else s"\nWHERE $predicate"
    val directSql =
      s"""|INSERT INTO delta.`$escapedLocation`
          |REPLACE WHERE $predicate
          |SELECT * FROM `openivm_new_$view`""".stripMargin + keyFilter
    val escapedDeltaPath = viewDeltaPath.replace("`", "``")
    def cascadeSql = {
      val targetColumns = spark.table(targetRef).columns.toSeq.map(quoteCol).mkString(", ")
      s"""|INSERT INTO delta.`$escapedLocation`
          |REPLACE WHERE $predicate
          |SELECT $targetColumns
          |FROM delta.`$escapedDeltaPath`
          |WHERE `openivm_multiplicity` > 0""".stripMargin
    }
    new WindowSinglePassWrite(directSql, cascadeSql)
  }

  private def buildWindowCascadeMergeShape(
      targetId: TableIdentifier,
      rewrittenStatements: Seq[String],
      viewDeltaPath: String
  ): Option[WindowCascadeMergeShape] = {
    val insertIdx = rewrittenStatements.indexWhere(isWindowNewSnapshotInsertSql(_, targetId))
    if (insertIdx < 0) return None
    val cascadeIdx = rewrittenStatements.indexWhere(isRawWindowSnapshotCtas(_, viewDeltaPath))
    if (cascadeIdx <= insertIdx) return None

    val deleteStatements = rewrittenStatements.zipWithIndex
      .take(insertIdx)
      .filter { case (sql, _) => isWindowPartitionDeleteSql(sql, targetId) }
    if (deleteStatements.size != 1) return None
    val (deleteSql, deleteIdx) = deleteStatements.head
    // A composite delete scopes by more than one column; rewriting it as a single-column
    // MERGE would replace whole groups with rows recomputed for the composite scope.
    val parsedDelete = parseWindowDeleteMerge(deleteSql).filter(_.singleKey).getOrElse(return None)
    val existingAffectedView = rewrittenStatements.zipWithIndex
      .take(deleteIdx)
      .flatMap { case (sql, idx) =>
        parseWindowAffectedViewCreate(sql).map(viewName => viewName -> idx)
      }
      .find { case (viewName, _) =>
        parsedDelete.subquery
          .toUpperCase(java.util.Locale.ROOT)
          .contains(viewName.toUpperCase(java.util.Locale.ROOT))
      }
    // An unrecognized affected-key view is created by the native program itself.
    // Re-deriving it here would read it before it exists.
    if (
      existingAffectedView.isEmpty &&
      parsedDelete.subquery.toUpperCase(java.util.Locale.ROOT).contains("OPENIVM_AFFECTED_")
    ) return None
    val affectedViewName =
      existingAffectedView.map(_._1).getOrElse(s"openivm_affected_${name.table}")
    val affectedCreateSql =
      if (existingAffectedView.isDefined) None
      else
        Some(
          s"""CREATE OR REPLACE TEMPORARY VIEW ${quoteCol(affectedViewName)} AS
             |${parsedDelete.subquery}""".stripMargin
        )

    Some(
      WindowCascadeMergeShape(
        affectedViewName = affectedViewName,
        affectedStmtIdx = existingAffectedView.map(_._2),
        affectedCreateSql = affectedCreateSql,
        deleteStmtIdx = deleteIdx,
        insertStmtIdx = insertIdx,
        partitionCol = parsedDelete.targetCol,
        affectedCol = parsedDelete.sourceCol
      )
    )
  }

  private def buildWindowCascadeMergePlan(
      spark: SparkSession,
      targetId: TableIdentifier,
      shape: WindowCascadeMergeShape,
      viewDeltaPath: String
  ): Option[WindowCascadeMergePlan] = {
    val targetRef     = MvCommandHelper.sqlIdent(targetId)
    val targetColumns = spark.table(targetRef).columns.toSeq.map(quoteCol).mkString(", ")
    val escapedPath   = viewDeltaPath.replace("`", "``")
    val affectedRef   = quoteCol(shape.affectedViewName)
    val deleteSql =
      s"""|MERGE INTO $targetRef AS v
          |USING (
          |  SELECT DISTINCT ${shape.affectedCol}
          |  FROM $affectedRef
          |) AS d
          |ON v.${shape.partitionCol} IS NOT DISTINCT FROM d.${shape.affectedCol}
          |WHEN MATCHED THEN DELETE""".stripMargin
    val insertSql =
      s"""|INSERT INTO $targetRef
          |SELECT $targetColumns
          |FROM delta.`$escapedPath`
          |WHERE `openivm_multiplicity` > 0""".stripMargin
    val restoreSql =
      s"""|INSERT INTO $targetRef
          |SELECT $targetColumns
          |FROM delta.`$escapedPath`
          |WHERE `openivm_multiplicity` < 0""".stripMargin
    Some(
      WindowCascadeMergePlan(
        deleteStmtIdx = shape.deleteStmtIdx,
        insertStmtIdx = shape.insertStmtIdx,
        deleteSql = deleteSql,
        insertSql = insertSql,
        restoreSql = restoreSql
      )
    )
  }

  /** Replace the affected partitions atomically using the keys as a relation.
    * This write does not need a signed cascade snapshot when the MV is terminal
    * or downstream MVs consume the target's change feed.
    */
  private def buildWindowPartitionMerge(
      spark: SparkSession,
      targetId: TableIdentifier,
      shape: WindowCascadeMergeShape,
      deleteSql: String
  ): Option[WindowSinglePassWrite] = {
    val targetRef  = MvCommandHelper.sqlIdent(targetId)
    val schema     = spark.table(targetRef).schema
    val keyName    = "__openivm_replace_key"
    val deleteName = "__openivm_replace_delete"
    val resolver   = spark.sessionState.analyzer.resolver
    def isKey(expression: Expression, alias: String, key: String): Boolean = expression match {
      case a: UnresolvedAttribute =>
        a.nameParts.size == 2 && resolver(a.nameParts.head, alias) && resolver(a.nameParts.last, stripSqlIdent(key))
      case _ => false
    }
    val singleKeyDelete = spark.sessionState.sqlParser
      .parsePlan(deleteSql)
      .collectFirst { case m: MergeIntoTable => m.mergeCondition }
      .exists {
        case EqualNullSafe(left, right) =>
          (isKey(left, "v", shape.partitionCol) && isKey(right, "d", shape.affectedCol)) ||
          (isKey(right, "v", shape.partitionCol) && isKey(left, "d", shape.affectedCol))
        case _ => false
      }
    if (!singleKeyDelete) return None
    if (schema.fieldNames.exists(c => resolver(c, keyName) || resolver(c, deleteName))) return None
    val keyType = spark
      .table(shape.affectedViewName)
      .schema
      .fields
      .find(f => resolver(f.name, stripSqlIdent(shape.affectedCol)))
      .map(_.dataType.sql)
      .getOrElse(return None)
    val columns      = schema.fieldNames.toSeq.map(quoteCol)
    val emptyColumns = schema.fields.map(f => s"CAST(NULL AS ${f.dataType.sql}) AS ${quoteCol(f.name)}")
    // Keep the affected key in a separate, source-typed column. Casting it
    // into a target column could change the original NULL-safe comparison.
    val sql =
      s"""|MERGE INTO $targetRef AS v
          |USING (
          |  SELECT ${columns.mkString(", ")}, CAST(NULL AS $keyType) AS $keyName,
          |         false AS $deleteName
          |  FROM ${quoteCol(s"openivm_new_${name.table}")}
          |  UNION ALL
          |  SELECT DISTINCT ${emptyColumns.mkString(", ")}, ${shape.affectedCol} AS $keyName,
          |         true AS $deleteName
          |  FROM ${quoteCol(shape.affectedViewName)}
          |) AS d
          |ON d.$deleteName AND v.${shape.partitionCol} IS NOT DISTINCT FROM d.$keyName
          |WHEN MATCHED THEN DELETE
          |WHEN NOT MATCHED AND NOT d.$deleteName THEN
          |  INSERT (${columns.mkString(", ")}) VALUES (${columns.map(c => s"d.$c").mkString(", ")})""".stripMargin
    Some(new WindowSinglePassWrite(sql, sql))
  }

  private case class WindowKeyedMerge(
      insertIdx: Int,
      skippedStatements: Set[Int],
      sql: String,
      shape: WindowRankOne.Shape,
      schema: StructType
  )

  private case class WindowAppendCandidates(
      shape: WindowRankOne.Shape,
      columns: Seq[String],
      rows: DataFrame,
      storedFlagPrefix: String
  ) {
    private val suffix      = UUID.randomUUID().toString.replace("-", "")
    val deltaName           = s"openivm_append_delta_$suffix"
    val bestName            = s"openivm_append_best_$suffix"
    val storedFlag          = s"${storedFlagPrefix}_$suffix"
    def changedName: String = s"openivm_append_changed_$suffix"
  }

  private def windowAppendCandidates(
      shape: WindowRankOne.Shape,
      schema: StructType,
      rows: DataFrame,
      storedFlagPrefix: String
  ): Option[WindowAppendCandidates] =
    if (rows.schema.map(f => f.name -> f.dataType) == schema.map(f => f.name -> f.dataType))
      Some(WindowAppendCandidates(shape, schema.fieldNames.toSeq, rows, storedFlagPrefix))
    else None

  private case class WindowAppendWinner(
      affectedIdx: Int,
      newIdx: Int,
      affectedView: String,
      candidates: WindowAppendCandidates
  )

  private def buildWindowKeyedMerge(
      spark: SparkSession,
      meta: MvMetadata,
      targetId: TableIdentifier,
      statements: Seq[String],
      viewDeltaPath: String
  ): Option[WindowKeyedMerge] = {
    val insertIdx   = statements.indexWhere(isWindowNewSnapshotInsertSql(_, targetId))
    val snapshotIdx = statements.indexWhere(isRawWindowSnapshotCtas(_, viewDeltaPath))
    val deletes = statements.take(insertIdx).indices.filter(i => isWindowPartitionDeleteSql(statements(i), targetId))
    if (insertIdx < 0 || snapshotIdx <= insertIdx || deletes.size != 1) return None
    val target = MvCommandHelper.sqlIdent(targetId)
    val schema = spark.table(target).schema
    val delete = parseWindowDeleteMerge(statements(deletes.head)).filter(_.singleKey).getOrElse(return None)
    WindowRankOne
      .recognize(spark, meta.querySql)
      .filter { shape =>
        shape.keys.size == 1 &&
        shape.keys.head.equalsIgnoreCase(stripSqlIdent(delete.targetCol)) &&
        shape.keys.head.equalsIgnoreCase(stripSqlIdent(delete.sourceCol))
      }
      .flatMap { shape =>
        WindowRankOne
          .mergeSql(target, schema, shape, s"openivm_old_${name.table}", s"openivm_new_${name.table}")
          .map(sql => WindowKeyedMerge(insertIdx, Set(deletes.head, snapshotIdx), sql, shape, schema))
      }
  }

  private case class WindowCdfAppendWinner(
      deleteIdxs: Set[Int],
      insertIdx: Int,
      sourceDeltaView: String,
      candidates: WindowAppendCandidates
  )

  /** Stored rank-one winners for a CDF refresh whose single source received only insertions.
    * Matches the plain delete+insert window program; anything else keeps its usual path.
    */
  private def buildWindowCdfAppendWinner(
      spark: SparkSession,
      meta: MvMetadata,
      targetId: TableIdentifier,
      statements: Seq[String],
      viewDeltaPath: String
  ): Either[String, WindowCdfAppendWinner] = {
    val insertIdx = statements.indexWhere(isWindowNewSnapshotInsertSql(_, targetId))
    if (insertIdx < 0) return Left("no_snapshot_insert")
    val deletes = statements.indices.filter(i => isWindowPartitionDeleteSql(statements(i), targetId))
    if (deletes.isEmpty) return Left("no_partition_delete")
    if (deletes.exists(_ > insertIdx)) return Left("delete_after_insert")
    val unrecognized = statements.indices.find { i =>
      val upper = statements(i).trim.toUpperCase(java.util.Locale.ROOT)
      !(i == insertIdx || deletes.contains(i) || upper.startsWith("CREATE OR REPLACE TEMPORARY VIEW ") ||
        upper.startsWith("DROP ") || isRawWindowSnapshotCtas(statements(i), viewDeltaPath))
    }
    if (unrecognized.isDefined) return Left(s"unrecognized_statement=${unrecognized.get + 1}")
    val sourceDeltaView = StagingDeltaView.deltaViewName(meta.sourceTables.head)
    if (!spark.catalog.tableExists(sourceDeltaView)) return Left("no_source_delta_view")
    val target = MvCommandHelper.sqlIdent(targetId)
    val schema = spark.table(target).schema
    val appended = spark
      .table(quoteCol(sourceDeltaView))
      .where(col(CdfChangePropagation.SignColumn) > 0)
      .drop(CdfChangePropagation.SignColumn, CdfChangePropagation.TimestampColumn)
    val shape = WindowRankOne.recognize(spark, meta.querySql).getOrElse(return Left("not_rank_one"))
    if (!WindowRankOne.mergeableSchema(schema, shape)) return Left("schema_not_mergeable")
    WindowRankOne.explainAppendedWinners(spark, meta.querySql, shape, appended).flatMap { rows =>
      windowAppendCandidates(shape, schema, rows, "openivm_append_flag")
        .map(WindowCdfAppendWinner(deletes.toSet, insertIdx, sourceDeltaView, _))
        .toRight("winner_schema_mismatch")
    }
  }

  private def buildWindowAppendWinner(
      spark: SparkSession,
      meta: MvMetadata,
      statements: Seq[String],
      merge: WindowKeyedMerge
  ): Option[WindowAppendWinner] = {
    val newIdx       = statements.indexWhere(isWindowNewSnapshotCreateSql)
    val affectedView = s"openivm_affected_${name.table}"
    val prefix =
      s"(?is)^\\s*CREATE OR REPLACE TEMPORARY VIEW `?${java.util.regex.Pattern.quote(affectedView)}`?\\s+AS\\s+".r
    val affectedIdx = statements.take(newIdx).indexWhere(prefix.findFirstIn(_).isDefined)
    if (!merge.shape.stableInput || affectedIdx < 0) return None
    // The compiler's linear-lineage program evaluates the original rank query on
    // signed delta scans only. Use its body to preserve Spark expression lowering.
    val linear =
      """(?is)\bAS\s+SELECT\s+DISTINCT\s+(?:`[^`]+`|[A-Za-z_][A-Za-z0-9_]*)\s+FROM\s*\(""".r
    val statement = statements(affectedIdx)
    val linearWinners = linear.findFirstMatchIn(statement).flatMap { start =>
      val end = matchingCloseParen(statement, start.end - 1)
      if (end < 0 || !statement.substring(end + 1).trim.equalsIgnoreCase("openivm_changed_partitions")) None
      else WindowRankOne.deltaWinners(spark, statement.substring(start.end, end), merge.shape)
    }
    // Direct-key and result-diff programs emit keys, not ranked rows. Bind the
    // original row-local input to the append-only delta views instead.
    val incoming = linearWinners.orElse(
      WindowRankOne.appendedInputWinners(spark, meta.querySql, merge.shape, meta.sourceTables)
    )
    incoming
      .flatMap(windowAppendCandidates(merge.shape, merge.schema, _, "openivm_append_stored"))
      .map(WindowAppendWinner(affectedIdx, newIdx, affectedView, _))
  }

  private def isWindowNewSnapshotInsertSql(sql: String, targetId: TableIdentifier): Boolean = {
    val upper = sql.trim.toUpperCase(java.util.Locale.ROOT)
    upper.startsWith(s"INSERT INTO ${MvCommandHelper.sqlIdent(targetId).toUpperCase(java.util.Locale.ROOT)}") &&
    upper.contains(s"FROM OPENIVM_NEW_${name.table.toUpperCase(java.util.Locale.ROOT)}")
  }

  private def collectWindowReplaceKeySet(spark: SparkSession, deleteMergeSql: String): Option[WindowReplaceKeySet] = {
    val parsed    = parseWindowDeleteMerge(deleteMergeSql).filter(_.singleKey).getOrElse(return None)
    val rawKeySql = rawWindowAffectedKeySql(parsed.subquery).getOrElse(return None)
    val probeSql =
      s"""SELECT * FROM (
         |$rawKeySql
         |) __openivm_window_replace_keys
         |LIMIT ${WindowReplaceMaxLiteralKeys + 1}""".stripMargin
    val df = spark.sql(probeSql)
    df.persist()
    try collectWindowReplaceKeySet(df, parsed.targetCol)
    finally df.unpersist()
  }

  private def collectWindowReplaceKeySet(
      df: org.apache.spark.sql.DataFrame,
      targetCol: String,
      maxLiteralKeys: Int = WindowReplaceMaxLiteralKeys
  ): Option[WindowReplaceKeySet] = {
    if (df.schema.fields.length != 1) return None
    val field = df.schema.fields.head
    val integralKey = field.dataType match {
      case org.apache.spark.sql.types.ByteType | org.apache.spark.sql.types.ShortType |
          org.apache.spark.sql.types.IntegerType | org.apache.spark.sql.types.LongType =>
        true
      case _ => false
    }
    val keys = df.selectExpr(windowKeyTransport(quoteCol(field.name), field.dataType).getOrElse(return None))
    val rows =
      if (integralKey) {
        // Integral cells are bounded in size, so one capped action can prove
        // completeness without first scheduling a separate count/size job.
        val bounded = keys.limit(maxLiteralKeys + 1).collect()
        if (
          bounded.length > maxLiteralKeys ||
          bounded.iterator.filterNot(_.isNullAt(0)).map(_.get(0).toString.length.toLong).sum >
            WindowReplaceMaxPredicateBytes
        ) return None
        bounded
      } else {
        // Variable-width keys still need a source-side size guard before any
        // values reach the driver, including a single oversized string.
        val sourceCol = quoteCol(field.name)
        val stats = df
          .selectExpr(
            "COUNT(*) AS openivm_key_count",
            s"COALESCE(SUM(LENGTH(CAST($sourceCol AS STRING))), 0) AS openivm_key_bytes"
          )
          .head()
        if (
          stats.getAs[Long]("openivm_key_count") > maxLiteralKeys ||
          stats.getAs[Long]("openivm_key_bytes") > WindowReplaceMaxPredicateBytes
        ) return None
        keys.collect()
      }
    val floating = field.dataType == FloatType || field.dataType == DoubleType
    val literals = scala.collection.mutable.ArrayBuffer.empty[String]
    var hasNull  = false
    var hasZero  = false
    rows.foreach { row =>
      if (row.isNullAt(0)) hasNull = true
      else if (floating && row.get(0).asInstanceOf[Number].doubleValue() == 0.0d) hasZero = true
      else
        windowKeyLiteral(row.get(0), field.dataType) match {
          case Some(lit) => literals += lit
          case None      => return None
        }
    }
    val distinct = literals.distinct.toSeq
    if (distinct.iterator.map(_.length.toLong + 2L).sum > WindowReplaceMaxPredicateBytes) return None
    Some(
      WindowReplaceKeySet(targetCol, distinct, hasNull, floating, Some(field.dataType.sql).filter(_ => hasZero))
    )
  }

  private def rawWindowAffectedKeySql(subquery: String): Option[String] = {
    val hasDeltaSource = "(?is)\\bFROM\\s+`?OPENIVM_DELTA_[A-Za-z0-9_]+`?".r.findFirstIn(subquery).isDefined
    // The early literal-key probe runs before the refresh program creates its affected-key views.
    val hasDeferredKeys = "(?is)\\bFROM\\s+`?OPENIVM_AFFECTED_[A-Za-z0-9_]+`?".r.findFirstIn(subquery).isDefined
    val hasExpensiveOperator =
      "(?is)\\b(?:UNION|INTERSECT|EXCEPT|JOIN)\\b|\\b(?:GROUP|ORDER)\\s+BY\\b|\\bOVER\\s*\\(".r
        .findFirstIn(subquery)
        .isDefined
    if (!hasDeltaSource || hasDeferredKeys || hasExpensiveOperator) return None

    val distinctSelect = "(?is)^\\s*SELECT\\s+DISTINCT\\s+".r
    distinctSelect.findPrefixMatchOf(subquery).map(m => "SELECT " + subquery.substring(m.end))
  }

  private def parseWindowAffectedViewCreate(sql: String): Option[String] = {
    val ident = """(?:`[^`]+`|[A-Za-z_][A-Za-z0-9_]*)"""
    val createRe =
      ("""(?is)^\s*CREATE\s+OR\s+REPLACE\s+TEMPORARY\s+VIEW\s+(""" + ident +
        """)\s+AS\b""").r
    createRe
      .findFirstMatchIn(sql)
      .map(m => stripSqlIdent(m.group(1)))
      .filter(_.toUpperCase(java.util.Locale.ROOT).startsWith("OPENIVM_AFFECTED_"))
  }

  private def parseWindowDeleteMerge(sql: String): Option[WindowDeleteMerge] = {
    val ident     = """(?:`[^`]+`|[A-Za-z_][A-Za-z0-9_]*)"""
    val usingOpen = "(?is)\\bUSING\\s*\\(".r.findFirstMatchIn(sql)
    val (sourceAlias, subquery, directSource, predicateAndAction) = usingOpen match {
      case Some(using) =>
        val openIdx  = using.end - 1
        val closeIdx = matchingCloseParen(sql, openIdx)
        if (closeIdx < 0) return None
        val after   = sql.substring(closeIdx + 1)
        val aliasRe = ("(?is)^\\s+(?:AS\\s+)?(" + ident + ")\\s+ON\\s+").r
        val alias   = aliasRe.findFirstMatchIn(after).getOrElse(return None)
        (stripSqlIdent(alias.group(1)), sql.substring(openIdx + 1, closeIdx).trim, None, after.substring(alias.end))
      case None =>
        val directRe = ("(?is)\\bUSING\\s+(" + ident + ")\\s+(?:AS\\s+)?(" + ident + ")\\s+ON\\s+").r
        val direct   = directRe.findFirstMatchIn(sql).getOrElse(return None)
        val source   = direct.group(1)
        (stripSqlIdent(direct.group(2)), "", Some(source), sql.substring(direct.end))
    }

    // These write plans can replace only one key; taking the first conjunct would delete unrelated partitions.
    val comparisonRe =
      ("(?is)(" + ident + ")\\.\\s*(" + ident + ")\\s*(?:<=>|IS\\s+NOT\\s+DISTINCT\\s+FROM)\\s*(" +
        ident + ")\\.\\s*(" + ident + ")").r
    val firstComparison = ("(?is)^\\s*" + comparisonRe.regex.stripPrefix("(?is)")).r
    val suffix          = "(?is)^\\s+WHEN\\s+MATCHED\\s+THEN\\s+DELETE\\s*;?\\s*$".r
    firstComparison.findPrefixMatchOf(predicateAndAction).flatMap { m =>
      val singleKey  = suffix.pattern.matcher(predicateAndAction.substring(m.end)).matches()
      val leftAlias  = stripSqlIdent(m.group(1))
      val rightAlias = stripSqlIdent(m.group(3))
      val columns =
        if (leftAlias.equalsIgnoreCase(sourceAlias)) Some(m.group(4).trim -> m.group(2).trim)
        else if (rightAlias.equalsIgnoreCase(sourceAlias)) Some(m.group(2).trim -> m.group(4).trim)
        else None
      columns.map { case (targetCol, sourceCol) =>
        val affectedSql = directSource.map(source => s"SELECT DISTINCT $sourceCol FROM $source").getOrElse(subquery)
        WindowDeleteMerge(targetCol, sourceCol, affectedSql, singleKey)
      }
    }
  }

  private def matchingCloseParen(sql: String, openIdx: Int): Int = {
    var depth    = 0
    var i        = openIdx
    var inSingle = false
    var inTick   = false
    while (i < sql.length) {
      val c = sql.charAt(i)
      if (inSingle) {
        if (c == '\'' && i + 1 < sql.length && sql.charAt(i + 1) == '\'') i += 1
        else if (c == '\'') inSingle = false
      } else if (inTick) {
        if (c == '`') inTick = false
      } else {
        c match {
          case '\'' => inSingle = true
          case '`'  => inTick = true
          case '('  => depth += 1
          case ')' =>
            depth -= 1
            if (depth == 0) return i
          case _ =>
        }
      }
      i += 1
    }
    -1
  }

  /** A key representation that survives the driver round trip exactly: string bytes,
    * timestamp microseconds and epoch days rather than JVM objects formatted in a zone.
    */
  private def windowKeyTransport(column: String, dataType: DataType): Option[String] =
    dataType match {
      case StringType    => Some(s"CAST($column AS BINARY)")
      case TimestampType => Some(s"unix_micros($column)")
      case DateType      => Some(s"unix_date($column)")
      case BooleanType | ByteType | ShortType | IntegerType | LongType | FloatType | DoubleType | _: DecimalType =>
        Some(column)
      case _ => None
    }

  /** Typed SQL for a value collected through [[windowKeyTransport]]. Its meaning does not depend
    * on string-literal escaping, the session time zone or the JVM default zone. A floating-point
    * zero has no such literal (see [[WindowReplaceKeySet]]).
    */
  private def windowKeyLiteral(value: Any, dataType: DataType): Option[String] =
    (value, dataType) match {
      case (bytes: Array[Byte], StringType)           => SparkRefreshRewriter.stringTargetKeyLiteral(bytes)
      case (micros: java.lang.Long, TimestampType)    => Some(s"timestamp_micros(${micros}L)")
      case (days: java.lang.Integer, DateType)        => Some(s"date_from_unix_date($days)")
      case (b: java.lang.Boolean, BooleanType)        => Some(if (b.booleanValue()) "TRUE" else "FALSE")
      case (bd: java.math.BigDecimal, _: DecimalType) => Some(bd.toPlainString)
      case (n @ (_: java.lang.Byte | _: java.lang.Short | _: java.lang.Integer | _: java.lang.Long), _) =>
        Some(n.toString)
      case (d: java.lang.Double, DoubleType) if java.lang.Double.isFinite(d) && d != 0.0d =>
        Some(s"CAST('${java.lang.Double.toString(d)}' AS DOUBLE)")
      case (f: java.lang.Float, FloatType) if java.lang.Float.isFinite(f) && f != 0.0f =>
        Some(s"CAST('${java.lang.Float.toString(f)}' AS FLOAT)")
      case _ => None
    }

  private def buildWindowSuffixSql(
      spark: SparkSession,
      meta: MvMetadata,
      targetId: TableIdentifier,
      viewDeltaPath: String
  ): Option[WindowSuffixSql] =
    windowSuffixShape(meta).flatMap { shape =>
      try {
        val mvCols     = spark.table(MvCommandHelper.sqlIdent(targetId)).columns.toSeq
        val sourceCols = spark.table(meta.sourceTables.head).columns.toSeq
        // This shortcut evaluates the user query, which cannot synthesize
        // native hidden ROWS positions. Keep the native refresh program when
        // the backing table has columns absent from the public result.
        val publicCols = spark.table(MvCommandHelper.sqlIdent(name)).columns.toSeq
        if (
          windowSuffixProvable(spark.sql(meta.querySql).queryExecution.analyzed, shape) &&
          mvCols.nonEmpty &&
          mvCols.forall(c => publicCols.exists(_.equalsIgnoreCase(c))) &&
          sourceCols.nonEmpty &&
          (shape.partitionCols :+ shape.orderCol).forall(c => mvCols.exists(_.equalsIgnoreCase(c))) &&
          sourceCols.forall(c => mvCols.exists(_.equalsIgnoreCase(c)))
        ) {
          val targetRef  = MvCommandHelper.sqlIdent(targetId)
          val colList    = mvCols.map(quoteCol).mkString(", ")
          val sourceList = sourceCols.map(quoteCol).mkString(", ")
          val partList   = shape.partitionCols.map(quoteCol).mkString(", ")
          val deltaRef   = s"`openivm_delta_${shape.sourceShort.replace("`", "``")}`"
          val orderCol   = quoteCol(shape.orderCol)
          val partExists = partitionMatch("openivm_suffix", "a", shape.partitionCols)
          val targetContextPartExists =
            partitionMatch("openivm_target_context", "a", shape.partitionCols)
          val maxExists = partitionMatch("openivm_suffix", "m", shape.partitionCols)
          // The physical query also computes native ROWS-window position state.
          val physicalQuery = meta.properties.getOrElse(MvMetadata.CompiledInitialLoadSqlKey, meta.querySql)
          replaceWindowSuffixSource(physicalQuery, "context_source", shape.sourceShort).map { suffixBody =>
            def suffixQuery(selectList: String): String =
              s"""|WITH affected AS (
                  |  SELECT DISTINCT $partList
                  |  FROM $deltaRef
                  |  WHERE `openivm_multiplicity` > 0
                  |),
                  |current_max AS (
                  |  SELECT $partList, MAX($orderCol) AS `openivm_max_order`
                  |  FROM $targetRef
                  |  GROUP BY $partList
                  |),
                  |context_source AS (
                  |  SELECT $sourceList
                  |  FROM $targetRef openivm_target_context
                  |  WHERE EXISTS (SELECT 1 FROM affected a WHERE $targetContextPartExists)
                  |  UNION ALL
                  |  SELECT $sourceList
                  |  FROM $deltaRef
                  |  WHERE `openivm_multiplicity` > 0
                  |)
                  |SELECT $selectList
                  |FROM ($suffixBody) openivm_suffix
                  |WHERE EXISTS (SELECT 1 FROM affected a WHERE $partExists)
                  |  AND (
                  |    NOT EXISTS (SELECT 1 FROM current_max m WHERE $maxExists)
                  |    OR openivm_suffix.$orderCol > (
                  |      SELECT MAX(m.`openivm_max_order`) FROM current_max m WHERE $maxExists
                  |    )
                  |  )""".stripMargin
            val suffixSelect         = suffixQuery(colList)
            val suffixViewDeltaQuery = suffixQuery(s"$colList, CAST(1 AS INT) AS `openivm_multiplicity`")
            val escapedViewDeltaPath = viewDeltaPath.replace("`", "``")
            WindowSuffixSql(
              insertSql = s"INSERT INTO $targetRef ($colList)\n$suffixSelect",
              viewDeltaCtasSql = s"""|CREATE OR REPLACE TABLE delta.`$escapedViewDeltaPath` USING DELTA AS
                    |$suffixViewDeltaQuery""".stripMargin,
              insertFromViewDeltaSql = s"""|INSERT INTO $targetRef ($colList)
                    |SELECT $colList
                    |FROM delta.`$escapedViewDeltaPath`
                    |WHERE `openivm_multiplicity` > 0""".stripMargin
            )
          }
        } else None
      } catch { case _: Throwable => None }
    }

  // The suffix shortcut rebuilds an affected partition from the view's rows and appends only the rows that sort after
  // them. That holds when the view's rows are the windows' input: the windows read the source through projections and
  // filters, and nothing filters, aggregates or deduplicates their output. Every window must partition by the shape's
  // columns and order first by its column, ascending with NULLs first. Only functions whose value for a row depends on
  // that row and the rows before it qualify: ROW_NUMBER, RANK, DENSE_RANK, LAG and aggregates whose frame ends at the
  // current row or before it. LEAD, NTILE, PERCENT_RANK, CUME_DIST, LAST_VALUE, NTH_VALUE and later frame bounds
  // change existing rows when a row is appended.
  private def windowSuffixProvable(plan: LogicalPlan, shape: WindowSuffixShape): Boolean = {
    import org.apache.spark.sql.catalyst.expressions.{
      Ascending,
      CurrentRow,
      DenseRank,
      Lag,
      NullsFirst,
      Rank,
      RowNumber,
      SpecifiedWindowFrame
    }
    import org.apache.spark.sql.catalyst.expressions.aggregate.Last
    import org.apache.spark.sql.catalyst.plans.logical.Window
    def column(e: Expression, name: String): Boolean = e match {
      case a: AttributeReference => a.name.equalsIgnoreCase(name)
      case _                     => false
    }
    def backward(bound: Expression): Boolean =
      bound == CurrentRow || (bound.foldable && (bound.eval() match {
        case n: Int  => n <= 0
        case n: Long => n <= 0L
        case _       => false
      }))
    def prefixClosed(e: WindowExpression): Boolean =
      (e.windowFunction match {
        case _: RowNumber | _: Rank | _: DenseRank => true
        case lag: Lag                              => backward(lag.offset)
        case agg: AggregateExpression              => !agg.aggregateFunction.isInstanceOf[Last]
        case _                                     => false
      }) && (e.windowSpec.frameSpecification match {
        case frame: SpecifiedWindowFrame => backward(frame.upper)
        case _                           => false
      })
    def spec(w: Window): Boolean =
      w.partitionSpec.size == shape.partitionCols.size &&
        w.partitionSpec.zip(shape.partitionCols).forall { case (e, c) => column(e, c) } &&
        w.orderSpec.headOption.exists(o =>
          o.direction == Ascending && o.nullOrdering == NullsFirst && column(o.child, shape.orderCol)
        ) &&
        w.windowExpressions.forall(_.collect { case e: WindowExpression => e }.forall(prefixClosed))
    def source(p: LogicalPlan): Boolean = p match {
      case _: Project | _: Filter | _: SubqueryAlias => p.children.forall(source)
      case _: View                                   => true
      case _                                         => p.children.isEmpty
    }
    def input(p: LogicalPlan): Boolean = p match {
      case w: Window                     => spec(w) && input(w.child)
      case _: Project | _: SubqueryAlias => p.children.forall(input)
      case _                             => source(p)
    }
    def output(p: LogicalPlan): Boolean = p match {
      case w: Window                               => input(w)
      case _: Project | _: SubqueryAlias | _: Sort => p.children.forall(output)
      case _                                       => false
    }
    output(plan)
  }

  private def windowSuffixBatchIsStrictSuffix(
      spark: SparkSession,
      meta: MvMetadata,
      targetId: TableIdentifier
  ): Boolean =
    windowSuffixShape(meta).exists { shape =>
      try {
        val targetRef = MvCommandHelper.sqlIdent(targetId)
        val deltaRef  = s"`openivm_delta_${shape.sourceShort.replace("`", "``")}`"
        val partList  = shape.partitionCols.map(quoteCol).mkString(", ")
        val orderCol  = quoteCol(shape.orderCol)
        val maxMatch  = partitionMatch("d", "m", shape.partitionCols)
        val hasBadSign = spark
          .sql(
            s"""SELECT 1
               |FROM $deltaRef
               |WHERE `openivm_multiplicity` IS NULL OR `openivm_multiplicity` <= 0
               |LIMIT 1""".stripMargin
          )
          .head(1)
          .nonEmpty
        if (hasBadSign) false
        else {
          val badPartition = spark
            .sql(
              s"""|SELECT 1
                  |FROM (
                  |  SELECT $partList,
                  |         MIN($orderCol) AS `openivm_min_order`,
                  |         SUM(CASE WHEN $orderCol IS NULL THEN 1 ELSE 0 END) AS `openivm_null_orders`
                  |  FROM $deltaRef
                  |  WHERE `openivm_multiplicity` > 0
                  |  GROUP BY $partList
                  |) d
                  |LEFT JOIN (
                  |  SELECT $partList, MAX($orderCol) AS `openivm_max_order`
                  |  FROM $targetRef
                  |  GROUP BY $partList
                  |) m
                  |ON $maxMatch
                  |WHERE d.`openivm_null_orders` > 0
                  |   OR (m.`openivm_max_order` IS NOT NULL AND NOT (d.`openivm_min_order` > m.`openivm_max_order`))
                  |LIMIT 1""".stripMargin
            )
            .head(1)
            .nonEmpty
          !badPartition
        }
      } catch { case _: Throwable => false }
    }

  private def buildBoundedRankInsertSql(
      spark: SparkSession,
      meta: MvMetadata,
      targetId: TableIdentifier
  ): Option[String] =
    boundedRankShape(meta).flatMap { shape =>
      try {
        val mvCols     = spark.table(MvCommandHelper.sqlIdent(targetId)).columns.toSeq
        val sourceCols = spark.table(meta.sourceTables.head).columns.toSeq
        if (
          mvCols.nonEmpty &&
          sourceCols.nonEmpty &&
          shape.partitionCols.nonEmpty &&
          (shape.partitionCols :+ shape.orderCol).forall(c => sourceCols.exists(_.equalsIgnoreCase(c)))
        ) {
          val targetRef   = MvCommandHelper.sqlIdent(targetId)
          val sourceRef   = quoteIdentPath(meta.sourceTables.head)
          val colList     = mvCols.map(quoteCol).mkString(", ")
          val sourceList  = sourceCols.map(quoteCol).mkString(", ")
          val partList    = shape.partitionCols.map(quoteCol).mkString(", ")
          val orderExpr   = s"${quoteCol(shape.orderCol)} ${shape.orderDirection}"
          val deltaRef    = s"`openivm_delta_${shape.sourceShort.replace("`", "``")}`"
          val baseMatch   = partitionMatch("openivm_base", "a", shape.partitionCols)
          val resultMatch = partitionMatch("openivm_bounded", "a", shape.partitionCols)
          replaceWindowSuffixSource(meta.querySql, "bounded_source", shape.sourceShort).map { boundedBody =>
            s"""|INSERT INTO $targetRef ($colList)
                |WITH affected AS (
                |  SELECT DISTINCT $partList
                |  FROM $deltaRef
                |  WHERE `openivm_multiplicity` != 0
                |),
                |bounded_source AS (
                |  SELECT $sourceList
                |  FROM (
                |    SELECT openivm_base.*,
                |           ${shape.rankFunction}() OVER (PARTITION BY $partList ORDER BY $orderExpr) AS `__openivm_bound_rank`
                |    FROM $sourceRef openivm_base
                |    WHERE EXISTS (SELECT 1 FROM affected a WHERE $baseMatch)
                |  ) openivm_ranked
                |  WHERE `__openivm_bound_rank` <= ${shape.limit}
                |)
                |SELECT $colList
                |FROM ($boundedBody) openivm_bounded
                |WHERE EXISTS (SELECT 1 FROM affected a WHERE $resultMatch)""".stripMargin
          }
        } else None
      } catch { case _: Throwable => None }
    }

  private def windowSuffixShape(meta: MvMetadata): Option[WindowSuffixShape] = {
    val sql = meta.querySql
    if (
      meta.sourceTables.size != 1 ||
      "(?is)\\bJOIN\\b".r.findFirstIn(sql).isDefined ||
      "(?is)\\bLEAD\\s*\\(|\\bFOLLOWING\\b|\\bROWS\\s+BETWEEN\\s+CURRENT\\s+ROW\\s+AND\\b|\\bRANGE\\s+BETWEEN\\s+CURRENT\\s+ROW\\s+AND\\b".r
        .findFirstIn(sql)
        .isDefined
    ) return None

    val overSpecs = "(?is)\\bOVER\\s*\\((.*?)\\)".r.findAllMatchIn(sql).map(_.group(1)).toVector
    if (overSpecs.isEmpty) return None

    val parsedSpecs = overSpecs.flatMap { spec =>
      val m = "(?is)\\bPARTITION\\s+BY\\s+(.+?)\\s+ORDER\\s+BY\\s+(.+?)(?:\\bROWS\\b|\\bRANGE\\b|$)".r
        .findFirstMatchIn(spec.trim)
      m.flatMap { hit =>
        for {
          parts <- columnList(hit.group(1))
          order <- ascendingColumn(hit.group(2).split(",").head)
        } yield parts -> order
      }
    }
    if (parsedSpecs.size != overSpecs.size) return None

    val (parts, order) = parsedSpecs.head
    if (parts.isEmpty || parsedSpecs.exists { case (p, o) => p != parts || o != order }) None
    else Some(WindowSuffixShape(meta.sourceTables.head.split("\\.").last, parts, order))
  }

  private def boundedRankShape(meta: MvMetadata): Option[BoundedRankShape] = {
    val sql = meta.querySql
    if (meta.sourceTables.size != 1 || "(?is)\\bJOIN\\b".r.findFirstIn(sql).isDefined) return None

    val rankRe =
      """(?is)\b(ROW_NUMBER|RANK)\s*\(\s*\)\s+OVER\s*\((.*?)\)\s+AS\s+(`[^`]+`|[A-Za-z_][A-Za-z0-9_]*)""".r
    val rankMatches = rankRe.findAllMatchIn(sql).toVector
    if (rankMatches.isEmpty) return None

    val parsed = rankMatches.flatMap { hit =>
      val spec = hit.group(2).trim
      val m = "(?is)\\bPARTITION\\s+BY\\s+(.+?)\\s+ORDER\\s+BY\\s+(.+?)(?:\\bROWS\\b|\\bRANGE\\b|$)".r
        .findFirstMatchIn(spec)
      m.flatMap { specHit =>
        for {
          parts <- columnList(specHit.group(1))
          order <- parseSingleOrderKey(specHit.group(2))
        } yield (
          hit.group(1).toUpperCase(java.util.Locale.ROOT),
          parts,
          order._1,
          order._2,
          stripSqlIdent(hit.group(3))
        )
      }
    }
    if (parsed.size != rankMatches.size) return None

    val (fn, parts, orderCol, orderDir, alias) = parsed.head
    val sameWindow = parsed.forall { case (f, p, o, d, a) =>
      f == fn && p == parts && o == orderCol && d == orderDir && a == alias
    }
    if (!sameWindow || parts.isEmpty) return None

    val aliasPattern         = java.util.regex.Pattern.quote(alias)
    val backtickAliasPattern = java.util.regex.Pattern.quote(s"`$alias`")
    val limitRe              = (s"(?is)(?:`?$aliasPattern`?|$backtickAliasPattern)\\s*<=\\s*(\\d+)").r
    limitRe.findFirstMatchIn(sql).flatMap { m =>
      scala.util.Try(m.group(1).toInt).toOption.filter(_ > 0).map { limit =>
        BoundedRankShape(
          sourceShort = meta.sourceTables.head.split("\\.").last,
          partitionCols = parts,
          orderCol = orderCol,
          orderDirection = orderDir,
          rankFunction = if (fn == "ROW_NUMBER") "RANK" else fn,
          limit = limit
        )
      }
    }
  }

  // Every PARTITION BY key as a plain column, or None. Dropping a computed key would merge distinct partitions.
  private def columnList(csv: String): Option[Seq[String]] = {
    val columns = csv.split(",").toSeq.map(stripSqlIdent)
    if (columns.forall(_.matches("[A-Za-z_][A-Za-z0-9_]*"))) Some(columns) else None
  }

  // An ORDER BY key as a plain column that sorts ascending with NULLs first, or None. A descending, NULLS LAST or
  // computed key places larger values elsewhere, so a later key must not stand in for it.
  private def ascendingColumn(key: String): Option[String] =
    Some(stripSqlIdent(key.trim.replaceAll("(?i)\\s+ASC$", ""))).filter(_.matches("[A-Za-z_][A-Za-z0-9_]*"))

  private def parseSingleOrderKey(orderSql: String): Option[(String, String)] = {
    val parts = orderSql.split(",").map(_.trim).filter(_.nonEmpty)
    if (parts.length != 1) None
    else {
      val raw   = parts.head
      val upper = raw.toUpperCase(java.util.Locale.ROOT)
      if (upper.contains(" NULLS ")) None
      else {
        val direction =
          if (upper.endsWith(" DESC")) "DESC"
          else "ASC"
        val col = raw.replaceAll("(?i)\\s+(ASC|DESC)\\s*$", "").trim.stripPrefix("`").stripSuffix("`")
        if (col.matches("[A-Za-z_][A-Za-z0-9_]*")) Some(col -> direction) else None
      }
    }
  }

  private def stripSqlIdent(ident: String): String =
    ident.trim.stripPrefix("`").stripSuffix("`")

  private def quoteIdentPath(path: String): String =
    path.split("\\.").map(quoteCol).mkString(".")

  private def partitionMatch(leftAlias: String, rightAlias: String, partitionCols: Seq[String]): String =
    partitionCols
      .map(c => s"$leftAlias.${quoteCol(c)} <=> $rightAlias.${quoteCol(c)}")
      .mkString(" AND ")

  private def quoteCol(col: String): String =
    s"`${col.replace("`", "``")}`"

  private def replaceWindowSuffixSource(sql: String, replacement: String, sourceShort: String): Option[String] = {
    val fromRe =
      ("(?is)\\bFROM\\s+((?:`[^`]+`|[A-Za-z_][A-Za-z0-9_]*)(?:\\.(?:`[^`]+`|[A-Za-z_][A-Za-z0-9_]*))?)" +
        "(\\s+(?:AS\\s+)?[A-Za-z_][A-Za-z0-9_]*)?").r
    val matches = fromRe
      .findAllMatchIn(sql)
      .filter(m => stripSqlIdent(m.group(1).split("\\.").last).equalsIgnoreCase(sourceShort))
      .toVector
    if (matches.size != 1) None
    else {
      val m      = matches.head
      val alias  = Option(m.group(2)).getOrElse("")
      val before = sql.substring(0, m.start)
      val after  = sql.substring(m.end)
      Some(s"${before}FROM $replacement$alias$after")
    }
  }

  private def isWindowPartitionAuxSql(sql: String): Boolean = {
    val upper = sql.trim.toUpperCase(java.util.Locale.ROOT)
    val view  = name.table.toUpperCase(java.util.Locale.ROOT)
    upper.startsWith(s"CREATE OR REPLACE TEMPORARY VIEW OPENIVM_OLD_$view") ||
    upper.startsWith(s"CREATE OR REPLACE TEMPORARY VIEW OPENIVM_NEW_$view") ||
    ((upper.startsWith("CREATE OR REPLACE TABLE DELTA.") || upper.startsWith("CREATE OR REPLACE TABLE DELTA.`")) &&
      upper.contains(s"FROM OPENIVM_OLD_$view") &&
      upper.contains(s"FROM OPENIVM_NEW_$view"))
  }

  private def isWindowNewSnapshotCreateSql(sql: String): Boolean = {
    val upper = sql.trim.toUpperCase(java.util.Locale.ROOT)
    upper.startsWith(
      s"CREATE OR REPLACE TEMPORARY VIEW OPENIVM_NEW_${name.table.toUpperCase(java.util.Locale.ROOT)}"
    )
  }

  private def isWholeWindowDeleteSql(sql: String, targetId: TableIdentifier): Boolean =
    sql.trim.stripSuffix(";").trim.equalsIgnoreCase(s"DELETE FROM ${MvCommandHelper.sqlIdent(targetId)}")

  private def isWindowPartitionDeleteSql(sql: String, targetId: TableIdentifier): Boolean = {
    val upper = sql.trim.toUpperCase(java.util.Locale.ROOT)
    val view  = name.table.toUpperCase(java.util.Locale.ROOT)
    upper.startsWith(s"MERGE INTO ${MvCommandHelper.sqlIdent(targetId).toUpperCase(java.util.Locale.ROOT)} AS ") &&
    (upper.contains("OPENIVM_DELTA_") || upper.contains(s"OPENIVM_AFFECTED_$view")) &&
    parseWindowDeleteMerge(sql).isDefined
  }

  private def isRawWindowSnapshotCtas(
      sql: String,
      viewDeltaPath: String,
      globalTarget: Option[TableIdentifier] = None
  ): Boolean = {
    val view = name.table.toUpperCase(java.util.Locale.ROOT)
    SparkRefreshRewriter
      .extractViewDeltaCtasBody(sql, viewDeltaPath)
      .exists { body =>
        val upper          = body.toUpperCase(java.util.Locale.ROOT)
        val positiveBranch = upper.split("UNION ALL", 2).lift(1).getOrElse("")
        upper.contains(s"FROM OPENIVM_OLD_$view") &&
        (upper.contains(s"FROM OPENIVM_NEW_$view") ||
          globalTarget.exists(id =>
            positiveBranch.contains(s"FROM ${MvCommandHelper.sqlIdent(id).toUpperCase(java.util.Locale.ROOT)}") &&
              positiveBranch.contains("CAST(1 AS INTEGER) AS OPENIVM_MULTIPLICITY")
          )) &&
        upper.contains("UNION ALL") &&
        upper.contains("CAST(-1 AS INTEGER) AS OPENIVM_MULTIPLICITY") &&
        upper.contains("CAST(1 AS INTEGER) AS OPENIVM_MULTIPLICITY") &&
        !upper.contains("EXCEPT")
      }
  }

  private def isWindowPartitionInsertSql(sql: String, targetId: TableIdentifier): Boolean = {
    val upper = sql.trim.toUpperCase(java.util.Locale.ROOT)
    upper.startsWith(s"INSERT INTO ${MvCommandHelper.sqlIdent(targetId).toUpperCase(java.util.Locale.ROOT)}") &&
    ((upper.contains("OPENIVM_RECOMPUTE") &&
      "\\bIN\\s*\\(\\s*SELECT\\s+DISTINCT\\b".r.findFirstIn(upper).isDefined &&
      upper.contains("OPENIVM_DELTA_")) ||
      upper.contains(s"FROM OPENIVM_NEW_${name.table.toUpperCase(java.util.Locale.ROOT)}"))
  }

  /** Advance the MV's tracked Delta version and prune fully-consumed staging
    * rows. Shared between the FullRefresh and incremental paths.
    *
    * MV-over-MV cascade trigger:
    *
    * For every other tracked MV that lists `name` as a source table, this
    * method ensures the downstream MV's next REFRESH does not short-circuit
    * on the `changeBatches.isEmpty` guard at the top of [[runUnderLock]].
    *
    * Two paths depending on `meta.emitsCascadeViewDelta`:
    *
    *  - **Cascade-delta-capable** (per [[MvMetadata.emitsCascadeViewDelta]]):
    *    nothing to synthesise here — the
    *    `MV_VIEW_DELTA` staging row was already recorded inside the
    *    incremental refresh's success block ([[runUnderLock]] step 3), or, for
    *    a recompute of a cascade-capable MV, by the full-refresh path's
    *    split-safe signed companion.
    *    Downstream MVs whose `MvMetadata.sourceTables` references this MV
    *    pick up that row via `StagingCatalog.collectFor`.
    *
    *  - **NOT cascade-delta-capable** (e.g. an unverified FullRefresh,
    *    DISTINCT_INCREMENTAL, SEMI_ANTI_RECOMPUTE, TOP_K, or a recompute MV
    *    whose compiled SQL emitted no real view-delta):
    *    is no persisted upstream delta downstream can consume. Synthesise a
    *    **unique per-refresh trigger** row so the downstream's
    *    next REFRESH fires. The unique suffix prevents
    *    `StagingCatalog.record`'s `(base_table, staging_path)` idempotency
    *    key from collapsing multiple consecutive triggers into one row with
    *    stale `consumed_by`. Downstream MVs over these upstream types are
    *    themselves FullRefresh-demoted at CREATE time, so they never
    *    interpret the trigger row's content — only its presence.
    *
    * Match the downstream's source-table entry by its trailing short-name
    * segment so the synthetic staging uses the exact form recorded in the
    * downstream's `MvMetadata.sourceTables` (the DML-interceptor convention
    * stores sources with their Spark-resolved namespace prefix, e.g.
    * `default.ch_sales_by_region`, but [[TableIdentifier]] for a
    * `CREATE MATERIALIZED VIEW` issued without a db prefix is db-less).
    */
  private def postRefreshCleanup(
      spark: SparkSession,
      name: TableIdentifier,
      meta: MvMetadata,
      changeBatches: Seq[ChangeBatch],
      viewNameStr: String,
      profile: RefreshProfile,
      sqlLog: RefreshSqlLog = RefreshSqlLog.NoOp,
      qlogOrder: java.util.concurrent.atomic.AtomicInteger = new java.util.concurrent.atomic.AtomicInteger(0),
      committedDataVersion: Option[Long] = None,
      replacementMeta: Option[MvMetadata] = None,
      suppressNonCascadeTrigger: Boolean = false
  ): Unit = {
    import MvCommandHelper._
    val sourceLocal = meta.properties.contains(DeltaSourcePolicy.Property)
    val propagation = if (sourceLocal) new CdfChangePropagation else ChangePropagationFactory.forSession(spark)
    val newVersion = committedDataVersion.getOrElse {
      DeltaTableVersion.requireLatest(spark, meta.location)
    }
    val witnessName = metaName(meta.name)
    val previousWitness =
      if (interceptWitnessEnabled(spark)) StagingCatalog.completedRefreshWitness(spark, witnessName) else None
    val sameCut = sourceLocal && newVersion == meta.lastVersion && changeBatches.isEmpty
    val witnessToken = previousWitness
      .filterNot(w => sameCut && meta.properties.get(StagingCatalog.CompletedRefreshTokenKey).contains(w.token))
      .map(_ => UUID.randomUUID().toString)
    def recordWitness(): Unit = witnessToken.foreach(token =>
      StagingCatalog.recordCompletedRefresh(spark, witnessName, token, newVersion, previousWitness.get.tableId)
    )
    var consumedWithAdvance = false
    profile.timeObservedStep("finalize_catalog_advance") {
      replacementMeta match {
        case _ if propagation.requiresDmlInterception && !FeatureGate.deltaCatalogEnabled(spark) =>
          MvCatalog.finalizeIntercept(spark, meta.name, newVersion, replacementMeta, changeBatches)
          consumedWithAdvance = true
        case Some(updated) =>
          MvCatalog.upsert(
            spark,
            updated.copy(
              lastVersion = newVersion,
              properties = updated.properties ++ witnessToken.map(StagingCatalog.CompletedRefreshTokenKey -> _)
            )
          )
          consumedWithAdvance = sourceLocal && !FeatureGate.deltaCatalogEnabled(spark)
        case None if propagation.mode == ChangeFeedMode.Cdf =>
          val cdfWatermarks = changeBatches
            .collect {
              case batch: CdfChangeBatch           => batch.baseTable -> batch.endVersionInclusive
              case batch: SourceVersionChangeBatch => batch.baseTable -> batch.endVersionInclusive
            }
            .groupBy(_._1)
            .map { case (baseTable, versions) => baseTable -> versions.map(_._2).max }
          // Record consumption in the same commit when the witness check that
          // separates the two writes has nothing to verify.
          consumedWithAdvance = witnessToken.isEmpty && propagation.isInstanceOf[CdfChangePropagation] &&
            MvCatalog.advanceStoredWithCdfWatermarksAndConsumed(
              spark,
              meta.name,
              viewNameStr,
              newVersion,
              cdfWatermarks,
              CdfChangePropagation.consumedVersions(changeBatches)
            )
          if (!consumedWithAdvance)
            MvCatalog.advanceStoredWithCdfWatermarks(spark, meta.name, newVersion, cdfWatermarks)
        case None if witnessToken.isDefined =>
          MvCatalog.advanceWithInterceptWitness(spark, meta.name, newVersion, witnessToken.get)
        case None => MvCatalog.advance(spark, name, newVersion)
      }
    }

    profile.timeObservedStep("finalize_mark_consumed") {
      witnessToken.foreach { token =>
        val actual = MvCatalog
          .lookupStored(spark, meta.name)
          .flatMap(_.properties.get(StagingCatalog.CompletedRefreshTokenKey))
        if (!actual.contains(token))
          throw new IllegalStateException(s"Catalog did not commit the refresh witness for $viewNameStr")
      }
      if (sourceLocal) recordWitness()
      if (!consumedWithAdvance) {
        propagation.markConsumed(spark, if (sourceLocal) witnessName else viewNameStr, changeBatches)
        if (sourceLocal) RetainedDeltaRows.committed(spark, witnessName)
      }
    }

    // Non-cascade trigger synthesis is intercept-mode only.  Under CDF mode
    // the downstream MV's next REFRESH naturally sees the new MV-data Delta
    // version when changes are collected.
    if (propagation.requiresDmlInterception) {
      val allMvs = profile.timeObservedStep("finalize_dependency_inventory") { MvCatalog.list(spark) }
      profile.timeObservedStep("finalize_prune_consumed") {
        StagingCatalog.pruneAfterRefresh(spark, viewNameStr, allMvs, pruneOwnDelta = true)
      }

      if (!meta.emitsCascadeViewDelta && !suppressNonCascadeTrigger) {
        val target = qualifiedSourceKey(spark, viewNameStr)
        // A consumer records this view under the name its query resolved, which a managed lakehouse spells under the
        // internal database it reports.
        val namesThisView = new SourceNames(spark, viewNameStr)
        val downstreamSourceKeys = allMvs
          .filterNot(_.refreshPolicy == RefreshPolicy.Full)
          .filterNot(m => qualifiedSourceKey(spark, metaName(m.name)) == target)
          .flatMap(_.sourceTables.filter(namesThisView))
          .distinct

        if (downstreamSourceKeys.nonEmpty) {
          OpenIvmStateBarrier.admitStateWrite(spark)
          val warehouse   = spark.conf.get("spark.sql.warehouse.dir").stripSuffix("/")
          val safeName    = viewNameStr.replaceAll("[^A-Za-z0-9_.-]", "_")
          val triggerPath = s"$warehouse/_openivm/triggers/$safeName/${UUID.randomUUID().toString}"
          // The actual write goes through the DataFrame API (Delta needs the
          // `.write.format("delta")…save(triggerPath)` shape, not `spark.sql`).
          // Synthesize an INSERT OVERWRITE representation so the query log
          // captures the user-readable intent.
          val syntheticSql =
            s"-- synthetic representation of postRefreshCleanup trigger write\n" +
              s"INSERT OVERWRITE delta.`$triggerPath`\n" +
              s"SELECT * FROM ${sqlIdent(name)} WHERE 1 = 0"
          val t0               = System.nanoTime()
          var triggerSucceeded = false
          try {
            spark
              .sql(s"SELECT * FROM ${sqlIdent(name)} WHERE 1 = 0")
              .write
              .format("delta")
              .mode("overwrite")
              .save(triggerPath)
            triggerSucceeded = true
          } finally {
            val ms = (System.nanoTime() - t0) / 1000000L
            sqlLog.record(
              category = "post_cleanup_stage",
              stmtOrder = qlogOrder.getAndIncrement(),
              attemptIdx = 0,
              stmtKind = "insert_overwrite",
              sql = syntheticSql,
              durationMs = ms,
              succeeded = triggerSucceeded
            )
          }

          val txnTs = new Timestamp(System.currentTimeMillis())
          downstreamSourceKeys.foreach { sourceKey =>
            StagingCatalog.record(
              spark,
              StagingDelta(
                baseTable = sourceKey,
                opType = StagingDelta.OpTypes.Overwrite,
                stagingPath = triggerPath,
                txnTs = txnTs,
                consumedBy = Seq.empty,
                producerRefreshId = Some(profile.refreshId)
              )
            )
          }
        }
      }
    }
    if (!sourceLocal) recordWitness()
  }

  /** Consume source changes after proving their materialized runtime delta views
    * are empty. Unlike [[postRefreshCleanup]], this intentionally does not
    * advance the MV Delta version or synthesize downstream cascade triggers,
    * because the MV table was not written and its logical contents did not
    * change.
    */
  private def consumeRefreshChangesWithoutMvWrite(
      spark: SparkSession,
      viewNameStr: String,
      changeBatches: Seq[ChangeBatch]
  ): Unit = {
    val propagation = ChangePropagationFactory.forSession(spark)
    propagation.markConsumed(spark, viewNameStr, changeBatches)
    if (propagation.requiresDmlInterception)
      StagingCatalog.pruneAfterRefresh(spark, viewNameStr, MvCatalog.list(spark), pruneOwnDelta = false)
  }

  /** True for refresh types whose openivm-emitted MERGE preserves rows whose
    * count monoid has retracted to zero. The Spark-side cleanup pass then
    * removes those rows so the user-visible MV reflects the live aggregate.
    */
  private def isCountMonoid(refreshType: Int): Boolean =
    refreshType == RefreshTypeCode.AggregateGroup ||
      refreshType == RefreshTypeCode.AggregateHaving ||
      refreshType == RefreshTypeCode.DistinctIncremental

  private def additiveCountAliases(plan: LogicalPlan, cardinality: String): Option[Set[String]] = {
    import org.apache.spark.sql.catalyst.expressions.Literal
    import org.apache.spark.sql.catalyst.expressions.aggregate.{Complete, Count, Sum}
    plan match {
      case group: Aggregate if group.groupingExpressions.nonEmpty && cardinality != "openivm_distinct_count" =>
        val additive = group.aggregateExpressions.forall {
          case Alias(AggregateExpression(_: Count | _: Sum, Complete, false, None, _), _) => true
          case a: Alias => group.groupingExpressions.exists(_.semanticEquals(a.child))
          case key      => group.groupingExpressions.exists(_.semanticEquals(key))
        }
        if (!additive || !group.aggregateExpressions.exists(_.exists(_.isInstanceOf[AggregateExpression]))) return None
        val counts = group.aggregateExpressions.collect {
          case Alias(AggregateExpression(c: Count, Complete, false, None, _), name) => name -> c
        }.toMap
        // COUNT(expr) can be zero in a live group. Only a hidden count or an unfiltered
        // count of a non-null literal measures the number of input rows.
        val hidden = cardinality == "openivm_count_star" && !group.output.exists(_.name.equalsIgnoreCase(cardinality))
        val explicit = counts.get(cardinality).exists {
          case Count(Seq(l: Literal)) => l.value != null
          case _                      => false
        }
        if (hidden || explicit) Some(counts.keySet) else None
      case _ => None
    }
  }

  /** SUM and AVG over FLOAT or DOUBLE add values in an order the definition does not fix. */
  private def floatingSums(plan: LogicalPlan): Boolean =
    plan.exists(_.expressions.exists(_.exists {
      case s: Sum     => s.child.dataType == DoubleType || s.child.dataType == FloatType
      case a: Average => a.child.dataType == DoubleType || a.child.dataType == FloatType
      case _          => false
    }))

  /** Resolve the column that tracks group cardinality for an incremental
    * aggregate refresh:
    *  - Prefer `openivm_count_star` when openivm emitted it (no user COUNT(*)
    *    in the view body).
    *  - Otherwise use the first unfiltered COUNT(*) alias of the view's
    *    `definition`. The `_ivm_count_col` that CREATE records is not read:
    *    earlier versions could record a FILTERed count there.
    *
    *  Returns None when neither is available — in which case the post-pass
    *  DELETE is skipped (no safe column to filter on).
    */
  private def countMonoidColumn(
      spark: SparkSession,
      name: TableIdentifier,
      definition: => LogicalPlan
  ): Option[String] = {
    import MvCommandHelper._
    val cols: Set[String] =
      try spark.table(sqlIdent(name)).schema.fieldNames.toSet
      catch { case _: Throwable => Set.empty[String] }
    countMonoidColumn(cols, definition)
  }

  private def countMonoidColumn(cols: Set[String], definition: => LogicalPlan): Option[String] = {
    // openivm injects `openivm_count_star` for AGGREGATE_GROUP / AGGREGATE_HAVING, and
    // `openivm_distinct_count` for views compiled from SELECT DISTINCT (which OpenIVM also
    // classifies as AGGREGATE_GROUP with a different hidden-column name).
    if (cols.contains("openivm_count_star")) Some("openivm_count_star")
    else if (cols.contains("openivm_distinct_count")) Some("openivm_distinct_count")
    else MvCommandHelper.extractCountStarAlias(definition).filter(cols.contains)
  }
}

// ---------------------------------------------------------------------------
// DropMaterializedViewCommand
// ---------------------------------------------------------------------------

private[spark] object MaterializedViewLifecycle extends org.apache.spark.internal.Logging {

  def viewDeltaDirectory(spark: SparkSession, storedName: TableIdentifier): Path = {
    val warehouse = spark.conf.get("spark.sql.warehouse.dir").stripSuffix("/")
    new Path(s"$warehouse/_ivm/view_deltas/${MvCommandHelper.viewDeltaNamespace(storedName)}")
  }

  private[spark] def removed(spark: SparkSession, name: TableIdentifier, data: Path): Boolean = {
    import MvCommandHelper._
    def absent(path: Path): Boolean = !path.getFileSystem(spark.sessionState.newHadoopConf()).exists(path)
    MvCatalog.lookupStored(spark, name).isEmpty &&
    Seq(name, MvCatalog.qualifiedName(spark, name)).distinct.forall { id =>
      !spark.catalog.tableExists(sqlIdent(id)) && !spark.catalog.tableExists(sqlIdent(dataTableId(id)))
    } && absent(data) && absent(viewDeltaDirectory(spark, name))
  }

  /** Whether the live relation and storage an MV registration names are still the objects
    * OpenIVM created.
    *
    * @param publicOwned the relation at the MV name is the OpenIVM table, or the public view
    *                    over the OpenIVM backing table
    * @param dataOwned   the Delta table at the registered location carries OpenIVM's CREATE marker
    * @param dataPresent a Delta table exists at the registered location
    * @param dataTableId the physical Delta identity from the same ownership snapshot
    * @param reason      why the registration is not fully owned; empty when it is
    */
  final case class LiveOwnership(
      publicOwned: Boolean,
      dataOwned: Boolean,
      dataPresent: Boolean,
      dataTableId: Option[String],
      reason: String,
      publicPresent: Boolean,
      resolvedDelta: Option[DeltaTableV2],
      resolvedViewHash: Option[String],
      resolvedProjection: Option[DeltaLog]
  ) {
    def owned: Boolean = publicOwned && dataOwned
  }

  /** Probe the live relation and storage an MV registration names. A relation replaced or
    * dropped outside OpenIVM (for example by a dbt `table` materialization) is not OpenIVM's
    * to drop. Read failures propagate instead of downgrading ownership.
    *
    * @param spark active session
    * @param name  registered MV identifier
    * @param meta  registered MV metadata
    */
  def liveOwnership(
      spark: SparkSession,
      name: TableIdentifier,
      meta: MvMetadata,
      reuseResolution: Boolean = false
  ): LiveOwnership = {
    import MvCommandHelper._

    val snapshot    = DeltaLog.forTable(spark, new Path(meta.location)).update()
    val dataPresent = snapshot.version >= 0L
    val dataOwned = dataPresent &&
      snapshot.metadata.configuration.get(CreateRecoveryWatermarksMarker).exists(_.equalsIgnoreCase("true"))
    val ident = sqlIdent(name)
    // A named Delta V2 table resolution proves table presence and supplies the
    // same properties as SHOW TBLPROPERTIES. For a public view, inspect both
    // its own descriptor and the underlying Delta relation from the same plan.
    val directDelta =
      if (reuseResolution && dataOwned && !meta.usesBackingDataTable) {
        val parts = spark.sessionState.sqlParser.parseMultipartIdentifier(ident)
        try {
          spark.sessionState.executePlan(UnresolvedTableOrView(parts, "Catalog.tableExists", true)).analyzed match {
            case ResolvedTable(_, _, table: DeltaTableV2, _) => Some(table)
            case _                                           => None
          }
        } catch {
          case e: AnalysisException if SparkCommandCompat.errorCondition(e).contains("TABLE_OR_VIEW_NOT_FOUND") =>
            None
        }
      } else None
    val hadoopConf = spark.sessionState.newHadoopConf()
    def qualified(path: Path): java.net.URI =
      path.getFileSystem(hadoopConf).makeQualified(path).toUri.normalize()
    val registeredData = qualified(new Path(meta.location))
    lazy val analyzed =
      try Some(spark.table(ident).queryExecution.analyzed)
      catch { case _: AnalysisException => None }
    val publicExists = directDelta.isDefined ||
      (reuseResolution && dataOwned && meta.usesBackingDataTable && analyzed.isDefined) ||
      MvCatalog.relationExists(spark, ident)
    val publicOwned = dataOwned && publicExists && {
      directDelta match {
        case Some(table) => qualified(table.deltaLog.dataPath) == registeredData
        case None =>
          analyzed.exists { plan =>
            plan.exists(_.isInstanceOf[View]) == meta.usesBackingDataTable &&
            DeltaTableVersion.deltaLogFromPlan(plan).exists(log => qualified(log.dataPath) == registeredData)
          }
      }
    }
    // Never use properties from a child view or from the backing Delta table.
    // Unknown wrappers, temporary views and missing hashes retain SHOW TBLPROPERTIES.
    val publicView =
      if (reuseResolution && publicOwned && meta.usesBackingDataTable)
        analyzed.flatMap {
          case SubqueryAlias(_, v: View)
              if !v.isTempView &&
                v.desc.identifier.catalog.forall(_ == "spark_catalog") =>
            Some(v)
          case _ => None
        }
      else None
    val expectedObject =
      if (meta.usesBackingDataTable) "the public view over its backing table" else "its materialized table"
    val reason =
      if (!dataPresent) s"no Delta table at ${meta.location}"
      else if (!dataOwned) s"the Delta table at ${meta.location} lacks $CreateRecoveryWatermarksMarker"
      else if (!publicExists) s"relation $ident does not exist"
      else if (!publicOwned) s"relation $ident is not $expectedObject"
      else ""
    val dataTableId = if (dataPresent) Option(snapshot.metadata.id).filter(_.nonEmpty) else None
    LiveOwnership(
      publicOwned,
      dataOwned,
      dataPresent,
      dataTableId,
      reason,
      publicExists,
      directDelta.filter(_ => publicOwned),
      publicView.flatMap(_.desc.properties.get(QueryHashKey)),
      publicView.filter(MvProjectionSource.isProjection).flatMap(DeltaTableVersion.deltaLogFromPlan)
    )
  }

  /** Refuse to maintain a registration whose recorded Delta table ID is not the table at its location. OpenIVM state
    * restored from before a DROP and re-CREATE at the same path names such a generation, and maintaining it would
    * overwrite the re-created view. A registration without a recorded ID is not checked here.
    *
    * @param spark    active session
    * @param name     requested MV identifier
    * @param meta     registered MV metadata
    * @param snapshot target observed at the decision point
    */
  def requireRegisteredGeneration(
      spark: SparkSession,
      name: TableIdentifier,
      meta: MvMetadata,
      snapshot: Snapshot
  ): Unit =
    meta.properties.get(MvMetadata.TargetDeltaTableIdKey).foreach { registered =>
      if (
        snapshot.version < 0L || snapshot.metadata.id != registered || !MvCatalog
          .sameBackingPath(spark, meta, snapshot.deltaLog)
      ) {
        val ident = MvCommandHelper.sqlIdent(name)
        throw new IllegalStateException(
          s"Materialized view $ident is registered to Delta table ID $registered, but the Delta table at " +
            s"${meta.location} has ID ${snapshot.metadata.id}. Its OpenIVM state predates a DROP and re-CREATE of " +
            "this view, or that storage was replaced outside OpenIVM; nothing was modified. Restore OpenIVM state " +
            "that records the current table."
        )
      }
      // An interrupted swap can leave an intact old Delta log at the registered path.
      if (
        StreamingDependencyWitness.configured(spark) && spark.catalog.tableExists(MvCommandHelper.sqlIdent(name)) &&
        !liveOwnership(spark, name, meta).publicOwned
      )
        throw new IllegalStateException(
          s"Materialized view ${MvCommandHelper.sqlIdent(name)} no longer resolves to its registered Delta table ID $registered; nothing was modified."
        )
    }

  val QueryHashKey = "dbt.fabricspark.materialized_view.query_hash"

  def liveQueryHash(spark: SparkSession, name: TableIdentifier, ownership: LiveOwnership): Option[String] =
    if (ownership.resolvedDelta.isDefined || ownership.resolvedViewHash.isDefined) {
      val hash = ownership.resolvedViewHash.orElse(
        ownership.resolvedDelta.flatMap(table => Option(table.properties().get(QueryHashKey)))
      )
      spark.sessionState.conf.redactOptions(hash.map(QueryHashKey -> _).toMap).get(QueryHashKey)
    } else showLiveQueryHash(spark, name)

  private def showLiveQueryHash(spark: SparkSession, name: TableIdentifier): Option[String] = {
    val rows = spark.sql(s"SHOW TBLPROPERTIES ${MvCommandHelper.sqlIdent(name)} ('$QueryHashKey')").collect()
    if (
      rows.length == 1 && rows.head.length == 2 && !rows.head.isNullAt(0) &&
      rows.head.getString(0) == QueryHashKey && !rows.head.isNullAt(1)
    ) Some(rows.head.getString(1))
    else None
  }

  /** DROP deletes owned storage before it removes the registration, so a DROP that stopped in between left a
    * registration that names nothing. Finish that step first, but only for the retirement the stopped DROP proved.
    */
  private def releaseRegistrationOverDeletedStorage(
      spark: SparkSession,
      name: TableIdentifier,
      meta: MvMetadata
  ): Unit = {
    import MvCommandHelper._

    val relation = if (meta.usesBackingDataTable) dataTableId(name) else name
    if (
      MvCatalog.registeredOverDeletedStorage(spark, relation, meta) &&
      StreamingDependencyWitness.retiredUnderRegistration(spark, meta)
    ) {
      val wrapper = meta.usesBackingDataTable &&
        (try {
          val existing = spark.sessionState.catalog.getTableMetadata(name)
          existing.tableType == org.apache.spark.sql.catalyst.catalog.CatalogTableType.VIEW &&
          existing.viewText.exists(_.contains(relation.table))
        } catch { case NonFatal(_) => false })
      if (wrapper) spark.sql(s"DROP VIEW IF EXISTS ${sqlIdent(name)}")
      spark.sql(s"DROP TABLE IF EXISTS ${sqlIdent(relation)}")
      logWarning(
        s"[openivm] removed the registration a stopped DROP left over the deleted storage of ${metaName(name)}"
      )
    }
  }

  /** [[releaseRegistrationOverDeletedStorage]] for a DROP that holds the view's locks, while `meta` is still its row. */
  def releaseStoppedDrop(spark: SparkSession, name: TableIdentifier, meta: MvMetadata): Unit =
    MvCatalog.withLifecycle(spark, name) {
      if (MvCatalog.lookupStored(spark, meta.name).contains(meta))
        releaseRegistrationOverDeletedStorage(spark, name, meta)
    }

  /** Drop one registered materialized view and remove its OpenIVM state. Catalog objects and
    * storage are dropped only while OpenIVM still owns them; a registration whose relation was
    * replaced or dropped outside OpenIVM is deregistered without touching the live relation.
    *
    * @param spark           active session
    * @param name            registered MV identifier
    * @param meta            registered MV metadata
    * @param operationId     insight operation identifier
    * @param probedOwnership ownership already probed by the caller under the same locks
    */
  def dropOne(
      spark: SparkSession,
      name: TableIdentifier,
      meta: MvMetadata,
      operationId: String,
      probedOwnership: Option[LiveOwnership] = None,
      onCatalogRemoved: () => Unit = () => ()
  ): Unit =
    MvCatalog.withLifecycle(spark, name)(dropHeld(spark, name, meta, operationId, probedOwnership, onCatalogRemoved))

  private def dropHeld(
      spark: SparkSession,
      name: TableIdentifier,
      meta: MvMetadata,
      operationId: String,
      probedOwnership: Option[LiveOwnership],
      onCatalogRemoved: () => Unit
  ): Unit = OpenIvmStateBarrier.withMutation(spark) {
    import MvCommandHelper._

    val viewName  = metaName(name)
    val ownership = probedOwnership.getOrElse(liveOwnership(spark, name, meta))
    // A replacement that could not delete its replaced data recorded it; the record goes with the row.
    val (deleted, outstanding) = MaterializedViewReplacement.settle(spark, meta)
    deleted.foreach { case (path, id) => CreatePublicationLedger.forget(spark, path, id) }
    if (outstanding.nonEmpty)
      throw new java.io.IOException(
        s"Could not remove the replaced data of $viewName at ${outstanding.keys.mkString(", ")}; " +
          "registration retained for retry"
      )
    releaseRegistrationOverDeletedStorage(spark, name, meta)
    StreamingDependencyWitness.beforeMaterializedDeletion(spark, meta)
    if (!ownership.owned) {
      logWarning(
        s"[openivm] materialized view $viewName was replaced or dropped outside OpenIVM " +
          s"(${ownership.reason}); removing its OpenIVM state without touching objects OpenIVM no longer owns"
      )
      OpenIvmInsightEvents.action(
        spark,
        operationId,
        viewName,
        org.openivm.spark.insights.OpenIvmInsightsContract.Operation.Drop,
        stage = "ownership_check",
        code = org.openivm.spark.insights.OpenIvmInsightsContract.Code.ExternalRelationRetained,
        message = "The materialized view was replaced or dropped outside OpenIVM; objects it no longer owns are kept.",
        status = "external_relation_retained",
        level = org.openivm.spark.insights.OpenIvmInsightsContract.Level.Warn,
        details = Seq(
          "reason"       -> ownership.reason,
          "public_owned" -> ownership.publicOwned,
          "data_owned"   -> ownership.dataOwned
        )
      )
    }
    val hadoopPath  = new Path(meta.location)
    val fs          = hadoopPath.getFileSystem(spark.sessionState.newHadoopConf())
    val pathExisted = fs.exists(hadoopPath)
    val pathDeleted =
      if (!pathExisted) true
      else if (!ownership.dataOwned) false
      else {
        fs.delete(hadoopPath, /* recursive = */ true)
        !fs.exists(hadoopPath)
      }
    if (pathExisted && ownership.dataOwned && !pathDeleted)
      throw new java.io.IOException(
        s"Could not remove owned MV storage at ${meta.location}; registration retained for retry"
      )

    if (meta.usesBackingDataTable) {
      if (ownership.publicOwned) {
        spark.sql(s"DROP VIEW IF EXISTS ${sqlIdent(name)}")
        OpenIvmInsightEvents.action(
          spark,
          operationId,
          viewName,
          org.openivm.spark.insights.OpenIvmInsightsContract.Operation.Drop,
          stage = "catalog_cleanup",
          code = org.openivm.spark.insights.OpenIvmInsightsContract.Code.PublicViewRemoved,
          message = "Removed the public materialized-view wrapper.",
          details = Seq("object_kind" -> "view")
        )
      }
      val backing = dataTableId(name)
      if (ownership.dataOwned && registrationResolvesTo(spark, backing, meta.location)) {
        spark.sql(s"DROP TABLE IF EXISTS ${sqlIdent(backing)}")
        OpenIvmInsightEvents.action(
          spark,
          operationId,
          viewName,
          org.openivm.spark.insights.OpenIvmInsightsContract.Operation.Drop,
          stage = "catalog_cleanup",
          code = org.openivm.spark.insights.OpenIvmInsightsContract.Code.BackingTableRemoved,
          message = "Removed the materialized-view backing table.",
          details = Seq("object_kind" -> "backing_table")
        )
      }
    } else if (ownership.publicOwned) {
      spark.sql(s"DROP TABLE IF EXISTS ${sqlIdent(name)}")
      OpenIvmInsightEvents.action(
        spark,
        operationId,
        viewName,
        org.openivm.spark.insights.OpenIvmInsightsContract.Operation.Drop,
        stage = "catalog_cleanup",
        code = org.openivm.spark.insights.OpenIvmInsightsContract.Code.MaterializedTableRemoved,
        message = "Removed the materialized-view table.",
        details = Seq("object_kind" -> "materialized_table")
      )
    }

    if (StreamingDependencyWitness.configured(spark) && (!pathDeleted || fs.exists(hadoopPath)))
      throw new AnalysisException(
        "_LEGACY_ERROR_TEMP_2273",
        Map("message" -> s"Cannot retire materialized dependencies while data remains at '${meta.location}'")
      )
    OpenIvmInsightEvents.action(
      spark,
      operationId,
      viewName,
      org.openivm.spark.insights.OpenIvmInsightsContract.Operation.Drop,
      stage = "storage_cleanup",
      code = org.openivm.spark.insights.OpenIvmInsightsContract.Code.StoragePathRemoved,
      message = "Processed materialized-view storage-path cleanup.",
      details = Seq(
        "path"     -> meta.location,
        "existed"  -> pathExisted,
        "deleted"  -> pathDeleted,
        "retained" -> (pathExisted && !ownership.dataOwned)
      )
    )

    if (pathDeleted)
      meta.properties
        .get(MvMetadata.TargetDeltaTableIdKey)
        .foreach(CreatePublicationLedger.forget(spark, meta.location, _))
    RangeAggregateState.retireStored(spark, meta)
    val mvQual  = metaName(meta.name)
    val mvShort = meta.name.identifier
    if (meta.properties.contains(DeltaSourcePolicy.Property) && FeatureGate.deltaCatalogEnabled(spark))
      RetainedDeltaRows.retire(spark, mvQual)
    val shortOwnedByAnother = mvShort != mvQual &&
      MvCatalog.lookupStored(spark, TableIdentifier(mvShort)).isDefined
    val propagation = ChangePropagationFactory.forSession(spark)
    propagation.removeForBaseTable(spark, mvQual)
    if (mvShort != mvQual && !shortOwnedByAnother) propagation.removeForBaseTable(spark, mvShort)
    OpenIvmInsightEvents.action(
      spark,
      operationId,
      viewName,
      org.openivm.spark.insights.OpenIvmInsightsContract.Operation.Drop,
      stage = "change_propagation_cleanup",
      code = org.openivm.spark.insights.OpenIvmInsightsContract.Code.ChangePropagationRowsRemoved,
      message = "Removed materialized-view change-propagation rows.",
      details = Seq(
        "qualified_identity" -> mvQual,
        "short_identity"     -> mvShort
      )
    )
    CdfWatermarkCatalog.removeForView(spark, mvQual)
    if (mvShort != mvQual && !shortOwnedByAnother) CdfWatermarkCatalog.removeForView(spark, mvShort)
    CdfWatermarkCatalog.removeForBaseTable(spark, mvQual)
    if (mvShort != mvQual && !shortOwnedByAnother) CdfWatermarkCatalog.removeForBaseTable(spark, mvShort)
    OpenIvmInsightEvents.action(
      spark,
      operationId,
      viewName,
      org.openivm.spark.insights.OpenIvmInsightsContract.Operation.Drop,
      stage = "cdf_watermark_cleanup",
      code = org.openivm.spark.insights.OpenIvmInsightsContract.Code.CdfWatermarkStateRemoved,
      message = "Removed materialized-view CDF watermark state.",
      details = Seq(
        "qualified_identity" -> mvQual,
        "short_identity"     -> mvShort
      )
    )

    val viewDeltaNsPath = viewDeltaDirectory(spark, meta.name)
    try {
      val vdFs             = viewDeltaNsPath.getFileSystem(spark.sessionState.newHadoopConf())
      val namespaceExisted = vdFs.exists(viewDeltaNsPath)
      val namespaceDeleted = !namespaceExisted || vdFs.delete(viewDeltaNsPath, /* recursive = */ true)
      OpenIvmInsightEvents.action(
        spark,
        operationId,
        viewName,
        org.openivm.spark.insights.OpenIvmInsightsContract.Operation.Drop,
        stage = "view_delta_cleanup",
        code = org.openivm.spark.insights.OpenIvmInsightsContract.Code.ViewDeltaNamespaceRemoved,
        message = "Processed materialized-view delta-namespace cleanup.",
        details = Seq(
          "path"    -> viewDeltaNsPath.toString,
          "existed" -> namespaceExisted,
          "deleted" -> namespaceDeleted
        )
      )
    } catch {
      case error: Throwable =>
        OpenIvmInsightEvents.action(
          spark,
          operationId,
          viewName,
          org.openivm.spark.insights.OpenIvmInsightsContract.Operation.Drop,
          stage = "view_delta_cleanup",
          code = org.openivm.spark.insights.OpenIvmInsightsContract.Code.ViewDeltaNamespaceCleanupFailed,
          message = "Materialized-view delta-namespace cleanup could not be completed.",
          status = "cleanup_warning",
          level = org.openivm.spark.insights.OpenIvmInsightsContract.Level.Warn,
          details = Seq("error_class" -> error.getClass.getName)
        )
    }

    org.openivm.spark.streaming.StreamingDependencyWitness.retireMaterializedEdges(spark, meta)
    MvCatalog.removeStored(spark, meta.name)
    StagingCatalog.retireCompletedRefresh(spark, mvQual)
    onCatalogRemoved()
    OpenIvmInsightEvents.action(
      spark,
      operationId,
      viewName,
      org.openivm.spark.insights.OpenIvmInsightsContract.Operation.Drop,
      stage = "catalog_metadata_cleanup",
      code = org.openivm.spark.insights.OpenIvmInsightsContract.Code.CatalogEntryRemoved,
      message = "Removed the OpenIVM catalog entry."
    )
  }
}

case class DropMaterializedViewCommand(
    name: TableIdentifier,
    ifExists: Boolean
) extends LeafRunnableCommand {

  override val output: Seq[Attribute] = Seq(
    AttributeReference("dropped_dependent", StringType, nullable = false)(),
    AttributeReference("kind", StringType, nullable = false)()
  )

  override def run(spark: SparkSession): Seq[Row] = {
    import MvCommandHelper._

    val viewName                              = metaName(name)
    var planned                               = Option.empty[StreamingTableManager.CascadePlan]
    def qualified(parts: Seq[String]): String = StreamingTableMetadata.qualifiedNameParts(spark, parts).mkString(".")
    def withDependents(error: Throwable, root: TableIdentifier): Throwable = {
      val names = planned.map(_.descendants.map(t => qualified(t.name))).getOrElse {
        val identity = StreamingDependencyCatalog.materializedIdentity(metaName(root))
        new MaterializedCascadeSources(spark).recordedDependents(identity, error)
      }
      if (names.isEmpty) return error
      val context = s"DROP MATERIALIZED VIEW $viewName (dependents: ${names.mkString(", ")})"
      val message = s"$context: ${error.getMessage}"
      error match {
        case _: AnalysisException =>
          new AnalysisException("_LEGACY_ERROR_TEMP_2273", Map("message" -> message), Some(error))
        case _: IllegalStateException => new IllegalStateException(message, error)
        case _: java.io.IOException   => new java.io.IOException(message, error)
        case _ =>
          error.addSuppressed(new IllegalStateException(context))
          error
      }
    }

    def lookupRoot(): Option[MvMetadata] =
      StreamingDependencyWitness
        .dropLookup(spark, name)
        .orElse(StreamingTableManager.archivedMaterializedRoot(spark, name))

    // A CREATE whose publication was lost can hold the name, even over a restored row whose DROP retired it.
    // Removing it first leaves only that retired row, which the rest of this DROP releases.
    val removedUnpublished = RestoredGeneration.holdsUnregistered(spark, name) &&
      RefreshMutex.withLocks(RestoredGeneration.unpublishedLocks(spark, name)) {
        MvCatalog.withLifecycle(spark, name)(RestoredGeneration.dropUnregistered(spark, name))
      }

    val retired = RestoredGeneration.stale(spark, name)
    val initialMeta = retired.map(_.meta).orElse {
      try
        MaterializedViewReplacement
          .recoverInterrupted(spark, name, StreamingDependencyWitness.dropLookup(spark, name))
          .orElse(StreamingTableManager.archivedMaterializedRoot(spark, name))
      catch { case NonFatal(error) => throw withDependents(error, name) }
    }
    if (name.database.isDefined && initialMeta.exists(_.name.database.isEmpty)) {
      // Legacy cascade identities are bare and must resolve in the target namespace.
      return org.apache.spark.sql.openivm.SparkSessionAccess.withIsolatedSession(spark) { isolated =>
        name.catalog.foreach(isolated.catalog.setCurrentCatalog)
        name.database.foreach(isolated.catalog.setCurrentDatabase)
        copy(name = TableIdentifier(name.table)).run(isolated)
      }
    }

    val operationId = UUID.randomUUID().toString
    val rootName    = initialMeta.map(_.name).getOrElse(name)
    val startedAt   = System.nanoTime()
    var outcome     = "drop_completed"

    OpenIvmInsightEvents.operationStarted(
      spark,
      operationId,
      viewName,
      org.openivm.spark.insights.OpenIvmInsightsContract.Operation.Drop
    )
    try {
      val lifecycleSettings = StreamingLifecycleSettings.fromSpark(spark)
      val admissionDeadline = LifecycleDeadline.start(
        lifecycleSettings.lifecycleAdmissionTimeout,
        context = LifecycleDeadlineContext(
          phase = "lifecycle_admission",
          operationId = Some(operationId),
          command = Some("drop"),
          targetRelation = Some(viewName)
        )
      )
      lazy val stopDeadline = LifecycleDeadline.start(
        lifecycleSettings.stopTimeout,
        context = LifecycleDeadlineContext(
          phase = "stream_stop",
          operationId = Some(operationId),
          command = Some("drop"),
          targetRelation = Some(viewName)
        )
      )
      // With the dependency witness configured, a stopped DROP's retirement is proven only once no registration is
      // left, and the cascade plan below checks it.
      if (retired.isEmpty && StreamingDependencyWitness.configured(spark))
        initialMeta.foreach { meta =>
          RefreshMutex.withLocks(mvLockKeys(spark, name, Some(meta)), admissionDeadline) {
            MaterializedViewLifecycle.releaseStoppedDrop(spark, name, meta)
          }
        }
      val preflight = (if (retired.isDefined) None else lookupRoot()).map { meta =>
        val plan = StreamingTableManager.resolveMaterializedCascadePlan(spark, meta)
        planned = Some(plan)
        (meta, plan, MvCatalog.mvIdentity(meta), mvBackingIdentity(spark, meta))
      }
      val root       = retired.map(_.meta).orElse(preflight.map(_._1))
      val dependents = planned.toSeq.flatMap(_.descendants).map(t => qualified(t.name) -> t.kind)
      val rootIdentity =
        StreamingDependencyCatalog.materializedIdentity(root.map(m => metaName(m.name)).getOrElse(viewName))
      val lockKeys =
        mvLockKeys(spark, name, root) ++
          Seq(name.table, rootIdentity) ++ preflight.toSeq.flatMap(_._2.descendants.map(_.identity)) ++
          (if (root.isEmpty) CreateRecoveryProof.wrapperLocks(spark, name) else Nil)
      val publish = RefreshMutex.withLocks(
        lockKeys ++ retired.toSeq.flatMap(r => RestoredGeneration.locks(spark, name, r.live)),
        admissionDeadline
      ) {
        if (retired.nonEmpty) MvCatalog.withLifecycle(spark, name) {
          val (recordRemoval, publishDrop) = OpenIvmStateSync.prepareDropBackup(spark)
          OpenIvmStateBarrier.withMutation(spark) {
            RestoredGeneration.release(spark, name, retired.get)
            recordRemoval()
          }
          outcome = "drop_retired_registration"
          publishDrop
        }
        else
          lookupRoot() match {
            case None if preflight.isEmpty && (removedUnpublished || MvCatalog.withLifecycle(spark, name) {
                  CreateRecoveryProof.dropWrapper(spark, name)
                }) =>
              OpenIvmStateSync.retryDropBackup(spark)
            case None if ifExists =>
              outcome = "drop_missing_ignored"
              reclaimInterruptedCreates(spark, name)
              OpenIvmStateSync.retryDropBackup(spark)
            case None =>
              throw new AnalysisException(
                "TABLE_OR_VIEW_NOT_FOUND",
                Map("relationName" -> sqlIdent(name))
              )
            case Some(meta) =>
              val (plannedMeta, plan, plannedMvIdentity, plannedBackingIdentity) = preflight.getOrElse {
                throw new AnalysisException(
                  "_LEGACY_ERROR_TEMP_2273",
                  Map("message" -> s"Materialized view '$viewName' appeared during DROP admission")
                )
              }
              if (
                meta.location != plannedMeta.location ||
                MvCatalog.mvIdentity(meta) != plannedMvIdentity ||
                mvBackingIdentity(spark, meta) != plannedBackingIdentity
              )
                throw new AnalysisException(
                  "_LEGACY_ERROR_TEMP_2273",
                  Map("message" -> s"Materialized view '$viewName' changed during DROP admission")
                )
              val verified = StreamingTableManager.resolveMaterializedCascadePlan(spark, meta)
              if (verified != plan) {
                planned = None
                throw new AnalysisException(
                  "_LEGACY_ERROR_TEMP_2273",
                  Map(
                    "message" -> s"Materialized view '$viewName' dependencies changed during DROP admission"
                  )
                )
              }
              val cascadeReason = OpenIvmMaterializedViewInsightEvents.dropReason(spark, viewName)
              OpenIvmInsightEvents.decision(
                spark,
                operationId,
                viewName,
                org.openivm.spark.insights.OpenIvmInsightsContract.Operation.Drop,
                stage = "cascade_plan",
                code = org.openivm.spark.insights.OpenIvmInsightsContract.Code.DropCascadePlan,
                message = "Resolved the managed dependent cascade plan.",
                status = "planned",
                details = Seq(
                  "reason"          -> cascadeReason,
                  "dependent_count" -> plan.descendants.size,
                  "dependents" -> plan.descendants.zipWithIndex.map { case (target, index) =>
                    Map(
                      "order"     -> index,
                      "kind"      -> target.kind,
                      "name"      -> target.name.mkString("."),
                      "identity"  -> target.identity,
                      "caused_by" -> target.causedBy.getOrElse(rootIdentity),
                      "reason"    -> cascadeReason
                    )
                  }
                )
              )
              // Refused before the cascade drops anything while another driver changes this view.
              MvCatalog.withLifecycle(spark, name) {
                StreamingTableManager.withCascadeLocks(spark, plan.descendants, admissionDeadline) {
                  val (recordRemoval, publishDrop) = OpenIvmStateSync.prepareCascadeBackup(spark)
                  val cleanup = StreamingTableManager.dropResolvedCascade(
                    spark,
                    plan.descendants,
                    org.openivm.spark.streaming.StreamingArchiveContext(
                      action = "cascade",
                      operationId = operationId,
                      rootTarget = rootIdentity,
                      causedBy = Some(rootIdentity)
                    ),
                    stopDeadline,
                    root = Some(plan.root),
                    parentsByIdentity = plan.parentsByIdentity,
                    onCatalogRemoved = () => recordRemoval(None)
                  )
                  MaterializedViewLifecycle.dropOne(
                    spark,
                    name,
                    meta,
                    operationId,
                    onCatalogRemoved = () => recordRemoval(cleanup)
                  )
                  publishDrop
                }
              }
          }
      }
      // A failed state publication does not undo the local DROP.
      val dropped = if (outcome == "drop_missing_ignored") Seq.empty else dependents
      if (dropped.nonEmpty && dropped.forall(_._2 == "materialized"))
        logWarning(
          s"[openivm] DROP MATERIALIZED VIEW ${qualified(rootName.nameParts)} also dropped dependent materialized views (leaves first): " +
            dropped.map(_._1).mkString(", ")
        )
      publish()
      OpenIvmInsightEvents.operationFinished(
        spark,
        operationId,
        viewName,
        org.openivm.spark.insights.OpenIvmInsightsContract.Operation.Drop,
        outcome,
        (System.nanoTime() - startedAt) / 1000000L,
        failed = false
      )
      dropped.map { case (dependent, kind) => Row(dependent, kind) }
    } catch {
      case error: StreamingQueryStopException =>
        StreamingInsightEvents.stopFailed(
          spark,
          operationId,
          viewName,
          "drop",
          (System.nanoTime() - startedAt) / 1000000L,
          None,
          error,
          org.openivm.spark.insights.OpenIvmInsightsContract.Operation.Drop
        )
        throw withDependents(error, rootName)
      case error: LifecycleLockTimeoutException =>
        StreamingInsightEvents.admissionFailed(
          spark,
          operationId,
          viewName,
          "drop",
          (System.nanoTime() - startedAt) / 1000000L,
          error,
          org.openivm.spark.insights.OpenIvmInsightsContract.Operation.Drop
        )
        throw withDependents(error, rootName)
      case error: Throwable =>
        OpenIvmInsightEvents.operationFinished(
          spark,
          operationId,
          viewName,
          org.openivm.spark.insights.OpenIvmInsightsContract.Operation.Drop,
          outcome = "drop_failed",
          durationMs = (System.nanoTime() - startedAt) / 1000000L,
          failed = true
        )
        throw (if (NonFatal(error)) withDependents(error, rootName) else error)
    }
  }
}
