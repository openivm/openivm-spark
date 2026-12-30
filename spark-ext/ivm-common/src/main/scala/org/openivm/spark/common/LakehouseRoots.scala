package org.openivm.spark.common

import java.io.File
import java.net.URI
import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets
import java.util.Locale

import org.apache.commons.codec.binary.Base32
import org.apache.hadoop.fs.Path
import org.apache.spark.SparkContext
import org.apache.spark.sql.{AnalysisException, SparkSession}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.analysis.{NoSuchDatabaseException, NoSuchNamespaceException}
import org.apache.spark.sql.connector.catalog.CatalogNotFoundException
import org.apache.spark.sql.openivm.SparkSessionAccess
import org.openivm.spark.common.rocksdb.OpenIvmStateBarrier

import scala.jdk.CollectionConverters._
import scala.util.{Failure, Success, Try}

/** A view or streaming table on OneLake whose database is no lakehouse schema the session's catalog can locate, in an
  * application that names no state-sync location: OpenIVM could keep its state nowhere that outlives the session.
  */
final class LakehouseHomeUnresolvedException(message: String, cause: Throwable)
    extends IllegalStateException(message, cause)

/** A database the catalog now places elsewhere than it did when this Spark application, which names no state-sync
  * location, first located it. Its views' tables and the application's state follow the place it located first.
  */
final class LakehouseDatabaseMovedException(message: String) extends IllegalStateException(message)

/** A setting that puts one of OpenIVM's locations in a lakehouse other than the one a view or streaming table is kept
  * in, where OpenIVM would create its table in another lakehouse's `Tables` folder or keep its files where its own
  * lakehouse never finds them.
  *
  * @param key       the setting
  * @param lakehouse the lakehouse the setting's location is in
  * @param target    the lakehouse the view or streaming table is kept in
  */
final class LakehouseRootMismatchException(val key: String, val lakehouse: String, val target: String, message: String)
    extends IllegalStateException(message)

/** A view or streaming table whose OpenIVM state would land somewhere other than where its Spark application, which
  * names no state-sync location, already keeps its state: in another lakehouse, in a lakehouse while the application
  * keeps its state only on its driver, or outside every lakehouse while the application keeps its state in one.
  */
final class LakehouseHomeConflictException(message: String) extends IllegalStateException(message)

/** Where OpenIVM keeps its files when no setting names them, so one Spark environment serves any number of
  * lakehouses.
  *
  * A database is a lakehouse database when the catalog reports its location as `<root>/Tables` or
  * `<root>/Tables/<schema>`; `<root>` is its lakehouse. A view or streaming table in such a database keeps its data
  * where the catalog keeps the database's tables. A Spark application keeps one OpenIVM state tree, so the locations
  * of that tree (state sync, the telemetry mirror, the checkpoint archive and the work area) follow one home
  * lakehouse: the lakehouse of the first view or streaming table the application maintains. When that first object is
  * outside every lakehouse, the application keeps the tree only on its driver. An application that names its
  * state-sync location derives none of them, and every explicit setting wins, inside the lakehouse of the view or
  * streaming table only: a setting whose location is in another lakehouse fails before any change.
  */
object LakehouseRoots {
  val ManagedTablesRootKey: String = "spark.openivm.managedTablesRoot"
  val StateSyncFolder: String      = "Files/_openivm-state-sync"
  val ArchiveFolder: String        = "Files/_openivm-archive"
  val TelemetryFolder: String      = "Files/_openivm-telemetry"
  val WorkFolder: String           = "Files/_ivm-warehouse"

  /** The state directory of an application whose warehouse is not on the local filesystem, as Fabric uses it. */
  val LocalStatePath: String = "/tmp/openivm-state"

  private val Tables = "Tables"
  private val Files  = "Files"

  /** The lakehouse of a catalog location `<root>/Tables` or `<root>/Tables/<schema>`. */
  def rootOf(location: String): Option[String] =
    Try {
      val path   = new Path(location)
      val tables = if (path.getName == Tables) Some(path) else Option(path.getParent).filter(_.getName == Tables)
      tables.flatMap(folder => Option(folder.getParent)).filterNot(_.isRoot).map(_.toString)
    }.toOption.flatten

  def ofDatabase(spark: SparkSession, database: String): Option[String] =
    databaseLocation(spark, database).toOption.flatMap(rootOf)

  /** The location the session catalog reports for `database`. A Fabric lakehouse catalog refuses a schema's own name
    * in this lookup ("Failed to decode multipart name") although SQL resolves it, so after any refusal but a missing
    * database the location is the one `DESCRIBE SCHEMA` reports, while the session catalog is the current catalog that
    * SQL resolves the name in.
    *
    * On OneLake, an application that names no state-sync location derives where it keeps its views and its state from
    * this location on every command, and a lakehouse catalog can miss a schema that exists for a moment. There, the
    * location the application first found for a lakehouse schema serves a failed lookup while that folder exists, and
    * a failed lookup it can't serve is tried again. A lookup that reports another place than that first one fails with
    * [[LakehouseDatabaseMovedException]], which this method throws rather than returns, and the first location then
    * serves no failed lookup.
    */
  def databaseLocation(spark: SparkSession, database: String): Try[String] =
    if (!derivesLocations(spark)) catalogLocation(spark, database)
    else located(spark, database)

  /** [[describedLocation]] of the namespace `parts` names. On OneLake, in an application that names no state-sync
    * location, the location the last successful lookup of the namespace reported serves a failed one while that folder
    * exists. A failed lookup is not tried again, since a session may name a database one environment lacks.
    */
  def namespaceLocation(spark: SparkSession, parts: Seq[String]): Try[String] = {
    val described = Try(describedLocation(spark, parts))
    if (!derivesLocations(spark)) described
    else {
      val known = memo(lastDescribed, spark.sparkContext)(new Described())
      val key   = (scope(spark), parts)
      described match {
        case Success(location) =>
          known.put(key, location)
          described
        case failed => Option(known.get(key)).filter(present(spark, _)).fold(failed)(Success(_))
      }
    }
  }

  // Whether the application derives where it keeps views and state from their databases' locations.
  private def derivesLocations(spark: SparkSession): Boolean =
    !stateSyncNamed(spark) && onOneLake(spark.sparkContext)

  // The catalog and database a name resolves in.
  private def scope(spark: SparkSession): (String, String) =
    (Try(spark.catalog.currentCatalog()).getOrElse(""), Try(spark.catalog.currentDatabase).getOrElse(""))

  // The location the application first found for each lakehouse schema, by scope and name, and the schemas the
  // catalog placed elsewhere since.
  private final class Pinned {
    val first    = new java.util.concurrent.ConcurrentHashMap[((String, String), String), String]()
    val disputed = java.util.concurrent.ConcurrentHashMap.newKeySet[((String, String), String)]()
  }
  private val pinned = new java.util.WeakHashMap[SparkContext, Pinned]()

  private type Described = java.util.concurrent.ConcurrentHashMap[((String, String), Seq[String]), String]
  private val lastDescribed = new java.util.WeakHashMap[SparkContext, Described]()

  // The pauses before each lookup that follows a failed one.
  private val RetryPauseMillis = Seq(100L, 300L, 900L)

  /** `lookup` again after each of the pauses a failed lookup of a lakehouse schema waits, about 1.3 seconds in all,
    * until it succeeds: a lakehouse catalog can miss a schema that exists for a moment. The last failure when none
    * succeeds.
    */
  def lookAgain[T](lookup: => Try[T]): Try[T] = {
    val attempts = RetryPauseMillis.iterator.map { pause =>
      Thread.sleep(pause)
      lookup
    }
    var attempt = attempts.next()
    while (attempt.isFailure && attempts.hasNext) attempt = attempts.next()
    attempt
  }

  private def located(spark: SparkSession, database: String): Try[String] = {
    val pins = memo(pinned, spark.sparkContext)(new Pinned)
    val key  = (scope(spark), database)
    // The first location, while the catalog placed the schema nowhere else since and its folder exists.
    def usable: Option[String] =
      Option(pins.first.get(key)).filter(present(spark, _)).filterNot(_ => pins.disputed.contains(key))
    val pauses  = RetryPauseMillis.iterator
    var attempt = catalogLocation(spark, database)
    while (attempt.isFailure && pauses.hasNext && usable.isEmpty) {
      Thread.sleep(pauses.next())
      attempt = catalogLocation(spark, database)
    }
    attempt match {
      case Success(location) =>
        val first = Option(pins.first.get(key)).orElse(
          if (rootOf(location).isEmpty) None else Option(pins.first.putIfAbsent(key, location))
        )
        first.filterNot(same(spark, _, location)).foreach { was =>
          pins.disputed.add(key)
          throw new LakehouseDatabaseMovedException(
            s"Database $database is now at $location, but this Spark application first found it at $was. OpenIVM " +
              "keeps the database's views, and finds the application's state, where it first found the database, so " +
              "it stops rather than maintain them in two places. Run them from a new Spark application, or set " +
              s"${FeatureGate.StateSyncUriKey} and $ManagedTablesRootKey."
          )
        }
        attempt
      case failed => usable.fold(failed)(Success(_))
    }
  }

  // Whether the folder at `location` exists. A catalog that misses a schema for a moment leaves its folder in place.
  private def present(spark: SparkSession, location: String): Boolean =
    Try {
      val path = new Path(location)
      path.getFileSystem(spark.sessionState.newHadoopConf()).getFileStatus(path).isDirectory
    }.getOrElse(false)

  /** The location one lookup of the session catalog reports for `database`, as [[databaseLocation]] reads it, without
    * the location an application remembers for it.
    */
  def catalogLocation(spark: SparkSession, database: String): Try[String] =
    Try(spark.sessionState.catalog.getDatabaseMetadata(database).locationUri.toString).recoverWith {
      case refused
          if !missingDatabase(refused) && Try(spark.catalog.currentCatalog()).toOption.contains("spark_catalog") =>
        Try(describedLocation(spark, Seq(database))).recoverWith { case error =>
          error.addSuppressed(refused)
          Failure(error)
        }
    }

  /** The location `DESCRIBE SCHEMA` reports for the namespace `parts` names, resolved as SQL resolves it: `dbo` in the
    * current lakehouse, `other.dbo` in lakehouse `other`.
    */
  def describedLocation(spark: SparkSession, parts: Seq[String]): String =
    spark
      .sql(s"DESCRIBE SCHEMA EXTENDED ${parts.map(part => s"`${part.replace("`", "``")}`").mkString(".")}")
      .collect()
      .collectFirst { case row if row.getString(0).equalsIgnoreCase("Location") => row.getString(1) }
      .getOrElse(throw new IllegalStateException(s"DESCRIBE SCHEMA gives ${parts.mkString(".")} no location"))

  /** Whether `error` is the catalog's report that a database, or the catalog that would hold it, does not exist, as
    * when one environment lacks a database another has.
    */
  def missingDatabase(error: Throwable): Boolean =
    Iterator.iterate(error)(_.getCause).takeWhile(_ != null).take(8).exists { cause =>
      cause.isInstanceOf[NoSuchDatabaseException] || cause.isInstanceOf[NoSuchNamespaceException] ||
      cause.isInstanceOf[CatalogNotFoundException] ||
      Option(cause.getMessage).exists(m => m.contains("[SCHEMA_NOT_FOUND]") || m.contains("[CATALOG_NOT_FOUND]"))
    }

  /** The lakehouse of the database `id` names, or of the current database when it names none. */
  def ofObject(spark: SparkSession, id: TableIdentifier): Option[String] =
    Try(id.database.getOrElse(spark.catalog.currentDatabase)).toOption.flatMap(ofDatabase(spark, _))

  def explicitManagedTablesRoot(spark: SparkSession): Option[String] =
    spark.conf.getOption(ManagedTablesRootKey).map(_.trim).filter(_.nonEmpty)

  /** The `Tables` folder the catalog manages for `database` (the current one when None): the explicit root, else the
    * `Tables` folder of the database's lakehouse.
    */
  def managedTablesRoot(spark: SparkSession, database: Option[String]): Option[String] =
    explicitManagedTablesRoot(spark).orElse(
      Try(database.getOrElse(spark.catalog.currentDatabase)).toOption
        .flatMap(ofDatabase(spark, _))
        .map(root => s"$root/$Tables")
    )

  /** Whether the application names where its state is published; then nothing application-wide is derived. */
  def stateSyncNamed(spark: SparkSession): Boolean =
    Seq(FeatureGate.StateSyncUriKey, FeatureGate.GuardedStateSyncUriKey).exists { key =>
      SparkSessionAccess.contextConfOption(spark, key).exists(_.trim.nonEmpty)
    }

  /** Binds the home for a read of `id`, as a command on it does, when the application names no state-sync location
    * and `id` is in a lakehouse: an application whose first statement reads such a view restores the state its
    * lakehouse publishes.
    */
  def bindForRead(spark: SparkSession, id: TableIdentifier, kind: String): Unit =
    if (!stateSyncNamed(spark) && ofObject(spark, id).nonEmpty) bind(spark, id, kind)

  /** Where an application that names no state-sync location keeps its OpenIVM state, once its first view or streaming
    * table has decided it (see [[bind]]): synchronized with the lakehouse at `root`, or only on its driver after
    * `first`, a view or streaming table outside every lakehouse.
    */
  private sealed trait Home
  private final case class InLakehouse(root: String) extends Home
  private final case class OnDriver(first: String)   extends Home

  private val homes     = new java.util.WeakHashMap[SparkContext, Home]()
  private val workRoots = new java.util.WeakHashMap[SparkContext, String]()
  private val stateDirs = new java.util.WeakHashMap[SparkContext, Option[String]]()
  private val oneLake   = new java.util.WeakHashMap[SparkContext, java.lang.Boolean]()

  /** A home that a command decided while it still runs (see [[command]]): whether the driver held no OpenIVM state when
    * the command decided it, and whether another command has used it since.
    */
  private final class Provisional(val empty: Boolean) {
    var relied = false
  }
  private val provisional = new java.util.WeakHashMap[SparkContext, Provisional]()

  // The homes the command running on this thread decided, outermost command only.
  private final class Running {
    var decided = List.empty[(SparkContext, Provisional)]
  }
  private val running = new ThreadLocal[Option[Running]] {
    override def initialValue(): Option[Running] = None
  }

  /** Runs `body`, a command on a view or streaming table, so that a home [[bind]] decides while it runs is final only
    * once it completes (#487). A command that fails, or a dry run, withdraws the home it decided when the driver held
    * no OpenIVM state before it and holds none after it, and no other command used that home meanwhile: the next
    * command decides it. A command that opened OpenIVM state keeps the home it decided, since a home bound later over
    * that state would restore over it (#473). A command run inside another is part of that one.
    */
  def command[A](spark: SparkSession, dryRun: Boolean = false)(body: => A): A =
    if (running.get.nonEmpty) body
    else {
      val frame = new Running
      running.set(Some(frame))
      var completed = false
      try {
        val result = body
        completed = true
        result
      } finally {
        running.remove()
        settle(spark, frame, keep = completed && !dryRun)
      }
    }

  private def settle(spark: SparkSession, frame: Running, keep: Boolean): Unit = homes.synchronized {
    frame.decided.foreach { case (context, decision) =>
      if (provisional.get(context) eq decision) {
        provisional.remove(context)
        if (!keep && decision.empty && !decision.relied && !Try(holdsLocalState(spark)).getOrElse(true)) {
          homes.remove(context)
          workRoots.synchronized(workRoots.remove(context))
        }
      }
    }
  }

  // The application's home, which is `home` when no command has decided it yet.
  private def decide(spark: SparkSession)(home: => Home): Home = homes.synchronized {
    val context = spark.sparkContext
    val frame   = running.get
    Option(homes.get(context)) match {
      case Some(known) =>
        Option(provisional.get(context))
          .filterNot(decision => frame.exists(_.decided.exists(_._2 eq decision)))
          .foreach(_.relied = true)
        known
      case None =>
        val decided = home
        homes.put(context, decided)
        frame.foreach { command =>
          val decision = new Provisional(!Try(holdsLocalState(spark)).getOrElse(true))
          provisional.put(context, decision)
          command.decided ::= context -> decision
        }
        decided
    }
  }

  // Whether the driver holds any file of OpenIVM's local state.
  private def holdsLocalState(spark: SparkSession): Boolean = {
    val root = OpenIvmStateBarrier.root(spark)
    java.nio.file.Files.exists(root) && {
      val paths = java.nio.file.Files.walk(root)
      try paths.iterator().asScala.exists(path => java.nio.file.Files.isRegularFile(path))
      finally paths.close()
    }
  }

  private def memo[A](cache: java.util.WeakHashMap[SparkContext, A], context: SparkContext)(compute: => A): A =
    cache.synchronized {
      val known = cache.get(context)
      if (known != null) known
      else {
        val value = compute
        cache.put(context, value)
        value
      }
    }

  /** The application's home lakehouse, once a view or streaming table in a lakehouse has bound it (see [[bind]]). */
  def home(spark: SparkSession): Option[String] =
    if (stateSyncNamed(spark)) None else decided(spark).collect { case InLakehouse(root) => root }

  private def decided(spark: SparkSession): Option[Home] = homes.synchronized(Option(homes.get(spark.sparkContext)))

  /** The error code of [[requireRestoredState]]. */
  val StateNotRestored: String = "OPENIVM_STATE_NOT_RESTORED"

  /** Fails `command`, which reads the application's OpenIVM state and names no object, when it would silently miss the
    * state a lakehouse publishes. An application that names no state-sync location restores that state only once its
    * first view or streaming table binds its home lakehouse (see [[bind]]). Until then, and for good when that first
    * object is outside every lakehouse, such a command reads only the driver's local state, so it fails when the
    * current database is in a lakehouse that has published state. A read never binds the home itself: the
    * application's first view or streaming table may be in another lakehouse.
    */
  def requireRestoredState(spark: SparkSession, command: String): Unit =
    if (!stateSyncNamed(spark) && home(spark).isEmpty)
      Try(spark.catalog.currentDatabase).toOption.flatMap(ofDatabase(spark, _)).foreach { root =>
        val published = new Path(s"$root/$StateSyncFolder")
        if (Try(published.getFileSystem(spark.sessionState.newHadoopConf()).exists(published)).getOrElse(false)) {
          val (missed, remedy) = decided(spark) match {
            case Some(OnDriver(first)) =>
              (
                s"This one keeps that state only on its driver, because the first view or streaming table it " +
                  s"maintained, $first, is outside every lakehouse, so $command would show none of the state " +
                  s"published at $published.",
                "Run it from a Spark application whose first view or streaming table is in that lakehouse"
              )
            case _ =>
              (
                "An application restores that state from the lakehouse of the first view or streaming table it " +
                  s"maintains, and this one has maintained none yet, so $command would show only this driver's " +
                  s"state and none of the state published at $published.",
                "Run it after a command on a view or streaming table in that lakehouse"
              )
          }
          throw new AnalysisException(
            "_LEGACY_ERROR_TEMP_2273",
            Map(
              "message" -> (s"$StateNotRestored: $command reads this application's OpenIVM state. $missed $remedy, " +
                s"or set ${FeatureGate.StateSyncUriKey} to that location when the application starts. Nothing was " +
                "read.")
            )
          )
        }
      }

  /** Binds where the application keeps its OpenIVM state the first time it maintains a view or streaming table, before
    * that command opens any state: the lakehouse of `id` when `id` is in one, else, off OneLake, only the driver.
    * Afterwards it fails, before any change, for an object whose state would land elsewhere: an object in another
    * lakehouse, whose own lakehouse never restores that state tree; an object in a lakehouse while the application
    * keeps its state only on its driver, where binding the lakehouse would publish that driver's state to it and
    * restore the lakehouse's state over it; and an object outside every lakehouse while the application keeps its
    * state in one, whose state an application that starts with that object never restores. On OneLake it also fails
    * for an object in a database that is no lakehouse schema, whose state would not outlive the session. Whether or not
    * the application names its state-sync location, it fails, before any change, when a setting puts one of OpenIVM's
    * locations for `id` in another lakehouse than `id`'s (see [[explicitRoots]]), and on OneLake when `id`'s table
    * would land under `spark.sql.warehouse.dir` because its database is no lakehouse schema.
    */
  def bind(spark: SparkSession, id: TableIdentifier, kind: String): Unit = {
    val database = Try(id.database.getOrElse(spark.catalog.currentDatabase))
    val location = database.flatMap(databaseLocation(spark, _))
    location.failed.foreach {
      case elsewhere: LakehouseDatabaseMovedException => throw elsewhere
      case _                                          => ()
    }
    val target = location.toOption.flatMap(rootOf)
    target.foreach(requireTargetRoots(spark, id, kind, _))
    if (stateSyncNamed(spark)) {
      if (target.isEmpty && explicitManagedTablesRoot(spark).isEmpty && onOneLake(spark.sparkContext))
        requireNoWarehouseTables(spark, id, kind, database, location)
    } else
      target match {
        case Some(own) =>
          decide(spark)(InLakehouse(own)) match {
            case InLakehouse(root) =>
              if (!same(spark, own, root))
                throw new LakehouseHomeConflictException(
                  s"$kind ${id.unquotedString} is in the lakehouse at $own, but this Spark application keeps its " +
                    s"OpenIVM state in the lakehouse at $root, the lakehouse of the first view or streaming table it " +
                    s"maintained. Maintain it from another Spark application, or set ${FeatureGate.StateSyncUriKey} " +
                    "to a location outside every lakehouse to keep one state location for several lakehouses. " +
                    "Nothing was changed."
                )
            case OnDriver(first) =>
              throw new LakehouseHomeConflictException(
                s"$kind ${id.unquotedString} is in the lakehouse at $own, but this Spark application keeps its " +
                  s"OpenIVM state only on its driver, because the first view or streaming table it maintained, " +
                  s"$first, is outside every lakehouse. Maintain it from a Spark application whose first view or " +
                  s"streaming table is in a lakehouse, or set ${FeatureGate.StateSyncUriKey} when the application " +
                  "starts to keep one state location for both. Nothing was changed."
              )
          }
        case None if onOneLake(spark.sparkContext) =>
          val where = location.fold(
            _ => "which this session's catalog cannot locate",
            at => s"which this session's catalog places at $at, outside any lakehouse Tables folder"
          )
          throw new LakehouseHomeUnresolvedException(
            s"$kind ${id.unquotedString} is in database ${database.getOrElse("<current>")}, $where. On OneLake, an " +
              s"application that does not set ${FeatureGate.StateSyncUriKey} keeps its OpenIVM state in the " +
              "lakehouse of its views, so this one's state would not outlive the session. Create it in a lakehouse " +
              s"schema, or set ${FeatureGate.StateSyncUriKey} and $ManagedTablesRootKey. Nothing was changed.",
            location.failed.toOption.orNull
          )
        case None =>
          val name = TableIdentifier(id.table, database.toOption).unquotedString
          decide(spark)(OnDriver(name)) match {
            case InLakehouse(root) =>
              throw new LakehouseHomeConflictException(
                s"$kind $name is outside every lakehouse, but this Spark application keeps its OpenIVM state in the " +
                  s"lakehouse at $root, the lakehouse of the first view or streaming table it maintained, where a " +
                  s"Spark application that starts with $name would never restore it. Create it in a lakehouse " +
                  "schema, maintain it from a Spark application whose first view or streaming table is outside " +
                  s"every lakehouse, or set ${FeatureGate.StateSyncUriKey} when the application starts. Nothing " +
                  "was changed."
              )
            case OnDriver(_) => ()
          }
      }
  }

  /** The settings that name where OpenIVM keeps a view's or streaming table's files, with their values, as the
    * commands that use them read them, and what OpenIVM keeps there and derives when the setting is unset.
    */
  private final case class ExplicitRoot(key: String, value: String, keeps: String, derived: Option[String])

  private def explicitRoots(spark: SparkSession): Seq[ExplicitRoot] = {
    def application(key: String) = SparkSessionAccess.contextConfOption(spark, key)
    def session(key: String)     = spark.conf.getOption(key)
    val state                    = "keep its state, which no application of its own lakehouse restores"
    Seq(
      (
        ManagedTablesRootKey,
        explicitManagedTablesRoot(spark),
        "create its Delta table, which that lakehouse registers as one of its own tables",
        Some(Tables)
      ),
      (FeatureGate.StateSyncUriKey, application(FeatureGate.StateSyncUriKey), state, Some(StateSyncFolder)),
      (FeatureGate.GuardedStateSyncUriKey, application(FeatureGate.GuardedStateSyncUriKey), state, None),
      (
        FeatureGate.StreamingCheckpointArchiveUriKey,
        session(FeatureGate.StreamingCheckpointArchiveUriKey),
        "archive its streaming checkpoints",
        Some(ArchiveFolder)
      ),
      (
        FeatureGate.OneLakeTelemetryDirKey,
        session(FeatureGate.OneLakeTelemetryDirKey).orElse(
          spark.sparkContext.getConf.getOption(FeatureGate.OneLakeTelemetryDirKey)
        ),
        "mirror its telemetry",
        Some(TelemetryFolder)
      )
    ).flatMap { case (key, value, keeps, derived) =>
      value.map(_.trim).filter(_.nonEmpty).map(ExplicitRoot(key, _, keeps, derived))
    }
  }

  // Fails when a setting puts a location of `id`, whose lakehouse is `target`, in another lakehouse.
  private def requireTargetRoots(spark: SparkSession, id: TableIdentifier, kind: String, target: String): Unit =
    explicitRoots(spark).foreach { root =>
      lakehouseOf(root.value).filter(differentLakehouses(spark, _, target)).foreach { other =>
        val derive = root.derived.fold(s"Unset ${root.key}")(folder =>
          s"Unset ${root.key} so OpenIVM derives $target/$folder from the lakehouse of each view"
        )
        throw new LakehouseRootMismatchException(
          root.key,
          other,
          target,
          s"$kind ${id.unquotedString} is in the lakehouse at $target, but ${root.key} (${root.value}) is in the " +
            s"lakehouse at $other, where OpenIVM would ${root.keeps}. $derive, or set it to a location in the " +
            s"lakehouse at $target. Nothing was changed."
        )
      }
    }

  // On OneLake, without a lakehouse of its own, a view's table would land under the warehouse; refuse when that is in
  // a lakehouse, which would register it as one of its own tables.
  private def requireNoWarehouseTables(
      spark: SparkSession,
      id: TableIdentifier,
      kind: String,
      database: Try[String],
      location: Try[String]
  ): Unit = {
    val warehouse = spark.conf.get("spark.sql.warehouse.dir")
    lakehouseOf(warehouse).foreach { other =>
      val where = location.fold(
        _ => "which this session's catalog cannot locate",
        at => s"which this session's catalog places at $at, outside any lakehouse Tables folder"
      )
      throw new LakehouseRootMismatchException(
        "spark.sql.warehouse.dir",
        other,
        "<unknown>",
        s"$kind ${id.unquotedString} is in database ${database.getOrElse("<current>")}, $where, so OpenIVM would " +
          s"create its Delta table under spark.sql.warehouse.dir ($warehouse), in the lakehouse at $other, which " +
          s"registers it as one of its own tables. Create it in a lakehouse schema, or set $ManagedTablesRootKey to " +
          "the Tables folder of its lakehouse. Nothing was changed."
      )
    }
  }

  /** The lakehouse a location is in: the folder that holds the outermost `Tables` or `Files` folder on its path. */
  def lakehouseOf(location: String): Option[String] =
    Try {
      Iterator
        .iterate(new Path(location))(_.getParent)
        .takeWhile(_ != null)
        .toList
        .reverse
        .find(path => (path.getName == Tables || path.getName == Files) && !path.getParent.isRoot)
        .map(_.getParent.toString)
    }.toOption.flatten

  private val Guid = "(?i)[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}".r

  private def differentLakehouses(spark: SparkSession, a: String, b: String): Boolean =
    differentOnOneLake(a, b).getOrElse(!same(spark, a, b))

  /** Whether the lakehouses at `a` and `b` provably differ when either is on OneLake, else None. OneLake names a
    * lakehouse by its workspace and its item, each by GUID or by name, and the two forms of one name can't be matched
    * without a lookup: so two workspaces, or two items, differ only when both use the same form, one item GUID is one
    * lakehouse, and a location that names no workspace and item differs from none.
    */
  def differentOnOneLake(a: String, b: String): Option[Boolean] =
    if (!Seq(a, b).exists(onOneLakeHost)) None
    else
      Some((oneLakeItem(a), oneLakeItem(b)) match {
        case (Some((workspaceA, itemA)), Some((workspaceB, itemB))) =>
          def guid(part: String)           = Guid.pattern.matcher(part).matches()
          def differ(x: String, y: String) = guid(x) == guid(y) && !x.equalsIgnoreCase(y)
          if (guid(itemA) && guid(itemB)) !itemA.equalsIgnoreCase(itemB)
          else differ(itemA, itemB) || differ(workspaceA, workspaceB)
        case _ => false
      })

  private def onOneLakeHost(location: String): Boolean =
    Try(new URI(location).getHost).toOption.exists(isOneLakeHost) ||
      location.toLowerCase(Locale.ROOT).contains("onelake.dfs.fabric.microsoft.com")

  // The workspace and item of a OneLake location `abfss://<workspace>@<host>/<item>/...`.
  private def oneLakeItem(location: String): Option[(String, String)] =
    Try(new URI(location)).toOption.filter(uri => isOneLakeHost(uri.getHost)).flatMap { uri =>
      for {
        workspace <- Option(uri.getUserInfo).filter(_.nonEmpty)
        item      <- Option(uri.getPath).map(_.stripPrefix("/").takeWhile(_ != '/')).filter(_.nonEmpty)
      } yield workspace -> item
    }

  /** Whether the namespace `parts` names, as the session's list of databases spells it, could be the lakehouse schema
    * whose entries a lakehouse catalog reports under the internal database `database`: its workspace, lakehouse and
    * schema names as `default%<workspace>%<lakehouse>%<schema>` in lowercase base32hex. `parts` names the schema alone,
    * as `dbo` does in the current lakehouse, or the lakehouse and the schema, which must then be the ones `database`
    * names, after the session catalog, `spark_catalog`, that SQL resolves the rest in; a workspace before them is not
    * compared, and a GUID stands for any name. None when `database` is no such name.
    */
  def namesLakehouseSchema(parts: Seq[String], database: String): Option[Boolean] =
    lakehouseNames(database).map { names =>
      val named = if (parts.size > 1 && parts.head.equalsIgnoreCase("spark_catalog")) parts.tail else parts
      named.reverse.zip(names.reverse).take(2).forall { case (part, name) =>
        part.equalsIgnoreCase(name) || Guid.pattern.matcher(part).matches()
      }
    }

  /** Whether namespaces `a` and `b` can be one lakehouse schema under two spellings. A lakehouse session may report its
    * current schema by the internal database name [[namesLakehouseSchema]] reads, by its own name or after its
    * lakehouse, while a definition writes `lakehouse.schema`. The names both spell must agree. A leading name that is
    * a catalog of this session is no lakehouse. No catalog is asked where a namespace is.
    */
  def sameLakehouseSchema(spark: SparkSession, a: Seq[String], b: Seq[String]): Boolean = {
    def names(parts: Seq[String]): (Seq[String], Boolean) = {
      val own = if (parts.size > 1 && parts.head.equalsIgnoreCase("spark_catalog")) parts.tail else parts
      own match {
        case Seq(database) =>
          lakehouseNames(database).map(_ -> true).getOrElse {
            Try(spark.sessionState.sqlParser.parseMultipartIdentifier(database)).getOrElse(own) -> false
          }
        case _ => own -> false
      }
    }
    val (left, leftInternal)   = names(a)
    val (right, rightInternal) = names(b)
    def catalog(parts: Seq[String]) =
      parts.size > 1 && spark.sessionState.catalogManager.isCatalogRegistered(parts.head)
    left.nonEmpty && right.nonEmpty && (leftInternal || !catalog(left)) && (rightInternal || !catalog(right)) &&
    left.reverse.zip(right.reverse).forall { case (x, y) =>
      x.equalsIgnoreCase(y) || Guid.pattern.matcher(x).matches() || Guid.pattern.matcher(y).matches()
    }
  }

  // The names a lakehouse catalog encodes in an internal database, after `default`: workspace, lakehouse and schema.
  private def lakehouseNames(database: String): Option[Seq[String]] =
    Some(database)
      .filter(_.matches("[0-9a-v]+"))
      .flatMap { encoded =>
        Try {
          val bytes = new Base32(true).decode(encoded.toUpperCase(Locale.ROOT))
          StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(bytes)).toString
        }.toOption
      }
      .map(_.split("%", -1).toSeq)
      .collect { case "default" +: names if names.size >= 2 && names.forall(_.nonEmpty) => names }

  def bind(spark: SparkSession, name: Seq[String], kind: String): Unit =
    name.reverse.toList match {
      case table :: database :: _ => bind(spark, TableIdentifier(table, Some(database)), kind)
      case table :: Nil           => bind(spark, TableIdentifier(table), kind)
      case _                      => ()
    }

  def stateSyncUri(spark: SparkSession): Option[String] = home(spark).map(root => s"$root/$StateSyncFolder")

  def telemetryDir(spark: SparkSession): Option[String] = home(spark).map(root => s"$root/$TelemetryFolder")

  def checkpointArchive(spark: SparkSession): Option[String] = home(spark).map(root => s"$root/$ArchiveFolder")

  /** The directory OpenIVM's own work files live under: the warehouse, unless the application's home lakehouse is
    * derived and its `Files` folder does not contain the warehouse; then `<home>/Files/_ivm-warehouse`.
    */
  def workRoot(spark: SparkSession): String = {
    val warehouse = spark.conf.get("spark.sql.warehouse.dir")
    home(spark).fold(warehouse) { root =>
      memo(workRoots, spark.sparkContext) {
        if (within(spark, s"$root/Files", warehouse)) warehouse else s"$root/$WorkFolder"
      }
    }
  }

  /** `spark.openivm.statePath` when it is not set: [[LocalStatePath]] when the warehouse is not on the local
    * filesystem, where RocksDB cannot keep its files.
    */
  def localStatePath(spark: SparkSession): Option[String] =
    memo(stateDirs, spark.sparkContext) {
      localStatePath(
        spark.conf.get("spark.sql.warehouse.dir"),
        Option(spark.sparkContext.hadoopConfiguration.get("fs.defaultFS")),
        new File("/tmp").isDirectory
      )
    }

  /** [[localStatePath]] for a warehouse URI and the default filesystem a scheme-less warehouse lives on. */
  def localStatePath(warehouse: String, defaultFs: Option[String], tmpExists: Boolean): Option[String] = {
    val scheme = Try(Option(new Path(warehouse).toUri.getScheme)).toOption.flatten
      .orElse(defaultFs.flatMap(fs => Try(Option(new URI(fs).getScheme)).toOption.flatten))
    if (scheme.forall(_.equalsIgnoreCase("file"))) None
    else if (tmpExists) Some(LocalStatePath)
    else Some(new File(System.getProperty("java.io.tmpdir"), "openivm-state").getPath)
  }

  /** Whether the application runs on OneLake: its default filesystem or its configured warehouse is on a OneLake
    * host. Reads only application settings, so a session may ask while its own state is being built.
    */
  def onOneLake(context: SparkContext): Boolean =
    memo(oneLake, context) {
      java.lang.Boolean.valueOf(
        onOneLake(
          Option(context.hadoopConfiguration.get("fs.defaultFS")),
          context.getConf.getOption("spark.sql.warehouse.dir")
        )
      )
    }.booleanValue

  def onOneLake(defaultFs: Option[String], warehouse: Option[String]): Boolean =
    (defaultFs.toSeq ++ warehouse).exists(value => Try(new URI(value).getHost).toOption.exists(isOneLakeHost))

  def isOneLakeHost(host: String): Boolean =
    Option(host).map(_.toLowerCase(Locale.ROOT)).exists { name =>
      name == "onelake.dfs.fabric.microsoft.com" || name.endsWith("-onelake.dfs.fabric.microsoft.com")
    }

  private def qualified(spark: SparkSession, path: String): URI = {
    val hadoop = new Path(path)
    hadoop.getFileSystem(spark.sessionState.newHadoopConf()).makeQualified(hadoop).toUri.normalize()
  }

  private def same(spark: SparkSession, left: String, right: String): Boolean =
    Try {
      val (a, b) = (qualified(spark, left), qualified(spark, right))
      sameAuthority(a, b) && a.getPath.stripSuffix("/") == b.getPath.stripSuffix("/")
    }.getOrElse(left == right)

  private def within(spark: SparkSession, parent: String, child: String): Boolean =
    Try {
      val (a, b) = (qualified(spark, parent), qualified(spark, child))
      sameAuthority(a, b) && (b.getPath.stripSuffix("/") + "/").startsWith(a.getPath.stripSuffix("/") + "/")
    }.getOrElse(false)

  private def sameAuthority(a: URI, b: URI): Boolean = {
    def lower(value: String): Option[String] = Option(value).map(_.toLowerCase(Locale.ROOT))
    lower(a.getScheme) == lower(b.getScheme) && lower(a.getAuthority) == lower(b.getAuthority)
  }
}
