package org.openivm.spark.common.rocksdb

import org.apache.hadoop.fs.{FileSystem, Path}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.catalog.{CatalogStorageFormat, CatalogTable, CatalogTableType}
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.types.StructType
import org.openivm.spark.commands.CommandConcurrencyInjection
import org.openivm.spark.common.{FeatureGate, MvCatalog, OpenIvmStatePaths, OpenIvmUncommittedCreateException}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.io.File
import java.nio.charset.StandardCharsets
import java.util.UUID
import java.util.concurrent.{CountDownLatch, Executors, TimeUnit}
import scala.concurrent.duration._
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.reflect.ClassTag
import scala.util.Try

/** A Fabric lakehouse registers every table folder that holds a `_delta_log`. Run 6 was cancelled during the CREATE of
  * a view, before the first commit of its backing table, and a later restart during the CREATE of a view that keeps its
  * rows under its own name. Each left a table registered over an empty log, and every later read or CREATE failed. The
  * next dbt run issues CREATE MATERIALIZED VIEW IF NOT EXISTS from a fresh driver, which must reclaim that leftover and
  * build the view, or refuse with a typed error when it cannot prove the leftover is the view's.
  */
abstract class UncommittedCreateScenarios(p: String, backend: String)
    extends IvmParitySpecBase(s"uncommitted-create-$p")
    with CdfMode {

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.CatalogBackendKey        -> backend,
    FeatureGate.StateSyncUriKey          -> new File(warehouseDir, "remote").toURI.toString,
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    FeatureGate.GcEnabledKey             -> "false",
    "spark.openivm.managedTablesRoot"    -> s"$warehouseDir/Tables"
  ) ++ (if (backend == "delta")
          Map(FeatureGate.CatalogPathKey -> new File(warehouseDir, "delta-catalog").toURI.toString)
        else Map.empty[String, String])

  private val hash = "d" * 32

  // The mixed-case output column gives the view a backing table, `ucr_view__ivm_data`.
  private def body(db: String): String = s"SELECT k, SUM(v) AS Total FROM $db.src GROUP BY k"

  private def view(db: String): TableIdentifier = TableIdentifier("ucr_view", Some(db))

  private def data(db: String): TableIdentifier = TableIdentifier("ucr_view__ivm_data", Some(db))

  private def dataLocation(db: String): String = s"$warehouseDir/Tables/$db/ucr_view__ivm_data"

  // A projection keeps its rows under the view's own name, `ucr_own`.
  private def ownBody(db: String): String = s"SELECT k, v FROM $db.src WHERE v > 0"

  private def own(db: String): TableIdentifier = TableIdentifier("ucr_own", Some(db))

  private def ownLocation(db: String): String = s"$warehouseDir/Tables/$db/ucr_own"

  private def stale(db: String): Path = new Path(ownLocation(db), "part-00000-uncommitted.snappy.parquet")

  private def fs: FileSystem = new Path(warehouseDir).getFileSystem(spark.sessionState.newHadoopConf())

  private def qualified(location: String): java.net.URI =
    fs.makeQualified(new Path(location)).toUri.normalize()

  private def source(db: String): Unit = {
    sql(s"CREATE DATABASE $db")
    sql(s"CREATE TABLE $db.src (k INT, v INT) USING DELTA")
    sql(s"INSERT INTO $db.src VALUES (1, 10), (2, 20), (2, 5)")
  }

  private def write(path: Path, text: String): Unit = {
    val out = fs.create(path)
    try out.write(text.getBytes(StandardCharsets.UTF_8))
    finally out.close()
  }

  /** What run 6 left at `location`: an empty `_delta_log` (with an empty `_staged_commits` when `staged`) and the
    * failed table format conversion OneLake writes under `metadata/`, the folder registered as `db`.`table` unless
    * `registered` is false, and the state store that the CREATE of `db`.`viewName` opened and never wrote, published
    * to state sync. The registration is the lakehouse's auto-discovered entry: MANAGED Delta, no columns, and a
    * relation that cannot be resolved, so only a metastore read sees it. When `pending`, what rehearsal 1e left
    * instead of the empty log: the CREATE's first commit, the table's schema and no file, still marked pending.
    */
  private def scaffold(
      db: String,
      location: String,
      staged: Boolean,
      registered: Boolean = true,
      table: String = "ucr_view__ivm_data",
      viewName: String = "ucr_view",
      pending: Boolean = false
  ): Unit = {
    if (pending)
      spark.sql(
        s"CREATE TABLE delta.`$location` (k INT, v INT) USING DELTA " +
          "TBLPROPERTIES ('_ivm_create_watermarks_v1' = 'pending')"
      )
    else {
      val log = new Path(location, "_delta_log")
      fs.mkdirs(if (staged) new Path(log, "_staged_commits") else log) shouldBe true
      write(new Path(location, "metadata/conversion_history.json"), """{"getMetadataStatus":"Failed"}""")
      write(new Path(location, "metadata/latest_conversion_log.txt"), "BAD_METADATA")
    }
    if (registered) {
      val ident = TableIdentifier(table, Some(db))
      spark.sessionState.catalog.createTable(
        CatalogTable(
          identifier = ident,
          tableType = CatalogTableType.MANAGED,
          storage = CatalogStorageFormat.empty.copy(locationUri = Some(fs.makeQualified(new Path(location)).toUri)),
          schema = new StructType(),
          provider = Some("delta"),
          properties = Map("trident.autodiscovered.table" -> "true", "xCatalogTableType" -> "MANAGED")
        ),
        ignoreIfExists = false,
        validateLocation = false
      )
      spark.sessionState.catalog.getTableMetadata(ident).schema shouldBe empty
      Try(spark.table(s"$db.$table").collect()).isFailure shouldBe !pending
    }
    OpenIvmRocksDBRegistry.getOrOpen(
      spark,
      OpenIvmStatePaths.perMvDbPath(spark, s"$db.$viewName"),
      OpenIvmStatePaths.PerMvColumnFamilies
    )
    OpenIvmStateSync.backupNow(spark)
  }

  /** What the D1 restart left: the scaffold at the view's own name, beside the data files the CREATE wrote. */
  private def ownScaffold(db: String): Unit = {
    scaffold(db, ownLocation(db), staged = true, table = "ucr_own", viewName = "ucr_own")
    write(stale(db), "PAR1")
  }

  /** A fresh driver restores the published state, the orphan store included. */
  private def freshDriver(db: String, viewName: String = "ucr_view"): Unit = {
    OpenIvmRocksDBRegistry.closeAll()
    deleteDir(new File(warehouseDir, "_openivm"))
    OpenIvmStateSync.resetForTesting()
    DeltaLog.clearCache()
    OpenIvmStateSync.maybeRestore(spark)
    OpenIvmStatePaths.isExistingDb(OpenIvmStatePaths.perMvDbPath(spark, s"$db.$viewName")) shouldBe true
    MvCatalog.lookupStored(spark, TableIdentifier(viewName, Some(db))) shouldBe empty
  }

  /** The statement dbt's materialized_view materialization issues when the model's relation is missing. */
  private def dbt(name: String, query: String): Unit =
    sql(
      s"CREATE MATERIALIZED VIEW IF NOT EXISTS $name " +
        s"TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash' = '$hash') AS $query"
    ).collect()

  private def dbtCreate(db: String): Unit = dbt(s"$db.ucr_view", body(db))

  private def dbtCreateOwn(db: String): Unit = dbt(s"$db.ucr_own", ownBody(db))

  private def refreshes(name: String, query: String): Unit = {
    assertMvCorrect(name, query)
    sql(s"INSERT INTO ${name.split('.').head}.src VALUES (1, 1), (3, 30)")
    sql(s"REFRESH MATERIALIZED VIEW $name EXPECT QUERY HASH '$hash' IF EXISTS")
      .head()
      .getAs[String]("outcome") shouldBe "incremental_executed"
    assertMvCorrect(name, query)
  }

  private def healthy(db: String): Unit = {
    MvCatalog.lookupStored(spark, view(db)) should not be empty
    val registration = spark.sessionState.catalog.getTableMetadata(data(db))
    qualified(registration.location.toString) shouldBe qualified(dataLocation(db))
    registration.properties should not contain key("trident.autodiscovered.table")
    fs.exists(new Path(dataLocation(db), "metadata")) shouldBe false
    refreshes(s"$db.ucr_view", body(db))
  }

  private def healthyOwn(db: String): Unit = {
    MvCatalog.lookupStored(spark, own(db)) should not be empty
    val registration = spark.sessionState.catalog.getTableMetadata(own(db))
    registration.tableType should not be CatalogTableType.VIEW
    qualified(registration.location.toString) shouldBe qualified(ownLocation(db))
    registration.properties should not contain key("trident.autodiscovered.table")
    fs.exists(new Path(ownLocation(db), "metadata")) shouldBe false
    fs.exists(stale(db)) shouldBe false
    refreshes(s"$db.ucr_own", ownBody(db))
  }

  private def refusal[E <: Throwable: ClassTag](statement: => Any): E = {
    val error = intercept[Exception](statement)
    Iterator
      .iterate[Throwable](error)(_.getCause)
      .takeWhile(_ != null)
      .collectFirst { case expected: E => expected }
      .getOrElse(fail(s"expected ${implicitly[ClassTag[E]].runtimeClass.getSimpleName}", error))
  }

  private def refused(db: String): Unit = {
    refusal[OpenIvmUncommittedCreateException](dbtCreate(db))
    MvCatalog.lookupStored(spark, view(db)) shouldBe empty
  }

  private def keptOwn(db: String): Unit = {
    fs.exists(stale(db)) shouldBe true
    fs.exists(new Path(ownLocation(db), "_delta_log/_staged_commits")) shouldBe true
    qualified(spark.sessionState.catalog.getTableMetadata(own(db)).location.toString) shouldBe
      qualified(ownLocation(db))
    MvCatalog.lookupStored(spark, own(db)) shouldBe empty
  }

  it("reclaims the registered scaffold a cancelled CREATE left and builds the view") {
    val db = s"ucr_staged_$p"
    source(db)
    scaffold(db, dataLocation(db), staged = true)
    freshDriver(db)
    dbtCreate(db)
    healthy(db)
  }

  it("reclaims a registered empty Delta log and builds the view") {
    val db = s"ucr_empty_$p"
    source(db)
    scaffold(db, dataLocation(db), staged = false)
    freshDriver(db)
    dbtCreate(db)
    healthy(db)
  }

  it("clears an unregistered location without a commit and builds the view") {
    val db = s"ucr_unregistered_$p"
    source(db)
    scaffold(db, dataLocation(db), staged = true, registered = false)
    freshDriver(db)
    dbtCreate(db)
    healthy(db)
  }

  it("keeps a staged commit and refuses the CREATE") {
    val db = s"ucr_commit_$p"
    val commit =
      new Path(dataLocation(db), s"_delta_log/_staged_commits/00000000000000000000.${UUID.randomUUID()}.json")
    source(db)
    scaffold(db, dataLocation(db), staged = true)
    write(commit, """{"commitInfo":{}}""")
    freshDriver(db)
    refused(db)
    fs.exists(commit) shouldBe true
    fs.exists(new Path(dataLocation(db), "metadata")) shouldBe true
    qualified(spark.sessionState.catalog.getTableMetadata(data(db)).location.toString) shouldBe
      qualified(dataLocation(db))
  }

  it("keeps a backing name registered at another location and refuses the CREATE") {
    val db        = s"ucr_foreign_$p"
    val elsewhere = s"$warehouseDir/elsewhere/$db"
    source(db)
    scaffold(db, elsewhere, staged = true)
    fs.mkdirs(new Path(dataLocation(db), "_delta_log/_staged_commits")) shouldBe true
    freshDriver(db)
    refused(db)
    qualified(spark.sessionState.catalog.getTableMetadata(data(db)).location.toString) shouldBe qualified(elsewhere)
    fs.exists(new Path(elsewhere, "metadata")) shouldBe true
    fs.exists(new Path(dataLocation(db), "_delta_log/_staged_commits")) shouldBe true
  }

  it("reclaims what a cancelled CREATE left at the view's own name and builds the view") {
    val db = s"ucr_own_$p"
    source(db)
    ownScaffold(db)
    freshDriver(db, "ucr_own")
    dbtCreateOwn(db)
    healthyOwn(db)
  }

  // Rehearsal 1d: a CREATE cancelled before its first write left only the empty log at the view's own name. The
  // name is listed, so a materialization that reads the hash first fails; CREATE IF NOT EXISTS reclaims it.
  it("reclaims an empty log at the view's own name that SHOW TBLPROPERTIES can't read, and builds the view") {
    val db = s"ucr_phantom_$p"
    source(db)
    scaffold(db, ownLocation(db), staged = true, table = "ucr_own", viewName = "ucr_own")
    freshDriver(db, "ucr_own")
    val hashOf = s"SHOW TBLPROPERTIES $db.ucr_own ('dbt.fabricspark.materialized_view.query_hash')"
    spark.sessionState.catalog.tableExists(own(db)) shouldBe true
    an[Exception] should be thrownBy sql(hashOf).collect()
    dbtCreateOwn(db)
    healthyOwn(db)
    sql(hashOf).collect().map(_.getString(1)) shouldBe Array(hash)
  }

  it("reclaims a pending first commit the lakehouse registered at the view's own name and builds the view") {
    val db = s"ucr_pending_$p"
    source(db)
    scaffold(db, ownLocation(db), staged = false, table = "ucr_own", viewName = "ucr_own", pending = true)
    freshDriver(db, "ucr_own")
    dbtCreateOwn(db)
    healthyOwn(db)
  }

  it("keeps a leftover at the view's own name while a registered view reads that name") {
    val db = s"ucr_read_$p"
    source(db)
    dbtCreateOwn(db)
    sql(s"CREATE MATERIALIZED VIEW $db.ucr_reader AS SELECT k, v FROM $db.ucr_own WHERE k > 1").collect()
    // A DROP that stopped after it removed the view, before its reader.
    MvCatalog.removeStored(spark, own(db))
    spark.sessionState.catalog.dropTable(own(db), ignoreIfNotExists = false, purge = true)
    fs.delete(new Path(ownLocation(db)), true)
    ownScaffold(db)
    freshDriver(db, "ucr_own")
    refusal[OpenIvmUncommittedCreateException](dbtCreateOwn(db)).getMessage should include("ucr_reader")
    keptOwn(db)
    MvCatalog.lookupStored(spark, TableIdentifier("ucr_reader", Some(db))) should not be empty
  }

  it("lets one of two concurrent CREATEs reclaim a leftover at the view's own name and the other find the view") {
    val db = s"ucr_race_$p"
    source(db)
    ownScaffold(db)
    freshDriver(db, "ucr_own")
    val parked                        = new CountDownLatch(1)
    val resume                        = new CountDownLatch(1)
    val pool                          = Executors.newFixedThreadPool(2)
    implicit val ec: ExecutionContext = ExecutionContext.fromExecutor(pool)
    try
      CommandConcurrencyInjection.withBeforeCreateDataWrite {
        parked.countDown()
        resume.await(2, TimeUnit.MINUTES)
      } {
        val first = Future(dbtCreateOwn(db))
        parked.await(1, TimeUnit.MINUTES) shouldBe true
        fs.exists(stale(db)) shouldBe false
        val second = Future(dbtCreateOwn(db))
        Thread.sleep(2000L)
        withClue("the second CREATE waits for the first's view locks: ")(second.isCompleted shouldBe false)
        resume.countDown()
        Await.result(first, 3.minutes)
        Await.result(second, 3.minutes)
      }
    finally {
      resume.countDown()
      pool.shutdownNow()
    }
    healthyOwn(db)
  }

  it("keeps a leftover at the view's own name while another application holds the writer lease") {
    val db = s"ucr_lease_$p"
    source(db)
    ownScaffold(db)
    freshDriver(db, "ucr_own")
    OpenIvmStateSync.releaseWriterLeases(None)
    val root       = new File(warehouseDir, "remote").getAbsoluteFile.toPath.toRealPath()
    val challenger = StateSyncWriterLeaseSpec.lease(root, "challenger", 60000L)
    spark.conf.set(FeatureGate.StateSyncWriterLeaseWaitKey, "0")
    try {
      val refused = CommandConcurrencyInjection.withBeforeCreateBody(challenger.acquire(None)) {
        refusal[StateSyncWriterException](dbtCreateOwn(db))
      }
      refused.errorClass shouldBe StateSyncWriterException.WriterConflict
      keptOwn(db)
    } finally {
      challenger.release()
      spark.conf.unset(FeatureGate.StateSyncWriterLeaseWaitKey)
    }
    dbtCreateOwn(db)
    healthyOwn(db)
  }
}

class UncommittedCreateRegistrationSpec extends UncommittedCreateScenarios("rocks", "rocksdb")

class UncommittedCreateRegistrationDeltaCatalogSpec extends UncommittedCreateScenarios("delta", "delta")
