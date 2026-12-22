package org.openivm.spark.common.rocksdb

import org.apache.hadoop.fs.{FileSystem, Path}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.catalog.{CatalogStorageFormat, CatalogTable, CatalogTableType}
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.types.StructType
import org.openivm.spark.common.{FeatureGate, MvCatalog, OpenIvmStatePaths}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.io.File
import java.nio.charset.StandardCharsets
import java.util.UUID
import scala.util.Try

/** A Fabric lakehouse registers every table folder that holds a `_delta_log`. Run 6 was cancelled during the CREATE of
  * a view, before the first commit of its backing table. That left the backing table registered over an empty log, and
  * every later read or CREATE failed. The next dbt run issues CREATE MATERIALIZED VIEW IF NOT EXISTS from a fresh
  * driver, which must reclaim that leftover and build the view.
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
    * failed table format conversion OneLake writes under `metadata/`, the folder registered as `db`.ucr_view__ivm_data
    * unless `registered` is false, and the view's state store the CREATE opened and never wrote, published to state
    * sync. The registration is the lakehouse's auto-discovered entry: MANAGED Delta, no columns, and a relation that
    * cannot be resolved, so only a metastore read sees it.
    */
  private def scaffold(db: String, location: String, staged: Boolean, registered: Boolean = true): Unit = {
    val log = new Path(location, "_delta_log")
    fs.mkdirs(if (staged) new Path(log, "_staged_commits") else log) shouldBe true
    write(new Path(location, "metadata/conversion_history.json"), """{"getMetadataStatus":"Failed"}""")
    write(new Path(location, "metadata/latest_conversion_log.txt"), "BAD_METADATA")
    if (registered) {
      spark.sessionState.catalog.createTable(
        CatalogTable(
          identifier = data(db),
          tableType = CatalogTableType.MANAGED,
          storage = CatalogStorageFormat.empty.copy(locationUri = Some(fs.makeQualified(new Path(location)).toUri)),
          schema = new StructType(),
          provider = Some("delta"),
          properties = Map("trident.autodiscovered.table" -> "true", "xCatalogTableType" -> "MANAGED")
        ),
        ignoreIfExists = false,
        validateLocation = false
      )
      spark.sessionState.catalog.getTableMetadata(data(db)).schema shouldBe empty
      Try(spark.table(s"$db.ucr_view__ivm_data").collect()).isFailure shouldBe true
    }
    OpenIvmRocksDBRegistry.getOrOpen(
      spark,
      OpenIvmStatePaths.perMvDbPath(spark, s"$db.ucr_view"),
      OpenIvmStatePaths.PerMvColumnFamilies
    )
    OpenIvmStateSync.backupNow(spark)
  }

  /** A fresh driver restores the published state, the orphan store included. */
  private def freshDriver(db: String): Unit = {
    OpenIvmRocksDBRegistry.closeAll()
    deleteDir(new File(warehouseDir, "_openivm"))
    OpenIvmStateSync.resetForTesting()
    DeltaLog.clearCache()
    OpenIvmStateSync.maybeRestore(spark)
    OpenIvmStatePaths.isExistingDb(OpenIvmStatePaths.perMvDbPath(spark, s"$db.ucr_view")) shouldBe true
    MvCatalog.lookupStored(spark, view(db)) shouldBe empty
  }

  /** The statement dbt's materialized_view materialization issues when the model's relation is missing. */
  private def dbtCreate(db: String): Unit =
    sql(
      s"CREATE MATERIALIZED VIEW IF NOT EXISTS $db.ucr_view " +
        s"TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash' = '$hash') AS ${body(db)}"
    ).collect()

  private def healthy(db: String): Unit = {
    MvCatalog.lookupStored(spark, view(db)) should not be empty
    val registration = spark.sessionState.catalog.getTableMetadata(data(db))
    qualified(registration.location.toString) shouldBe qualified(dataLocation(db))
    registration.properties should not contain key("trident.autodiscovered.table")
    fs.exists(new Path(dataLocation(db), "metadata")) shouldBe false
    assertMvCorrect(s"$db.ucr_view", body(db))
    sql(s"INSERT INTO $db.src VALUES (1, 1), (3, 30)")
    sql(s"REFRESH MATERIALIZED VIEW $db.ucr_view EXPECT QUERY HASH '$hash' IF EXISTS")
      .head()
      .getAs[String]("outcome") shouldBe "incremental_executed"
    assertMvCorrect(s"$db.ucr_view", body(db))
  }

  private def refused(db: String): Unit = {
    intercept[Exception](dbtCreate(db)).getMessage should include("TABLE_OR_VIEW_ALREADY_EXISTS")
    MvCatalog.lookupStored(spark, view(db)) shouldBe empty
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
}

class UncommittedCreateRegistrationSpec extends UncommittedCreateScenarios("rocks", "rocksdb")

class UncommittedCreateRegistrationDeltaCatalogSpec extends UncommittedCreateScenarios("delta", "delta")
