package org.openivm.spark.commands

import java.io.IOException
import java.util.concurrent.atomic.AtomicBoolean

import org.apache.hadoop.fs.{FileStatus, LocalFileSystem, Path}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.catalog.{CatalogStorageFormat, CatalogTable, CatalogTableType, ExternalCatalog}
import org.apache.spark.sql.types.StructType
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

object ManagedCreateDiscoveryDisk {
  @volatile var opaqueStore             = false
  @volatile var onMkdir: Path => Unit   = (_: Path) => ()
  @volatile var onMissing: Path => Unit = (_: Path) => ()
  @volatile var onLog: Path => Unit     = (_: Path) => ()
}

class ManagedCreateDiscoveryDisk extends LocalFileSystem {
  override def getScheme: String = if (ManagedCreateDiscoveryDisk.opaqueStore) "abfss" else super.getScheme
  override def exists(path: Path): Boolean = {
    val exists = super.exists(path)
    if (!exists) ManagedCreateDiscoveryDisk.onMissing(path)
    exists
  }
  override def mkdirs(path: Path): Boolean = {
    val result = super.mkdirs(path)
    ManagedCreateDiscoveryDisk.onMkdir(path)
    result
  }
  override def listStatus(path: Path): Array[FileStatus] = {
    if (path.getName == "_delta_log") ManagedCreateDiscoveryDisk.onLog(path)
    super.listStatus(path)
  }

}

class ManagedCreateDiscoverySpec extends IvmParitySpecBase("managed-create-discovery") with CdfMode {
  // A local filesystem without a mount table cannot establish ownership, even for an empty directory.
  private val mountInfo = java.nio.file.Files.isReadable(java.nio.file.Paths.get("/proc/self/mountinfo"))

  // Positive quarantine cases need a plain local directory, not the CI checkout's bind mount.
  override protected def warehouseParent: java.io.File = new java.io.File(System.getProperty("java.io.tmpdir"))

  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.hadoop.fs.file.impl"               -> classOf[ManagedCreateDiscoveryDisk].getName,
    "spark.hadoop.fs.file.impl.disable.cache" -> "true",
    "spark.openivm.managedTablesRoot"         -> s"$warehouseDir/Tables"
  )

  private def discover(table: String, path: Path): Unit =
    spark.sessionState.catalog.createTable(
      CatalogTable(
        identifier = TableIdentifier(table, Some("default")),
        tableType = CatalogTableType.MANAGED,
        storage = CatalogStorageFormat.empty.copy(locationUri = Some(path.toUri)),
        schema = new StructType(),
        provider = Some("delta"),
        properties = Map("trident.autodiscovered.table" -> "true")
      ),
      ignoreIfExists = false,
      validateLocation = false
    )

  Seq(false, true).foreach { cold =>
    it(s"retries a precommit cancellation before Fabric can discover an empty public log (fresh session: $cold)") {
      val view = s"mcd_parent_$cold"
      val src  = s"mcd_src_$cold"
      sql(s"CREATE TABLE $src (k INT, v INT) USING DELTA")
      sql(s"INSERT INTO $src VALUES (1, 4), (1, 4), (2, 7)")
      val body = s"SELECT k, v * 2 AS v FROM $src"
      val ddl  = s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $body"
      val once = new AtomicBoolean()
      try {
        CommandConcurrencyInjection.withBeforeCreateDataWrite {
          ManagedCreateDiscoveryDisk.onLog = { log =>
            val parent = log.getParent
            if (parent.getName == view || parent.getParent.getName == "_ivm-create-staging") {
              if (once.compareAndSet(false, true)) {
                java.nio.file.Files.createDirectories(java.nio.file.Paths.get(log.toUri.getPath))
                if (parent.getName == view)
                  discover(view, parent.getFileSystem(spark.sessionState.newHadoopConf()).makeQualified(parent))
              }
              throw new IOException("cancelled before CREATE version zero")
            }
          }
        } {
          intercept[Exception](sql(ddl).collect())
        }
      } finally ManagedCreateDiscoveryDisk.onLog = (_: Path) => ()
      once.get() shouldBe true
      spark.catalog.tableExists(view) shouldBe false
      sql(s"INSERT INTO $src VALUES (3, 9)")
      val retry = if (cold) spark.newSession() else spark
      retry.sql(if (cold) ddl else ddl.replace("VIEW ", "VIEW IF NOT EXISTS ")).collect()
      assertMvCorrect(view, body)
      sql(s"INSERT INTO $src VALUES (4, 11)")
      retry.sql(s"REFRESH MATERIALIZED VIEW $view").collect()
      assertMvCorrect(view, body)
    }
  }

  it("creates under a database-qualified name in a metastore that fails a lookup of a quoted database") {
    // A lakehouse fails the statement that asks it for a database it does not hold.
    val catalog = spark.sharedState.externalCatalog
    val field   = catalog.getClass.getDeclaredField("delegate")
    field.setAccessible(true)
    val real = field.get(catalog).asInstanceOf[ExternalCatalog]
    val lakehouse = java.lang.reflect.Proxy
      .newProxyInstance(
        real.getClass.getClassLoader,
        Array[Class[_]](classOf[ExternalCatalog]),
        new java.lang.reflect.InvocationHandler {
          override def invoke(proxy: AnyRef, method: java.lang.reflect.Method, args: Array[AnyRef]): AnyRef = {
            if (method.getName == "databaseExists" && args(0).toString.contains("`"))
              throw new IllegalStateException(s"Unable to fetch mwc token for ${args(0)}")
            try if (args == null) method.invoke(real) else method.invoke(real, args: _*)
            catch { case failed: java.lang.reflect.InvocationTargetException => throw failed.getCause }
          }
        }
      )
      .asInstanceOf[ExternalCatalog]
    sql("CREATE TABLE mcd_named_src (k INT, v INT) USING DELTA")
    sql("INSERT INTO mcd_named_src VALUES (1, 4), (2, 7)")
    val body = "SELECT k, v * 2 AS v FROM mcd_named_src"
    field.set(catalog, lakehouse)
    try {
      sql(s"CREATE MATERIALIZED VIEW default.mcd_named REFRESH POLICY INCREMENTAL STRICT AS $body").collect()
      sql("INSERT INTO mcd_named_src VALUES (3, 9)")
      sql("REFRESH MATERIALIZED VIEW default.mcd_named").collect()
    } finally field.set(catalog, real)
    assertMvCorrect("mcd_named", body)
  }

  Seq(false, true).foreach { parquet =>
    it(s"creates over an unregistered logless directory (contains Parquet: $parquet)") {
      val view     = s"mcd_stale_$parquet"
      val src      = s"mcd_input_$parquet"
      val location = new Path(s"$warehouseDir/Tables/$view")
      val fs       = location.getFileSystem(spark.sessionState.newHadoopConf())
      if (parquet) sql("SELECT 99 AS k").write.parquet(location.toString)
      else fs.mkdirs(location) shouldBe true
      sql(s"CREATE TABLE $src (k INT) USING DELTA")
      sql(s"INSERT INTO $src VALUES (1), (1), (2)")
      val body     = s"SELECT k FROM $src"
      def create() = sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $body").collect()
      if (mountInfo) {
        create()
        assertMvCorrect(view, body)
        if (parquet) {
          val saved    = new Path(s"$warehouseDir/Files/_ivm-create-residue")
          val retained = fs.listStatus(saved).map(_.getPath.toString)
          spark.read.parquet(retained.toIndexedSeq: _*).collect().toList shouldBe List(org.apache.spark.sql.Row(99))
        }
      } else {
        val before = fs.listStatus(location).map(_.getPath).toSet
        intercept[IllegalArgumentException](create()).getMessage should include("unproven managed CREATE location")
        fs.listStatus(location).map(_.getPath).toSet shouldBe before
        if (parquet) spark.read.parquet(location.toString).collect().toList shouldBe List(org.apache.spark.sql.Row(99))
        spark.catalog.tableExists(view) shouldBe false
      }
    }
  }

  it("refuses an occupied opaque destination before the staged data write") {
    val view = "mcd_opaque"
    val src  = "mcd_opaque_src"
    val path = new Path(s"$warehouseDir/Tables/$view")
    val fs   = path.getFileSystem(spark.sessionState.newHadoopConf())
    fs.mkdirs(path) shouldBe true
    val keep = new Path(path, "keep")
    fs.create(keep, false).close()
    sql(s"CREATE TABLE $src(k INT) USING DELTA")
    val wrote = new AtomicBoolean()
    ManagedCreateDiscoveryDisk.opaqueStore = true
    try {
      val error = intercept[Exception] {
        CommandConcurrencyInjection.withBeforeCreateDataWrite { wrote.set(true) } {
          sql(s"CREATE MATERIALIZED VIEW $view AS SELECT k FROM $src").collect()
        }
      }
      error.getMessage should include("It may be a shortcut")
      error.getMessage should include(path.toString)
      wrote.get() shouldBe false
    } finally ManagedCreateDiscoveryDisk.opaqueStore = false
    fs.exists(keep) shouldBe true
    spark.catalog.tableExists(view) shouldBe false
  }

  it("refuses a shortcut-like public directory without moving its pointer or target files") {
    val view   = "mcd_shortcut"
    val src    = "mcd_shortcut_src"
    val root   = java.nio.file.Paths.get(warehouseDir.toString).toAbsolutePath
    val target = java.nio.file.Files.createTempDirectory(root, "shortcut-target-")
    val keep   = java.nio.file.Files.write(target.resolve("keep"), Array[Byte](42))
    val link   = root.resolve(s"Tables/$view")
    java.nio.file.Files.createDirectories(link.getParent)
    java.nio.file.Files.createSymbolicLink(link, target)
    sql(s"CREATE TABLE $src(k INT) USING DELTA")
    intercept[Exception](sql(s"CREATE MATERIALIZED VIEW $view AS SELECT k FROM $src").collect())
    java.nio.file.Files.isSymbolicLink(link) shouldBe true
    java.nio.file.Files.readAllBytes(keep).toSeq shouldBe Seq[Byte](42)
    spark.catalog.tableExists(view) shouldBe false
  }

  it("keeps a competing version zero intact when it appears during quarantine") {
    val view     = "mcd_racing"
    val src      = "mcd_racing_src"
    val location = new Path(s"$warehouseDir/Tables/$view")
    val fs       = location.getFileSystem(spark.sessionState.newHadoopConf())
    fs.mkdirs(location) shouldBe true
    sql(s"CREATE TABLE $src(k INT) USING DELTA")
    val won      = new AtomicBoolean()
    val prepared = new AtomicBoolean()
    try {
      ManagedCreateDiscoveryDisk.onMkdir = { path =>
        if (path.getName == "_ivm-create-residue") prepared.set(true)
      }
      ManagedCreateDiscoveryDisk.onMissing = { path =>
        if (
          prepared
            .get() && path.getName == "_delta_log" && path.getParent.getName == view && won.compareAndSet(false, true)
        )
          sql("SELECT 77 AS k").write.format("delta").mode("append").save(location.toString)
      }
      intercept[Exception](sql(s"CREATE MATERIALIZED VIEW $view AS SELECT k FROM $src").collect())
    } finally {
      ManagedCreateDiscoveryDisk.onMkdir = (_: Path) => ()
      ManagedCreateDiscoveryDisk.onMissing = (_: Path) => ()
    }
    if (mountInfo) {
      won.get() shouldBe true
      fs.exists(new Path(location, "_delta_log/00000000000000000000.json")) shouldBe true
      spark.read.format("delta").load(location.toString).collect().toList shouldBe List(org.apache.spark.sql.Row(77))
    } else {
      prepared.get() shouldBe false
      won.get() shouldBe false
      fs.listStatus(location) shouldBe empty
    }
    spark.catalog.tableExists(view) shouldBe false
  }

  it("publishes when Fabric discovers the complete public generation before named registration") {
    val view = "mcd_published"
    val src  = "mcd_published_src"
    sql(s"CREATE TABLE $src (k INT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1), (1), (2)")
    val body = s"SELECT k FROM $src"
    CommandConcurrencyInjection.withAfterCreateDataWrite {
      val path = new Path(MvCommandHelper.mvLocation(spark, TableIdentifier(view)))
      discover(view, path.getFileSystem(spark.sessionState.newHadoopConf()).makeQualified(path))
    } {
      sql(s"CREATE MATERIALIZED VIEW $view AS $body").collect()
    }
    assertMvCorrect(view, body)
    sql(s"INSERT INTO $src VALUES (3)")
    refreshMv(view)
    assertMvCorrect(view, body)
  }

  it("preserves an autodiscovered non-Delta public name claimed during the load") {
    val view = "mcd_competing"
    val src  = "mcd_competing_src"
    sql(s"CREATE TABLE $src (k INT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1)")
    val location = new Path(s"$warehouseDir/Tables/$view")
    val fs       = location.getFileSystem(spark.sessionState.newHadoopConf())
    val sentinel = new Path(location, "keep")
    CommandConcurrencyInjection.withBeforeCreateDataWrite {
      fs.mkdirs(new Path(location, "_delta_log"))
      fs.create(sentinel, false).close()
      discover(view, fs.makeQualified(location))
    } {
      intercept[Exception](sql(s"CREATE MATERIALIZED VIEW $view AS SELECT k FROM $src").collect())
    }
    spark.sessionState.catalog
      .getTableMetadata(TableIdentifier(view))
      .properties("trident.autodiscovered.table") shouldBe "true"
    fs.exists(sentinel) shouldBe true
  }
}
