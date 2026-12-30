package org.openivm.spark.commands

import java.io.IOException
import java.util.concurrent.atomic.AtomicBoolean

import org.apache.hadoop.fs.{FileStatus, LocalFileSystem, Path}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.catalog.{CatalogStorageFormat, CatalogTable, CatalogTableType}
import org.apache.spark.sql.types.StructType
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

object ManagedCreateDiscoveryDisk {
  @volatile var onLog: Path => Unit = (_: Path) => ()
}

class ManagedCreateDiscoveryDisk extends LocalFileSystem {
  override def listStatus(path: Path): Array[FileStatus] = {
    if (path.getName == "_delta_log") ManagedCreateDiscoveryDisk.onLog(path)
    super.listStatus(path)
  }

}

class ManagedCreateDiscoverySpec extends IvmParitySpecBase("managed-create-discovery") with CdfMode {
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
      val body = s"SELECT k FROM $src"
      sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $body").collect()
      assertMvCorrect(view, body)
      if (parquet) {
        val saved    = new Path(s"$warehouseDir/Files/_ivm-create-residue")
        val retained = fs.listStatus(saved).map(_.getPath.toString)
        spark.read.parquet(retained: _*).collect().toList shouldBe List(org.apache.spark.sql.Row(99))
      }
    }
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
