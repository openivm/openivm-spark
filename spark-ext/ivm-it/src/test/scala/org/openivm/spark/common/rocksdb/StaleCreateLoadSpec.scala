package org.openivm.spark.common.rocksdb

import org.apache.commons.io.FileUtils
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.commands.CommandConcurrencyInjection
import org.openivm.spark.common.{ChangeFeedMode, FeatureGate, OpenIvmCreateNotAdoptedException, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, InterceptMode, IvmParityMode, IvmParitySpecBase}

import java.io.{File, IOException}

/** dbt re-creates an unchanged model with the same-hash CREATE IF NOT EXISTS. When an earlier run lost its driver right
  * after that CREATE committed its load, and an input of the view was replaced or redefined since, the load reflects
  * inputs the view no longer reads. CREATE rebuilds the view instead of adopting that load, and keeps a load another
  * relation uses. `fabric` runs with state sync and managed tables, as a Fabric lakehouse does.
  */
abstract class StaleCreateLoadScenarios(fabric: Boolean)
    extends IvmParitySpecBase(s"stale-create-load-${if (fabric) "fabric" else "local"}") {
  self: IvmParityMode =>

  override protected def extraSparkConf: Map[String, String] = {
    val lakehouse =
      if (!fabric) Map.empty[String, String]
      else
        Map(
          FeatureGate.StateSyncUriKey          -> new File(warehouseDir, "remote").toURI.toString,
          FeatureGate.StateSyncAsyncEnabledKey -> "false",
          "spark.openivm.managedTablesRoot"    -> s"$warehouseDir/Tables"
        )
    lakehouse + (FeatureGate.ProfileRefreshKey -> "true")
  }

  private val hash = "e" * 32

  private def fs = new Path(warehouseDir).getFileSystem(spark.sessionState.newHadoopConf())

  private def source(name: String): String = {
    sql("CREATE DATABASE IF NOT EXISTS scl")
    sql(s"CREATE TABLE $name (k INT, v INT) USING DELTA")
    sql(s"INSERT INTO $name VALUES (1, 10), (1, 20), (2, 30), (3, 5)")
    name
  }

  private def replace(table: String): Unit = {
    sql(s"DROP TABLE $table")
    sql(s"CREATE TABLE $table (k INT, v INT) USING DELTA")
    sql(s"INSERT INTO $table VALUES (7, 70), (8, 80), (8, 1)")
  }

  /** The statement dbt's materialized_view materialization issues for a model whose relation is missing. */
  private def dbtCreate(view: String, query: String): Unit =
    sql(
      s"CREATE MATERIALIZED VIEW IF NOT EXISTS $view " +
        s"TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash' = '$hash') AS $query"
    ).collect()

  private def causes(error: Throwable): List[Throwable] =
    Iterator.iterate(error)(_.getCause).takeWhile(_ != null).toList

  private def deltaId(data: Path): String = DeltaLog.forTable(spark, data).update().metadata.id

  private def loadOf(view: String): Path = {
    val names = Set(view.split('.').last, s"${view.split('.').last}__ivm_data")
    val files = fs.listFiles(new Path(warehouseDir), true)
    Iterator
      .continually(files)
      .takeWhile(_.hasNext)
      .map(_.next().getPath.getParent)
      .collectFirst { case log if log.getName == "_delta_log" && names(log.getParent.getName) => log.getParent }
      .get
  }

  /** Loses the driver right after CREATE commits the load of `view`. The next driver finds the load and the state the
    * lost one had published, or kept locally, without the view's catalog row.
    */
  private def interruptCreate(view: String, query: String): Path = {
    val root    = new File(warehouseDir, "_openivm")
    val crashed = new File(warehouseDir, "_openivm-crashed")
    val lost    = new IOException("driver lost after the CTAS data write")
    var moved   = Option.empty[(Path, Path)]
    CommandConcurrencyInjection.withAfterCreateDataWrite {
      if (fabric) OpenIvmStateSync.backupNow(spark)
      else if (changeFeedMode == ChangeFeedMode.Intercept) FileUtils.copyDirectory(root, crashed)
      val load  = loadOf(view)
      val aside = new Path(load.getParent, s"${load.getName}-lost")
      fs.rename(load, aside) shouldBe true
      moved = Some(load -> aside)
      throw lost
    }(causes(intercept[Exception](dbtCreate(view, query))) should contain(lost))
    val (load, aside) = moved.get
    OpenIvmRocksDBRegistry.closeAll()
    if (fabric) {
      deleteDir(root)
      OpenIvmStateSync.resetForTesting()
    } else if (crashed.exists()) {
      deleteDir(root)
      crashed.renameTo(root) shouldBe true
    }
    fs.rename(aside, load) shouldBe true
    DeltaLog.clearCache()
    load
  }

  private def rebuilt(view: String, query: String, load: String): Unit = {
    dbtCreate(view, query)
    deltaId(new Path(mvDataLocation(view))) should not be load
    assertMvCorrect(view, query)
    RefreshProfileCatalog.scanAll(spark).exists { row =>
      row.viewName.endsWith(view.split('.').last) && row.stepName == "create_rebuild_stale_load" &&
      row.detail.contains("change=replaced")
    } shouldBe true
  }

  it("rebuilds a reader whose interrupted load read its upstream view's earlier definition") {
    val src   = source("scl.def_src")
    val query = "SELECT k, COUNT(*) AS n, SUM(v) AS s FROM scl.def_up GROUP BY k"
    sql(s"CREATE MATERIALIZED VIEW scl.def_up AS SELECT k, v FROM $src WHERE v > 5")
    val load = deltaId(interruptCreate("scl.def_mv", query))
    sql("DROP MATERIALIZED VIEW scl.def_up")
    sql(s"CREATE MATERIALIZED VIEW scl.def_up AS SELECT k, v * 10 AS v FROM $src WHERE v > 15")
    rebuilt("scl.def_mv", query, load)
    sql(s"INSERT INTO $src VALUES (2, 70), (4, 40)")
    refreshMv("scl.def_up")
    refreshMv("scl.def_mv")
    assertMvCorrect("scl.def_mv", query)
  }

  it("rebuilds a reader whose interrupted load read an earlier build of its unchanged upstream view") {
    val src      = source("scl.gen_src")
    val upstream = s"SELECT k, v FROM $src"
    val query    = "SELECT k, COUNT(*) AS n, SUM(v) AS s FROM scl.gen_up GROUP BY k"
    sql(s"CREATE MATERIALIZED VIEW scl.gen_up AS $upstream")
    val load = deltaId(interruptCreate("scl.gen_mv", query))
    sql(s"INSERT INTO $src VALUES (4, 40), (1, 1)")
    sql("DROP MATERIALIZED VIEW scl.gen_up")
    sql(s"CREATE MATERIALIZED VIEW scl.gen_up AS $upstream")
    rebuilt("scl.gen_mv", query, load)
    sql(s"DELETE FROM $src WHERE k = 3")
    refreshMv("scl.gen_up")
    refreshMv("scl.gen_mv")
    assertMvCorrect("scl.gen_mv", query)
  }

  it("rebuilds a reader whose interrupted load read a since replaced base table") {
    val src       = source("scl.base_src")
    val namespace = spark.catalog.currentDatabase
    spark.catalog.setCurrentDatabase("scl")
    try {
      val query = "SELECT k, COUNT(*) AS n, SUM(v) AS s FROM base_src GROUP BY k"
      val data  = interruptCreate("scl.base_mv", query)
      val load  = deltaId(data)
      replace(src)
      if (changeFeedMode == ChangeFeedMode.Cdf) {
        sql("CREATE DATABASE scl_other")
        source("scl_other.base_src")
        spark.catalog.setCurrentDatabase("scl_other")
        intercept[OpenIvmCreateNotAdoptedException](dbtCreate("scl.base_mv", query))
        spark.catalog.setCurrentDatabase("scl")
        intercept[OpenIvmCreateNotAdoptedException] {
          dbtCreate("scl.base_mv", query.replace("SUM(v)", "SUM(v * 2)"))
        }
        deltaId(data) shouldBe load
        val actual = spark.read.format("delta").load(data.toString).select("k", "n", "s")
        val expected = sql(
          "SELECT 1 AS k, CAST(2 AS BIGINT) AS n, CAST(30 AS BIGINT) AS s " +
            "UNION ALL SELECT 2, CAST(1 AS BIGINT), CAST(30 AS BIGINT) " +
            "UNION ALL SELECT 3, CAST(1 AS BIGINT), CAST(5 AS BIGINT)"
        )
        actual.exceptAll(expected).count() shouldBe 0L
        expected.exceptAll(actual).count() shouldBe 0L
      }
      rebuilt("scl.base_mv", query, load)
      sql(s"INSERT INTO $src VALUES (7, 2), (9, 90)")
      refreshMv("scl.base_mv")
      assertMvCorrect("scl.base_mv", query)
    } finally spark.catalog.setCurrentDatabase(namespace)
  }

  it("keeps a stale load that another relation uses and names the replaced input") {
    val src   = source("scl.kept_src")
    val query = s"SELECT k, COUNT(*) AS n, SUM(v) AS s FROM $src GROUP BY k"
    val data  = interruptCreate("scl.kept_mv", query)
    val load  = deltaId(data)
    spark.sql(s"CREATE TABLE scl.kept_alias USING DELTA LOCATION '$data'")
    replace(src)
    val error = intercept[IllegalStateException](dbtCreate("scl.kept_mv", query))
    error.getMessage should (include("reason=stale_create_load") and include("kept_src"))
    deltaId(data) shouldBe load
    spark.table("scl.kept_alias").count() shouldBe 3L
  }
}

class StaleCreateLoadSpec          extends StaleCreateLoadScenarios(fabric = false) with InterceptMode
class StaleCreateLoadCdfSpec       extends StaleCreateLoadScenarios(fabric = false) with CdfMode
class StaleCreateLoadFabricSpec    extends StaleCreateLoadScenarios(fabric = true) with InterceptMode
class StaleCreateLoadFabricCdfSpec extends StaleCreateLoadScenarios(fabric = true) with CdfMode
