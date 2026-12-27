package org.openivm.spark.common.rocksdb

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.commands.CommandConcurrencyInjection
import org.openivm.spark.common.{CreatePublicationLedger, FeatureGate, MvCatalog, OpenIvmCreateNotAdoptedException}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}
import org.openivm.spark.streaming.StreamingTableMetadata

import java.io.{File, IOException}

class InterruptedCreateReclaimSpec extends IvmParitySpecBase("interrupted-create-reclaim") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncUriKey          -> new File(warehouseDir, "remote").toURI.toString,
    FeatureGate.StateSyncAsyncEnabledKey -> "false"
  )

  private val unproven = "Missing the original CREATE proof"

  private def original(source: String) = s"SELECT k, COUNT(*) AS n, SUM(v) AS s FROM $source GROUP BY k"
  private def changed(source: String)  = s"SELECT k, COUNT(*) AS n, SUM(v) AS s FROM $source WHERE v > 15 GROUP BY k"

  private def create(view: String, query: String, replace: Boolean = false): String =
    s"CREATE ${if (replace) "OR REPLACE " else ""}MATERIALIZED VIEW $view AS $query"

  private def causes(error: Throwable): List[Throwable] =
    Iterator.iterate(error)(_.getCause).takeWhile(_ != null).toList

  private def source(name: String): String = {
    sql(s"CREATE TABLE $name (k INT, v INT) USING DELTA")
    sql(s"INSERT INTO $name VALUES (1, 10), (1, 20), (2, 30), (3, 5)")
    name
  }

  private def deltaId(data: Path): String = DeltaLog.forTable(spark, data).update().metadata.id

  /** Leaves the load and receipt of a driver lost right after the CTAS data write or, with `sealing`, after
    * certification while sealing the CREATE receipt. Either way the published state predates the registration and
    * the CREATE proof, and the next driver restores it into an empty local root.
    */
  private def interruptCreate(view: String, query: String, sealing: Boolean = false): Path = {
    val warehouse = new Path(spark.conf.get("spark.sql.warehouse.dir"))
    val fs        = warehouse.getFileSystem(spark.sessionState.newHadoopConf())
    val saved     = new Path(warehouse, s"$view-saved")
    val lost = new IOException(
      if (sealing) "driver lost while sealing the CREATE receipt" else "driver lost after the CTAS data write"
    )
    var data = Option.empty[Path]
    def crash(): Unit = {
      OpenIvmStateSync.backupNow(spark)
      data = Seq(s"${view}__ivm_data", view).map(name => new Path(warehouse, s"_ivm/views/$name")).find(fs.exists)
      fs.rename(data.get, saved) shouldBe true
      throw lost
    }
    def run() = causes(intercept[Exception](sql(create(view, query)).collect())) should contain(lost)
    if (sealing) {
      StreamingTableMetadata.setBeforeReplaceHookForTesting { path =>
        if (data.isEmpty && path.getName.startsWith("create-")) crash()
      }
      try run()
      finally StreamingTableMetadata.setBeforeReplaceHookForTesting(_ => ())
    } else CommandConcurrencyInjection.withAfterCreateDataWrite(crash())(run())
    fs.rename(saved, data.get) shouldBe true
    OpenIvmRocksDBRegistry.closeAll()
    deleteDir(new File(warehouseDir, "_openivm"))
    OpenIvmStateSync.resetForTesting()
    data.get
  }

  Seq(false, true).foreach { replace =>
    val statement = if (replace) "CREATE OR REPLACE" else "CREATE"
    it(s"builds a changed $statement fresh over an interrupted CREATE's load") {
      val src  = source(s"icr_changed_${replace}_src")
      val view = s"icr_changed_${replace}_mv"
      val data = interruptCreate(view, original(src))
      val load = deltaId(data)
      sql(create(view, changed(src), replace)).collect()
      deltaId(data) should not be load
      assertMvCorrect(view, changed(src))
      sql(s"INSERT INTO $src VALUES (2, 40), (4, 50)")
      refreshMv(view)
      assertMvCorrect(view, changed(src))
    }
  }

  it("lets DROP IF EXISTS remove an interrupted CREATE's load") {
    val src  = source("icr_drop_src")
    val view = "icr_drop_mv"
    val data = interruptCreate(view, original(src))
    sql(s"DROP MATERIALIZED VIEW IF EXISTS $view").collect()
    data.getFileSystem(spark.sessionState.newHadoopConf()).exists(data) shouldBe false
    sql(create(view, changed(src))).collect()
    assertMvCorrect(view, changed(src))
  }

  it("refuses an unproven interrupted load to the same declaration until DROP IF EXISTS reclaims it") {
    val src  = source("icr_same_src")
    val view = "icr_same_mv"
    val data = interruptCreate(view, original(src))
    val load = deltaId(data)
    intercept[IllegalStateException](sql(create(view, original(src))).collect()).getMessage should include(unproven)
    deltaId(data) shouldBe load
    sql(s"DROP MATERIALIZED VIEW IF EXISTS $view").collect()
    sql(create(view, original(src))).collect()
    deltaId(data) should not be load
    assertMvCorrect(view, original(src))
  }

  it("keeps an interrupted load that another relation claims") {
    val src  = source("icr_claimed_src")
    val view = "icr_claimed_mv"
    val data = interruptCreate(view, original(src))
    val load = deltaId(data)
    spark.sql(s"CREATE TABLE icr_claimed_alias USING DELTA LOCATION '$data'")
    intercept[IllegalStateException](sql(create(view, changed(src))).collect()).getMessage should include(unproven)
    sql(s"DROP MATERIALIZED VIEW IF EXISTS $view").collect()
    deltaId(data) shouldBe load
    spark.table("icr_claimed_alias").count() shouldBe 3L
  }

  it("keeps an interrupted load that already reached certification") {
    val src  = source("icr_certified_src")
    val view = "icr_certified_mv"
    val data = interruptCreate(view, original(src), sealing = true)
    val load = deltaId(data)
    val fs   = data.getFileSystem(spark.sessionState.newHadoopConf())
    fs.listStatus(new Path(data, "_openivm-streaming-children-v1")) should not be empty
    intercept[IllegalStateException](sql(create(view, changed(src))).collect()).getMessage should include(unproven)
    sql(s"DROP MATERIALIZED VIEW IF EXISTS $view").collect()
    deltaId(data) shouldBe load
  }

  it("refuses typed to adopt a lost view's committed load for changed SQL, and leaves the load untouched") {
    val src                        = source("icr_lost_src")
    val view                       = "icr_lost_mv"
    def projection(filter: String) = s"SELECT k, v FROM $src WHERE $filter"
    def dbt(query: String, hash: String): Unit =
      sql(
        s"CREATE MATERIALIZED VIEW IF NOT EXISTS $view " +
          s"TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash' = '$hash') AS $query"
      ).collect()
    def refused(query: String, hash: String): OpenIvmCreateNotAdoptedException =
      causes(intercept[Exception](dbt(query, hash)))
        .collectFirst { case refusal: OpenIvmCreateNotAdoptedException => refusal }
        .getOrElse(fail(s"expected ${OpenIvmCreateNotAdoptedException.Condition}"))
    dbt(projection("v > 0"), "a" * 32)
    val meta    = MvCatalog.lookupForRelation(spark, TableIdentifier(view)).get
    val data    = new Path(meta.location)
    val load    = deltaId(data)
    val version = DeltaLog.forTable(spark, data).update().version
    // A cold restart restores state from before the view's publication: no catalog row and no publication record.
    MvCatalog.removeStored(spark, meta.name)
    CreatePublicationLedger.forget(spark, meta.location, load)
    OpenIvmStateSync.backupNow(spark)
    OpenIvmRocksDBRegistry.closeAll()
    deleteDir(new File(warehouseDir, "_openivm"))
    OpenIvmStateSync.resetForTesting()
    refused(projection("v > 15"), "b" * 32).mismatch shouldBe "query_hash"
    refused(projection("v > 15"), "a" * 32).mismatch shouldBe "definition"
    deltaId(data) shouldBe load
    DeltaLog.forTable(spark, data).update().version shouldBe version
    MvCatalog.lookupForRelation(spark, TableIdentifier(view)) shouldBe empty
  }
}
