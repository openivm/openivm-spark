package org.openivm.spark.common.rocksdb

import java.io.{File, IOException}

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.commands.CommandConcurrencyInjection
import org.openivm.spark.common.{
  CreatePublicationLedger,
  FeatureGate,
  MvCatalog,
  OpenIvmCreateNotAdoptedException,
  RefreshPolicy
}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** Views over a database in spark.openivm.deltaInputs.skipChangeCommits.databases across events a long-running product
  * meets: a week without a successful refresh while maintenance compacts and vacuums the input, and a driver lost
  * during a view's first CREATE before any state publication captured it.
  */
class SkipListedLongHorizonSpec extends IvmParitySpecBase("skip-listed-long-horizon") with CdfMode {
  private val Land = "sllh_land"

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncUriKey                             -> new File(warehouseDir, "remote").toURI.toString,
    FeatureGate.StateSyncAsyncEnabledKey                    -> "false",
    FeatureGate.DeltaInputsSkipChangeCommitsDatabasesKey    -> Land,
    FeatureGate.ProfileRefreshKey                           -> "true",
    "spark.databricks.delta.retentionDurationCheck.enabled" -> "false",
    "spark.sql.catalogImplementation"                       -> "hive",
    "spark.hadoop.javax.jdo.option.ConnectionURL" -> s"jdbc:derby:;databaseName=$warehouseDir/metastore;create=true"
  )

  private def fs = new Path(warehouseDir).getFileSystem(spark.sessionState.newHadoopConf())

  private def source(name: String): String = {
    spark.sql(s"CREATE DATABASE IF NOT EXISTS $Land").collect()
    val table = s"$Land.$name"
    sql(s"CREATE TABLE $table (k INT, v INT) USING DELTA")
    sql(s"INSERT INTO $table VALUES (1, 10), (2, 20)")
    table
  }

  private def cine(view: String, query: String): Unit =
    sql(s"CREATE MATERIALIZED VIEW IF NOT EXISTS $view REFRESH POLICY INCREMENTAL STRICT AS $query").collect()

  private def causes(error: Throwable): List[Throwable] =
    Iterator.iterate(error)(_.getCause).takeWhile(_ != null).toList

  it("refreshes a skip-listed view after OPTIMIZE and VACUUM removed the files of appends it has not read") {
    val src   = source("sllh_a_src")
    val query = s"SELECT k, COUNT(*) AS n, SUM(v) AS s FROM $src GROUP BY k"
    cine("sllh_a_mv", query)
    refreshMv("sllh_a_mv")
    // A week of failed runs: appends arrive, maintenance compacts them and VACUUM later deletes the small files.
    sql(s"INSERT INTO $src VALUES (1, 5)")
    sql(s"INSERT INTO $src VALUES (3, 30)")
    sql(s"INSERT INTO $src VALUES (2, 2)")
    spark.sql(s"OPTIMIZE $src").collect()
    spark.sql(s"VACUUM $src RETAIN 0 HOURS").collect()
    // The next run restates the view before it refreshes it, which resumes its inputs from their current snapshots.
    cine("sllh_a_mv", query)
    refreshMv("sllh_a_mv")
    assertMvCorrect("sllh_a_mv", query)
  }

  it("names only remedies that work when a skip-listed view cannot read the appends it has not read") {
    val src   = source("sllh_b_src")
    val query = s"SELECT k, v FROM $src"
    cine("sllh_b_mv", query)
    refreshMv("sllh_b_mv")
    sql(s"INSERT INTO $src VALUES (3, 30)")
    sql(s"INSERT INTO $src VALUES (4, 40)")
    spark.sql(s"OPTIMIZE $src").collect()
    spark.sql(s"VACUUM $src RETAIN 0 HOURS").collect()
    val before = mvDataVersion("sllh_b_mv")
    scala.util.Try(refreshMv("sllh_b_mv")) match {
      case scala.util.Success(_) => assertMvCorrect("sllh_b_mv", query)
      case scala.util.Failure(error) =>
        val remedy  = "ALTER MATERIALIZED VIEW sllh_b_mv RESUME INPUTS FROM CURRENT SNAPSHOT"
        val refusal = causes(error).map(e => String.valueOf(e.getMessage)).mkString("\n")
        refusal should include(remedy)
        refusal should not include "SET REFRESH POLICY AUTO"
        mvDataVersion("sllh_b_mv") shouldBe before
        sql(remedy).collect()
        assertMvCorrect("sllh_b_mv", query)
        refreshMv("sllh_b_mv")
        assertMvCorrect("sllh_b_mv", query)
        MvCatalog.lookupReadOnly(spark, TableIdentifier("sllh_b_mv")).get.refreshPolicy shouldBe
          RefreshPolicy.IncrementalStrict
    }
  }

  it("enforces a NOT NULL contract and partition layout on a reserved skip-listed load") {
    val src   = source("sllh_layout_src")
    val view  = "sllh_layout_mv"
    val query = s"SELECT k, COUNT(*) AS n, SUM(v) AS s FROM $src GROUP BY k"
    val props = """TBLPROPERTIES ('openivm.contract.notNullColumns'='["k"]')"""
    sql(s"CREATE MATERIALIZED VIEW $view $props PARTITIONED BY (k) REFRESH POLICY INCREMENTAL STRICT AS $query")
    val snapshot = DeltaLog.forTable(spark, new Path(mvDataLocation(view))).update()
    snapshot.metadata.schema("k").nullable shouldBe false
    snapshot.metadata.partitionColumns shouldBe Seq("k")
    assertMvCorrect(view, query)
    sql(s"INSERT INTO $src VALUES (1, 10)")
    refreshMv(view)
    assertMvCorrect(view, query)
  }

  it("creates a skip-listed view again after a driver was lost during its first CREATE, before any publication") {
    val src   = source("sllh_c_src")
    val query = s"SELECT k, COUNT(*) AS n, SUM(v) AS s FROM $src GROUP BY k"
    val view  = "sllh_c_mv"
    val lost  = new IOException("driver lost after the CTAS data write")
    var moved = Option.empty[(Path, Path)]
    def loadOf(): Path = {
      val files = fs.listFiles(new Path(warehouseDir), true)
      Iterator
        .continually(files)
        .takeWhile(_.hasNext)
        .map(_.next().getPath.getParent)
        .collectFirst {
          case log if log.getName == "_delta_log" && Set(view, s"${view}__ivm_data")(log.getParent.getName) =>
            log.getParent
        }
        .get
    }
    // The lost driver's load survives in storage; its local state, never published, does not.
    CommandConcurrencyInjection.withAfterCreateDataWrite {
      val load  = loadOf()
      val aside = new Path(load.getParent, s"${load.getName}-lost")
      fs.rename(load, aside) shouldBe true
      moved = Some(load -> aside)
      throw lost
    }(causes(intercept[Exception](cine(view, query))) should contain(lost))
    val (load, aside) = moved.get
    val storage       = fs
    stopSpark()
    OpenIvmRocksDBRegistry.closeAll()
    OpenIvmStateSync.resetForTesting()
    deleteDir(new File(warehouseDir, "_openivm"))
    storage.rename(aside, load) shouldBe true
    DeltaLog.clearCache()
    startSpark(extraSparkConf)
    val snapshot = DeltaLog.forTable(spark, load).update()
    val original = snapshot.metadata.id
    def refuses(statement: String, reason: String, expectedId: String = original): Unit = {
      val refused = causes(intercept[Exception](cine(view, statement))).map(e => String.valueOf(e.getMessage))
      withClue(refused.mkString("\n")) { refused.exists(_.contains(reason)) shouldBe true }
      DeltaLog.forTable(spark, load).update().metadata.id shouldBe expectedId
    }
    refuses(query.replace(" GROUP BY", " WHERE v >= 10 GROUP BY"), "declaration or generation differs")
    val receipts = storage.listFiles(new Path(warehouseDir, "_ivm/create-reservations"), true)
    val token    = snapshot.metadata.configuration("openivm.create.writeToken")
    val marker = Iterator.continually(receipts).takeWhile(_.hasNext).map(_.next().getPath).find(_.getName == token).get
    val hidden = new Path(marker.getParent, token + ".aside")
    storage.rename(marker, hidden) shouldBe true
    try refuses(query, "Missing reserved CREATE intent")
    finally storage.rename(hidden, marker) shouldBe true
    val clone = new Path(load.getParent, load.getName + "-clone")
    spark.sql(s"CREATE TABLE delta.`$clone` SHALLOW CLONE delta.`$load`")
    val other = DeltaLog.forTable(spark, clone).update().metadata
    other.id should not be original
    other.configuration("openivm.create.writeToken") shouldBe token
    storage.rename(load, aside) shouldBe true
    storage.rename(clone, load) shouldBe true
    DeltaLog.clearCache()
    try {
      refuses(query, "declaration or generation differs", other.id)
      spark.sql(s"ALTER TABLE delta.`$load` UNSET TBLPROPERTIES ('openivm.create.reservedGeneration')")
      intercept[OpenIvmCreateNotAdoptedException](cine(view, query)).mismatch shouldBe "staged_proof"
      DeltaLog.forTable(spark, load).update().metadata.id shouldBe other.id
    } finally {
      storage.rename(load, clone) shouldBe true
      storage.rename(aside, load) shouldBe true
      DeltaLog.clearCache()
    }
    val stranger = new Path(load, "keep-me")
    storage.create(stranger, false).close()
    try refuses(query, "Unmarked file or directory")
    finally storage.delete(stranger, false) shouldBe true
    spark.sql(s"CREATE TABLE sllh_c_alias USING DELTA LOCATION '$load'")
    try refuses(query, "unpublished and unclaimed")
    finally sql("DROP TABLE sllh_c_alias")
    CreatePublicationLedger.record(spark, load.toString, original)
    try refuses(query, "unpublished and unclaimed")
    finally CreatePublicationLedger.forget(spark, load.toString, original)
    sql(s"INSERT INTO $src VALUES (4, 40)")
    cine(view, query)
    DeltaLog.forTable(spark, load).update().metadata.id should not be original
    refreshMv(view)
    assertMvCorrect(view, query)
    sql(s"INSERT INTO $src VALUES (3, 30)")
    refreshMv(view)
    assertMvCorrect(view, query)
  }
}
