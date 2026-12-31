package org.openivm.spark.commands

import java.io.File

import org.openivm.spark.common.FeatureGate
import org.openivm.spark.common.rocksdb.{OpenIvmRocksDBRegistry, OpenIvmStateSync}

class ManagedWrapperRedefinitionSpec extends SourceHistoryLossScenarios("managed-wrapper-redefinition") {
  override protected def extraSparkConf: Map[String, String] =
    super.extraSparkConf + (FeatureGate.StateSyncUriKey -> new File(warehouseDir, "remote").toURI.toString)

  it("installs the new HAVING predicate and keeps the full groups for the next refresh") {
    val db = "mwr_having"
    FabricLakehouseCatalog.schema(spark, db, Some(s"$warehouseDir/mwr_having_house/Tables"))
    sql(s"CREATE TABLE $db.src (id INT) USING DELTA")
    sql(s"INSERT INTO $db.src VALUES (1), (2), (2)")
    val groups = s"SELECT id, COUNT(*) AS n FROM $db.src GROUP BY id"
    val old    = s"$groups HAVING COUNT(*) = 1"
    val next   = s"$groups HAVING COUNT(*) > 1"
    val view   = s"$db.selected"
    create(view, "AUTO", old)
    meta(view).usesBackingDataTable shouldBe true
    create(view, "AUTO", next, orReplace = true)
    assertMvCorrect(view, next)
    sql(s"INSERT INTO $db.src VALUES (1)")
    refresh(view)
    assertMvCorrect(view, next)
  }

  it("refuses a TABLE to VIEW or VIEW to TABLE transition before touching its rows") {
    val db = "mwr_transition"
    FabricLakehouseCatalog.schema(spark, db, Some(s"$warehouseDir/mwr_transition_house/Tables"))
    sql(s"CREATE TABLE $db.src (id INT) USING DELTA")
    sql(s"INSERT INTO $db.src VALUES (1), (2), (2)")
    val old  = s"SELECT id FROM $db.src"
    val next = s"SELECT id FROM $db.src WHERE id = 2"
    Seq(("AUTO", "FULL", "table"), ("FULL", "AUTO", "wrapper")).foreach { case (from, to, suffix) =>
      val view = s"$db.result_$suffix"
      create(view, from, old)
      val version = backingVersion(view)
      val message = intercept[Exception](create(view, to, next, orReplace = true)).getMessage
      message should include("TABLE and VIEW")
      message should include("recreate")
      backingVersion(view) shouldBe version
      assertMvCorrect(view, old)
    }
  }

  it("publishes a new wrapper schema without exposing an incompatible backing generation at any recovery step") {
    val db = "mwr_redefinition"
    FabricLakehouseCatalog.schema(spark, db, Some(s"$warehouseDir/mwr_house/Tables"))
    sql(s"CREATE TABLE $db.src (id INT) USING DELTA")
    sql(s"INSERT INTO $db.src VALUES (1), (2), (2)")
    val old  = s"SELECT id AS old_id FROM $db.src WHERE id = 1"
    val next = s"SELECT CAST(id AS STRING) AS new_id FROM $db.src WHERE id = 2"
    Seq("prepared", "pinned", "installed", "registered", "published").foreach { phase =>
      val view = s"$db.result_$phase"
      create(view, "FULL", old)
      meta(view).usesBackingDataTable shouldBe true
      def replace(): Unit = create(view, "FULL", next, orReplace = true)
      def stop(): Unit    = throw new SimulatedReplaceCrash
      intercept[SimulatedReplaceCrash] {
        phase match {
          case "prepared"   => CommandConcurrencyInjection.withBeforeReplacePublication(stop())(replace())
          case "pinned"     => CommandConcurrencyInjection.withAfterReplaceWrapperPin(stop())(replace())
          case "registered" => CommandConcurrencyInjection.withAfterReplaceRegistration(stop())(replace())
          case other =>
            CommandConcurrencyInjection
              .withReplaceSwapPoint(done => if (done == (other == "published")) stop())(replace())
        }
      }
      assertMvCorrect(view, if (phase == "registered" || phase == "published") next else old)
      OpenIvmRocksDBRegistry.closeAll()
      OpenIvmStateSync.resetForTesting()
      spark.conf.set(FeatureGate.StatePathKey, new File(warehouseDir, s"restart-$phase").getAbsolutePath)
      replace()
      assertMvCorrect(view, next)
      sql(s"INSERT INTO $db.src VALUES (2)")
      refresh(view)
      assertMvCorrect(view, next)
    }
  }
}
