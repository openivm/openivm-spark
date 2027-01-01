package org.openivm.spark.commands

import java.io.File

import org.openivm.spark.common.{FeatureGate, MvMetadata}
import org.openivm.spark.common.rocksdb.{OpenIvmRocksDBRegistry, OpenIvmStateSync}

class ManagedRedefinitionCdfSpec extends SourceHistoryLossScenarios("managed-redefinition") {
  override protected def extraSparkConf: Map[String, String] =
    super.extraSparkConf + (FeatureGate.StateSyncUriKey -> new File(warehouseDir, "remote").toURI.toString)

  it("loads the new definition at the managed location and refreshes from its new source cut") {
    val db   = "mrd_leaf"
    val view = s"$db.result"
    FabricLakehouseCatalog.schema(spark, db, Some(s"$warehouseDir/mrd_house/Tables"))
    sql(s"CREATE TABLE $db.old_input (id INT) USING DELTA")
    sql(s"CREATE TABLE $db.new_input (id INT) USING DELTA")
    sql(s"INSERT INTO $db.old_input VALUES (1)")
    sql(s"INSERT INTO $db.new_input VALUES (2), (2)")
    create(view, "AUTO", s"SELECT id FROM $db.old_input")
    val location = meta(view).location
    val body     = s"SELECT id FROM $db.new_input"
    create(view, "AUTO", body, orReplace = true)
    meta(view).location shouldBe location
    assertMvCorrect(view, body)
    sql(s"INSERT INTO $db.new_input VALUES (3)")
    refresh(view)
    assertMvCorrect(view, body)
    val version = backingVersion(view)
    create(view, "AUTO", body, orReplace = true)
    backingVersion(view) shouldBe version
    val revised = s"SELECT id FROM $db.new_input WHERE id = 3"
    create(view, "AUTO", revised, orReplace = true)
    assertMvCorrect(view, revised)
  }

  it("keeps the name readable across a stopped replacement and recovers the statement on retry") {
    val db = "mrd_stop"
    FabricLakehouseCatalog.schema(spark, db, Some(s"$warehouseDir/mrd_stop_house/Tables"))
    sql(s"CREATE TABLE $db.input (id INT) USING DELTA")
    sql(s"INSERT INTO $db.input VALUES (1), (2), (2)")
    val before = s"SELECT id FROM $db.input WHERE id = 1"
    val after  = s"SELECT id FROM $db.input WHERE id = 2"
    Seq("prepared", "overwritten", "registered", "published").foreach { step =>
      val view = s"$db.result_$step"
      create(view, "AUTO", before)
      def replace(): Unit = create(view, "AUTO", after, orReplace = true)
      def stop(): Unit    = throw new SimulatedReplaceCrash
      intercept[SimulatedReplaceCrash] {
        step match {
          case "prepared"   => CommandConcurrencyInjection.withBeforeReplacePublication(stop())(replace())
          case "registered" => CommandConcurrencyInjection.withAfterReplaceRegistration(stop())(replace())
          case phase =>
            CommandConcurrencyInjection.withReplaceSwapPoint(published =>
              if (published == (phase == "published")) stop()
            )(
              replace()
            )
        }
      }
      assertMvCorrect(view, if (step == "prepared") before else after)
      OpenIvmRocksDBRegistry.closeAll()
      OpenIvmStateSync.resetForTesting()
      spark.conf.set(FeatureGate.StatePathKey, new File(warehouseDir, s"restart-$step").getAbsolutePath)
      replace()
      assertMvCorrect(view, after)
    }
  }

  it("never advances a reader past a replaced source under AUTO or INCREMENTAL STRICT") {
    val db = "mrd_reader"
    FabricLakehouseCatalog.schema(spark, db, Some(s"$warehouseDir/mrd_reader_house/Tables"))
    sql(s"CREATE TABLE $db.input (id INT, v INT) USING DELTA")
    sql(s"INSERT INTO $db.input VALUES (1, 3), (2, 5), (2, 5)")
    Seq("kept" -> "id, v + 1 AS v", "removed" -> "id", "retyped" -> "id, CAST(v AS STRING) AS v").foreach {
      case (shape, columns) =>
        val parent = s"$db.parent_$shape"
        val child  = s"$db.child_$shape"
        create(parent, "AUTO", s"SELECT id, v FROM $db.input")
        Seq("AUTO" -> "auto", "INCREMENTAL STRICT" -> "strict").foreach { case (policy, suffix) =>
          create(s"${child}_$suffix", policy, s"SELECT v FROM $parent")
        }
        val after = s"SELECT $columns FROM $db.input WHERE id = 2"
        create(parent, "AUTO", after, orReplace = true)
        assertMvCorrect(parent, after)
        Seq("auto", "strict").foreach { suffix =>
          val reader = s"${child}_$suffix"
          val saved  = meta(reader)
          val error  = intercept[SourceIdentityRebindingException](refresh(reader))
          meta(reader) shouldBe saved
          backingVersion(reader) shouldBe saved.lastVersion
          assertMvCorrect(reader, s"SELECT v FROM $db.input")
          val policy = if (suffix == "auto") "AUTO" else "INCREMENTAL STRICT"
          val repaired = if (shape == "removed") {
            error.getMessage should include("DROP MATERIALIZED VIEW")
            error.getMessage should include("CREATE")
            error.getMessage should not include "CREATE OR REPLACE"
            intercept[Exception](create(reader, policy, s"SELECT v FROM $parent", orReplace = true))
            meta(reader) shouldBe saved
            backingVersion(reader) shouldBe saved.lastVersion
            assertMvCorrect(reader, s"SELECT v FROM $db.input")
            sql(s"DROP MATERIALIZED VIEW $reader")
            val corrected = s"SELECT id FROM $parent"
            create(reader, policy, corrected)
            corrected
          } else {
            error.getMessage should include("CREATE OR REPLACE")
            error.getMessage should not include "DROP"
            val unchanged = s"SELECT v FROM $parent"
            create(reader, policy, unchanged, orReplace = true)
            unchanged
          }
          assertMvCorrect(reader, repaired)
        }
    }
  }

  it("catches up a publisher on restatement before a downstream reader refreshes under AUTO and STRICT") {
    val db = "sdp_publication"
    FabricLakehouseCatalog.schema(spark, db, Some(s"$warehouseDir/sdp_house/Tables"))
    Seq("AUTO" -> "auto", "INCREMENTAL STRICT" -> "strict").foreach { case (policy, suffix) =>
      val source    = s"$db.src_$suffix"
      val view      = s"$db.mv_$suffix"
      val reader    = s"$db.reader_$suffix"
      val published = s"pub_$suffix"
      sql(s"CREATE TABLE $source(k INT, v INT) USING DELTA")
      sql(s"INSERT INTO $source VALUES (1,10),(2,20)")
      val body = s"SELECT k,v FROM $source WHERE k=1"
      val definition =
        s"MATERIALIZED VIEW $view TBLPROPERTIES ('openivm.publish.table'='$published') REFRESH POLICY $policy AS $body"
      sql(s"CREATE $definition")
      create(reader, policy, s"SELECT k,v FROM $view")
      val id = meta(view).properties(MvMetadata.TargetDeltaTableIdKey)
      sql(s"INSERT INTO $source VALUES (1,11)")
      sql(s"CREATE OR REPLACE $definition")
      assertMvCorrect(view, body)
      assertMvCorrect(s"$db.$published", body)
      meta(view).properties(MvMetadata.TargetDeltaTableIdKey) shouldBe id
      refresh(reader)
      assertMvCorrect(reader, body)
    }
  }
}
