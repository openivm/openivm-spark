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
    val projected = s"SELECT id FROM $db.src WHERE id = 2"
    create(view, "AUTO", projected, orReplace = true)
    meta(view).usesBackingDataTable shouldBe true
    assertMvCorrect(view, projected)
    sql(s"INSERT INTO $db.src VALUES (2)")
    refresh(view)._1 shouldBe "incremental_executed"
    assertMvCorrect(view, projected)
  }

  it("keeps the existing public kind when FULL and AUTO would choose different kinds at creation") {
    val db = "mwr_transition"
    FabricLakehouseCatalog.schema(spark, db, Some(s"$warehouseDir/mwr_transition_house/Tables"))
    sql(s"CREATE TABLE $db.src (id INT) USING DELTA")
    sql(s"INSERT INTO $db.src VALUES (1), (2), (2)")
    val old  = s"SELECT id FROM $db.src"
    val next = s"SELECT id FROM $db.src WHERE id = 2"
    Seq(("AUTO", "FULL", false), ("FULL", "AUTO", true)).foreach { case (from, to, wrapped) =>
      val view = s"$db.result_$wrapped"
      create(view, from, old)
      val location = meta(view).location
      create(view, to, next, orReplace = true)
      meta(view).usesBackingDataTable shouldBe wrapped
      meta(view).location shouldBe location
      assertMvCorrect(view, next)
      sql(s"INSERT INTO $db.src VALUES (2)")
      refresh(view)
      assertMvCorrect(view, next)
    }
    val direct = s"$db.result_false"
    refresh(direct)
    val version = backingVersion(direct)
    val error = intercept[Exception](
      create(direct, "AUTO", s"SELECT id, COUNT(*) AS n FROM $db.src GROUP BY id HAVING COUNT(*) > 1", orReplace = true)
    )
    error.getMessage should include("without a wrapper")
    error.getMessage should include("DROP MATERIALIZED VIEW")
    backingVersion(direct) shouldBe version
    assertMvCorrect(direct, next)
  }

  it("replaces the rows of a plain Delta table in one commit and resumes maintenance") {
    val db = "mwr_plain"
    FabricLakehouseCatalog.schema(spark, db, Some(s"$warehouseDir/mwr_plain_house/Tables"))
    sql(s"CREATE TABLE $db.src (id INT) USING DELTA")
    sql(s"INSERT INTO $db.src VALUES (7),(7),(8)")
    val body = s"SELECT id FROM $db.src WHERE id = 7"
    Seq("prepared", "installed", "returned").foreach { phase =>
      val dest = s"$db.result_$phase"
      sql(s"CREATE TABLE $dest (id INT) USING DELTA")
      sql(s"INSERT INTO $dest VALUES (1),(1)")
      def version         = spark.sql(s"DESCRIBE HISTORY $dest LIMIT 1").head().getAs[Long]("version")
      val before          = version
      def replace(): Unit = create(dest, "AUTO", body, orReplace = true)
      if (phase == "returned") replace()
      else {
        intercept[SimulatedReplaceCrash] {
          if (phase == "prepared")
            CommandConcurrencyInjection.withBeforeReplacePublication(throw new SimulatedReplaceCrash)(replace())
          else
            CommandConcurrencyInjection
              .withReplaceSwapPoint(done => if (!done) throw new SimulatedReplaceCrash)(replace())
        }
        assertMvCorrect(dest, if (phase == "prepared") "SELECT * FROM VALUES (1),(1) AS t(id)" else body)
        OpenIvmRocksDBRegistry.closeAll()
        OpenIvmStateSync.resetForTesting()
        spark.conf.set(FeatureGate.StatePathKey, new File(warehouseDir, s"restart-plain-$phase").getAbsolutePath)
        replace()
      }
      version shouldBe before + 1
      assertMvCorrect(dest, body)
      sql(s"INSERT INTO $db.src VALUES (7)")
      refresh(dest)._1 shouldBe "incremental_executed"
      assertMvCorrect(dest, body)
    }
  }

  it("keeps an already planned lenient scan exact when a kind-changing replacement is refused") {
    val db = "mwr_preplanned"
    FabricLakehouseCatalog.schema(spark, db, Some(s"$warehouseDir/mwr_preplanned_house/Tables"))
    val source = s"$db.src"
    val view   = s"$db.plain"
    sql(s"CREATE TABLE $source (id INT) USING DELTA")
    sql(s"INSERT INTO $source VALUES (11),(11),(17)")
    create(view, "AUTO", s"SELECT id FROM $source")
    for (skip <- Seq(false, true)) {
      org.apache.spark.sql.openivm.SparkSessionAccess.withIsolatedSession(spark) { reader =>
        reader.conf.set("spark.sql.files.ignoreMissingFiles", skip)
        val scan = reader.sql(s"SELECT id FROM $view").queryExecution.executedPlan.execute()
        require(scan.getNumPartitions > 0)
        intercept[Exception](
          create(
            view,
            "AUTO",
            s"SELECT id, COUNT(*) AS n FROM $source GROUP BY id HAVING COUNT(*) > 1",
            orReplace = true
          )
        ).getMessage should include("without a wrapper")
        scan.map(_.getInt(0)).collect().toList.sorted shouldBe List(11, 11, 17)
      }
    }
    assertMvCorrect(view, s"SELECT id FROM $source")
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
