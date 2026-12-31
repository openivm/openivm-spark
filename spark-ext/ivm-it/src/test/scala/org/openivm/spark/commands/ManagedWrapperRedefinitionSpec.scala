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
    val grouped = s"SELECT id, COUNT(*) AS n FROM $db.src GROUP BY id HAVING COUNT(*) > 1"
    create(direct, "AUTO", grouped, orReplace = true)
    meta(direct).usesBackingDataTable shouldBe true
    assertMvCorrect(direct, grouped)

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

  it("recovers a table-to-view cutover from every journaled step on a fresh state directory") {
    val db = "mwr_kind"
    FabricLakehouseCatalog.schema(spark, db, Some(s"$warehouseDir/mwr_kind_house/Tables"))
    sql(s"CREATE TABLE $db.src (id INT) USING DELTA")
    sql(s"INSERT INTO $db.src VALUES (11),(11),(17)")
    val body = s"SELECT id, COUNT(*) AS n FROM $db.src GROUP BY id HAVING COUNT(*) > 1"
    for (
      (phase, index) <- Seq("prepared", "promoted", "backed", "renamed", "wrapped", "archived", "retired").zipWithIndex
    ) {
      val view  = s"$db.result_$phase"
      val plain = index % 2 == 0
      val old   = if (plain) "SELECT * FROM VALUES (1),(1) AS t(id)" else s"SELECT id FROM $db.src"
      if (plain) {
        sql(s"CREATE TABLE $view (id INT) USING DELTA")
        sql(s"INSERT INTO $view VALUES (1),(1)")
      } else create(view, "AUTO", old)
      assertMvCorrect(view, old)
      def replace(): Unit = create(view, "AUTO", body, orReplace = true)
      intercept[SimulatedReplaceCrash] {
        CommandConcurrencyInjection.withKindCutover(at => if (at == phase) throw new SimulatedReplaceCrash)(replace())
      }
      phase match {
        case "renamed"                          => spark.catalog.tableExists(view) shouldBe false
        case "wrapped" | "archived" | "retired" => assertMvCorrect(view, body)
        case _                                  => assertMvCorrect(view, old)
      }
      val cut = spark.sql(s"DESCRIBE HISTORY $db.src LIMIT 1").head().getAs[Long]("version")
      if (phase == "renamed") sql(s"INSERT INTO $db.src VALUES (99),(99)")
      OpenIvmRocksDBRegistry.closeAll()
      OpenIvmStateSync.resetForTesting()
      spark.conf.set(FeatureGate.StatePathKey, new File(warehouseDir, s"restart-kind-$phase").getAbsolutePath)
      if (phase == "renamed") {
        val name = spark.sessionState.sqlParser.parseTableIdentifier(view)
        MaterializedViewReplacement.recoverInterrupted(spark, name, None).isDefined shouldBe true
        assertMvCorrect(view, body.replace(s"$db.src", s"$db.src VERSION AS OF $cut"))
      }
      replace()
      assertMvCorrect(view, body)
      sql(s"INSERT INTO $db.src VALUES (17)")
      refresh(view)
      assertMvCorrect(view, body)
    }
  }

  it("retains and names a quarantine whose catalog entry changed while the driver was down") {
    val db = "mwr_collision"
    FabricLakehouseCatalog.schema(spark, db, Some(s"$warehouseDir/mwr_collision_house/Tables"))
    val view = s"$db.result"
    sql(s"CREATE TABLE $db.src (id INT) USING DELTA")
    sql(s"INSERT INTO $db.src VALUES (7),(7)")
    sql(s"CREATE TABLE $view (id INT) USING DELTA")
    sql(s"INSERT INTO $view VALUES (1),(1)")
    def replace(): Unit =
      create(view, "AUTO", s"SELECT id, COUNT(*) AS n FROM $db.src GROUP BY id HAVING COUNT(*) > 1", orReplace = true)
    intercept[SimulatedReplaceCrash] {
      CommandConcurrencyInjection.withKindCutover(at => if (at == "renamed") throw new SimulatedReplaceCrash)(replace())
    }
    val names =
      sql(s"SHOW TABLES IN $db").collect().map(_.getAs[String]("tableName")).filter(_.startsWith("__ivm_retired_"))
    names.length shouldBe 1
    val q = s"$db.${names.head}"
    assertMvCorrect(q, "SELECT * FROM VALUES (1),(1) AS t(id)")
    sql(s"ALTER TABLE $q RENAME TO $db.saved")
    sql(s"CREATE TABLE $q USING DELTA AS SELECT 99 AS id")
    intercept[Exception](replace()).getMessage should include(names.head)
    assertMvCorrect(q, "SELECT 99 AS id")
    spark.catalog.tableExists(view) shouldBe false
    sql(s"ALTER TABLE $q RENAME TO $db.foreign_saved")
    sql(s"ALTER TABLE $db.saved RENAME TO $q")
    replace()
    assertMvCorrect(view, s"SELECT id, COUNT(*) AS n FROM $db.src GROUP BY id")
    assertMvCorrect(s"$db.foreign_saved", "SELECT 99 AS id")
  }

  it("never returns partial rows from a default preplanned scan during table-to-view replacement") {
    val db = "mwr_planned"
    FabricLakehouseCatalog.schema(spark, db, Some(s"$warehouseDir/mwr_planned_house/Tables"))
    sql(s"CREATE TABLE $db.src (id INT) USING DELTA")
    sql(s"INSERT INTO $db.src VALUES (11),(11),(17)")
    for (skip <- Seq(false, true)) {
      val view = s"$db.plain_$skip"
      create(view, "AUTO", s"SELECT id FROM $db.src")
      org.apache.spark.sql.openivm.SparkSessionAccess.withIsolatedSession(spark) { reader =>
        reader.conf.set("spark.sql.files.ignoreMissingFiles", skip)
        val scan = reader.sql(s"SELECT id FROM $view").queryExecution.executedPlan.execute()
        require(scan.getNumPartitions > 0)
        val body = s"SELECT id + 100 AS id, COUNT(*) AS n FROM $db.src GROUP BY id HAVING COUNT(*) > 1"
        create(view, "AUTO", body, orReplace = true)
        val result = scala.util.Try(scan.map(_.getInt(0)).collect().sorted.toList)
        if (!skip)
          result.fold(
            e => {
              val errors = Iterator.iterate[Throwable](e)(_.getCause).takeWhile(_ != null).map(_.toString).mkString(" ")
              assert(
                errors.contains("FILE_NOT_EXIST") || errors.contains("FileNotFoundException") || errors.contains(
                  "FAILED_READ_FILE.FILE_NOT_EXIST"
                ),
                errors
              )
            },
            rows => assert(Set(List(11, 11, 17), List(111))(rows))
          )
        assertMvCorrect(view, body)
      }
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
