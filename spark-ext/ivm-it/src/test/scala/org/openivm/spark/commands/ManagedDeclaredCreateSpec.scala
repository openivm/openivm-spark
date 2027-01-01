package org.openivm.spark.commands

import java.nio.file.{Files, Paths}

import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{DeltaTableVersion, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class ManagedDeclaredCreateSpec extends IvmParitySpecBase("managed-declared-create") with CdfMode {
  override protected def extraSparkConf: Map[String, String] =
    Map("spark.openivm.managedTablesRoot" -> s"$warehouseDir/Tables")

  private val contents = Array[Byte](0, 42, -1, 17)
  Seq(false, true).foreach { backed =>
    val name = if (backed) "mdc_backed" else "mdc_direct"
    val data = if (backed) s"${name}__ivm_data" else name
    val src  = name + "_source"
    val body =
      if (backed) s"SELECT k, SUM(v) AS total FROM $src GROUP BY k HAVING SUM(v) > 3" else s"SELECT k FROM $src"
    val ddl = s"CREATE MATERIALIZED VIEW IF NOT EXISTS default.$name " +
      s"""TBLPROPERTIES ('${MvColumnContract.Property}'='["k"]') REFRESH POLICY INCREMENTAL STRICT AS $body"""
    it(s"keeps a logless $data folder intact, then creates with NOT NULL at a fresh location") {
      sql(s"CREATE TABLE $src (k INT, v INT) USING DELTA")
      sql(s"INSERT INTO $src VALUES (1,2),(1,2),(3,1)")
      val id    = TableIdentifier(name, Some("default"))
      val path  = Paths.get(warehouseDir, "Tables", "default", data)
      val keep  = Files.write(Files.createDirectories(path).resolve("unrelated.txt"), contents)
      val error = intercept[IllegalArgumentException](sql(ddl).collect())
      error.getMessage should include("Managed CREATE destination is occupied")
      Files.readAllBytes(keep).toSeq shouldBe contents.toSeq
      Files.exists(path.resolve("_delta_log")) shouldBe false
      MvCatalog.lookupStored(spark, id) shouldBe empty
      spark.catalog.tableExists(s"default.$data") shouldBe false
      spark.catalog.tableExists(s"default.$name") shouldBe false

      Files.delete(keep)
      if (backed) Files.delete(path)
      sql(ddl).collect()
      val meta = MvCatalog.lookupStored(spark, id).get
      meta.usesBackingDataTable shouldBe backed
      DeltaTableVersion.requireSnapshot(spark, path.toString).metadata.schema("k").nullable shouldBe false
      assertMvCorrect(s"default.$name", body)
      sql(s"INSERT INTO $src VALUES (3,5)")
      refreshMv(s"default.$name")
      assertMvCorrect(s"default.$name", body)
    }
  }

  it("does not clear a file that arrives between the initial probe and schema declaration") {
    val name = "mdc_arrival"
    val path = Paths.get(warehouseDir, "Tables", "default", name)
    val keep = path.resolve("unrelated.txt")
    sql("CREATE TABLE mdc_race_source (k INT) USING DELTA")
    val ddl = s"CREATE MATERIALIZED VIEW default.$name " +
      s"""TBLPROPERTIES ('${MvColumnContract.Property}'='["k"]') AS SELECT k FROM mdc_race_source"""
    CommandConcurrencyInjection.withBeforeCreateDataWrite {
      Files.createDirectories(path)
      Files.write(keep, contents)
    } {
      val error = intercept[AnalysisException](sql(ddl).collect())
      error.getMessage should include(path.toString)
    }
    Files.readAllBytes(keep).toSeq shouldBe contents.toSeq
    Files.exists(path.resolve("_delta_log/00000000000000000000.json")) shouldBe false
    spark.catalog.tableExists(s"default.$name") shouldBe false
    MvCatalog.lookupStored(spark, TableIdentifier(name, Some("default"))) shouldBe empty
  }

  it("retains late files alongside the committed declaration on publication failure") {
    val name = "mdc_rollback"
    val path = Paths.get(warehouseDir, "Tables", "default", name)
    val keep = path.resolve("unrelated.txt")
    sql("CREATE TABLE mdc_rollback_source (k INT) USING DELTA")
    sql("INSERT INTO mdc_rollback_source VALUES (5),(5)")
    val ddl = s"CREATE MATERIALIZED VIEW IF NOT EXISTS default.$name " +
      s"""TBLPROPERTIES ('${MvColumnContract.Property}'='["k"]') AS SELECT k FROM mdc_rollback_source"""
    CommandConcurrencyInjection.withAfterCreateDataWrite {
      Files.write(keep, contents)
      throw new IllegalStateException("stop before publication")
    } {
      intercept[IllegalStateException](sql(ddl).collect()).getMessage shouldBe "stop before publication"
    }
    Files.readAllBytes(keep).toSeq shouldBe contents.toSeq
    MvCatalog.lookupStored(spark, TableIdentifier(name, Some("default"))) shouldBe empty
    sql(ddl).collect()
    assertMvCorrect(s"default.$name", "SELECT k FROM mdc_rollback_source")
    Files.readAllBytes(keep).toSeq shouldBe contents.toSeq
  }
}
