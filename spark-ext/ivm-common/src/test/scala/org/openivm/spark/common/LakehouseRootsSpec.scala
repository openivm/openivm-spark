package org.openivm.spark.common

import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

class LakehouseRootsSpec extends AnyFunSpec with Matchers {

  // insights_raw in ETL Dev, as `DESCRIBE SCHEMA EXTENDED dbo` reports it.
  private val lakehouse =
    "abfss://bad96f24-0f18-4f15-9c7e-b9bf33b908c8@msit-onelake.dfs.fabric.microsoft.com/" +
      "8005f5bb-eec7-4574-818a-06852687b622"

  describe("LakehouseRoots.rootOf") {
    it("derives the live insights_raw settings from the location of its dbo schema") {
      val root = LakehouseRoots.rootOf(s"$lakehouse/Tables/dbo")
      root shouldBe Some(lakehouse)
      LakehouseRoots.rootOf(s"$lakehouse/Tables") shouldBe root
      Seq(LakehouseRoots.StateSyncFolder, LakehouseRoots.ArchiveFolder, LakehouseRoots.TelemetryFolder)
        .map(folder => s"${root.get}/$folder") shouldBe Seq(
        s"$lakehouse/Files/_openivm-state-sync",
        s"$lakehouse/Files/_openivm-archive",
        s"$lakehouse/Files/_openivm-telemetry"
      )
    }

    it("finds no lakehouse for other database locations") {
      LakehouseRoots.rootOf("file:/tmp/warehouse/sales.db") shouldBe None
      LakehouseRoots.rootOf(s"$lakehouse/Files/dbo") shouldBe None
      LakehouseRoots.rootOf(s"$lakehouse/Tables/dbo/orders") shouldBe None
      LakehouseRoots.rootOf("abfss://ws@onelake.dfs.fabric.microsoft.com/Tables") shouldBe None
    }
  }

  describe("LakehouseRoots.onOneLake") {
    it("recognizes a OneLake default filesystem or warehouse, including the msit host") {
      // fs.defaultFS of a Fabric Livy session in ETL Dev.
      LakehouseRoots.onOneLake(
        Some("abfss://bad96f24-0f18-4f15-9c7e-b9bf33b908c8@msit-onelake.dfs.fabric.microsoft.com/"),
        None
      ) shouldBe true
      LakehouseRoots.onOneLake(Some("abfss://ws@onelake.dfs.fabric.microsoft.com/"), None) shouldBe true
      LakehouseRoots.onOneLake(Some("file:///"), Some(s"$lakehouse/Files/_ivm-warehouse")) shouldBe true
    }

    it("keeps every other filesystem on the intercept default") {
      LakehouseRoots.onOneLake(Some("file:///"), Some("/tmp/warehouse")) shouldBe false
      LakehouseRoots.onOneLake(
        Some("abfss://synapse@account.dfs.core.windows.net/"),
        Some("abfss://synapse@account.dfs.core.windows.net/warehouse")
      ) shouldBe false
      LakehouseRoots.onOneLake(Some("abfss://ws@onelake.dfs.fabric.microsoft.com.example.com/"), None) shouldBe false
    }
  }

  describe("LakehouseRoots.localStatePath") {
    it("keeps state on local disk when the warehouse is remote") {
      LakehouseRoots.localStatePath(
        "abfss://synapse@account.dfs.core.windows.net/warehouse",
        Some("file:///"),
        tmpExists = true
      ) shouldBe Some("/tmp/openivm-state")
      LakehouseRoots.localStatePath(
        "/warehouse",
        Some("abfss://ws@msit-onelake.dfs.fabric.microsoft.com/"),
        tmpExists = true
      ) shouldBe Some("/tmp/openivm-state")
    }

    it("leaves a local warehouse to hold its own state") {
      LakehouseRoots.localStatePath("/tmp/warehouse", Some("file:///"), tmpExists = true) shouldBe None
      LakehouseRoots.localStatePath("file:/tmp/warehouse", None, tmpExists = true) shouldBe None
    }
  }
}
