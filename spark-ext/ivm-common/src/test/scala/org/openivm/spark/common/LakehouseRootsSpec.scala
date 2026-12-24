package org.openivm.spark.common

import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

class LakehouseRootsSpec extends AnyFunSpec with Matchers {

  // Synthetic identifiers in the forms OneLake uses: a workspace and an item, each by GUID or by name.
  private val workspace = "0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d"

  // A lakehouse in the GUID form `DESCRIBE SCHEMA EXTENDED dbo` reports.
  private val lakehouse =
    s"abfss://$workspace@msit-onelake.dfs.fabric.microsoft.com/5f0e2b1c-7a3d-4e9f-8b6a-2c4d6e8f0a1b"

  describe("LakehouseRoots.rootOf") {
    it("derives a lakehouse's settings from the location of its dbo schema") {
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

  describe("LakehouseRoots.lakehouseOf") {
    it("finds the lakehouse of a location in its Tables or Files folder, and none elsewhere") {
      Seq("Tables", "Tables/dbo", "Tables/dbo/orders", "Files/_openivm-state-sync", "Files/_openivm-archive/stream")
        .map(rest => LakehouseRoots.lakehouseOf(s"$lakehouse/$rest")) shouldBe Seq.fill(5)(Some(lakehouse))
      LakehouseRoots.lakehouseOf("file:/tmp/house/Files/state/Tables/t") shouldBe Some("file:/tmp/house")
      LakehouseRoots.lakehouseOf("file:/tmp/warehouse/state-sync") shouldBe None
      LakehouseRoots.lakehouseOf("abfss://ws@onelake.dfs.fabric.microsoft.com/Files") shouldBe None
    }
  }

  describe("LakehouseRoots.differentOnOneLake") {
    // Another lakehouse of the same workspace, and the workspace by name.
    val other = s"abfss://$workspace@msit-onelake.dfs.fabric.microsoft.com/9c8b7a6d-5e4f-4a3b-9c2d-1e0f2a3b4c5d"
    val named = "abfss://ContosoSales@msit-onelake.dfs.fabric.microsoft.com"

    it("tells two lakehouses apart by item GUIDs, by item names in one workspace, and by workspaces") {
      LakehouseRoots.differentOnOneLake(lakehouse, other) shouldBe Some(true)
      LakehouseRoots.differentOnOneLake(s"$named/bronze.Lakehouse", s"$named/gold.Lakehouse") shouldBe Some(true)
      LakehouseRoots.differentOnOneLake(
        s"abfss://$workspace@onelake.dfs.fabric.microsoft.com/bronze.Lakehouse",
        "abfss://0c1f2e3d-4b5a-6978-8a9b-acbdcedf0f1e@onelake.dfs.fabric.microsoft.com/bronze.Lakehouse"
      ) shouldBe Some(true)
    }

    it("never tells one lakehouse from itself under another spelling, host or form") {
      val item = lakehouse.split('/').last
      LakehouseRoots.differentOnOneLake(lakehouse, lakehouse.replace(item, item.toUpperCase)) shouldBe Some(false)
      LakehouseRoots.differentOnOneLake(lakehouse, s"$named/$item") shouldBe Some(false)
      LakehouseRoots.differentOnOneLake(lakehouse, s"$named/bronze.Lakehouse") shouldBe Some(false)
      LakehouseRoots.differentOnOneLake(
        lakehouse,
        lakehouse.replace("@msit-onelake", "@onelake").replace(workspace, "ContosoSales")
      ) shouldBe Some(false)
      LakehouseRoots.differentOnOneLake(
        lakehouse,
        "abfss://Contoso Sales@msit-onelake.dfs.fabric.microsoft.com/gold.Lakehouse"
      ) shouldBe Some(false)
      LakehouseRoots.differentOnOneLake(lakehouse, "abfss://c@account.dfs.core.windows.net/house") shouldBe Some(false)
    }

    it("leaves locations off OneLake to a path comparison") {
      LakehouseRoots.differentOnOneLake("file:/tmp/north", "file:/tmp/south") shouldBe None
    }
  }

  describe("LakehouseRoots.onOneLake") {
    it("recognizes a OneLake default filesystem or warehouse, including the msit host") {
      // fs.defaultFS of a Fabric Livy session.
      LakehouseRoots.onOneLake(Some(s"abfss://$workspace@msit-onelake.dfs.fabric.microsoft.com/"), None) shouldBe true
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
