package org.openivm.spark.commands

import java.io.File

import org.openivm.spark.common.FeatureGate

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
  }
}
