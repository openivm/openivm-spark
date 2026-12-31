package org.openivm.spark.commands

import org.openivm.spark.common.MvMetadata

class SameDefinitionPublisherRefreshSpec extends SourceHistoryLossScenarios("same-definition-publisher") {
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
