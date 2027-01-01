package org.openivm.spark.commands

import java.io.{File, IOException}
import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class PreparedIntentCatchUpCdfSpec extends IvmParitySpecBase("prepared-intent-catch-up") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncUriKey -> new File(warehouseDir, "remote").toURI.toString,
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    FeatureGate.StateSyncIncrementalEnabledKey -> "false"
  )

  it("applies new input in the same REFRESH that finishes an intent retained after a target write") {
    sql("CREATE TABLE pic_source(id INT) USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true')")
    sql("INSERT INTO pic_source VALUES (1),(1)")
    sql(
      "CREATE MATERIALIZED VIEW pic_view REFRESH POLICY INCREMENTAL STRICT AS " +
        "SELECT id FROM pic_source WITH ('changeFeedMode'='log','skipChangeCommits'='true')"
    ).collect()
    sql("INSERT INTO pic_source VALUES (2)")
    intercept[IOException] {
      CommandConcurrencyInjection.withBeforeRefreshFinalize {
        throw new IOException("Stopped after the target write")
      } {
        refreshMv("pic_view")
      }
    }
    sql("INSERT INTO pic_source VALUES (3)")
    refreshMv("pic_view")
    assertMvCorrect("pic_view", "SELECT id FROM pic_source")
  }
}
