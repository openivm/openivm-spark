package org.openivm.spark.autoscaler

import org.apache.spark.SparkConf
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

class SettingsSpec extends AnyFunSpec with Matchers {
  private def folder(defaultFs: String, settings: (String, String)*) =
    Settings.of(new SparkConf(false).setAll(settings), defaultFs).history

  it("keeps the run records where OpenIVM keeps its state") {
    val lake  = "abfss://workspace@onelake.dfs.fabric.microsoft.com/"
    val state = "spark.openivm.stateSync.uri" -> s"${lake}house/Files/_openivm-state-sync/"
    folder(lake) shouldBe Some("Files/_openivm-autoscaler")
    folder(lake, state) shouldBe Some(s"${lake}house/Files/_openivm-autoscaler")
    folder(lake, state, "spark.openivm.autoscaler.historyUri" -> "/runs") shouldBe Some("/runs")
    folder("file:///") shouldBe None
    folder("") shouldBe None
  }
}
