package org.openivm.spark.common.rocksdb

import org.openivm.spark.common.FeatureGate

/** Maintenance runs on a view's own table between refreshes: OPTIMIZE (with V-Order) and VACUUM commit without
  * refresh evidence and keep the table's rows, metadata and protocol. A refresh whose state publication was lost on
  * either side of them is published, or restored and replayed, as without them. A foreign commit among them still
  * refuses.
  */
class StrictRefreshMaintenanceRecoverySpec extends StrictRefreshLagSpecBase("strict-refresh-maintenance") {
  // One row per file, so that OPTIMIZE finds files to compact in a small view's table.
  override protected def extraSparkConf: Map[String, String] =
    super.extraSparkConf ++ Map(
      FeatureGate.DeltaAutoCompactKey                 -> "false",
      "spark.databricks.delta.vacuum.logging.enabled" -> "true",
      "spark.sql.files.maxRecordsPerFile"             -> "1"
    )

  // Compacts and vacuums the view's own table, as the maintenance between runs does.
  private def maintain(view: String): Unit = {
    val location = meta(view).location
    val before   = mvDataVersion(view)
    spark.sql(s"OPTIMIZE delta.`$location`").collect()
    spark.sql(s"VACUUM delta.`$location`").collect()
    commits(view, before).map(_._1) should contain allOf ("OPTIMIZE", "VACUUM START", "VACUUM END")
  }

  // A view refreshed once over two batches, so that its table holds files OPTIMIZE compacts, then maintained.
  private def maintained(src: String, view: String): String = {
    val body = totals(src, Seq(view))
    sql(s"INSERT INTO $src VALUES (2, 20)")
    refreshMv(view)
    maintain(view)
    body
  }

  it("publishes a STRICT refresh whose publication was lost between OPTIMIZE and VACUUM of its table") {
    val src      = "default.srmp_orders"
    val view     = "srmp_totals"
    val body     = maintained(src, view)
    val recorded = meta(view).lastVersion
    sql(s"INSERT INTO $src VALUES (3, 30), (1, 5)")
    spark.conf.set(unmarkedRefreshes, "false")
    losePublication(view)
    maintain(view)

    coldStart()
    meta(view).lastVersion shouldBe recorded
    sql(s"INSERT INTO $src VALUES (4, 40)")
    refreshMv(view)
    assertMvCorrect(view, body)
    meta(view).lastVersion shouldBe mvDataVersion(view)
    commits(view, recorded).map(_._1) should not contain "RESTORE"
  }

  it("replays a STRICT refresh whose publication was lost between OPTIMIZE and VACUUM of its table") {
    val src      = "default.srmr_orders"
    val view     = "srmr_totals"
    val body     = maintained(src, view)
    val recorded = meta(view).lastVersion
    sql(s"INSERT INTO $src VALUES (3, 30), (1, 5)")
    losePublication(view)
    maintain(view)

    coldStart()
    sql(s"INSERT INTO $src VALUES (4, 40)")
    refreshMv(view)
    assertMvCorrect(view, body)
    meta(view).lastVersion shouldBe mvDataVersion(view)
    commits(view, recorded).map(_._1) should contain("RESTORE")
  }

  it("refuses a foreign commit among the maintenance after a lost publication") {
    val src  = "default.srmf_orders"
    val view = "srmf_totals"
    maintained(src, view)
    val recorded = meta(view).lastVersion
    sql(s"INSERT INTO $src VALUES (3, 30)")
    spark.conf.set(unmarkedRefreshes, "false")
    losePublication(view)
    maintain(view)
    foreignWrite(meta(view).location, "")
    maintain(view)
    val live = mvDataVersion(view)

    coldStart()
    assertRefused(view, recorded, live)
  }
}
