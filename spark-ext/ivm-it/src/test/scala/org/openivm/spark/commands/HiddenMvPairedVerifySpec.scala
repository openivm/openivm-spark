package org.openivm.spark.commands

import java.nio.file.Paths

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{FeatureGate, MvCatalog, RefreshProfileCatalog}
import org.scalatest.funspec.AnyFunSpec

object HiddenMvPairedVerifyDriver {
  def main(args: Array[String]): Unit = {
    if (args(1) == "crash") HiddenMvPairRefreshRecoveryDriver.run(args, profile = true)
    val root  = Paths.get(args(0))
    val spark = HiddenMvPairRecoveryDriver.session(root, profile = true)
    try {
      val parent = TableIdentifier("hpr_parent", Some("default"))
      val child  = TableIdentifier("hpr_child", Some("default"))
      val source = root.resolve("source").toUri.toString
      spark.sql(s"CREATE TABLE hpr_source USING DELTA LOCATION '$source'")
      val meta          = MvCatalog.lookupReadOnly(spark, parent).get
      val pair          = HiddenMvRetirement.target(spark, meta).pair
      val parentLog     = DeltaLog.forTable(spark, new Path(pair.parent.path))
      val childLog      = DeltaLog.forTable(spark, new Path(pair.child.path))
      val parentVersion = parentLog.update().version
      val childVersion  = childLog.update().version
      val consumed      = ReservedCreate.recoverConsumption(spark, pair, meta.properties(ReservedCreate.ConsumedKey))
      require(childVersion > consumed.childVersion, "The child did not advance beyond the parent's consumed cut")
      spark.sql(s"CREATE TABLE hpr_parent USING DELTA LOCATION '${pair.parent.path}'")

      val row = spark.sql("VERIFY MATERIALIZED VIEW hpr_parent").head()
      require(row.getAs[String]("status") == "PASS", row.toString)
      require(row.getAs[Long]("target_version") == parentVersion, row.toString)
      Seq(parent, child).foreach { name =>
        scala.util.Try(HiddenMvTarget.requireAccess(spark, name)) match {
          case scala.util.Failure(_: IllegalArgumentException) => ()
          case other => throw new IllegalStateException(s"Mutating access for $name was not refused: $other")
        }
      }
      require(
        parentLog.update().version == parentVersion && childLog.update().version == childVersion,
        "VERIFY wrote to a pair member"
      )

      val oldId  = row.getAs[String]("refresh_id")
      val view   = MvCommandHelper.metaName(parent)
      val ledger = RefreshProfileCatalog.evidence(spark, view).find(_.refreshId == oldId).get
      // A new app's first profile write prunes old non-latest evidence. Keep a later profile entry as the latest.
      spark.conf.set(FeatureGate.ProfileRetentionKey, "1ms")
      Thread.sleep(10L)
      val detail = new com.fasterxml.jackson.databind.ObjectMapper()
        .readTree(ledger.detail)
        .asInstanceOf[com.fasterxml.jackson.databind.node.ObjectNode]
        .put("refresh_id", "later")
      RefreshProfileCatalog.record(spark, Seq(ledger.copy(refreshId = "later", detail = detail.toString)))
      val expired = spark.sql(s"VERIFY MATERIALIZED VIEW hpr_parent AT REFRESH '$oldId'").head()
      require(
        expired.getAs[String]("status") == "UNAVAILABLE" &&
          expired.getAs[String]("reason") == "REFRESH_EVIDENCE_EXPIRED",
        expired.toString
      )
    } finally spark.stop()
  }
}

class HiddenMvPairedVerifySpec extends AnyFunSpec {
  it("verifies the exact child in a fresh JVM after a child-only publication and types expired evidence") {
    PairRecoveryJvm.run("org.openivm.spark.commands.HiddenMvPairedVerifyDriver", "child-published")
  }
}
