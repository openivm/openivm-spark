package org.openivm.spark.commands

import java.nio.file.Paths
import java.time.Instant
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{FeatureGate, MvCatalog, RewriteLineage}
import org.scalatest.funspec.AnyFunSpec

object HiddenMvAutomaticRecoveryDriver {
  def main(args: Array[String]): Unit = {
    val root     = Paths.get(args(0))
    val crash    = args(1) == "crash"
    val boundary = args(2)
    val spark    = HiddenMvPairRecoveryDriver.session(root)
    spark.conf.set(FeatureGate.HiddenMvAutoAdmissionEnabledKey, "true")
    val at   = Instant.parse("2025-01-01T00:00:00Z")
    val next = at.plusSeconds(86400L)
    val name = TableIdentifier("hmar_parent", Some("default"))
    val body = "WITH core AS (SELECT l.id, l.amount + r.adjustment AS total " +
      "FROM hmar_left l JOIN hmar_right r ON l.id = r.id) " +
      "SELECT total, current_timestamp() AS tick FROM core"
    val create =
      "CREATE MATERIALIZED VIEW IF NOT EXISTS default.hmar_parent REFRESH POLICY INCREMENTAL STRICT AS " + body
    val refresh            = "REFRESH MATERIALIZED VIEW default.hmar_parent"
    def stored             = MvCatalog.lookupStored(spark, name).get
    def key(version: Long) = RewriteLineage.sha256Utf8(s"auto-hidden-core-v1:$version")
    val creating           = boundary.startsWith("create-")
    try {
      Seq("left" -> "amount", "right" -> "adjustment").foreach { case (side, column) =>
        val path = root.resolve(side).toUri.toString
        if (crash) {
          spark.sql(
            s"CREATE TABLE hmar_$side (id INT, $column BIGINT) USING DELTA LOCATION '$path' " +
              "TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')"
          )
          spark.sql(s"INSERT INTO hmar_$side VALUES (1, 10), (2, 20)")
        } else spark.sql(s"CREATE TABLE hmar_$side USING DELTA LOCATION '$path'")
      }
      if (crash) {
        if (creating) {
          var writes = 0
          CommandConcurrencyInjection.withAfterCreateDataWrite {
            writes += 1
            if (writes == (if (boundary == "create-child") 1 else 2)) Runtime.getRuntime.halt(73)
          }(EvaluationClock.withFixedClock(at)(spark.sql(create)))
        } else {
          EvaluationClock.withFixedClock(at)(spark.sql(create))
          require(HiddenMvAdmission.automatic(stored), "CREATE did not reserve a pair")
          spark.sql("UPDATE hmar_left SET amount = 99 WHERE id = 1")
          var finalizations = 0
          CommandConcurrencyInjection.withBeforeRefreshFinalize {
            finalizations += 1
            if (finalizations == (if (boundary == "refresh-child") 1 else 2)) Runtime.getRuntime.halt(73)
          }(EvaluationClock.withFixedClock(next)(spark.sql(refresh)))
        }
        throw new IllegalStateException(s"Did not reach the $boundary publication boundary")
      } else {
        val path       = MvCommandHelper.mvLocation(spark, name)
        val pair       = ReservedCreate.loadUnmanagedDiscovery(spark, path).get
        val baseline   = if (creating) -1L else stored.lastVersion
        val before     = ReservedCreate.recoverInput(spark, pair, key(baseline)).get
        val expectedAt = if (creating) at else next
        val plan =
          spark.sql(body.replace("current_timestamp()", s"TIMESTAMP '${expectedAt.toString}'")).queryExecution.analyzed
        val expected = CdfCreateSnapshots.fromJournal(before.sourceCut, before.schemas).initialRows(spark, plan)
        spark.sql("UPDATE hmar_left SET amount = 100 WHERE id = 1")
        if (!creating) spark.sql(MvCommandHelper.createCatalogRegistrationSql(name, path))
        EvaluationClock.withFixedClock(next.plusSeconds(60L))(spark.sql(if (creating) create else refresh))
        require(ReservedCreate.recoverInput(spark, pair, key(baseline)).contains(before), "Retry replaced the cut")
        val actual = spark.table("default.hmar_parent")
        require(
          actual.exceptAll(expected).count() == 0L && expected.exceptAll(actual).count() == 0L,
          "Retry changed the reserved rows or clock"
        )
        require(stored.lastVersion == before.parentVersion + 1L, "Retry wrote a second parent generation")
      }
    } finally spark.stop()
  }
}

class HiddenMvAutomaticRecoverySpec extends AnyFunSpec {
  Seq("create-child", "create-parent", "refresh-child", "refresh-parent").foreach { boundary =>
    it(s"reuses the public command cut in a fresh JVM after $boundary") {
      PairRecoveryJvm.run("org.openivm.spark.commands.HiddenMvAutomaticRecoveryDriver", boundary)
    }
  }
}
