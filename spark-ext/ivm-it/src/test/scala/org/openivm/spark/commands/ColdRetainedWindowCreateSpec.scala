package org.openivm.spark.commands

import java.nio.file.Paths
import java.time.Instant

import org.openivm.spark.common.DeltaTableVersion
import org.openivm.spark.common.rocksdb.StateSyncWriterLeaseSpec

private[commands] object ColdRetainedWindowStop {
  val src    = "default.crw_events"
  val ledger = "default.crw_accepted"
  val view   = "default.crw_ranked"
  val start  = Instant.parse("2026-03-10T12:00:00Z")
  def query(table: String, clock: String): String =
    s"SELECT k, id, event_date FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY k ORDER BY id DESC, struct(*)) AS rn " +
      s"FROM $table WHERE event_date >= date_sub($clock, 90)) r WHERE rn=1"
  val ddl =
    s"CREATE MATERIALIZED VIEW IF NOT EXISTS $view TBLPROPERTIES " +
      s"('${MaterializedViewLifecycle.QueryHashKey}'='${RetypeStopRestart.Hash}') REFRESH POLICY INCREMENTAL STRICT AS " +
      query(s"$src WITH ('changeFeedMode'='log','skipChangeCommits'='true')", "current_date()")

  def main(args: Array[String]): Unit = {
    val spark = ColdCreateProof.start(Paths.get(args(0)), 0)
    spark.sql(s"CREATE TABLE $src (k INT, id BIGINT, event_date DATE) USING DELTA")
    spark.sql(s"INSERT INTO $src VALUES (1,7,DATE '2026-03-01'),(1,9,DATE '2026-03-03'),(2,4,DATE '2025-12-10')")
    spark.sql(s"CREATE TABLE $ledger USING DELTA AS SELECT * FROM $src")
    EvaluationClock.withFixedClock(start) {
      CreateRecoveryProof.withPublicationHook { (path, promoted) =>
        if (promoted && Set("_openivm-direct-create-v1", "_openivm-backed-create-v1")(path.getName))
          Runtime.getRuntime.halt(73)
      }(spark.sql(ddl).collect())
    }
    throw new IllegalStateException("Window load did not reach its sealed proof")
  }
}

class ColdRetainedWindowCreateSpec extends ColdCreateProofFixture {
  it("cold-adopts a current_date window and refreshes the accepted rows of its skipping input") {
    import ColdRetainedWindowStop._
    val directory = root("retained-clock")
    stopDriver(directory, "org.openivm.spark.commands.ColdRetainedWindowStop")
    StateSyncWriterLeaseSpec.awaitExpiry(directory.resolve("sync"))
    session(directory, 1) { spark =>
      def parity(day: String): Unit =
        sameBag(spark.table(view).select("k", "id", "event_date"), spark.sql(query(ledger, s"DATE '$day'")))
      val id   = spark.sessionState.sqlParser.parseTableIdentifier(view)
      val path = MvCommandHelper.mvLocation(spark, id)
      val held = DeltaTableVersion.requireSnapshot(spark, path)
      spark.sql(s"DELETE FROM $src WHERE id=9")
      EvaluationClock.withFixedClock(start)(spark.sql(ddl).collect())
      val adopted = DeltaTableVersion.requireSnapshot(spark, path)
      (adopted.metadata.id, adopted.version) shouldBe ((held.metadata.id, held.version))
      parity("2026-03-10")
      Seq(src, ledger).foreach(t => spark.sql(s"INSERT INTO $t VALUES (3,11,DATE '2026-03-11')"))
      EvaluationClock.withFixedClock(start.plusSeconds(86400))(spark.sql(s"REFRESH MATERIALIZED VIEW $view").collect())
      parity("2026-03-11")
    }
  }
}
