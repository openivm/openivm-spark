package org.openivm.spark.streaming

import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.commands.MaterializedViewLifecycle
import org.openivm.spark.common.MvCatalog
import org.scalatest.funspec.AnyFunSpec

class StreamingRebuildMissingMvChildSpec extends AnyFunSpec with StreamingSqlTestSupport {

  private def rebuild(table: String): String =
    s"CREATE STREAMING TABLE $table OPTIONS ('onQueryChange'='rebuild') AS SELECT id + 10 AS id FROM STREAM ${table}_src"

  private def interruptedRebuild(table: String)(atChildCleanup: => Unit): Unit = {
    createDeltaSource(s"${table}_src", "id INT")
    insertRows(s"${table}_src", "(1)")
    process(createStreamingSql(s"CREATE STREAMING TABLE $table AS SELECT id FROM STREAM ${table}_src"))
    spark.sql(s"CREATE MATERIALIZED VIEW ${table}_mv AS SELECT id FROM $table").collect()
    StreamingTableManager.setBeforeCascadeDropHookForTesting { target =>
      if (target.name.last == s"${table}_mv") {
        atChildCleanup
        throw new IllegalStateException("Injected interruption at materialized-view cleanup")
      }
    }
    try
      intercept[IllegalStateException](createStreamingSql(rebuild(table))).getMessage should include(
        "Injected interruption"
      )
    finally StreamingTableManager.setBeforeCascadeDropHookForTesting((_: StreamingTableCascadeTarget) => ())
  }

  private def pendingReset(table: String): Option[StreamingTableResetIntent] =
    StreamingTableMetadata.pendingResetIntent(spark, StreamingTableMetadata.canonicalIdentity(spark, Seq(table)))

  describe("streaming rebuild over a journaled materialized-view child") {
    it("completes after the child was dropped, but not while another relation has its name") {
      interruptedRebuild("srmc_drop")(())
      spark.sql("DROP MATERIALIZED VIEW srmc_drop_mv").collect()
      spark.sql("CREATE TABLE srmc_drop_mv USING DELTA AS SELECT 7 AS id").collect()
      an[Exception] should be thrownBy createStreamingSql(rebuild("srmc_drop"))
      assertBagEqual("srmc_drop_mv", "SELECT 7 AS id")

      spark.sql("DROP TABLE srmc_drop_mv").collect()
      process(createStreamingSql(rebuild("srmc_drop")))
      assertBagEqual("srmc_drop", "SELECT id + 10 AS id FROM srmc_drop_src")
      pendingReset("srmc_drop") shouldBe None
    }

    it("completes after the child was removed before its cleanup was journaled") {
      interruptedRebuild("srmc_crash") {
        val name = TableIdentifier("srmc_crash_mv")
        val meta = MvCatalog.lookup(spark, name).getOrElse(fail("srmc_crash_mv is not registered"))
        MaterializedViewLifecycle.dropOne(spark, name, meta, "injected-crash")
      }
      process(createStreamingSql(rebuild("srmc_crash")))
      assertBagEqual("srmc_crash", "SELECT id + 10 AS id FROM srmc_crash_src")
      pendingReset("srmc_crash") shouldBe None
    }

    it("does not infer child cleanup from missing catalog entries when its location is occupied") {
      interruptedRebuild("srmc_residue")(())
      val intent = pendingReset("srmc_residue").get
      val path   = intent.descendants.head.dataPath
      spark.sql("DROP MATERIALIZED VIEW srmc_residue_mv").collect()
      spark.sql(s"CREATE TABLE srmc_other USING DELTA LOCATION '$path' AS SELECT 42 AS id").collect()
      intercept[AnalysisException](createStreamingSql(rebuild("srmc_residue"))).getMessage should include(
        "Cannot verify cleanup"
      )
      pendingReset("srmc_residue") shouldBe Some(intent)
      assertBagEqual("srmc_residue", "SELECT 1 AS id")
      assertBagEqual("srmc_other", "SELECT 42 AS id")
    }

    it("clears the pending rebuild when the streaming table is dropped") {
      interruptedRebuild("srmc_abandon")(())
      spark.sql("DROP STREAMING TABLE srmc_abandon").collect()
      pendingReset("srmc_abandon") shouldBe None
      insertRows("srmc_abandon_src", "(2)")
      process(
        createStreamingSql("CREATE STREAMING TABLE srmc_abandon AS SELECT id + 20 AS id FROM STREAM srmc_abandon_src")
      )
      assertBagEqual("srmc_abandon", "SELECT id + 20 AS id FROM srmc_abandon_src")
    }
  }
}
