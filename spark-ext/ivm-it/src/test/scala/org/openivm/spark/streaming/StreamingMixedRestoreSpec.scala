package org.openivm.spark.streaming

import org.apache.spark.sql.AnalysisException
import org.openivm.spark.common.DeltaCommitClassifier
import org.scalatest.funspec.AnyFunSpec

class StreamingMixedRestoreSpec extends AnyFunSpec with StreamingRestoreTestSupport {

  private val UserConf = "spark.databricks.delta.commitInfo.userMetadata"

  describe("target and checkpoint restored from different recovery points") {
    it("refuses a committed epoch whose source range differs from the checkpoint batch") {
      val source = "stmix_src"
      val target = "stmix_dst"
      val run    = branches(source, target, "plain")

      Seq(true, false).foreach { pending =>
        restore(run.data, run.checkpoint, run.short, run.long)
        if (pending) dropCommit(run.checkpoint, 1L)
        val before = checkpointSnapshot(run.checkpoint)
        intercept[AnalysisException](createStreamingSql(restoreDdl(source, target))).getMessage should include(
          "checkpoint source range of batch 1 differs"
        )
        checkpointSnapshot(run.checkpoint) shouldBe before
        assertBagEqual(target, "SELECT * FROM VALUES (1), (2)")
      }

      restore(run.data, run.checkpoint, run.long, run.long)
      dropCommit(run.checkpoint, 1L)
      createStreamingSqlToCompletion(restoreDdl(source, target)).status.queryId shouldBe run.status.queryId
      insertRows(source, "(4)")
      createStreamingSqlToCompletion(restoreDdl(source, target))
      assertFramesBagEqual(spark.table(target), spark.table(source))
    }

    it("proves and keeps user commit metadata set as a sink option or session conf") {
      Seq(
        ("option", ", 'userMetadata' = 'user value'", "", "user value"),
        ("conf", "", DeltaCommitClassifier.WindowCdfCommit, DeltaCommitClassifier.WindowCdfCommit),
        ("refresh", "", "openivm.refresh.v1", "openivm.refresh.v1")
      ).foreach { case (slug, options, conf, user) =>
        val source = s"stmix_${slug}_src"
        val target = s"stmix_${slug}_dst"
        withConf(UserConf, conf) {
          val run = branches(source, target, slug, options)
          restore(run.data, run.checkpoint, run.short, run.long)
          val before = checkpointSnapshot(run.checkpoint)
          intercept[AnalysisException](
            createStreamingSql(restoreDdl(source, target, options))
          ).getMessage should include(
            "checkpoint source range of batch 1 differs"
          )
          checkpointSnapshot(run.checkpoint) shouldBe before
          assertBagEqual(target, "SELECT * FROM VALUES (1), (2)")

          restore(run.data, run.checkpoint, run.long, run.long)
          createStreamingSqlToCompletion(restoreDdl(source, target, options)).status.queryId shouldBe run.status.queryId
          insertRows(source, "(4)")
          createStreamingSqlToCompletion(restoreDdl(source, target, options))
          assertFramesBagEqual(spark.table(target), spark.table(source))
        }
        val metadata = spark
          .sql(s"DESCRIBE HISTORY $target")
          .where("operation = 'STREAMING UPDATE'")
          .select("userMetadata")
          .collect()
          .map(_.getString(0))
          .toSeq
        metadata should have length 3L
        all(metadata) should fullyMatch regex
          s"openivm\\.stream\\.v1;query=[0-9a-f-]{36};batch=[0-2];range=[0-9a-f]{64};user=\\Q$user\\E"
      }
    }
  }
}
