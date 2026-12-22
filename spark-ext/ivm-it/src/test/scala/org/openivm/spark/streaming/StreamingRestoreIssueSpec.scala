package org.openivm.spark.streaming

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.delta.DeltaLog
import org.scalatest.funspec.AnyFunSpec

/** Issue #252's reproduction, statement for statement, by table name and by Delta path. */
class StreamingRestoreIssueSpec extends AnyFunSpec with StreamingCheckpointParityTestSupport {

  Seq("name", "path").foreach { kind =>
    it(s"refuses the resume after RESTORE TABLE by $kind TO VERSION AS OF 2 and keeps only the restored row") {
      val (src, tgt) = (s"stri_${kind}_src", s"stri_${kind}_tgt")
      val ddl        = s"CREATE STREAMING TABLE $tgt OPTIONS ('trigger'='availableNow') AS SELECT id FROM STREAM $src"
      spark.sql(s"CREATE TABLE $src (id INT) USING DELTA").collect()
      spark.sql(s"INSERT INTO $src VALUES (1)").collect()
      val first = createStreamingSqlToCompletion(ddl).status
      deltaTableVersion(tgt) shouldBe 2L
      spark.sql(s"INSERT INTO $src VALUES (2)").collect()
      createStreamingSqlToCompletion(ddl).status.queryId shouldBe first.queryId
      spark.sql(s"INSERT INTO $src VALUES (3)").collect()
      createStreamingSqlToCompletion(ddl).status.queryId shouldBe first.queryId
      val log = DeltaLog.forTable(spark, new Path(targetPath(tgt)))
      log.update().version shouldBe 4L
      assertBagEqual(tgt, "SELECT * FROM VALUES (1), (2), (3)")

      val table = if (kind == "name") tgt else s"delta.`${targetPath(tgt)}`"
      spark.sql(s"RESTORE TABLE $table TO VERSION AS OF 2").collect()
      val restored = log.update()
      restored.version shouldBe 5L
      restored.transactions(first.queryId) shouldBe 2L
      spark.sql(s"INSERT INTO $src VALUES (4)").collect()

      val checkpoint = checkpointSnapshot(first.checkpointLocation)
      val error      = intercept[AnalysisException](createStreamingSqlToCompletion(ddl))
      error.getMessage should include("cannot prove target continuity")
      spark.streams.active shouldBe empty
      checkpointSnapshot(first.checkpointLocation) shouldBe checkpoint
      log.update().version shouldBe 5L
      log.update().transactions shouldBe restored.transactions
      spark.sql(s"SELECT id FROM $tgt").collect().map(_.getInt(0)).toSeq shouldBe Seq(1)
      assertBagEqual(src, "SELECT * FROM VALUES (1), (2), (3), (4)")
    }
  }
}
