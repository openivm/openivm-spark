package org.openivm.spark.streaming

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.AnalysisException
import org.openivm.spark.common.DeltaTableVersion
import org.scalatest.funspec.AnyFunSpec

import java.nio.file.{Files, Paths}

class StreamingSymbolicStartSpec extends AnyFunSpec with StreamingSqlTestSupport {
  describe("symbolic Delta startingVersion") {
    it("pins each final commit until a managed rebuild starts a new checkpoint") {
      val left   = "symstart_left"
      val right  = "symstart_right"
      val target = "symstart_target"
      Seq(left, right).foreach(source => createDeltaSource(source, "id INT"))
      insertRows(left, "(1)")
      insertRows(left, "(2)")
      insertRows(right, "(3)")
      def ddl(filter: String) = {
        val body = Seq(left, right)
          .map { source =>
            s"SELECT id FROM STREAM $source WITH ('startingVersion'='latestInclusive') $filter"
          }
          .mkString(" UNION ALL ")
        s"CREATE STREAMING TABLE $target OPTIONS ('trigger'='availableNow', 'onQueryChange'='rebuild') AS $body"
      }
      val first = createStreamingSqlToCompletion(ddl("")).status
      assertBagEqual(target, "SELECT * FROM VALUES (2), (3) t(id)")
      insertRows(left, "(4)")
      insertRows(left, "(5)")
      val resumed = createStreamingSqlToCompletion(ddl("")).status
      resumed.queryId shouldBe first.queryId
      resumed.definitionHash shouldBe first.definitionHash
      assertBagEqual(target, "SELECT * FROM VALUES (2), (3), (4), (5) t(id)")
      val rebuilt = createStreamingSqlToCompletion(ddl("WHERE id > 0")).status
      rebuilt.queryId should not be first.queryId
      assertBagEqual(target, "SELECT * FROM VALUES (5), (3) t(id)")
    }

    it("distinguishes the first retained JSON commit from the earliest reconstructible snapshot") {
      val source = "symstart_retained"
      createDeltaSource(source, "id INT")
      Seq(1, 2, 3).foreach(id => insertRows(source, s"($id)"))
      val log = DeltaTableVersion.deltaLogOption(spark, source).get
      log.checkpoint(log.update())
      val fs = log.logPath.getFileSystem(spark.sessionState.newHadoopConf())
      assert(fs.delete(new Path(log.logPath, "00000000000000000000.json"), false))
      DeltaStreamStartingVersion.resolve(log, "earliest") shouldBe 1L
      DeltaStreamStartingVersion.resolve(log, "earliestAvailable") shouldBe 3L
      val target = "symstart_reconstructible"
      createStreamingSqlToCompletion(
        s"CREATE STREAMING TABLE $target OPTIONS ('trigger'='availableNow') AS " +
          s"SELECT id FROM STREAM($source) WITH ('startingVersion'='EarliestAvailable')"
      )
      assertBagEqual(target, "SELECT 3 AS id")
    }

    it("rejects symbolic starts for non-Delta streams before starting the writer") {
      val path = Files.createDirectories(Paths.get(scratchPath("symbolic-text")))
      val error = intercept[AnalysisException] {
        createStreamingSql(
          s"CREATE STREAMING TABLE symstart_text AS SELECT value FROM STREAM(text.`$path`) " +
            "WITH ('startingVersion'='earliest')"
        )
      }
      error.getMessage should include("requires a Delta streaming source")
    }

    it("leaves native latest exclusive and treats a switch to latestInclusive as a query change") {
      val source = "symstart_native"
      val target = "symstart_exclusive"
      createDeltaSource(source, "id INT")
      insertRows(source, "(1)")
      def declaration(start: String) = s"CREATE STREAMING TABLE $target AS " +
        s"SELECT id FROM STREAM $source WITH ('startingVersion'='$start')"
      val query = process(createStreamingSql(declaration("latest")))
      insertRows(source, "(2)")
      process(query)
      assertBagEqual(target, "SELECT 2 AS id")
      stopStreamingSql(target)
      val error = intercept[Exception](createStreamingSql(declaration("latestInclusive")))
      error.getMessage should include("different semantic definition")
    }
  }
}
