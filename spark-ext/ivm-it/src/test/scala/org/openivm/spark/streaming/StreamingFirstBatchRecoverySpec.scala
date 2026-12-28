package org.apache.hadoop.fs.local {
  import org.apache.hadoop.conf.Configuration
  import org.apache.hadoop.fs.Path

  import java.io.IOException
  import java.net.URI

  class FailAfterStateFs(uri: URI, conf: Configuration) extends LocalFs(uri, conf) {
    override def renameInternal(src: Path, dst: Path, overwrite: Boolean): Unit = {
      super.renameInternal(src, dst, overwrite)
      if (dst.toUri.getPath.contains("/_openivm-checkpoint/state/") && dst.getName.endsWith(".delta"))
        throw new IOException("interrupted after state publication")
    }
  }
}

package org.openivm.spark.streaming {
  import org.apache.hadoop.fs.Path
  import org.apache.hadoop.fs.local.FailAfterStateFs
  import org.apache.spark.sql.AnalysisException
  import org.apache.spark.sql.delta.DeltaLog
  import org.scalatest.funspec.AnyFunSpec

  import java.nio.charset.StandardCharsets.UTF_8
  import java.nio.file.{Files, Paths}
  import java.util.UUID

  class StreamingFirstBatchRecoverySpec extends AnyFunSpec with StreamingCheckpointParityTestSupport {
    for ((shape, payload) <- Seq("empty" -> "", "partial" -> "v1\n")) {
      it(s"retries a failed first offset publication with a $shape temp but leaves committed checkpoints intact") {
        val source = Files.createDirectories(Paths.get(scratchPath(s"first-offset-$shape")))
        val target = s"first_offset_${shape}_dst"
        val ddl = s"""CREATE STREAMING TABLE $target OPTIONS ('trigger'='availableNow')
                   |AS SELECT value FROM STREAM(text.`$source`)""".stripMargin
        val first = createStreamingSqlToCompletion(ddl).status
        val temp  = new Path(first.checkpointLocation, s"offsets/.0.${UUID.randomUUID()}.tmp")
        val fs    = temp.getFileSystem(spark.sessionState.newHadoopConf())
        assert(!fs.exists(new Path(first.checkpointLocation, "offsets/0")))
        def writeTemp(): Unit = {
          val out = fs.create(temp, false)
          try out.write(payload.getBytes(UTF_8))
          finally out.close()
        }
        writeTemp()
        Files.write(source.resolve("one.txt"), "a\na\n".getBytes(UTF_8))
        createStreamingSqlToCompletion(ddl).status.queryId shouldBe first.queryId
        assert(!fs.exists(temp))
        assert(fs.exists(new Path(first.checkpointLocation, "commits/0")))
        assertBagEqual(target, "SELECT * FROM VALUES ('a'), ('a')")

        writeTemp()
        Files.write(source.resolve("two.txt"), "b\n".getBytes(UTF_8))
        createStreamingSqlToCompletion(ddl).status.queryId shouldBe first.queryId
        assert(fs.exists(temp))
        assertBagEqual(target, "SELECT * FROM VALUES ('a'), ('a'), ('b')")
      }
    }

    it("refuses a temp-only offset log when Delta already committed batch zero") {
      val source = "first_written_src"
      val target = "first_written_dst"
      createDeltaSource(source, "id INT")
      insertRows(source, "(1),(1)")
      val ddl  = s"CREATE STREAMING TABLE $target OPTIONS ('trigger'='availableNow') AS SELECT * FROM STREAM $source"
      val root = new Path(createStreamingSqlToCompletion(ddl).status.checkpointLocation)
      val fs   = root.getFileSystem(spark.sessionState.newHadoopConf())
      val temp = new Path(root, s"offsets/.0.${UUID.randomUUID()}.tmp")
      fs.create(temp, false).close()
      assert(fs.delete(new Path(root, "commits/0"), false))
      assert(fs.delete(new Path(root, "offsets/0"), false))
      intercept[AnalysisException](createStreamingSql(ddl)).getMessage should include("missing checkpoint offsets")
      assert(fs.exists(temp))
      assertBagEqual(target, s"SELECT * FROM $source")
    }

    it("replays a published offset after state publication fails before the Delta commit") {
      val source = "first_state_src"
      val target = "first_state_dst"
      createDeltaSource(source, "id INT")
      insertRows(source, "(1),(1),(2)")
      val ddl = s"""CREATE STREAMING TABLE $target OPTIONS ('trigger'='availableNow','outputMode'='complete')
                   |AS SELECT id, count(*) AS n FROM STREAM $source GROUP BY id""".stripMargin
      val key   = "fs.AbstractFileSystem.file.impl"
      val prior = spark.conf.getOption(key)
      spark.conf.set(key, classOf[FailAfterStateFs].getName)
      val failed =
        try awaitStreamingRun(createStreamingSql(ddl))
        finally prior.fold(spark.conf.unset(key))(spark.conf.set(key, _))
      failed.exception.get should include("interrupted after state publication")
      val root = new Path(failed.status.checkpointLocation)
      val fs   = root.getFileSystem(spark.sessionState.newHadoopConf())
      assert(fs.exists(new Path(root, "offsets/0")))
      assert(!fs.exists(new Path(root, "commits/0")))
      assert(DeltaLog.forTable(spark, new Path(targetPath(target))).update().transactions.isEmpty)
      createStreamingSqlToCompletion(ddl).status.queryId shouldBe failed.status.queryId
      assertBagEqual(target, s"SELECT id, count(*) FROM $source GROUP BY id")
    }
  }
}
