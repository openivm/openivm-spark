package org.apache.hadoop.fs.local {
  import org.apache.hadoop.conf.Configuration
  import org.apache.hadoop.fs.{FSDataInputStream, Path}

  import java.net.URI

  // Serve one alternate checkpoint record without modifying the original.
  class AdmissionReadFs(uri: URI, conf: Configuration) extends LocalFs(uri, conf) {
    override def open(path: Path): FSDataInputStream =
      super.open(AdmissionReadFs.substitute.getOrElse(path.toUri.getPath, path))
  }

  object AdmissionReadFs {
    @volatile var substitute = Map.empty[String, Path]
  }
}

package org.openivm.spark.streaming {
  import org.apache.hadoop.fs.Path
  import org.apache.hadoop.fs.local.AdmissionReadFs
  import org.apache.spark.sql.AnalysisException
  import org.apache.spark.sql.delta.DeltaLog
  import org.apache.spark.sql.streaming.Trigger
  import org.scalatest.funspec.AnyFunSpec

  import java.nio.charset.StandardCharsets.UTF_8
  import java.nio.file.{Files, Paths}

  private object AdmissionBatch {
    @volatile var fail = false
    def check(id: Int): Int = {
      if (fail) throw new IllegalStateException("interrupted before sink commit")
      id
    }
  }

  class StreamingCheckpointAdmissionSpec extends AnyFunSpec with StreamingCheckpointParityTestSupport {
    override protected def beforeAll(): Unit = {
      super.beforeAll()
      spark.udf.register("admission_check", AdmissionBatch.check _)
    }

    private def statement(target: String, body: String): String =
      s"CREATE STREAMING TABLE $target OPTIONS ('trigger'='availableNow') AS $body"

    private def interrupt(ddl: String): Unit = {
      AdmissionBatch.fail = true
      val stopped =
        try awaitStreamingRun(createStreamingSql(ddl))
        finally AdmissionBatch.fail = false
      stopped.exception.get should include("interrupted before sink commit")
    }

    private def refused(ddl: String, target: String, first: SqlStreamingStatus, expected: String): Unit = {
      val before  = checkpointSnapshot(first.checkpointLocation)
      val log     = DeltaLog.forTable(spark, new Path(targetPath(target)))
      val written = log.update()
      intercept[AnalysisException](createStreamingSqlToCompletion(ddl)).getMessage should include("matching checkpoint")
      checkpointSnapshot(first.checkpointLocation) shouldBe before
      log.update().transactions shouldBe written.transactions
      log.update().version shouldBe written.version
      assertBagEqual(target, expected)
    }

    private def substitute(path: Path, other: Path)(body: => Unit): Unit = {
      val key   = "fs.AbstractFileSystem.file.impl"
      val prior = spark.conf.getOption(key)
      spark.conf.set(key, classOf[AdmissionReadFs].getName)
      AdmissionReadFs.substitute = Map(path.toUri.getPath -> other)
      try body
      finally {
        AdmissionReadFs.substitute = Map.empty
        prior.fold(spark.conf.unset(key))(spark.conf.set(key, _))
      }
    }

    Seq("committed", "pending", "repaired").foreach { cut =>
      it(s"refuses a retained writer ID after another stream wrote the target ($cut)") {
        val source = s"admit_${cut}_src"
        val target = s"admit_${cut}_dst"
        createDeltaSource(source, "id INT")
        insertRows(source, "(1)")
        val ddl   = statement(target, s"SELECT admission_check(id) AS id FROM STREAM $source")
        val first = createStreamingSqlToCompletion(ddl).status
        val path  = targetPath(target)
        val other = scratchPath("other-writer")
        val epoch = if (cut == "repaired") 1L else 0L
        if (cut == "repaired") {
          insertRows(source, "(2)")
          createStreamingSqlToCompletion(ddl)
          StreamingReplayCheckpointLog.latestCommitted(spark, first.checkpointLocation).get.advance()
        }
        insertRows(source, s"(${epoch + 2})")
        if (cut == "pending") interrupt(ddl)
        if (cut == "repaired") insertRows(source, "(4)")
        val second = track(
          spark.readStream
            .format("delta")
            .option("startingVersion", 0L)
            .option("maxFilesPerTrigger", 1L)
            .table(source)
            .where(s"id > ${epoch + 1}")
            .writeStream
            .format("delta")
            .option("checkpointLocation", other)
            .trigger(Trigger.AvailableNow())
            .start(path)
        )
        assert(second.awaitTermination(90000L))
        val latest = if (cut == "repaired") 3L else 1L
        DeltaLog.forTable(spark, new Path(path)).update().transactions shouldBe Map(
          first.queryId      -> epoch,
          second.id.toString -> latest
        )
        refused(ddl, target, first, s"SELECT * FROM $source")
      }
    }

    it("does not persist additive drift when checkpoint metadata belongs to another query") {
      val source = "admit_drift_src"
      val target = "admit_drift_dst"
      createDeltaSource(source, "id INT")
      insertRows(source, "(1),(1)")
      val body  = s"SELECT id FROM STREAM $source"
      val ddl   = statement(target, body)
      val first = createStreamingSqlToCompletion(ddl).status
      val other = createStreamingSqlToCompletion(statement("admit_drift_other", body)).status
      spark.sql(s"ALTER TABLE $source ADD COLUMNS (unused STRING)").collect()
      insertRows(source, "(2,'new')")
      substitute(new Path(first.checkpointLocation, "metadata"), new Path(other.checkpointLocation, "metadata")) {
        refused(ddl, target, first, "SELECT * FROM VALUES (1),(1)")
      }
      val resumed = createStreamingSqlToCompletion(ddl).status
      resumed.queryId shouldBe first.queryId
      resumed.definitionHash should not be first.definitionHash
      assertBagEqual(target, s"SELECT id FROM $source")
    }

    Seq(false, true).foreach { union =>
      it(s"refuses a pending batch whose established start position disappeared (union=$union)") {
        val name    = if (union) "admit_union" else "admit_single"
        val sources = if (union) Seq(name + "_a", name + "_b") else Seq(name + "_src")
        sources.foreach { source =>
          createDeltaSource(source, "id INT")
          insertRows(source, "(1)")
        }
        val body = sources
          .map(s => s"SELECT admission_check(id) AS id FROM STREAM($s) WITH ('startingVersion'='0')")
          .mkString(" UNION ALL ")
        val ddl   = statement(name, body)
        val first = createStreamingSqlToCompletion(ddl).status
        if (union) {
          sources.foreach(insertRows(_, "(2)"))
          createStreamingSqlToCompletion(ddl)
        }
        insertRows(sources.head, "(3),(3)")
        interrupt(ddl)
        val index    = if (union) 1L else 0L
        val dir      = new Path(first.checkpointLocation, "offsets")
        val offsets  = new StreamingReplayCheckpointLog.Offsets(spark, dir.toString)
        val previous = offsets.get(index).get
        previous.offsets.forall(_.isDefined) shouldBe true
        val saved     = scratchPath("missing-start")
        val alternate = new StreamingReplayCheckpointLog.Offsets(spark, saved)
        assert(alternate.add(index, previous.copy(offsets = previous.offsets.updated(0, None))))
        val all = sources.map(s => s"SELECT id FROM $s").mkString(" UNION ALL ")
        substitute(new Path(dir, index.toString), new Path(saved, index.toString)) {
          refused(ddl, name, first, s"SELECT * FROM ($all) WHERE id < 3")
        }
        createStreamingSqlToCompletion(ddl).status.queryId shouldBe first.queryId
        checkpointSnapshot(first.checkpointLocation).semantics.commitBatches.last shouldBe index + 1L
        DeltaLog.forTable(spark, new Path(targetPath(name))).update().transactions(first.queryId) shouldBe index + 1L
        assertBagEqual(name, all)
      }
    }

    it("allows a UNION branch to report its first offset in a pending batch") {
      val left  = Files.createDirectories(Paths.get(scratchPath("idle-left")))
      val right = Files.createDirectories(Paths.get(scratchPath("idle-right")))
      Files.write(right.resolve("one.txt"), "1\n".getBytes(UTF_8))
      val target = "admit_idle_branch"
      val ddl = statement(
        target,
        Seq(left, right)
          .map(dir => s"SELECT admission_check(cast(value as int)) AS id FROM STREAM(text.`$dir`)")
          .mkString(" UNION ALL ")
      )
      val first = createStreamingSqlToCompletion(ddl).status
      Files.write(right.resolve("another.txt"), "1\n".getBytes(UTF_8))
      createStreamingSqlToCompletion(ddl)
      Files.write(left.resolve("two.txt"), "2\n2\n".getBytes(UTF_8))
      interrupt(ddl)
      val offsets =
        new StreamingReplayCheckpointLog.Offsets(spark, new Path(first.checkpointLocation, "offsets").toString)
      Seq(0L, 1L).foreach(id => offsets.get(id).get.offsets.map(_.isDefined) shouldBe Seq(false, true))
      createStreamingSqlToCompletion(ddl).status.queryId shouldBe first.queryId
      assertBagEqual(target, "SELECT * FROM VALUES (1),(1),(2),(2)")
    }

    it("retries a pending batch after Spark purges the originals of a completed replay repair") {
      val source    = "admit_purge_src"
      val target    = "admit_purge_dst"
      val ddl       = statement(target, s"SELECT admission_check(id) AS id FROM STREAM $source")
      val retention = "spark.sql.streaming.minBatchesToRetain"
      val old       = spark.conf.getOption(retention)
      spark.conf.set(retention, 1)
      try {
        createDeltaSource(source, "id INT")
        insertRows(source, "(1)")
        val first = createStreamingSqlToCompletion(ddl).status
        insertRows(source, "(2)")
        createStreamingSqlToCompletion(ddl)
        val checkpoint = first.checkpointLocation
        val completed  = StreamingReplayCheckpointLog.latestCommitted(spark, checkpoint).get
        completed.batchId shouldBe 1L
        completed.advance()
        insertRows(source, "(3),(3)")
        interrupt(ddl)
        val logs = checkpointSnapshot(checkpoint).semantics
        logs.offsetBatches shouldBe Vector(2L, 3L)
        logs.commitBatches shouldBe Vector(2L)
        DeltaLog.forTable(spark, new Path(targetPath(target))).update().transactions(first.queryId) shouldBe 1L
        substitute(new Path(checkpoint, "offsets/2"), new Path(checkpoint, "offsets/3")) {
          refused(ddl, target, first, "SELECT * FROM VALUES (1),(2)")
        }
        val retry = createStreamingSqlToCompletion(ddl)
        retry.status.queryId shouldBe first.queryId
        retry.inputRows shouldBe 2L
        assertFramesBagEqual(spark.table(target), spark.table(source))
      } finally old.fold(spark.conf.unset(retention))(spark.conf.set(retention, _))
    }
  }
}
