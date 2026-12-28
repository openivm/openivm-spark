package org.apache.hadoop.fs.local {
  import org.apache.hadoop.conf.Configuration
  import org.apache.hadoop.fs.{FSDataInputStream, Path}

  import java.net.URI

  // Inject a read or publication fault without changing a durable checkpoint record.
  class AdmissionReadFs(uri: URI, conf: Configuration) extends LocalFs(uri, conf) {
    override def open(path: Path): FSDataInputStream =
      super.open(AdmissionReadFs.substitute.getOrElse(path.toUri.getPath, path))

    override def renameInternal(src: Path, dst: Path, overwrite: Boolean): Unit = {
      if (AdmissionReadFs.failPublish.contains(dst.toUri.getPath))
        throw new java.io.IOException("interrupted checkpoint publication")
      super.renameInternal(src, dst, overwrite)
    }
  }

  object AdmissionReadFs {
    @volatile var substitute  = Map.empty[String, Path]
    @volatile var failPublish = Option.empty[String]
  }
}

package org.openivm.spark.streaming {
  import com.fasterxml.jackson.databind.ObjectMapper
  import com.fasterxml.jackson.databind.node.ArrayNode
  import org.apache.hadoop.fs.Path
  import org.apache.hadoop.fs.local.AdmissionReadFs
  import org.apache.spark.sql.AnalysisException
  import org.apache.spark.sql.delta.DeltaLog
  import org.apache.spark.sql.openivm.StreamingDatasetAccess
  import org.apache.spark.sql.streaming.{StreamingQueryException, Trigger}
  import org.openivm.spark.commands.CreateStreamingTableCommand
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

  class StreamingCheckpointAdmissionSpec extends AnyFunSpec with StreamingRestoreTestSupport {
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

    private def refused(
        ddl: String,
        target: String,
        first: SqlStreamingStatus,
        expected: String,
        reason: String = "storage-level copy"
    ): Unit = {
      val before  = checkpointSnapshot(first.checkpointLocation)
      val log     = DeltaLog.forTable(spark, new Path(targetPath(target)))
      val written = log.update()
      val error   = intercept[AnalysisException](createStreamingSqlToCompletion(ddl))
      checkpointSnapshot(first.checkpointLocation) shouldBe before
      log.update().transactions shouldBe written.transactions
      log.update().version shouldBe written.version
      assertBagEqual(target, expected)
      error.getMessage should include(reason)
    }

    private def withSetting[A](key: String, value: String)(body: => A): A = {
      val prior = spark.conf.getOption(key)
      spark.conf.set(key, value)
      try body
      finally prior.fold(spark.conf.unset(key))(spark.conf.set(key, _))
    }

    private def withFault[A](body: => A): A =
      withSetting("fs.AbstractFileSystem.file.impl", classOf[AdmissionReadFs].getName) {
        try body
        finally {
          AdmissionReadFs.substitute = Map.empty
          AdmissionReadFs.failPublish = None
        }
      }

    private def substitute[A](path: Path, other: Path)(body: => A): A = withFault {
      AdmissionReadFs.substitute = Map(path.toUri.getPath -> other)
      body
    }

    private def withOffsetWidth(checkpoint: String, width: Int, batches: Long*)(body: => Unit): Unit = {
      val dir     = new Path(checkpoint, "offsets")
      val records = new StreamingReplayCheckpointLog.Offsets(spark, dir.toString)
      val saved   = scratchPath("wrong-width")
      val fault   = new StreamingReplayCheckpointLog.Offsets(spark, saved)
      val reads = batches.map { batch =>
        val record = records.get(batch).get
        val slots  = record.offsets.take(width).padTo(width, record.offsets.head)
        assert(fault.add(batch, record.copy(offsets = slots)))
        new Path(dir, batch.toString).toUri.getPath -> new Path(saved, batch.toString)
      }
      withFault {
        AdmissionReadFs.substitute = reads.toMap
        body
      }
    }

    private def interruptPublication(ddl: String, checkpoint: String, file: String): Unit = withFault {
      AdmissionReadFs.failPublish = Some(new Path(checkpoint, file).toUri.getPath)
      awaitStreamingRun(createStreamingSql(ddl)).exception.get should include("interrupted checkpoint publication")
    }

    private def withOneRetainedBatch(body: => Unit): Unit =
      withSetting("spark.sql.streaming.minBatchesToRetain", "1")(body)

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

    private final class UnionFiles(val target: String, shape: String = "plain") {
      val left  = Files.createDirectories(Paths.get(scratchPath("idle-left")))
      val right = Files.createDirectories(Paths.get(scratchPath("idle-right")))
      private def read(dir: java.nio.file.Path): String =
        s"SELECT admission_check(cast(value as int)) AS id FROM STREAM(text.`$dir`) WITH ('maxFilesPerTrigger'='1')"
      private val union = s"${read(left)} UNION ALL ${read(right)}"
      val ddl = statement(
        target,
        shape match {
          case "plain"       => union
          case "three"       => s"$union UNION ALL ${read(left)}"
          case "filtered"    => s"SELECT id FROM ($union) u WHERE id > 2"
          case "repartition" => s"SELECT /*+ REPARTITION(1) */ id FROM ($union) u"
          case "inline"      => s"SELECT inline(array(named_struct('id', id))) FROM ($union) u"
          case "shared_cte" =>
            s"""WITH events AS ($union)
               |SELECT id FROM events WHERE id = 1 UNION ALL SELECT id FROM events WHERE id <> 1""".stripMargin
          case "lookup" | "lookup_arm" =>
            val labels = s"${target}_labels"
            createDeltaSource(labels, "id INT")
            insertRows(labels, "(1),(2),(3)")
            if (shape == "lookup") s"SELECT u.id FROM ($union) u JOIN $labels l ON u.id = l.id"
            else
              s"""WITH keys AS (SELECT id FROM $labels GROUP BY id)
                 |SELECT u.id FROM keys k JOIN (${read(left)}) u ON k.id = u.id
                 |UNION ALL ${read(right)}""".stripMargin
        }
      )
      def appendLeft(): Unit        = Files.write(left.resolve("two.txt"), "2\n2\n".getBytes(UTF_8))
      def appendRight(i: Int): Unit = Files.write(right.resolve(s"$i.txt"), "1\n".getBytes(UTF_8))
      def run(): SqlStreamingStatus = createStreamingSqlToCompletion(ddl).status
      def reversed(location: String): String =
        statement(
          s"$target LOCATION '$location'",
          s"SELECT id FROM (${read(right)} UNION ALL ${read(left)}) u WHERE id > 2"
        )

      def raw = spark.sessionState.sqlParser.parsePlan(ddl) match {
        case CreateStreamingTableCommand(spec, _) =>
          StreamingDatasetAccess.ofRows(spark, StreamingViewResolver.expand(spark, spec.query))
        case other => fail(s"Expected a streaming declaration, got ${other.nodeName}")
      }

      // Before input receipts, the same two sources wrote through the range-proving sink, or directly
      // through Delta's table sink before range proofs existed.
      def legacy(first: SqlStreamingStatus, proven: Boolean = true): Unit = {
        val writer = raw.writeStream
          .option("checkpointLocation", first.checkpointLocation)
          .trigger(Trigger.AvailableNow())
        val native = track(
          if (proven) writer.format(classOf[StreamingDeltaResetSink].getName).start(targetPath(target))
          else writer.format("delta").toTable(target)
        )
        native.id.toString shouldBe first.queryId
        assert(native.awaitTermination(90000L))
      }
    }

    Seq("plain" -> 3, "three" -> 2).foreach { case (shape, width) =>
      it(s"rejects a wrong offset width before adopting legacy idle positions ($shape)") {
        val inputs = new UnionFiles(s"admit_width_$shape", shape)
        val first  = inputs.run()
        Seq(0, 1).foreach { batch =>
          inputs.appendRight(batch)
          inputs.legacy(first)
          withOffsetWidth(first.checkpointLocation, width, (0L to batch.toLong): _*) {
            refused(
              inputs.ddl,
              inputs.target,
              first,
              "SELECT * FROM VALUES " + Seq.fill(batch + 1)("(1)").mkString(",")
            )
          }
        }
        inputs.run().queryId shouldBe first.queryId
        assertBagEqual(inputs.target, "SELECT * FROM VALUES (1),(1)")
      }
    }

    it("rejects a short offset at the first sink batch and after the last idle input starts") {
      val inputs = new UnionFiles("admit_width_sink")
      val first  = inputs.run()
      inputs.appendLeft()
      val single = createStreamingSqlToCompletion(
        statement("admit_width_donor", s"SELECT value FROM STREAM(text.`${inputs.left}`)")
      ).status
      val checkpoint = first.checkpointLocation
      val log        = DeltaLog.forTable(spark, new Path(targetPath(inputs.target)))
      val written    = log.update()
      def shortRead(batch: Long): SqlCompletedRun =
        substitute(new Path(checkpoint, s"offsets/$batch"), new Path(single.checkpointLocation, "offsets/0")) {
          awaitStreamingRun(createStreamingSql(inputs.ddl))
        }
      val stopped = shortRead(0L)
      val after   = log.update()
      val receipt = pathExists(s"$checkpoint/_openivm/idle-sources-v1")
      (after.transactions, after.version, receipt) shouldBe ((written.transactions, written.version, false))
      checkpointSnapshot(checkpoint).semantics.commitBatches shouldBe empty
      stopped.exception.get should include("Cannot verify streaming input positions")
      inputs.run().queryId shouldBe first.queryId
      assertBagEqual(inputs.target, "SELECT * FROM VALUES (2),(2)")

      Seq(0, 1).foreach(inputs.appendRight)
      shortRead(2L).exception.get should include("Cannot verify streaming input positions")
      checkpointSnapshot(checkpoint).semantics.commitBatches.last shouldBe 1L
      log.update().transactions(first.queryId) shouldBe 1L
      assertBagEqual(inputs.target, "SELECT * FROM VALUES (1),(2),(2)")
      inputs.run().queryId shouldBe first.queryId
      assertBagEqual(inputs.target, "SELECT * FROM VALUES (1),(1),(2),(2)")
    }

    Seq(false, true).foreach { repaired =>
      it(s"does not bind a manifest-less zero-output checkpoint to a new declaration (repair=$repaired)") {
        val inputs = new UnionFiles(s"admit_unowned_$repaired", "filtered")
        val first  = inputs.run()
        // Delta needs record counts to omit the empty file while committing the writer epoch.
        withSetting("spark.databricks.delta.stats.collect", "true") {
          inputs.appendRight(0)
          inputs.legacy(first)
          if (repaired) {
            inputs.appendLeft()
            inputs.legacy(first)
            StreamingReplayCheckpointLog.latestCommitted(spark, first.checkpointLocation).get.advance()
          }
        }
        val target   = StreamingTableMetadata.resolveDeltaTarget(spark, Seq(inputs.target), requireTableIdMarker = true)
        val snapshot = DeltaLog.forTable(spark, new Path(target.dataPath)).update()
        snapshot.numOfFiles shouldBe 0L
        snapshot.transactions(first.queryId) shouldBe (if (repaired) 1L else 0L)
        val file  = StreamingTableMetadata.definitionPath(target)
        val fs    = file.getFileSystem(spark.sessionState.newHadoopConf())
        val saved = new Path(scratchPath("original-manifest"))
        assert(fs.rename(file, saved))
        try {
          StreamingTableMetadata.interruptedCreation(spark, Seq(inputs.target)) shouldBe Some(target)
          refused(inputs.reversed(scratchPath("different-location")), inputs.target, first, "SELECT 0 WHERE false")
          refused(inputs.ddl, inputs.target, first, "SELECT 0 WHERE false")
        } finally assert(fs.rename(saved, file))
        Files.write(inputs.left.resolve("later.txt"), "3\n3\n".getBytes(UTF_8))
        inputs.run().queryId shouldBe first.queryId
        assertBagEqual(inputs.target, "SELECT * FROM VALUES (3),(3)")
      }
    }

    Seq("committed", "pending", "post_sink").foreach { cut =>
      it(s"resumes an idle UNION branch after native offset cleanup ($cut)") {
        withOneRetainedBatch {
          val inputs = new UnionFiles(s"admit_idle_$cut")
          inputs.appendRight(0)
          if (cut == "committed") Seq(1, 2).foreach(inputs.appendRight)
          val first      = inputs.run()
          val checkpoint = first.checkpointLocation
          val log        = DeltaLog.forTable(spark, new Path(targetPath(inputs.target)))
          if (cut != "committed") {
            inputs.appendRight(1)
            inputs.run().queryId shouldBe first.queryId
            inputs.appendLeft()
            if (cut == "pending") interrupt(inputs.ddl)
            else interruptPublication(inputs.ddl, checkpoint, "commits/2")
          }
          val logs = checkpointSnapshot(checkpoint).semantics
          logs.offsetBatches shouldBe Vector(1L, 2L)
          logs.commitBatches.last shouldBe (if (cut == "committed") 2L else 1L)
          log.update().transactions(first.queryId) shouldBe (if (cut == "pending") 1L else 2L)
          val offsets = new StreamingReplayCheckpointLog.Offsets(spark, new Path(checkpoint, "offsets").toString)
          offsets.get(1L).get.offsets.map(_.isDefined) shouldBe Seq(false, true)
          offsets.get(2L).get.offsets.map(_.isDefined) shouldBe Seq(cut != "committed", true)
          if (cut == "pending") {
            // A substituted start equal to the first left end would silently skip both rows.
            substitute(new Path(checkpoint, "offsets/1"), new Path(checkpoint, "offsets/2")) {
              refused(inputs.ddl, inputs.target, first, "SELECT * FROM VALUES (1),(1)")
            }
          }
          val version = log.update().version
          inputs.run().queryId shouldBe first.queryId
          if (cut != "pending") log.update().version shouldBe version
          if (cut == "committed") {
            inputs.appendLeft()
            interruptPublication(inputs.ddl, checkpoint, "_openivm/idle-sources-v1")
            log.update().transactions(first.queryId) shouldBe 2L
            checkpointSnapshot(checkpoint).semantics.offsetBatches shouldBe Vector(2L, 3L)
            inputs.run().queryId shouldBe first.queryId
          }
          val count = if (cut == "committed") 3 else 2
          Files.write(inputs.right.resolve("last.txt"), "3\n".getBytes(UTF_8))
          inputs.run().queryId shouldBe first.queryId
          checkpointSnapshot(checkpoint).semantics.commitBatches.last shouldBe count + 1L
          log.update().transactions(first.queryId) shouldBe count + 1L
          assertBagEqual(
            inputs.target,
            "SELECT * FROM VALUES " + (Seq.fill(count)("(1)") ++ Seq("(2)", "(2)", "(3)")).mkString(",")
          )
        }
      }
    }

    it("rejects a receipt contradicted by the generation, source order or retained offsets") {
      val inputs = new UnionFiles("admit_idle_conflict")
      (0 to 2).foreach(inputs.appendRight)
      val first     = inputs.run()
      val before    = checkpointSnapshot(first.checkpointLocation)
      val manifest  = StreamingTableMetadata.readOwnedManifest(spark, Seq(inputs.target))
      val reordered = new ObjectMapper().readTree(manifest.semanticJson)
      val sources   = reordered.get("sources").asInstanceOf[ArrayNode]
      sources.add(sources.remove(0))
      Seq(manifest.target.copy(tableId = "other") -> manifest.semanticJson, manifest.target -> reordered.toString)
        .foreach { case (target, semantic) =>
          intercept[AnalysisException](
            StreamingCheckpointProgress.verify(spark, target, semantic, inputs.raw)
          ).getMessage should include("conflicting source positions")
          checkpointSnapshot(first.checkpointLocation) shouldBe before
        }
      val dir       = new Path(first.checkpointLocation, "offsets")
      val original  = new StreamingReplayCheckpointLog.Offsets(spark, dir.toString).get(0L).get
      val saved     = scratchPath("prior-present")
      val alternate = new StreamingReplayCheckpointLog.Offsets(spark, saved)
      assert(alternate.add(0L, original.copy(offsets = original.offsets.updated(0, original.offsets(1)))))
      inputs.appendLeft()
      substitute(new Path(dir, "0"), new Path(saved, "0")) {
        refused(inputs.ddl, inputs.target, first, "SELECT * FROM VALUES (1),(1),(1)")
      }
      inputs.run().queryId shouldBe first.queryId
      assertBagEqual(inputs.target, "SELECT * FROM VALUES (1),(1),(1),(2),(2)")
    }

    Seq(false, true).foreach { purged =>
      it(s"requires complete native history to adopt an idle branch without a receipt (purged=$purged)") {
        withOneRetainedBatch {
          val inputs = new UnionFiles(s"admit_idle_legacy_$purged")
          val first  = inputs.run()
          val last   = if (purged) 2 else 1
          (0 to last).foreach(inputs.appendRight)
          inputs.legacy(first)
          checkpointSnapshot(first.checkpointLocation).semantics.offsetBatches shouldBe Vector(last - 1L, last.toLong)
          if (purged) {
            inputs.appendLeft()
            refused(inputs.ddl, inputs.target, first, "SELECT * FROM VALUES (1),(1),(1)")
          } else {
            inputs.appendRight(2)
            inputs.run().queryId shouldBe first.queryId
            inputs.appendLeft()
            inputs.run().queryId shouldBe first.queryId
            assertBagEqual(inputs.target, "SELECT * FROM VALUES (1),(1),(1),(2),(2)")
          }
        }
      }
    }

    for {
      cut   <- Seq("committed", "post_sink", "pre_sink")
      shape <- Seq("plain", "lookup", "lookup_arm", "repartition", "inline", "shared_cte")
      if cut != "pre_sink" || shape == "plain"
    } {
      it(s"requires Delta to have written a late legacy UNION end after cleanup ($cut, $shape)") {
        withOneRetainedBatch {
          val inputs     = new UnionFiles(s"admit_late_${cut}_$shape", shape)
          val first      = inputs.run()
          val checkpoint = first.checkpointLocation
          inputs.appendRight(0)
          inputs.appendRight(1)
          inputs.legacy(first)
          inputs.appendLeft()
          cut match {
            case "committed" => inputs.legacy(first)
            case "post_sink" =>
              withFault {
                AdmissionReadFs.failPublish = Some(new Path(checkpoint, "commits/2").toUri.getPath)
                intercept[StreamingQueryException](inputs.legacy(first)).getMessage should include(
                  "interrupted checkpoint publication"
                )
              }
            case "pre_sink" =>
              AdmissionBatch.fail = true
              val failure =
                try intercept[StreamingQueryException](inputs.legacy(first))
                finally AdmissionBatch.fail = false
              Iterator.iterate[Throwable](failure)(_.getCause).takeWhile(_ != null).exists { cause =>
                Option(cause.getMessage).exists(_.contains("interrupted before sink commit"))
              } shouldBe true
          }
          val log     = DeltaLog.forTable(spark, new Path(targetPath(inputs.target)))
          val written = log.update()
          val logs    = checkpointSnapshot(checkpoint).semantics
          logs.offsetBatches shouldBe Vector(1L, 2L)
          logs.commitBatches.last shouldBe (if (cut == "committed") 2L else 1L)
          written.transactions(first.queryId) shouldBe (if (cut == "pre_sink") 1L else 2L)
          pathExists(s"$checkpoint/_openivm/idle-sources-v1") shouldBe false
          val offsets = new StreamingReplayCheckpointLog.Offsets(spark, new Path(checkpoint, "offsets").toString)
          offsets.get(1L).get.offsets.map(_.isDefined) shouldBe Seq(false, true)
          offsets.get(2L).get.offsets.map(_.isDefined) shouldBe Seq(true, true)
          if (cut == "pre_sink") refused(inputs.ddl, inputs.target, first, "SELECT * FROM VALUES (1),(1)")
          else {
            if (shape == "plain") {
              val before   = checkpointSnapshot(checkpoint)
              val manifest = StreamingTableMetadata.readOwnedManifest(spark, Seq(inputs.target))
              val raw      = inputs.raw
              val joined =
                spark.readStream.text(inputs.left.toString).join(spark.readStream.text(inputs.right.toString), "value")
              val nested = raw.dropDuplicates("id").join(spark.range(3), "id")
              Seq(raw.groupBy("id").count(), nested, raw.limit(1), joined).foreach { plan =>
                intercept[AnalysisException] {
                  StreamingCheckpointProgress.verify(spark, manifest.target, manifest.semanticJson, plan)
                }.getMessage should include("cannot prove absent")
              }
              intercept[AnalysisException] {
                StreamingCheckpointProgress.verify(spark, manifest.target, manifest.semanticJson, raw.union(raw))
              }.getMessage should include("input count")
              checkpointSnapshot(checkpoint) shouldBe before
            }
            substitute(new Path(checkpoint, "offsets/2"), new Path(checkpoint, "offsets/1")) {
              refused(inputs.ddl, inputs.target, first, "SELECT * FROM VALUES (1),(1),(2),(2)")
            }
            inputs.run().queryId shouldBe first.queryId
            checkpointSnapshot(checkpoint).semantics.commitBatches.last shouldBe 2L
            log.update().version shouldBe written.version
            pathExists(s"$checkpoint/_openivm/idle-sources-v1") shouldBe false
            Files.write(inputs.left.resolve("later.txt"), "3\n3\n".getBytes(UTF_8))
            inputs.appendRight(2)
            inputs.run().queryId shouldBe first.queryId
            log.update().transactions(first.queryId) shouldBe 3L
            assertBagEqual(inputs.target, "SELECT * FROM VALUES (1),(1),(1),(2),(2),(3),(3)")
          }
        }
      }
    }

    it("does not admit a late legacy UNION end without a range proof") {
      withOneRetainedBatch {
        val inputs     = new UnionFiles("admit_proofless", "plain")
        val first      = inputs.run()
        val checkpoint = first.checkpointLocation
        inputs.appendRight(0)
        inputs.appendRight(1)
        inputs.legacy(first, proven = false)
        inputs.appendLeft()
        inputs.legacy(first, proven = false)
        val log     = DeltaLog.forTable(spark, new Path(targetPath(inputs.target)))
        val written = log.update()
        written.transactions(first.queryId) shouldBe 2L
        val before = checkpointSnapshot(checkpoint)
        intercept[AnalysisException](createStreamingSqlToCompletion(inputs.ddl)).getMessage should include(
          "predates OpenIVM range proofs"
        )
        checkpointSnapshot(checkpoint) shouldBe before
        log.update().version shouldBe written.version
        pathExists(s"$checkpoint/_openivm/idle-sources-v1") shouldBe false
        assertBagEqual(inputs.target, "SELECT * FROM VALUES (1),(1),(2),(2)")
      }
    }

    it("retries a pending batch after Spark purges the originals of a completed replay repair") {
      verifyPendingReplay(purged = true)
    }

    it("requires the replay receipt for a pending batch even when Spark retains both originals") {
      verifyPendingReplay(purged = false)
    }

    private def verifyPendingReplay(purged: Boolean): Unit = {
      val name   = if (purged) "admit_purge" else "admit_retained"
      val source = name + "_src"
      val target = name + "_dst"
      val ddl    = statement(target, s"SELECT admission_check(id) AS id FROM STREAM $source")
      withSetting("spark.sql.streaming.minBatchesToRetain", if (purged) "1" else "4") {
        createDeltaSource(source, "id INT")
        insertRows(source, "(1)")
        val first = createStreamingSqlToCompletion(ddl).status
        insertRows(source, "(2)")
        createStreamingSqlToCompletion(ddl)
        val checkpoint = first.checkpointLocation
        val completed  = StreamingReplayCheckpointLog.latestCommitted(spark, checkpoint).get
        completed.batchId shouldBe 1L
        completed.advance()
        withOffsetWidth(checkpoint, 2, 1L, 2L) {
          refused(ddl, target, first, "SELECT * FROM VALUES (1),(2)")
        }
        insertRows(source, "(3),(3)")
        interrupt(ddl)
        val logs = checkpointSnapshot(checkpoint).semantics
        logs.offsetBatches shouldBe (if (purged) Vector(2L, 3L) else Vector(0L, 1L, 2L, 3L))
        logs.commitBatches shouldBe (if (purged) Vector(2L) else Vector(0L, 1L, 2L))
        DeltaLog.forTable(spark, new Path(targetPath(target))).update().transactions(first.queryId) shouldBe 1L
        substitute(new Path(checkpoint, "offsets/2"), new Path(checkpoint, "offsets/3")) {
          refused(ddl, target, first, "SELECT * FROM VALUES (1),(2)")
        }
        val expected = "SELECT * FROM VALUES (1),(2)"
        val proof    = new Path(checkpoint, "_openivm/committed-replay-v1")
        val fs       = proof.getFileSystem(spark.sessionState.newHadoopConf())
        val held     = proof.suffix(".held")
        assert(fs.rename(proof, held))
        try refused(ddl, target, first, expected, "disagrees with Delta query epoch 1")
        finally assert(fs.rename(held, proof))

        def changed(file: Path, value: String, reason: String): Unit = {
          val before = StreamingTableMetadata.readText(fs, file)
          assert(before != value)
          StreamingTableMetadata.writeReplacingAtomically(spark, file, value.getBytes(UTF_8))
          try refused(ddl, target, first, expected, reason)
          finally StreamingTableMetadata.writeReplacingAtomically(spark, file, before.getBytes(UTF_8))
        }
        changed(proof, "0" * 64, "disagrees with Delta query epoch 1")
        val writer = new Path(checkpoint, "openivm-sink/1")
        val value  = StreamingSinkProof.Receipt.decode(StreamingTableMetadata.readText(fs, writer)).get
        changed(writer, value.copy(range = "0" * 64).encode, "checkpoint source range of batch 1 differs")
        changed(writer, value.copy(version = value.version + 1L).encode, "is not the commit this checkpoint recorded")

        // A valid replay receipt cannot make a proofless Delta epoch resumable.
        val data   = targetPath(target)
        val intact = save(data, checkpoint, s"$name-proven")
        val legacy = save(data, checkpoint, s"$name-unproven")
        stripProofs(legacy)
        try {
          restore(data, checkpoint, legacy, legacy)
          assert(fs.exists(proof))
          refused(ddl, target, first, expected, "cannot prove that Delta query epoch 1")
        } finally restore(data, checkpoint, intact, intact)

        // Nor can it bridge a target-only RESTORE after the writer commit it proves.
        try {
          spark.sql(s"RESTORE TABLE $target TO VERSION AS OF ${value.version - 1L}")
          refused(ddl, target, first, "SELECT * FROM VALUES (1)", "cannot prove target continuity")
        } finally restore(data, checkpoint, intact, intact)

        val retry = createStreamingSqlToCompletion(ddl)
        retry.status.queryId shouldBe first.queryId
        retry.inputRows shouldBe 2L
        assertFramesBagEqual(spark.table(target), spark.table(source))
        val written = deltaTableVersion(target)
        createStreamingSqlToCompletion(ddl).inputRows shouldBe 0L
        deltaTableVersion(target) shouldBe written
        assertFramesBagEqual(spark.table(target), spark.table(source))
      }
    }
  }
}
