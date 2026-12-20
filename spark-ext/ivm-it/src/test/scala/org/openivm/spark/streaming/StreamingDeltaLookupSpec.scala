package org.openivm.spark.streaming

import java.io.{File, IOException}
import java.nio.charset.StandardCharsets
import java.util.concurrent.atomic.{AtomicBoolean, AtomicLong}

import org.apache.hadoop.fs.Path
import org.apache.spark.OpenIvmCostCountBus
import org.apache.spark.scheduler.{SparkListener, SparkListenerTaskEnd}
import org.apache.spark.sql.{AnalysisException, Row}
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.apache.spark.sql.streaming.StreamingQueryException
import org.apache.spark.sql.types.StructType
import org.openivm.spark.commands.CreateStreamingTableCommand
import org.openivm.spark.common.RetainedDeltaRows
import org.openivm.spark.common.RetainedDeltaRows.Head
import org.openivm.spark.common.rocksdb.{OpenIvmRocksDBRegistry, OpenIvmStateSync, RocksDBCodec}
import org.scalatest.funspec.AnyFunSpec

class StreamingDeltaLookupSpec extends AnyFunSpec with StreamingSqlTestSupport {
  private val retained = "WITH ('changeFeedMode'='log','skipChangeCommits'='true')"

  private def segments(owner: String): Set[String] = {
    val db = OpenIvmRocksDBRegistry.getOrOpen(spark, RetainedDeltaRows.statePath(spark, owner), Seq.empty)
    db.withSession {
      db.prefixScan("default", RocksDBCodec.utf8("accepted_input:v1:"))
        .map { case (key, _) => RocksDBCodec.fromUtf8(key).split(":", 4)(2) }
        .toSet
    }
  }

  private def lookupCut(target: String): Path = {
    val owned = StreamingTableMetadata.resolveDeltaTarget(spark, Seq(target), requireTableIdMarker = true)
    val dir   = StreamingTableMetadata.definitionPath(owned).getParent
    val fs    = dir.getFileSystem(spark.sessionState.newHadoopConf())
    fs.listStatus(dir).map(_.getPath).filter(_.getName.startsWith("lookup-")).toSeq match {
      case Seq(single) => single
      case _           => fail("Expected one retained lookup cut")
    }
  }

  it("drains a skewed retained lookup without rereading each prefix") {
    val owner    = RetainedDeltaRows.streamOwner("strlookup_skew")
    val identity = StreamingTableDefinition.sha256("strlookup_skew")
    val sc       = spark.sparkContext
    val total    = 46L
    // One encoded block per row, with a partial last page and three short partitions.
    val rows =
      spark.range(0, 37, 1, 1).union(spark.range(37, total, 1, 3)).selectExpr("id", "repeat('x', 1048576) AS pad")
    val reads = new AtomicLong()
    val listener = new SparkListener {
      override def onTaskEnd(event: SparkListenerTaskEnd): Unit =
        reads.addAndGet(event.taskMetrics.inputMetrics.recordsRead)
    }
    OpenIvmCostCountBus.drain(sc)
    sc.addSparkListener(listener)
    val head =
      try RetainedDeltaRows.append(rows, owner, identity, 0L, None)
      finally {
        OpenIvmCostCountBus.drain(sc)
        sc.removeSparkListener(listener)
      }
    reads.get() should (be >= total and be <= (2 * total))
    val restored = RetainedDeltaRows.read(spark, owner, head, identity, "skew", rows.schema)
    val expected = rows.selectExpr("id", "sha2(pad, 256)")
    val actual   = restored.selectExpr("id", "sha2(pad, 256)")
    actual.exceptAll(expected).count() shouldBe 0L
    expected.exceptAll(actual).count() shouldBe 0L
  }

  it("binds top-level lookup fields by name but rejects reordered nested fields before emitting a stale row") {
    val events = "strlookup_nested_events"
    val labels = "strlookup_nested_labels"
    val target = "strlookup_nested_output"
    createDeltaSource(events, "id INT")
    createDeltaSource(labels, "id INT, payload STRUCT<a:INT,b:INT>")
    insertRows(labels, "(1, named_struct('a', 11, 'b', 17))")
    insertRows(events, "(1)")
    val sql = s"""CREATE STREAMING TABLE $target AS SELECT e.id, d.payload.a AS a, d.payload.b AS b
                 |FROM STREAM($events) e JOIN $labels WITH ('changeFeedMode'='log') d ON e.id=d.id""".stripMargin
    val status = createStreamingSql(sql)
    val query  = process(status)
    val path   = spark.sql(s"DESCRIBE DETAIL $labels").select("location").head().getString(0)
    def replace(id: Int, payload: String): Unit =
      spark
        .sql(s"SELECT $payload AS payload, $id AS id, 'unused' AS extra")
        .write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(path)

    replace(2, "named_struct('a', 23, 'b', 29)")
    insertRows(events, "(2)")
    process(query)
    assertBagEqual(target, "SELECT * FROM VALUES (1, 11, 17), (2, 23, 29)")
    val log   = DeltaLog.forTable(spark, new Path(targetPath(target)))
    val prior = log.update()
    val batch = prior.transactions(status.queryId)
    replace(3, "named_struct('b', 37, 'a', 31)")
    spark.read.format("delta").load(path).schema("payload").dataType.asInstanceOf[StructType].fieldNames.toSeq shouldBe
      Seq("b", "a")
    insertRows(events, "(3)")
    val failure = intercept[StreamingQueryException](process(query))
    Iterator.iterate[Throwable](failure)(_.getCause).takeWhile(_ != null).exists { error =>
      Option(error.getMessage).exists(_.toLowerCase.contains("lookup schema"))
    } shouldBe true
    log.update().version shouldBe prior.version
    pathExists(s"${status.checkpointLocation}/commits/${batch + 1L}") shouldBe false
    assertBagEqual(target, "SELECT * FROM VALUES (1, 11, 17), (2, 23, 29)")
    spark
      .sql("SELECT 3 AS id, named_struct('a', 31, 'b', 37) AS payload")
      .write
      .format("delta")
      .mode("overwrite")
      .option("overwriteSchema", "true")
      .save(path)
    val restarted = createStreamingSql(sql)
    restarted.queryId shouldBe status.queryId
    process(restarted)
    assertBagEqual(target, "SELECT * FROM VALUES (1, 11, 17), (2, 23, 29), (3, 31, 37)")
    stopStreamingSql(target)
  }

  it("joins a retained aggregate with unused NOT NULL fields across skipped commits and restart") {
    val events = "strlookup_pruned_events"
    val labels = "strlookup_pruned_labels"
    val target = "strlookup_pruned_out"
    val stamp  = "TIMESTAMP '2025-01-01 00:00:00'"
    createDeltaSource(events, "n INT, code STRING")
    createDeltaSource(labels, "active STRING, seen TIMESTAMP NOT NULL, Label STRING, rev INT NOT NULL, code STRING")
    insertRows(labels, s"('Y', $stamp, 'first', 1, 'a'), ('N', $stamp, 'wrong', 2, 'a')")
    insertRows(events, "(1, 'a'), (2, 'b')")
    val sql =
      s"""CREATE STREAMING TABLE $target OPTIONS ('trigger'='availableNow') AS
         |SELECT e.n, d.name FROM STREAM($events) $retained e
         |LEFT JOIN (SELECT code, max(label) AS name FROM $labels $retained
         |           WHERE active = 'Y' GROUP BY code) d ON e.code = d.code""".stripMargin
    val first = createStreamingSqlToCompletion(sql).status
    assertBagEqual(target, "SELECT * FROM VALUES (1, 'first'), (2, NULL)")

    spark.sql(s"UPDATE $labels SET label = 'changed' WHERE code = 'a'").collect()
    insertRows(events, "(3, 'a')")
    createStreamingSqlToCompletion(sql).status.queryId shouldBe first.queryId
    val owner = RetainedDeltaRows.streamOwner(StreamingTableMetadata.canonicalIdentity(spark, Seq(target)))
    OpenIvmRocksDBRegistry.close(RetainedDeltaRows.statePath(spark, owner))
    insertRows(labels, s"('Y', $stamp, 'next', 3, 'b')")
    insertRows(events, "(4, 'a'), (5, 'b')")
    createStreamingSqlToCompletion(sql).status.queryId shouldBe first.queryId
    assertBagEqual(target, "SELECT * FROM VALUES (1, 'first'), (2, NULL), (3, 'first'), (4, 'first'), (5, 'next')")
  }

  it("scans a shared lookup in requested order or with no columns and rejects unapproved fields") {
    val events = "strlookup_shared_events"
    val labels = "strlookup_shared_labels"
    val target = "strlookup_shared_out"
    createDeltaSource(events, "id INT")
    createDeltaSource(labels, "id INT NOT NULL, unused STRING, `label.text` STRING NOT NULL")
    insertRows(labels, "(1, 'x', 'first'), (2, 'y', 'second'), (2, 'z', 'second')")
    insertRows(events, "(2)")
    val sql =
      s"""CREATE STREAMING TABLE $target AS SELECT d.`label.text` AS label, d.id, c.total
         |FROM STREAM($events) e JOIN $labels $retained d ON e.id = d.id
         |CROSS JOIN (SELECT count(*) AS total FROM $labels $retained) c""".stripMargin
    val spec   = spark.sessionState.sqlParser.parsePlan(sql).asInstanceOf[CreateStreamingTableCommand].spec
    val frame  = StreamingDatasetAccess.ofRows(spark, StreamingViewResolver.expand(spark, spec.query))
    val lookup = StreamingTableDefinition.lookups(frame.queryExecution.analyzed).head
    process(createStreaming(target, frame, spec.queryText))
    stopStreamingSql(target)
    assertBagEqual(target, "SELECT * FROM VALUES ('second', 2, 3L), ('second', 2, 3L)")
    intercept[AnalysisException](lookup.buildScan(Array("unused"))).getMessage should include("approved retained")

    val file     = lookupCut(target)
    val fs       = file.getFileSystem(spark.sessionState.newHadoopConf())
    val cut      = StreamingTableMetadata.readText(fs, file).split("\n", -1)
    val sc       = spark.sparkContext
    val context  = Seq("sql.streaming.queryId" -> cut(1), "streaming.sql.batchId" -> cut(2))
    val previous = context.map { case (key, _) => key -> sc.getLocalProperty(key) }
    try {
      context.foreach { case (key, value) => sc.setLocalProperty(key, value) }
      val rows = lookup.buildScan(Array("label.text", "id")).collect().toSeq
      rows should contain theSameElementsAs Seq(Row("first", 1), Row("second", 2), Row("second", 2))
      lookup.buildScan(Array.empty[String]).collect().toSeq shouldBe Seq.fill(3)(Row())
    } finally previous.foreach { case (key, value) => sc.setLocalProperty(key, value) }
  }

  it("advances the lookup cursor without empty segments and replays the same native batch before a late append") {
    val events = "strlookup_cursor_events"
    val labels = "strlookup_cursor_labels"
    val target = "strlookup_cursor_out"
    val owner  = RetainedDeltaRows.streamOwner(StreamingTableMetadata.canonicalIdentity(spark, Seq(target)))
    createDeltaSource(events, "n INT, id INT")
    createDeltaSource(labels, "id INT, label STRING")
    insertRows(labels, "(1, 'base')")
    insertRows(events, "(0, 1)")
    val sql =
      s"""CREATE STREAMING TABLE $target OPTIONS ('trigger'='availableNow') AS
         |SELECT e.n, d.label FROM STREAM($events) e LEFT JOIN $labels $retained d ON e.id=d.id""".stripMargin
    val first   = createStreamingSqlToCompletion(sql).status
    val file    = lookupCut(target)
    val fs      = file.getFileSystem(spark.sessionState.newHadoopConf())
    def pointer = StreamingTableMetadata.readText(fs, file).split("\n", -1).toVector
    def batch(values: String): Unit = {
      insertRows(events, values)
      createStreamingSqlToCompletion(sql).status.queryId shouldBe first.queryId
    }
    val initial = pointer
    initial.length shouldBe 7
    val original = segments(owner)
    Seq(
      s"UPDATE $labels SET label='skipped' WHERE id=1",
      s"ALTER TABLE $labels SET TBLPROPERTIES ('description'='maintenance')"
    ).zipWithIndex.foreach { case (change, i) =>
      spark.sql(change).collect()
      batch(s"(${i + 1}, 1)")
      segments(owner) shouldBe original
      val cut = pointer
      cut.slice(3, 6) shouldBe initial.slice(3, 6)
      cut(6).toLong shouldBe sourceVersion(labels)
      cut.last shouldBe StreamingTableDefinition.sha256(cut.init.mkString("\n"))
    }

    // Model interruption after the next lookup cut was published, before the sink committed.
    val cut = pointer
    def replace(body: String): String = {
      val text = s"$body\n${StreamingTableDefinition.sha256(body)}"
      StreamingTableMetadata.writeReplacingAtomically(spark, file, text.getBytes(StandardCharsets.UTF_8))
      text
    }
    replace(cut.init.updated(6, (sourceVersion(labels) + 1L).toString).mkString("\n"))
    intercept[Exception](createStreamingSql(sql)).getMessage should include("Invalid retained lookup version")
    val body  = cut.init.updated(2, (cut(2).toLong + 1L).toString).mkString("\n")
    val saved = replace(body)
    OpenIvmRocksDBRegistry.close(RetainedDeltaRows.statePath(spark, owner))
    insertRows(labels, "(2, 'late')")
    batch("(3, 2)")
    StreamingTableMetadata.readText(fs, file) shouldBe saved
    batch("(4, 2)")
    segments(owner).size shouldBe 2
    pointer(4).toLong shouldBe sourceVersion(labels)
    spark.sql(s"INSERT OVERWRITE TABLE $labels SELECT 0, 'empty' WHERE false").collect()
    batch("(5, 1), (6, 2)")
    (segments(owner) intersect original) shouldBe empty
    assertBagEqual(
      target,
      "SELECT * FROM VALUES (0,'base'), (1,'base'), (2,'base'), (3,NULL), (4,'late'), (5,NULL), (6,NULL)"
    )
  }

  it("reclaims failed lookup backups on retry without losing the prior chain or a sibling lookup") {
    val events     = "strlookup_fault_events"
    val left       = "strlookup_fault_left"
    val right      = "strlookup_fault_right"
    val target     = "strlookup_fault_output"
    val owner      = RetainedDeltaRows.streamOwner(StreamingTableMetadata.canonicalIdentity(spark, Seq(target)))
    val uri        = new File(scratchPath("lookup-backup")).toURI.toString
    val failBackup = new AtomicBoolean(false)
    OpenIvmStateSync.setStateSyncUriHookForTesting(_ => Some(uri))
    OpenIvmStateSync.setBackupPassHookForTesting { (_, session, _) =>
      val inBatch = session.sparkContext.getLocalProperty("streaming.sql.batchId") != null
      if (inBatch && failBackup.compareAndSet(true, false))
        throw new IOException("injected lookup backup failure")
    }
    try {
      createDeltaSource(events, "id INT")
      createDeltaSource(left, "id INT, label STRING")
      createDeltaSource(right, "id INT, label STRING")
      insertRows(events, "(1)")
      insertRows(left, "(1, 'old')")
      insertRows(right, "(1, 'x'), (2, 'y'), (3, 'z')")
      val sql =
        s"""CREATE STREAMING TABLE $target OPTIONS ('trigger'='availableNow') AS
           |SELECT e.id, a.label AS lhs, b.label AS rhs FROM STREAM($events) e
           |JOIN $left $retained a ON e.id=a.id JOIN $right $retained b ON e.id=b.id""".stripMargin
      val first = createStreamingSqlToCompletion(sql)
      insertRows(left, "(2, 'next')")
      insertRows(events, "(2)")
      createStreamingSqlToCompletion(sql)
      val published = segments(owner)
      spark.sql(s"UPDATE $left SET label = 'skipped' WHERE id = 1").collect()
      insertRows(left, "(3, 'tail')")
      insertRows(events, "(1), (2), (3)")
      (1 to 2).foreach { _ =>
        failBackup.set(true)
        val failure = intercept[Exception](createStreamingSqlToCompletion(sql))
        withClue(failure.getMessage) { failBackup.get() shouldBe false }
      }
      assertBagEqual(target, "SELECT * FROM VALUES (1, 'old', 'x'), (2, 'next', 'y')")
      val resumed = createStreamingSqlToCompletion(sql)
      resumed.status.queryId shouldBe first.status.queryId
      assertBagEqual(
        target,
        """SELECT * FROM VALUES (1, 'old', 'x'), (2, 'next', 'y'),
          |(1, 'old', 'x'), (2, 'next', 'y'), (3, 'tail', 'z')""".stripMargin
      )
      val live = segments(owner)
      published.subsetOf(live) shouldBe true
      (live -- published).size shouldBe 1
    } finally {
      OpenIvmStateSync.setBackupPassHookForTesting(null)
      OpenIvmStateSync.setStateSyncUriHookForTesting(null)
    }
  }

  it("rolls back a lookup reset interrupted before the cut without retiring the published ancestors") {
    val events = "strlookup_rollback_events"
    val labels = "strlookup_rollback_labels"
    val target = "strlookup_rollback_out"
    val owner  = RetainedDeltaRows.streamOwner(StreamingTableMetadata.canonicalIdentity(spark, Seq(target)))
    val uri    = new File(scratchPath("lookup-rollback")).toURI.toString
    val armed  = new AtomicBoolean(false)
    OpenIvmStateSync.setStateSyncUriHookForTesting(_ => Some(uri))
    OpenIvmStateSync.setBackupPassHookForTesting { (_, session, _) =>
      if (session.sparkContext.getLocalProperty("streaming.sql.batchId") != null && armed.compareAndSet(true, false))
        throw new IOException("interrupted reset before lookup publication")
    }
    try {
      createDeltaSource(events, "id INT")
      createDeltaSource(labels, "id INT, label STRING")
      insertRows(events, "(1)")
      insertRows(labels, "(1, 'base')")
      val sql =
        s"""CREATE STREAMING TABLE $target OPTIONS ('trigger'='availableNow') AS
           |SELECT e.id, d.label FROM STREAM($events) e JOIN $labels $retained d ON e.id=d.id""".stripMargin
      val first = createStreamingSqlToCompletion(sql)
      insertRows(labels, "(2, 'append')")
      insertRows(events, "(2)")
      createStreamingSqlToCompletion(sql)
      val file   = lookupCut(target)
      val fs     = file.getFileSystem(spark.sessionState.newHadoopConf())
      val before = StreamingTableMetadata.readText(fs, file)
      val cut    = before.split("\n", -1)
      val prior  = Head(cut(3), cut(4).toLong, cut(5))
      val live   = segments(owner)
      def staged: Set[String] = {
        val db = OpenIvmRocksDBRegistry.getOrOpen(spark, RetainedDeltaRows.statePath(spark, owner), Seq.empty)
        db.withSession {
          db.prefixScan("default", RocksDBCodec.utf8(s"accepted_input:stream-staged:${cut(0)}:"))
            .map { case (_, id) => RocksDBCodec.fromUtf8(id) }
            .toSet
        }
      }
      live.size shouldBe 2
      staged shouldBe empty
      spark.sql(s"INSERT OVERWRITE TABLE $labels VALUES (3, 'reset')").collect()
      insertRows(events, "(1), (2), (3)")
      armed.set(true)
      val failure = intercept[Exception](createStreamingSqlToCompletion(sql))
      withClue(failure.getMessage) { armed.get() shouldBe false }
      StreamingTableMetadata.readText(fs, file) shouldBe before
      val pending = staged
      val all     = segments(owner)
      (all -- live).size shouldBe 1
      RetainedDeltaRows.reclaimLookup(spark, owner, cut(0), Some(prior)) shouldBe true
      segments(owner) shouldBe live
      staged shouldBe empty
      val restored = RetainedDeltaRows.read(spark, owner, prior, cut(0), "rollback", spark.table(labels).schema)
      assertFramesBagEqual(restored, spark.sql("SELECT * FROM VALUES (1, 'base'), (2, 'append')"))
      createStreamingSqlToCompletion(sql).status.queryId shouldBe first.status.queryId
      assertBagEqual(target, "SELECT * FROM VALUES (1, 'base'), (2, 'append'), (3, 'reset')")
      (segments(owner) intersect live) shouldBe empty
      withClue("Unprotected segments in the reset backup: ") { (all -- pending).size shouldBe 0 }
    } finally {
      OpenIvmStateSync.setBackupPassHookForTesting(null)
      OpenIvmStateSync.setStateSyncUriHookForTesting(null)
    }
  }

  it("recovers a published lookup cut whose head and parent were still staged at interruption") {
    val events = "strlookup_cut_events"
    val labels = "strlookup_cut_labels"
    val target = "strlookup_cut_output"
    createDeltaSource(events, "id INT")
    createDeltaSource(labels, "id INT, label STRING")
    insertRows(labels, "(1, 'first')")
    insertRows(events, "(1)")
    val sql =
      s"""CREATE STREAMING TABLE $target OPTIONS ('trigger'='availableNow') AS
         |SELECT e.id, d.label FROM STREAM($events) e JOIN $labels $retained d ON e.id=d.id""".stripMargin
    createStreamingSqlToCompletion(sql)
    val owned = StreamingTableMetadata.resolveDeltaTarget(spark, Seq(target), requireTableIdMarker = true)
    val owner = RetainedDeltaRows.streamOwner(owned.identity)
    val file  = lookupCut(target)
    val fs    = file.getFileSystem(spark.sessionState.newHadoopConf())
    val cut   = StreamingTableMetadata.readText(fs, file).split("\n", -1)
    val base  = Head(cut(3), cut(4).toLong, cut(5))
    def append(id: Int, parent: Head): Head =
      RetainedDeltaRows.append(
        spark.table(labels).where(s"id=$id"),
        owner,
        cut(0),
        sourceVersion(labels),
        Some(parent)
      )
    insertRows(labels, "(2, 'parent')")
    val parent = append(2, base)
    insertRows(labels, "(3, 'published')")
    val abandoned = append(3, parent)
    val published = append(3, parent)
    val other = RetainedDeltaRows.append(
      spark.table(labels),
      owner,
      StreamingTableDefinition.sha256("another subscription"),
      sourceVersion(labels),
      None
    )
    // Model a successful atomic rename followed by a crash before marker retirement.
    val body =
      s"${cut(0)}\n${cut(1)}\n${cut(2).toLong + 1L}\n${published.id}\n${published.version}\n${published.digest}"
    val bytes = s"$body\n${StreamingTableDefinition.sha256(body)}".getBytes(StandardCharsets.UTF_8)
    StreamingTableMetadata.writeReplacingAtomically(spark, file, bytes)
    OpenIvmRocksDBRegistry.close(RetainedDeltaRows.statePath(spark, owner))
    insertRows(events, "(1), (2), (3)")
    createStreamingSqlToCompletion(sql)
    assertBagEqual(target, "SELECT * FROM VALUES (1, 'first'), (1, 'first'), (2, 'parent'), (3, 'published')")
    segments(owner) shouldBe Set(base.id, parent.id, published.id, other.id)
    intercept[IllegalStateException](RetainedDeltaRows.verify(spark, owner, abandoned, cut(0)))
    spark.sql(s"DROP STREAMING TABLE $target").collect()
  }
}
