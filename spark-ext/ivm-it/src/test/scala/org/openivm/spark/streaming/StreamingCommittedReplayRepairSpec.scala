package org.openivm.spark.streaming

import org.apache.hadoop.fs.Path
import org.openivm.spark.common.{DeltaTableVersion, FeatureGate}
import org.scalatest.funspec.AnyFunSpec

import scala.concurrent.duration._

class StreamingCommittedReplayRepairSpec extends AnyFunSpec with StreamingSqlTestSupport {
  private val repairKey = FeatureGate.StreamingRepairExpiredCommittedBatchReplayKey

  describe("committed initial Delta replay") {
    val runtime = StreamingRuntimeOptions.parse(Map("trigger" -> "availableNow"))

    it("replays the creation log only for the first completed snapshot and reads later appends exactly once") {
      val source = "strreplay_initial_source"
      val target = "strreplay_initial_target"
      spark
        .sql(
          s"CREATE TABLE $source USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true') AS SELECT * FROM VALUES (1), (1), (NULL) t(id)"
        )
        .collect()
      val ddl = s"CREATE STREAMING TABLE $target OPTIONS ('trigger' = 'availableNow') AS SELECT id FROM STREAM $source"
      val checkpoint = createStreamingSqlToCompletion(ddl).status.checkpointLocation
      val before     = checkpointText(checkpoint, "offsets/0")
      val input      = spark.readStream.format("delta").table(source)
      def resume(df: org.apache.spark.sql.DataFrame) =
        StreamingCommittedReplayRepair.resumeFrame(df, runtime, checkpoint)
      assert(resume(input) eq input)
      insertRows(source, "(2), (NULL), (1)")
      insertRows(source, "(3), (3)")
      val other = "strreplay_other"
      spark.sql(s"CREATE TABLE $other USING DELTA AS SELECT 1 id").collect()
      insertRows(other, "(12)")
      val differentTable = spark.readStream.format("delta").table(other)
      assert(resume(differentTable) eq differentTable)
      val plan = resume(input).queryExecution.analyzed
      StreamingPlanCompatibility
        .extract(plan.collectLeaves().head)
        .collect { case r: CompatibleV1StreamingRelation =>
          r.dataSource.options.get("startingVersion")
        }
        .flatten shouldBe Some("0")
      val explicit = spark.readStream.format("delta").option("startingVersion", 1L).table(source)
      val limited  = spark.readStream.format("delta").option("maxFilesPerTrigger", 1L).table(source)
      assert(resume(limited) eq limited)
      val stateful = input.dropDuplicates("id")
      assert(resume(explicit) eq explicit)
      assert(resume(stateful) eq stateful)
      checkpointText(checkpoint, "offsets/0") shouldBe before
      createStreamingSqlToCompletion(ddl)
      assertFramesBagEqual(spark.table(target), spark.table(source))
      insertRows(source, "(1), (3)")
      assert(resume(input) eq input)
      createStreamingSqlToCompletion(ddl)
      assertFramesBagEqual(spark.table(target), spark.table(source))
    }

    it("keeps per-source limits, change options and checkpoint positions on a completed UNION replay") {
      val sources = Seq("replay_capped_a", "replay_capped_b")
      val target  = "replay_capped_target"
      val opts    = "'maxFilesPerTrigger'='2', 'ignoreDeletes'='true', 'ignoreChanges'='true'"
      sources.foreach(source => spark.sql(s"CREATE TABLE $source USING DELTA AS SELECT 1 AS id").collect())
      val body       = sources.map(source => s"SELECT id FROM STREAM($source) WITH ($opts)").mkString(" UNION ALL ")
      val ddl        = s"CREATE STREAMING TABLE $target OPTIONS ('trigger'='availableNow') AS $body"
      val checkpoint = createStreamingSqlToCompletion(ddl).status.checkpointLocation
      val original   = checkpointText(checkpoint, "offsets/0")
      sources.foreach(source => Seq(2, 2, 3).foreach(i => insertRows(source, s"($i)")))

      def input(name: String) = spark.readStream
        .format("delta")
        .option("ignoreChanges", true)
        .option("ignoreDeletes", true)
        .option("maxFilesPerTrigger", 2L)
        .table(name)
      val left  = input(sources.head)
      val right = input(sources.last)
      def resume(df: org.apache.spark.sql.DataFrame) =
        StreamingCommittedReplayRepair.resumeFrame(df, runtime, checkpoint)
      val reversed = right.union(left)
      assert(resume(reversed) eq reversed)
      val incomplete = left.union(left)
      assert(resume(incomplete) eq incomplete)
      val rewritten = resume(left.union(right)).queryExecution.analyzed
      val options = rewritten
        .collectLeaves()
        .flatMap(StreamingPlanCompatibility.extract(_).collect { case r: CompatibleV1StreamingRelation =>
          org.apache.spark.sql.catalyst.util.CaseInsensitiveMap(r.dataSource.options)
        })
      options.size shouldBe 2
      options.foreach { source =>
        source("startingVersion") shouldBe "0"
        source("maxFilesPerTrigger") shouldBe "2"
        source("ignoreChanges") shouldBe "true"
        source("ignoreDeletes") shouldBe "true"
      }
      checkpointText(checkpoint, "offsets/0") shouldBe original
      val next = createStreamingSqlToCompletion(ddl)
      next.inputRows shouldBe 6L
      assert(next.progress.count(_.numInputRows > 0) >= 2)
      assertFramesBagEqual(spark.table(target), spark.table(sources.head).union(spark.table(sources.last)))
    }

    it("keeps an uncommitted first batch on the original source") {
      val source = "strreplay_missing_commit"
      spark.sql(s"CREATE TABLE $source USING DELTA AS SELECT 1 id").collect()
      val ddl =
        s"CREATE STREAMING TABLE strreplay_missing_target OPTIONS ('trigger' = 'availableNow') AS SELECT id FROM STREAM $source"
      val checkpoint = createStreamingSqlToCompletion(ddl).status.checkpointLocation
      val commit     = new Path(checkpoint, "commits/0")
      val fs         = commit.getFileSystem(spark.sessionState.newHadoopConf())
      insertRows(source, "(2)")
      assert(fs.delete(commit, false))
      val frame = spark.readStream.format("delta").table(source)
      assert(StreamingCommittedReplayRepair.resumeFrame(frame, runtime, checkpoint) eq frame)
      createStreamingSqlToCompletion(ddl)
      assertFramesBagEqual(spark.table("strreplay_missing_target"), spark.table(source))
    }

    it("replays one initial append after metadata commits for an exploded stream used twice") {
      val source = "replay_inbox"
      val parent = "replay_events"
      val target = "replay_edges"
      createDeltaSource(source, "id INT")
      insertRows(source, "(1), (1), (NULL)")
      val first = s"CREATE STREAMING TABLE $parent OPTIONS ('trigger'='availableNow') AS SELECT id FROM STREAM $source"
      createStreamingSqlToCompletion(first)
      val version = DeltaTableVersion.deltaLogOption(spark, parent).get.update().version
      version should be > 0L
      def expand(from: String) =
        s"SELECT pos, v FROM $from LATERAL VIEW POSEXPLODE(array(id, 2)) AS pos, v"
      val branch     = expand(s"STREAM($parent)")
      val ddl        = s"CREATE STREAMING TABLE $target OPTIONS ('trigger'='availableNow') AS $branch UNION ALL $branch"
      val checkpoint = createStreamingSqlToCompletion(ddl).status.checkpointLocation
      val before     = checkpointText(checkpoint, "offsets/0")
      insertRows(source, "(3), (3)")
      createStreamingSqlToCompletion(first)
      def input  = spark.readStream.format("delta").table(parent).selectExpr("posexplode(array(id, 2)) AS (pos,v)")
      val resume = StreamingCommittedReplayRepair.resumeFrame(input.union(input), runtime, checkpoint)
      val starts = resume.queryExecution.analyzed
        .collectLeaves()
        .flatMap(StreamingPlanCompatibility.extract(_).collect { case r: CompatibleV1StreamingRelation =>
          r.dataSource.options.get("startingVersion")
        })
      starts shouldBe Seq.fill(2)(Some(version.toString))
      checkpointText(checkpoint, "offsets/0") shouldBe before
      createStreamingSqlToCompletion(ddl)
      val expected = spark.sql(expand(parent))
      assertFramesBagEqual(spark.table(target), expected.union(expected))
      insertRows(source, "(4)")
      createStreamingSqlToCompletion(first)
      createStreamingSqlToCompletion(ddl)
      val next = spark.sql(expand(parent))
      assertFramesBagEqual(spark.table(target), next.union(next))
    }

    it("does not substitute the last append for a snapshot with multiple data commits") {
      val source = "replay_multiple_data"
      val target = "replay_multiple_target"
      createDeltaSource(source, "id INT")
      insertRows(source, "(1)")
      insertRows(source, "(2)")
      val ddl = s"CREATE STREAMING TABLE $target OPTIONS ('trigger'='availableNow') AS SELECT * FROM STREAM $source"
      val checkpoint = createStreamingSqlToCompletion(ddl).status.checkpointLocation
      insertRows(source, "(3)")
      val input = spark.readStream.format("delta").table(source)
      assert(StreamingCommittedReplayRepair.resumeFrame(input, runtime, checkpoint) eq input)
      createStreamingSqlToCompletion(ddl)
      assertFramesBagEqual(spark.table(target), spark.table(source))
    }

    it("rejects partial, initial-snapshot and nonpositive offsets") {
      def id(version: Long, index: Long, initial: Boolean) = StreamingCommittedReplayRepair
        .completedSnapshot(
          s"""{"sourceVersion":1,"reservoirId":"tbl","reservoirVersion":$version,"index":$index,"isStartingVersion":$initial}"""
        )
        .map(_.reservoirId)
      id(1L, -1L, false) shouldBe Some("tbl")
      id(1L, 0L, false) shouldBe None
      id(1L, -20L, false) shouldBe None
      id(1L, -1L, true) shouldBe None
      id(0L, -1L, false) shouldBe None
      id(3L, -1L, false) shouldBe Some("tbl")
    }
  }

  describe("expired committed-batch replay") {
    it("recovers a three-source UNION ALL without duplicates and consumes retained new data") {
      val sources     = Seq("strreplay_union_a", "strreplay_union_b", "strreplay_union_c")
      val target      = "strreplay_union_target"
      val declaration = seed(sources, target)
      val checkpoint  = completedCheckpoint(declaration)
      val before      = StreamingReplayCheckpointLog.latestCommitted(spark, checkpoint).get
      sources.foreach { source =>
        insertRows(source, "(3)")
        expireBefore(source, 3L)
      }
      val listener = new SqlCompletionListener
      spark.streams.addListener(listener)
      spark.conf.set(repairKey, false)
      try {
        val failed = listener.await(createStreamingSql(declaration), 90.seconds)
        failed.exception.get should include("DELTA_MISSING_FILES_UNEXPECTED_VERSION")
      } finally {
        spark.conf.unset(repairKey)
        spark.streams.removeListener(listener)
      }

      val recovered = createStreamingSqlToCompletion(declaration)
      recovered.inputRows shouldBe 3L
      checkpointText(checkpoint, s"offsets/${before.batchId + 1L}") shouldBe
        checkpointText(checkpoint, s"offsets/${before.batchId}")
      checkpointText(checkpoint, s"commits/${before.batchId + 1L}") shouldBe
        checkpointText(checkpoint, s"commits/${before.batchId}")
      assertBagEqual(target, expected(sources.size, Seq(1, 2, 3)))
      val after = StreamingReplayCheckpointLog.latestCommitted(spark, checkpoint).get
      after.batchId should be >= (before.batchId + 2L)
      val unchanged = createStreamingSqlToCompletion(declaration)
      unchanged.inputRows shouldBe 0L
      StreamingReplayCheckpointLog.latestCommitted(spark, checkpoint).get.batchId shouldBe after.batchId
      assertBagEqual(target, expected(sources.size, Seq(1, 2, 3)))
      sources.foreach(insertRows(_, "(4)"))
      createStreamingSqlToCompletion(declaration).inputRows shouldBe 3L
      assertBagEqual(target, expected(sources.size, Seq(1, 2, 3, 4)))
    }

    it("recovers the production three-source CTE UNION ALL without changing source positions or losing history") {
      val sources     = Seq("strreplay_cte_a", "strreplay_cte_b", "strreplay_cte_c")
      val target      = "strreplay_cte_target"
      val declaration = seed(sources, target, withCtes = true)
      val checkpoint  = completedCheckpoint(declaration)
      val before      = StreamingReplayCheckpointLog.latestCommitted(spark, checkpoint).get
      sources.foreach { source =>
        insertRows(source, "(3)")
        expireBefore(source, 3L)
      }

      createStreamingSqlToCompletion(declaration).inputRows shouldBe 3L
      checkpointText(checkpoint, s"offsets/${before.batchId + 1L}") shouldBe
        checkpointText(checkpoint, s"offsets/${before.batchId}")
      checkpointText(checkpoint, s"commits/${before.batchId + 1L}") shouldBe
        checkpointText(checkpoint, s"commits/${before.batchId}")
      assertBagEqual(target, expected(sources.size, Seq(1, 2, 3)))
      createStreamingSqlToCompletion(declaration).inputRows shouldBe 0L
      assertBagEqual(target, expected(sources.size, Seq(1, 2, 3)))
      sources.foreach(insertRows(_, "(4)"))
      createStreamingSqlToCompletion(declaration).inputRows shouldBe 3L
      assertBagEqual(target, expected(sources.size, Seq(1, 2, 3, 4)))
    }

    it("resumes a completed empty repair without requiring a new Delta transaction") {
      val source      = "strreplay_repaired_source"
      val target      = "strreplay_repaired_target"
      val declaration = seed(Seq(source), target)
      val checkpoint  = completedCheckpoint(declaration)
      val before      = StreamingReplayCheckpointLog.latestCommitted(spark, checkpoint).get
      val version     = sourceVersion(target)
      before.advance()
      createStreamingSqlToCompletion(declaration).inputRows shouldBe 0L
      sourceVersion(target) shouldBe version
      StreamingReplayCheckpointLog.latestCommitted(spark, checkpoint).get.batchId shouldBe before.batchId + 1L
      insertRows(source, "(3), (3)")
      createStreamingSqlToCompletion(declaration)
      assertFramesBagEqual(spark.table(target), spark.table(source))
    }

    it("adds an identical horizon only once and safely resumes an interrupted empty batch") {
      val source      = "strreplay_idempotent_source"
      val target      = "strreplay_idempotent_target"
      val declaration = seed(Seq(source), target)
      val checkpoint  = completedCheckpoint(declaration)
      val before      = StreamingReplayCheckpointLog.latestCommitted(spark, checkpoint).get
      insertRows(source, "(3)")
      expireBefore(source, 3L)
      val frame    = spark.readStream.format("delta").table(source)
      val resolved = StreamingTableMetadata.resolveDeltaTarget(spark, Seq(target), requireTableIdMarker = true)
      StreamingCommittedReplayRepair.beforeStart(spark, frame, resolved)
      val repaired = StreamingReplayCheckpointLog.latestCommitted(spark, checkpoint).get
      repaired.batchId shouldBe before.batchId + 1L
      repaired.previous shouldBe before.current
      repaired.current shouldBe before.current
      StreamingCommittedReplayRepair.beforeStart(spark, frame, resolved)
      StreamingReplayCheckpointLog.latestCommitted(spark, checkpoint).get.batchId shouldBe repaired.batchId
      // Simulate interruption after the offset add but before the commit add.
      val commit = new Path(checkpoint, s"commits/${repaired.batchId}")
      assert(commit.getFileSystem(spark.sessionState.newHadoopConf()).delete(commit, false))
      createStreamingSqlToCompletion(declaration)
      assertBagEqual(target, expected(1, Seq(1, 2, 3)))
    }

    it("fails closed when a committed END offset has also expired") {
      val source      = "strreplay_lost_source"
      val target      = "strreplay_lost_target"
      val declaration = seed(Seq(source), target)
      val checkpoint  = completedCheckpoint(declaration)
      val before      = StreamingReplayCheckpointLog.latestCommitted(spark, checkpoint).get
      insertRows(source, "(3), (4)")
      insertRows(source, "(5)")
      expireBefore(source, 4L)
      val error = intercept[Exception] { createStreamingSql(declaration) }
      error.getMessage should include("committed END offset")
      error.getMessage should include("full refresh")
      StreamingReplayCheckpointLog.latestCommitted(spark, checkpoint).get.batchId shouldBe before.batchId
      assertBagEqual(target, expected(1, Seq(1, 2)))
    }

    it("recovers a checkpoint whose only committed batch read the whole initial snapshot") {
      val (declaration, checkpoint) = singleBatch("strreplay_first_source", "strreplay_first_target")
      insertRows("strreplay_first_source", "(3)")
      expireBefore("strreplay_first_source", 3L)
      createStreamingSqlToCompletion(declaration).inputRows shouldBe 1L
      checkpointText(checkpoint, "offsets/1") shouldBe checkpointText(checkpoint, "offsets/0")
      checkpointText(checkpoint, "commits/1") shouldBe checkpointText(checkpoint, "commits/0")
      assertFramesBagEqual(spark.table("strreplay_first_target"), spark.table("strreplay_first_source"))
      insertRows("strreplay_first_source", "(4)")
      createStreamingSqlToCompletion(declaration).inputRows shouldBe 1L
      assertFramesBagEqual(spark.table("strreplay_first_target"), spark.table("strreplay_first_source"))
    }

    it("fails closed when the END offset of a single initial-snapshot batch has also expired") {
      val (declaration, checkpoint) = singleBatch("strreplay_first_lost_source", "strreplay_first_lost_target")
      insertRows("strreplay_first_lost_source", "(3)")
      insertRows("strreplay_first_lost_source", "(4)")
      expireBefore("strreplay_first_lost_source", 4L)
      val error = intercept[Exception] { createStreamingSql(declaration) }
      error.getMessage should include("committed END offset")
      error.getMessage should include("full refresh")
      checkpointHas(checkpoint, "offsets/1") shouldBe false
      assertBagEqual("strreplay_first_lost_target", expected(1, Seq(1, 2)))
    }

    it("does not modify a checkpoint for an aggregate even before a state directory exists") {
      assertNotRepaired("aggregate", stateful = true)
    }

    it("does not modify a checkpoint for an aggregate hidden inside a CTE") {
      assertNotRepaired("cte_aggregate", stateful = true, withCte = true)
    }

    it("does not modify a checkpoint with a state directory even if empty") {
      assertNotRepaired("state", stateDirectory = true)
    }

    it("does not modify a checkpoint whose latest offset batch is uncommitted") {
      assertNotRepaired("uncommitted", deleteCommit = true)
    }

    it("does not modify a checkpoint without the previous offset record") {
      assertNotRepaired("previous", deletePrevious = true)
    }
  }

  private def seed(sources: Seq[String], target: String, withCtes: Boolean = false): String = {
    sources.foreach { source =>
      createDeltaSource(source, "id INT")
      insertRows(source, "(1)")
    }
    val branches = sources.map(source => s"SELECT id FROM STREAM ${quoteIdentifier(source)}")
    val query =
      if (withCtes) {
        val definitions = branches.zipWithIndex.map { case (branch, index) =>
          s"branch_$index AS ($branch WHERE id >= 1)"
        }
        val selections = sources.indices.map(index => s"SELECT * FROM branch_$index")
        s"WITH ${definitions.mkString(", ")} ${selections.mkString(" UNION ALL ")}"
      } else branches.mkString(" UNION ALL ")
    val declaration =
      s"CREATE STREAMING TABLE ${quoteIdentifier(target)} OPTIONS ('trigger' = 'availableNow') AS $query"
    createStreamingSqlToCompletion(declaration)
    sources.foreach(insertRows(_, "(2)"))
    declaration
  }

  private def completedCheckpoint(declaration: String): String = {
    val checkpoint = createStreamingSqlToCompletion(declaration).status.checkpointLocation
    StreamingReplayCheckpointLog.latestCommitted(spark, checkpoint).get.batchId should be >= 1L
    checkpoint
  }

  /** A source with two data commits whose whole initial snapshot is the stream's only committed batch. */
  private def singleBatch(source: String, target: String): (String, String) = {
    createDeltaSource(source, "id INT")
    insertRows(source, "(1)")
    insertRows(source, "(2)")
    val declaration =
      s"CREATE STREAMING TABLE ${quoteIdentifier(target)} OPTIONS ('trigger' = 'availableNow') " +
        s"AS SELECT id FROM STREAM ${quoteIdentifier(source)}"
    val checkpoint = createStreamingSqlToCompletion(declaration).status.checkpointLocation
    checkpointHas(checkpoint, "commits/0") shouldBe true
    checkpointHas(checkpoint, "offsets/1") shouldBe false
    checkpointText(checkpoint, "offsets/0") should include("\"isStartingVersion\":false")
    (declaration, checkpoint)
  }

  private def expireBefore(source: String, version: Long): Unit = {
    val log      = DeltaTableVersion.deltaLogOption(spark, source).get
    val snapshot = log.update()
    // Keep a complete source snapshot but remove the early JSON commits, as real log cleanup does.
    log.checkpoint(snapshot)
    val fs = log.logPath.getFileSystem(spark.sessionState.newHadoopConf())
    fs.listStatus(log.logPath).foreach { file =>
      val name = file.getPath.getName
      if (name.matches("[0-9]{20}\\.json") && name.take(20).toLong < version)
        assert(fs.delete(file.getPath, false))
    }
  }

  private def assertNotRepaired(
      suffix: String,
      stateful: Boolean = false,
      stateDirectory: Boolean = false,
      deleteCommit: Boolean = false,
      deletePrevious: Boolean = false,
      withCte: Boolean = false
  ): Unit = {
    val source      = s"strreplay_${suffix}_source"
    val target      = s"strreplay_${suffix}_target"
    val declaration = seed(Seq(source), target)
    val checkpoint  = completedCheckpoint(declaration)
    val batch       = StreamingReplayCheckpointLog.latestCommitted(spark, checkpoint).get
    val fs          = new Path(checkpoint).getFileSystem(spark.sessionState.newHadoopConf())
    if (stateDirectory) assert(fs.mkdirs(new Path(checkpoint, "state")))
    if (deleteCommit) assert(fs.delete(new Path(checkpoint, s"commits/${batch.batchId}"), false))
    if (deletePrevious) assert(fs.delete(new Path(checkpoint, s"offsets/${batch.batchId - 1L}"), false))
    insertRows(source, "(3)")
    expireBefore(source, 3L)
    val input = spark.readStream.format("delta").table(source)
    val frame =
      if (withCte) {
        val view = s"strreplay_${suffix}_input"
        input.createOrReplaceTempView(view)
        spark.sql(s"WITH counts AS (SELECT id, count(*) AS count FROM $view GROUP BY id) SELECT * FROM counts")
      } else if (stateful) input.groupBy("id").count()
      else input
    val resolved = StreamingTableMetadata.resolveDeltaTarget(spark, Seq(target), requireTableIdMarker = true)
    StreamingCommittedReplayRepair.beforeStart(spark, frame, resolved)
    fs.exists(new Path(checkpoint, s"offsets/${batch.batchId + 1L}")) shouldBe false
    fs.exists(new Path(checkpoint, s"commits/${batch.batchId + 1L}")) shouldBe false
  }

  private def checkpointHas(checkpoint: String, relative: String): Boolean = {
    val path = new Path(checkpoint, relative)
    path.getFileSystem(spark.sessionState.newHadoopConf()).exists(path)
  }

  private def checkpointText(checkpoint: String, relative: String): String = {
    val path   = new Path(checkpoint, relative)
    val fs     = path.getFileSystem(spark.sessionState.newHadoopConf())
    val source = scala.io.Source.fromInputStream(fs.open(path), "UTF-8")
    try source.mkString
    finally source.close()
  }

  private def expected(copies: Int, ids: Seq[Int]): String =
    Seq.fill(copies)(ids.map(id => s"SELECT $id AS id")).flatten.mkString(" UNION ALL ")
}
