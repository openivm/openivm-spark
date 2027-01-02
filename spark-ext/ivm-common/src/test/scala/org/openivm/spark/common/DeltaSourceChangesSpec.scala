package org.openivm.spark.common

import org.apache.hadoop.fs.{FileStatus, LocalFileSystem, Path}
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.delta.{DeltaLog, DeltaOperations}
import org.apache.spark.sql.delta.actions.{AddCDCFile, AddFile, CommitInfo, Metadata, Protocol, RemoveFile}
import org.apache.spark.sql.types.{LongType, StringType, TimestampType}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

import java.io.{File, FileNotFoundException}
import java.net.URI
import java.util.UUID
import java.util.concurrent.{CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.AtomicInteger

object ReplayCheckDisk {
  @volatile var probe: Path => Unit = (_: Path) => ()
}

class ReplayCheckDisk extends LocalFileSystem {
  override def getFileStatus(path: Path): FileStatus = {
    if (path.getName.startsWith("probe-")) ReplayCheckDisk.probe(path)
    super.getFileStatus(path)
  }
}

class DeltaSourceChangesSpec extends AnyFunSpec with BeforeAndAfterAll with Matchers {
  private var spark: SparkSession = _
  private val warehouse = new File(s"target/test-warehouse-source-changes-${UUID.randomUUID().toString.take(8)}")

  override def beforeAll(): Unit = {
    spark = SparkSession
      .builder()
      .master("local[1]")
      .appName("DeltaSourceChangesSpec")
      .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
      .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
      .config("spark.sql.warehouse.dir", warehouse.getAbsolutePath)
      .config("spark.databricks.delta.stats.collect", "true")
      .config("spark.databricks.delta.delete.deletionVectors.persistent", "true")
      .config("spark.databricks.delta.merge.optimizeInsertOnlyMerge.enabled", "false")
      .config("spark.ui.enabled", "false")
      .config("spark.hadoop.fs.file.impl", classOf[ReplayCheckDisk].getName)
      .config("spark.hadoop.fs.file.impl.disable.cache", "true")
      .getOrCreate()
  }

  override def afterAll(): Unit = {
    def delete(file: File): Unit = {
      if (file.isDirectory) Option(file.listFiles()).foreach(_.foreach(delete))
      file.delete()
      ()
    }
    try {
      if (spark != null) spark.stop()
    } finally delete(warehouse)
  }

  private def create(name: String, cdf: Boolean = false, dv: Boolean = false, partitioned: Boolean = false): String = {
    val table     = s"dsc_$name"
    val partition = if (partitioned) "PARTITIONED BY (id)" else ""
    spark.sql(
      s"""CREATE TABLE $table (id INT, v STRING) USING DELTA $partition
                 |TBLPROPERTIES ('delta.enableChangeDataFeed'='$cdf', 'delta.enableDeletionVectors'='$dv')""".stripMargin
    )
    table
  }

  private def log(table: String): DeltaLog = DeltaTableVersion.deltaLogFor(spark, table)

  private def plan(
      table: String,
      start: Long,
      end: Long,
      mode: String = "log",
      skip: Boolean = false,
      managed: Boolean = false
  ): DeltaSourceChanges.Plan = {
    val source = log(table)
    DeltaSourceChanges.plan(source, source.update().metadata.id, start, end, mode, skip, managed)
  }

  private def assertChanges(plan: DeltaSourceChanges.Plan, values: String): Unit = {
    val actual =
      plan.read(spark).selectExpr("id", "v", "_change_type", "_commit_version", "_commit_timestamp IS NOT NULL")
    val expected = spark.sql(s"SELECT *, true FROM VALUES $values AS changes(id,v,kind,ver)")
    assertBag(actual, expected)
  }

  private def assertBag(actual: DataFrame, expected: DataFrame): Unit = {
    actual.exceptAll(expected).count() shouldBe 0L
    expected.exceptAll(actual).count() shouldBe 0L
  }

  private def remove(table: String, path: String): Unit = {
    val source = log(table)
    val file   = new Path(source.dataPath, new Path(new URI(path)))
    file.getFileSystem(source.newDeltaHadoopConf()).delete(file, false) shouldBe true
  }

  describe("DeltaSourceChanges") {
    it("checks replay files once in bounded parallel waves and reports the first bad file in order") {
      val delta = log(create("probes"))
      val files = Vector.tabulate(128) { i =>
        val name = s"probe-$i"
        val path = new Path(delta.dataPath, name)
        path.getFileSystem(delta.newDeltaHadoopConf()).create(path, false).close()
        AddFile(name, Map.empty, 0L, 0L, dataChange = true)
      }
      val calls  = new AtomicInteger()
      val active = new AtomicInteger()
      val peak   = new AtomicInteger()
      val ready  = new CountDownLatch(64)
      ReplayCheckDisk.probe = _ => {
        calls.incrementAndGet()
        val n = active.incrementAndGet()
        peak.accumulateAndGet(n, Math.max)
        ready.countDown()
        try {
          ready.await(5, TimeUnit.SECONDS) shouldBe true
          Thread.sleep(50)
        } finally active.decrementAndGet()
      }
      try {
        DeltaSourceChanges.verifyFiles(delta, files ++ files)
        calls.get() shouldBe files.size
        peak.get() shouldBe 64
        val wrong   = files.head.copy(size = 1L)
        val missing = files.last.copy(path = "probe-missing")
        val later   = new CountDownLatch(1)
        ReplayCheckDisk.probe = path => {
          if (path.getName == wrong.path) later.await(5, TimeUnit.SECONDS) shouldBe true
          else later.countDown()
        }
        val error = intercept[IllegalArgumentException](DeltaSourceChanges.verifyFiles(delta, Seq(wrong, missing)))
        error.getMessage shouldBe s"requirement failed: Invalid Delta replay file ${new Path(delta.dataPath, wrong.path)}"
        intercept[FileNotFoundException](
          DeltaSourceChanges.verifyFiles(delta, Seq(missing, wrong))
        ).getMessage should include(missing.path)
      } finally ReplayCheckDisk.probe = (_: Path) => ()
    }

    it("interrupts outstanding replay probes when the caller is interrupted") {
      val delta   = log(create("interrupted"))
      val files   = Seq("probe-first", "probe-second").map(name => AddFile(name, Map.empty, 0L, 0L, dataChange = true))
      val entered = new CountDownLatch(2)
      val stopped = new CountDownLatch(2)
      val release = new CountDownLatch(1)
      val result  = new java.util.concurrent.FutureTask[Unit](() => DeltaSourceChanges.verifyFiles(delta, files))
      val caller  = new Thread(result)
      ReplayCheckDisk.probe = _ => {
        entered.countDown()
        try release.await()
        finally stopped.countDown()
      }
      try {
        caller.start()
        entered.await(5, TimeUnit.SECONDS) shouldBe true
        caller.interrupt()
        intercept[java.util.concurrent.ExecutionException](result.get(5, TimeUnit.SECONDS)).getCause shouldBe a[
          InterruptedException
        ]
        stopped.await(5, TimeUnit.SECONDS) shouldBe true
      } finally {
        release.countDown()
        caller.join(5000L)
        ReplayCheckDisk.probe = (_: Path) => ()
      }
    }

    it("replays exact partial publications but refuses unstamped or stale-receipt unscoped overwrites") {
      val table = create("publication", cdf = true)
      spark.sql(s"INSERT INTO $table VALUES (1,'a')")
      spark.sql(s"INSERT INTO $table VALUES (2,'b')")
      val source = log(table)
      val txn    = source.startTransaction(None, None)
      val receipt = Map(
        "openivm.publication.generation" -> source.update().metadata.id,
        "openivm.publication.version"    -> "1",
        "openivm.publication.commit"     -> "3",
        "openivm.publication.refreshId"  -> "partial-publication"
      )
      txn.updateMetadata(txn.metadata.copy(configuration = txn.metadata.configuration ++ receipt))
      val operation = DeltaOperations.Write(org.apache.spark.sql.SaveMode.Overwrite, Some(Nil))
      txn.commit(txn.writeFiles(spark.sql("SELECT 3 AS id, 'c' AS v")), operation)
      Seq("log", "cdf").foreach { mode =>
        val changes = plan(table, 2, 3, mode)
        changes.overwrites shouldBe empty
        assertChanges(changes, "(3,'c','insert',3L)")
        val skipListed = plan(table, 2, 3, mode, skip = true)
        skipListed.overwrites shouldBe empty
        skipListed.insertOnly shouldBe true
        assertChanges(skipListed, "(3,'c','insert',3L)")
      }
      Seq(false, true).foreach { restamp =>
        val next = source.startTransaction(None, None)
        if (restamp) next.updateMetadata(next.metadata.copy(configuration = next.metadata.configuration ++ receipt))
        val version = next.commit(next.writeFiles(spark.sql("SELECT 4 AS id, 'd' AS v")), operation)
        Seq("log", "cdf").foreach { mode =>
          intercept[IllegalArgumentException](plan(table, version - 1, version, mode)).getMessage should include(
            "Incomplete unscoped Delta overwrite"
          )
        }
      }
    }

    it("skips a publication of net changes but restarts at one that replaced every row or doesn't say so") {
      val table  = create("publication_skip")
      val source = log(table)
      spark.sql(s"INSERT INTO $table VALUES (1,'a')")
      def publish(tag: Option[String], retired: Int, repairs: Boolean = false): DeltaSourceChanges.Plan = {
        val txn     = source.startTransaction(None, None)
        val version = txn.snapshot.version + 1L
        val receipt = (Map("generation" -> "g", "version" -> "1", "commit" -> version.toString, "refreshId" -> "r") ++
          (if (repairs) Some("originalVersion" -> (version - 1L).toString) else None))
          .map { case (key, value) => s"openivm.publication.$key" -> value }
        txn.updateMetadata(txn.metadata.copy(configuration = txn.metadata.configuration ++ receipt))
        val removed   = txn.filterFiles().take(retired).map(_.remove)
        val operation = DeltaOperations.Write(org.apache.spark.sql.SaveMode.Overwrite, Some(Nil), userMetadata = tag)
        txn.commit(removed ++ txn.writeFiles(spark.sql("SELECT 3 AS id, 'c' AS v")), operation)
        plan(table, version - 1L, version, skip = true)
      }
      publish(Some(DeltaSourceChanges.NetPublication + ";more"), 1).overwrites shouldBe empty
      for (tag <- Seq(Some(DeltaSourceChanges.WholePublication), None)) {
        val whole = publish(tag, 1)
        whole.overwrites should have size 1
        whole.skipped shouldBe empty
      }
      spark.sql(s"INSERT INTO $table VALUES (4,'d')")
      val partial = publish(None, 1)
      partial.overwrites shouldBe empty
      partial.skipped should have size 1
      publish(None, 1, repairs = true).overwrites should have size 1
      spark.sql(s"DELETE FROM $table")
      publish(None, 0).overwrites should have size 1
    }

    it("skips a mixed MERGE atomically but keeps duplicate appends and business tombstones in both modes") {
      val table = create("mixed", cdf = true)
      spark.sql(s"INSERT INTO $table VALUES (1,'old'),(2,'copy'),(2,'copy')")
      spark.sql(s"""MERGE INTO $table t USING (SELECT * FROM VALUES (1,'new'),(3,'mixed') AS src(id,v)) s
                   |ON t.id = s.id WHEN MATCHED THEN UPDATE SET v = s.v
                   |WHEN NOT MATCHED THEN INSERT (id,v) VALUES (s.id,s.v)""".stripMargin)
      spark.sql(s"INSERT INTO $table VALUES (4,'DELETE')")
      Seq("cdf", "log").foreach { mode =>
        val skipped = plan(table, 0, 3, mode, skip = true)
        skipped.accepted shouldBe Vector(1L -> 1L, 3L -> 3L)
        skipped.skipped shouldBe Vector(2L -> 2L)
        skipped.insertOnly shouldBe true
        assertChanges(
          skipped,
          "(1,'old','insert',1L),(2,'copy','insert',1L),(2,'copy','insert',1L),(4,'DELETE','insert',3L)"
        )
      }
      assertChanges(plan(table, 1, 2), "(1,'old','delete',2L),(1,'new','insert',2L),(3,'mixed','insert',2L)")
      assertChanges(
        plan(table, 1, 2, "cdf"),
        "(1,'old','update_preimage',2L),(1,'new','update_postimage',2L),(3,'mixed','insert',2L)"
      )
    }

    it("nets copied target rows out of an insert-only MERGE that rewrites files without history metrics") {
      val table = create("rewrite")
      spark.sql(s"INSERT INTO $table VALUES (1,'same'),(2,'copy'),(2,'copy')")
      spark.sql(s"""MERGE INTO $table t USING (SELECT * FROM VALUES (1,'ignore'),(3,'added') AS src(id,v)) s
                   |ON t.id = s.id WHEN NOT MATCHED THEN INSERT (id,v) VALUES (s.id,s.v)""".stripMargin)
      log(table).getChanges(2L, failOnDataLoss = true).next()._2.exists(_.isInstanceOf[RemoveFile]) shouldBe true
      val changes = plan(table, 1, 2, skip = true)
      changes.insertOnly shouldBe true
      assertChanges(changes, "(3,'added','insert',2L)")
    }

    it("preserves signed zero in scalar and nested log changes before a string projection") {
      val table = "dsc_zero_log"
      spark.sql(s"""CREATE TABLE $table (id INT, d DOUBLE, f FLOAT, samples ARRAY<STRUCT<dx:DOUBLE,fx:FLOAT>>)
                   |USING DELTA TBLPROPERTIES ('delta.enableDeletionVectors'='false')""".stripMargin)
      spark.sql(s"""INSERT INTO $table SELECT id, CAST(d AS DOUBLE), CAST(f AS FLOAT),
                   |array(named_struct('dx', CAST(dx AS DOUBLE), 'fx', CAST(fx AS FLOAT)), NULL)
                   |FROM VALUES (1,'-0.0',NULL,NULL,NULL), (1,'-0.0',NULL,NULL,NULL),
                   |(2,NULL,'0.0',NULL,NULL), (3,NULL,NULL,'-0.0',NULL), (4,NULL,NULL,NULL,'0.0'),
                   |(5,NULL,NULL,NULL,NULL) AS readings(id,d,f,dx,fx)""".stripMargin)
      spark.sql(s"""UPDATE $table SET d = -d, f = -f,
                   |samples = array(named_struct('dx', -samples[0].dx, 'fx', -samples[0].fx), NULL)
                   |WHERE id < 5""".stripMargin)
      val columns    = Seq("id", "CAST(d AS STRING)", "CAST(f AS STRING)", "CAST(samples AS STRING)")
      val actual     = plan(table, 1, 2).read(spark).selectExpr((columns :+ "_change_type"): _*)
      val projection = columns.mkString(", ")
      val expected = spark.sql(s"""SELECT $projection, 'delete' FROM $table VERSION AS OF 1 WHERE id < 5
                                    |UNION ALL SELECT $projection, 'insert' FROM $table WHERE id < 5""".stripMargin)
      assertBag(actual, expected)
    }

    it("preserves signed zero and duplicate inserts in CDF MERGE rewrites without CDC files") {
      val table = "dsc_zero_cdf"
      spark.sql(
        s"CREATE TABLE $table (d DOUBLE, f FLOAT) USING DELTA " +
          "TBLPROPERTIES ('delta.enableChangeDataFeed'='true', 'delta.enableDeletionVectors'='false')"
      )
      spark.sql(s"INSERT INTO $table VALUES (CAST('0.0' AS DOUBLE),NULL),(NULL,CAST('0.0' AS FLOAT)),(NULL,NULL)")
      val inserts = spark.sql("""SELECT CAST(d AS DOUBLE) AS d, CAST(f AS FLOAT) AS f
                                |FROM VALUES ('-0.0',NULL),('-0.0',NULL),(NULL,'-0.0') AS incoming(d,f)""".stripMargin)
      val source  = log(table)
      val removed = source.getChanges(1L, failOnDataLoss = true).next()._2.collect { case f: AddFile => f.remove }
      val txn     = source.startTransaction(None, None)
      val added   = txn.writeFiles(spark.table(table).union(inserts))
      val merge   = DeltaOperations.Merge(None, Nil, Seq(DeltaOperations.MergePredicate(None, "insert")), Nil)
      txn.commit(removed ++ added, merge)
      source.getChanges(2L, failOnDataLoss = true).next()._2.exists(_.isInstanceOf[AddCDCFile]) shouldBe false
      val changes = plan(table, 1, 2, "cdf", skip = true)
      changes.insertOnly shouldBe true
      val actual =
        changes.read(spark).selectExpr("CAST(d AS STRING)", "CAST(f AS STRING)", "_change_type", "_commit_version")
      val expected = spark.sql("""SELECT * FROM VALUES ('-0.0',NULL,'insert',2L),('-0.0',NULL,'insert',2L),
                                 |(NULL,'-0.0','insert',2L) AS net(d,f,kind,ver)""".stripMargin)
      assertBag(actual, expected)
    }

    it("uses the exact old and new deletion vectors and distinguishes a DV-capable append from a DV rewrite") {
      val table = create("dv", dv = true)
      spark.sql(s"INSERT INTO $table SELECT CAST(id AS INT), 'same' FROM range(128)")
      spark.sql(s"DELETE FROM $table WHERE id = 5")
      spark.sql(s"DELETE FROM $table WHERE id = 6")
      val actions = log(table).getChanges(3L, failOnDataLoss = true).next()._2
      actions.collect { case f: RemoveFile if f.deletionVector != null => f.path } should not be empty
      actions.collect { case f: AddFile if f.deletionVector != null => f.path } should not be empty
      assertChanges(plan(table, 1, 3), "(5,'same','delete',2L),(6,'same','delete',3L)")
      val changes = plan(table, 0, 3, skip = true)
      changes.accepted shouldBe Vector(1L -> 1L)
      changes.skipped shouldBe Vector(2L -> 3L)
      changes.overwrites shouldBe empty
      spark.sql(s"INSERT OVERWRITE TABLE $table VALUES (10,'reset')")
      val reset = plan(table, 3, 4, skip = true)
      reset.overwrites.map(_.version) shouldBe Vector(4L)
      reset.accepted shouldBe empty
      reset.read(spark).isEmpty shouldBe true
    }

    it("accepts DV-capable SET TBLPROPERTIES appends but checks read capabilities at every intervening commit") {
      val table = create("props", cdf = true, dv = true)
      spark.sql(s"ALTER TABLE $table SET TBLPROPERTIES ('dsc.marker' = 'idle')")
      val source = log(table)
      val txn    = source.startTransaction(None, None)
      val props  = Map("dsc.marker" -> "appended")
      txn.updateMetadata(txn.metadata.copy(configuration = txn.metadata.configuration ++ props))
      val files = txn.writeFiles(spark.sql("SELECT 1 AS id, 'visible' AS v"))
      txn.commit(txn.protocol +: files, DeltaOperations.SetTableProperties(props))
      val actions = source.getChanges(2L, failOnDataLoss = true).next()._2
      actions.exists(_.isInstanceOf[Metadata]) shouldBe true
      actions.exists(_.isInstanceOf[Protocol]) shouldBe true
      Seq("log", "cdf").foreach { mode =>
        val changes = plan(table, 0, 2, mode, skip = true)
        changes.maintenance shouldBe Vector(1L -> 1L)
        changes.accepted shouldBe Vector(2L -> 2L)
        assertChanges(changes, "(1,'visible','insert',2L)")
      }
      spark.sql(s"ALTER TABLE $table SET TBLPROPERTIES ('delta.enableChangeDataFeed' = 'false')")
      spark.sql(s"ALTER TABLE $table SET TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')")
      intercept[IllegalArgumentException](plan(table, 2, 4, "cdf", skip = true)).getMessage should include("metadata")
    }

    it("keeps read-neutral property commits as maintenance and names each read-contract change") {
      val table  = create("neutral", cdf = true)
      val source = log(table)
      // OSS Delta rejects unknown delta.* keys in SQL; Fabric commits them as plain table properties.
      def configure(properties: (String, String)*): Unit = {
        val txn = source.startTransaction(None, None)
        txn.updateMetadata(txn.metadata.copy(configuration = txn.metadata.configuration ++ properties))
        txn.commit(Nil, DeltaOperations.SetTableProperties(properties.toMap))
        ()
      }
      spark.sql(s"INSERT INTO $table VALUES (1,'old')")
      spark.sql(
        s"""ALTER TABLE $table SET TBLPROPERTIES ('delta.deletedFileRetentionDuration'='interval 30 days',
                   |'delta.logRetentionDuration'='interval 60 days', 'delta.autoOptimize.optimizeWrite'='true')""".stripMargin
      )
      configure(
        "delta.targetFileSize"          -> "128m",
        "delta.targetFileSize.adaptive" -> "256m",
        "delta.parquet.vorder.enabled"  -> "true"
      )
      // Fabric's adaptive OPTIMIZE: a dataChange=false rewrite that records new file settings in the same commit.
      val compacted = source.update()
      val optimize  = source.startTransaction(None, None)
      optimize.updateMetadata(
        compacted.metadata.copy(configuration =
          compacted.metadata.configuration ++
            Map("delta.targetFileSize.adaptive" -> "512m", "delta.parquet.vorder.enabled" -> "false")
        )
      )
      val rewritten = optimize
        .writeFiles(
          spark.read.format("delta").option("versionAsOf", compacted.version).load(source.dataPath.toString).coalesce(1)
        )
        .collect { case f: AddFile => f.copy(dataChange = false) }
      optimize.commit(
        compacted.allFiles.collect().toList.map(_.removeWithTimestamp(dataChange = false)) ++ rewritten,
        DeltaOperations.Optimize(Nil, auto = false)
      )
      spark.sql(s"UPDATE $table SET v = 'new' WHERE id = 1")
      val logChanges = plan(table, 1, 5)
      val cdfChanges = plan(table, 1, 5, "cdf")
      Seq(logChanges, cdfChanges).foreach { changes =>
        changes.maintenance shouldBe Vector(2L -> 4L)
        changes.accepted shouldBe Vector(5L -> 5L)
        changes.beforeImageVersion shouldBe 4L
      }
      assertChanges(logChanges, "(1,'old','delete',5L),(1,'new','insert',5L)")
      configure("delta.checkpointInterval" -> "3")
      assertChanges(cdfChanges, "(1,'old','update_preimage',5L),(1,'new','update_postimage',5L)")
      spark.sql(s"ALTER TABLE $table ADD COLUMNS (extra INT)")
      val later = intercept[IllegalArgumentException](cdfChanges.read(spark)).getMessage
      later should include("Delta metadata changed at version 7")
      later should include("schema: added `extra`")

      val mapped = create("mapped")
      spark.sql(s"INSERT INTO $mapped VALUES (1,'kept')")
      spark.sql(s"""ALTER TABLE $mapped SET TBLPROPERTIES ('delta.columnMapping.mode'='name',
                   |'delta.minReaderVersion'='2', 'delta.minWriterVersion'='5')""".stripMargin)
      val changes = plan(mapped, 1, 2)
      changes.accepted shouldBe empty
      changes.maintenance shouldBe Vector(2L -> 2L)
      changes.read(spark).isEmpty shouldBe true
      spark.sql(s"INSERT INTO $mapped VALUES (2,'new'),(2,'new')")
      assertChanges(plan(mapped, 1, 3), "(2,'new','insert',3L),(2,'new','insert',3L)")
    }

    it("ignores compaction, records both full replacements including an empty one, and reads only the pinned tail") {
      val table = create("resets")
      spark.sql(s"INSERT INTO $table VALUES (1,'old')")
      spark.sql(s"INSERT INTO $table VALUES (2,'old')")
      spark.sql(s"OPTIMIZE $table")
      spark.sql(s"INSERT OVERWRITE TABLE $table VALUES (3,'reset')")
      spark.sql(s"INSERT INTO $table VALUES (4,'superseded')")
      spark.sql(s"INSERT OVERWRITE TABLE $table SELECT 5, 'empty' WHERE false")
      spark.sql(s"INSERT INTO $table VALUES (6,'tail')")
      val changes = plan(table, 1, 7, skip = true)
      spark.sql(s"INSERT INTO $table VALUES (7,'future')")
      changes.maintenance shouldBe Vector(3L -> 3L)
      changes.beforeImageVersion shouldBe 1L
      val beforeAppend = plan(table, 1, 3)
      beforeAppend.retiresOriginalFiles shouldBe true
      beforeAppend.compactedBeforeImage shouldBe false
      val afterAppend = plan(table, 2, 7)
      afterAppend.beforeImageVersion shouldBe 3L
      afterAppend.compactedBeforeImage shouldBe true
      changes.overwrites.map(_.version) shouldBe Vector(4L, 6L)
      changes.overwrites.foreach(o => o.removedFiles shouldBe o.previousFiles)
      changes.accepted shouldBe Vector(2L -> 2L, 5L -> 5L, 7L -> 7L)
      assertChanges(changes, "(6,'tail','insert',7L)")
    }

    it("reads only the new-partition overwrites as appends in both feeds") {
      val table = create("new_partition", cdf = true, partitioned = true)
      spark.sql(s"INSERT INTO $table VALUES (1,'kept')")
      spark.sql("SELECT 2 AS id, 'dynamic' AS v").writeTo(table).overwritePartitions()
      spark.sql(s"INSERT OVERWRITE TABLE $table PARTITION (id = 3) SELECT 'static'")
      spark.sql(s"INSERT OVERWRITE TABLE $table PARTITION (id = 1) SELECT 'ignored'")
      Seq("log", "cdf").foreach { mode =>
        val changes = plan(table, 1, 4, mode, skip = true)
        changes.accepted shouldBe Vector(2L -> 3L)
        changes.skipped shouldBe Vector(4L -> 4L)
        changes.overwrites shouldBe empty
        assertChanges(changes, "(2,'dynamic','insert',2L),(3,'static','insert',3L)")
      }
    }

    it("does not reset on dynamic or predicate replacement, a one-partition UPDATE, or a last-partition DELETE") {
      val table = create("scoped", partitioned = true)
      spark.sql(s"INSERT INTO $table VALUES (1,'first'),(2,'second')")
      val path = log(table).dataPath.toString
      spark
        .sql("SELECT 1 AS id, 'dynamic' AS v")
        .write
        .format("delta")
        .mode("overwrite")
        .option("partitionOverwriteMode", "dynamic")
        .partitionBy("id")
        .save(path)
      spark
        .sql("SELECT 1 AS id, 'selective' AS v")
        .write
        .format("delta")
        .mode("overwrite")
        .option("replaceWhere", "id IN (1,2)")
        .partitionBy("id")
        .save(path)
      spark.sql(s"UPDATE $table SET v = 'changed' WHERE id = 1")
      spark.sql(s"DELETE FROM $table WHERE id = 1")
      val changes = plan(table, 1, 5, skip = true)
      changes.skipped shouldBe Vector(2L -> 5L)
      changes.overwrites shouldBe empty
      val rows = changes.read(spark)
      rows.isEmpty shouldBe true
      rows.schema("_change_type").dataType shouldBe StringType
      rows.schema("_commit_version").dataType shouldBe LongType
      rows.schema("_commit_timestamp").dataType shouldBe TimestampType
    }

    it("distinguishes a partitioned reload from partial and tagged dynamic writes in both feeds") {
      val table = create("reload", cdf = true, partitioned = true)
      spark.sql(s"INSERT INTO $table VALUES (1,'old'),(2,'kept')")
      val writer = spark.newSession()
      writer.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
      writer.sql(s"INSERT OVERWRITE TABLE $table VALUES (1,'partial')")
      writer.sql(s"INSERT OVERWRITE TABLE $table VALUES (1,'new'),(2,'new')")
      val info = log(table).getChanges(3L, failOnDataLoss = true).next()._2.collectFirst { case c: CommitInfo => c }.get
      val tagged = info.operationParameters.get("isDynamicPartitionOverwrite").contains("true")
      tagged shouldBe (io.delta.VERSION == "4.2.0")
      spark.sql(s"INSERT INTO $table VALUES (3,'tail'),(3,'tail')")
      spark.sql(s"INSERT OVERWRITE TABLE $table SELECT 1, 'empty' WHERE false")
      spark.sql(s"INSERT INTO $table VALUES (4,'staged')")
      Seq("log", "cdf").foreach { mode =>
        val partial = plan(table, 1, 2, mode, skip = true)
        partial.skipped shouldBe Vector(2L -> 2L)
        partial.overwrites shouldBe empty
        assertChanges(plan(table, 1, 2, mode), "(1,'old','delete',2L),(1,'partial','insert',2L)")
        val exact = plan(table, 2, 4, mode)
        val tail  = "(3,'tail','insert',4L),(3,'tail','insert',4L)"
        if (tagged) {
          exact.overwrites shouldBe empty
          val removed = "(1,'partial','delete',3L),(2,'kept','delete',3L)"
          assertChanges(exact, s"$removed,(1,'new','insert',3L),(2,'new','insert',3L),$tail")
          val skipped = plan(table, 2, 4, mode, skip = true)
          skipped.skipped shouldBe Vector(3L -> 3L)
          skipped.overwrites shouldBe empty
          assertChanges(skipped, tail)
        } else {
          exact.overwrites.map(_.version) shouldBe Vector(3L)
          assertChanges(exact, tail)
          intercept[IllegalArgumentException](plan(table, 2, 4, mode, skip = true)).getMessage should include(
            "Ambiguous partitioned Delta overwrite"
          )
        }
        val staged = plan(table, 4, 6, mode, skip = true)
        staged.overwrites.map(_.version) shouldBe Vector(5L)
        assertChanges(staged, "(4,'staged','insert',6L)")
      }
    }

    it("requires evidence from the committing writer for a skipping partitioned reload") {
      val table = create("reload_writer", partitioned = true)
      spark.sql(s"INSERT INTO $table VALUES (1,'old')")
      val source = log(table)
      def replace(engine: String, scope: String = ""): Long = {
        val snapshot = source.update()
        val version  = snapshot.version + 1L
        val old      = snapshot.allFiles.collect().map(_.remove.json)
        val files    = source.startTransaction(None, None).writeFiles(spark.sql(s"SELECT 1 AS id, '$version' AS v"))
        val params   = s"""{"mode":"Overwrite","partitionBy":"[]"$scope}"""
        val info     = s"""{"commitInfo":{"operation":"WRITE","operationParameters":$params$engine}}"""
        val path     = new Path(source.logPath, f"$version%020d.json")
        val actions  = Iterator(info) ++ old.iterator ++ files.iterator.map(_.json)
        source.store.write(path, actions, false, source.newDeltaHadoopConf())
        version
      }
      def writer(v: String): String = s""", "engineInfo":"Apache-Spark/4.1.0 Delta-Lake/$v""""
      Seq("", writer("3.2.0"), writer("4.1.0"), writer("4.2.0-vendor"), writer("4.2.1")).foreach { engine =>
        val v = replace(engine)
        intercept[IllegalArgumentException](plan(table, v - 1, v, skip = true)).getMessage should include(
          "Ambiguous partitioned Delta overwrite"
        )
        plan(table, v - 1, v).overwrites.map(_.version) shouldBe Vector(v)
      }
      val static = replace("", """, "partitionOverwriteMode":"static"""")
      plan(table, static - 1, static, skip = true).overwrites.map(_.version) shouldBe Vector(static)
      val dynamic = replace(writer("4.2.0"), """, "isDynamicPartitionOverwrite":true""")
      plan(table, dynamic - 1, dynamic, skip = true).skipped shouldBe Vector(dynamic -> dynamic)
      val known = replace(writer("4.2.0"))
      plan(table, known - 1, known, skip = true).overwrites.map(_.version) shouldBe Vector(known)
      remove(table, source.update().allFiles.collect().head.path)
      intercept[FileNotFoundException](plan(table, known - 1, known, skip = true))
    }

    it("keeps exact signed managed overwrites despite the skip option and a recompute tag") {
      val table = create("managed", cdf = true)
      spark.sql(s"INSERT INTO $table VALUES (1,'old')")
      spark
        .sql("SELECT 2 AS id, 'new' AS v")
        .write
        .format("delta")
        .mode("overwrite")
        .option("userMetadata", DeltaCommitClassifier.FullRecomputeCdfCommit)
        .save(log(table).dataPath.toString)
      Seq("log", "cdf").foreach { mode =>
        val changes = plan(table, 1, 2, mode, skip = true, managed = true)
        changes.overwrites shouldBe empty
        changes.skipped shouldBe empty
        assertChanges(changes, "(1,'old','delete',2L),(2,'new','insert',2L)")
        plan(table, 1, 2, mode, skip = true, managed = false).overwrites.map(_.version) shouldBe Vector(2L)
      }
    }

    it("does not open an untouched partition while computing an exact correction") {
      val table = create("bounded", partitioned = true)
      spark.sql(s"INSERT INTO $table VALUES (1,'old'),(2,'untouched')")
      spark.sql(s"UPDATE $table SET v = 'new' WHERE id = 1")
      val untouched = log(table)
        .getChanges(1L, failOnDataLoss = true)
        .next()
        ._2
        .collectFirst {
          case f: AddFile if f.partitionValues.get("id").contains("2") => f.path
        }
        .get
      remove(table, untouched)
      assertChanges(plan(table, 1, 2), "(1,'old','delete',2L),(1,'new','insert',2L)")
    }

    it("never opens skipped CDC files or tolerates missing accepted CDC or data files") {
      val table = create("vacuum", cdf = true)
      spark.sql(s"INSERT INTO $table VALUES (1,'old')")
      spark.sql(s"UPDATE $table SET v = 'new'")
      spark.sql(s"INSERT INTO $table VALUES (2,'accepted')")
      val commits = log(table).getChanges(2L, failOnDataLoss = true).toMap
      remove(table, commits(2L).collectFirst { case f: AddCDCFile => f.path }.get)
      assertChanges(plan(table, 1, 3, "cdf", skip = true), "(2,'accepted','insert',3L)")
      intercept[FileNotFoundException](plan(table, 1, 3, "cdf"))
      remove(table, commits(3L).collectFirst { case f: AddFile => f.path }.get)
      intercept[FileNotFoundException](plan(table, 1, 3, "log", skip = true))
      intercept[FileNotFoundException](plan(table, 1, 3, "cdf", skip = true))
    }

    it("fails closed on identity loss, absent CDF, schema drift, and missing commits even when skipping") {
      val table = create("loss")
      spark.sql(s"INSERT INTO $table VALUES (1,'old')")
      val source = log(table)
      intercept[IllegalArgumentException](
        DeltaSourceChanges.plan(source, "wrong", 0L, 1L, "log", skip = true, managed = false)
      )
      intercept[IllegalArgumentException](plan(table, 0, 1, "cdf", skip = true))
      spark.sql(s"ALTER TABLE $table ADD COLUMNS (extra INT)")
      intercept[IllegalArgumentException](plan(table, 0, 2, skip = true)).getMessage should include("metadata")
      remove(table, "_delta_log/00000000000000000001.json")
      val error = intercept[Exception](plan(table, 0, 1, skip = true))
      error.getMessage.toLowerCase(java.util.Locale.ROOT) should (include("contiguous") or include(
        "incomplete delta log"
      ))
    }

    it("classifies no-mode writes and untimed deletes by file effects, not writer spelling or partition age") {
      val table  = create("external")
      val source = log(table)
      def publish(version: Int, operation: String, actions: String*): Unit = {
        val info = s"""{"commitInfo":{"operation":"$operation"}}"""
        val path = new Path(source.logPath, f"$version%020d.json")
        source.store.write(path, Iterator(info) ++ actions.iterator, false, source.newDeltaHadoopConf())
        source.update().version shouldBe version.toLong
      }
      def file(id: Int) = source
        .startTransaction(None, None)
        .writeFiles(spark.sql(s"SELECT $id AS id, 'external' AS v"))
        .collectFirst { case a: AddFile => a }
        .get
      val first = file(1)
      publish(1, "Write", first.json)
      publish(2, "Delete", first.remove.json)
      publish(3, "VacuumStart")
      publish(4, "VacuumEnd")
      val second = file(2)
      publish(5, "wRiTe", second.json)
      val changes = plan(table, 0, 5, skip = true)
      changes.skipped shouldBe Vector(2L -> 2L)
      changes.maintenance shouldBe Vector(3L -> 4L)
      plan(table, 2, 5).beforeImageVersion shouldBe 2L
      assertChanges(changes, "(1,'external','insert',1L),(2,'external','insert',5L)")
      assertChanges(plan(table, 1, 2), "(1,'external','delete',2L)")
      publish(6, "Write", second.remove.json, file(3).json)
      assertChanges(plan(table, 5, 6), "(2,'external','delete',6L),(3,'external','insert',6L)")
      val restart = plan(table, 5, 6, skip = true)
      restart.overwrites.map(_.version) shouldBe Vector(6L)
      restart.read(spark).isEmpty shouldBe true
      val unclassified = intercept[IllegalStateException](plan(table, 5, 6, skip = true, managed = true))
      unclassified.getMessage should include("Cannot classify")
    }

    it("reads change ranges written before a column-mapped rename or add with their own schema (#320)") {
      val table = "dsc_mapped_ranges"
      spark.sql(s"""CREATE TABLE $table (id INT, note STRING) USING DELTA
                   |TBLPROPERTIES ('delta.enableChangeDataFeed'='true', 'delta.columnMapping.mode'='name',
                   |'delta.minReaderVersion'='2', 'delta.minWriterVersion'='5')""".stripMargin)
      spark.sql(s"INSERT INTO $table VALUES (1, 'a')")
      spark.sql(s"INSERT INTO $table VALUES (2, 'b')")
      spark.sql(s"UPDATE $table SET note = 'b2' WHERE id = 2")
      spark.sql(s"ALTER TABLE $table RENAME COLUMN note TO memo")
      spark.sql(s"ALTER TABLE $table ADD COLUMNS (extra INT)")
      spark.sql(s"INSERT INTO $table VALUES (3, 'c', 7)")
      val source = log(table)
      val changes = DeltaSourceChanges.plan(
        source,
        source.update().metadata.id,
        1,
        6,
        "cdf",
        skip = false,
        managed = false,
        readColumns = Some(Set("id"))
      )
      val expected = spark.sql(
        """SELECT * FROM VALUES (2, 'b', CAST(NULL AS INT), 'insert', 2L), (2, 'b', NULL, 'update_preimage', 3L),
          |(2, 'b2', NULL, 'update_postimage', 3L), (3, 'c', 7, 'insert', 6L) AS c(id, memo, extra, kind, ver)""".stripMargin
      )
      Seq(false, true).foreach { byteExact =>
        val rows = changes.read(spark, byteExact).selectExpr("id", "memo", "extra", "_change_type", "_commit_version")
        withClue(s"byteExact=$byteExact: ")(assertBag(rows, expected))
      }
    }
  }
}
