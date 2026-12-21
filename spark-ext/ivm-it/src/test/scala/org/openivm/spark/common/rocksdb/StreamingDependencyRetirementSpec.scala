package org.openivm.spark.common.rocksdb

import java.io.{File, IOException}
import java.util.concurrent.atomic.AtomicInteger
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{FeatureGate, MvCatalog, StreamingDependencyCatalog}
import org.openivm.spark.commands.CommandConcurrencyInjection
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.streaming.{StreamingDependencyWitness, StreamingTableMetadata}

class StreamingDependencyRetirementSpec extends StreamingDependencySpecBase("streaming-dependency-retirement") {
  private def parent(name: String): String = {
    sql(s"CREATE TABLE ${name}_src USING DELTA AS SELECT 1 AS id")
    runStream(s"CREATE STREAMING TABLE $name AS SELECT id FROM STREAM ${name}_src")
    s"CREATE STREAMING TABLE $name OPTIONS ('onQueryChange'='rebuild') AS SELECT id + 10 AS id FROM STREAM ${name}_src"
  }

  private def failRetirement(statement: String, index: Int = 1): Unit = {
    val calls = new AtomicInteger()
    val error = new IOException("injected marker deletion failure")
    StreamingDependencyWitness.setBeforeMarkerRetirementHookForTesting(() =>
      if (calls.incrementAndGet() == index) throw error
    )
    try {
      val failure = intercept[Exception](sql(statement).collect())
      Iterator.iterate[Throwable](failure)(_.getCause).takeWhile(_ != null).toList should contain(error)
    } finally StreamingDependencyWitness.setBeforeMarkerRetirementHookForTesting(null)
  }

  Seq("drop", "rebuild").foreach { operation =>
    it(s"finishes marker retirement before CREATE replaces a restored $operation row") {
      val p = s"srt_${operation}_p"
      val c = s"srt_${operation}_c"
      parent(p)
      val create = s"CREATE STREAMING TABLE $c AS SELECT id FROM STREAM $p"
      val rebuild =
        s"CREATE STREAMING TABLE $c OPTIONS ('onQueryChange'='rebuild') AS SELECT id + 1 AS id FROM STREAM $p"
      runStream(create)
      val old = target(c)
      failRetirement(if (operation == "drop") s"DROP STREAMING TABLE $c" else rebuild)
      spark.catalog.tableExists(c) shouldBe false
      restore()
      StreamingDependencyCatalog.lookup(spark, old.identity).map(_.deltaTableId) shouldBe Some(old.deltaTableId)
      runStream(if (operation == "drop") create else rebuild)
      target(c).deltaTableId should not be old.deltaTableId
      restore()
      sql(s"DROP STREAMING TABLE $p").collect()
      spark.catalog.tableExists(c) shouldBe false
    }
  }

  it("replays partial retirement without losing an independent child of a surviving co-parent") {
    val rebuild = parent("srt_partial_p")
    parent("srt_partial_q")
    runStream(
      "CREATE STREAMING TABLE srt_partial_c AS SELECT id FROM STREAM srt_partial_p " +
        "UNION ALL SELECT id FROM STREAM srt_partial_q"
    )
    runStream("CREATE STREAMING TABLE srt_partial_d AS SELECT id FROM STREAM srt_partial_q")
    val independent = target("srt_partial_d")
    failPublication(rebuild)
    failRetirement(rebuild, 2)
    spark.catalog.tableExists("srt_partial_c") shouldBe false
    restore()
    runStream(rebuild)
    assertMvCorrect("srt_partial_p", "SELECT 11 AS id")
    target("srt_partial_d") shouldBe independent
    sql("DROP STREAMING TABLE srt_partial_q").collect()
    spark.catalog.tableExists("srt_partial_d") shouldBe false
  }

  it("does not infer retirement from a missing marker while a journaled child is still live") {
    val rebuild = parent("srt_unproven_p")
    runStream("CREATE STREAMING TABLE srt_unproven_c AS SELECT id FROM STREAM srt_unproven_p")
    val p        = target("srt_unproven_p")
    val c        = target("srt_unproven_c")
    val manifest = StreamingTableMetadata.readManifest(spark, c)
    failPublication(rebuild)
    val dir    = new Path(p.dataPath, "_openivm-streaming-children-v1")
    val fs     = dir.getFileSystem(spark.sessionState.newHadoopConf())
    val marker = fs.listStatus(dir).map(_.getPath).find(_.getName.startsWith("child-")).get
    val saved  = new Path(p.dataPath, "_saved_child")
    fs.rename(marker, saved) shouldBe true
    restore()
    intercept[AnalysisException](sql(rebuild).collect()).getMessage should include("Incomplete streaming dependencies")
    target("srt_unproven_c") shouldBe c
    intercept[AnalysisException](sql("DROP STREAMING TABLE srt_unproven_c").collect())
    StreamingTableMetadata.readManifest(spark, c) shouldBe manifest
    fs.rename(saved, marker) shouldBe true
    runStream(rebuild)
    spark.catalog.tableExists("srt_unproven_c") shouldBe false
  }

  Seq("srt_qual.m", "srt_bare_m").foreach { view =>
    it(s"allows DROP of $view to finish a proven retirement after physical deletion") {
      val p = view.replace('.', '_') + "_p"
      parent(p)
      if (view.contains(".")) sql("CREATE DATABASE srt_qual")
      sql(s"CREATE MATERIALIZED VIEW $view AS SELECT id FROM default.$p").collect()
      val name = spark.sessionState.sqlParser.parseTableIdentifier(view)
      val drop = s"DROP MATERIALIZED VIEW $view"
      failRetirement(drop)
      spark.catalog.tableExists(view) shouldBe false
      restore()
      MvCatalog.lookup(spark, name) should not be empty
      sql(drop).collect()
      restore()
      MvCatalog.lookup(spark, name) shouldBe empty
      sql(s"DROP STREAMING TABLE $p").collect()
    }
  }

  it("does not mistake an unregistered external child for a retired generation") {
    val rebuild = parent("srt_external_p")
    val path    = new File(warehouseDir, "external-child").toURI
    runStream(
      s"CREATE STREAMING TABLE srt_external_c USING DELTA LOCATION '$path' AS SELECT id FROM STREAM srt_external_p"
    )
    val child = target("srt_external_c")
    val proof = StreamingTableMetadata.definitionPath(child)
    val fs    = proof.getFileSystem(spark.sessionState.newHadoopConf())
    sql("DROP TABLE srt_external_c").collect()
    fs.exists(proof) shouldBe true
    restore()
    intercept[AnalysisException](sql("DROP STREAMING TABLE IF EXISTS srt_external_c").collect())
    val saved = new Path(proof.getParent, "saved")
    fs.rename(proof, saved) shouldBe true
    intercept[AnalysisException](sql(rebuild).collect())
    fs.exists(saved) shouldBe true
    StreamingDependencyCatalog.lookup(spark, child.identity).map(_.deltaTableId) shouldBe Some(child.deltaTableId)
  }

  it("rejects a replacement occupying the retired child's path without touching either generation") {
    parent("srt_foreign_p")
    val create = "CREATE STREAMING TABLE srt_foreign_c AS SELECT id FROM STREAM srt_foreign_p"
    runStream(create)
    val old = target("srt_foreign_c")
    failRetirement("DROP STREAMING TABLE srt_foreign_c")
    sql(s"CREATE TABLE srt_foreign_other USING DELTA LOCATION '${old.dataPath}' AS SELECT 9 AS id").collect()
    restore()
    Seq("DROP STREAMING TABLE IF EXISTS srt_foreign_c", create).foreach { statement =>
      intercept[AnalysisException](sql(statement).collect())
      StreamingDependencyCatalog.lookup(spark, old.identity).map(_.deltaTableId) shouldBe Some(old.deltaTableId)
      assertMvCorrect("srt_foreign_other", "SELECT 9 AS id")
    }
  }

  it("requires a live generation's incoming edges even if an older restored catalog has a reset journal") {
    parent("srt_lost_p")
    val create = "CREATE STREAMING TABLE srt_lost_c AS SELECT id FROM STREAM srt_lost_p"
    loseAsyncPublications(runStream(create))
    val old = target("srt_lost_c")
    val rebuild =
      "CREATE STREAMING TABLE srt_lost_c OPTIONS ('onQueryChange'='rebuild') AS SELECT id + 1 AS id FROM STREAM srt_lost_p"
    failPublication(rebuild)
    restore()
    StreamingDependencyCatalog.lookup(spark, old.identity) shouldBe empty
    intercept[AnalysisException](sql(rebuild).collect()).getMessage should include("Missing streaming dependencies")
    target("srt_lost_c") shouldBe old
    assertMvCorrect("srt_lost_c", "SELECT 1 AS id")
  }

  it("retains the qualified MV retirement proof until the replacement is durable in async mode") {
    val rebuild = parent("srt_async_p")
    sql("CREATE DATABASE srt_async")
    sql("CREATE MATERIALIZED VIEW srt_async.m AS SELECT id FROM default.srt_async_p").collect()
    val name = TableIdentifier("m", Some("srt_async"))
    val old  = target("srt_async_p")
    spark.conf.set(FeatureGate.StateSyncAsyncEnabledKey, "true")
    try {
      failPublication(rebuild, onCommit = 2)
      StreamingTableMetadata.pendingResetIntent(spark, old.identity).get.upstreamDropped shouldBe true
      restore()
      MvCatalog.lookup(spark, name) should not be empty
      runStream(rebuild)
      StreamingTableMetadata.pendingResetIntent(spark, old.identity) shouldBe empty
      restore()
      MvCatalog.lookup(spark, name) shouldBe empty
      assertMvCorrect("srt_async_p", "SELECT 11 AS id")
    } finally spark.conf.set(FeatureGate.StateSyncAsyncEnabledKey, "false")
  }
}

class StreamingRetiredSubtreeSpec extends StreamingDependencySpecBase("streaming-retired-subtree") {
  Seq("stream", "mv").foreach { kind =>
    it(s"requires proof for each restored $kind leaf under a retired materialized parent") {
      val db = s"subtree_$kind"
      val p  = s"${db}_p"
      sql(s"CREATE DATABASE $db")
      sql(s"CREATE TABLE ${p}_src USING DELTA AS SELECT 1 AS id")
      runStream(s"CREATE STREAMING TABLE $p AS SELECT id FROM STREAM ${p}_src")
      sql(s"CREATE MATERIALIZED VIEW $db.m AS SELECT id FROM default.$p").collect()
      val leaf = s"$db.n"
      val identity = if (kind == "stream") {
        runStream(s"CREATE STREAMING TABLE $leaf AS SELECT id FROM STREAM $db.m")
        StreamingTableMetadata.canonicalIdentity(spark, Seq(db, "n"))
      } else {
        sql(s"CREATE MATERIALIZED VIEW $leaf AS SELECT id FROM $db.m").collect()
        StreamingDependencyCatalog.materializedIdentity(leaf)
      }
      val drop = s"DROP MATERIALIZED VIEW $db.m"
      // A streaming leaf first commits the pre-move snapshot; fail the publication after the DROP.
      failPublication(drop, onCommit = if (kind == "stream") 2 else 1)
      spark.catalog.tableExists(leaf) shouldBe false
      spark.catalog.tableExists(s"$db.m") shouldBe false
      restore()
      val index = StreamingTableMetadata.resetIndexPath(spark, identity)
      val proof = new Path(index.getParent, s"retire-${index.getName}")
      val fs    = proof.getFileSystem(spark.sessionState.newHadoopConf())
      val saved = new Path(index.getParent, s"saved-${index.getName}")
      fs.rename(proof, saved) shouldBe true
      val retry = if (kind == "stream") s"DROP STREAMING TABLE $p" else drop
      intercept[AnalysisException](sql(retry).collect())
      MvCatalog.lookupStored(spark, TableIdentifier("m", Some(db))) should not be empty
      fs.rename(saved, proof) shouldBe true
      sql(retry).collect()
      restore()
      MvCatalog.lookupStored(spark, TableIdentifier("m", Some(db))) shouldBe empty
      if (kind == "stream") StreamingDependencyCatalog.lookup(spark, identity) shouldBe empty
      else {
        MvCatalog.lookupStored(spark, TableIdentifier("n", Some(db))) shouldBe empty
        sql(s"DROP STREAMING TABLE $p").collect()
      }
      spark.catalog.tableExists(p) shouldBe false
    }

    it(s"does not bind a replacement co-parent to a retired $kind child during reset replay") {
      val p = s"subtree_${kind}_left"
      val q = s"subtree_${kind}_right"
      val c = s"subtree_${kind}_a"
      val z = s"subtree_${kind}_z"
      sql(s"CREATE TABLE ${p}_src USING DELTA AS SELECT 1 AS id")
      Seq(p, q).foreach(name => runStream(s"CREATE STREAMING TABLE $name AS SELECT id FROM STREAM ${p}_src"))
      if (kind == "stream") {
        runStream(s"CREATE STREAMING TABLE $c AS SELECT id FROM STREAM $p UNION ALL SELECT id FROM STREAM $q")
        runStream(s"CREATE STREAMING TABLE $z AS SELECT id FROM STREAM $p")
      } else {
        sql(s"CREATE MATERIALIZED VIEW $c AS SELECT id FROM $p UNION ALL SELECT id FROM $q").collect()
        sql(s"CREATE MATERIALIZED VIEW $z AS SELECT id FROM $p").collect()
      }
      def rebuild(name: String, increment: Int): String =
        s"CREATE STREAMING TABLE $name OPTIONS ('onQueryChange'='rebuild') AS SELECT id + $increment AS id FROM STREAM ${p}_src"
      val failure = new IOException("interrupted shared retirement")
      val journal = StreamingTableMetadata.resetIntentPath(spark, target(p))
      val calls   = new AtomicInteger()
      if (kind == "stream")
        StreamingTableMetadata.setBeforeReplaceHookForTesting(path => if (path == journal) throw failure)
      else
        StreamingDependencyWitness.setBeforeMarkerRetirementHookForTesting(() =>
          if (calls.incrementAndGet() == 3) throw failure
        )
      try {
        val thrown = intercept[Exception](sql(rebuild(p, 10)).collect())
        Iterator.iterate[Throwable](thrown)(_.getCause).takeWhile(_ != null).toList should contain(failure)
      } finally {
        StreamingTableMetadata.setBeforeReplaceHookForTesting(_ => ())
        StreamingDependencyWitness.setBeforeMarkerRetirementHookForTesting(null)
      }
      spark.catalog.tableExists(c) shouldBe false
      val plan = StreamingTableMetadata.pendingResetIntent(spark, target(p)).get
      plan.completedDescendantIdentities.size shouldBe (if (kind == "stream") 0 else 1)
      val oldQ = target(q)
      runStream(rebuild(q, 20))
      val replacement = target(q)
      replacement.dataPath shouldBe oldQ.dataPath
      replacement.deltaTableId should not be oldQ.deltaTableId
      runStream(rebuild(p, 10))
      target(q) shouldBe replacement
      assertMvCorrect(q, "SELECT 21 AS id")
      assertMvCorrect(p, "SELECT 11 AS id")
      spark.catalog.tableExists(z) shouldBe false
    }
  }
}

class StreamingDropReplaySpec extends StreamingDependencySpecBase("streaming-drop-replay") {
  private def parent(name: String): Unit = {
    sql(s"CREATE TABLE ${name}_src USING DELTA AS SELECT 1 AS id")
    runStream(s"CREATE STREAMING TABLE $name AS SELECT id FROM STREAM ${name}_src")
  }

  it("retains the original row until the first upstream drop journal update succeeds") {
    parent("sdp_index_p")
    runStream("CREATE STREAMING TABLE sdp_index_c AS SELECT id FROM STREAM sdp_index_p")
    val before  = target("sdp_index_c")
    val journal = StreamingTableMetadata.resetIntentPath(spark, before)
    val rebuild = "CREATE STREAMING TABLE sdp_index_c OPTIONS ('onQueryChange'='rebuild') " +
      "AS SELECT id + 1 AS id FROM STREAM sdp_index_p"
    val error = new IOException("interrupted journal replacement")
    StreamingTableMetadata.setBeforeReplaceHookForTesting(path => if (path == journal) throw error)
    try {
      val thrown = intercept[Exception](sql(rebuild).collect())
      Iterator.iterate[Throwable](thrown)(_.getCause).takeWhile(_ != null).toList should contain(error)
    } finally StreamingTableMetadata.setBeforeReplaceHookForTesting(_ => ())
    spark.catalog.tableExists("sdp_index_c") shouldBe false
    StreamingTableMetadata.pendingResetIntent(spark, before.identity).get.upstreamDropped shouldBe false
    StreamingDependencyCatalog.lookup(spark, before.identity).get.deltaTableId shouldBe before.deltaTableId
    runStream(rebuild)
    assertMvCorrect("sdp_index_c", "SELECT 2 AS id")
    sql("DROP STREAMING TABLE sdp_index_p").collect()
  }

  Seq("stream", "mv").foreach { kind =>
    it(s"preflights a $kind root and its surviving co-parent before stopping any descendant") {
      val p = s"sdp_${kind}_left"
      val q = s"sdp_${kind}_right"
      val c = s"sdp_${kind}_middle"
      val d = s"sdp_${kind}_leaf"
      parent(p)
      parent(q)
      if (kind == "stream")
        runStream(s"CREATE STREAMING TABLE $c AS SELECT id FROM STREAM $p UNION ALL SELECT id FROM STREAM $q")
      else sql(s"CREATE MATERIALIZED VIEW $c AS SELECT id FROM $p UNION ALL SELECT id FROM $q").collect()
      val id     = sql(s"CREATE STREAMING TABLE $d AS SELECT id FROM STREAM $c").head().getAs[String]("query_id")
      val writer = spark.streams.get(id)
      val leaf   = target(d)
      val dir    = new Path(target(q).dataPath, "_openivm-streaming-children-v1")
      val fs     = dir.getFileSystem(spark.sessionState.newHadoopConf())
      val marker = fs.listStatus(dir).map(_.getPath).find(_.getName.startsWith("child-")).get
      val saved  = new Path(dir.getParent, "_saved_child")
      val rebuild =
        s"CREATE STREAMING TABLE $c OPTIONS ('onQueryChange'='rebuild') AS SELECT id + 1 AS id FROM STREAM $p"
      try {
        writer.processAllAvailable()
        fs.rename(marker, saved) shouldBe true
        val direct =
          if (kind == "stream") Seq(s"DROP STREAMING TABLE $c", rebuild) else Seq(s"DROP MATERIALIZED VIEW $c")
        (direct ++ Seq(
          s"DROP STREAMING TABLE $p",
          s"CREATE STREAMING TABLE $p OPTIONS ('onQueryChange'='rebuild') AS SELECT id + 1 AS id FROM STREAM ${p}_src"
        )).foreach { statement =>
          intercept[AnalysisException](sql(statement).collect()).getMessage should include("Missing child marker")
          writer.isActive shouldBe true
          target(d) shouldBe leaf
        }
        fs.rename(saved, marker) shouldBe true
        if (kind == "stream") {
          failPublication(rebuild)
          fs.rename(marker, saved) shouldBe true
          intercept[AnalysisException](sql(rebuild).collect()).getMessage should include("Missing child marker")
          target(d) shouldBe leaf
        }
        assertMvCorrect(d, "SELECT 1 AS id UNION ALL SELECT 1 AS id")
      } finally writer.stop()
    }

    it(s"replays a two-parent $kind retirement during ordinary DROP") {
      val p = s"sdp_${kind}_p"
      val q = s"sdp_${kind}_q"
      val c = s"sdp_${kind}_c"
      parent(p)
      parent(q)
      if (kind == "stream")
        runStream(s"CREATE STREAMING TABLE $c AS SELECT id FROM STREAM $p UNION ALL SELECT id FROM STREAM $q")
      else sql(s"CREATE MATERIALIZED VIEW $c AS SELECT id FROM $p UNION ALL SELECT id FROM $q").collect()
      val drop  = s"DROP STREAMING TABLE $p"
      val calls = new AtomicInteger()
      val error = new IOException("failed to retire the second marker")
      StreamingDependencyWitness.setBeforeMarkerRetirementHookForTesting(() =>
        if (calls.incrementAndGet() == 2) throw error
      )
      try {
        val failure = intercept[Exception](sql(drop).collect())
        Iterator.iterate[Throwable](failure)(_.getCause).takeWhile(_ != null).toList should contain(error)
      } finally StreamingDependencyWitness.setBeforeMarkerRetirementHookForTesting(null)
      spark.catalog.tableExists(c) shouldBe false
      restore()
      sql(drop).collect()
      spark.catalog.tableExists(p) shouldBe false
      assertMvCorrect(q, "SELECT 1 AS id")
      sql(s"DROP STREAMING TABLE $q").collect()
    }
  }

  Seq("staged", "manifested").foreach { phase =>
    it(s"publishes retirement before a $phase CREATE can lose its snapshot") {
      val p = s"sdp_${phase}_p"
      val c = s"sdp_${phase}_c"
      parent(p)
      val create = s"CREATE STREAMING TABLE $c AS SELECT id FROM STREAM $p"
      runStream(create)
      val old  = target(c)
      val drop = s"DROP STREAMING TABLE $c"
      if (phase == "staged") {
        val error = new IOException("failed marker cleanup")
        StreamingDependencyWitness.setBeforeMarkerRetirementHookForTesting(() => throw error)
        try intercept[Exception](sql(drop).collect())
        finally StreamingDependencyWitness.setBeforeMarkerRetirementHookForTesting(null)
        StreamingTableMetadata.setAfterTargetBoundHookForTesting(_ => throw error)
        try intercept[Exception](sql(create).collect())
        finally StreamingTableMetadata.setAfterTargetBoundHookForTesting(_ => ())
      } else {
        // Commit 1 is the pre-move snapshot; the lost publication leaves it predating the DROP.
        failPublication(drop, onCommit = 2)
        failPublication(create, onCommit = 2)
      }
      val fresh = target(c)
      fresh.deltaTableId should not be old.deltaTableId
      restore()
      runStream(create)
      target(c) shouldBe fresh
      assertMvCorrect(c, "SELECT 1 AS id")
      sql(s"DROP STREAMING TABLE $p").collect()
      spark.catalog.tableExists(c) shouldBe false
    }
  }
}

class StreamingResumeProofSpec extends StreamingDependencySpecBase("streaming-resume-proof") {
  it("reuses, tunes and resumes a case-insensitive target without accepting a different generation") {
    sql("CREATE TABLE srp_case_src USING DELTA AS SELECT 1 AS id")
    val path = new File(warehouseDir, "case-target").toURI
    def create(name: String, tuning: String = ""): String =
      s"CREATE STREAMING TABLE $name USING DELTA LOCATION '$path' $tuning AS SELECT id FROM STREAM srp_case_src"
    val id     = sql(create("srp_case")).head().getAs[String]("query_id")
    val active = spark.streams.get(id)
    val tuned  = create("SRP_CASE", "OPTIONS ('displayName'='tuned')")
    try {
      active.processAllAvailable()
      val requests = OpenIvmStateSync.synchronousRequestCountForTesting(spark)
      sql(create("SRP_CASE")).head().getAs[String]("run_id") shouldBe active.runId.toString
      OpenIvmStateSync.synchronousRequestCountForTesting(spark) shouldBe requests
      val row = StreamingDependencyCatalog.lookup(spark, target("srp_case").identity).get
      StreamingDependencyCatalog.publish(spark, row.copy(deltaTableId = "foreign"))
      intercept[AnalysisException](sql(tuned).collect()).getMessage should include("unretired")
      active.isActive shouldBe true
      StreamingDependencyCatalog.publish(spark, row)
      sql(tuned).head().getAs[String]("query_id") shouldBe id
      active.isActive shouldBe false
      spark.streams.get(id).runId should not be active.runId
    } finally Option(spark.streams.get(id)).foreach(_.stop())
    restore()
    runStream(create("srp_case", "OPTIONS ('displayName'='tuned')")) shouldBe id
    assertMvCorrect("srp_case", "SELECT 1 AS id")
    sql("DROP STREAMING TABLE SRP_CASE").collect()
  }

  Seq("stream", "mv").foreach { kind =>
    it(s"migrates a compatible definition without certifying a legacy $kind parent") {
      val p = s"srp_${kind}_p"
      val c = s"srp_${kind}_c"
      val d = s"srp_${kind}_lookup"
      sql(s"CREATE TABLE ${p}_src USING DELTA AS SELECT 1 AS id")
      sql(s"CREATE TABLE $d USING DELTA AS SELECT 1 AS id")
      if (kind == "stream") runStream(s"CREATE STREAMING TABLE $p AS SELECT id FROM STREAM ${p}_src")
      else sql(s"CREATE MATERIALIZED VIEW $p AS SELECT id FROM ${p}_src").collect()
      val create = s"CREATE STREAMING TABLE $c AS SELECT a.id FROM STREAM $p a JOIN $d b ON a.id=b.id"
      val id     = runStream(create)
      val old    = StreamingDependencyCatalog.lookup(spark, target(c).identity).get
      val dir    = new Path(old.sources.head.parentPath, "_openivm-streaming-children-v1")
      val fs     = dir.getFileSystem(spark.sessionState.newHadoopConf())
      fs.rename(dir, new Path(dir.getParent, "_old_markers")) shouldBe true
      sql(s"ALTER TABLE $d ADD COLUMNS (unused INT)").collect()
      restore()
      runStream(create) shouldBe id
      val updated = StreamingDependencyCatalog.lookup(spark, old.identity).get
      updated.definitionHash should not be old.definitionHash
      updated.copy(definitionHash = old.definitionHash) shouldBe old
      restore()
      runStream(create) shouldBe id
      fs.exists(dir) shouldBe false
      assertMvCorrect(c, "SELECT 1 AS id")
      intercept[AnalysisException](sql(create.replace(s"TABLE $c ", s"TABLE ${c}_new ")).collect())
      spark.catalog.tableExists(s"${c}_new") shouldBe false
    }
  }
}

class StreamingDependencyBindingSpec extends StreamingDependencySpecBase("streaming-dependency-binding") {
  private def parent(name: String): Unit = {
    sql(s"CREATE TABLE ${name}_src USING DELTA AS SELECT 1 AS id")
    runStream(s"CREATE STREAMING TABLE $name AS SELECT id FROM STREAM ${name}_src")
  }

  it("uses the analyzed qualified stream instead of an unrelated same-name MV") {
    sql("CREATE DATABASE srt_db")
    sql("CREATE TABLE srt_shadow_source USING DELTA AS SELECT 1 AS id")
    sql("CREATE TABLE srt_shadow_base USING DELTA AS SELECT 2 AS id")
    sql("CREATE MATERIALIZED VIEW srt_shadow_p AS SELECT id FROM srt_shadow_base").collect()
    runStream("CREATE STREAMING TABLE srt_db.srt_shadow_p AS SELECT id FROM STREAM srt_shadow_source")
    sql("CREATE MATERIALIZED VIEW srt_shadow_m AS SELECT id FROM srt_db.srt_shadow_p").collect()
    runStream("CREATE STREAMING TABLE srt_shadow_leaf AS SELECT id FROM STREAM srt_shadow_m")
    sql("DROP STREAMING TABLE srt_db.srt_shadow_p").collect()
    spark.catalog.tableExists("srt_shadow_m") shouldBe false
    spark.catalog.tableExists("srt_shadow_leaf") shouldBe false
    assertMvCorrect("srt_shadow_p", "SELECT 2 AS id")
  }

  it("discovers an MV through a Delta path alias of a streaming or materialized parent") {
    parent("srt_alias_p")
    sql("CREATE MATERIALIZED VIEW srt_alias_m AS SELECT id FROM srt_alias_p").collect()
    Seq("srt_alias_p", "srt_alias_m").zipWithIndex.foreach { case (name, i) =>
      val path = spark.sql(s"DESCRIBE DETAIL $name").select("location").head().getString(0)
      spark.sql(s"CREATE TABLE srt_alias_$i USING DELTA LOCATION '$path'").collect()
      sql(s"CREATE MATERIALIZED VIEW srt_alias_child_$i AS SELECT id FROM srt_alias_$i").collect()
    }
    restore()
    sql("DROP STREAMING TABLE srt_alias_p").collect()
    Seq("srt_alias_child_0", "srt_alias_child_1", "srt_alias_m").foreach { name =>
      spark.catalog.tableExists(name) shouldBe false
    }
  }

  it("refuses to swap a witnessed MV child before touching the original generation") {
    parent("srt_swap_p")
    sql("CREATE MATERIALIZED VIEW srt_swap_m AS SELECT id FROM srt_swap_p").collect()
    val before = MvCatalog.lookup(spark, TableIdentifier("srt_swap_m")).get
    intercept[AnalysisException] {
      sql("CREATE OR REPLACE MATERIALIZED VIEW srt_swap_m AS SELECT id + 1 AS id FROM srt_swap_p").collect()
    }.getMessage should include("managed parent")
    MvCatalog.lookup(spark, before.name) shouldBe Some(before)
    assertMvCorrect("srt_swap_m", "SELECT 1 AS id")
    sql("CREATE MATERIALIZED VIEW srt_swap_plain AS SELECT id FROM srt_swap_p_src").collect()
    intercept[AnalysisException] {
      sql("CREATE OR REPLACE MATERIALIZED VIEW srt_swap_plain AS SELECT id + 1 AS id FROM srt_swap_p").collect()
    }.getMessage should include("managed parent")
    sql("DROP STREAMING TABLE srt_swap_p").collect()
    assertMvCorrect("srt_swap_plain", "SELECT 1 AS id")
  }

  it("resumes an exact legacy edge but rejects new children before target creation") {
    parent("srt_legacy_p")
    sql("CREATE MATERIALIZED VIEW srt_legacy_m AS SELECT id FROM srt_legacy_p").collect()
    val query  = " AS SELECT id FROM STREAM srt_legacy_p UNION ALL SELECT id FROM STREAM srt_legacy_m"
    val create = "CREATE STREAMING TABLE srt_legacy_c" + query
    val id     = runStream(create)
    val mv     = MvCatalog.lookup(spark, TableIdentifier("srt_legacy_m")).get
    Seq(target("srt_legacy_p").dataPath, mv.location, target("srt_legacy_c").dataPath).foreach { path =>
      val markers = new Path(path, "_openivm-streaming-children-v1")
      val fs      = markers.getFileSystem(spark.sessionState.newHadoopConf())
      fs.rename(markers, new Path(path, "_legacy")) shouldBe true
    }
    restore()
    runStream(create) shouldBe id
    intercept[AnalysisException](sql("CREATE STREAMING TABLE srt_legacy_new" + query).collect())
    spark.catalog.tableExists("srt_legacy_new") shouldBe false
    intercept[AnalysisException](sql("DROP STREAMING TABLE srt_legacy_p").collect())
  }

  it("undoes the first parent marker when the second write fails, then admits an exact MV retry") {
    parent("srt_mark_p")
    parent("srt_mark_q")
    val create  = "CREATE MATERIALIZED VIEW srt_mark_m AS SELECT id FROM srt_mark_p UNION ALL SELECT id FROM srt_mark_q"
    val writes  = new AtomicInteger()
    val failure = new IOException("injected second edge failure")
    StreamingDependencyWitness.setBeforeMarkerCreationHookForTesting(() =>
      if (writes.incrementAndGet() == 2) throw failure
    )
    try {
      val thrown = intercept[Exception](sql(create).collect())
      Iterator.iterate[Throwable](thrown)(_.getCause).takeWhile(_ != null).toList should contain(failure)
    } finally StreamingDependencyWitness.setBeforeMarkerCreationHookForTesting(null)
    MvCatalog.lookup(spark, TableIdentifier("srt_mark_m")) shouldBe empty
    spark.catalog.tableExists("srt_mark_m") shouldBe false
    restore()
    sql(create).collect()
    assertMvCorrect("srt_mark_m", "SELECT 1 AS id UNION ALL SELECT 1 AS id")
    sql("DROP STREAMING TABLE srt_mark_p").collect()
    sql("DROP STREAMING TABLE srt_mark_q").collect()
  }

  it("recovers the exact interrupted CTAS but cannot recertify a completed, orphaned MV") {
    sql("CREATE TABLE srt_ctas_src USING DELTA AS SELECT 1 AS id")
    val create  = "CREATE MATERIALIZED VIEW srt_ctas_m AS SELECT id FROM srt_ctas_src"
    val path    = new Path(spark.conf.get("spark.sql.warehouse.dir"), "_ivm/views/srt_ctas_m")
    val fs      = path.getFileSystem(spark.sessionState.newHadoopConf())
    val saved   = new Path(path.getParent, "saved-ctas")
    val failure = new IOException("interrupted after CTAS")
    CommandConcurrencyInjection.withAfterCreateDataWrite {
      fs.rename(path, saved) shouldBe true
      throw failure
    } {
      val thrown = intercept[Exception](sql(create).collect())
      Iterator.iterate[Throwable](thrown)(_.getCause).takeWhile(_ != null).toList should contain(failure)
    }
    fs.rename(saved, path) shouldBe true
    val original = DeltaLog.forTable(spark, path).update().metadata.id
    restore()
    val sealFailure = new IOException("interrupted owner seal")
    StreamingTableMetadata.setBeforeReplaceHookForTesting(path =>
      if (path.getName.startsWith("create-")) throw sealFailure
    )
    try {
      val thrown = intercept[Exception](sql(create).collect())
      Iterator.iterate[Throwable](thrown)(_.getCause).takeWhile(_ != null).toList should contain(sealFailure)
    } finally StreamingTableMetadata.setBeforeReplaceHookForTesting(_ => ())
    intercept[AnalysisException](
      sql(create.replace("SELECT id", "SELECT id AS id")).collect()
    ).getMessage should include("Cannot certify")
    spark.catalog.tableExists("srt_ctas_m") shouldBe false
    sql(create).collect()
    DeltaLog.forTable(spark, path).update().metadata.id shouldBe original
    assertMvCorrect("srt_ctas_m", "SELECT 1 AS id")
    MvCatalog.removeStored(spark, TableIdentifier("srt_ctas_m"))
    fs.rename(new Path(path, "_openivm-streaming-children-v1"), saved) shouldBe true
    intercept[AnalysisException](sql(create).collect()).getMessage should include("Cannot certify")
    MvCatalog.lookup(spark, TableIdentifier("srt_ctas_m")) shouldBe empty
  }

  it("reuses only the sealed declaration when an MV publication is lost") {
    parent("srt_seal_p")
    val create = "CREATE MATERIALIZED VIEW srt_seal_m AS SELECT id FROM srt_seal_p"
    val name   = TableIdentifier("srt_seal_m")
    val before = loseAsyncPublications {
      sql(create).collect()
      MvCatalog.lookupStored(spark, name).get
    }
    restore()
    MvCatalog.lookupStored(spark, name) shouldBe empty
    intercept[AnalysisException](
      sql(create.replace(" AS SELECT", " TBLPROPERTIES ('_ivm_definition_identity'='second') AS SELECT")).collect()
    ).getMessage should include("Cannot certify")
    intercept[AnalysisException](
      sql(create.replace("SELECT id", "SELECT id AS id")).collect()
    ).getMessage should include("Cannot certify")
    MvCatalog.lookupStored(spark, name) shouldBe empty
    sql(create).collect()
    MvCatalog.mvIdentity(MvCatalog.lookupStored(spark, name).get) shouldBe MvCatalog.mvIdentity(before)
    assertMvCorrect("srt_seal_m", "SELECT 1 AS id")
    sql("DROP STREAMING TABLE srt_seal_p").collect()
    spark.catalog.tableExists("srt_seal_m") shouldBe false
  }

  Seq(false, true).foreach { failCleanup =>
    it(s"recovers after marker publication but before MV upsert (cleanup failure: $failCleanup)") {
      val p = s"srt_publish_${failCleanup}_p"
      val m = s"srt_publish_${failCleanup}_m"
      parent(p)
      val create  = s"CREATE MATERIALIZED VIEW $m AS SELECT id FROM $p"
      val error   = new IOException("interrupted before catalog commit")
      val cleanup = new IOException("parent marker temporarily cannot be deleted")
      StreamingDependencyWitness.setBeforeMaterializedPublishHookForTesting(() => throw error)
      if (failCleanup) StreamingDependencyWitness.setBeforeMarkerRetirementHookForTesting(() => throw cleanup)
      try {
        val failure = intercept[Exception](sql(create).collect())
        Iterator.iterate[Throwable](failure)(_.getCause).takeWhile(_ != null).toList should contain(error)
        if (failCleanup) error.getSuppressed.toSeq should contain(cleanup)
      } finally {
        StreamingDependencyWitness.setBeforeMaterializedPublishHookForTesting(null)
        StreamingDependencyWitness.setBeforeMarkerRetirementHookForTesting(null)
      }
      MvCatalog.lookupStored(spark, TableIdentifier(m)) shouldBe empty
      if (!failCleanup) spark.catalog.tableExists(m) shouldBe false
      restore()
      sql(create).collect()
      assertMvCorrect(m, "SELECT 1 AS id")
      sql(s"DROP STREAMING TABLE $p").collect()
      spark.catalog.tableExists(m) shouldBe false
    }
  }

}
