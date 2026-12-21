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

  it("allows qualified MV DROP to finish a proven retirement after physical deletion") {
    parent("srt_qual_p")
    sql("CREATE DATABASE srt_qual")
    sql("CREATE MATERIALIZED VIEW srt_qual.m AS SELECT id FROM default.srt_qual_p").collect()
    val name = TableIdentifier("m", Some("srt_qual"))
    val drop = "DROP MATERIALIZED VIEW srt_qual.m"
    failRetirement(drop)
    spark.catalog.tableExists("srt_qual.m") shouldBe false
    restore()
    MvCatalog.lookup(spark, name) should not be empty
    sql(drop).collect()
    restore()
    MvCatalog.lookup(spark, name) shouldBe empty
    sql("DROP STREAMING TABLE srt_qual_p").collect()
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
    sql("DROP STREAMING TABLE srt_swap_p").collect()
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
    sql(create).collect()
    DeltaLog.forTable(spark, path).update().metadata.id shouldBe original
    assertMvCorrect("srt_ctas_m", "SELECT 1 AS id")
    MvCatalog.removeStored(spark, TableIdentifier("srt_ctas_m"))
    fs.rename(new Path(path, "_openivm-streaming-children-v1"), saved) shouldBe true
    intercept[AnalysisException](sql(create).collect()).getMessage should include("Cannot certify")
    MvCatalog.lookup(spark, TableIdentifier("srt_ctas_m")) shouldBe empty
  }

}
