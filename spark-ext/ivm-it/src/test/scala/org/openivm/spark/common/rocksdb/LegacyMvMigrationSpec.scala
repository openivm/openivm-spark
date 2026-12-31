package org.openivm.spark.common.rocksdb

import java.io.{File, IOException}
import java.nio.file.Files

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.AnalysisException
import org.openivm.spark.commands.LegacyMvMigration
import org.openivm.spark.common.{FeatureGate, MvCatalog, MvMetadata}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}
import org.openivm.spark.streaming.StreamingDependencyWitness

class LegacyMvMigrationSpec extends IvmParitySpecBase("legacy-mv-migration") with CdfMode {
  private def open(dir: String, sync: Boolean): Unit = {
    OpenIvmRocksDBRegistry.closeAll()
    OpenIvmStateSync.resetForTesting()
    val root = new File(warehouseDir, dir)
    val conf = Map(
      "spark.sql.warehouse.dir"                     -> root.getAbsolutePath,
      "spark.sql.catalogImplementation"             -> "hive",
      "spark.hadoop.javax.jdo.option.ConnectionURL" -> s"jdbc:derby:;databaseName=$root/metastore;create=true"
    )
    restartSpark(
      if (!sync) conf
      else
        conf ++ Map(
          FeatureGate.StateSyncUriKey                  -> new File(root, "remote").toURI.toString,
          FeatureGate.StreamingCheckpointArchiveUriKey -> new File(root, "archive").toURI.toString,
          FeatureGate.StateSyncAsyncEnabledKey         -> "false"
        )
    )
  }

  private def generation(m: MvMetadata, parents: Set[String] = Set.empty) =
    LegacyMvMigration.View(
      m.name.table,
      m.location,
      m.properties(MvMetadata.TargetDeltaTableIdKey),
      MvCatalog.mvIdentity(m),
      parents
    )

  private def markers(m: MvMetadata) = new Path(m.location, "_openivm-streaming-children-v1")

  it("activates both edges of a shared child only after publication and an exact retry") {
    open("shared", sync = false)
    sql("CREATE TABLE lum_src (id INT) USING DELTA")
    sql("INSERT INTO lum_src VALUES (1), (2)")
    sql("CREATE MATERIALIZED VIEW lum_p AS SELECT id FROM lum_src")
    sql("CREATE MATERIALIZED VIEW lum_q AS SELECT id + 1 AS id FROM lum_src")
    sql("CREATE MATERIALIZED VIEW lum_c AS SELECT p.id FROM lum_p p JOIN lum_q q ON p.id = q.id")
    val legacy = MvCatalog
      .list(spark)
      .map { m =>
        val row = m.copy(properties = m.properties - StreamingDependencyWitness.SourcesKey)
        MvCatalog.upsert(spark, row)
        m.name.table -> row
      }
      .toMap
    val p         = generation(legacy("lum_p"))
    val q         = generation(legacy("lum_q"))
    val c         = generation(legacy("lum_c"), Set(p.name, q.name))
    val inventory = Set(p, q, c)
    open("shared", sync = true)
    OpenIvmStateSync.backupNow(spark)
    intercept[IllegalArgumentException](
      LegacyMvMigration.migrate(spark, Set(p, q, c.copy(parents = Set(p.name))))
    ).getMessage should include("parent set")
    val failure = new IOException("interrupted legacy upgrade")
    OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(() => throw failure)
    try {
      val err = intercept[Exception](LegacyMvMigration.migrate(spark, inventory))
      Iterator.iterate[Throwable](err)(_.getCause).takeWhile(_ != null).toList should contain(failure)
    } finally OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(null)
    OpenIvmRocksDBRegistry.closeAll()
    val state = new File(warehouseDir, "shared/_openivm").toPath
    Files.move(state, state.resolveSibling("interrupted"))
    open("shared", sync = true)
    intercept[AnalysisException](sql("DROP MATERIALIZED VIEW lum_c").collect()).getMessage should (
      include("missing generation witness") and include("Offline upgrade for legacy CDF materialized views")
    )
    intercept[AnalysisException](sql("CREATE MATERIALIZED VIEW lum_e AS SELECT id FROM lum_p").collect())
    assertMvCorrect("lum_c", "SELECT 2 AS id")
    val late = new File(warehouseDir, "shared/_ivm/views/unknown_child").toPath
    OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(() => { Files.createDirectory(late); () })
    try {
      intercept[IllegalArgumentException](LegacyMvMigration.migrate(spark, inventory)).getMessage should include(
        "physical MV backing"
      )
    } finally OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(null)
    intercept[AnalysisException](sql("DROP MATERIALIZED VIEW lum_q").collect())
    Files.delete(late)
    LegacyMvMigration.migrate(spark, inventory)
    val child = MvCatalog.lookup(spark, legacy("lum_c").name).get
    MvCatalog.upsert(spark, legacy("lum_c"))
    intercept[AnalysisException](sql("DROP MATERIALIZED VIEW lum_c").collect())
    MvCatalog.upsert(spark, child)
    val dir   = markers(child)
    val fs    = dir.getFileSystem(spark.sessionState.newHadoopConf())
    val saved = new Path(child.location, "_aside")
    fs.rename(dir, saved) shouldBe true
    intercept[IllegalArgumentException](LegacyMvMigration.migrate(spark, inventory)).getMessage should include(
      "activated"
    )
    intercept[AnalysisException](sql("DROP MATERIALIZED VIEW lum_c").collect())
    fs.rename(saved, dir) shouldBe true
    val parents = StreamingDependencyWitness.storedSources(child).get
    val stale   = parents.init :+ parents.last.copy(parentTableId = "substituted")
    val wrong   = child.copy(properties = child.properties ++ StreamingDependencyWitness.sourceProperties(stale))
    intercept[AnalysisException](StreamingDependencyWitness.beforeMaterializedDeletion(spark, wrong))
    intercept[AnalysisException](StreamingDependencyWitness.retireMaterializedEdges(spark, wrong))
    assertMvCorrect("lum_c", "SELECT 2 AS id")
    sql("CREATE MATERIALIZED VIEW lum_e AS SELECT id FROM lum_p")
    val id    = sql("CREATE STREAMING TABLE lum_stream AS SELECT id FROM STREAM lum_p").head().getAs[String]("query_id")
    val query = spark.streams.get(id)
    try query.processAllAvailable()
    finally query.stop()
    sql("DROP MATERIALIZED VIEW lum_q CASCADE")
    spark.catalog.tableExists("lum_c") shouldBe false
    assertMvCorrect("lum_e", "SELECT id FROM lum_src")
    assertMvCorrect("lum_stream", "SELECT id FROM lum_src")
    sql("DROP MATERIALIZED VIEW lum_p CASCADE")
    MvCatalog.list(spark) shouldBe empty
    spark.catalog.tableExists("lum_e") shouldBe false
    spark.catalog.tableExists("lum_stream") shouldBe false
  }

  it("refuses a missing late child even when inventory matches a stale archive, and a substituted registration") {
    open("stale", sync = false)
    sql("CREATE TABLE lum_base (id INT) USING DELTA")
    sql("INSERT INTO lum_base VALUES (7)")
    sql("CREATE MATERIALIZED VIEW lum_root AS SELECT id FROM lum_base")
    val root = MvCatalog.list(spark).head
    sql("CREATE MATERIALIZED VIEW lum_late AS SELECT id FROM lum_root")
    val late      = MvCatalog.list(spark).find(_.name.table == "lum_late").get
    val inventory = Set(generation(root), generation(late, Set("lum_root")))
    MvCatalog.remove(spark, late.name)
    open("stale", sync = true)
    intercept[IllegalArgumentException](
      LegacyMvMigration.migrate(spark, Set(generation(root)))
    ).getMessage should include("physical MV backing")
    MvCatalog.upsert(spark, late)
    spark.sql("DROP TABLE lum_late")
    spark.sql(s"CREATE TABLE lum_late USING DELTA LOCATION '${root.location}'")
    intercept[IllegalArgumentException](LegacyMvMigration.migrate(spark, inventory))
    markers(root).getFileSystem(spark.sessionState.newHadoopConf()).exists(markers(root)) shouldBe false
    assertMvCorrect("lum_root", "SELECT 7 AS id")
    intercept[AnalysisException](sql("DROP MATERIALIZED VIEW lum_root").collect())
  }

  it("never certifies a synchronized generation whose owner marker was lost") {
    open("native", sync = true)
    sql("CREATE TABLE lum_input (id INT) USING DELTA")
    sql("INSERT INTO lum_input VALUES (3)")
    sql("CREATE MATERIALIZED VIEW lum_native AS SELECT id FROM lum_input")
    val row = MvCatalog.list(spark).head
    val dir = markers(row)
    val fs  = dir.getFileSystem(spark.sessionState.newHadoopConf())
    fs.rename(dir, new Path(row.location, "_lost")) shouldBe true
    intercept[IllegalArgumentException](
      LegacyMvMigration.migrate(spark, Set(generation(row)))
    ).getMessage should include("completed legacy CDF CREATE")
    fs.exists(dir) shouldBe false
    intercept[AnalysisException](sql("DROP MATERIALIZED VIEW lum_native").collect())
    assertMvCorrect("lum_native", "SELECT 3 AS id")
  }
}
