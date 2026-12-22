package org.openivm.spark.commands

import java.lang.management.ManagementFactory
import java.nio.file.{Files, Paths}
import java.util.concurrent.TimeUnit

import io.delta.storage.LocalLogStore
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{MvCatalog, MvMetadata, StagingCatalog}
import org.openivm.spark.parity.base.{InterceptMode, IvmParitySpecBase}

import scala.jdk.CollectionConverters._

/** Pauses a command just before Delta writes one of its commits. */
class PendingCreateLogStore(conf: Configuration) extends LocalLogStore(conf) {
  override def write(
      path: Path,
      actions: java.util.Iterator[String],
      overwrite: java.lang.Boolean,
      hadoopConf: Configuration
  ): Unit = {
    PendingCreateWriter.beforeCommit(path)
    super.write(path, actions, overwrite, hadoopConf)
  }
}

/** A second driver over the same warehouse and state root. It writes, refreshes and prunes while the
  * first driver's command is paused, optionally after creating a late reader whose cut covers the write.
  */
private[commands] object PendingCreateWriter {
  @volatile var beforeCommit: Path => Unit = (_: Path) => ()

  def main(args: Array[String]): Unit = {
    val Array(root, suffix, withLate) = args
    val spark = SparkSession
      .builder()
      .master("local[1]")
      .appName("intercept-pending-create-writer")
      .config("spark.ui.enabled", "false")
      .config("spark.sql.shuffle.partitions", "1")
      .config(
        "spark.sql.extensions",
        "io.delta.sql.DeltaSparkSessionExtension,org.openivm.spark.OpenIvmSparkExtensions"
      )
      .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
      .config("spark.sql.warehouse.dir", root)
      .config("spark.openivm.enabled", "true")
      .config("spark.openivm.changeFeed.mode", "intercept")
      .config("spark.openivm.catalog.backend", "rocksdb")
      .config("spark.openivm.rocksdb.multiProcess", "true")
      .getOrCreate()
    val source                             = s"default.ipc_src_$suffix"
    val fast                               = s"ipc_fast_$suffix"
    def sql(statement: String): Unit       = { spark.sql(statement).collect(); () }
    def referenced(stage: String): Boolean = StagingCatalog.referencedStagingPaths(spark).contains(stage)
    def current: Boolean = {
      val view     = spark.table(fast).select("id")
      val expected = spark.table(source).select("id")
      view.exceptAll(expected).isEmpty && expected.exceptAll(view).isEmpty
    }
    try {
      sql(s"CREATE TABLE $source USING DELTA LOCATION '$root/input_$suffix'")
      sql(s"CREATE MATERIALIZED VIEW $fast AS SELECT id FROM $source")
      sql(s"INSERT INTO $source VALUES (2)")
      val stage = StagingCatalog.collectFor(spark, fast, Seq(source)).maxBy(_.txnTs.getTime).stagingPath
      if (withLate.toBoolean) sql(s"CREATE MATERIALIZED VIEW ipc_late_$suffix AS SELECT id FROM $source")
      sql(s"REFRESH MATERIALIZED VIEW $fast")
      require(current, "the other reader missed the insert")
      require(referenced(stage), "write cleanup dropped a stage the paused command needs")
      sql(s"REFRESH MATERIALIZED VIEW $fast")
      require(referenced(stage), "runtime-empty cleanup dropped a stage the paused command needs")
    } finally spark.stop()
  }
}

class InterceptPendingCreateSpec extends IvmParitySpecBase("intercept-pending-create") with InterceptMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.openivm.catalog.backend"      -> "rocksdb",
    "spark.openivm.rocksdb.multiProcess" -> "true",
    "spark.delta.logStore.file.impl"     -> classOf[PendingCreateLogStore].getName
  )

  private val NotNull = """TBLPROPERTIES ('openivm.contract.notNullColumns'='["id"]')"""

  /** Run the other driver once, at the first commit of `run` that `paused` selects. */
  private def whilePaused(suffix: String, withLate: Boolean)(paused: Path => Boolean)(run: => Unit): Unit = {
    var ran = false
    PendingCreateWriter.beforeCommit = path => {
      if (!ran && paused(path)) {
        ran = true
        val java    = Paths.get(System.getProperty("java.home"), "bin", "java").toString
        val modules = ManagementFactory.getRuntimeMXBean.getInputArguments.asScala.filter(_.startsWith("--add-"))
        val log     = Paths.get(warehouseDir, s"writer-$suffix.log")
        val command = Seq(java, "-Xmx2g") ++ modules ++ Seq(
          "-cp",
          System.getProperty("java.class.path"),
          PendingCreateWriter.getClass.getName.stripSuffix("$"),
          warehouseDir,
          suffix,
          withLate.toString
        )
        val process = new ProcessBuilder(command: _*).redirectErrorStream(true).redirectOutput(log.toFile).start()
        try {
          withClue(s"see $log: ")(process.waitFor(240, TimeUnit.SECONDS) shouldBe true)
          withClue(Files.readAllLines(log).asScala.takeRight(20).mkString("\n"))(process.exitValue() shouldBe 0)
        } finally if (process.isAlive) process.destroyForcibly()
      }
    }
    try run
    finally PendingCreateWriter.beforeCommit = (_: Path) => ()
    ran shouldBe true
  }

  private def table(commit: Path): String = commit.getParent.getParent.getName

  private def assertQuietReplay(view: String, query: String): Unit = {
    assertMvCorrect(view, query)
    val committed = mvDataVersion(view)
    refreshMv(view)
    mvDataVersion(view) shouldBe committed
    assertMvCorrect(view, query)
  }

  private def keepsStagesWhilePaused(suffix: String, version: Long, ddl: String => String)(setup: String => Unit) = {
    val source = s"default.ipc_src_$suffix"
    val slow   = s"ipc_slow_$suffix"
    val query  = s"SELECT id FROM $source"
    sql(s"CREATE TABLE $source (id INT) USING DELTA LOCATION '$warehouseDir/input_$suffix'")
    sql(s"INSERT INTO $source VALUES (1)")
    setup(slow)
    whilePaused(suffix, withLate = false) { commit =>
      (table(commit) == slow || table(commit).startsWith(s"${slow}__ivm_r")) &&
      commit.getName == f"$version%020d.json"
    }(sql(s"${ddl(slow)} AS $query").collect())
    val stage = StagingCatalog.collectFor(spark, slow, Seq(source)).maxBy(_.txnTs.getTime).stagingPath
    assertMvCorrect(slow, "SELECT 1 AS id")
    refreshMv(slow)
    assertMvCorrect(slow, query)
    StagingCatalog.referencedStagingPaths(spark) should not contain stage
    assertQuietReplay(slow, query)
  }

  it("keeps another driver's stages while a CREATE is paused before its CTAS commits") {
    keepsStagesWhilePaused("ctas", 0L, slow => s"CREATE MATERIALIZED VIEW $slow")(_ => ())
  }

  it("keeps another driver's stages while a NOT NULL CREATE is paused before its load commits") {
    keepsStagesWhilePaused("pending", 1L, slow => s"CREATE MATERIALIZED VIEW $slow $NotNull")(_ => ())
  }

  it("keeps another driver's stages while a replacement is paused before its CTAS commits") {
    keepsStagesWhilePaused("replace", 0L, slow => s"CREATE OR REPLACE MATERIALIZED VIEW $slow") { slow =>
      sql("CREATE TABLE default.ipc_old_replace (id INT) USING DELTA")
      sql("INSERT INTO default.ipc_old_replace VALUES (1)")
      sql(s"CREATE MATERIALIZED VIEW $slow AS SELECT id FROM default.ipc_old_replace")
    }
  }

  it("keeps another driver's stages while a FULL view's promotion is paused after its baseline") {
    val source = "default.ipc_src_promote"
    val slow   = "ipc_slow_promote"
    val query  = s"SELECT id FROM $source"
    sql(s"CREATE TABLE $source (id INT) USING DELTA LOCATION '$warehouseDir/input_promote'")
    sql(s"INSERT INTO $source VALUES (1)")
    sql(s"CREATE MATERIALIZED VIEW $slow REFRESH POLICY FULL AS $query")
    // The promotion journals its still-FULL registration after capturing its baseline, then recomputes.
    def journaled: Boolean = MvCatalog
      .lookup(spark, TableIdentifier(slow))
      .exists(_.properties.contains(MvMetadata.SourceVersionAdvancePreMvVersionKey))
    whilePaused("promote", withLate = true) { commit =>
      table(commit).startsWith(slow) && commit.getName.endsWith(".json") && journaled
    }(sql(s"ALTER MATERIALIZED VIEW $slow SET REFRESH POLICY INCREMENTAL").collect())
    assertMvCorrect(slow, "SELECT 1 AS id")
    refreshMv(slow)
    assertQuietReplay(slow, query)
  }
}
