package org.openivm.spark.commands

import java.lang.management.ManagementFactory
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Paths}
import java.util.concurrent.TimeUnit

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{MvCatalog, ReverseIndexWriteInjection, StagingCatalog}
import org.openivm.spark.parity.base.{InterceptMode, IvmParitySpecBase}

import scala.jdk.CollectionConverters._
import scala.util.Try

/** A second driver over the same warehouse and state root. It registers `view`'s table as a shared
  * metastore would, runs `conflict` against it and records whether it was refused. Then it creates
  * and refreshes other readers of the source. With `stages`, the paused command reads that source
  * and its stage must survive.
  */
private[commands] object LifecycleConflictWriter {
  def main(args: Array[String]): Unit = {
    val Array(root, suffix, view, conflict, stages) = args
    val spark = SparkSession
      .builder()
      .master("local[1]")
      .appName("intercept-lifecycle-conflict-writer")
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
    val source                             = s"default.ilc_src_$suffix"
    val fast                               = s"ilc_fast_$suffix"
    def sql(statement: String): Unit       = { spark.sql(statement).collect(); () }
    def referenced(stage: String): Boolean = StagingCatalog.referencedStagingPaths(spark).contains(stage)
    def current: Boolean = {
      val view     = spark.table(fast).select("id")
      val expected = spark.table(source).select("id")
      view.exceptAll(expected).isEmpty && expected.exceptAll(view).isEmpty
    }
    try {
      sql(s"CREATE TABLE $source USING DELTA LOCATION '$root/input_$suffix'")
      MvCatalog.lookup(spark, TableIdentifier(view)).foreach { meta =>
        sql(s"CREATE TABLE $view USING DELTA LOCATION '${meta.location}'")
      }
      val failure = Try(sql(conflict)).failed.toOption
      failure.foreach(_.printStackTrace())
      val refused = failure.exists(error =>
        Iterator
          .iterate[Throwable](error)(_.getCause)
          .takeWhile(_ != null)
          .exists(cause => Option(cause.getMessage).exists(_.contains("by another driver")))
      )
      Files.write(Paths.get(root, s"refused-$suffix"), refused.toString.getBytes(UTF_8))
      sql(s"CREATE MATERIALIZED VIEW $fast AS SELECT id FROM $source")
      sql(s"INSERT INTO $source VALUES (2)")
      val stage = StagingCatalog.collectFor(spark, fast, Seq(source)).maxBy(_.txnTs.getTime).stagingPath
      sql(s"CREATE MATERIALIZED VIEW ilc_late_$suffix AS SELECT id FROM $source")
      sql(s"REFRESH MATERIALIZED VIEW $fast")
      require(current, "the other reader missed the insert")
      if (stages.toBoolean) {
        require(referenced(stage), "write cleanup dropped a stage the paused command needs")
        sql(s"REFRESH MATERIALIZED VIEW $fast")
        require(referenced(stage), "runtime-empty cleanup dropped a stage the paused command needs")
      }
    } finally {
      // Leave no reader whose source the next case's driver cannot resolve.
      Seq(fast, s"ilc_late_$suffix").foreach(name => Try(sql(s"DROP MATERIALIZED VIEW IF EXISTS $name")))
      spark.stop()
    }
  }
}

class InterceptLifecycleConflictSpec extends IvmParitySpecBase("intercept-lifecycle-conflict") with InterceptMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.openivm.catalog.backend"      -> "rocksdb",
    "spark.openivm.rocksdb.multiProcess" -> "true",
    "spark.delta.logStore.file.impl"     -> classOf[PendingCreateLogStore].getName
  )

  private val NotNull = """TBLPROPERTIES ('openivm.contract.notNullColumns'='["id"]')"""

  // The exit code and log tail of the last second driver, checked once the paused command ends.
  private var driverExit = Option.empty[(Int, String)]

  private def otherDriver(suffix: String, view: String, conflict: String, stages: Boolean): Unit = {
    driverExit = None
    val java    = Paths.get(System.getProperty("java.home"), "bin", "java").toString
    val modules = ManagementFactory.getRuntimeMXBean.getInputArguments.asScala.filter(_.startsWith("--add-"))
    val log     = Paths.get(warehouseDir, s"conflict-$suffix.log")
    val command = Seq(java, "-Xmx2g") ++ modules ++ Seq(
      "-cp",
      System.getProperty("java.class.path"),
      LifecycleConflictWriter.getClass.getName.stripSuffix("$"),
      warehouseDir,
      suffix,
      view,
      conflict,
      stages.toString
    )
    val process = new ProcessBuilder(command: _*).redirectErrorStream(true).redirectOutput(log.toFile).start()
    try {
      if (process.waitFor(240, TimeUnit.SECONDS))
        driverExit = Some(process.exitValue() -> Files.readAllLines(log).asScala.takeRight(20).mkString("\n"))
    } finally if (process.isAlive) process.destroyForcibly()
  }

  private def driverSucceeded(): Unit = {
    val (exit, tail) = driverExit.getOrElse(fail("the second driver did not finish"))
    withClue(tail)(exit shouldBe 0)
  }

  private def refused(suffix: String): Boolean =
    new String(Files.readAllBytes(Paths.get(warehouseDir, s"refused-$suffix")), UTF_8).toBoolean

  /** Runs `other` once, at the first reverse-index write of `run` on this thread where `paused` holds. */
  private def atIndexWrite(paused: => Boolean)(other: => Unit)(run: => Unit): Unit = {
    val thread = Thread.currentThread()
    var ran    = false
    ReverseIndexWriteInjection.withBeforeWrite { () =>
      if (!ran && (Thread.currentThread() eq thread) && paused) {
        ran = true
        other
      }
    }(run)
    ran shouldBe true
  }

  /** Runs `other` once, at the first Delta commit of `run` that `paused` selects. */
  private def atCommit(paused: Path => Boolean)(other: => Unit)(run: => Unit): Unit = {
    var ran = false
    PendingCreateWriter.beforeCommit = path => {
      if (!ran && paused(path)) {
        ran = true
        other
      }
    }
    try run
    finally PendingCreateWriter.beforeCommit = (_: Path) => ()
    ran shouldBe true
  }

  /** Read from the store: another driver may have moved the view's data away from this driver's catalog entry. */
  private def sources(view: String): Option[Seq[String]] =
    MvCatalog.lookupStored(spark, TableIdentifier(view)).map(_.sourceTables)

  /** Every source of a registered `view` lists it in the reverse index. */
  private def assertIndexed(view: String): Unit =
    sources(view).toSeq.flatten.foreach { source =>
      withClue(s"$source lost its reader $view: ") {
        MvCatalog.viewsForSource(spark, source).map(_.name.table) should contain(view)
      }
    }

  /** Runs `body`, then drops `view` so a later case's second driver sees no reader it cannot resolve. */
  private def dropping(view: String)(body: => Unit): Unit =
    try body
    finally Try(sql(s"DROP MATERIALIZED VIEW IF EXISTS $view"))

  it("refuses a replacement back onto a source while another driver's replacement removes its entry there") {
    val t = "default.ilc_src_back"
    val u = "default.ilc_u_back"
    val b = "ilc_b_back"
    dropping(b) {
      sql(s"CREATE TABLE $t (id INT) USING DELTA LOCATION '$warehouseDir/input_back'")
      sql(s"INSERT INTO $t VALUES (1)")
      sql(s"CREATE TABLE $u (id INT) USING DELTA")
      sql(s"INSERT INTO $u VALUES (10)")
      sql(s"CREATE MATERIALIZED VIEW $b AS SELECT id FROM $t")
      // The replacement registered B on u and is about to remove B's entry from t.
      atIndexWrite(sources(b).exists(_.exists(_.endsWith("ilc_u_back")))) {
        otherDriver("back", b, s"CREATE OR REPLACE MATERIALIZED VIEW $b AS SELECT id FROM $t", stages = false)
      }(sql(s"CREATE OR REPLACE MATERIALIZED VIEW $b AS SELECT id FROM $u").collect())
      driverSucceeded()
      sources(b) shouldBe defined
      assertIndexed(b)
      refused("back") shouldBe true
      sql(s"INSERT INTO $u VALUES (11)")
      refreshMv(b)
      assertMvCorrect(b, s"SELECT id FROM $u")
    }
  }

  it("refuses a REFRESH while another driver's replacement has staged its data but not published it") {
    val t = "default.ilc_src_staged"
    val u = "default.ilc_u_staged"
    val b = "ilc_b_staged"
    dropping(b) {
      sql(s"CREATE TABLE $t (id INT) USING DELTA LOCATION '$warehouseDir/input_staged'")
      sql(s"INSERT INTO $t VALUES (1)")
      sql(s"CREATE TABLE $u (id INT) USING DELTA")
      sql(s"INSERT INTO $u VALUES (10)")
      sql(s"CREATE MATERIALIZED VIEW $b AS SELECT id FROM $t")
      // The replacement committed its data and journaled the swap. The published generation still reads t.
      var ran = false
      CommandConcurrencyInjection.withBeforeReplacePublication {
        ran = true
        otherDriver("staged", b, s"REFRESH MATERIALIZED VIEW $b", stages = false)
      }(sql(s"CREATE OR REPLACE MATERIALIZED VIEW $b AS SELECT id FROM $u").collect())
      ran shouldBe true
      driverSucceeded()
      refused("staged") shouldBe true
      sources(b) shouldBe defined
      assertIndexed(b)
      sql(s"INSERT INTO $u VALUES (11)")
      refreshMv(b)
      assertMvCorrect(b, s"SELECT id FROM $u")
    }
  }

  it("refuses a second replacement onto a source while another driver's replacement is paused before CTAS") {
    val t = "default.ilc_src_twice"
    val u = "default.ilc_u_twice"
    val b = "ilc_b_twice"
    dropping(b) {
      sql(s"CREATE TABLE $t (id INT) USING DELTA LOCATION '$warehouseDir/input_twice'")
      sql(s"INSERT INTO $t VALUES (1), (NULL)")
      sql(s"CREATE TABLE $u (id INT) USING DELTA")
      sql(s"INSERT INTO $u VALUES (10)")
      sql(s"CREATE MATERIALIZED VIEW $b AS SELECT id FROM $u")
      // The other attempt fails its NOT NULL contract, so it rolls back its own preparation.
      atCommit(commit =>
        commit.getParent.getParent.getName.startsWith(s"${b}__ivm_r") && commit.getName == f"${0L}%020d.json"
      ) {
        otherDriver("twice", b, s"CREATE OR REPLACE MATERIALIZED VIEW $b $NotNull AS SELECT id FROM $t", stages = true)
      }(sql(s"CREATE OR REPLACE MATERIALIZED VIEW $b AS SELECT id FROM $t").collect())
      driverSucceeded()
      refused("twice") shouldBe true
      assertMvCorrect(b, s"SELECT id FROM $t WHERE id IS NULL OR id = 1")
      refreshMv(b)
      assertMvCorrect(b, s"SELECT id FROM $t")
      assertIndexed(b)
    }
  }

  it("refuses a CREATE of a name while another driver's DROP of it still removes its entries") {
    val t = "default.ilc_src_redrop"
    val b = "ilc_b_redrop"
    dropping(b) {
      sql(s"CREATE TABLE $t (id INT) USING DELTA LOCATION '$warehouseDir/input_redrop'")
      sql(s"INSERT INTO $t VALUES (1)")
      sql(s"CREATE MATERIALIZED VIEW $b AS SELECT id FROM $t")
      // The DROP deleted B's registration and is about to delete the entries it read.
      atIndexWrite(sources(b).isEmpty) {
        otherDriver("redrop", b, s"CREATE MATERIALIZED VIEW $b AS SELECT id FROM $t", stages = false)
      }(sql(s"DROP MATERIALIZED VIEW $b").collect())
      driverSucceeded()
      assertIndexed(b)
      refused("redrop") shouldBe true
      sql(s"CREATE MATERIALIZED VIEW $b AS SELECT id FROM $t")
      sql(s"INSERT INTO $t VALUES (3)")
      refreshMv(b)
      assertMvCorrect(b, s"SELECT id FROM $t")
    }
  }
}
