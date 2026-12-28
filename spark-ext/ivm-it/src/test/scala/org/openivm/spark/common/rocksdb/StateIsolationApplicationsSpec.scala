package org.openivm.spark.common.rocksdb

import org.apache.spark.sql.SparkSession
import org.openivm.spark.common.{MvCatalog, OpenIvmStatePaths, RocksDbMvCatalogBackend}
import org.openivm.spark.parity.base.{InterceptMode, IvmParitySpecBase}

import java.lang.management.ManagementFactory
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path, Paths}
import java.util.concurrent.TimeUnit
import scala.jdk.CollectionConverters._
import scala.util.Try

/** A second application over the same warehouse and state root, in the default single-process mode. It creates,
  * refreshes and drops `rounds` views of its own over its own source, lists every view, then tries to refresh
  * `held`, a view the first application keeps open, and records what it saw in `outcome-<suffix>`.
  */
private[rocksdb] object StateIsolationWriter {
  def main(args: Array[String]): Unit = {
    val Array(root, suffix, held, rounds) = args
    val spark = SparkSession
      .builder()
      .master("local[1]")
      .appName("state-isolation-writer")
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
      .getOrCreate()
    def sql(statement: String): Unit = { spark.sql(statement).collect(); () }
    val source                       = s"sia_src_$suffix"
    val outcome                      = new StringBuilder
    try {
      sql(s"CREATE TABLE $source (id INT, v INT) USING DELTA LOCATION '$root/input_$suffix'")
      sql(s"INSERT INTO $source VALUES (1, 10), (2, 20)")
      (1 to rounds.toInt).foreach { round =>
        val view = s"sia_mv_${suffix}_$round"
        sql(s"CREATE MATERIALIZED VIEW $view AS SELECT id, SUM(v) AS s FROM $source GROUP BY id")
        sql(s"INSERT INTO $source VALUES ($round, $round)")
        sql(s"REFRESH MATERIALIZED VIEW $view")
        val actual   = spark.table(view).select("id", "s")
        val expected = spark.sql(s"SELECT id, SUM(v) AS s FROM $source GROUP BY id")
        require(actual.exceptAll(expected).isEmpty && expected.exceptAll(actual).isEmpty, s"$view is wrong")
        sql(s"DROP MATERIALIZED VIEW $view")
      }
      val listed = MvCatalog.list(spark).find(_.name.table == held)
      outcome ++= s"listed=${listed.isDefined}\n"
      listed.foreach { meta =>
        // Register the held view's table as a shared metastore would, then try to refresh it.
        sql(s"CREATE TABLE $held USING DELTA LOCATION '${meta.location}'")
        val failure = Try(sql(s"REFRESH MATERIALIZED VIEW $held")).failed.toOption
        val typed = failure.toSeq
          .flatMap(error => Iterator.iterate[Throwable](error)(_.getCause).takeWhile(_ != null).toSeq)
          .collectFirst { case locked: OpenIvmStateLockedException => locked }
        val refused = typed
          .map(locked => s"${locked.condition}|${locked.view.getOrElse("")}|${locked.retryable}")
          .getOrElse(failure.fold("none")(error => s"untyped ${error.getClass.getName}: ${error.getMessage}"))
        outcome ++= s"refused=$refused\n"
      }
    } finally {
      Files.write(Paths.get(root, s"outcome-$suffix"), outcome.toString.getBytes(UTF_8))
      spark.stop()
    }
  }
}

/** Two applications share one warehouse and state root without `spark.openivm.rocksdb.multiProcess`. Each keeps
  * its own views open; neither opens, locks or writes the other's view state, and the one that tries to refresh
  * a view the other holds gets a typed, retryable error that names it.
  */
class StateIsolationApplicationsSpec extends IvmParitySpecBase("state-isolation-apps") with InterceptMode {

  // No background compaction or manifest retention may change a store while the spec compares its files.
  override protected def extraSparkConf: Map[String, String] =
    Map(OpenIvmRocksDBConf.MaintenanceIntervalKey -> "1h")

  private def startSecond(suffix: String, held: String, rounds: Int): (Process, Path) = {
    val java = Paths.get(System.getProperty("java.home"), "bin", "java").toString
    // The second application runs with this JVM's module opens and Spark defaults.
    val inherited = ManagementFactory.getRuntimeMXBean.getInputArguments.asScala
      .filter(flag => flag.startsWith("--add-") || flag.startsWith("-Dspark."))
    val log = Paths.get(warehouseDir, s"second-$suffix.log")
    val command = Seq(java, "-Xmx2g") ++ inherited ++ Seq(
      "-cp",
      System.getProperty("java.class.path"),
      StateIsolationWriter.getClass.getName.stripSuffix("$"),
      warehouseDir,
      suffix,
      held,
      rounds.toString
    )
    new ProcessBuilder(command: _*).redirectErrorStream(true).redirectOutput(log.toFile).start() -> log
  }

  private def finish(second: (Process, Path)): Unit = {
    val (process, log) = second
    try {
      val finished = process.waitFor(300, TimeUnit.SECONDS)
      val tail     = Files.readAllLines(log).asScala.takeRight(40).mkString("\n")
      withClue(s"second application (see $log):\n$tail\n") {
        finished shouldBe true
        process.exitValue() shouldBe 0
      }
    } finally if (process.isAlive) process.destroyForcibly()
  }

  private def outcome(suffix: String): Map[String, String] =
    Files
      .readAllLines(Paths.get(warehouseDir, s"outcome-$suffix"), UTF_8)
      .asScala
      .map(_.split("=", 2))
      .collect { case Array(key, value) => key -> value }
      .toMap

  /** Fields of the refusal the second application recorded: condition, view and whether it is retryable. */
  private def refusal(suffix: String): Seq[String] = outcome(suffix).getOrElse("refused", "").split("\\|").toSeq

  /** Files of `view`'s own state store with their sizes and modification times, without RocksDB's info log. */
  private def stateFiles(view: String): Map[String, (Long, Long)] = {
    val meta  = MvCatalog.list(spark).find(_.name.table == view).getOrElse(fail(s"$view is not registered"))
    val store = Paths.get(OpenIvmStatePaths.perMvDbPath(spark, RocksDbMvCatalogBackend.serializeName(meta.name)))
    val paths = Files.walk(store)
    try
      paths
        .iterator()
        .asScala
        .filter(p => Files.isRegularFile(p) && !p.getFileName.toString.startsWith("LOG"))
        .map((p: Path) => p.toString -> (Files.size(p) -> Files.getLastModifiedTime(p).toMillis))
        .toMap
    finally paths.close()
  }

  private def holdView(view: String, source: String): Unit = {
    sql(s"CREATE TABLE $source (id INT, v INT) USING DELTA")
    sql(s"INSERT INTO $source VALUES (1, 1), (2, 2)")
    sql(s"CREATE MATERIALIZED VIEW $view AS SELECT id, SUM(v) AS s FROM $source GROUP BY id")
    sql(s"INSERT INTO $source VALUES (1, 4)")
    refreshMv(view)
  }

  it("lets a second application maintain its own view while this one holds another, which stays untouched") {
    holdView("sia_held", "sia_held_src")
    val before = stateFiles("sia_held")

    finish(startSecond("solo", "sia_held", rounds = 2))

    outcome("solo").get("listed") shouldBe Some("true")
    val fields = refusal("solo")
    withClue(s"refusal ${outcome("solo")}: ") {
      fields should have size 3
      fields.head shouldBe OpenIvmStateLockedException.Locked
      fields(1) should endWith("sia_held")
      fields(2) shouldBe "true"
    }
    stateFiles("sia_held") shouldBe before
    sql("INSERT INTO sia_held_src VALUES (2, 8)")
    refreshMv("sia_held")
    assertMvCorrect("sia_held", "SELECT id, SUM(v) AS s FROM sia_held_src GROUP BY id")
  }

  it("refreshes this application's view while a second application maintains its own, without lock errors") {
    holdView("sia_busy", "sia_busy_src")
    val second   = startSecond("busy", "sia_busy", rounds = 3)
    var round    = 0
    val deadline = System.nanoTime() + TimeUnit.MINUTES.toNanos(4)
    while ((second._1.isAlive || round < 3) && System.nanoTime() < deadline) {
      round += 1
      sql(s"INSERT INTO sia_busy_src VALUES ($round, $round)")
      refreshMv("sia_busy")
    }
    finish(second)

    outcome("busy").get("listed") shouldBe Some("true")
    refusal("busy").headOption shouldBe Some(OpenIvmStateLockedException.Locked)
    assertMvCorrect("sia_busy", "SELECT id, SUM(v) AS s FROM sia_busy_src GROUP BY id")
  }

  it("refuses a write while a dependent view's commit stays unpublished, instead of running it unstaged") {
    holdView("sia_wait", "sia_wait_src")
    val meta   = MvCatalog.list(spark).find(_.name.table == "sia_wait").getOrElse(fail("sia_wait is not registered"))
    val name   = RocksDbMvCatalogBackend.serializeName(meta.name)
    val store  = OpenIvmStatePaths.perMvDbPath(spark, name)
    val before = spark.table("sia_wait_src").count()
    OpenIvmRocksDBRegistry.close(store)
    // Another holder's commit to the view's metadata: every change reaches RocksDB before its manifest.
    val other = new OpenIvmRocksDB(
      store,
      OpenIvmRocksDBConf.default.copy(maxWriteBatchBytes = 1L),
      OpenIvmStatePaths.PerMvColumnFamilies
    )
    spark.conf.set(OpenIvmRocksDBConf.LockTimeoutKey, "1s")
    try {
      val refused = intercept[Exception] {
        other.withBatch { batch =>
          OpenIvmRocksDBBatchOps.put(other, batch, "meta", RocksDBCodec.utf8("name"), RocksDBCodec.utf8(name))
          sql("INSERT INTO sia_wait_src VALUES (9, 9)")
        }
      }
      Iterator
        .iterate[Throwable](refused)(_.getCause)
        .takeWhile(_ != null)
        .collectFirst { case locked: OpenIvmStateLockedException => locked.retryable } shouldBe Some(true)
    } finally {
      spark.conf.unset(OpenIvmRocksDBConf.LockTimeoutKey)
      other.close()
    }

    spark.table("sia_wait_src").count() shouldBe before
    sql("INSERT INTO sia_wait_src VALUES (9, 9)")
    refreshMv("sia_wait")
    assertMvCorrect("sia_wait", "SELECT id, SUM(v) AS s FROM sia_wait_src GROUP BY id")
  }
}
