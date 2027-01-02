package org.openivm.spark.common.rocksdb

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.delta.{OptimisticTransaction, TransactionExecutionObserver}
import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.io.{BufferedReader, File, InputStreamReader}
import java.lang.management.ManagementFactory
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Path, Paths}
import java.util.concurrent.TimeUnit
import scala.jdk.CollectionConverters._
import scala.util.Try

/** Another driver of a view: it refreshes the view and stops right before it opens (`start`) or commits (`commit`) its
  * write of the view's table until its standard input has a line, then reports how the refresh ended.
  */
object FrozenDriver {

  /** `args`: where to stop, the view, the driver's home and state-sync root, then `table=location` of each table. */
  def main(args: Array[String]): Unit = {
    val Array(point, view, home, remote) = args.take(4)
    val spark = SparkSession
      .builder()
      .master("local[1]")
      .appName("frozen")
      .config("spark.ui.enabled", "false")
      .config("spark.sql.shuffle.partitions", "1")
      .config(
        "spark.sql.extensions",
        "io.delta.sql.DeltaSparkSessionExtension,org.openivm.spark.OpenIvmSparkExtensions"
      )
      .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
      .config("spark.sql.warehouse.dir", s"$home/warehouse")
      .config(FeatureGate.EnabledKey, "true")
      .config(FeatureGate.ChangeFeedModeKey, "cdf")
      .config(FeatureGate.StatePathKey, s"$home/state")
      .config(FeatureGate.StateSyncUriKey, remote)
      .config(FeatureGate.StateSyncAsyncEnabledKey, "false")
      .config(FeatureGate.StateSyncWriterLeaseTtlKey, StateSyncWriterLeaseSpec.CrashTtl)
      .getOrCreate()
    args.drop(4).map(_.split("=", 2)).foreach { case Array(table, location) =>
      spark.sql(s"CREATE TABLE $table USING DELTA LOCATION '$location'").collect()
    }
    val resumed = new BufferedReader(new InputStreamReader(System.in, UTF_8))
    var stopped = false
    def stop(at: String): Unit = if (!stopped && at == point) {
      stopped = true
      report("STOPPED")
      resumed.readLine()
      ()
    }
    val ended = Try(TransactionExecutionObserver.withObserver(new TransactionExecutionObserver {
      def startingTransaction(f: => OptimisticTransaction): OptimisticTransaction = { stop("start"); f }
      def preparingCommit[T](f: => T): T                                          = f
      def beginDoCommit(): Unit                                                   = stop("commit")
      def beginBackfill(): Unit                                                   = ()
      def beginPostCommit(): Unit                                                 = ()
      def transactionCommitted(): Unit                                            = ()
      def transactionAborted(): Unit                                              = ()
      def createChild(): TransactionExecutionObserver                             = this
    })(spark.sql(s"REFRESH MATERIALIZED VIEW $view").collect()))
    report(ended.fold(describe, _ => "REFRESHED"))
    Runtime.getRuntime.halt(0)
  }

  private def report(line: String): Unit = {
    System.out.println(s"@@ $line")
    System.out.flush()
  }

  private def describe(error: Throwable): String =
    Iterator
      .iterate[Throwable](error)(_.getCause)
      .takeWhile(_ != null)
      .collectFirst { case refused: StateSyncWriterException => refused.errorClass }
      .getOrElse(s"$error".replace('\n', ' '))
}

/** Two real drivers refresh one view. The first is frozen with SIGSTOP inside its refresh, so its writer lease expires.
  * The second takes the lease over and finds nothing to do, since the source change that the first is applying was
  * undone. The first then wakes up in the middle of its write (#844).
  */
class WriterTakeoverDriversSpec extends IvmParitySpecBase("writer-takeover-drivers") with CdfMode {
  private def root: Path = new File(warehouseDir, "drivers-root").getAbsoluteFile.toPath

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncUriKey          -> root.toUri.toString,
    FeatureGate.StateSyncAsyncEnabledKey -> "false"
  )

  private def signal(process: Process, name: String): Unit =
    new ProcessBuilder("kill", s"-$name", process.pid.toString).start().waitFor() shouldBe 0

  Seq("start", "commit").foreach { point =>
    it(s"keeps the view of the new driver when the lost one wakes up before the $point of its write") {
      val view = s"wtd_$point"
      val body = s"SELECT id FROM ${view}_src"
      sql(s"CREATE TABLE ${view}_src (id INT) USING DELTA")
      sql(s"INSERT INTO ${view}_src VALUES (1)")
      sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $body").collect()
      sql(s"INSERT INTO ${view}_src VALUES (2)")
      OpenIvmStateSync.releaseWriterLeases(None)

      val source = new File(spark.table(s"${view}_src").inputFiles.head.stripPrefix("file:")).getParent
      val java   = Paths.get(System.getProperty("java.home"), "bin", "java").toString
      val inherited = ManagementFactory.getRuntimeMXBean.getInputArguments.asScala
        .filter(flag => flag.startsWith("--add-") || flag.startsWith("-Dspark."))
      val output = Paths.get(warehouseDir, s"$view.log")
      val process = new ProcessBuilder(
        (Seq(java, "-Xmx2g") ++ inherited ++ Seq(
          "-cp",
          System.getProperty("java.class.path"),
          FrozenDriver.getClass.getName.stripSuffix("$"),
          point,
          view,
          new File(warehouseDir, s"$view-driver").getAbsolutePath,
          root.toUri.toString,
          s"${view}_src=$source",
          s"$view=${mvDataLocation(view)}"
        )): _*
      ).redirectError(output.toFile).start()
      try {
        val reports = new BufferedReader(new InputStreamReader(process.getInputStream, UTF_8))
        def reported: String = Iterator
          .continually(reports.readLine())
          .takeWhile(_ != null)
          .collectFirst { case line if line.startsWith("@@ ") => line.stripPrefix("@@ ") }
          .getOrElse(fail(s"The other driver ended; see $output"))
        reported shouldBe "STOPPED"
        signal(process, "STOP")
        val before = mvDataVersion(view)
        sql(s"DELETE FROM ${view}_src WHERE id = 2")
        refreshMv(view)
        mvDataVersion(view) shouldBe before + 1L
        assertMvCorrect(view, body)

        signal(process, "CONT")
        process.getOutputStream.write('\n')
        process.getOutputStream.flush()
        Set(StateSyncWriterException.LeaseLost, StateSyncWriterException.WriterConflict) should contain(reported)
        process.waitFor(60, TimeUnit.SECONDS) shouldBe true
        mvDataVersion(view) shouldBe before + 1L
        assertMvCorrect(view, body)
        refreshMv(view)
        mvDataVersion(view) shouldBe before + 1L
      } finally if (process.isAlive) process.destroyForcibly()
    }
  }
}
