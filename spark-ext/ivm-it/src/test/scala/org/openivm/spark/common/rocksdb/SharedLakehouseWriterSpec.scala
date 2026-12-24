package org.openivm.spark.common.rocksdb

import org.apache.hadoop.fs.RawLocalFileSystem
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{FeatureGate, LakehouseRoots, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.io.{BufferedReader, File, InputStreamReader, OutputStreamWriter, PrintWriter}
import java.lang.management.ManagementFactory
import java.net.URI
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path, Paths}
import java.util.concurrent.{LinkedBlockingQueue, TimeUnit}
import scala.jdk.CollectionConverters._
import scala.util.Try

/** Another Spark application without a state-sync setting, so its state syncs to the folder of the lakehouse its
  * views live in. It runs each line it reads as SQL, or `VERSION <view>` as a lookup of the version the view's state
  * records, and answers each on one line that starts with [[Answer]]. `STOP` ends it.
  */
object SharedLakehouseApplication {
  val Answer = "@@ "

  /** `args`: the application's name, local state path and warehouse, then any `key=value` Spark settings. */
  def main(args: Array[String]): Unit = {
    val Array(name, state, warehouse) = args.take(3)
    val builder = SparkSession
      .builder()
      .master("local[1]")
      .appName(name)
      .config("spark.ui.enabled", "false")
      .config("spark.sql.shuffle.partitions", "1")
      .config(
        "spark.sql.extensions",
        "io.delta.sql.DeltaSparkSessionExtension,org.openivm.spark.OpenIvmSparkExtensions"
      )
      .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
      .config("spark.sql.warehouse.dir", warehouse)
      .config(FeatureGate.EnabledKey, "true")
      .config(FeatureGate.ChangeFeedModeKey, "cdf")
      .config(FeatureGate.StatePathKey, state)
      .config(FeatureGate.StateSyncAsyncEnabledKey, "false")
    args.drop(3).map(_.split("=", 2)).foreach { case Array(key, value) => builder.config(key, value) }
    val spark    = builder.getOrCreate()
    val commands = new BufferedReader(new InputStreamReader(System.in, UTF_8))
    try
      Iterator.continually(commands.readLine()).takeWhile(line => line != null && line != "STOP").foreach { line =>
        val answer = Try {
          if (line.startsWith("VERSION ")) {
            val view = spark.sessionState.sqlParser.parseTableIdentifier(line.stripPrefix("VERSION "))
            s"VERSION ${MvCatalog.lookupStored(spark, view).fold("none")(_.lastVersion.toString)}"
          } else {
            spark.sql(line).collect()
            "OK"
          }
        }.recover { case error => describe(error) }.get
        System.out.println(Answer + answer)
        System.out.flush()
      }
    finally spark.stop()
  }

  private def describe(error: Throwable): String =
    Iterator
      .iterate[Throwable](error)(_.getCause)
      .takeWhile(_ != null)
      .collectFirst { case refused: StateSyncWriterException =>
        Seq(
          refused.errorClass,
          refused.sqlState,
          refused.retryable.toString,
          refused.root,
          refused.holder.fold("")(_.applicationName),
          refused.holder.fold("")(_.localStateRoot)
        ).mkString("REFUSED ", "|", "")
      }
      .getOrElse(s"ERROR $error".replace('\n', ' '))
}

/** The local filesystem under a second scheme, so one local folder has two URIs that no path canonicalization joins,
  * as a OneLake lakehouse has a GUID form and a name form.
  */
class AliasLocalFileSystem extends RawLocalFileSystem {
  override def getUri: URI       = URI.create("alias:///")
  override def getScheme: String = "alias"
}

/** Two Spark applications keep views in different schemas of one lakehouse and name no state-sync location, so both
  * sync to the state-sync folder the lakehouse derives, though each names the lakehouse differently. While one
  * writes, the other is refused before it changes anything: with a retryable conflict that names the root and its
  * holder, or, once a write would roll back state it never restored, with a stale-state error. Neither application
  * ever loses the other's views. The fence lives in the folder, so it holds when the two URIs of one root differ.
  */
class SharedLakehouseWriterSpec extends IvmParitySpecBase("shared-lakehouse-writer") with CdfMode {
  import SharedLakehouseWriterSpec.Refusal
  import StateSyncWriterException._

  // One lakehouse folder under two names, like the GUID and name forms of a OneLake lakehouse.
  private def folder = Paths.get(warehouseDir, "lh-guid")
  private def alias  = Paths.get(warehouseDir, "lh-name.Lakehouse")
  private def byGuid = s"file:$folder"
  private def byName = s"file:$alias"
  private def stateA = s"$warehouseDir/state-slw-a"

  private val viewA  = "slw_a.slw_a_mv"
  private val viewB  = "slw_b.slw_b_mv"
  private val queryA = "SELECT k, SUM(v) AS total FROM slw_a.slw_a_src GROUP BY k"
  private val createB =
    s"CREATE MATERIALIZED VIEW $viewB AS SELECT k, SUM(v) AS total FROM slw_b.slw_b_src GROUP BY k"

  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.sql.catalogImplementation"             -> "hive",
    "spark.hadoop.javax.jdo.option.ConnectionURL" -> s"jdbc:derby:;databaseName=$warehouseDir/metastore;create=true",
    "spark.sql.warehouse.dir"                     -> s"$warehouseDir/environment-slw-a",
    FeatureGate.StatePathKey                      -> stateA,
    FeatureGate.StateSyncAsyncEnabledKey          -> "false"
  )

  // Like a Fabric session, open no OpenIVM state before the first view command binds the derived locations.
  override protected def startSpark(extraConf: Map[String, String]): Unit = {
    val builder = SparkSession
      .builder()
      .master(sparkMaster)
      .appName("slw-a")
      .config(
        "spark.sql.extensions",
        "io.delta.sql.DeltaSparkSessionExtension,org.openivm.spark.OpenIvmSparkExtensions"
      )
      .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
      .config("spark.openivm.enabled", "true")
      .config("spark.openivm.changeFeed.mode", changeFeedMode.value)
      .config("spark.ui.enabled", "false")
      .config("spark.sql.shuffle.partitions", "1")
    extraConf.foreach { case (k, v) => builder.config(k, v) }
    spark = builder.getOrCreate()
  }

  /** The other application, which answers each command on its own line of output. */
  private final class Application(name: String, process: Process, log: Path) {
    private val answers  = new LinkedBlockingQueue[String]()
    private val commands = new PrintWriter(new OutputStreamWriter(process.getOutputStream, UTF_8), true)
    private val reader = new Thread(new Runnable {
      override def run(): Unit = {
        val output = new BufferedReader(new InputStreamReader(process.getInputStream, UTF_8))
        Iterator.continually(output.readLine()).takeWhile(_ != null).foreach { line =>
          if (line.startsWith(SharedLakehouseApplication.Answer))
            answers.put(line.stripPrefix(SharedLakehouseApplication.Answer))
        }
      }
    })
    reader.setDaemon(true)
    reader.start()

    private def ask(command: String): String = {
      commands.println(command)
      Option(answers.poll(240, TimeUnit.SECONDS)).getOrElse(fail(s"$name did not answer `$command`; see $log"))
    }

    def run(statement: String): Unit = withClue(s"$name: $statement (see $log): ")(ask(statement) shouldBe "OK")

    def refusal(statement: String): Refusal = {
      val answer = ask(statement)
      withClue(s"$name: $statement (see $log): ")(answer should startWith("REFUSED "))
      val Array(errorClass, sqlState, retryable, root, holder, holderState) =
        answer.stripPrefix("REFUSED ").split("\\|", -1)
      Refusal(errorClass, sqlState, retryable.toBoolean, root, holder, holderState)
    }

    def version(view: String): String = {
      val answer = ask(s"VERSION $view")
      withClue(s"$name: VERSION $view (see $log): ")(answer should startWith("VERSION "))
      answer.stripPrefix("VERSION ")
    }

    def stop(): Unit = {
      commands.println("STOP")
      withClue(s"$name did not stop (see $log): ") {
        process.waitFor(120, TimeUnit.SECONDS) shouldBe true
        process.exitValue() shouldBe 0
      }
    }
  }

  /** Runs `body` while another application named `name` runs with Spark `settings`, then ends that application. */
  private def withApplication[A](name: String, settings: Map[String, String] = Map.empty)(
      body: Application => A
  ): A = {
    val java = Paths.get(System.getProperty("java.home"), "bin", "java").toString
    // It runs with this JVM's module opens and Spark settings.
    val inherited = ManagementFactory.getRuntimeMXBean.getInputArguments.asScala
      .filter(flag => flag.startsWith("--add-") || flag.startsWith("-Dspark."))
    val log = Paths.get(warehouseDir, s"$name.log")
    val process = new ProcessBuilder(
      (Seq(java, "-Xmx2g") ++ inherited ++ Seq(
        "-cp",
        System.getProperty("java.class.path"),
        SharedLakehouseApplication.getClass.getName.stripSuffix("$"),
        name,
        s"$warehouseDir/state-$name",
        s"$warehouseDir/environment-$name"
      ) ++ settings.map { case (key, value) => s"$key=$value" }): _*
    ).redirectError(log.toFile).start()
    try {
      val application = new Application(name, process, log)
      val result      = body(application)
      application.stop()
      result
    } finally if (process.isAlive) process.destroyForcibly()
  }

  private def commitsIn(root: Path): Seq[String] = {
    val directory = root.resolve(".openivm-state-sync").resolve("commits")
    if (!Files.isDirectory(directory)) Seq.empty
    else {
      val entries = Files.list(directory)
      try entries.iterator().asScala.map(_.getFileName.toString).filter(_.endsWith(".commit")).toVector.sorted
      finally entries.close()
    }
  }

  private def commits: Seq[String] = commitsIn(folder.resolve("Files/_openivm-state-sync"))

  private def refusal(statement: => Any): StateSyncWriterException = {
    val failure = intercept[Exception](statement)
    Iterator
      .iterate[Throwable](failure)(_.getCause)
      .takeWhile(_ != null)
      .collectFirst { case refused: StateSyncWriterException => refused }
      .getOrElse(fail("expected a state-sync writer refusal", failure))
  }

  private def recorded(view: String): Option[String] =
    MvCatalog.lookupStored(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).map(_.lastVersion.toString)

  it("refuses the second of two applications writing one lakehouse under two names, and keeps both views") {
    Files.createDirectories(folder)
    Files.createSymbolicLink(alias, folder)
    sql(s"CREATE DATABASE slw_a LOCATION '$byGuid/Tables/slw_a'")
    sql("CREATE TABLE slw_a.slw_a_src (k INT, v BIGINT) USING DELTA")
    sql("INSERT INTO slw_a.slw_a_src VALUES (1, 10), (2, 20)")
    sql(s"CREATE MATERIALIZED VIEW $viewA AS $queryA")
    commits should not be empty
    // Local paths are canonicalized, so the other name for the lakehouse derives this very root.
    val root = OpenIvmStateSync.publicationBinding(spark).destination.getOrElse(fail("no derived state-sync root"))

    val versionA = withApplication("slw-b") { b =>
      b.run(s"CREATE DATABASE slw_b LOCATION '$byName/Tables/slw_b'")
      b.run(
        "CREATE TABLE slw_b.slw_b_src (k INT, v BIGINT) USING DELTA " +
          "TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')"
      )
      b.run("INSERT INTO slw_b.slw_b_src VALUES (1, 1), (2, 2)")
      (1 to 2).foreach { round =>
        if (round > 1) {
          sql(s"INSERT INTO slw_a.slw_a_src VALUES ($round, $round)")
          refreshMv(viewA)
        }
        val published = commits
        val refused   = b.refusal(createB)
        withClue(s"round $round: $refused: ") {
          refused.errorClass shouldBe WriterConflict
          refused.sqlState shouldBe "55P03"
          refused.retryable shouldBe true
          refused.root shouldBe root
          refused.holder shouldBe "slw-a"
          refused.holderState should include("state-slw-a")
        }
        commits shouldBe published
      }
      val version = recorded(viewA)
      stopSpark()
      // It restored the root before this application's second refresh, which a write of its own would roll back.
      val published = commits
      b.refusal(createB).errorClass shouldBe StaleState
      commits shouldBe published
      version
    }

    // The other application starts again: it restores the newest state and writes its own view.
    val versionB = withApplication("slw-b2") { b =>
      b.run(s"CREATE DATABASE slw_b LOCATION '$byName/Tables/slw_b'")
      b.run(s"CREATE TABLE slw_b.slw_b_src USING DELTA LOCATION '$byName/Tables/slw_b/slw_b_src'")
      b.run(createB)
      b.run("INSERT INTO slw_b.slw_b_src VALUES (3, 3)")
      b.run(s"REFRESH MATERIALIZED VIEW $viewB")
      Option(b.version(viewA)) shouldBe versionA

      // This application starts again on a new driver, while the other holds the root.
      deleteDir(new File(stateA))
      startSpark(extraSparkConf)
      sql("INSERT INTO slw_a.slw_a_src VALUES (4, 40)")
      val published = commits
      val refused   = refusal(refreshMv(viewA))
      refused.errorClass shouldBe WriterConflict
      refused.root shouldBe root
      refused.holder.map(_.applicationName) shouldBe Some("slw-b2")
      commits shouldBe published
      b.version(viewB)
    }

    refreshMv(viewA)
    assertMvCorrect(viewA, queryA)
    recorded(viewB) shouldBe Some(versionB)

    // A new driver restores the newest state into an empty local directory: neither application's view was lost.
    stopSpark()
    deleteDir(new File(stateA))
    startSpark(extraSparkConf)
    LakehouseRoots.bind(spark, TableIdentifier("slw_a_mv", Some("slw_a")), "Materialized view")
    OpenIvmStateSync.maybeRestore(spark)
    recorded(viewB) shouldBe Some(versionB)
    assertMvCorrect(viewA, queryA)
    val location = MvCatalog.lookupStored(spark, TableIdentifier("slw_b_mv", Some("slw_b"))).get.location
    val actual   = spark.read.format("delta").load(location).select("k", "total")
    val expected = spark.sql(s"SELECT k, SUM(v) AS total FROM delta.`$byName/Tables/slw_b/slw_b_src` GROUP BY k")
    actual.exceptAll(expected).count() shouldBe 0L
    expected.exceptAll(actual).count() shouldBe 0L
  }

  it("fences two applications whose state-sync URIs name one folder differently") {
    // Two URIs of one folder that no path canonicalization joins, like a lakehouse's GUID and name forms.
    val target  = Files.createDirectories(Paths.get(warehouseDir, "root-by-id"))
    val link    = Files.createSymbolicLink(Paths.get(warehouseDir, "root-by-name"), target)
    val other   = s"alias:$link"
    val view    = "slx_a.slx_a_mv"
    val query   = "SELECT k, COUNT(*) AS n FROM slx_a.slx_a_src GROUP BY k"
    val createX = "CREATE MATERIALIZED VIEW slx_b.slx_b_mv AS SELECT k, COUNT(*) AS n FROM slx_b.slx_b_src GROUP BY k"
    val named   = extraSparkConf + (FeatureGate.StateSyncUriKey -> s"file:$target")
    stopSpark()
    deleteDir(new File(stateA))
    startSpark(named)
    sql("CREATE DATABASE slx_a")
    sql("CREATE TABLE slx_a.slx_a_src (k INT) USING DELTA")
    sql("INSERT INTO slx_a.slx_a_src VALUES (1), (2)")
    sql(s"CREATE MATERIALIZED VIEW $view AS $query")
    val root     = OpenIvmStateSync.publicationBinding(spark).destination.getOrElse(fail("no state-sync root"))
    val versionA = recorded(view)
    val settings = Map(
      FeatureGate.StateSyncUriKey  -> other,
      "spark.hadoop.fs.alias.impl" -> classOf[AliasLocalFileSystem].getName
    )

    withApplication("slx-b", settings) { b =>
      b.run("CREATE DATABASE slx_b")
      b.run("CREATE TABLE slx_b.slx_b_src (k INT) USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')")
      b.run("INSERT INTO slx_b.slx_b_src VALUES (1)")
      val published = commitsIn(target)
      val refused   = b.refusal(createX)
      withClue(s"$refused: ") {
        refused.errorClass shouldBe WriterConflict
        refused.root shouldBe other
        refused.root should not be root
        refused.holder shouldBe "slw-a"
      }
      commitsIn(target) shouldBe published

      stopSpark()
      b.run(createX)
      Option(b.version(view)) shouldBe versionA
      deleteDir(new File(stateA))
      startSpark(named)
      val back = refusal(refreshMv(view))
      back.errorClass shouldBe WriterConflict
      back.root shouldBe root
      back.holder.map(_.applicationName) shouldBe Some("slx-b")
    }

    sql("INSERT INTO slx_a.slx_a_src VALUES (1)")
    refreshMv(view)
    assertMvCorrect(view, query)
    recorded("slx_b.slx_b_mv") should not be empty
  }

  it("names the remedy when a driver restarts on local state that another application has outdated") {
    val target = Files.createDirectories(Paths.get(warehouseDir, "root-outdated"))
    val named  = extraSparkConf + (FeatureGate.StateSyncUriKey -> s"file:$target")
    val view   = "sls_a.sls_a_mv"
    val query  = "SELECT k, COUNT(*) AS n FROM sls_a.sls_a_src GROUP BY k"
    stopSpark()
    deleteDir(new File(stateA))
    startSpark(named)
    sql("CREATE DATABASE sls_a")
    sql("CREATE TABLE sls_a.sls_a_src (k INT) USING DELTA")
    sql("INSERT INTO sls_a.sls_a_src VALUES (1), (2)")
    sql(s"CREATE MATERIALIZED VIEW $view AS $query")
    stopSpark()
    withApplication("sls-b", Map(FeatureGate.StateSyncUriKey -> s"file:$target")) { b =>
      b.run("CREATE DATABASE sls_b")
      b.run("CREATE TABLE sls_b.sls_b_src (k INT) USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')")
      b.run("INSERT INTO sls_b.sls_b_src VALUES (1)")
      b.run("CREATE MATERIALIZED VIEW sls_b.sls_b_mv AS SELECT k, COUNT(*) AS n FROM sls_b.sls_b_src GROUP BY k")
    }

    // This driver kept its local state, which the other application's publication has since outdated.
    startSpark(named)
    val refused = refusal(refreshMv(view))
    withClue(s"$refused: ") {
      refused.errorClass shouldBe StaleLocalState
      refused.retryable shouldBe false
      refused.getMessage should include(stateA)
      refused.getMessage should include("spark.openivm.statePath")
    }

    // Following the remedy restores the newest state, the other application's view included.
    stopSpark()
    deleteDir(new File(stateA))
    startSpark(named)
    sql("INSERT INTO sls_a.sls_a_src VALUES (3)")
    refreshMv(view)
    assertMvCorrect(view, query)
    recorded("sls_b.sls_b_mv") should not be empty
  }
}

private[rocksdb] object SharedLakehouseWriterSpec {

  /** A refusal the other application reported. */
  final case class Refusal(
      errorClass: String,
      sqlState: String,
      retryable: Boolean,
      root: String,
      holder: String,
      holderState: String
  )
}
