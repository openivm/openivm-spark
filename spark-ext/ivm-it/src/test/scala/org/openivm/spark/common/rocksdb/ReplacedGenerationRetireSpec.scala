package org.openivm.spark.common.rocksdb

import org.apache.hadoop.fs.Path
import org.apache.logging.log4j.Level
import org.apache.logging.log4j.core.{LogEvent, LoggerContext}
import org.apache.logging.log4j.core.appender.AbstractAppender
import org.apache.logging.log4j.core.config.Property
import org.apache.logging.log4j.core.layout.PatternLayout
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.functions.col
import org.openivm.spark.commands.{CommandConcurrencyInjection, MaterializedViewReplacement}
import org.openivm.spark.common.{CdfWatermarkCatalog, FeatureGate, MvCatalog, MvMetadata, StagingCatalog}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.LoneElement._
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

import java.io.{File, IOException}
import java.nio.charset.StandardCharsets.UTF_8
import java.util.UUID
import java.util.concurrent.ConcurrentLinkedQueue
import scala.jdk.CollectionConverters._
import scala.util.Try

/** Issue #253: a CREATE OR REPLACE whose delete of the replaced data fails records that data on the published view,
  * and the next CREATE OR REPLACE or DROP deletes it before a rebuild, DROP and then CREATE, needs the path.
  */
class ReplacedGenerationRetireSpec extends AnyFunSpec with Matchers with BeforeAndAfterAll {

  private val warehouseDir = {
    val d = new File(s"target/test-warehouse-rgr-${UUID.randomUUID().toString.take(8)}")
    d.mkdirs()
    d.getAbsolutePath
  }
  private val remote              = new File(warehouseDir, "state-sync-remote")
  private val H1                  = "11111111111111111111111111111111"
  private val H2                  = "22222222222222222222222222222222"
  private val H3                  = "33333333333333333333333333333333"
  private var spark: SparkSession = _

  override def beforeAll(): Unit = {
    super.beforeAll()
    spark = SparkSession
      .builder()
      .master("local[2]")
      .appName("rgr")
      .config(
        "spark.sql.extensions",
        "io.delta.sql.DeltaSparkSessionExtension,org.openivm.spark.OpenIvmSparkExtensions"
      )
      .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
      .config(FeatureGate.EnabledKey, "true")
      .config(FeatureGate.ChangeFeedModeKey, "cdf")
      .config(FeatureGate.StateSyncUriKey, remote.toURI.toString)
      .config(FeatureGate.StateSyncAsyncEnabledKey, "false")
      .config("spark.sql.warehouse.dir", warehouseDir)
      .config("spark.ui.enabled", "false")
      .config("spark.sql.shuffle.partitions", "1")
      .getOrCreate()
    MvCatalog.ensureTables(spark)
    StagingCatalog.ensureTables(spark)
    CdfWatermarkCatalog.ensureTables(spark)
  }

  override def afterAll(): Unit =
    try {
      if (spark != null) spark.stop()
    } finally super.afterAll()

  private def sql(q: String): DataFrame = spark.sql(q)

  private def causes(error: Throwable): Seq[Throwable] =
    Iterator.iterate(error)(_.getCause).takeWhile(_ != null).take(20).toSeq

  private def deleteDir(f: File): Unit = {
    if (f.isDirectory) Option(f.listFiles()).foreach(_.foreach(deleteDir))
    f.delete()
    ()
  }

  private def freshDriver(): Unit = {
    OpenIvmRocksDBRegistry.closeAll()
    Option(new File(warehouseDir, "_openivm").listFiles()).toSeq.flatten
      .filterNot(_.getName == "triggers")
      .foreach(deleteDir)
    OpenIvmStateSync.resetForTesting()
  }

  private def mv(view: String, hash: String, body: String, replace: Boolean = false): Unit =
    sql(
      s"CREATE ${if (replace) "OR REPLACE " else ""}MATERIALIZED VIEW $view " +
        s"TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash') AS $body"
    ).collect()

  private def failingRetire[A](body: => A): A =
    CommandConcurrencyInjection.withBeforeRetiredDataDeletion(path =>
      throw new IOException(s"injected delete failure at $path")
    )(body)

  private def assertMvCorrect(view: String, body: String): Unit = {
    val expected = sql(body)
    val actual   = spark.table(view).select(expected.columns.toSeq.map(col): _*)
    actual.exceptAll(expected).count() shouldBe 0
    expected.exceptAll(actual).count() shouldBe 0
  }

  private def stored(db: String): MvMetadata =
    MvCatalog.lookupStored(spark, TableIdentifier("rgr_view", Some(db))).get

  private def hasDelta(location: String): Boolean = {
    val log = new Path(location, "_delta_log")
    log.getFileSystem(spark.sessionState.newHadoopConf()).exists(log)
  }

  private def retireRecord(db: String): Option[String] =
    stored(db).properties.get(MaterializedViewReplacement.RetireKey)

  private def deltaId(location: String): Option[String] =
    if (!hasDelta(location)) None
    else Some(sql(s"DESCRIBE DETAIL delta.`$location`").select("id").head().getString(0))

  private def dataFiles(location: String): Seq[Path] = {
    val root  = new Path(location)
    val files = root.getFileSystem(spark.sessionState.newHadoopConf()).listFiles(root, true)
    val found = Seq.newBuilder[Path]
    while (files.hasNext) {
      val file = files.next().getPath
      if (file.getName.endsWith(".parquet") && !file.toUri.getPath.contains("/_delta_log/")) found += file
    }
    found.result()
  }

  /** The warnings MaterializedViewReplacement logs while `body` runs. */
  private def replacementWarnings(body: => Unit): Seq[String] = {
    val logger =
      LoggerContext.getContext(false).getLogger(MaterializedViewReplacement.getClass.getName.stripSuffix("$"))
    val warnings = new ConcurrentLinkedQueue[String]()
    val capture = new AbstractAppender("rgr", null, PatternLayout.createDefaultLayout(), false, Property.EMPTY_ARRAY) {
      override def append(event: LogEvent): Unit =
        if (event.getLevel == Level.WARN) warnings.add(event.getMessage.getFormattedMessage)
    }
    capture.start()
    logger.addAppender(capture)
    try body
    finally {
      logger.removeAppender(capture)
      capture.stop()
    }
    warnings.asScala.toList
  }

  private val gen1 = (src: String) => s"SELECT k, v FROM $src"
  private val gen2 = (src: String) => s"SELECT k, v * 10 AS v FROM $src"
  private val gen3 = (src: String) => s"SELECT k, v + 1 AS v FROM $src"

  /** Creates gen1, then replaces it with gen2 while the replaced data cannot be deleted. `refreshed` first gives gen1
    * a second data file.
    */
  private def failedRetire(db: String, refreshed: Boolean = false): (String, String, String, String) = {
    sql(s"CREATE DATABASE IF NOT EXISTS $db")
    val src  = s"$db.rgr_src"
    val view = s"$db.rgr_view"
    sql(s"CREATE TABLE $src (k INT, v INT) USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true')")
    sql(s"INSERT INTO $src VALUES (1, 10), (2, 20)")
    mv(view, H1, gen1(src))
    if (refreshed) {
      sql(s"INSERT INTO $src VALUES (3, 30)")
      sql(s"REFRESH MATERIALIZED VIEW $view").collect()
    }
    val old   = stored(db).location
    val oldId = deltaId(old).get
    failingRetire(mv(view, H2, gen2(src), replace = true))
    deltaId(old) shouldBe Some(oldId)
    retireRecord(db).exists(_.contains(old)) shouldBe true
    assertMvCorrect(view, gen2(src))
    (src, view, old, oldId)
  }

  private def dropAndCreate(src: String, view: String): Unit = {
    sql(s"DROP MATERIALIZED VIEW $view").collect()
    mv(view, H2, gen2(src))
    assertMvCorrect(view, gen2(src))
    sql(s"INSERT INTO $src VALUES (4, 40)")
    sql(s"REFRESH MATERIALIZED VIEW $view").collect()
    assertMvCorrect(view, gen2(src))
  }

  describe("CREATE OR REPLACE whose replaced data cannot be deleted") {
    it("records the replaced data, and DROP deletes it so DROP and CREATE rebuild the view exactly") {
      val (src, view, old, oldId) = failedRetire("rgr1")
      sql(s"INSERT INTO $src VALUES (3, 30)")
      sql(s"REFRESH MATERIALIZED VIEW $view").collect()
      assertMvCorrect(view, gen2(src))
      dropAndCreate(src, view)
      deltaId(old) should not be Some(oldId)
      retireRecord("rgr1") shouldBe None
    }

    it("keeps the view when DROP cannot delete the replaced data, and the retry succeeds") {
      val (src, view, old, oldId) = failedRetire("rgr2")
      val drop                    = Try(failingRetire(sql(s"DROP MATERIALIZED VIEW $view").collect()))
      drop.failed.toOption.exists(
        causes(_).exists(e => String.valueOf(e.getMessage).contains("registration retained for retry"))
      ) shouldBe true
      deltaId(old) shouldBe Some(oldId)
      hasDelta(stored("rgr2").location) shouldBe true
      assertMvCorrect(view, gen2(src))
      dropAndCreate(src, view)
      deltaId(old) should not be Some(oldId)
    }

    it("deletes the recorded data at the next CREATE OR REPLACE") {
      val (src, view, old, _) = failedRetire("rgr3")
      val second              = stored("rgr3").location
      mv(view, H3, gen3(src), replace = true)
      hasDelta(old) shouldBe false
      hasDelta(second) shouldBe false
      retireRecord("rgr3") shouldBe None
      assertMvCorrect(view, gen3(src))
    }

    it("keeps the record through state sync to a fresh driver") {
      val (src, view, old, oldId) = failedRetire("rgr4")
      freshDriver()
      retireRecord("rgr4").exists(_.contains(old)) shouldBe true
      dropAndCreate(src, view)
      deltaId(old) should not be Some(oldId)
    }

    it("never deletes another Delta table that now holds the recorded path") {
      val (_, view, old, _) = failedRetire("rgr5")
      val path              = new Path(old)
      path.getFileSystem(spark.sessionState.newHadoopConf()).delete(path, true) shouldBe true
      spark.range(3).toDF("id").write.format("delta").save(old)
      sql(s"DROP MATERIALIZED VIEW $view").collect()
      MvCatalog.lookupStored(spark, TableIdentifier("rgr_view", Some("rgr5"))) shouldBe None
      spark.read.format("delta").load(old).count() shouldBe 3
    }
    it("records nothing when the replaced data is deleted") {
      sql("CREATE DATABASE IF NOT EXISTS rgr6")
      val src = "rgr6.rgr_src"
      sql(s"CREATE TABLE $src (k INT, v INT) USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true')")
      sql(s"INSERT INTO $src VALUES (1, 10)")
      mv("rgr6.rgr_view", H1, gen1(src))
      val old = stored("rgr6").location
      mv("rgr6.rgr_view", H2, gen2(src), replace = true)
      hasDelta(old) shouldBe false
      retireRecord("rgr6") shouldBe None
      assertMvCorrect("rgr6.rgr_view", gen2(src))
    }

    it("keeps unclaimed logless files until explicit cleanup after a cascading DROP") {
      val (src, view, old, _) = failedRetire("rgr7", refreshed = true)
      sql(s"CREATE MATERIALIZED VIEW rgr7.rgr_dep AS SELECT k, v FROM $view").collect()
      val fs    = new Path(old).getFileSystem(spark.sessionState.newHadoopConf())
      val files = dataFiles(old)
      files.size should be > 1
      fs.delete(new Path(old, "_delta_log"), true) shouldBe true
      fs.delete(files.head, false) shouldBe true
      DeltaLog.clearCache()
      freshDriver()
      var dropped = Seq.empty[String]
      val warnings = replacementWarnings {
        dropped = sql(s"DROP MATERIALIZED VIEW $view CASCADE").collect().toSeq.map(_.getAs[String]("dropped_dependent"))
      }
      dropped shouldBe Seq("spark_catalog.rgr7.rgr_dep")
      Seq("rgr_view", "rgr_dep").foreach { table =>
        MvCatalog.lookupStored(spark, TableIdentifier(table, Some("rgr7"))) shouldBe None
        spark.catalog.tableExists(s"rgr7.$table") shouldBe false
      }
      warnings.filter(_.contains(old)).loneElement should include("holds no Delta table")
      files.tail.foreach(file => fs.exists(file) shouldBe true)
      def contents(root: Path): Map[String, Vector[Byte]] =
        fs.listStatus(root)
          .flatMap { file =>
            if (file.isDirectory)
              Seq(s"${file.getPath}/" -> Vector.empty[Byte]) ++ contents(file.getPath)
            else {
              val bytes = new Array[Byte](file.getLen.toInt)
              val in    = fs.open(file.getPath)
              try in.readFully(bytes)
              finally in.close()
              Seq(file.getPath.toString -> bytes.toVector)
            }
          }
          .toMap
      val before  = contents(new Path(old))
      val error   = intercept[Exception](mv(view, H2, gen2(src)))
      val message = causes(error).map(e => String.valueOf(e.getMessage)).mkString("\n")
      message should include("Refusing to overwrite an unproven CREATE location")
      message should include(old)
      contents(new Path(old)) shouldBe before
      fs.delete(new Path(old), true) shouldBe true
      mv(view, H2, gen2(src))
      assertMvCorrect(view, gen2(src))
      sql(s"INSERT INTO $src VALUES (4, 40)")
      sql(s"REFRESH MATERIALIZED VIEW $view").collect()
      assertMvCorrect(view, gen2(src))
    }

    it("keeps the record and refuses DROP while the replaced data's Delta log cannot be read") {
      val (src, view, old, oldId) = failedRetire("rgr8")
      val fs                      = new Path(old).getFileSystem(spark.sessionState.newHadoopConf())
      val next                    = DeltaLog.forTable(spark, old).update().version + 1
      val broken                  = new Path(new Path(old, "_delta_log"), f"$next%020d.json")
      val out                     = fs.create(broken, false)
      try out.write("{not json".getBytes(UTF_8))
      finally out.close()
      DeltaLog.clearCache()
      val drop = Try(sql(s"DROP MATERIALIZED VIEW $view").collect())
      drop.failed.toOption.exists(
        causes(_).exists(e => String.valueOf(e.getMessage).contains("registration retained for retry"))
      ) shouldBe true
      retireRecord("rgr8").exists(_.contains(old)) shouldBe true
      assertMvCorrect(view, gen2(src))
      fs.delete(broken, false) shouldBe true
      DeltaLog.clearCache()
      dropAndCreate(src, view)
      deltaId(old) should not be Some(oldId)
    }
  }
}
