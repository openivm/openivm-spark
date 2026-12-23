package org.openivm.spark.commands

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.node.ObjectNode
import org.apache.spark.sql.{AnalysisException, SparkSession}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.plans.logical.View
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.catalog.DeltaCatalog
import org.openivm.spark.common.{DeltaTableVersion, MvProjectionSource}
import org.openivm.spark.streaming.StreamingTableMetadata.{OwnerMarkerKey, OwnerMarkerValue}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

import java.io.File
import java.net.URI
import java.nio.file.Files
import java.util.UUID
import java.util.concurrent.atomic.AtomicInteger
import scala.jdk.CollectionConverters._

/** A session catalog that can bind names its own way, as a managed platform's does. */
class RegisteredLogsPlatformCatalog extends DeltaCatalog

/** The session catalog's tables under another catalog name. */
class RegisteredLogsAliasCatalog extends DeltaCatalog {
  setDelegateCatalog(SparkSession.active.sessionState.catalogManager.catalog("spark_catalog"))
  override def name(): String = "rsl_catalog"
}

/** Refresh admission finds the logs of its sources from one catalog read per database, without analyzing the public
  * projections of upstream materialized views, and still refuses a broken streaming table that any name reaches now.
  */
class RegisteredSourceLogsSpec extends AnyFunSpec with Matchers with BeforeAndAfterAll {
  import MvCommandHelper.{registeredSourceLogs, requireReadableStreamingSources}

  private val warehouse           = new File(s"target/test-warehouse-rsl-${UUID.randomUUID().toString.take(8)}")
  private val viewAnalyses        = new AtomicInteger()
  private var spark: SparkSession = _

  override def beforeAll(): Unit = {
    super.beforeAll()
    warehouse.mkdirs()
    spark = SparkSession
      .builder()
      .master("local[1]")
      .appName("openivm-spark-RegisteredSourceLogsSpec")
      .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
      .config("spark.sql.catalog.spark_catalog", classOf[DeltaCatalog].getName)
      .config("spark.sql.warehouse.dir", warehouse.getAbsolutePath)
      .config("spark.ui.enabled", "false")
      .config("spark.sql.shuffle.partitions", "1")
      .withExtensions { extensions =>
        extensions.injectCheckRule { _ => plan =>
          if (plan.exists(_.isInstanceOf[View])) {
            viewAnalyses.incrementAndGet()
            ()
          }
        }
      }
      .getOrCreate()
  }

  override def afterAll(): Unit =
    try {
      if (spark != null) {
        spark.stop()
        SparkSession.clearActiveSession()
        SparkSession.clearDefaultSession()
      }
      deleteDir(warehouse)
    } finally super.afterAll()

  private def deleteDir(file: File): Unit = {
    if (file.isDirectory) Option(file.listFiles()).toSeq.flatten.foreach(deleteDir)
    file.delete()
    ()
  }

  private def sql(text: String): Unit = {
    spark.sql(text).collect()
    ()
  }

  private def location(table: String): URI =
    spark.sessionState.catalog.getTableMetadata(TableIdentifier(table, Some("default"))).location

  private def deltaTable(name: String, properties: String = ""): Unit =
    sql(s"CREATE TABLE default.$name USING DELTA $properties AS SELECT 1 AS id")

  /** A streaming target holding a row that no stream wrote, which every reader must wait for. */
  private def brokenStream(name: String): Unit =
    deltaTable(name, s"TBLPROPERTIES ('$OwnerMarkerKey' = '$OwnerMarkerValue')")

  private def markedView(name: String, body: String): Unit =
    sql(
      s"CREATE OR REPLACE VIEW default.$name TBLPROPERTIES ('${MvProjectionSource.CatalogProperty}' = 'true') AS $body"
    )

  /** The backing table and the public view that CREATE MATERIALIZED VIEW registers. */
  private def projection(name: String): Unit = {
    deltaTable(s"${name}__ivm_data")
    markedView(name, s"SELECT `id` AS `Id` FROM `default`.`${name}__ivm_data`")
  }

  private def admit(sources: String*): Unit = requireReadableStreamingSources(spark, "default.rsl_reader", sources)

  private def refused(source: String): Unit =
    intercept[AnalysisException](admit(source)).getMessage should include("cannot prove target continuity")

  private def viewAnalysesOf(body: => Any): Int = {
    val before = viewAnalyses.get()
    body
    viewAnalyses.get() - before
  }

  /** Commits the owner marker to `table` as another driver does: this driver's cached log does not know of it. */
  private def markElsewhere(table: String): Unit = {
    val json     = new ObjectMapper()
    val log      = new File(new File(location(table)), "_delta_log").toPath
    val actions  = Files.readAllLines(log.resolve("%020d.json".format(0))).asScala.map(line => json.readTree(line))
    val metadata = actions.find(_.has("metaData")).get
    metadata.get("metaData").get("configuration").asInstanceOf[ObjectNode].put(OwnerMarkerKey, OwnerMarkerValue)
    Files.write(log.resolve("%020d.json".format(1)), json.writeValueAsBytes(metadata))
    ()
  }

  it("finds tables and public projections at the logs their names resolve to, without analyzing a view") {
    deltaTable("rsl_table")
    projection("rsl_mv")
    deltaTable("rsl_short__ivm_data")
    markedView("rsl_short", "SELECT id FROM rsl_short__ivm_data")
    val sources  = Seq("rsl_table", "rsl_mv", "rsl_mv__ivm_data", "rsl_short").map(name => s"default.$name")
    val expected = sources.map(name => name -> DeltaTableVersion.deltaLogOption(spark, name).get.dataPath).toMap
    // A view's text keeps the namespace it was written in, whatever the reader's current one is.
    sql("CREATE DATABASE rsl_db")
    sql("CREATE TABLE rsl_db.rsl_short__ivm_data USING DELTA AS SELECT 1 AS id")
    val elsewhere = spark.newSession()
    elsewhere.catalog.setCurrentDatabase("rsl_db")

    Seq(spark, elsewhere).foreach { session =>
      viewAnalysesOf {
        registeredSourceLogs(session, sources).map { case (name, log) => name -> log.dataPath } shouldBe expected
        requireReadableStreamingSources(session, "default.rsl_reader", sources)
      } shouldBe 0
    }
    withClue("control, the lookup that every projection took: ") {
      viewAnalysesOf(DeltaTableVersion.deltaLogOption(spark, "default.rsl_mv")) should be > 0
    }
  }

  it("leaves every name that a registration does not settle to the analyzer") {
    brokenStream("rsl_broken")
    Seq("rsl_base", "rsl_unlisted").foreach(name => deltaTable(name))
    sql("CREATE VIEW default.rsl_unmarked AS SELECT id FROM default.rsl_base")
    sql("CREATE TABLE default.rsl_parquet USING PARQUET AS SELECT 1 AS id")
    spark.table("default.rsl_base").createOrReplaceTempView("rsl_temp")
    // The marker does not prove a view's body.
    val bodies = Seq(
      "rsl_filter"    -> "SELECT id FROM default.rsl_base WHERE id > 0",
      "rsl_alias"     -> "SELECT b.id FROM default.rsl_base AS b",
      "rsl_cte"       -> "WITH rsl_base AS (SELECT 2 AS id) SELECT id FROM rsl_base",
      "rsl_limit"     -> "SELECT id FROM default.rsl_base LIMIT 1",
      "rsl_nested"    -> "SELECT id FROM default.rsl_unmarked",
      "rsl_version"   -> "SELECT id FROM default.rsl_base VERSION AS OF 0",
      "rsl_elsewhere" -> "SELECT id FROM default.rsl_unlisted",
      "rsl_union"     -> "SELECT id FROM default.rsl_broken UNION ALL SELECT id FROM default.rsl_base"
    )
    bodies.foreach { case (name, body) => markedView(name, body) }
    val path = location("rsl_base").getPath
    val unsettled = (bodies.map(_._1) ++ Seq("rsl_unmarked", "rsl_parquet", "rsl_missing")).map(n => s"default.$n") ++
      Seq("rsl_base", "rsl_temp", "spark_catalog.default.rsl_base", "rsl_nowhere.rsl_base", path)

    registeredSourceLogs(spark, "default.rsl_base" +: unsettled).keySet shouldBe Set("default.rsl_base")
    refused("default.rsl_union")
    admit("default.rsl_base" +: unsettled.filterNot(_ == "default.rsl_union"): _*)
  }

  it("refuses a projection once its name reaches a broken streaming table") {
    brokenStream("rsl_moved")
    val moved = location("rsl_moved")
    Seq[(String, String => Unit)](
      ("backing table repointed", (mv: String) => sql(s"ALTER TABLE default.${mv}__ivm_data SET LOCATION '$moved'")),
      ("view redefined", (mv: String) => markedView(mv, "SELECT id FROM default.rsl_moved")),
      (
        "view replaced by a table",
        (mv: String) => {
          sql(s"DROP VIEW default.$mv")
          sql(s"CREATE TABLE default.$mv USING DELTA LOCATION '$moved'")
        }
      )
    ).zipWithIndex.foreach { case ((change, rebind), i) =>
      withClue(s"$change: ") {
        val mv = s"rsl_rebound_$i"
        projection(mv)
        admit(s"default.$mv")
        rebind(mv)
        refused(s"default.$mv")
      }
    }
  }

  it("sees a commit that another driver made to a projection's backing table") {
    projection("rsl_foreign")
    admit("default.rsl_foreign")
    markElsewhere("rsl_foreign__ivm_data")
    val cached = DeltaLog.forTable(spark, TableIdentifier("rsl_foreign__ivm_data", Some("default")))
    cached.unsafeVolatileSnapshot.version shouldBe 0L
    refused("default.rsl_foreign")
  }

  it("leaves projections to the analyzer where another catalog can bind their names") {
    projection("rsl_bound")
    val (view, data) = ("default.rsl_bound", "default.rsl_bound__ivm_data")
    val platform     = classOf[RegisteredLogsPlatformCatalog].getName
    val alias        = classOf[RegisteredLogsAliasCatalog].getName
    // A catalog the session registers, the session's current catalog, and the names a registration settles there.
    Seq(
      ("spark_catalog", classOf[DeltaCatalog].getName, "spark_catalog", Set(view, data)),
      ("spark_catalog", platform, "spark_catalog", Set(data)),
      ("default", alias, "spark_catalog", Set(data)),
      ("rsl_catalog", alias, "rsl_catalog", Set(data))
    ).foreach { case (catalog, implementation, current, settled) =>
      withClue(s"$catalog=$implementation, current catalog $current: ") {
        val session = spark.newSession()
        session.conf.set(s"spark.sql.catalog.$catalog", implementation)
        session.catalog.setCurrentCatalog(current)
        registeredSourceLogs(session, Seq(view, data)).keySet shouldBe settled
      }
    }
  }
}
