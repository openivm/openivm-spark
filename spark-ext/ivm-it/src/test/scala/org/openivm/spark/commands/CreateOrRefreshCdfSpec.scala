package org.openivm.spark.commands

import java.lang.management.ManagementFactory
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path, Paths}
import java.util.concurrent.TimeUnit

import org.apache.spark.sql.{SparkSession, SparkSessionExtensions}
import org.apache.spark.sql.catalyst.analysis.UnresolvedRelation
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.catalyst.rules.Rule
import org.openivm.spark.common.{DeltaTableVersion, MvCatalog, SqlSettingsDigestInput}
import org.openivm.spark.common.rocksdb.StateSyncWriterLeaseSpec

import scala.jdk.CollectionConverters._
import scala.util.Try

private[commands] object CreateOrRefreshStop {
  val source = "default.cor23_source"
  val parent = "default.cor23_parent"
  val child  = "default.cor23_child"
  val query  = s"SELECT k, COUNT(*) AS n FROM $source GROUP BY k"
  val reader = s"SELECT k,n FROM $parent"
  def ddl(full: Boolean, body: String = query): String =
    s"CREATE OR REFRESH MATERIALIZED VIEW $parent TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='${RetypeStopRestart.Hash}') " +
      s"REFRESH POLICY INCREMENTAL STRICT ${if (full) "FULL " else ""}AS $body"

  def generation(spark: SparkSession, view: String): (String, Long) = {
    val id   = spark.sessionState.sqlParser.parseTableIdentifier(view)
    val head = DeltaTableVersion.requireSnapshot(spark, MvCatalog.lookup(spark, id).get.location)
    head.metadata.id -> head.version
  }

  def setup(spark: SparkSession): Unit = {
    spark.sql(s"CREATE TABLE $source(k INT) USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true')")
    spark.sql(s"INSERT INTO $source VALUES (1),(1),(2)")
    spark.sql(ddl(full = false))
    spark.sql(s"CREATE MATERIALIZED VIEW $child AS $reader")
  }

  def main(args: Array[String]): Unit = {
    val root  = Paths.get(args(0))
    val spark = RetypeStopRestart.start(root, 0)
    setup(spark)
    Files.write(
      root.resolve("ids"),
      Seq(generation(spark, parent)._1, generation(spark, child)._1, generation(spark, parent)._2.toString)
        .mkString("\n")
        .getBytes("UTF-8")
    )
    spark.sql(s"INSERT INTO $source VALUES (1),(3)")
    val stop = () => Runtime.getRuntime.halt(73)
    if (args(1) == "before")
      CommandConcurrencyInjection.withBeforeRefreshCapture(stop())(spark.sql(ddl(full = true)).collect())
    else CommandConcurrencyInjection.withBeforeRefreshPublication(stop())(spark.sql(ddl(full = true)).collect())
  }
}

private[commands] class CreateOrRefreshLazySettingsExtension extends (SparkSessionExtensions => Unit) {
  override def apply(extensions: SparkSessionExtensions): Unit =
    extensions.injectPostHocResolutionRule { session =>
      new Rule[LogicalPlan] {
        override def apply(plan: LogicalPlan): LogicalPlan = {
          val readsSource = plan.exists {
            case relation: UnresolvedRelation => relation.multipartIdentifier.lastOption.contains("cor23_source")
            case _                            => false
          } || plan.toString.contains("cor23_source")
          if (readsSource) session.conf.set("spark.sql.openivm.test.lazyDefault", "registered")
          plan
        }
      }
    }
}

private[commands] object CreateOrRefreshFreshJvmProbe {
  import CreateOrRefreshStop._

  def main(args: Array[String]): Unit = {
    val root  = Paths.get(args(0))
    val phase = args(1)
    val spark = RetypeStopRestart.start(
      root,
      if (phase == "record") 0 else 1,
      Seq(classOf[CreateOrRefreshLazySettingsExtension].getName)
    )
    def sql(text: String): Unit = { spark.sql(text).collect(); () }
    try {
      if (phase == "record") {
        spark.conf.set("spark.sql.catalog.iceberg_hadoop", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        spark.conf.set(
          "spark.sql.catalog.iceberg_hadoop.warehouse",
          root.resolve("warm-warehouse").toUri.toString
        )
        spark.conf.set("spark.sql.catalog.openivm_unused", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        sql("CREATE TABLE cor23_cold_columns(k INT) USING DELTA")
        sql("ALTER TABLE cor23_cold_columns ADD COLUMNS (v INT)")
        setup(spark)
        require(
          SqlSettingsDigestInput(spark).get("spark.sql.openivm.test.lazyDefault").contains("registered"),
          "the producer query did not register the test lazy setting"
        )
        Files.write(root.resolve("parent-id"), generation(spark, parent)._1.getBytes(UTF_8))
      } else {
        spark.conf.set("spark.sql.catalog.iceberg_hadoop", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        spark.conf.set(
          "spark.sql.catalog.iceberg_hadoop.warehouse",
          root.resolve("cold-warehouse").toUri.toString
        )
        spark.conf.set("spark.sql.catalog.openivm_unused", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        spark.conf.set("spark.sql.catalog.openivm_unused.extraOption", "set-after-start")
        val expectedId = new String(Files.readAllBytes(root.resolve("parent-id")), UTF_8)
        val meta = MvCatalog
          .lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(parent))
          .get
        val recordedSettings = meta.properties.getOrElse(
          MaterializedViewReplacement.RestatementSettingsKey,
          throw new IllegalStateException("persisted query settings are absent")
        )
        require(
          !FullSourceSnapshot.settingsCandidates(spark).contains(recordedSettings),
          "the cold process unexpectedly had the producer query's lazy setting registered"
        )
        val declaration = spark.sessionState.sqlParser
          .parsePlan(ddl(full = false))
          .asInstanceOf[CreateMaterializedViewCommand]
        MaterializedViewReplacement.requireEquivalent(spark, declaration, meta)
        sql(ddl(full = false))
        require(generation(spark, parent)._1 == expectedId, "equivalent declaration replaced the backing table")
        val expected = spark.sql(query)
        val actual   = spark.table(parent)
        require(expected.exceptAll(actual).count() == 0L, "refresh lost expected rows")
        require(actual.exceptAll(expected).count() == 0L, "refresh introduced unexpected rows")
      }
    } finally spark.stop()
  }
}

class CreateOrRefreshCdfSpec extends RetypeStopRestartScenarios(backing = true) {
  import CreateOrRefreshStop._

  private def inDriver(root: Path, epoch: Int)(check: SparkSession => Unit): Unit = {
    val spark = RetypeStopRestart.start(root, epoch)
    try check(spark)
    finally {
      spark.stop()
      SparkSession.clearActiveSession()
      SparkSession.clearDefaultSession()
    }
  }

  private def exact(spark: SparkSession): Unit = {
    val expected = spark.sql(query)
    Seq(parent, child).foreach { view =>
      val actual = spark.table(view)
      actual.exceptAll(expected).count() shouldBe 0L
      expected.exceptAll(actual).count() shouldBe 0L
    }
  }

  it("proves an equivalent declaration in a fresh JVM") {
    val root = Files.createTempDirectory(Paths.get("target").toAbsolutePath, "cor23-cold-")
    val java = Paths.get(System.getProperty("java.home"), "bin", "java").toString
    val modules = ManagementFactory.getRuntimeMXBean.getInputArguments.asScala
      .filter(arg => arg.startsWith("--add-opens=") || arg.startsWith("--add-exports="))
    Seq("record", "check").foreach { phase =>
      val log = root.resolve(s"$phase.log")
      val process = new ProcessBuilder(
        (Seq(java, "-Xmx2g") ++ modules ++ Seq(
          "-cp",
          System.getProperty("java.class.path"),
          "org.openivm.spark.commands.CreateOrRefreshFreshJvmProbe",
          root.toString,
          phase
        )): _*
      ).redirectErrorStream(true).redirectOutput(log.toFile).start()
      try {
        val finished = process.waitFor(300, TimeUnit.SECONDS)
        val cause = Try(
          Files
            .readAllLines(log, UTF_8)
            .asScala
            .find(line => line.contains("requirement failed") || line.contains("query analysis settings are unproven"))
        ).toOption.flatten
        withClue(s"$phase failed (${cause.getOrElse("see log")}); see $log: ") {
          finished shouldBe true
          process.exitValue() shouldBe 0
        }
      } finally if (process.isAlive) process.destroyForcibly()
    }
  }

  it("forces a full rebuild despite an unchanged hash and refuses a different body or plain target") {
    val root = Files.createTempDirectory(Paths.get("target").toAbsolutePath, "cor23-")
    inDriver(root, 0) { spark =>
      setup(spark)
      val (id, v) = generation(spark, parent)
      spark.sql(ddl(full = true))
      generation(spark, parent) shouldBe (id -> (v + 1))
      val changed = ddl(full = true, body = query.replace("COUNT(*)", "COUNT(*)+1"))
      intercept[IllegalStateException](spark.sql(changed)).getMessage should include("definition")
      generation(spark, parent) shouldBe (id -> (v + 1))
      intercept[IllegalStateException](spark.sql(ddl(full = true).replace(parent, source))).getMessage should include(
        "unowned"
      )
      spark.sql(s"INSERT INTO $source VALUES (3),(3)")
      spark.sql(ddl(full = false))
      spark.sql(s"REFRESH MATERIALIZED VIEW $child")
      exact(spark)
      val state = generation(spark, parent)
      spark.sql(s"DROP TABLE $source")
      spark.sql(s"CREATE TABLE $source(k INT) USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true')")
      intercept[IllegalStateException](spark.sql(ddl(full = true))).getMessage should include("definition")
      generation(spark, parent) shouldBe state
    }
  }

  Seq("before", "after").foreach { point =>
    it(s"recovers the same parent and reader in a cold driver after stopping $point the target commit") {
      val root = Files.createTempDirectory(Paths.get("target").toAbsolutePath, "cor23-")
      stopDriver(root, "org.openivm.spark.commands.CreateOrRefreshStop", point)
      StateSyncWriterLeaseSpec.awaitExpiry(root.resolve("sync"))
      val ids = Files.readAllLines(root.resolve("ids"))
      inDriver(root, 1) { spark =>
        generation(spark, parent) shouldBe (ids.get(0) -> (ids.get(2).toLong + (if (point == "after") 1L else 0L)))
        spark.sql(ddl(full = true))
        spark.sql(s"REFRESH MATERIALIZED VIEW $child")
        exact(spark)
        spark.sql(s"INSERT INTO $source VALUES (3),(3)")
        spark.sql(ddl(full = false))
        spark.sql(s"REFRESH MATERIALIZED VIEW $child")
        exact(spark)
        generation(spark, parent)._1 shouldBe ids.get(0)
        generation(spark, child)._1 shouldBe ids.get(1)
      }
    }
  }
}
