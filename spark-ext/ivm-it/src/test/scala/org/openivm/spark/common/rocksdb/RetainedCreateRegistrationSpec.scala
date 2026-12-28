package org.openivm.spark.common.rocksdb

import java.io.IOException
import java.lang.management.ManagementFactory
import java.nio.file.{Files, Paths}
import java.util.concurrent.TimeUnit

import org.apache.spark.SparkException
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{FeatureGate, MvCatalog, OpenIvmStatePaths, RetainedDeltaRows}
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

import scala.jdk.CollectionConverters._
import scala.util.Try

class RetainedCreateRegistrationSpec extends AnyFunSpec with Matchers {
  it("rolls back failed captures and repairs only unpublished retained input, across fresh drivers and sync restore") {
    val root = Files.createTempDirectory(Paths.get("target").toAbsolutePath, "capture-registration-")
    val java = Paths.get(System.getProperty("java.home"), "bin", "java").toString
    val modules = ManagementFactory.getRuntimeMXBean.getInputArguments.asScala.filter(arg =>
      arg.startsWith("--add-opens=") || arg.startsWith("--add-exports=")
    )
    Seq("prepare", "local", "restore", "verify").foreach { phase =>
      val log = root.resolve(s"$phase.log")
      val process = new ProcessBuilder(
        (Seq(java, "-Xmx2g") ++ modules ++ Seq(
          "-cp",
          System.getProperty("java.class.path"),
          "org.openivm.spark.common.rocksdb.RetainedCreateRegistrationProbe",
          root.toString,
          phase
        )): _*
      ).redirectErrorStream(true).redirectOutput(log.toFile).start()
      try
        withClue(s"$phase: $log") {
          process.waitFor(240, TimeUnit.SECONDS) shouldBe true
          process.exitValue() shouldBe (if (phase == "prepare") 73 else 0)
        }
      finally if (process.isAlive) process.destroyForcibly()
    }
  }
}

private[rocksdb] object RetainedCreateRegistrationProbe {
  def main(args: Array[String]): Unit = {
    val root  = Paths.get(args(0))
    val phase = args(1)
    val local = if (phase == "local" || phase == "prepare") "original" else phase
    val spark = SparkSession
      .builder()
      .master("local[1]")
      .appName(s"capture-registration-$phase")
      .config("spark.ui.enabled", "false")
      .config("spark.driver.host", "localhost")
      .config("spark.sql.shuffle.partitions", "1")
      .config(
        "spark.sql.extensions",
        "io.delta.sql.DeltaSparkSessionExtension,org.openivm.spark.OpenIvmSparkExtensions"
      )
      .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
      .config("spark.sql.catalogImplementation", "hive")
      .config("spark.hadoop.javax.jdo.option.ConnectionURL", s"jdbc:derby:;databaseName=$root/metastore;create=true")
      .config("spark.sql.warehouse.dir", root.resolve("warehouse").toString)
      .config(FeatureGate.EnabledKey, "true")
      .config(FeatureGate.ChangeFeedModeKey, "cdf")
      .config(FeatureGate.StatePathKey, root.resolve(local).toString)
      .config(FeatureGate.StateSyncUriKey, root.resolve("remote").toUri.toString)
      .config(FeatureGate.StateSyncIncrementalEnabledKey, "false")
      .config(FeatureGate.StateSyncAsyncEnabledKey, "false")
      .config(FeatureGate.StateSyncWriterLeaseTtlKey, StateSyncWriterLeaseSpec.CrashTtl)
      .getOrCreate()
    try {
      def sql(text: String): Unit    = { spark.sql(text).collect(); () }
      def store(name: String)        = Paths.get(OpenIvmStatePaths.perMvDbPath(spark, name))
      val src                        = "capreg_src"
      val query                      = s"SELECT id FROM $src"
      val options                    = "WITH ('changeFeedMode'='log','skipChangeCommits'='true')"
      def create(name: String): Unit = sql(s"CREATE MATERIALIZED VIEW $name AS $query")
      def exact(name: String): Unit = {
        val actual   = spark.sql(s"SELECT id FROM $name")
        val expected = spark.sql(query)
        require(actual.exceptAll(expected).count() == 0 && expected.exceptAll(actual).count() == 0, name)
      }
      val failures = Seq("io", "runtime", "internal", "map")
      val field    = "dbo.capreg_field"
      def commits = {
        val files = Files.list(root.resolve("remote/.openivm-state-sync/commits"))
        try files.iterator().asScala.map(_.getFileName.toString).filter(_.endsWith(".commit")).toSet
        finally files.close()
      }
      phase match {
        case "prepare" =>
          sql(
            s"CREATE TABLE $src USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true') AS " +
              "SELECT CAST(id % 2 AS INT) AS id, map('k', id) AS payload FROM range(3)"
          )
          failures.foreach { kind =>
            val name = s"capreg_$kind"
            val error = kind match {
              case "io"       => new IOException("capture read failed")
              case "internal" => new SparkException("INTERNAL_ERROR", Map("message" -> "capture read failed"), null)
              case _          => new RuntimeException("capture read failed")
            }
            if (kind == "map") spark.conf.unset(FeatureGate.RetainedCopyEnabledKey)
            else spark.conf.set(FeatureGate.RetainedCopyEnabledKey, "true")
            val projection = if (kind == "map") "id, payload" else "id"
            val failed = RetainedDeltaRows.afterCaptureOpenForTesting.withValue(() => throw error) {
              Try(
                sql(
                  s"CREATE MATERIALIZED VIEW $name REFRESH POLICY INCREMENTAL STRICT AS " +
                    s"SELECT $projection FROM $src $options"
                )
              ).failed.get
            }
            require(Iterator.iterate(failed)(_.getCause).takeWhile(_ != null).exists(_ eq error), failed.toString)
            require(Files.notExists(store(name)), name)
          }
          // Residue from older drivers: both the untouched empty store and one with an unpublished input segment.
          sql("CREATE DATABASE dbo")
          Seq(field, "capreg_staged").foreach { name =>
            val db =
              OpenIvmRocksDBRegistry.getOrOpen(spark, store(name).toString, OpenIvmStatePaths.PerMvColumnFamilies)
            db.withSession(())
          }
          RetainedDeltaRows.append(spark.sql(query), "capreg_staged", "unpublished", 0L, None)
          create("capreg_healthy")
          spark.conf.set(FeatureGate.RetainedCopyEnabledKey, "true")
          RetainedDeltaRows.afterCaptureOpenForTesting.withValue(() => {
            require(Files.isRegularFile(store("capreg_killed").resolve("CURRENT")))
            Runtime.getRuntime.halt(73)
          }) {
            sql(s"CREATE MATERIALIZED VIEW capreg_killed REFRESH POLICY INCREMENTAL STRICT AS $query $options")
          }
        case "local" | "restore" =>
          MvCatalog.ensureTables(spark)
          if (phase == "local") {
            require(Files.isRegularFile(store("capreg_killed").resolve("CURRENT")))
            sql("DROP MATERIALIZED VIEW capreg_killed")
          }
          val target = if (phase == "local") "capreg_staged" else field
          require(Files.isRegularFile(store(target).resolve("CURRENT")), target)
          if (phase == "restore") {
            require(!spark.catalog.tableExists(field) && !spark.catalog.tableExists(field + "__ivm_data"))
            val db =
              OpenIvmRocksDBRegistry.getOrOpen(spark, store(field).toString, OpenIvmStatePaths.PerMvColumnFamilies)
            db.withSession {
              val families = OpenIvmStatePaths.PerMvColumnFamilies.toSet ++ Set("default", "__openivm_txn")
              require(
                db.familyNames == families && families.forall(cf => db.reader.scan(cf, Array.emptyByteArray).isEmpty)
              )
            }
            require(Option(store(field).resolve("openivm-manifests").toFile.list()).forall(_.isEmpty))
          }
          val before = commits
          require(before.nonEmpty)
          val modifier = if (phase == "local") "" else "IF EXISTS "
          sql(s"DROP MATERIALIZED VIEW $modifier$target")
          require((commits -- before).nonEmpty, "DROP did not publish the removal")
          require(Files.notExists(store(target)), target)
          if (phase == "local") require(Files.isRegularFile(store(field).resolve("CURRENT")))
          else require(Files.notExists(store("capreg_staged")))
          exact("capreg_healthy")
        case "verify" =>
          MvCatalog.ensureTables(spark)
          (failures.map("capreg_" + _) ++ Seq(field, "capreg_staged", "capreg_killed")).foreach { name =>
            require(Files.notExists(store(name)), name)
            create(name)
            exact(name)
          }
          require(MvCatalog.lookup(spark, TableIdentifier("capreg_healthy")).nonEmpty)
          exact("capreg_healthy")
          val partial = "capreg_partial"
          val db =
            OpenIvmRocksDBRegistry.getOrOpen(spark, store(partial).toString, OpenIvmStatePaths.PerMvColumnFamilies)
          val key = RocksDBCodec.utf8("name")
          db.withBatch(batch => OpenIvmRocksDBBatchOps.put(db, batch, "meta", key, RocksDBCodec.utf8(partial)))
          require(Try(sql(s"DROP MATERIALIZED VIEW IF EXISTS $partial")).isFailure)
          require(db.get("meta", key).exists(value => RocksDBCodec.fromUtf8(value) == partial))
      }
    } finally spark.stop()
  }
}
