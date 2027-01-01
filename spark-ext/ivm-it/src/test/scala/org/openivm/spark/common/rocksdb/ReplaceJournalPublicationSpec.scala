package org.openivm.spark.common.rocksdb

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.functions.col
import org.openivm.spark.commands.{CommandConcurrencyInjection, MaterializedViewReplacement, SimulatedReplaceCrash}
import org.openivm.spark.common.{CdfWatermarkCatalog, FeatureGate, MvCatalog, MvMetadata, StagingCatalog}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

import java.io.{File, IOException}
import java.util.UUID
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicReference
import scala.util.Try

/** Issue #275: a CREATE OR REPLACE journal never reaches a publication without the commit that clears it, and
  * a published journal whose replaced Delta table is gone is refused instead of re-registered onto an empty
  * path. Same-driver sessions, synchronous state sync, then an in-process fresh driver.
  */
abstract class ReplaceJournalPublicationBase(mode: String) extends AnyFunSpec with Matchers with BeforeAndAfterAll {

  private val warehouseDir = {
    val d = new File(s"target/test-warehouse-rjp-$mode-${UUID.randomUUID().toString.take(8)}")
    d.mkdirs()
    d.getAbsolutePath
  }
  private val remote              = new File(warehouseDir, "state-sync-remote")
  private val H1                  = "11111111111111111111111111111111"
  private val H2                  = "22222222222222222222222222222222"
  private var spark: SparkSession = _

  override def beforeAll(): Unit = {
    super.beforeAll()
    spark = SparkSession
      .builder()
      .master("local[4]")
      .appName(s"rjp-$mode")
      .config(
        "spark.sql.extensions",
        "io.delta.sql.DeltaSparkSessionExtension,org.openivm.spark.OpenIvmSparkExtensions"
      )
      .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
      .config(FeatureGate.EnabledKey, "true")
      .config(FeatureGate.ChangeFeedModeKey, mode)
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
      OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(null)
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

  /** Local catalog state is gone; state sync restores the last publication. */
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

  private def guarded(session: SparkSession, view: String, hash: String): String =
    session.sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head().getAs[String]("outcome")

  private def assertRows(view: String, body: String): Unit = {
    val expected = sql(body)
    val actual   = spark.table(view).select(expected.columns.toSeq.map(col): _*)
    actual.exceptAll(expected).count() shouldBe 0
    expected.exceptAll(actual).count() shouldBe 0
  }

  private def stored(db: String): MvMetadata =
    MvCatalog.lookupStored(spark, TableIdentifier("rjp_view", Some(db))).get

  private val gen1 = (src: String) => s"SELECT k, v FROM $src WHERE k > 0"
  private val gen2 = (src: String) => s"SELECT k, v * 10 AS v FROM $src WHERE k > 0"

  private def setup(db: String): (String, String, String) = {
    sql(s"CREATE DATABASE IF NOT EXISTS $db")
    val src   = s"$db.rjp_src"
    val src2  = s"$db.rjp_src2"
    val props = if (mode == "cdf") " TBLPROPERTIES ('delta.enableChangeDataFeed'='true')" else ""
    sql(s"CREATE TABLE $src (k INT, v INT) USING DELTA$props")
    sql(s"CREATE TABLE $src2 (k INT) USING DELTA$props")
    sql(s"INSERT INTO $src VALUES (1, 10), (2, 20), (3, 30)")
    sql(s"INSERT INTO $src2 VALUES (1)")
    mv(s"$db.rjp_view", H1, gen1(src))
    mv(s"$db.rjp_other", H1, s"SELECT count(*) AS n FROM $src2")
    sql(s"INSERT INTO $src2 VALUES (2)")
    (src, s"$db.rjp_view", s"$db.rjp_other")
  }

  /** Crashes a CREATE OR REPLACE to gen2 before it commits, then publishes its journal through another view. */
  private def publishCrashedReplacement(db: String): (String, String, MvMetadata) = {
    val (src, view, other) = setup(db)
    val crash = Try(
      CommandConcurrencyInjection.withBeforeReplacePublication(throw new SimulatedReplaceCrash) {
        mv(view, H2, gen2(src), replace = true)
      }
    )
    crash.failed.toOption.exists(causes(_).exists(_.isInstanceOf[SimulatedReplaceCrash])) shouldBe true
    guarded(spark, other, H1) should not be "failed"
    val journaled = stored(db)
    journaled.properties.keySet should contain(MaterializedViewReplacement.JournalKey)
    (src, view, journaled)
  }

  describe(s"CREATE OR REPLACE journal and state publication ($mode)") {
    it("publishes another session's snapshot only after the replacement commits") {
      val (src, view, other) = setup("rjp1")
      val sessionB           = spark.newSession()
      val refreshB           = new AtomicReference[Try[String]]()
      val replacementThread  = Thread.currentThread()
      var threadB: Thread    = null
      val replaced = Try {
        CommandConcurrencyInjection.withBeforeReplacePublication {
          if (threadB == null) {
            threadB = new Thread(() => refreshB.set(Try(guarded(sessionB, other, H1))))
            threadB.start()
            val deadline = System.nanoTime() + TimeUnit.MINUTES.toNanos(3)
            while (
              refreshB.get() == null && !OpenIvmStateBarrier.publicationAwaitingReplacementForTesting(spark) &&
              System.nanoTime() < deadline
            ) Thread.sleep(20)
            withClue(s"Concurrent publication never waited for the replacement: ${refreshB.get()}. ") {
              OpenIvmStateBarrier.publicationAwaitingReplacementForTesting(spark) shouldBe true
            }
            OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(() =>
              if (Thread.currentThread() eq replacementThread)
                throw new IOException("driver lost before this publication")
            )
          }
        }(mv(view, H2, gen2(src), replace = true))
      }
      threadB.join(120000)
      OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(null)
      replaced.failed.toOption.exists(causes(_).exists(_.isInstanceOf[IOException])) shouldBe true
      refreshB.get().isSuccess shouldBe true
      refreshB.get().get should not be "failed"

      freshDriver()
      guarded(spark, view, H2) should not be "failed"
      val restored = stored("rjp1")
      restored.properties.keySet should not contain MaterializedViewReplacement.JournalKey
      restored.properties.get("dbt.fabricspark.materialized_view.query_hash") shouldBe Some(H2)
      assertRows(view, gen2(src))
      sql(s"INSERT INTO $src VALUES (4, 40)")
      guarded(spark, view, H2) should not be "failed"
      assertRows(view, gen2(src))
    }

    it("refuses a published journal whose replaced Delta table is gone, changing nothing") {
      val (src, view, journaled) = publishCrashedReplacement("rjp2")
      val replaced               = new Path(journaled.location)
      val fs                     = replaced.getFileSystem(spark.sessionState.newHadoopConf())
      fs.delete(replaced, true) shouldBe true

      freshDriver()
      val refresh = Try(sql(s"REFRESH MATERIALIZED VIEW $view").collect())
      refresh.failed.toOption.exists(
        causes(_).exists(e =>
          e.isInstanceOf[IllegalStateException] && String.valueOf(e.getMessage).contains("Nothing was changed")
        )
      ) shouldBe true
      fs.exists(new Path(replaced, "_delta_log")) shouldBe false
      val after = stored("rjp2")
      after.location shouldBe journaled.location
      after.properties.get(MaterializedViewReplacement.JournalKey) shouldBe
        journaled.properties.get(MaterializedViewReplacement.JournalKey)
      // The names still point at the deleted generation; the staged replacement is the data that was kept.
      val newPaths =
        new ObjectMapper().readTree(journaled.properties(MaterializedViewReplacement.JournalKey)).get("newPaths")
      val staged =
        (0 until newPaths.size()).map(newPaths.get(_).asText()).filter(p => fs.exists(new Path(p, "_delta_log")))
      staged should have size 1
      spark.read.format("delta").load(staged.head).createOrReplaceTempView("rjp2_staged")
      assertRows("rjp2_staged", gen2(src))
    }

    it("restores a published journal whose replaced Delta table is intact") {
      val (src, view, _) = publishCrashedReplacement("rjp3")

      freshDriver()
      guarded(spark, view, H1) should not be "failed"
      stored("rjp3").properties.keySet should not contain MaterializedViewReplacement.JournalKey
      assertRows(view, gen1(src))
    }
  }
}

class ReplaceJournalPublicationCdfSpec       extends ReplaceJournalPublicationBase("cdf")
class ReplaceJournalPublicationInterceptSpec extends ReplaceJournalPublicationBase("intercept")
