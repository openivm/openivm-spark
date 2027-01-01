package org.openivm.spark.common.rocksdb

import java.io.File
import java.nio.file.{Files, Path}

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.{OptimisticTransaction, TransactionExecutionObserver}
import org.openivm.spark.analyzer.DeltaWriteTransactions
import org.openivm.spark.commands.CommandConcurrencyInjection
import org.openivm.spark.common.{CdfWatermarkCatalog, FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import scala.jdk.CollectionConverters._

class PostCommitWriterLeaseSpec extends IvmParitySpecBase("post-commit-writer-lease") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncUriKey ->
      new File(warehouseDir, "writer-lease-default").getAbsoluteFile.toURI.toString,
    FeatureGate.StateSyncAsyncEnabledKey    -> "false",
    FeatureGate.StateSyncWriterLeaseWaitKey -> "0"
  )

  private def markers(root: Path): Seq[String] = {
    val entries = Files.list(root.resolve(".openivm-state-sync").resolve("commits"))
    try entries.iterator().asScala.map(_.getFileName.toString).toVector.sorted
    finally entries.close()
  }

  private def scenario(slug: String)(body: (Path, String, StateSyncWriterLease) => Unit): Unit = {
    val root = Files.createDirectories(new File(warehouseDir, slug).getAbsoluteFile.toPath).toRealPath()
    OpenIvmRocksDBRegistry.closeAll()
    deleteDir(new File(warehouseDir, "_openivm"))
    OpenIvmStateSync.resetForTesting()
    OpenIvmStateSync.setStateSyncUriHookForTesting(_ => Some(root.toUri.toString))
    try {
      OpenIvmStateSync.maybeRestore(spark)
      val mv = s"pcwl_$slug"
      sql(s"CREATE TABLE ${mv}_src (id INT) USING DELTA")
      sql(s"INSERT INTO ${mv}_src VALUES (1)")
      sql(
        s"CREATE MATERIALIZED VIEW $mv AS SELECT id FROM ${mv}_src " +
          "WITH ('changeFeedMode'='log','skipChangeCommits'='true')"
      ).collect()
      sql(s"INSERT INTO ${mv}_src VALUES (2)")
      body(root, mv, OpenIvmStateSync.writerLeaseForTesting(spark).get)
    } finally {
      OpenIvmStateSync.releaseWriterLeases(None)
      OpenIvmStateSync.setStateSyncUriHookForTesting(null)
    }
  }

  private def failProof(mv: String)(takeover: => Unit): Exception = {
    val before  = MvCatalog.lookup(spark, TableIdentifier(mv)).get
    val cursors = CdfWatermarkCatalog.getAll(spark, mv, before.sourceTables)
    val failure = intercept[Exception] {
      CommandConcurrencyInjection.withBeforeRefreshFinalize {
        mvDataVersion(mv) should be > before.lastVersion
        assertMvCorrect(mv, s"SELECT id FROM ${mv}_src")
        // An independent target commit has no transaction proof belonging to the suspended refresh.
        spark
          .newSession()
          .sql(s"ALTER TABLE delta.`${before.location}` SET TBLPROPERTIES ('test.marker'='peer')")
          .collect()
        takeover
      }(refreshMv(mv))
    }
    MvCatalog.lookup(spark, TableIdentifier(mv)).get shouldBe before
    CdfWatermarkCatalog.getAll(spark, mv, before.sourceTables) shouldBe cursors
    assertMvCorrect(mv, s"SELECT id FROM ${mv}_src")
    failure
  }

  Seq(false, true).foreach { noticed =>
    it(s"reports the current holder after a post-commit takeover, with background detection=$noticed") {
      scenario(if (noticed) "noticed" else "takeover") { (root, mv, own) =>
        val published = markers(root)
        val successor =
          StateSyncWriterLeaseSpec.lease(root, "successor", 60000L, () => System.currentTimeMillis() + 3600000L)
        val latest =
          StateSyncWriterLeaseSpec.lease(root, "latest", 60000L, () => System.currentTimeMillis() + 7200000L)
        try {
          val failure = failProof(mv) {
            own.synchronized {
              successor.acquire(None)
              if (noticed) {
                intercept[StateSyncWriterException](own.renew()).errorClass shouldBe StateSyncWriterException.LeaseLost
                latest.acquire(None)
              }
            }
          }
          val refused = Iterator
            .iterate[Throwable](failure)(_.getCause)
            .takeWhile(_ != null)
            .collectFirst { case e: StateSyncWriterException => e }
            .getOrElse(fail("expected lease loss", failure))
          refused.errorClass shouldBe StateSyncWriterException.LeaseLost
          refused.sqlState shouldBe "40001"
          refused.retryable shouldBe true
          refused.holder.map(_.applicationId) shouldBe Some(if (noticed) "latest" else "successor")
          markers(root) shouldBe published
        } finally {
          latest.release()
          successor.release()
        }
      }
    }
  }

  it("distinguishes writer takeover from an independent target advance before the write transaction opens") {
    Seq(false, true).foreach { takeover =>
      scenario(if (takeover) "pre_lost" else "pre_held") { (root, mv, _) =>
        val before    = MvCatalog.lookup(spark, TableIdentifier(mv)).get
        val published = markers(root)
        val successor =
          StateSyncWriterLeaseSpec.lease(root, "successor", 60000L, () => System.currentTimeMillis() + 3600000L)
        val peer     = spark.newSession()
        var advanced = false
        val observer = new TransactionExecutionObserver {
          def startingTransaction(f: => OptimisticTransaction): OptimisticTransaction = {
            if (
              !advanced && SparkSession.active.conf
                .getOption("spark.databricks.delta.write.txnAppId")
                .exists(_.startsWith("openivm.inputs."))
            ) {
              advanced = true
              DeltaWriteTransactions.asAnotherWriter {
                peer.sql(s"ALTER TABLE delta.`${before.location}` SET TBLPROPERTIES ('test.marker'='peer')").collect()
              }
              if (takeover) successor.acquire(None)
            }
            f
          }
          def preparingCommit[T](f: => T): T              = f
          def beginDoCommit(): Unit                       = ()
          def beginBackfill(): Unit                       = ()
          def beginPostCommit(): Unit                     = ()
          def transactionCommitted(): Unit                = ()
          def transactionAborted(): Unit                  = ()
          def createChild(): TransactionExecutionObserver = this
        }
        try {
          def run(): Unit = TransactionExecutionObserver.withObserver(observer)(refreshMv(mv))
          if (takeover) {
            val failure = intercept[StateSyncWriterException](run())
            failure.errorClass shouldBe StateSyncWriterException.LeaseLost
            failure.sqlState shouldBe "40001"
            failure.retryable shouldBe true
            failure.holder.map(_.applicationId) shouldBe Some("successor")
          } else intercept[IllegalStateException](run()).getMessage should include("MV target changed before its write")
          advanced shouldBe true
          mvDataVersion(mv) shouldBe before.lastVersion + 1L
          MvCatalog.lookup(spark, TableIdentifier(mv)).get shouldBe before
          assertMvCorrect(mv, "SELECT 1 AS id")
          markers(root) shouldBe published
        } finally successor.release()
      }
    }
  }

  it("keeps an unproven target commit non-retryable while the writer still holds its lease") {
    scenario("held") { (root, mv, own) =>
      val published = markers(root)
      val token     = own.tenure
      val failure   = failProof(mv) {}
      failure shouldBe a[IllegalArgumentException]
      failure.getMessage should include("Delta subscription write has no unique transaction proof")
      own.confirm()
      own.held shouldBe true
      own.tenure shouldBe token
      markers(root) shouldBe published
    }
  }
}
