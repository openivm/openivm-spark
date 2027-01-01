package org.openivm.spark.commands

import java.util.concurrent.{CyclicBarrier, TimeUnit}

import org.openivm.spark.common.{DeltaTableVersion, FeatureGate}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}
import org.openivm.spark.testkit.TestPools

import scala.concurrent.duration._
import scala.concurrent.{Await, ExecutionContext, Future}

class ConcurrentCreateProofSpec extends IvmParitySpecBase("concurrent-create-proof") with CdfMode {
  private val workers = 48

  override protected def sparkMaster: String = "local[4]"

  override protected def extraSparkConf: Map[String, String] =
    super.extraSparkConf ++ Map(
      FeatureGate.DriverAdmissionEnabledKey             -> "false",
      FeatureGate.StateSyncAsyncEnabledKey              -> "false",
      "spark.databricks.delta.skipEmptyCommits.enabled" -> "true",
      "spark.databricks.delta.stalenessLimit"           -> "1h"
    )

  private def view(index: Int): String = s"ccproof_mv_$index"

  private def query(index: Int): String = {
    val source = if (index % 6 == 0) "ccproof_rows" else "ccproof_empty"
    s"SELECT id, label, $index AS view_tag FROM $source"
  }

  private def declaration(index: Int): String =
    s"CREATE MATERIALIZED VIEW IF NOT EXISTS ${view(index)} " +
      """TBLPROPERTIES ('openivm.contract.notNullColumns'='["id","view_tag"]') """ +
      "PARTITIONED BY (id) " +
      s"REFRESH POLICY INCREMENTAL STRICT AS ${query(index)}"

  private def onEveryWorker(body: Int => Unit)(implicit ec: ExecutionContext): Map[Thread, Int] = {
    val start = new CyclicBarrier(workers)
    try {
      val tasks = (0 until workers).map { index =>
        Future {
          start.await(5, TimeUnit.MINUTES)
          withClue(s"worker $index: ") { body(index) }
          Thread.currentThread() -> index
        }
      }
      Await.result(Future.sequence(tasks), 10.minutes).toMap
    } finally start.reset()
  }

  it("seals 48 concurrent constrained CREATEs and isolates restatements and unrelated writes on reused workers") {
    spark.conf.get("spark.openivm.changeFeed.mode") shouldBe "cdf"
    sql("CREATE TABLE ccproof_empty (id INT, label STRING) USING DELTA").collect()
    sql("CREATE TABLE ccproof_rows (id INT, label STRING) USING DELTA").collect()
    sql("INSERT INTO ccproof_rows VALUES (1, 'one'), (1, 'one'), (2, NULL)").collect()

    TestPools.withPool(workers) { implicit ec: ExecutionContext =>
      val writes = new CyclicBarrier(workers)
      val originalWorkers =
        try {
          CommandConcurrencyInjection.withBeforeCreateDataWrite {
            // Empty constrained loads prepare an INSERT but skip its commit before the sealing ALTER.
            writes.await(5, TimeUnit.MINUTES)
            ()
          } {
            onEveryWorker { index =>
              sql(declaration(index)).head().getAs[String]("outcome") shouldBe "create_executed"
            }
          }
        } finally writes.reset()
      originalWorkers.size shouldBe workers

      val initial = (0 until workers).map { index =>
        val name     = view(index)
        val location = mvDataLocation(name)
        val snapshot = DeltaTableVersion.requireSnapshot(spark, location)
        withClue(s"$name: ") {
          snapshot.schema("id").nullable shouldBe false
          snapshot.schema("view_tag").nullable shouldBe false
          snapshot.metadata.configuration(MvCommandHelper.CreateRecoveryWatermarksMarker) shouldBe "true"
          snapshot.version shouldBe (if (index % 6 == 0) 2L else 1L)
          assertMvCorrect(name, query(index))
        }
        val token   = snapshot.metadata.configuration(CreateCommitReceipt.TokenKey)
        val receipt = CreateCommitReceipt.read(spark, location, token)
        CreateCommitReceipt.verify(spark, location, token, receipt)
        index -> (location, snapshot.metadata.id, snapshot.version, token, receipt)
      }.toMap

      onEveryWorker { _ =>
        val index = originalWorkers(Thread.currentThread())
        sql(declaration(index)).head().getAs[String]("outcome") shouldBe "create_already_exists"
      }.keySet shouldBe originalWorkers.keySet

      // A separate phase reuses every CREATE thread without sharing a Delta target between writers.
      onEveryWorker { index =>
        val table    = s"ccproof_unrelated_$index"
        val expected = s"SELECT $index AS id, 'write_$index' AS label UNION ALL SELECT $index, 'write_$index'"
        sql(s"CREATE TABLE $table USING DELTA AS $expected").collect()
        assertMvCorrect(table, expected)
        val snapshot = DeltaTableVersion.requireSnapshot(spark, table)
        snapshot.metadata.configuration.contains(CreateCommitReceipt.TokenKey) shouldBe false
        CreateRecoveryProof.hasAttempt(spark, snapshot.deltaLog.dataPath.toString) shouldBe false
      }.keySet shouldBe originalWorkers.keySet

      initial.foreach { case (index, (location, tableId, version, token, receipt)) =>
        withClue(s"${view(index)} after restatement and unrelated writes: ") {
          val snapshot = DeltaTableVersion.requireSnapshot(spark, location)
          snapshot.metadata.id shouldBe tableId
          snapshot.version shouldBe version
          CreateCommitReceipt.verify(spark, location, token, receipt)
          assertMvCorrect(view(index), query(index))
        }
      }

      // The original target defeats the path filter that can mask an observer leak on unrelated writes.
      onEveryWorker { _ =>
        val index                                  = originalWorkers(Thread.currentThread())
        val (location, tableId, version, token, _) = initial(index)
        withClue(s"${view(index)} on its original CREATE worker: ") {
          sql(s"ALTER TABLE delta.`$location` SET TBLPROPERTIES ('ccproof.reusedWorker'='true')").collect()
          val snapshot = DeltaTableVersion.requireSnapshot(spark, location)
          snapshot.metadata.id shouldBe tableId
          snapshot.version shouldBe version + 1L
          snapshot.metadata.configuration(CreateCommitReceipt.TokenKey) shouldBe token
          Seq(false, true).foreach { declaration =>
            val proof = CreateRecoveryProof.stagedPath(spark, location, token, snapshot.version, declaration)
            proof.getFileSystem(spark.sessionState.newHadoopConf()).exists(proof) shouldBe false
          }
          assertMvCorrect(view(index), query(index))
        }
      }.keySet shouldBe originalWorkers.keySet
    }
  }
}
