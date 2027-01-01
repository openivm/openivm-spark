package org.openivm.spark.commands

import java.util.concurrent.{CyclicBarrier, TimeUnit}

import org.openivm.spark.common.{DeltaTableVersion, FeatureGate}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}
import org.openivm.spark.testkit.TestPools

import scala.concurrent.duration._
import scala.concurrent.{Await, ExecutionContext, Future}

class ConcurrentCreateProofSpec extends IvmParitySpecBase("concurrent-create-proof") with CdfMode {
  private val workers                        = 48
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
      s"PARTITIONED BY (id) REFRESH POLICY INCREMENTAL STRICT AS ${query(index)}"
  private def onEveryWorker[A](body: Int => A)(implicit ec: ExecutionContext): Map[Thread, (Int, A)] = {
    val start = new CyclicBarrier(workers)
    try
      Await
        .result(
          Future.sequence((0 until workers).map { index =>
            Future {
              start.await(5, TimeUnit.MINUTES)
              Thread.currentThread() -> (index, withClue(s"worker $index: ")(body(index)))
            }
          }),
          10.minutes
        )
        .toMap
    finally start.reset()
  }

  it("seals 48 concurrent CREATEs, then isolates restatements and writes on every reused CREATE thread") {
    sql("CREATE TABLE ccproof_empty (id INT, label STRING) USING DELTA")
    sql("CREATE TABLE ccproof_rows (id INT, label STRING) USING DELTA")
    sql("INSERT INTO ccproof_rows VALUES (1, 'one'), (1, 'one'), (2, NULL)")
    TestPools.withPool(workers) { implicit ec: ExecutionContext =>
      val writes = new CyclicBarrier(workers)
      val original =
        try
          CommandConcurrencyInjection.withBeforeCreateDataWrite {
            writes.await(5, TimeUnit.MINUTES)
            ()
          } {
            onEveryWorker { index =>
              sql(declaration(index)).head().getAs[String]("outcome") shouldBe "create_executed"
              val location = mvDataLocation(view(index))
              val snapshot = DeltaTableVersion.requireSnapshot(spark, location)
              snapshot.schema("id").nullable shouldBe false
              snapshot.schema("view_tag").nullable shouldBe false
              snapshot.metadata.configuration(MvCommandHelper.CreateRecoveryWatermarksMarker) shouldBe "true"
              snapshot.version shouldBe (if (index % 6 == 0) 2L else 1L)
              assertMvCorrect(view(index), query(index))
              val token   = snapshot.metadata.configuration(CreateCommitReceipt.TokenKey)
              val receipt = CreateCommitReceipt.read(spark, location, token)
              CreateCommitReceipt.verify(spark, location, token, receipt)
              (location, snapshot, receipt)
            }
          }
        finally writes.reset()
      original.size shouldBe workers
      onEveryWorker { _ =>
        val (index, (location, before, receipt)) = original(Thread.currentThread())
        val token                                = before.metadata.configuration(CreateCommitReceipt.TokenKey)
        sql(declaration(index)).head().getAs[String]("outcome") shouldBe "create_already_exists"
        val table    = s"ccproof_unrelated_$index"
        val expected = s"SELECT $index AS id, 'write_$index' AS label UNION ALL SELECT $index, 'write_$index'"
        sql(s"CREATE TABLE $table USING DELTA AS $expected")
        assertMvCorrect(table, expected)
        val unrelated = DeltaTableVersion.requireSnapshot(spark, table)
        unrelated.metadata.configuration.contains(CreateCommitReceipt.TokenKey) shouldBe false
        CreateRecoveryProof.hasAttempt(spark, unrelated.deltaLog.dataPath.toString) shouldBe false
        val unchanged = DeltaTableVersion.requireSnapshot(spark, location)
        (unchanged.metadata.id, unchanged.version) shouldBe ((before.metadata.id, before.version))
        CreateCommitReceipt.verify(spark, location, token, receipt)
        // The original target defeats the path filter that can mask a thread-local observer leak.
        sql(s"ALTER TABLE delta.`$location` SET TBLPROPERTIES ('ccproof.reusedWorker'='true')")
        val after = DeltaTableVersion.requireSnapshot(spark, location)
        (after.metadata.id, after.version) shouldBe ((before.metadata.id, before.version + 1L))
        after.metadata.configuration(CreateCommitReceipt.TokenKey) shouldBe token
        Seq(false, true).foreach { declaration =>
          val proof = CreateRecoveryProof.stagedPath(spark, location, token, after.version, declaration)
          proof.getFileSystem(spark.sessionState.newHadoopConf()).exists(proof) shouldBe false
        }
        assertMvCorrect(view(index), query(index))
      }.keySet shouldBe original.keySet
    }
    sql("INSERT INTO ccproof_empty VALUES (1, 'one'), (1, 'one'), (2, 'two')")
    refreshMv(view(1))
    assertMvCorrect(view(1), query(1))
  }
}
