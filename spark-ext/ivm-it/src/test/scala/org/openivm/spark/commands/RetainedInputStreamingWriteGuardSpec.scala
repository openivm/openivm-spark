package org.openivm.spark.commands

import java.io.File
import java.util.UUID
import java.util.concurrent.{Callable, Executors, TimeUnit}
import java.util.concurrent.atomic.AtomicBoolean
import io.delta.tables.DeltaTable
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.delta.{DeltaOptions, OptimisticTransaction, TransactionExecutionObserver}
import org.apache.spark.sql.delta.sources.DeltaSink
import org.apache.spark.sql.streaming.{OutputMode, Trigger}
import org.openivm.spark.analyzer.{GuardedRetainedInputSink, RetainedInputWriteGuard}
import org.openivm.spark.common.{DeltaTableVersion, FeatureGate, OpenIvmRetainedInputWriteException}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class RetainedInputStreamingWriteGuardSpec extends IvmParitySpecBase("retained-input-stream-write-guard") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    FeatureGate.DeltaAutoCompactKey      -> "false"
  )

  for (mode <- Seq("complete", "append", "batch", "native", "delete")) {
    it(s"guards $mode writes while preserving concurrent append behavior and retained rows") {
      val target = s"riswg_$mode"
      sql(s"CREATE TABLE ${target}_feed (k INT, v BIGINT) USING DELTA")
      sql(s"INSERT INTO ${target}_feed VALUES (2, 20), (3, 30)")
      sql(s"CREATE TABLE $target (k INT, v BIGINT) USING DELTA PARTITIONED BY (k)")
      sql(s"INSERT INTO $target VALUES ${if (mode == "delete") "(1, 10), (2, 20)" else "(1, 10)"}")
      sql(
        s"CREATE MATERIALIZED VIEW ${target}_mv AS SELECT * FROM $target " +
          "WITH ('changeFeedMode'='log', 'skipChangeCommits'='true')"
      )
      val before   = DeltaTableVersion.requireLatest(spark, target)
      val location = DeltaTableVersion.requireSnapshot(spark, target).deltaLog.dataPath
      val feed     = spark.readStream.format("delta").table(s"${target}_feed")
      val data     = if (mode == "complete") feed.groupBy("k").count().withColumnRenamed("count", "v") else feed
      val external = spark.newSession()
      external.conf.set(RetainedInputWriteGuard.EnabledSetting, "true")
      val pool = Executors.newSingleThreadExecutor()
      pool.submit(new Runnable { def run(): Unit = SparkSession.setActiveSession(external) }).get(30, TimeUnit.SECONDS)
      val landed = new AtomicBoolean(false)
      val writer = new TransactionExecutionObserver {
        private var targetTransaction = false
        def startingTransaction(f: => OptimisticTransaction): OptimisticTransaction = {
          val txn = f
          targetTransaction = txn.deltaLog.dataPath == location
          txn
        }
        def preparingCommit[T](f: => T): T = f
        def beginDoCommit(): Unit =
          if (targetTransaction && landed.compareAndSet(false, true)) {
            pool
              .submit(new Callable[Unit] {
                def call(): Unit = {
                  require(OptimisticTransaction.getActive().isEmpty)
                  external
                    .sql(
                      if (mode == "delete") s"DELETE FROM $target WHERE k = 2"
                      else s"INSERT INTO $target VALUES (4, 40)"
                    )
                    .collect()
                  ()
                }
              })
              .get(120, TimeUnit.SECONDS)
          }
        def transactionCommitted(): Unit                = ()
        def transactionAborted(): Unit                  = ()
        def beginBackfill(): Unit                       = ()
        def beginPostCommit(): Unit                     = ()
        def createChild(): TransactionExecutionObserver = this
      }
      try
        MvCommandHelper.withSessionConf(spark, Map(RetainedInputWriteGuard.EnabledSetting -> "true")) {
          def write(): Unit = {
            if (mode == "batch") sql(s"INSERT INTO $target SELECT * FROM ${target}_feed")
            else if (mode == "delete") sql(s"DELETE FROM $target WHERE k = 1")
            else if (mode == "native") {
              val sink = new DeltaSink(
                spark.sqlContext,
                location,
                Seq("k"),
                OutputMode.Append(),
                new DeltaOptions(Map.empty[String, String], spark.sessionState.conf)
              ) {
                override lazy val queryId: String = UUID.randomUUID().toString
              }
              new GuardedRetainedInputSink(sink).addBatch(0L, spark.table(s"${target}_feed"))
            } else {
              val query = data.writeStream
                .format("delta")
                .outputMode(mode)
                .option("checkpointLocation", new File(warehouseDir, s"checkpoint-$mode").toString)
                .trigger(Trigger.AvailableNow())
                .start(DeltaTableVersion.requireSnapshot(spark, target).deltaLog.dataPath.toString)
              try query.awaitTermination(90000L) shouldBe true
              finally query.stop()
            }
          }
          if (mode == "complete" || mode == "delete") {
            val failure = intercept[Exception](TransactionExecutionObserver.withObserver(writer)(write()))
            Iterator
              .iterate[Throwable](failure)(_.getCause)
              .takeWhile(_ != null)
              .exists(error =>
                if (mode == "complete") error.isInstanceOf[OpenIvmRetainedInputWriteException]
                else error.getClass.getSimpleName == "ConcurrentDeleteReadException"
              ) shouldBe true
            DeltaTableVersion.requireLatest(spark, target) shouldBe (before + (if (mode == "delete") 1 else 0))
            assertMvCorrect(target, "SELECT 1 AS k, 10L AS v")
          } else {
            TransactionExecutionObserver.withObserver(writer)(write())
            val commits = if (mode == "append") 1 else 2
            DeltaTableVersion.requireLatest(spark, target) shouldBe before + commits
            DeltaTable
              .forName(spark, target)
              .history(commits)
              .select("isBlindAppend")
              .collect()
              .forall(_.getBoolean(0)) shouldBe true
          }
          landed.get() shouldBe Set("batch", "native", "delete")(mode)
          refreshMv(s"${target}_mv")
          val rows =
            if (mode == "complete") "(1, 10)"
            else if (mode == "delete") "(1, 10), (2, 20)"
            else if (mode == "append") "(1, 10), (2, 20), (3, 30)"
            else "(1, 10), (2, 20), (3, 30), (4, 40)"
          assertMvCorrect(s"${target}_mv", s"SELECT k, CAST(v AS BIGINT) AS v FROM VALUES $rows AS expected(k, v)")
        }
      finally pool.shutdownNow()
    }
  }
}
