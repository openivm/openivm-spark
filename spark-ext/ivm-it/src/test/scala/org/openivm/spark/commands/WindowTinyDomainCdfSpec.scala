package org.openivm.spark.commands

import org.apache.spark.OpenIvmCostCountBus
import org.apache.spark.scheduler.{SparkListener, SparkListenerJobStart, SparkListenerTaskEnd}
import org.apache.spark.sql.execution.{LogicalRDD, QueryExecution}
import org.apache.spark.sql.util.QueryExecutionListener
import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths, StandardOpenOption}
import java.util.concurrent.atomic.AtomicInteger

class WindowTinyDomainCdfSpec extends IvmParitySpecBase("window-tiny-domain") with CdfMode {
  override protected def sparkMaster: String = "local[4]"
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey   -> "false",
    "spark.sql.shuffle.partitions"         -> "16",
    "spark.sql.autoBroadcastJoinThreshold" -> "26214400"
  )

  Seq(false, true).foreach { window =>
    it(s"reuses tiny measured domains without distributed reads (window: $window)") {
      val prefix = if (window) "wtd_window" else "wtd_left"
      sql(s"CREATE TABLE $prefix (id BIGINT, k BIGINT) USING DELTA")
      sql(s"CREATE TABLE ${prefix}_d (k BIGINT, value BIGINT) USING DELTA")
      sql(s"INSERT INTO $prefix SELECT id, id % 100 FROM range(5000)")
      sql(s"INSERT INTO ${prefix}_d SELECT id, id FROM range(100)")
      val rank  = if (window) ", ROW_NUMBER() OVER (PARTITION BY f.k ORDER BY f.id, d.value) AS rn" else ""
      val query = s"SELECT f.id, f.k, d.value$rank FROM $prefix f LEFT JOIN ${prefix}_d d ON f.k=d.k"
      val view  = s"${prefix}_v"
      sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $query")
      val distributedDomains = new AtomicInteger(0)
      (1 to 3).foreach { round =>
        sql(s"UPDATE ${prefix}_d SET value = value + 100 WHERE k IN (1,2,3)")
        val jobs  = new AtomicInteger(0)
        val tasks = new AtomicInteger(0)
        val listener = new SparkListener with QueryExecutionListener {
          override def onJobStart(e: SparkListenerJobStart): Unit = { jobs.incrementAndGet(); () }
          override def onTaskEnd(e: SparkListenerTaskEnd): Unit   = { tasks.incrementAndGet(); () }
          override def onSuccess(name: String, qe: QueryExecution, durationNs: Long): Unit =
            if (name.endsWith("_selected_rows")) {
              val domains = qe.analyzed.collect {
                case r: LogicalRDD if Option(r.rdd.name).exists(_.endsWith("_domain")) => r
              }
              distributedDomains.addAndGet(domains.size)
              ()
            }
          override def onFailure(name: String, qe: QueryExecution, error: Exception): Unit = ()
        }
        val sc = spark.sparkContext
        OpenIvmCostCountBus.drain(sc)
        sc.addSparkListener(listener)
        spark.listenerManager.register(listener)
        val start = System.nanoTime()
        try refreshMv(view)
        finally {
          OpenIvmCostCountBus.drain(sc)
          sc.removeSparkListener(listener)
          spark.listenerManager.unregister(listener)
        }
        val ms = (System.nanoTime() - start) / 1000000L
        sys.env.get("OPENIVM_TINY_DOMAIN_METRICS").foreach { file =>
          val line = s"${spark.version},$window,$round,${jobs.get()},${tasks.get()},$ms\n"
          Files.write(
            Paths.get(file),
            line.getBytes(StandardCharsets.UTF_8),
            StandardOpenOption.CREATE,
            StandardOpenOption.APPEND
          )
        }
        assertMvCorrect(view, query)
      }
      distributedDomains.get() shouldBe 0
    }
  }
}
