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

class TinyDomainCdfSpec extends IvmParitySpecBase("tiny-domain") with CdfMode {
  override protected def sparkMaster: String = "local[4]"
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey   -> "false",
    "spark.sql.shuffle.partitions"         -> "16",
    "spark.sql.autoBroadcastJoinThreshold" -> "26214400"
  )

  Seq(0, 24000).foreach { width =>
    it(s"keeps only completely measured tiny domains local (key width: $width)") {
      val prefix             = s"wtd_left_$width"
      val keyType            = if (width == 0) "BIGINT" else "STRING"
      val keyCount           = if (width == 0) 100 else 10
      val rowCount           = if (width == 0) 5000 else 30
      def key(value: String) = if (width == 0) value else s"repeat(CAST($value AS STRING), $width)"
      sql(s"CREATE TABLE $prefix (id BIGINT, k $keyType) USING DELTA")
      sql(s"CREATE TABLE ${prefix}_d (k $keyType, value BIGINT) USING DELTA")
      sql(s"INSERT INTO $prefix SELECT id, ${key(s"id % $keyCount")} FROM range($rowCount)")
      sql(s"INSERT INTO ${prefix}_d SELECT ${key("id")}, id FROM range($keyCount)")
      val query = s"SELECT f.id, f.k, d.value FROM $prefix f LEFT JOIN ${prefix}_d d ON f.k=d.k"
      val view  = s"${prefix}_v"
      sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $query")
      val distributedDomains = new AtomicInteger(0)
      val selectedPlans      = new AtomicInteger(0)
      (1 to 3).foreach { round =>
        sql(
          s"UPDATE ${prefix}_d SET value = value + 100 WHERE k IN (${Seq(1, 2, 3).map(n => key(n.toString)).mkString(",")})"
        )
        val jobs  = new AtomicInteger(0)
        val tasks = new AtomicInteger(0)
        val listener = new SparkListener with QueryExecutionListener {
          override def onJobStart(e: SparkListenerJobStart): Unit = { jobs.incrementAndGet(); () }
          override def onTaskEnd(e: SparkListenerTaskEnd): Unit   = { tasks.incrementAndGet(); () }
          override def onSuccess(name: String, qe: QueryExecution, durationNs: Long): Unit =
            if (name.endsWith("_selected_rows")) {
              selectedPlans.incrementAndGet()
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
          val line = s"${spark.version},false,$round,${jobs.get()},${tasks.get()},$ms,$width\n"
          Files.write(
            Paths.get(file),
            line.getBytes(StandardCharsets.UTF_8),
            StandardOpenOption.CREATE,
            StandardOpenOption.APPEND
          )
        }
        assertMvCorrect(view, query)
      }
      selectedPlans.get() should be > 0
      if (width == 0) distributedDomains.get() shouldBe 0
      else distributedDomains.get() should be > 0
    }
  }
}
