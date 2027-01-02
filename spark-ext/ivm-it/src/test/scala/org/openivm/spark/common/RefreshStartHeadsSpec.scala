package org.openivm.spark.common

import java.io.File
import java.net.URI
import java.util.concurrent.{CountDownLatch, Executors, TimeUnit}

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.actions.RemoveFile
import org.apache.spark.sql.execution.columnar.InMemoryRelation
import org.openivm.spark.parity.base.{InterceptMode, IvmParitySpecBase}

class RefreshStartHeadsSpec extends IvmParitySpecBase("refresh-start-heads") with InterceptMode {

  private def table(name: String): String = {
    spark.sql(s"CREATE TABLE $name (id INT, v INT) USING DELTA")
    spark.sql(s"INSERT INTO $name VALUES (1, 10), (2, 20)")
    DeltaTableVersion.requireSnapshot(spark, name).deltaLog.dataPath.toString
  }

  it("binds only a version it recorded as the latest") {
    val location = table("rsh_bound")
    val heads    = new RefreshStartHeads(spark, "rsh_bound")
    val head     = heads.latest(location)
    spark.sql("INSERT INTO rsh_bound VALUES (3, 30)")
    val older = s"SELECT id FROM delta.`$location` VERSION AS OF ${head - 1}"
    val bound = heads.bind(s"SELECT id FROM delta.`$location` VERSION AS OF $head")
    try {
      bound should not include "VERSION AS OF"
      heads.bind(older) shouldBe older
      spark.sql(bound).collect().map(_.getInt(0)).sorted shouldBe Array(1, 2)
    } finally heads.release()
  }

  it("releases its private snapshot while another query holds a cache builder") {
    val location = table("rsh_busy_cache")
    val heads    = new RefreshStartHeads(spark, "rsh_busy_cache")
    val head     = heads.latest(location)
    val bound    = heads.bind(s"SELECT id FROM delta.`$location` VERSION AS OF $head")
    val name     = bound.split("`")(1)
    val cached   = spark.range(8).toDF("rsh_cached_id").cache()
    val entered  = new CountDownLatch(1)
    val resume   = new CountDownLatch(1)
    val workers  = Executors.newFixedThreadPool(2)
    try {
      val builder = cached.queryExecution.withCachedData.collectFirst { case relation: InMemoryRelation =>
        relation.cacheBuilder
      }.get
      // Spark 3.5 inspects the builder's monitor only after its cache RDD exists.
      builder.cachedColumnBuffers
      val loading = workers.submit(new Runnable {
        override def run(): Unit = builder.synchronized {
          entered.countDown()
          require(resume.await(30, TimeUnit.SECONDS), "cache builder was not released")
        }
      })
      entered.await(10, TimeUnit.SECONDS) shouldBe true
      workers
        .submit(new Runnable {
          override def run(): Unit = heads.release()
        })
        .get(3, TimeUnit.SECONDS)
      spark.sessionState.catalog.getTempView(name) shouldBe None
      loading.isDone shouldBe false
    } finally {
      resume.countDown()
      workers.shutdown()
      workers.awaitTermination(30, TimeUnit.SECONDS)
      heads.release()
      cached.unpersist()
    }
  }

  it("refuses a recorded version whose retired files are gone") {
    val location = table("rsh_vacuumed")
    val heads    = new RefreshStartHeads(spark, "rsh_vacuumed")
    val head     = heads.latest(location)
    spark.sql("INSERT OVERWRITE rsh_vacuumed VALUES (5, 50)")
    val retired = DeltaLog
      .forTable(spark, new Path(location))
      .getChanges(head + 1L, failOnDataLoss = true)
      .flatMap(_._2)
      .collect { case remove: RemoveFile => remove.path }
      .toSeq
    retired should not be empty
    retired.foreach(path => new File(new URI(s"$location/$path")).delete() shouldBe true)
    val refused = intercept[RefreshStartUnavailableException] {
      heads.bind(s"SELECT id FROM delta.`$location` VERSION AS OF $head")
    }
    refused.getMessage should include("REFRESH POLICY AUTO")
    intercept[RefreshStartUnavailableException](heads.rows(location, head))
  }
}
