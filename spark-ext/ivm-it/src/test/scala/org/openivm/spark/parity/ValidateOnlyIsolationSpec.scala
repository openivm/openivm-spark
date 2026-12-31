package org.openivm.spark.parity

import java.io.File
import java.util.concurrent.{Callable, CountDownLatch, Executors, TimeUnit}

import org.apache.spark.sql.{Encoders, Row}
import org.openivm.spark.common.{FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{InterceptMode, IvmParitySpecBase}

class ValidateOnlyIsolationSpec extends IvmParitySpecBase("validate-only-isolation") with InterceptMode {

  private def validate(sqlText: String): Row = {
    val rows = spark.sql(sqlText).collect()
    rows.length shouldBe 1
    rows.head
  }

  private def verdict(row: Row): Row = {
    val json = row.getAs[String]("explain")
    spark.read.json(spark.createDataset(Seq(json))(Encoders.STRING)).head()
  }

  private def mvExists(name: String): Boolean =
    MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(name)).isDefined

  private def mvLocationDir(name: String): File = new File(new File(warehouseDir, "_ivm/views"), name)

  it("validates an upstream/downstream DAG with explicit result rows and no materialized state") {
    sql("CREATE TABLE valonly_src (id INT, amount INT) USING DELTA")
    spark.conf.set(FeatureGate.ValidateOnlyKey, "true")
    try {
      val upstream = validate(
        "CREATE MATERIALIZED VIEW valonly_up VALIDATE ONLY AS " +
          "SELECT id, SUM(amount) AS total FROM valonly_src GROUP BY id"
      )
      upstream.getAs[String]("validation_status") shouldBe "validated only: no table created"
      verdict(upstream).getAs[Boolean]("eligible") shouldBe true
      mvExists("valonly_up") shouldBe false
      mvLocationDir("valonly_up").exists() shouldBe false

      val downstream = validate(
        "CREATE MATERIALIZED VIEW valonly_down VALIDATE ONLY AS SELECT id, total FROM valonly_up"
      )
      downstream.getAs[String]("validation_status") shouldBe "validated only: no table created"
      verdict(downstream).getAs[Seq[String]]("source_tables").exists(_.endsWith("valonly_up")) shouldBe true
      mvExists("valonly_down") shouldBe false
      mvLocationDir("valonly_down").exists() shouldBe false

      val refused = validate(
        "CREATE MATERIALIZED VIEW valonly_refused REFRESH POLICY INCREMENTAL STRICT VALIDATE ONLY AS " +
          "SELECT rand() AS sample FROM valonly_src"
      )
      refused.getAs[String]("validation_status") shouldBe "validated only: no table created"
      verdict(refused).getAs[Boolean]("eligible") shouldBe false
      verdict(refused).getAs[String]("reason") should not be empty
      mvExists("valonly_refused") shouldBe false
      mvLocationDir("valonly_refused").exists() shouldBe false
      MvCatalog.listReadOnly(spark) shouldBe empty
    } finally spark.conf.unset(FeatureGate.ValidateOnlyKey)
  }

  it("refuses an unmarked concurrent CREATE instead of returning a validation plan") {
    sql("CREATE TABLE valonly_concurrent_src (id INT) USING DELTA")
    spark.conf.set(FeatureGate.ValidateOnlyKey, "true")
    val ready = new CountDownLatch(2)
    val start = new CountDownLatch(1)
    val pool  = Executors.newFixedThreadPool(2)
    try {
      val validation = pool.submit(new Callable[Row] {
        override def call(): Row = {
          ready.countDown()
          start.await()
          validate(
            "CREATE MATERIALIZED VIEW valonly_concurrent_validated VALIDATE ONLY AS SELECT id FROM valonly_concurrent_src"
          )
        }
      })
      val ordinary = pool.submit(new Callable[String] {
        override def call(): String = {
          ready.countDown()
          start.await()
          try {
            spark
              .sql("CREATE MATERIALIZED VIEW valonly_concurrent_real AS SELECT id FROM valonly_concurrent_src")
              .collect()
            "unmarked CREATE unexpectedly succeeded"
          } catch {
            case error: Exception => Option(error.getMessage).getOrElse("")
          }
        }
      })
      ready.await(10, TimeUnit.SECONDS) shouldBe true
      start.countDown()
      validation.get(120, TimeUnit.SECONDS).getAs[String]("validation_status") shouldBe
        "validated only: no table created"
      val refusal = ordinary.get(120, TimeUnit.SECONDS)
      refusal should include(FeatureGate.ValidateOnlyKey)
      refusal should include("VALIDATE ONLY")
      mvExists("valonly_concurrent_real") shouldBe false
      mvLocationDir("valonly_concurrent_real").exists() shouldBe false
    } finally {
      start.countDown()
      pool.shutdownNow()
      spark.conf.unset(FeatureGate.ValidateOnlyKey)
    }

    sql("CREATE MATERIALIZED VIEW valonly_concurrent_real AS SELECT id FROM valonly_concurrent_src")
    mvExists("valonly_concurrent_real") shouldBe true
    sql("DROP MATERIALIZED VIEW valonly_concurrent_real")
  }

  it("refuses validation in a session with registered materialized views") {
    sql("CREATE TABLE valonly_existing_src (id INT) USING DELTA")
    sql("CREATE MATERIALIZED VIEW valonly_existing AS SELECT id FROM valonly_existing_src")
    spark.conf.set(FeatureGate.ValidateOnlyKey, "true")
    try {
      val error = intercept[Exception] {
        spark
          .sql("CREATE MATERIALIZED VIEW valonly_after_existing VALIDATE ONLY AS SELECT id FROM valonly_existing_src")
          .collect()
      }
      Option(error.getMessage).getOrElse("") should include("no registered materialized views")
      mvExists("valonly_after_existing") shouldBe false
      mvLocationDir("valonly_after_existing").exists() shouldBe false
    } finally {
      spark.conf.unset(FeatureGate.ValidateOnlyKey)
      sql("DROP MATERIALIZED VIEW valonly_existing")
    }
  }
}
