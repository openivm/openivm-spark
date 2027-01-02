package org.openivm.spark.common

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.openivm.SparkSessionAccess
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

import java.util.concurrent.{CountDownLatch, Executors, TimeUnit}
import scala.concurrent.duration._
import scala.concurrent.{Await, ExecutionContext, Future}

class DriverHeavyOperationAdmissionSpec extends AnyFunSpec with Matchers with BeforeAndAfterAll {
  private var spark: SparkSession = _

  override def beforeAll(): Unit = {
    spark = SparkSession
      .builder()
      .master("local[2]")
      .appName("openivm-spark-DriverHeavyOperationAdmissionSpec")
      .config("spark.ui.enabled", "false")
      .config(FeatureGate.DriverAdmissionMaxConcurrentKey, "1")
      .getOrCreate()
  }

  override def afterAll(): Unit =
    if (spark != null) {
      spark.stop()
      SparkSession.clearActiveSession()
      SparkSession.clearDefaultSession()
    }

  describe("DriverHeavyOperationAdmission") {
    it("reuses a parent's permit for its child while keeping unrelated statements queued") {
      val conf         = SparkSessionAccess.contextConf(spark)
      val previous     = conf.getOption(FeatureGate.DriverAdmissionEnabledKey)
      val pool         = Executors.newFixedThreadPool(2)
      val childEntered = new CountDownLatch(1)
      val release      = new CountDownLatch(1)
      val otherStarted = new CountDownLatch(1)
      val otherEntered = new CountDownLatch(1)
      conf.set(FeatureGate.DriverAdmissionEnabledKey, "true")
      try {
        implicit val ec: ExecutionContext = ExecutionContext.fromExecutorService(pool)
        val first = Future {
          intercept[IllegalStateException] {
            DriverHeavyOperationAdmission.withPermit(spark, "parent") {
              DriverHeavyOperationAdmission.withPermit(spark, "child") {
                childEntered.countDown()
                release.await(5, TimeUnit.SECONDS) shouldBe true
                throw new IllegalStateException("child failed")
              }
            }
          }
        }
        childEntered.await(5, TimeUnit.SECONDS) shouldBe true
        val second = Future {
          otherStarted.countDown()
          DriverHeavyOperationAdmission.withPermit(spark, "independent") {
            otherEntered.countDown()
          }
        }
        otherStarted.await(5, TimeUnit.SECONDS) shouldBe true
        otherEntered.await(200, TimeUnit.MILLISECONDS) shouldBe false
        release.countDown()
        Await.result(first, 10.seconds)
        Await.result(second, 10.seconds)
        otherEntered.getCount shouldBe 0L
      } finally {
        release.countDown()
        pool.shutdownNow()
        pool.awaitTermination(10, TimeUnit.SECONDS)
        previous match {
          case Some(value) => conf.set(FeatureGate.DriverAdmissionEnabledKey, value)
          case None        => conf.remove(FeatureGate.DriverAdmissionEnabledKey)
        }
      }
    }

    it("is a true no-op by default even when maxConcurrent is configured to one") {
      val pool = Executors.newFixedThreadPool(2)
      try {
        implicit val ec: ExecutionContext = ExecutionContext.fromExecutorService(pool)
        val entered                       = new CountDownLatch(2)
        val tasks = (1 to 2).map { _ =>
          Future {
            DriverHeavyOperationAdmission.withPermit(spark, "test") {
              entered.countDown()
              entered.await(5, TimeUnit.SECONDS) shouldBe true
            }
          }
        }

        Await.result(Future.sequence(tasks), 10.seconds)
      } finally {
        pool.shutdown()
        pool.awaitTermination(30, TimeUnit.SECONDS)
      }
    }
  }
}
