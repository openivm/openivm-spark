package org.openivm.spark.common

import org.apache.spark.sql.SparkSession
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

import java.util.concurrent.{Callable, CountDownLatch, Executors, TimeUnit}
import scala.concurrent.duration._
import scala.concurrent.{Await, ExecutionContext, Future}

class DriverHeavyOperationAdmissionSpec extends AnyFunSpec with Matchers with BeforeAndAfterAll {
  private var spark: SparkSession = _

  override def beforeAll(): Unit = startSpark()

  private def startSpark(enabled: Boolean = false): Unit = {
    val builder = SparkSession
      .builder()
      .master("local[2]")
      .appName("openivm-spark-DriverHeavyOperationAdmissionSpec")
      .config("spark.ui.enabled", "false")
      .config(FeatureGate.DriverAdmissionMaxConcurrentKey, "1")
    if (enabled) builder.config(FeatureGate.DriverAdmissionEnabledKey, "true")
    spark = builder.getOrCreate()
  }

  override def afterAll(): Unit =
    if (spark != null) {
      spark.stop()
      SparkSession.clearActiveSession()
      SparkSession.clearDefaultSession()
    }

  describe("DriverHeavyOperationAdmission") {
    it("shares a parent's single permit with its synchronous child but not another command") {
      spark.stop()
      SparkSession.clearActiveSession()
      SparkSession.clearDefaultSession()
      startSpark(enabled = true)
      val pool         = Executors.newFixedThreadPool(2)
      val childEntered = new CountDownLatch(1)
      val peerEntered  = new CountDownLatch(1)
      val release      = new CountDownLatch(1)
      try {
        val parent = pool.submit(new Callable[Unit] {
          override def call(): Unit = DriverHeavyOperationAdmission.withPermit(spark, "parent") {
            intercept[IllegalStateException] {
              DriverHeavyOperationAdmission.withPermit(spark, "failed-child") {
                throw new IllegalStateException("injected child failure")
              }
            }
            DriverHeavyOperationAdmission.withPermit(spark, "child") {
              childEntered.countDown()
              release.await()
            }
          }
        })
        childEntered.await(15, TimeUnit.SECONDS) shouldBe true
        val peer = pool.submit(new Callable[Unit] {
          override def call(): Unit = DriverHeavyOperationAdmission.withPermit(spark, "peer") {
            peerEntered.countDown()
          }
        })
        peerEntered.await(250, TimeUnit.MILLISECONDS) shouldBe false
        release.countDown()
        parent.get(15, TimeUnit.SECONDS)
        peer.get(15, TimeUnit.SECONDS)
        peerEntered.getCount shouldBe 0L
      } finally {
        release.countDown()
        pool.shutdownNow()
        pool.awaitTermination(30, TimeUnit.SECONDS)
        spark.stop()
        SparkSession.clearActiveSession()
        SparkSession.clearDefaultSession()
        startSpark()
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
