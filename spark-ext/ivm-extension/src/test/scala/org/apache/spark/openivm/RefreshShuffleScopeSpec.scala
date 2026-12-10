package org.apache.spark.openivm

import org.apache.spark.{FetchFailed, SparkEnv}
import org.apache.spark.scheduler.{SparkListener, SparkListenerTaskEnd}
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions.col
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

import java.io.File
import java.util.concurrent.atomic.AtomicInteger

class RefreshShuffleScopeSpec extends AnyFunSpec with Matchers with BeforeAndAfterAll {
  private var spark: SparkSession = _

  override def beforeAll(): Unit = {
    super.beforeAll()
    spark = SparkSession
      .builder()
      .master("local[2]")
      .appName("refresh-shuffle-scope")
      .config("spark.ui.enabled", "false")
      .config("spark.sql.shuffle.partitions", "3")
      .getOrCreate()
  }

  override def afterAll(): Unit =
    try {
      spark.stop()
      SparkSession.clearActiveSession()
      SparkSession.clearDefaultSession()
    } finally super.afterAll()

  private def drain(): Unit = spark.sparkContext.listenerBus.waitUntilEmpty(10000L)

  private def shufflesOnDisk(): Set[Int] = {
    def walk(f: File): Seq[File] =
      if (f.isDirectory) Option(f.listFiles()).toSeq.flatten.flatMap(walk) else Seq(f)
    SparkEnv.get.blockManager.diskBlockManager.localDirs.toSeq
      .flatMap(walk)
      .map(_.getName)
      .filter(n => n.startsWith("shuffle_") && n.endsWith(".data"))
      .map(_.split("_")(1).toInt)
      .toSet
  }

  private def grouped(seed: Int): DataFrame =
    spark.range(0, 2000, 1, 4).groupBy((col("id") % (7 + seed)).as("k")).count().orderBy("k")

  /** Run `body` and return its result with the shuffles that appeared on disk meanwhile. */
  private def written[A](body: => A): (A, Set[Int]) = {
    val before = shufflesOnDisk()
    val result = body
    (result, shufflesOnDisk() -- before)
  }

  describe("RefreshShuffleScope") {
    it("deletes the shuffle files written in a scope when it ends") {
      val df     = grouped(0)
      val inside = RefreshShuffleScope(spark.sparkContext) { written(df.collect())._2 }
      inside should not be empty
      drain()
      (shufflesOnDisk() intersect inside) shouldBe empty
    }

    it("leaves shuffle files written outside a scope") {
      val df          = grouped(1)
      val (_, before) = written(df.collect())
      RefreshShuffleScope(spark.sparkContext)(grouped(2).collect())
      drain()
      before should not be empty
      (shufflesOnDisk() intersect before) shouldBe before
      df.count() shouldBe 8L
    }

    it("recomputes a shuffle that is read again after its scope ended") {
      val df              = grouped(3)
      val expected        = grouped(3).collect().toSeq
      val (first, inside) = written(RefreshShuffleScope(spark.sparkContext)(df.collect().toSeq))
      drain()
      (shufflesOnDisk() intersect inside) shouldBe empty
      first shouldBe expected
      val fetchFailures = new AtomicInteger()
      val listener = new SparkListener {
        override def onTaskEnd(event: SparkListenerTaskEnd): Unit = event.reason match {
          case _: FetchFailed => fetchFailures.incrementAndGet(); ()
          case _              => ()
        }
      }
      spark.sparkContext.addSparkListener(listener)
      try df.collect().toSeq shouldBe expected
      finally { drain(); spark.sparkContext.removeSparkListener(listener) }
      // The deleted map output is detected as a fetch failure and its stage is run again.
      fetchFailures.get() should be > 0
    }

    it("keeps the shuffle under a Dataset that is still cached") {
      val cached      = grouped(4).persist()
      val (_, inside) = written(RefreshShuffleScope(spark.sparkContext)(cached.count()))
      drain()
      inside should not be empty
      (shufflesOnDisk() intersect inside) should not be empty
      cached.collect().map(_.getLong(1)).sum shouldBe 2000L
      cached.unpersist(blocking = true)
    }

    it("joins a scope nested in an open one") {
      var nested = Set.empty[Int]
      RefreshShuffleScope(spark.sparkContext) {
        nested = written(RefreshShuffleScope(spark.sparkContext)(grouped(5).collect()))._2
        drain()
        nested should not be empty
        (shufflesOnDisk() intersect nested) shouldBe nested
      }
      drain()
      (shufflesOnDisk() intersect nested) shouldBe empty
    }

    it("returns the body's value and rethrows its failure") {
      RefreshShuffleScope(spark.sparkContext)(grouped(6).collect().toSeq) shouldBe grouped(6).collect().toSeq
      an[IllegalStateException] should be thrownBy RefreshShuffleScope(spark.sparkContext) {
        grouped(6).collect()
        throw new IllegalStateException("boom")
      }
      spark.sparkContext.getLocalProperty("openivm.refresh.shuffleScope") shouldBe null
    }
  }
}
