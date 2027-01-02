package org.apache.spark

import java.util.concurrent.{CountDownLatch, TimeUnit}

import org.apache.spark.util.AccumulatorV2

final class OpenIvmCancellationGate extends AccumulatorV2[Int, Int] {
  private var total                         = 0
  @transient private lazy val merging       = new CountDownLatch(1)
  @transient private lazy val continueMerge = new CountDownLatch(1)

  override def isZero: Boolean       = total == 0
  override def value: Int            = total
  override def reset(): Unit         = total = 0
  override def add(value: Int): Unit = total += value
  override def copy(): OpenIvmCancellationGate = {
    val copied = new OpenIvmCancellationGate
    copied.total = total
    copied
  }

  override def merge(other: AccumulatorV2[Int, Int]): Unit = {
    total += other.value
    if (other.value != 0) {
      merging.countDown()
      require(continueMerge.await(30L, TimeUnit.SECONDS), "Cancellation monitor was not acquired")
    }
  }

  def holdCancellation(sc: SparkContext, returned: CountDownLatch): Unit = {
    require(merging.await(30L, TimeUnit.SECONDS), "Witness result never reached the scheduler")
    // Accumulators merge before JobWaiter receives the witness. cancelTasks takes this monitor afterwards.
    sc.taskScheduler.synchronized {
      continueMerge.countDown()
      returned.await(10L, TimeUnit.SECONDS)
      ()
    }
  }

  def release(): Unit = continueMerge.countDown()
}
