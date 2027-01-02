package org.apache.spark.scheduler

import org.apache.spark.SparkContext

object OpenIvmJobIds {
  def next(context: SparkContext): Int = context.dagScheduler.numTotalJobs
}
