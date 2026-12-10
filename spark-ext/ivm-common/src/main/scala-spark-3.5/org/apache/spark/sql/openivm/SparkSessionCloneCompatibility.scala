package org.apache.spark.sql.openivm

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.execution.SQLExecution

import java.util.concurrent.{ExecutorService, Future}

private[openivm] object SparkSessionCloneCompatibility {
  def cloneSession(spark: SparkSession): SparkSession = spark.cloneSession()

  def submit[A](spark: SparkSession, executor: ExecutorService)(read: => A): Future[A] =
    SQLExecution.withThreadLocalCaptured(spark, executor)(read)
}
