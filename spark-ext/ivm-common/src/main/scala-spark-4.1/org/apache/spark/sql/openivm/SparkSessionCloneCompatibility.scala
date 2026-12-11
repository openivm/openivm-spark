package org.apache.spark.sql.openivm

import java.util.concurrent.{ExecutorService, Future}

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.execution.SQLExecution

private[openivm] object SparkSessionCloneCompatibility {
  def cloneSession(spark: SparkSession): SparkSession =
    spark.asInstanceOf[org.apache.spark.sql.classic.SparkSession].cloneSession()

  def submit[A](spark: SparkSession, pool: ExecutorService)(body: => A): Future[A] =
    SQLExecution.withThreadLocalCaptured(spark.asInstanceOf[org.apache.spark.sql.classic.SparkSession], pool)(body)
}
