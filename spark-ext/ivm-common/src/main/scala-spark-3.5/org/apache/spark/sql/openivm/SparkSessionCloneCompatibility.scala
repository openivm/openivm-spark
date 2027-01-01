package org.apache.spark.sql.openivm

import org.apache.spark.sql.SparkSession

private[openivm] object SparkSessionCloneCompatibility {
  def cloneSession(spark: SparkSession): SparkSession = spark.cloneSession()

  def withSqlConfPropagated[A](spark: SparkSession)(body: => A): A =
    org.apache.spark.sql.execution.SQLExecution.withSQLConfPropagated(spark)(body)
}
