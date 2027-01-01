package org.apache.spark.sql.openivm

import org.apache.spark.sql.SparkSession

private[openivm] object SparkSessionCloneCompatibility {
  def cloneSession(spark: SparkSession): SparkSession =
    spark.asInstanceOf[org.apache.spark.sql.classic.SparkSession].cloneSession()

  def withSqlConfPropagated[A](spark: SparkSession)(body: => A): A =
    org.apache.spark.sql.execution.SQLExecution
      .withSQLConfPropagated(spark.asInstanceOf[org.apache.spark.sql.classic.SparkSession])(body)
}
