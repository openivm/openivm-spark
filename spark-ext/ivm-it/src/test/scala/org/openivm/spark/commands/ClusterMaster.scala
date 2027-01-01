package org.openivm.spark.commands

import org.openivm.spark.parity.base.{IvmParityMode, IvmParitySpecBase}

import java.io.File
import java.lang.management.ManagementFactory

/** Runs a suite on a driver with a separate executor, where `sparkContext.isLocal` is false, as on a cluster. */
trait ClusterMaster extends IvmParitySpecBase { this: IvmParityMode =>
  override protected def sparkMaster: String = "local-cluster[1,2,1024]"

  override protected def extraSparkConf: Map[String, String] =
    Map("spark.sql.shuffle.partitions" -> "6") ++ super.extraSparkConf ++ Map(
      "spark.executor.extraClassPath" -> sys.props("java.class.path"),
      "spark.executor.extraJavaOptions" -> ManagementFactory.getRuntimeMXBean.getInputArguments.toArray
        .map(_.toString)
        .filter(a => a.startsWith("--add-opens") || a.startsWith("--add-exports"))
        .mkString(" "),
      "spark.executorEnv.JAVA_HOME" -> sys.props("java.home"),
      "spark.executorEnv.SPARK_SCALA_VERSION" -> scala.util.Properties.versionNumberString
        .split('.')
        .take(2)
        .mkString("."),
      "spark.executorEnv.SPARK_SQL_TESTING" -> "1"
    )

  override protected def stopSpark(): Unit = {
    val app = Option(spark).map(_.sparkContext.applicationId)
    try super.stopSpark()
    finally app.foreach(id => deleteDir(new File("work", id)))
  }
}
