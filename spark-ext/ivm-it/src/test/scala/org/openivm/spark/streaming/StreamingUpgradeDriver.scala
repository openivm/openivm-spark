package org.openivm.spark.streaming

import org.apache.spark.sql.SparkSession

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths}

import scala.jdk.CollectionConverters._

/** One Spark application of [[StreamingUpgradeCompatibilitySpec]]: settings from `key=value` lines, then statements
  * separated by `;` lines. A statement starting with `RUN ` starts a streaming table and drains it. It uses only Spark
  * APIs, so it runs as well against an earlier OpenIVM assembly as against this build.
  */
object StreamingUpgradeDriver {
  def main(args: Array[String]): Unit = {
    val settings = Files.readAllLines(Paths.get(args(0))).asScala.filter(_.contains("=")).map { line =>
      line.take(line.indexOf('=')) -> line.drop(line.indexOf('=') + 1)
    }
    val builder = SparkSession.builder().master("local[1]").appName("openivm-streaming-upgrade")
    settings.foreach { case (key, value) => builder.config(key, value) }
    val spark = builder.getOrCreate()
    try
      new String(Files.readAllBytes(Paths.get(args(1))), StandardCharsets.UTF_8)
        .split("\n;\n")
        .map(_.trim)
        .filter(_.nonEmpty)
        .foreach { statement =>
          if (statement.startsWith("RUN ")) {
            val query = spark.streams.get(spark.sql(statement.drop(4)).head().getAs[String]("query_id"))
            try query.processAllAvailable()
            finally query.stop()
          } else spark.sql(statement).collect()
        }
    finally spark.stop()
  }
}
