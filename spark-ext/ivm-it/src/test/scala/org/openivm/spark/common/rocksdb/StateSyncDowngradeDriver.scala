package org.openivm.spark.common.rocksdb

import org.apache.spark.sql.SparkSession

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths}

import scala.jdk.CollectionConverters._

/** One Spark application of [[StateSyncDowngradeCompatibilitySpec]]: settings from `key=value` lines, then statements
  * separated by `;` lines. It uses only Spark APIs, so it runs as well against an earlier OpenIVM assembly as against
  * this build.
  */
object StateSyncDowngradeDriver {
  def main(args: Array[String]): Unit = {
    val settings = Files.readAllLines(Paths.get(args(0))).asScala.filter(_.contains("=")).map { line =>
      line.take(line.indexOf('=')) -> line.drop(line.indexOf('=') + 1)
    }
    val builder = SparkSession.builder().master("local[1]").appName("openivm-state-sync-downgrade")
    settings.foreach { case (key, value) => builder.config(key, value) }
    val spark = builder.getOrCreate()
    try
      new String(Files.readAllBytes(Paths.get(args(1))), StandardCharsets.UTF_8)
        .split("\n;\n")
        .map(_.trim)
        .filter(_.nonEmpty)
        .foreach(statement => spark.sql(statement).collect())
    finally spark.stop()
  }
}
