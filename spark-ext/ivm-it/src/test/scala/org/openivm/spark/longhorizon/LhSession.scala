package org.openivm.spark.longhorizon

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path, Paths, StandardOpenOption}

import org.apache.spark.sql.SparkSession

/** Arguments shared by the harness's per-cycle JVMs: `key=value` pairs. */
final case class LhArgs(values: Map[String, String]) {
  def apply(key: String): String = values.getOrElse(key, throw new IllegalArgumentException(s"missing $key"))
  def get(key: String): Option[String] = values.get(key)

  def root: Path    = Paths.get(apply("root")).toAbsolutePath
  def lane: LhLane  = LhModel.lane(apply("lane"))
  def cycle: Int    = apply("cycle").toInt
  def seed: Long    = values.getOrElse("seed", "1").toLong
  def crash: String = values.getOrElse("crash", "none")
  def jar: String   = values.getOrElse("jar", "current")
}

object LhArgs {
  def parse(args: Array[String]): LhArgs =
    LhArgs(args.iterator.map { arg =>
      val at = arg.indexOf('=')
      require(at > 0, s"expected key=value, got $arg")
      arg.substring(0, at) -> arg.substring(at + 1)
    }.toMap)
}

object LhSession {

  /** A session configured as the product's Fabric runs are, against the lane's warehouse and metastore. */
  def build(root: Path, appName: String, openivm: Boolean, extra: Map[String, String]): SparkSession = {
    val builder = SparkSession
      .builder()
      .master("local[4]")
      .appName(appName)
      .config("spark.ui.enabled", "false")
      .config("spark.driver.host", "localhost")
      .config("spark.driver.bindAddress", "127.0.0.1")
      .config("spark.sql.shuffle.partitions", "4")
      .config("spark.sql.session.timeZone", "UTC")
      .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
      .config("spark.sql.catalogImplementation", "hive")
      .config(
        "spark.hadoop.javax.jdo.option.ConnectionURL",
        s"jdbc:derby:;databaseName=${root.resolve("metastore")};create=true"
      )
      .config("spark.sql.warehouse.dir", root.resolve("warehouse").toString)
      .config("spark.databricks.delta.properties.defaults.enableChangeDataFeed", "true")
      .config("spark.databricks.delta.properties.defaults.enableDeletionVectors", "true")
      // Simulated days pass in minutes: scale Delta's retention windows to the harness's cycle time.
      .config("spark.databricks.delta.properties.defaults.logRetentionDuration", "interval 120 minutes")
      .config("spark.databricks.delta.properties.defaults.deletedFileRetentionDuration", "interval 28 minutes")
      .config("spark.databricks.delta.retentionDurationCheck.enabled", "false")
      .config(
        "spark.sql.extensions",
        if (openivm) "io.delta.sql.DeltaSparkSessionExtension,org.openivm.spark.OpenIvmSparkExtensions"
        else "io.delta.sql.DeltaSparkSessionExtension"
      )
    extra.foreach { case (key, value) => builder.config(key, value) }
    builder.getOrCreate()
  }

  def appendLine(file: Path, line: String): Unit = {
    Files.createDirectories(file.getParent)
    Files.write(
      file,
      (line + "\n").getBytes(UTF_8),
      StandardOpenOption.CREATE,
      StandardOpenOption.APPEND,
      StandardOpenOption.SYNC
    )
    ()
  }

  /** A JSON string literal. */
  def q(text: String): String =
    if (text == null) "null"
    else {
      val out = new StringBuilder("\"")
      text.foreach {
        case '"'           => out.append("\\\"")
        case '\\'          => out.append("\\\\")
        case '\n'          => out.append("\\n")
        case '\r'          => out.append("\\r")
        case '\t'          => out.append("\\t")
        case c if c < ' ' => out.append("\\").append("u").append("%04x".format(c.toInt))
        case c             => out.append(c)
      }
      out.append('"').toString
    }

  def json(fields: Seq[(String, Any)]): String =
    fields
      .map {
        case (key, null)          => s"${q(key)}:null"
        case (key, None)          => s"${q(key)}:null"
        case (key, Some(value))   => s"${q(key)}:${render(value)}"
        case (key, value)         => s"${q(key)}:${render(value)}"
      }
      .mkString("{", ",", "}")

  private def render(value: Any): String = value match {
    case number: Int     => number.toString
    case number: Long    => number.toString
    case number: Double  => number.toString
    case flag: Boolean   => flag.toString
    case text: String    => q(text)
    case other           => q(String.valueOf(other))
  }

  def chain(error: Throwable): Seq[Throwable] =
    Iterator.iterate(error)(_.getCause).takeWhile(_ != null).take(12).toVector

  /** Removes `file` and everything under it, as a fresh VM starts without the last run's local files. */
  def wipe(file: java.io.File): Unit = {
    if (file.isDirectory) Option(file.listFiles()).toVector.flatten.foreach(wipe)
    file.delete()
    ()
  }

  def describe(error: Throwable): String =
    chain(error).map(e => s"${e.getClass.getName}: ${String.valueOf(e.getMessage).take(600)}").mkString(" <- ")
}
