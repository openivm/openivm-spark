package org.openivm.spark.commands

import java.lang.management.ManagementFactory
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Paths}
import java.util.UUID
import java.util.concurrent.TimeUnit

import scala.jdk.CollectionConverters._

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.FeatureGate
import org.scalatest.funspec.AnyFunSpec

object ReservedCreatePairRecoveryDriver {
  def main(args: Array[String]): Unit = {
    val root  = Paths.get(args(0))
    val phase = args(1)
    val stop  = args(2)
    val spark = SparkSession
      .builder()
      .master("local[1]")
      .appName("reserved-pair-recovery")
      .config("spark.ui.enabled", "false")
      .config("spark.sql.shuffle.partitions", "1")
      .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
      .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
      .config("spark.sql.warehouse.dir", root.resolve("warehouse").toString)
      .config(FeatureGate.StatePathKey, root.resolve("state").toString)
      .getOrCreate()
    try {
      val parent = root.resolve("parent").toUri.toString
      val child  = root.resolve("child").toUri.toString
      val pair = if (phase == "crash") {
        val reserved = ReservedCreate.reservePair(spark, "recovery-definition", parent, child)
        Files.write(root.resolve("token"), reserved.token.getBytes(UTF_8))
        reserved
      } else
        ReservedCreate.recoverPair(
          spark,
          new String(Files.readAllBytes(root.resolve("token")), UTF_8),
          "recovery-definition",
          parent,
          child
        )
      def halt(point: String): Unit = if (phase == "crash" && stop == point) Runtime.getRuntime.halt(73)
      halt("reserved")
      val expected = spark.sql("SELECT CAST(1 AS INT) AS id UNION ALL SELECT CAST(1 AS INT)")
      Seq("child" -> pair.child, "parent" -> pair.parent).foreach { case (role, member) =>
        val log    = DeltaLog.forTable(spark, new Path(member.path))
        val before = log.update()
        if (before.version < 0L) {
          ReservedCreate.write(
            spark,
            member.path,
            expected,
            Map(CreateCommitReceipt.TokenKey -> member.writeToken),
            Nil,
            Nil,
            Set.empty,
            pair.binding,
            "",
            Some(pair)
          )
        } else {
          require(before.version == 0L && before.metadata.id == member.tableId, "Recovered generation changed")
          require(before.metadata.configuration(ReservedCreate.PairKey) == pair.token, "Recovered pair changed")
          CreateCommitReceipt.read(spark, member.path, member.writeToken)
        }
        halt(role)
        val target = log.update()
        require(target.version == 0L && target.metadata.id == member.tableId, "Pair generation was replaced")
        val rows = spark.read.format("delta").load(member.path)
        require(rows.exceptAll(expected).count() == 0L && expected.exceptAll(rows).count() == 0L, "Pair rows differ")
      }
    } finally spark.stop()
  }
}

class ReservedCreatePairRecoverySpec extends AnyFunSpec {
  Seq("reserved", "child", "parent").foreach { point =>
    it(s"reuses exactly the reserved pair after a JVM halt at $point") {
      PairRecoveryJvm.run("org.openivm.spark.commands.ReservedCreatePairRecoveryDriver", point)
    }
  }
}

private[commands] object PairRecoveryJvm {
  def run(driver: String, point: String): Unit = {
    val root = Paths.get("target").toAbsolutePath.resolve(s"reserved-pair-crash-${UUID.randomUUID()}")
    Files.createDirectories(root)
    val java = Paths.get(System.getProperty("java.home"), "bin", "java").toString
    val modules = ManagementFactory.getRuntimeMXBean.getInputArguments.asScala
      .filter(arg => arg.startsWith("--add-opens=") || arg.startsWith("--add-exports="))
    Seq("crash" -> 73, "recover" -> 0).foreach { case (phase, expected) =>
      val log = root.resolve(s"$phase.log")
      val process = new ProcessBuilder(
        (Seq(java, "-Xmx2g") ++ modules ++ Seq(
          "-cp",
          System.getProperty("java.class.path"),
          driver,
          root.toString,
          phase,
          point
        )): _*
      ).redirectErrorStream(true).redirectOutput(log.toFile).start()
      try {
        assert(process.waitFor(300, TimeUnit.SECONDS), s"$phase timed out; see $log")
        assert(process.exitValue() == expected, s"$phase returned ${process.exitValue()}; see $log")
      } finally if (process.isAlive) process.destroyForcibly()
    }
  }
}
