package org.openivm.spark.commands

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path, Paths}
import java.util.UUID

import org.apache.hadoop.fs.{Path => HadoopPath}
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.openivm.spark.common.DeltaTableVersion
import org.openivm.spark.common.rocksdb.StateSyncWriterLeaseSpec

import scala.jdk.CollectionConverters._

private[commands] object ColdCreateProof {
  val view                       = "default.ccp717_view"
  def source(root: Path): String = s"delta.`${root.resolve("source")}`"
  def query(root: Path, skipping: Boolean = false): String = {
    val options = if (skipping) " WITH ('changeFeedMode'='log', 'skipChangeCommits'='true')" else ""
    s"SELECT v FROM ${source(root)}$options WHERE ok"
  }
  def declaration(root: Path, skipping: Boolean = false): String =
    s"CREATE MATERIALIZED VIEW IF NOT EXISTS $view " +
      s"TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa') " +
      s"REFRESH POLICY INCREMENTAL STRICT AS ${query(root, skipping)}"

  def start(root: Path, epoch: Int): SparkSession = {
    val spark = RetypeStopRestart.start(root, epoch)
    spark.sparkContext.setLogLevel("ERROR")
    spark.sparkContext.hadoopConfiguration.set("fs.file.impl", classOf[CreateProofPublicationLocalFs].getName)
    spark.sparkContext.hadoopConfiguration.setBoolean("fs.file.impl.disable.cache", true)
    spark
  }
  def main(args: Array[String]): Unit = {
    val root  = Paths.get(args(0))
    val phase = args(1)
    val spark = start(root, 0)
    spark
      .sql(
        s"CREATE TABLE ${source(root)} (v INT, ok BOOLEAN) USING DELTA " +
          "TBLPROPERTIES ('delta.enableChangeDataFeed'='true')"
      )
      .collect()
    spark.sql(s"INSERT INTO ${source(root)} VALUES (7,true),(7,true),(8,false)").collect()
    val location = MvCommandHelper.mvLocation(spark, spark.sessionState.sqlParser.parseTableIdentifier(view))
    val path     = new HadoopPath(location, CreateProofPublication.finalName)
    val fs       = path.getFileSystem(spark.sessionState.newHadoopConf()).asInstanceOf[CreateProofPublicationLocalFs]
    val fault    = new CreateProofPublication.Fault(fs.pathToFile(path).toPath.toAbsolutePath.normalize())
    CreateProofPublication.watching(fault) {
      CreateRecoveryProof.withPublicationHook { (destination, promoted) =>
        if (destination == path && promoted == (phase == "after")) {
          val target = DeltaTableVersion.requireSnapshot(spark, location)
          Files.write(
            root.resolve("barrier"),
            Seq(
              location,
              target.metadata.id,
              target.version.toString,
              DeltaTableVersion.requireSnapshot(spark, root.resolve("source").toString).version.toString,
              fault.temporaries.last.toString,
              fault.written.toString,
              fault.finalOpens.toString
            ).asJava,
            UTF_8
          )
          Runtime.getRuntime.halt(73)
        }
      }(spark.sql(declaration(root, args(2).toBoolean)).collect())
    }
    throw new IllegalStateException(s"CREATE loss point $phase was not reached")
  }
}

abstract class ColdCreateProofFixture extends StoppedDriverFixture {
  protected def root(label: String): Path =
    Files.createDirectories(Paths.get("target").toAbsolutePath.resolve(s"ccp717-$label-${UUID.randomUUID()}"))
  protected def session[A](directory: Path, epoch: Int = 0)(body: SparkSession => A): A = {
    val spark = ColdCreateProof.start(directory, epoch)
    try body(spark)
    finally {
      spark.stop()
      SparkSession.clearActiveSession()
      SparkSession.clearDefaultSession()
    }
  }
  protected def sameBag(actual: DataFrame, expected: DataFrame): Unit = {
    actual.exceptAll(expected).count() shouldBe 0L
    expected.exceptAll(actual).count() shouldBe 0L
  }
  protected def withoutSourceFiles[A](spark: SparkSession, directory: Path)(body: => A): A = {
    val snapshot = DeltaTableVersion.requireSnapshot(spark, directory.resolve("source").toString)
    val fs       = snapshot.deltaLog.dataPath.getFileSystem(spark.sessionState.newHadoopConf())
    val parked = snapshot.allFiles.collect().toSeq.map { add =>
      val file = new HadoopPath(snapshot.deltaLog.dataPath, add.path)
      file -> new HadoopPath(file.getParent, file.getName + ".withheld")
    }
    parked should not be empty
    parked.foreach { case (file, hidden) => fs.rename(file, hidden) shouldBe true }
    try body
    finally parked.foreach { case (file, hidden) => fs.rename(hidden, file) shouldBe true }
  }
  protected def cold(phase: String, skipping: Boolean)(body: (SparkSession, Path, Seq[String]) => Unit): Unit = {
    val directory = root(phase)
    stopDriver(directory, "org.openivm.spark.commands.ColdCreateProof", phase, skipping.toString)
    val barrier = Files.readAllLines(directory.resolve("barrier"), UTF_8).asScala.toVector
    barrier(2) shouldBe "0"
    barrier(6) shouldBe "0"
    Files.exists(directory.resolve("state-1")) shouldBe false
    StateSyncWriterLeaseSpec.awaitExpiry(directory.resolve("sync"))
    session(directory, 1)(spark => body(spark, directory, barrier))
  }
}

class ColdCreateProofSpec extends CreateProofAdoptionFixture {
  it("cold-adopts only the original declaration, bag and cut before publication")(adoption("before", skipping = false))
}
