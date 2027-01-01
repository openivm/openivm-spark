package org.openivm.spark.commands

import java.io.File
import java.nio.file.Files

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{ChangeWatermark, FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

abstract class AnyRowsLimitFixture(slug: String) extends IvmParitySpecBase(slug) with CdfMode {
  protected val gate = "spark.openivm.anyRowsLimit.enabled"

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    FeatureGate.DeltaAutoCompactKey      -> "false"
  )

  override def beforeAll(): Unit = {
    super.beforeAll()
    spark.conf.set(gate, "true")
  }

  protected final class Source(name: String, deletionVectors: Boolean = false, cdf: Boolean = false) {
    val path = new File(warehouseDir, name).getAbsolutePath
    val ref  = s"delta.`$path`"
    val skip = s"$ref WITH ('changeFeedMode'='log', 'skipChangeCommits'='true')"
    spark.sql(
      s"CREATE TABLE $ref (id INT, v INT, live BOOLEAN) USING DELTA " +
        s"TBLPROPERTIES ('delta.enableDeletionVectors'='$deletionVectors','delta.enableChangeDataFeed'='$cdf')"
    )

    def append(rows: String): Unit = spark.sql(s"INSERT INTO $ref VALUES $rows").collect()
    def version: Long              = DeltaLog.forTable(spark, path).update().version
    def body(from: String): String = s"SELECT v FROM $from WHERE live"
    def at(version: Long): DataFrame =
      spark.read.format("delta").option("versionAsOf", version).load(path).where("live").select("v")

    /** Withhold just this test's data files, including removed files still reachable through the log. Metadata reads
      * and all backing-table reads remain available. Restore the original bytes before checking the oracle.
      */
    def withoutPayload[A](run: => A): A = {
      val files = new File(path).listFiles().filter(_.getName.endsWith(".parquet"))
      files should not be empty
      val moved = scala.collection.mutable.ArrayBuffer.empty[(java.nio.file.Path, java.nio.file.Path)]
      try {
        files.foreach { file =>
          val original = file.toPath
          moved += Files.move(original, original.resolveSibling(file.getName + ".unavailable")) -> original
        }
        run
      } finally moved.reverseIterator.foreach { case (hidden, original) => Files.move(hidden, original) }
    }
  }

  protected def create(view: String, body: String): Unit =
    sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $body").collect()

  protected def meta(view: String) = MvCatalog.lookup(spark, TableIdentifier(view)).get

  protected def frontier(view: String): Long = {
    val m = meta(view)
    m.sourceTables should have size 1
    val source = m.sourceTables.head
    m.changeWatermarks.get(source).collect { case ChangeWatermark.DeltaVersion(v) => v }.getOrElse {
      CdfCreateSnapshots.decode(m.properties(CdfCreateSnapshots.Property)).find(_.name == source).get.version
    }
  }

  protected def assertBag(left: DataFrame, right: DataFrame): Unit = {
    left.exceptAll(right).count() shouldBe 0L
    right.exceptAll(left).count() shouldBe 0L
  }

  protected def backing(view: String, version: Long): DataFrame =
    spark.read.format("delta").option("versionAsOf", version).load(mvDataLocation(view)).select("v")

  protected def assertSample(view: String, n: Int, relation: DataFrame): Unit = {
    val held = spark.table(view).select("v")
    held.count() shouldBe math.min(n.toLong, relation.count())
    held.exceptAll(relation).count() shouldBe 0L
    assertBag(backing(view, mvDataVersion(view)), held)
  }

  protected def check(view: String, n: Int, source: Source, expectedCut: Long): Unit = {
    frontier(view) shouldBe expectedCut
    assertSample(view, n, source.at(expectedCut))
  }
}
