package org.openivm.spark.commands

import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{FeatureGate, MvCatalog, StreamingDependencyCatalog}
import org.openivm.spark.parity.base.{InterceptMode, IvmParitySpecBase}
import org.openivm.spark.streaming.{StreamingPathFault, StreamingTableMetadata, StreamingTableTarget}

import java.io.File

class StreamingV2CreateAdmissionSpec extends IvmParitySpecBase("streaming-v2-create") with InterceptMode {
  override protected def extraSparkConf: Map[String, String] =
    Map(FeatureGate.StreamingCheckpointArchiveUriKey -> new File(warehouseDir, "archive").toURI.toString)

  private val opaque = "SELECT id FROM sv2_parquet"

  override def beforeAll(): Unit = {
    super.beforeAll()
    StreamingPathFault.install(spark)
    val path = new File(warehouseDir, "opaque-parquet").getPath
    sql("SELECT 9 AS id UNION ALL SELECT 9 AS id").write.parquet(path)
    val v1       = "spark.sql.sources.useV1SourceList"
    val previous = spark.conf.get(v1)
    spark.conf.set(v1, "")
    try spark.read.parquet(path).createOrReplaceTempView("sv2_parquet")
    finally spark.conf.set(v1, previous)
    MvCommandHelper.readDeltaPaths(spark.sql(opaque).queryExecution.analyzed) shouldBe None
  }

  private def declare(table: String, rebuild: Boolean = false): Unit = {
    val options = if (rebuild) " OPTIONS ('onQueryChange'='rebuild')" else ""
    val value   = if (rebuild) "id + 10" else "id"
    val id = sql(s"CREATE STREAMING TABLE $table$options AS SELECT $value AS id FROM STREAM ${table}_src")
      .head()
      .getAs[String]("query_id")
    val writer = spark.streams.get(id)
    try writer.processAllAvailable()
    finally writer.stop()
  }

  private def seed(table: String): StreamingTableTarget = {
    sql(s"CREATE TABLE ${table}_src USING DELTA AS SELECT 1 AS id").collect()
    declare(table)
    val parent = StreamingTableMetadata.resolveDeltaTarget(spark, Seq(table), requireTableIdMarker = true)
    sql(s"CREATE TABLE ${table}_alias USING DELTA LOCATION '${parent.dataPath}'").collect()
    parent
  }

  private def mixed(parent: StreamingTableTarget): Seq[String] =
    Seq(parent.sqlIdentifier, s"${parent.name.last}_alias", s"delta.`${parent.dataPath}`")
      .map(source => s"SELECT id FROM $source UNION ALL $opaque")

  private def create(name: String, body: String): Unit =
    sql(s"CREATE MATERIALIZED VIEW $name REFRESH POLICY FULL AS $body").collect()

  it("admits healthy V2 reads and mixed named, alias and path reads with conservative lifecycle locks") {
    create("sv2_only", opaque)
    assertMvCorrect("sv2_only", "SELECT 9 AS id UNION ALL SELECT 9 AS id")
    val meta    = MvCatalog.lookup(spark, TableIdentifier("sv2_only")).get
    val mvKey   = MvCommandHelper.deltaPathLockKey(MvCommandHelper.mvBackingIdentity(spark, meta).get._1)
    val parent  = seed("sv2_live")
    var checked = false
    CommandConcurrencyInjection.withBeforeCreateBody {
      Seq(mvKey, parent.identity).foreach { key =>
        intercept[IllegalStateException](
          RefreshMutex.withLock(key)(fail(s"Missing read lock on $key"))
        ).getMessage should include("Cannot upgrade a held lifecycle read lock")
      }
      checked = true
    }(create("sv2_guarded", opaque))
    checked shouldBe true
    mixed(parent).zipWithIndex.foreach { case (body, i) =>
      val name = s"sv2_mixed_$i"
      create(name, body)
      assertMvCorrect(name, "SELECT 1 AS id UNION ALL SELECT 9 AS id UNION ALL SELECT 9 AS id")
    }
    // Conservative locks are not a substitute for verifying a concrete source's generation.
    val record = StreamingDependencyCatalog.lookup(spark, parent.identity).get
    StreamingDependencyCatalog.removeTargetRecordForTesting(spark, parent.identity)
    try
      intercept[AnalysisException](create("sv2_unverified", mixed(parent).last)).getMessage should include(
        "missing durable dependency metadata"
      )
    finally StreamingDependencyCatalog.publish(spark, record)
  }

  it("rechecks V2 reads under lock and retains concrete Delta guards when only a reset sibling survives") {
    val table  = "sv2_pending"
    val parent = seed(table)
    StreamingPathFault.failNextRename(_.contains(s"/${StreamingTableMetadata.ResetIndexDirectory}/"))
    try intercept[Exception](declare(table, rebuild = true)).getMessage should include("Injected failure")
    finally StreamingPathFault.disarm()
    val sibling = StreamingTableMetadata.resetIntentPath(spark, parent)
    val fs      = sibling.getFileSystem(spark.sessionState.newHadoopConf())
    val held    = sibling.suffix(".held")
    fs.rename(sibling, held) shouldBe true
    CommandConcurrencyInjection.withBeforeCreateBody {
      fs.rename(held, sibling) shouldBe true
    } {
      intercept[AnalysisException](create("sv2_guarded_late", opaque)).getMessage should include(
        "has a pending rebuild"
      )
    }
    mixed(parent).zipWithIndex.foreach { case (body, i) =>
      val name = s"sv2_late_$i"
      intercept[AnalysisException](create(name, body)).getMessage should include(
        s"${parent.identity}' has a pending rebuild"
      )
      MvCatalog.lookup(spark, TableIdentifier(name)) shouldBe None
    }
    declare(table, rebuild = true)
    assertMvCorrect(table, "SELECT 11 AS id")
  }

  it("refuses opaque reads during an unpublished replacement or a pending DROP without a target record") {
    val table  = "sv2_unlinked"
    val parent = seed(table)
    StreamingPathFault.failNextRename(_.endsWith(s"/${StreamingTableMetadata.DefinitionFile}"))
    try intercept[Exception](declare(table, rebuild = true)).getMessage should include("Injected failure")
    finally StreamingPathFault.disarm()
    StreamingDependencyCatalog.lookup(spark, parent.identity) shouldBe None
    intercept[AnalysisException](create("sv2_wait", opaque)).getMessage should include("has a pending rebuild")
    declare(table, rebuild = true)
    StreamingPathFault.failNextDelete(_.contains("/_openivm-streaming-drops-v1/"))
    val drop = s"DROP STREAMING TABLE IF EXISTS $table"
    try intercept[Exception](sql(drop).collect()).getMessage should include("Injected failure")
    finally StreamingPathFault.disarm()
    StreamingDependencyCatalog.removeTargetRecordForTesting(spark, parent.identity)
    intercept[AnalysisException](create("sv2_wait", opaque)).getMessage should include("retry DROP")
    sql(drop).head().getAs[String]("status") shouldBe "dropped"
    create("sv2_wait", opaque)
    assertMvCorrect("sv2_wait", "SELECT 9 AS id UNION ALL SELECT 9 AS id")
  }
}
