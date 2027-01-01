package org.openivm.spark.common.rocksdb

import java.io.File

import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.commands.DeltaInputPlan
import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}
import org.openivm.spark.streaming.{StreamingTableManifest, StreamingTableMetadata}

/** A streaming table that retains a static Delta lookup pins its input scope in its checkpoint. A new application
  * resumes it wherever it keeps its OpenIVM state; one that cannot prove it continues the stream refuses, names the
  * remedy and changes nothing (#511).
  */
class StatePathStreamSpec extends IvmParitySpecBase("state-path-stream") with CdfMode {
  private val remote = new File(warehouseDir, "remote")

  private def conf(local: Option[String], synced: Boolean = true): Map[String, String] =
    Map(
      FeatureGate.StateSyncAsyncEnabledKey          -> "false",
      FeatureGate.StreamingCheckpointArchiveUriKey  -> new File(warehouseDir, "archive").toURI.toString,
      "spark.sql.catalogImplementation"             -> "hive",
      "spark.hadoop.javax.jdo.option.ConnectionURL" -> s"jdbc:derby:;databaseName=$warehouseDir/metastore;create=true"
    ) ++ (if (synced) Map(FeatureGate.StateSyncUriKey -> remote.toURI.toString) else Map.empty) ++
      local.map(dir => FeatureGate.StatePathKey -> new File(warehouseDir, dir).getAbsolutePath)

  override protected def extraSparkConf: Map[String, String] = conf(None)

  override def afterAll(): Unit =
    try if (spark != null) spark.streams.active.foreach(_.stop())
    finally super.afterAll()

  // A new application whose local state root is `local`, or the emptied default one.
  private def nextRun(local: Option[String], synced: Boolean = true): Unit = {
    spark.streams.active.foreach(_.stop())
    stopSpark()
    OpenIvmRocksDBRegistry.closeAll()
    OpenIvmStateSync.resetForTesting()
    DeltaLog.clearCache()
    deleteDir(new File(warehouseDir, "_openivm"))
    startSpark(conf(local, synced))
  }

  private def declaration(prefix: String): String =
    s"CREATE STREAMING TABLE ${prefix}_st TBLPROPERTIES ('delta.enableChangeDataFeed'='true') AS " +
      s"SELECT e.id, d.label FROM STREAM(${prefix}_src) WITH ('changeFeedMode'='log') e " +
      s"JOIN (SELECT id, label FROM ${prefix}_labels WITH ('changeFeedMode'='log', 'skipChangeCommits'='true')) d " +
      "ON e.id = d.id"

  // dbt's statement for the stream in a run: it resumes the stream, which drains what arrived and stops.
  private def issue(prefix: String): Unit = {
    val id = sql(declaration(prefix)).head().getAs[String]("query_id")
    Option(spark.streams.get(id)).getOrElse(fail("The stream did not start")).processAllAvailable()
    sql(s"ALTER STREAMING TABLE ${prefix}_st STOP").collect()
  }

  private def sources(prefix: String): Unit = {
    sql(s"CREATE TABLE ${prefix}_src (id INT) USING DELTA")
    sql(s"CREATE TABLE ${prefix}_labels (id INT, label STRING) USING DELTA")
    sql(s"INSERT INTO ${prefix}_labels VALUES (1, 'a'), (2, 'b')")
    sql(s"INSERT INTO ${prefix}_src VALUES (1), (1), (2)")
  }

  // An event, and the label it joins, that arrive between runs.
  private def arrive(prefix: String, id: Int): Unit = {
    sql(s"INSERT INTO ${prefix}_labels VALUES ($id, 'l$id')")
    sql(s"INSERT INTO ${prefix}_src VALUES ($id)")
  }

  private def manifest(prefix: String): StreamingTableManifest =
    StreamingTableMetadata.readManifest(
      spark,
      StreamingTableMetadata.resolveDeltaTarget(spark, Seq(s"${prefix}_st"), requireTableIdMarker = true)
    )

  private def assertRows(prefix: String, rows: Seq[(Int, String)]): Unit = {
    val session = spark
    import session.implicits._
    val expected = rows.toDF("id", "label")
    val actual   = spark.table(s"${prefix}_st").select("id", "label")
    actual.exceptAll(expected).count() shouldBe 0L
    expected.exceptAll(actual).count() shouldBe 0L
  }

  it("resumes a stream and its retained lookup in an application whose local state root is another directory") {
    sources("spst_a")
    issue("spst_a")
    val scope = manifest("spst_a").inputScopeDigest
    arrive("spst_a", 3)
    nextRun(Some("_openivm_a"))
    issue("spst_a")
    assertRows("spst_a", Seq(1 -> "a", 1 -> "a", 2 -> "b", 3 -> "l3"))
    manifest("spst_a").inputScopeDigest shouldBe scope
  }

  it("resumes a stream an earlier build created, once an application where it was created records its scope") {
    nextRun(None)
    sources("spst_b")
    DeltaInputPlan.earlierBuildForTesting = true
    try issue("spst_b")
    finally DeltaInputPlan.earlierBuildForTesting = false
    val created = manifest("spst_b")
    arrive("spst_b", 3)
    // Elsewhere, nothing proves the scope the earlier build bound to its own place: the CREATE refuses and names why.
    nextRun(Some("_openivm_b1"))
    val refused = intercept[AnalysisException](issue("spst_b")).getMessage
    refused should include("STREAMING_TABLE_SUBSCRIPTION_CHANGE_REFUSED")
    refused should include(FeatureGate.StatePathKey)
    manifest("spst_b") shouldBe created
    assertRows("spst_b", Seq(1 -> "a", 1 -> "a", 2 -> "b"))
    // Where it was created, the CREATE proves that scope, resumes the stream and records the scope's equivalent.
    nextRun(None)
    issue("spst_b")
    manifest("spst_b").inputScopeDigest shouldBe created.inputScopeDigest
    manifest("spst_b").inputScopePortableDigest should not be empty
    arrive("spst_b", 4)
    nextRun(Some("_openivm_b2"))
    issue("spst_b")
    assertRows("spst_b", Seq(1 -> "a", 1 -> "a", 2 -> "b", 3 -> "l3", 4 -> "l4"))
    manifest("spst_b").inputScopeDigest shouldBe created.inputScopeDigest
  }

  it("resumes full and projected checkpoint scopes hashed with legacy VARCHAR metadata") {
    nextRun(None)
    val prefix = "spst_hash"
    sql(s"CREATE TABLE ${prefix}_src (id INT) USING DELTA")
    sql(s"CREATE TABLE ${prefix}_labels (id INT, label VARCHAR(12)) USING DELTA")
    spark.table(s"${prefix}_labels").schema("label").metadata.contains("__CHAR_VARCHAR_TYPE_STRING") shouldBe true
    sql(s"INSERT INTO ${prefix}_labels VALUES (1, 'a'), (2, 'b')")
    sql(s"INSERT INTO ${prefix}_src VALUES (1), (1), (2)")
    DeltaInputPlan.earlierSchemaHashForTesting = true
    try issue(prefix)
    finally DeltaInputPlan.earlierSchemaHashForTesting = false
    val created = manifest(prefix)
    created.inputReadScopeDigest should not be empty
    arrive(prefix, 3)
    nextRun(None)
    issue(prefix)
    assertRows(prefix, Seq(1 -> "a", 1 -> "a", 2 -> "b", 3 -> "l3"))
    val resumed = manifest(prefix)
    resumed.inputScopeDigest shouldBe created.inputScopeDigest
    resumed.inputReadScopeDigest shouldBe created.inputReadScopeDigest
    resumed.inputScopePortableDigest should not be empty
    resumed.inputReadScopePortableDigest should not be empty
    arrive(prefix, 4)
    nextRun(Some("_openivm_hash"))
    issue(prefix)
    assertRows(prefix, Seq(1 -> "a", 1 -> "a", 2 -> "b", 3 -> "l3", 4 -> "l4"))
  }

  it("refuses a stream whose retained lookup rows only an earlier application without state sync kept") {
    nextRun(None, synced = false)
    sources("spst_c")
    issue("spst_c")
    val created = manifest("spst_c")
    arrive("spst_c", 3)
    nextRun(Some("_openivm_c"), synced = false)
    intercept[AnalysisException](issue("spst_c")).getMessage should include("STREAMING_TABLE_STATE_LOST")
    manifest("spst_c") shouldBe created
    assertRows("spst_c", Seq(1 -> "a", 1 -> "a", 2 -> "b"))
  }
}
