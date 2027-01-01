package org.openivm.spark.commands

import java.io.File
import java.util.UUID

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.{DeltaLog, DeltaOperations}
import org.openivm.spark.common.{FeatureGate, MvCatalog, MvMetadata, StagingCatalog}
import org.openivm.spark.streaming.{StreamingTableManager, StreamingTableSpec}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

class StaleMaterializedRegistrationSpec extends AnyFunSpec with Matchers with BeforeAndAfterAll {
  private val warehouse = new File(s"target/test-warehouse-stale-registration-${UUID.randomUUID().toString.take(8)}")
  private var spark: SparkSession = _

  override def beforeAll(): Unit = {
    super.beforeAll()
    spark = SparkSession
      .builder()
      .master("local[1]")
      .appName(getClass.getSimpleName)
      .config(
        "spark.sql.extensions",
        "io.delta.sql.DeltaSparkSessionExtension,org.openivm.spark.OpenIvmSparkExtensions"
      )
      .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
      .config("spark.openivm.enabled", "true")
      .config("spark.openivm.changeFeed.mode", "cdf")
      .config("spark.databricks.delta.properties.defaults.enableChangeDataFeed", "true")
      .config(FeatureGate.StateSyncUriKey, new File(warehouse, "remote").toURI.toString)
      .config("spark.sql.warehouse.dir", warehouse.getAbsolutePath)
      .config("spark.sql.shuffle.partitions", "1")
      .config("spark.ui.enabled", "false")
      .getOrCreate()
    MvCatalog.ensureTables(spark)
    StagingCatalog.ensureTables(spark)
  }

  override def afterAll(): Unit = try {
    if (spark != null) {
      spark.streams.active.foreach(_.stop())
      spark.stop()
      SparkSession.clearActiveSession()
      SparkSession.clearDefaultSession()
    }
  } finally super.afterAll()

  private def sql(text: String): Unit = { spark.sql(text).collect(); () }
  private def meta(name: String): MvMetadata =
    MvCatalog.lookup(spark, TableIdentifier(name, Some("default"))).get
  private def correct(name: String, query: String): Unit = {
    val actual   = spark.table(name).select("id", "v")
    val expected = spark.sql(query)
    actual.exceptAll(expected).count() shouldBe 0L
    expected.exceptAll(actual).count() shouldBe 0L
  }
  private def create(name: String): Unit =
    sql(
      s"CREATE MATERIALIZED VIEW default.$name REFRESH POLICY INCREMENTAL STRICT AS SELECT id, v FROM default.${name}_src"
    )
  private def setup(name: String): MvMetadata = {
    sql(s"CREATE TABLE default.${name}_src (id INT, v INT) USING DELTA")
    sql(s"INSERT INTO default.${name}_src VALUES (1, 10), (1, 10), (2, NULL)")
    create(name)
    meta(name)
  }
  private def replace(name: String): Unit =
    sql(
      s"CREATE OR REPLACE TABLE default.$name USING delta OPTIONS ('userMetadata' '__dbt_fabricspark_delta_receipt__') AS SELECT id, v * 10 AS v FROM default.${name}_src"
    )

  Seq(false, true).foreach { dropped =>
    it(s"re-upgrades a foreign table with catalog dropped=$dropped and preserves it until replacement commits") {
      val name = if (dropped) "streg_dropped" else "streg_present"
      val old  = setup(name)
      replace(name)
      val log     = DeltaLog.forTable(spark, new Path(old.location))
      val foreign = log.update()
      foreign.metadata.id should not be old.properties(MvMetadata.TargetDeltaTableIdKey)
      if (dropped) sql(s"DROP TABLE default.$name")
      var observed = false
      CommandConcurrencyInjection.withBeforeReplacePublication {
        observed = true
        log.update().metadata.id shouldBe foreign.metadata.id
        log.update().version shouldBe foreign.version
        correct(s"delta.`${old.location}`", s"SELECT id, v * 10 AS v FROM default.${name}_src")
      } { create(name) }
      observed shouldBe true
      meta(name).refreshType shouldBe old.refreshType
      meta(name).properties(MvMetadata.TargetDeltaTableIdKey) should not be foreign.metadata.id
      correct(s"default.$name", s"SELECT id, v FROM default.${name}_src")
      sql(s"INSERT INTO default.${name}_src VALUES (3, 30), (3, 30)")
      sql(s"REFRESH MATERIALIZED VIEW default.$name")
      correct(s"default.$name", s"SELECT id, v FROM default.${name}_src")
    }
  }

  it("proves same-UUID replacement from its metadata history rather than treating it as an owned write") {
    val name = "streg_sameid"
    val old  = setup(name)
    replace(name)
    val log = DeltaLog.forTable(spark, new Path(old.location))
    log.withNewTransaction(None, Some(log.update())) { txn =>
      txn.updateMetadata(txn.metadata.copy(id = old.properties(MvMetadata.TargetDeltaTableIdKey)))
      txn.commit(Nil, DeltaOperations.ManualUpdate)
    }
    create(name)
    correct(s"default.$name", s"SELECT id, v FROM default.${name}_src")
  }

  it("does not retire an owned target, including one whose external catalog entry alone was dropped") {
    val name = "streg_owned"
    val old  = setup(name)
    intercept[Exception](create(name))
    meta(name) shouldBe old
    val child = s"${name}_child"
    sql(s"CREATE MATERIALIZED VIEW default.$child AS SELECT id, v FROM default.$name")
    val registeredChild = meta(child)
    val log             = DeltaLog.forTable(spark, new Path(old.location))
    def identity(id: String): Unit = log.withNewTransaction(None, Some(log.update())) { txn =>
      txn.updateMetadata(txn.metadata.copy(id = id))
      txn.commit(Nil, DeltaOperations.ManualUpdate)
      ()
    }
    identity(UUID.randomUUID().toString)
    intercept[Exception](sql(s"DROP MATERIALIZED VIEW default.$child RESTRICT"))
    meta(child) shouldBe registeredChild
    correct(s"default.$child", s"SELECT id, v FROM default.${name}_src")
    identity(old.properties(MvMetadata.TargetDeltaTableIdKey))
    sql(s"DROP MATERIALIZED VIEW default.$child RESTRICT")
    sql(s"DROP TABLE default.$name")
    intercept[Exception](create(name))
    meta(name) shouldBe old
    correct(s"delta.`${old.location}`", s"SELECT id, v FROM default.${name}_src")
  }

  it("executes the leaf-first derived DROP list before re-upgrading the parent and rebuilding two levels") {
    val name        = "streg_reader"
    val old         = setup(name)
    val middle      = s"${name}_child"
    val leaf        = s"${name}_leaf"
    val middleQuery = s"SELECT id, SUM(v) AS v FROM default.$name GROUP BY id"
    val leafQuery   = s"SELECT id, v FROM default.$middle"
    def createReaders(): Unit = {
      sql(s"CREATE MATERIALIZED VIEW default.$middle AS $middleQuery")
      sql(s"CREATE MATERIALIZED VIEW default.$leaf AS $leafQuery")
    }
    createReaders()
    val child = meta(middle)
    val last  = meta(leaf)
    replace(name)
    val log     = DeltaLog.forTable(spark, new Path(old.location))
    val foreign = log.update()
    val error   = intercept[IllegalStateException](create(name))
    val drops   = error.getMessage.split("\\n").filter(_.startsWith("DROP MATERIALIZED VIEW ")).toSeq
    drops shouldBe Seq(
      s"DROP MATERIALIZED VIEW `default`.`$leaf` RESTRICT;",
      s"DROP MATERIALIZED VIEW `default`.`$middle` RESTRICT;"
    )
    meta(name) shouldBe old
    meta(middle) shouldBe child
    meta(leaf) shouldBe last
    drops.foreach { statement =>
      sql(statement)
      log.update().metadata.id shouldBe foreign.metadata.id
      log.update().version shouldBe foreign.version
      correct(s"default.$name", s"SELECT id, v * 10 AS v FROM default.${name}_src")
    }
    create(name)
    createReaders()
    sql(s"INSERT INTO default.${name}_src VALUES (3, 30), (3, 30), (4, NULL)")
    Seq(name, middle, leaf).foreach { view =>
      sql(s"REFRESH MATERIALIZED VIEW default.$view")
      val expected =
        if (view == name) s"SELECT id, v FROM default.${name}_src"
        else s"SELECT id, SUM(v) AS v FROM default.${name}_src GROUP BY id"
      correct(s"default.$view", expected)
    }
  }

  Seq(false, true).foreach { afterCommit =>
    it(s"recovers the existing replacement journal after a crash afterCommit=$afterCommit") {
      val name = if (afterCommit) "streg_crash_after" else "streg_crash_before"
      val old  = setup(name)
      replace(name)
      sql(s"DROP TABLE default.$name")
      if (afterCommit) {
        intercept[SimulatedReplaceCrash] {
          CommandConcurrencyInjection.withReplaceSwapPoint(_ => throw new SimulatedReplaceCrash) { create(name) }
        }
      } else {
        intercept[SimulatedReplaceCrash] {
          CommandConcurrencyInjection.withBeforeReplacePublication(throw new SimulatedReplaceCrash) { create(name) }
        }
        correct(s"delta.`${old.location}`", s"SELECT id, v * 10 AS v FROM default.${name}_src")
      }
      create(name)
      correct(s"default.$name", s"SELECT id, v FROM default.${name}_src")
      meta(name).properties should not contain key(MaterializedViewReplacement.JournalKey)
    }
  }
  it("keeps a managed upstream stream and its checkpoint through re-upgrade") {
    val name = "streg_stream"
    sql(s"CREATE TABLE default.${name}_raw (id INT, v INT) USING DELTA")
    sql(s"INSERT INTO default.${name}_raw VALUES (1, 10), (1, 10), (2, NULL)")
    val stream = StreamingTableManager.create(
      spark,
      StreamingTableSpec(
        name = Seq("default", s"${name}_src"),
        queryText = s"SELECT id, v FROM STREAM default.${name}_raw",
        query = spark.readStream.format("delta").table(s"default.${name}_raw").queryExecution.logical,
        options = Map("onQueryChange" -> "rebuild")
      )
    )
    val active = stream.queryId.flatMap(id => Option(spark.streams.get(id))).get
    active.processAllAvailable()
    create(name)
    replace(name)
    sql(s"DROP TABLE default.$name")
    create(name)
    sql(s"INSERT INTO default.${name}_raw VALUES (3, 30)")
    active.processAllAvailable()
    sql(s"REFRESH MATERIALIZED VIEW default.$name")
    correct(s"default.$name", s"SELECT id, v FROM default.${name}_raw")
    active.id.toString shouldBe stream.queryId.get
    active.stop()
  }

  it("fails closed without a registered identity and points to ownership recovery documentation") {
    val name = "streg_unproven"
    val old  = setup(name)
    replace(name)
    val unproven = old.copy(properties = old.properties - MvMetadata.TargetDeltaTableIdKey)
    MvCatalog.upsert(spark, unproven)
    val error = intercept[IllegalStateException](create(name))
    error.getMessage should include("MATERIALIZED_VIEWS.md#recovering-a-foreign-replaced-table")
    error.getMessage should not include "__recovered"
    error.getMessage should not include "DROP MATERIALIZED VIEW"
    meta(name) shouldBe unproven
    correct(s"default.$name", s"SELECT id, v * 10 AS v FROM default.${name}_src")
  }

  it("uses the existing kind-change journal when a dropped foreign table becomes an aggregate view") {
    val name = "streg_kind"
    setup(name)
    replace(name)
    sql(s"DROP TABLE default.$name")
    val query = s"SELECT id, SUM(v) AS v FROM default.${name}_src GROUP BY id"
    sql(s"CREATE MATERIALIZED VIEW default.$name REFRESH POLICY INCREMENTAL STRICT AS $query")
    meta(name).usesBackingDataTable shouldBe true
    correct(s"default.$name", query)
    sql(s"INSERT INTO default.${name}_src VALUES (3, 30), (3, 30)")
    sql(s"REFRESH MATERIALIZED VIEW default.$name")
    correct(s"default.$name", query)
  }

}
