package org.openivm.spark.parity

import java.util.concurrent.{CountDownLatch, TimeUnit}
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.concurrent.duration._

import io.delta.tables.DeltaTable
import org.openivm.spark.commands.{CdfCreateSnapshots, CommandConcurrencyInjection, MaterializedViewLifecycle}
import org.openivm.spark.common.{ChangeWatermark, FeatureGate, MvCatalog, RefreshTypeCode, RewriteLineage}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class CdfCreateBaselineSpec extends IvmParitySpecBase("cdf-create-baseline-race") with CdfMode {
  override protected def sparkMaster: String                 = "local[2]"
  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")

  it("rejects a stale locked Delta handle even when its schema is unchanged") {
    import org.openivm.spark.common.{CdfChangePropagation, DeltaTableVersion}
    val name = "cdf_locked_version"
    sql(s"CREATE TABLE $name USING DELTA AS SELECT 1 k").collect()
    val rows = spark.table(name)
    val log  = DeltaTableVersion.deltaLogOption(spark, name).get
    val held = CdfChangePropagation.ResolvedSource(rows, log, log.update().version)
    def capture() = CdfCreateSnapshots.capture(
      spark,
      Seq(name),
      Map(name -> rows.schema),
      Nil,
      rows.queryExecution.analyzed,
      Map(name -> held)
    )
    val pinned = capture()
    sql(s"INSERT INTO $name VALUES (2)").collect()
    intercept[IllegalArgumentException](capture()).getMessage should include("advanced during capture")
    pinned.initialRows(spark, rows.queryExecution.analyzed).count() shouldBe 1L
  }

  it("keeps a source-free STRICT view unchanged on fresh and recovered CREATE paths") {
    val body        = "SELECT CAST(0 AS INT) AS id UNION ALL SELECT id FROM VALUES (1), (2) AS t(id)"
    val freshName   = "cdf_create_static_fresh"
    val reusedName  = "cdf_create_static_reused"
    val settingsKey = "_ivm_static_settings"
    val queryHash   = RewriteLineage.sha256Utf8(body)
    def create(name: String): Unit = {
      sql(
        s"CREATE MATERIALIZED VIEW default.$name USING DELTA TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$queryHash') " +
          s"REFRESH POLICY INCREMENTAL STRICT AS $body"
      ).collect()
    }
    def version(path: String): Long = DeltaTable.forPath(spark, path).history(1).select("version").head().getLong(0)

    create(freshName)
    val fresh        = MvCatalog.lookup(spark, TableIdentifier(freshName, Some("default"))).get
    val freshVersion = fresh.lastVersion
    refreshMv(s"default.$freshName")
    val hashedName = "cdf_create_static_sha2"
    val hashedBody = "SELECT SHA2(label, 256) AS id FROM VALUES ('one'), ('two') AS t(label)"
    sql(s"CREATE MATERIALIZED VIEW $hashedName REFRESH POLICY INCREMENTAL STRICT AS $hashedBody").collect()
    val hashed         = MvCatalog.lookup(spark, TableIdentifier(hashedName)).get
    val binaryStyleKey = "spark.sql.binaryOutputStyle"
    val originalStyle  = spark.conf.getOption(binaryStyleKey)
    try {
      spark.conf.set(binaryStyleKey, "UTF-8")
      sql("SELECT CAST('2025-01-01' AS DATE)").collect()
      refreshMv(s"default.$freshName")
      refreshMv(hashedName)
      assert(version(hashed.location) == hashed.lastVersion)
      assertMvCorrect(hashedName, hashedBody)
      val binary     = "cdf_create_static_binary"
      val binaryBody = "SELECT named_struct('b', X'61') AS s"
      sql(s"CREATE MATERIALIZED VIEW $binary REFRESH POLICY INCREMENTAL STRICT AS $binaryBody").collect()
      val binaryMeta = MvCatalog.lookup(spark, TableIdentifier(binary)).get
      // The display style is in the settings digest of a view of binary values, but it changes none of its rows.
      spark.conf.set(binaryStyleKey, "HEX")
      refreshMv(binary)
      assert(version(binaryMeta.location) == binaryMeta.lastVersion)
      assertMvCorrect(binary, binaryBody)
    } finally originalStyle.fold(spark.conf.unset(binaryStyleKey))(spark.conf.set(binaryStyleKey, _))
    assert(version(fresh.location) == freshVersion)
    assertMvCorrect(s"default.$freshName", body)

    val committedProperties = DeltaTable
      .forPath(spark, fresh.location)
      .detail()
      .select("properties")
      .head()
      .getAs[Map[String, String]]("properties")
    val baseline       = committedProperties(settingsKey)
    val sourceSnapshot = committedProperties(CdfCreateSnapshots.Property)
    val location       = s"${spark.conf.get("spark.sql.warehouse.dir").stripSuffix("/")}/_ivm/views/default/$reusedName"
    sql(
      s"CREATE TABLE delta.`$location` USING DELTA " +
        s"TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}' = '$queryHash', " +
        s"'_ivm_create_watermarks_v1' = 'true', '$settingsKey' = '$baseline', " +
        s"'${CdfCreateSnapshots.Property}' = '$sourceSnapshot') AS $body"
    ).collect()
    val reusedVersion = version(location)
    create(reusedName)
    refreshMv(s"default.$reusedName")
    assert(version(location) == reusedVersion)
    assertMvCorrect(s"default.$reusedName", body)

    val zoneKey      = "spark.sql.session.timeZone"
    val originalZone = spark.conf.get(zoneKey)
    try {
      // Its rows read no time zone, so another zone changes the settings digest but none of the rows.
      spark.conf.set(zoneKey, if (originalZone == "America/Los_Angeles") "UTC" else "America/Los_Angeles")
      refreshMv(s"default.$reusedName")
      assert(version(location) == reusedVersion)
      assertMvCorrect(s"default.$reusedName", body)
    } finally spark.conf.set(zoneKey, originalZone)
  }

  it("keeps a source-free STRICT window view unchanged across binary display settings") {
    val name     = "cdf_create_static_window"
    val body     = "SELECT ROW_NUMBER() OVER (ORDER BY id) AS rn FROM VALUES (1), (2) AS t(id)"
    val key      = "spark.sql.binaryOutputStyle"
    val original = spark.conf.getOption(key)
    try {
      spark.conf.set(key, "HEX")
      sql(s"CREATE MATERIALIZED VIEW $name REFRESH POLICY INCREMENTAL STRICT AS $body").collect()
      val meta = MvCatalog.lookup(spark, TableIdentifier(name)).get
      spark.conf.set(key, "UTF-8")
      refreshMv(name)
      assert(
        DeltaTable.forPath(spark, meta.location).history(1).select("version").head().getLong(0) == meta.lastVersion
      )
      assertMvCorrect(name, body)
    } finally original.fold(spark.conf.unset(key))(spark.conf.set(key, _))
  }

  it("observes CREATE data and its captured CDF baseline under an intervening commit") {
    sql("CREATE TABLE cdf_create_race_src (k INT) USING DELTA").collect()
    sql("INSERT INTO cdf_create_race_src VALUES (1)").collect()
    val baselineVersion               = sql("DESCRIBE HISTORY cdf_create_race_src LIMIT 1").head().getLong(0)
    val entered                       = new CountDownLatch(1)
    val release                       = new CountDownLatch(1)
    implicit val ec: ExecutionContext = ExecutionContext.global
    CommandConcurrencyInjection.withBeforeCreateDataWrite {
      entered.countDown()
      require(release.await(180, TimeUnit.SECONDS), "CREATE data-write hook was not released")
    } {
      val create = Future {
        sql(
          "CREATE MATERIALIZED VIEW cdf_create_race_mv AS " +
            "SELECT k, COUNT(*) AS n FROM cdf_create_race_src GROUP BY k"
        ).collect()
      }
      try {
        require(entered.await(180, TimeUnit.SECONDS), "CREATE data-write hook was not reached")
        sql("INSERT INTO cdf_create_race_src VALUES (1)").collect()
      } finally release.countDown()
      Await.result(create, 300.seconds)
    }
    val meta   = MvCatalog.lookup(spark, TableIdentifier("cdf_create_race_mv")).get
    val source = meta.sourceTables.find(_.endsWith("cdf_create_race_src")).get
    assert(meta.refreshType != RefreshTypeCode.FullRefresh)
    assert(meta.changeWatermarks.get(source).contains(ChangeWatermark.DeltaVersion(baselineVersion)))
    val recovered = sql(s"DESCRIBE DETAIL delta.`${meta.location}`").head().getAs[Map[String, String]]("properties")
    assert(recovered(CdfCreateSnapshots.Property) == meta.properties(CdfCreateSnapshots.Property))
    CdfCreateSnapshots.verifyRecovered(spark, recovered, meta.sourceTables)
    assert(sql("DESCRIBE HISTORY cdf_create_race_src LIMIT 1").head().getLong(0) > baselineVersion)
    assertMvCorrect(
      "cdf_create_race_mv",
      s"SELECT k, COUNT(*) AS n FROM cdf_create_race_src VERSION AS OF $baselineVersion GROUP BY k"
    )
    val expectedSql = "SELECT k, COUNT(*) AS n FROM cdf_create_race_src GROUP BY k"
    refreshMv("cdf_create_race_mv")
    assertMvCorrect("cdf_create_race_mv", expectedSql)
    assert(
      MvCatalog.lookup(spark, TableIdentifier("cdf_create_race_mv")).get.refreshType != RefreshTypeCode.FullRefresh
    )
    refreshMv("cdf_create_race_mv")
    assertMvCorrect("cdf_create_race_mv", expectedSql)
    sql("INSERT INTO cdf_create_race_src VALUES (2)").collect()
    refreshMv("cdf_create_race_mv")
    assertMvCorrect("cdf_create_race_mv", expectedSql)
  }

  it("refuses publication when a captured source is rebound after the initial write") {
    val oldPath = s"$warehouseDir/cdf_create_rebind_old"
    val newPath = s"$warehouseDir/cdf_create_rebind_new"
    sql(s"CREATE TABLE cdf_create_rebind_src (k INT) USING DELTA LOCATION '$oldPath'").collect()
    sql("INSERT INTO cdf_create_rebind_src VALUES (1)").collect()
    val entered                       = new CountDownLatch(1)
    val release                       = new CountDownLatch(1)
    implicit val ec: ExecutionContext = ExecutionContext.global
    CommandConcurrencyInjection.withAfterCreateDataWrite {
      entered.countDown()
      require(release.await(180, TimeUnit.SECONDS), "CREATE post-write hook was not released")
    } {
      val create = Future {
        sql(
          "CREATE MATERIALIZED VIEW cdf_create_rebind_mv AS " +
            "SELECT k, COUNT(*) AS n FROM cdf_create_rebind_src GROUP BY k"
        ).collect()
      }
      try {
        require(entered.await(180, TimeUnit.SECONDS), "CREATE post-write hook was not reached")
        sql("DROP TABLE cdf_create_rebind_src").collect()
        sql(s"CREATE TABLE cdf_create_rebind_src (k INT) USING DELTA LOCATION '$newPath'").collect()
      } finally release.countDown()
      val error = intercept[IllegalStateException] { Await.result(create, 300.seconds) }
      assert(error.getMessage.contains("changed physical Delta identity"))
    }
    assert(!spark.catalog.tableExists("cdf_create_rebind_mv"))
    assert(MvCatalog.lookup(spark, TableIdentifier("cdf_create_rebind_mv")).isEmpty)
  }

  it("binds sources beneath an ordinary Spark view") {
    sql("CREATE TABLE cdf_create_view_src (k INT) USING DELTA").collect()
    sql("INSERT INTO cdf_create_view_src VALUES (1), (2)").collect()
    val baselineVersion = sql("DESCRIBE HISTORY cdf_create_view_src LIMIT 1").head().getLong(0)
    sql("CREATE VIEW cdf_create_source_view AS SELECT k FROM cdf_create_view_src WHERE k > 1").collect()
    val plan     = spark.sql("SELECT k FROM cdf_create_source_view").queryExecution.analyzed
    val source   = "default.cdf_create_view_src"
    val captured = CdfCreateSnapshots.capture(spark, Seq(source), Map(source -> spark.table(source).schema), Nil, plan)
    sql("INSERT INTO cdf_create_view_src VALUES (3)").collect()
    val actual   = captured.initialRows(spark, plan)
    val expected = spark.sql(s"SELECT k FROM cdf_create_view_src VERSION AS OF $baselineVersion WHERE k > 1")
    assert(actual.exceptAll(expected).count() == 0L)
    assert(expected.exceptAll(actual).count() == 0L)
  }

  it("binds physical Delta path reads even when they have no catalog source name") {
    sql("CREATE TABLE cdf_create_path_src (k INT) USING DELTA").collect()
    sql("INSERT INTO cdf_create_path_src VALUES (1)").collect()
    val detail   = sql("DESCRIBE DETAIL cdf_create_path_src").head()
    val path     = detail.getAs[String]("location")
    val version  = sql("DESCRIBE HISTORY cdf_create_path_src LIMIT 1").head().getLong(0)
    val plan     = spark.sql(s"SELECT k FROM delta.`$path`").queryExecution.analyzed
    val captured = CdfCreateSnapshots.capture(spark, Nil, Map.empty, Nil, plan)
    assert(captured.versions.isEmpty)
    CdfCreateSnapshots.verifyRecovered(spark, captured.properties, Nil)
    sql("INSERT INTO cdf_create_path_src VALUES (2)").collect()
    val actual   = captured.initialRows(spark, plan)
    val expected = spark.sql(s"SELECT k FROM delta.`$path` VERSION AS OF $version")
    assert(actual.exceptAll(expected).count() == 0L)
    assert(expected.exceptAll(actual).count() == 0L)
  }

  private def createRecoverablePath(source: String, mv: String): (String, Long, String, String) = {
    sql(s"CREATE TABLE $source (k INT) USING DELTA").collect()
    sql(s"INSERT INTO $source VALUES (1)").collect()
    val query     = s"SELECT k FROM $source"
    val queryHash = RewriteLineage.sha256Utf8(query)
    val plan      = spark.sql(query).queryExecution.analyzed
    val captured  = CdfCreateSnapshots.capture(spark, Seq(source), Map(source -> spark.table(source).schema), Nil, plan)
    val version   = captured.versions(source)
    val properties = captured.properties ++ Map(
      MaterializedViewLifecycle.QueryHashKey -> queryHash,
      "_ivm_create_watermarks_v1"            -> "true",
      s"_ivm_watermark:$source"              -> ChangeWatermark.DeltaVersion(version).encode
    )
    val props = properties.toSeq
      .map { case (key, value) =>
        s"'${key.replace("'", "''")}'='${value.replace("'", "''")}'"
      }
      .mkString(", ")
    val root     = spark.conf.get("spark.sql.warehouse.dir").stripSuffix("/")
    val location = s"$root/_ivm/views/default/$mv"
    sql(s"CREATE TABLE delta.`$location` USING DELTA TBLPROPERTIES ($props) AS $query").collect()
    (query, version, location, queryHash)
  }

  it("reuses a committed CREATE path with its original source snapshot") {
    val source                         = "default.cdf_create_recover_src"
    val (query, version, _, queryHash) = createRecoverablePath(source, "cdf_create_recover_mv")
    sql(s"INSERT INTO $source VALUES (2)").collect()
    sql(
      s"CREATE MATERIALIZED VIEW default.cdf_create_recover_mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$queryHash') AS $query"
    ).collect()
    assertMvCorrect("default.cdf_create_recover_mv", s"SELECT k FROM $source VERSION AS OF $version")
    refreshMv("default.cdf_create_recover_mv")
    assertMvCorrect("default.cdf_create_recover_mv", query)
    assert(
      MvCatalog.lookup(spark, TableIdentifier("cdf_create_recover_mv", Some("default"))).get.refreshType !=
        RefreshTypeCode.FullRefresh
    )
  }

  it("refuses legacy CDF CREATE data whose initial snapshot cannot be proved") {
    val source = "default.cdf_create_legacy_src"
    val mv     = "default.cdf_create_legacy_mv"
    sql(s"CREATE TABLE $source (k INT) USING DELTA").collect()
    sql(s"INSERT INTO $source VALUES (1)").collect()
    val version = sql(s"DESCRIBE HISTORY $source LIMIT 1").head().getLong(0)
    sql(s"INSERT INTO $source VALUES (2)").collect()
    val root     = spark.conf.get("spark.sql.warehouse.dir").stripSuffix("/")
    val location = s"$root/_ivm/views/default/cdf_create_legacy_mv"
    sql(
      s"CREATE TABLE delta.`$location` USING DELTA " +
        s"TBLPROPERTIES ('_ivm_create_watermarks_v1'='true', '_ivm_watermark:$source'='v:$version') " +
        s"AS SELECT k FROM $source"
    ).collect()
    val error = intercept[IllegalStateException] {
      sql(s"CREATE MATERIALIZED VIEW $mv AS SELECT k FROM $source").collect()
    }
    assert(error.getMessage.contains("lacks a verified CREATE source snapshot"))
    assert(!spark.catalog.tableExists(mv))
    val actual   = spark.read.format("delta").load(location)
    val expected = spark.sql(s"SELECT k FROM $source")
    assert(actual.exceptAll(expected).count() == 0L)
    assert(expected.exceptAll(actual).count() == 0L)
  }

  it("does not publish recovered CREATE data if its source is rebound during recovery") {
    val source                          = "default.cdf_create_recover_rebind_src"
    val (query, _, location, queryHash) = createRecoverablePath(source, "cdf_create_recover_rebind_mv")
    val entered                         = new CountDownLatch(1)
    val release                         = new CountDownLatch(1)
    implicit val ec: ExecutionContext   = ExecutionContext.global
    CommandConcurrencyInjection.withAfterCreateDataWrite {
      entered.countDown()
      require(release.await(180, TimeUnit.SECONDS), "CREATE recovery hook was not released")
    } {
      val create = Future {
        sql(
          s"CREATE MATERIALIZED VIEW default.cdf_create_recover_rebind_mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$queryHash') AS $query"
        ).collect()
      }
      try {
        require(entered.await(180, TimeUnit.SECONDS), "CREATE recovery hook was not reached")
        sql(s"DROP TABLE $source").collect()
        sql(s"CREATE TABLE $source (k INT) USING DELTA").collect()
      } finally release.countDown()
      val error = intercept[IllegalStateException] { Await.result(create, 300.seconds) }
      assert(error.getMessage.contains("does not match its saved physical snapshot"))
      assert(error.getMessage.contains("reason=stale_create_load"))
    }
    assert(!spark.catalog.tableExists("default.cdf_create_recover_rebind_mv"))
    assert(io.delta.tables.DeltaTable.isDeltaTable(spark, location))
    sql(s"INSERT INTO $source VALUES (3)").collect()
    sql(
      s"CREATE MATERIALIZED VIEW default.cdf_create_recover_rebind_mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$queryHash') AS $query"
    ).collect()
    assertMvCorrect("default.cdf_create_recover_rebind_mv", query)
  }
}
