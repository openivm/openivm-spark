package org.openivm.spark.commands

import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.catalog.CatalogTableType
import org.openivm.spark.common.{ChangeWatermark, DeltaSourcePolicy, MvCatalog, MvMetadata, RefreshPolicy}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class OwnedInnerReuseProbe extends IvmParitySpecBase("owned-inner-reuse-probe") with CdfMode {
  private def refreshChild(meta: MvMetadata): DeltaInputRefresh.Result = {
    val query   = spark.sql(meta.querySql).queryExecution.analyzed
    val profile = RefreshProfile.start(spark, meta.name.table, RefreshProfile.Mode.Refresh)
    val staging = new AgedCdf
    try
      DeltaInputRefresh.run(
        spark,
        meta,
        query,
        lag = None,
        profile = profile,
        expectedScope = None,
        requireStrictReads = () => require(!spark.sessionState.conf.ignoreMissingFiles),
        recordFingerprint = (_, _, _, _) => fail("Unchanged source schema must not need fingerprint repair"),
        staging = staging,
        schemaDrift = (verdict, hint) => new IllegalStateException(s"$verdict $hint"),
        reviewed = None
      )
    finally {
      staging.release()
      profile.flush()
    }
  }

  it("replaces the analyzed inner aggregate while preserving the outer bag and attributes") {
    sql(
      "CREATE TABLE oir_plan_src (k INT NOT NULL, v INT) USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true')"
    )
    sql("CREATE TABLE oir_plan_dim (k INT) USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true')")
    sql("INSERT INTO oir_plan_src VALUES (1, 2), (1, 7), (2, 4)")
    sql("INSERT INTO oir_plan_dim VALUES (1), (1), (2)")
    val text = """WITH daily AS (
      |SELECT k, MIN(v) AS lo, MAX(v) AS hi FROM oir_plan_src GROUP BY k)
      |SELECT d.k, SUM(d.hi) AS total FROM daily d JOIN oir_plan_dim r ON d.k = r.k
      |JOIN oir_plan_src s ON d.k = s.k GROUP BY d.k""".stripMargin
    val analyzed                 = spark.sql(text).queryExecution.analyzed
    val (sources, schemas, _, _) = MvCommandHelper.collectSourceSchemas(analyzed)
    val cut                      = CdfCreateSnapshots.capture(spark, sources, schemas, Nil, analyzed)
    val split: OwnedInnerPlan    = OwnedInnerAggregate.analyze(spark, text, analyzed, cut).get
    val child                    = TableIdentifier("oir_plan__ivm_data", Some("default"))
    spark.sessionState.catalog.tableExists(child) shouldBe false
    split.admitsOuter(spark, child) shouldBe true
    spark.sessionState.catalog.tableExists(child) shouldBe false
    val properties = split.childProperties
      .map { case (key, value) =>
        s"'${key.replace("'", "''")}'='${value.replace("'", "''")}'"
      }
      .mkString("TBLPROPERTIES (", ", ", ")")
    sql(
      s"CREATE MATERIALIZED VIEW oir_plan__ivm_data $properties REFRESH POLICY INCREMENTAL STRICT AS ${split.innerSql}"
    )
    val rebound  = split.bind(spark, spark.table("oir_plan__ivm_data"))
    val expected = spark.sql(text)
    rebound.queryExecution.analyzed.output shouldBe analyzed.output
    rebound.exceptAll(expected).count() shouldBe 0L
    expected.exceptAll(rebound).count() shouldBe 0L
    val rewritten = spark.sql(split.outerSql(child))
    rewritten.schema shouldBe expected.schema
    rewritten.exceptAll(expected).count() shouldBe 0L
    expected.exceptAll(rewritten).count() shouldBe 0L
  }

  it("uses the ordinary grouped writer on an internal backing table without a public view") {
    sql("CREATE TABLE oir_src (k INT, v INT) USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true')")
    sql("INSERT INTO oir_src VALUES (1, 2), (1, 7), (2, 4)")
    sql("""CREATE MATERIALIZED VIEW oir_parent__ivm_inner__ivm_data REFRESH POLICY INCREMENTAL STRICT AS
          |SELECT k, MIN(v) AS lo, MAX(v) AS hi FROM oir_src
          |WITH ('skipChangeCommits'='false') GROUP BY k""".stripMargin)
    val name = TableIdentifier("oir_parent__ivm_inner__ivm_data")
    val meta = MvCatalog.lookup(spark, name).get
    meta.properties should contain key DeltaSourcePolicy.Property
    val catalog = spark.sessionState.catalog
    catalog.getTableMetadata(name).tableType shouldBe CatalogTableType.EXTERNAL
    catalog.tableExists(TableIdentifier("oir_parent")) shouldBe false
    sql("DELETE FROM oir_src WHERE k = 1 AND v = 7")
    sql("INSERT INTO oir_src VALUES (2, 9), (3, 6)")
    val result   = refreshChild(meta)
    val actual   = spark.read.format("delta").option("versionAsOf", result.meta.lastVersion).load(meta.location)
    val expected = sql("SELECT k, MIN(v) AS lo, MAX(v) AS hi FROM oir_src GROUP BY k")
    actual.select("k", "lo", "hi").exceptAll(expected).count() shouldBe 0L
    expected.exceptAll(actual.select("k", "lo", "hi")).count() shouldBe 0L
    result.meta.lastVersion should be > meta.lastVersion
    catalog.tableExists(TableIdentifier("oir_parent")) shouldBe false
  }

  it("creates a source-local child over a managed input at the supplied cut, then consumes the later change") {
    sql("CREATE TABLE oir_cut_raw (k INT, v INT) USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true')")
    sql("INSERT INTO oir_cut_raw VALUES (1, 2), (2, 4)")
    sql("CREATE MATERIALIZED VIEW oir_cut_source REFRESH POLICY INCREMENTAL STRICT AS SELECT k, v FROM oir_cut_raw")
    val text                     = "SELECT k, MIN(v) AS lo, MAX(v) AS hi FROM oir_cut_source GROUP BY k"
    val analyzed                 = spark.sql(text).queryExecution.analyzed
    val (sources, schemas, _, _) = MvCommandHelper.collectSourceSchemas(analyzed)
    val cut                      = CdfCreateSnapshots.capture(spark, sources, schemas, Nil, analyzed)
    sql("INSERT INTO oir_cut_raw VALUES (1, 9), (3, 6)")
    refreshMv("oir_cut_source")
    val name = TableIdentifier("oir_cut_child__ivm_data")
    CreateMaterializedViewCommand(
      name,
      spark.sessionState.sqlParser.parsePlan(text),
      Map.empty,
      ifNotExists = false,
      provider = None,
      originalQueryText = text,
      refreshPolicy = RefreshPolicy.IncrementalStrict,
      inputDefaults = false,
      ownedInputCut = Some(cut)
    ).run(spark)
    val meta = MvCatalog.lookup(spark, name).get
    meta.properties should contain key DeltaSourcePolicy.Property
    meta.changeWatermarks shouldBe cut.versions.map { case (source, version) =>
      source -> ChangeWatermark.DeltaVersion(version)
    }
    val initial  = spark.table(name.table).select("k", "lo", "hi")
    val captured = cut.initialRows(spark, analyzed)
    initial.exceptAll(captured).count() shouldBe 0L
    captured.exceptAll(initial).count() shouldBe 0L
    val result   = refreshChild(meta)
    val actual   = spark.read.format("delta").option("versionAsOf", result.meta.lastVersion).load(meta.location)
    val expected = spark.sql(text)
    actual.select("k", "lo", "hi").exceptAll(expected).count() shouldBe 0L
    expected.exceptAll(actual.select("k", "lo", "hi")).count() shouldBe 0L
    result.meta.lastVersion should be > meta.lastVersion
  }
}
