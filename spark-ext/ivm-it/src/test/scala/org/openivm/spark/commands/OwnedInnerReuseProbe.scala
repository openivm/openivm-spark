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
    sql("INSERT INTO oir_plan_src VALUES (1, 19), (3, 8)")
    sql("INSERT INTO oir_plan_dim VALUES (1), (3)")
    intercept[IllegalArgumentException] {
      split.createChild(spark, child, cut.withInput(split.source.name, () => spark.table("oir_plan_src")))
    }
    spark.sessionState.catalog.tableExists(child) shouldBe false
    val owner = OwnedInnerView.Owner(
      MvCatalog.qualifiedName(spark, TableIdentifier("oir_plan")),
      java.util.UUID.randomUUID().toString
    )
    val meta = OwnedInnerLifecycle.internally { split.createChild(spark, child, cut, Some(owner)) }
    OwnedInnerView.owner(meta) shouldBe Some(owner)
    val physical = org.apache.spark.sql.delta.DeltaLog
      .forTable(spark, new org.apache.hadoop.fs.Path(meta.location))
      .update()
    physical.metadata.configuration.get(OwnedInnerView.OwnerProperty) shouldBe
      meta.properties.get(OwnedInnerView.OwnerProperty)
    meta.changeWatermarks shouldBe Map(split.source.name -> ChangeWatermark.DeltaVersion(split.source.version))
    val childRows = spark.read.format("delta").option("versionAsOf", meta.lastVersion).load(meta.location)
    val rebound   = cut.initialRows(spark, split.bind(spark, childRows).queryExecution.analyzed)
    val expected  = cut.initialRows(spark, analyzed)
    rebound.queryExecution.analyzed.output shouldBe analyzed.output
    rebound.exceptAll(expected).count() shouldBe 0L
    expected.exceptAll(rebound).count() shouldBe 0L
    val rewritten = cut.initialRows(spark, spark.sql(split.outerSql(child)).queryExecution.analyzed)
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
    val end = CdfCreateSnapshots.capture(spark, sources, schemas, Nil, analyzed)
    sql("INSERT INTO oir_cut_raw VALUES (2, 13)")
    refreshMv("oir_cut_source")
    RefreshMaterializedViewCommand(name, ownedInputCut = Some(end)).run(spark)
    val refreshed = MvCatalog.lookup(spark, name).get
    refreshed.changeWatermarks shouldBe end.versions.map { case (source, version) =>
      source -> ChangeWatermark.DeltaVersion(version)
    }
    val actual   = spark.read.format("delta").option("versionAsOf", refreshed.lastVersion).load(meta.location)
    val expected = end.initialRows(spark, analyzed)
    actual.select("k", "lo", "hi").exceptAll(expected).count() shouldBe 0L
    expected.exceptAll(actual.select("k", "lo", "hi")).count() shouldBe 0L
    refreshed.lastVersion should be > meta.lastVersion
    refreshMv(name.table)
    val finalMeta = MvCatalog.lookup(spark, name).get
    val finalRows = spark.read.format("delta").option("versionAsOf", finalMeta.lastVersion).load(meta.location)
    val latest    = spark.sql(text)
    finalRows.select("k", "lo", "hi").exceptAll(latest).count() shouldBe 0L
    latest.exceptAll(finalRows.select("k", "lo", "hi")).count() shouldBe 0L
  }

  it("refreshes the owned pair at one cut and consumes a child committed before an interrupted outer") {
    sql("CREATE TABLE oir_pair_src (k INT, v INT) USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true')")
    sql("CREATE TABLE oir_pair_dim (k INT) USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true')")
    sql("INSERT INTO oir_pair_src VALUES (1, 2), (1, 7), (2, 4)")
    sql("INSERT INTO oir_pair_dim VALUES (1), (1), (2)")
    val text = """WITH daily AS (
      |SELECT k, MIN(v) AS lo, MAX(v) AS hi FROM oir_pair_src GROUP BY k)
      |SELECT d.k, SUM(d.hi) AS total FROM daily d JOIN oir_pair_dim r ON d.k = r.k
      |JOIN oir_pair_src s ON d.k = s.k GROUP BY d.k""".stripMargin
    val name = "oir_pair_parent"
    spark.conf.set(OwnedInnerView.EnabledKey, "true")
    try {
      sql(s"CREATE MATERIALIZED VIEW $name REFRESH POLICY INCREMENTAL STRICT AS $text")
      val parent  = MvCatalog.lookup(spark, TableIdentifier(name)).get
      val binding = OwnedInnerView.binding(parent).get
      binding.originalSql shouldBe text
      OwnedInnerView.requireChild(spark, parent, binding).refreshPolicy shouldBe RefreshPolicy.IncrementalStrict
      assertMvCorrect(name, text)
      val initial = spark.sql(text).localCheckpoint(eager = true)
      try {
        sql("INSERT INTO oir_pair_src VALUES (1, 19), (3, 8)")
        sql("INSERT INTO oir_pair_dim VALUES (1), (3)")
        val stopped = intercept[IllegalStateException] {
          OwnedPairFaults.withAfterChildCommit(throw new IllegalStateException("pair stopped")) {
            refreshMv(name)
          }
        }
        stopped.getMessage shouldBe "pair stopped"
        spark.table(name).exceptAll(initial).count() shouldBe 0L
        initial.exceptAll(spark.table(name)).count() shouldBe 0L
        refreshMv(name)
        assertMvCorrect(name, text)
      } finally initial.unpersist()

      sql("INSERT INTO oir_pair_src VALUES (2, 23)")
      sql("INSERT INTO oir_pair_dim VALUES (2)")
      val frozen = spark.sql(text).localCheckpoint(eager = true)
      try {
        OwnedPairFaults.withAfterChildCommit {
          sql("INSERT INTO oir_pair_src VALUES (2, 29), (4, 31)")
          sql("INSERT INTO oir_pair_dim VALUES (2), (4)")
        } {
          refreshMv(name)
        }
        spark.table(name).exceptAll(frozen).count() shouldBe 0L
        frozen.exceptAll(spark.table(name)).count() shouldBe 0L
      } finally frozen.unpersist()
      spark.conf.unset(OwnedInnerView.EnabledKey)
      refreshMv(name)
      assertMvCorrect(name, text)
      val before = mvDataVersion(name)
      intercept[IllegalArgumentException] { sql(s"REFRESH MATERIALIZED VIEW $name FULL") }
      mvDataVersion(name) shouldBe before
    } finally spark.conf.unset(OwnedInnerView.EnabledKey)
  }
}
