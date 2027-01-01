package org.openivm.spark.commands

import java.io.File

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{DeltaSourcePolicy, MvCatalog, RefreshPolicy}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class HiddenMvTargetSpec extends IvmParitySpecBase("hidden-mv-target") with CdfMode {
  it("inherits skipChangeCommits unchanged while stopping at the reserved cut") {
    sql("CREATE TABLE hmt_policy_source (id INT, amount BIGINT) USING DELTA")
    sql("INSERT INTO hmt_policy_source VALUES (1, 10), (2, 20)")
    val query = "SELECT id, SUM(amount) AS total FROM hmt_policy_source GROUP BY id"
    def capture(): CdfCreateSnapshots.Captured = {
      val plan                   = spark.sql(query).queryExecution.analyzed
      val (names, schemas, _, _) = MvCommandHelper.collectSourceSchemas(plan)
      CdfCreateSnapshots.capture(spark, names, schemas, Nil, plan)
    }
    val child = TableIdentifier("hmt_policy_child", Some("default"))
    val pair = ReservedCreate.reservePair(
      spark,
      query,
      new File(warehouseDir, "policy-parent").toURI.toString,
      new File(warehouseDir, "policy-child").toURI.toString
    )
    val target = HiddenMvTarget.Target(TableIdentifier("hmt_policy_parent", Some("default")), child, pair)
    HiddenMvTarget(spark, target.copy(inputCut = Some(capture()))) {
      CreateMaterializedViewCommand(
        child,
        spark.sessionState.sqlParser.parseQuery(query),
        target.properties,
        ifNotExists = true,
        Some("delta"),
        query,
        refreshPolicy = RefreshPolicy.IncrementalStrict,
        sourceOptions =
          Seq(DeltaSourcePolicy.Declaration(Seq("hmt_policy_source"), DeltaSourcePolicy("cdf", skip = true))),
        inputDefaults = false
      ).run(spark)
    }
    def exact(rows: String): Unit = {
      val expected =
        spark.sql(s"SELECT id, SUM(amount) AS total FROM VALUES $rows AS logical_source(id, amount) GROUP BY id")
      val meta   = MvCatalog.lookupStored(spark, child).get
      val actual = HiddenMvTarget(spark, target)(HiddenMvTarget.rows(spark, child, meta.lastVersion))
      assert(actual.exceptAll(expected).count() == 0L)
      assert(expected.exceptAll(actual).count() == 0L)
      assert(meta.refreshPolicy == RefreshPolicy.IncrementalStrict)
    }
    exact("(1, CAST(10 AS BIGINT)), (2, CAST(20 AS BIGINT))")
    sql("INSERT INTO hmt_policy_source VALUES (1, 7)")
    val cut = capture()
    sql("UPDATE hmt_policy_source SET amount = 100 WHERE id = 1")
    HiddenMvTarget(spark, target.copy(inputCut = Some(cut)))(RefreshMaterializedViewCommand(child).run(spark))
    exact("(1, CAST(10 AS BIGINT)), (2, CAST(20 AS BIGINT)), (1, CAST(7 AS BIGINT))")
    assert(MvCatalog.lookupStored(spark, child).get.changeWatermarks == cut.versions.map { case (name, version) =>
      name -> org.openivm.spark.common.ChangeWatermark.DeltaVersion(version)
    })
    sql("DELETE FROM hmt_policy_source WHERE id = 2")
    sql("INSERT INTO hmt_policy_source VALUES (3, 5)")
    HiddenMvTarget(spark, target)(RefreshMaterializedViewCommand(child).run(spark))
    exact("(1, CAST(10 AS BIGINT)), (2, CAST(20 AS BIGINT)), (1, CAST(7 AS BIGINT)), (3, CAST(5 AS BIGINT))")
    HiddenMvTarget(spark, target)(DropMaterializedViewCommand(child, ifExists = true).run(spark))
    assert(MaterializedViewLifecycle.removed(spark, child, new Path(pair.child.path)))
  }

  it("keeps CREATE and REFRESH at the reserved cut when source commits arrive later") {
    sql("CREATE TABLE hmt_cut_source (id INT, amount BIGINT) USING DELTA")
    sql("INSERT INTO hmt_cut_source VALUES (1, 10), (1, 20)")
    val query = "SELECT id, SUM(amount) AS total FROM hmt_cut_source GROUP BY id"
    def capture(): CdfCreateSnapshots.Captured = {
      val plan                   = spark.sql(query).queryExecution.analyzed
      val (names, schemas, _, _) = MvCommandHelper.collectSourceSchemas(plan)
      CdfCreateSnapshots.capture(spark, names, schemas, Nil, plan)
    }
    val initial = capture()
    val parent  = TableIdentifier("hmt_cut_parent", Some("default"))
    val child   = TableIdentifier("hmt_cut_child", Some("default"))
    val pair = ReservedCreate.reservePair(
      spark,
      query,
      new File(warehouseDir, "cut-parent").toURI.toString,
      new File(warehouseDir, "cut-child").toURI.toString
    )
    val target    = HiddenMvTarget.Target(parent, child, pair)
    val clock     = 1700000000000000L
    val operation = org.openivm.spark.common.RewriteLineage.sha256Utf8(pair.binding)
    val input = ReservedCreate.PairInput(
      operation,
      -1L,
      -1L,
      initial.properties(CdfCreateSnapshots.Property),
      initial.sources.map(s => s.name -> s.schema.json).toMap,
      clock
    )
    ReservedCreate.recordInput(spark, pair, input)
    assert(ReservedCreate.recoverInput(spark.newSession(), pair, operation).contains(input))
    intercept[IllegalArgumentException](ReservedCreate.recordInput(spark, pair, input.copy(clockMicros = clock + 1L)))
    val initialTarget = target.copy(inputOperation = Some(operation))
    sql("INSERT INTO hmt_cut_source VALUES (2, 40)")
    HiddenMvTarget(spark, initialTarget) {
      CreateMaterializedViewCommand(
        child,
        spark.sessionState.sqlParser.parseQuery(query),
        target.properties,
        ifNotExists = true,
        Some("delta"),
        query,
        refreshPolicy = RefreshPolicy.IncrementalStrict,
        inputDefaults = false
      ).run(spark)
    }
    def exact(cut: CdfCreateSnapshots.Captured): Unit = {
      val expected = cut.initialRows(spark, spark.sql(query).queryExecution.analyzed)
      val meta     = MvCatalog.lookupStored(spark, child).get
      val actual   = HiddenMvTarget(spark, target)(HiddenMvTarget.rows(spark, child, meta.lastVersion))
      assert(actual.exceptAll(expected).count() == 0L)
      assert(expected.exceptAll(actual).count() == 0L)
      assert(meta.changeWatermarks == cut.versions.map { case (source, version) =>
        source -> org.openivm.spark.common.ChangeWatermark.DeltaVersion(version)
      })
    }
    exact(initial)
    val parentSql =
      s"WITH core AS ($query) SELECT id, total, current_timestamp() AS tick FROM core " +
        "WHERE total > dayofmonth(current_date())"
    val parentPlan = spark.sql(parentSql).queryExecution.analyzed
    val split      = ClockFreeCore.split(spark, parentSql, parentPlan).get
    val token = HiddenMvTarget(spark, initialTarget) {
      val receipt = HiddenMvTarget.consumption(spark, child, clock)
      val rows    = HiddenMvTarget.parentRows(spark, child, split, receipt)
      ReservedCreate.write(
        spark,
        pair.parent.path,
        rows,
        Map(CreateCommitReceipt.TokenKey -> pair.parent.writeToken),
        Nil,
        Nil,
        Set.empty,
        pair.binding,
        "",
        Some(pair),
        Some(receipt)
      )
      receipt
    }
    val written = DeltaLog.forTable(spark, new Path(pair.parent.path)).update()
    assert(written.metadata.configuration(ReservedCreate.ConsumedKey) == token)
    val receipt = ReservedCreate.recoverConsumption(spark.newSession(), pair, token)
    assert(ReservedCreate.recoverInput(spark.newSession(), pair, receipt.input).contains(input))
    val expectedParent = initial.initialRows(spark, ClockWindow.freeze(spark, parentPlan, clock).get)
    val parentRows     = spark.read.format("delta").load(pair.parent.path)
    assert(parentRows.exceptAll(expectedParent).count() == 0L)
    assert(expectedParent.exceptAll(parentRows).count() == 0L)
    val next = capture()
    val nextInput = input.copy(
      operation = org.openivm.spark.common.RewriteLineage.sha256Utf8("next:" + operation),
      parentVersion = written.version,
      childVersion = MvCatalog.lookupStored(spark, child).get.lastVersion,
      sourceCut = next.properties(CdfCreateSnapshots.Property),
      clockMicros = clock + 86400000000L
    )
    ReservedCreate.recordInput(spark, pair, nextInput)
    val nextTarget = target.copy(inputOperation = Some(nextInput.operation))
    sql("UPDATE hmt_cut_source SET amount = 100 WHERE id = 2")
    HiddenMvTarget(spark, nextTarget)(RefreshMaterializedViewCommand(child).run(spark))
    exact(next)
    val nextToken = HiddenMvTarget(spark, nextTarget) {
      val receipt = HiddenMvTarget.consumption(spark, child, nextInput.clockMicros)
      val rows    = HiddenMvTarget.parentRows(spark, child, split, receipt)
      val version = ReservedCreate.refreshParent(spark, pair, receipt, rows)
      assert(ReservedCreate.refreshParent(spark, pair, receipt, rows) == version)
      receipt
    }
    val refreshedParent = spark.read.format("delta").load(pair.parent.path)
    val expectedNext    = next.initialRows(spark, ClockWindow.freeze(spark, parentPlan, nextInput.clockMicros).get)
    assert(refreshedParent.exceptAll(expectedNext).count() == 0L)
    assert(expectedNext.exceptAll(refreshedParent).count() == 0L)
    assert(
      DeltaLog
        .forTable(spark, new Path(pair.parent.path))
        .update()
        .metadata
        .configuration(ReservedCreate.ConsumedKey) == nextToken
    )
    val last = capture()
    HiddenMvTarget(spark, target)(RefreshMaterializedViewCommand(child).run(spark))
    exact(last)
    intercept[IllegalArgumentException] {
      HiddenMvTarget(spark, target.copy(inputCut = Some(next)))(RefreshMaterializedViewCommand(child).run(spark))
    }
    exact(last)
    val replayed = HiddenMvTarget(spark, target)(HiddenMvTarget.parentRows(spark, child, split, token))
    assert(replayed.exceptAll(expectedParent).count() == 0L)
    assert(expectedParent.exceptAll(replayed).count() == 0L)
  }

  it("maintains a STRICT private core without registering a public relation") {
    sql("CREATE TABLE hmt_source (id INT, amount BIGINT) USING DELTA")
    sql("INSERT INTO hmt_source VALUES (1, 10), (1, 20), (2, 5)")
    val query  = "SELECT id, SUM(amount) AS total FROM hmt_source GROUP BY id"
    val parent = TableIdentifier("hmt_parent", Some("default"))
    val child  = TableIdentifier("hmt_child", Some("default"))
    val pair = ReservedCreate.reservePair(
      spark,
      query,
      new File(warehouseDir, "private-parent").toURI.toString,
      new File(warehouseDir, "private-child").toURI.toString
    )
    val target = HiddenMvTarget.Target(parent, child, pair)
    val create = CreateMaterializedViewCommand(
      child,
      spark.sessionState.sqlParser.parseQuery(query),
      target.properties,
      ifNotExists = true,
      Some("delta"),
      query,
      refreshPolicy = RefreshPolicy.IncrementalStrict,
      inputDefaults = false
    )
    HiddenMvTarget(spark, target)(create.run(spark))
    assert(!spark.catalog.tableExists("default.hmt_child"))
    assert(!spark.catalog.tableExists("default.hmt_child__ivm_data"))
    def exact(): Unit = {
      val expected = spark.sql(query)
      val actual   = spark.read.format("delta").load(pair.child.path).select("id", "total")
      assert(actual.exceptAll(expected).count() == 0L)
      assert(expected.exceptAll(actual).count() == 0L)
    }
    exact()
    sql("INSERT INTO hmt_source VALUES (1, 7), (3, 2)")
    sql("UPDATE hmt_source SET amount = 8 WHERE id = 2")
    sql("DELETE FROM hmt_source WHERE id = 3")
    HiddenMvTarget(spark, target)(RefreshMaterializedViewCommand(child).run(spark))
    exact()
    assert(MvCatalog.lookupStored(spark, child).exists(_.refreshPolicy == RefreshPolicy.IncrementalStrict))
    val refusal = intercept[IllegalArgumentException](RefreshMaterializedViewCommand(child).run(spark))
    assert(refusal.getMessage.contains("HIDDEN_MATERIALIZED_VIEW"))
    intercept[IllegalArgumentException](DropMaterializedViewCommand(child, ifExists = true).run(spark))
    intercept[IllegalArgumentException](VerifyMaterializedViewCommand(child, None).run(spark))
    intercept[IllegalArgumentException](ShowRefreshEligibilityCommand(child, "").run(spark))
    intercept[IllegalArgumentException](ExplainCreateMaterializedViewCommand(child, query).run(spark))
    intercept[IllegalArgumentException](ShowMaterializedViewRefreshSqlCommand(child, query).run(spark))
    intercept[IllegalArgumentException](
      AlterMaterializedViewSetRefreshPolicyCommand(child, RefreshPolicy.Full).run(spark)
    )
    exact()
    HiddenMvTarget(spark, target)(DropMaterializedViewCommand(child, ifExists = true).run(spark))
    assert(MaterializedViewLifecycle.removed(spark, child, new Path(pair.child.path)))
  }

  it("maintains a private grouped join with HAVING as groups enter and leave") {
    sql("CREATE TABLE hmt_sales (id INT, amount BIGINT) USING DELTA")
    sql("CREATE TABLE hmt_lookup (id INT, label STRING) USING DELTA")
    sql("INSERT INTO hmt_sales VALUES (1, 10), (1, 20), (2, 5)")
    sql("INSERT INTO hmt_lookup VALUES (1, 'one'), (2, 'two')")
    val query =
      """SELECT l.label, SUM(s.amount) AS total
        |FROM hmt_sales s JOIN hmt_lookup l ON s.id = l.id
        |GROUP BY l.label HAVING SUM(s.amount) > 15""".stripMargin
    val parent = TableIdentifier("hmt_join_parent", Some("default"))
    val child  = TableIdentifier("hmt_join_child", Some("default"))
    val pair = ReservedCreate.reservePair(
      spark,
      query,
      new File(warehouseDir, "join-parent").toURI.toString,
      new File(warehouseDir, "join-child").toURI.toString
    )
    val target = HiddenMvTarget.Target(parent, child, pair)
    HiddenMvTarget(spark, target) {
      CreateMaterializedViewCommand(
        child,
        spark.sessionState.sqlParser.parseQuery(query),
        target.properties,
        ifNotExists = true,
        Some("delta"),
        query,
        refreshPolicy = RefreshPolicy.IncrementalStrict,
        inputDefaults = false
      ).run(spark)
    }
    def exact(): Unit = {
      val expected = spark.sql(query)
      val meta     = MvCatalog.lookupStored(spark, child).get
      val actual   = HiddenMvTarget(spark, target)(HiddenMvTarget.rows(spark, child, meta.lastVersion))
      assert(actual.exceptAll(expected).count() == 0L)
      assert(expected.exceptAll(actual).count() == 0L)
      assert(!spark.catalog.tableExists("default.hmt_join_child"))
      assert(!spark.catalog.tableExists("default.hmt_join_child__ivm_data"))
    }
    exact()
    val initialVersion = MvCatalog.lookupStored(spark, child).get.lastVersion
    sql("DELETE FROM hmt_sales WHERE id = 1 AND amount = 20")
    sql("UPDATE hmt_lookup SET label = 'renamed' WHERE id = 2")
    sql("INSERT INTO hmt_sales VALUES (2, 40)")
    HiddenMvTarget(spark, target)(RefreshMaterializedViewCommand(child).run(spark))
    exact()
    val expectedInitial = spark.sql(
      """SELECT l.label, SUM(s.amount) AS total
        |FROM hmt_sales VERSION AS OF 1 s JOIN hmt_lookup VERSION AS OF 1 l ON s.id = l.id
        |GROUP BY l.label HAVING SUM(s.amount) > 15""".stripMargin
    )
    val initial = HiddenMvTarget(spark, target)(HiddenMvTarget.rows(spark, child, initialVersion))
    assert(initial.exceptAll(expectedInitial).count() == 0L)
    assert(expectedInitial.exceptAll(initial).count() == 0L)
    HiddenMvTarget(spark, target) {
      intercept[IllegalArgumentException](HiddenMvTarget.rows(spark, child, Long.MaxValue))
      intercept[IllegalArgumentException](HiddenMvTarget(spark, target)(()))
    }
    val path = new Path(pair.child.path)
    val fs   = path.getFileSystem(spark.sessionState.newHadoopConf())
    assert(fs.delete(path, true))
    DeltaLog.invalidateCache(spark, path)
    val foreign = spark.range(1L).toDF("foreign")
    foreign.write.format("delta").save(pair.child.path)
    HiddenMvTarget(spark, target) {
      val refused = intercept[IllegalArgumentException](DropMaterializedViewCommand(child, ifExists = true).run(spark))
      assert(refused.getMessage.contains("ownership changed"))
    }
    val kept = spark.read.format("delta").load(pair.child.path)
    assert(kept.exceptAll(foreign).count() == 0L)
    assert(foreign.exceptAll(kept).count() == 0L)
    assert(MvCatalog.lookupStored(spark, child).isDefined)
    assert(fs.delete(path, true))
    DeltaLog.invalidateCache(spark, path)
    intercept[IllegalArgumentException](DropMaterializedViewCommand(child, ifExists = true).run(spark))
    HiddenMvTarget(spark, target)(DropMaterializedViewCommand(child, ifExists = true).run(spark))
    assert(MaterializedViewLifecycle.removed(spark, child, path))
    assert(
      org.openivm.spark.common.CdfWatermarkCatalog
        .getAll(
          spark,
          MvCommandHelper.metaName(child),
          Seq("default.hmt_sales", "default.hmt_lookup")
        )
        .isEmpty
    )
  }
}
