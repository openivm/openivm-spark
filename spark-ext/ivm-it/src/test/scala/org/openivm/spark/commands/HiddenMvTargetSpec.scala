package org.openivm.spark.commands

import java.io.File

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{MvCatalog, RefreshPolicy}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class HiddenMvTargetSpec extends IvmParitySpecBase("hidden-mv-target") with CdfMode {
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
    val target = HiddenMvTarget.Target(parent, child, pair)
    sql("INSERT INTO hmt_cut_source VALUES (2, 40)")
    HiddenMvTarget(spark, target.copy(inputCut = Some(initial))) {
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
    val clock      = 1700000000000000L
    val token = HiddenMvTarget(spark, target.copy(inputCut = Some(initial))) {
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
    assert(receipt.sourceCut == initial.properties(CdfCreateSnapshots.Property))
    assert(receipt.clockMicros == clock)
    val expectedParent = initial.initialRows(spark, ClockWindow.freeze(spark, parentPlan, clock).get)
    val parentRows     = spark.read.format("delta").load(pair.parent.path)
    assert(parentRows.exceptAll(expectedParent).count() == 0L)
    assert(expectedParent.exceptAll(parentRows).count() == 0L)
    val next = capture()
    sql("UPDATE hmt_cut_source SET amount = 100 WHERE id = 2")
    HiddenMvTarget(spark, target.copy(inputCut = Some(next)))(RefreshMaterializedViewCommand(child).run(spark))
    exact(next)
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
  }
}
