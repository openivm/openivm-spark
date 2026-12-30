package org.openivm.spark.commands

import java.io.File

import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{MvCatalog, RefreshPolicy}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class HiddenMvTargetSpec extends IvmParitySpecBase("hidden-mv-target") with CdfMode {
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
