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
    exact()
  }
}
