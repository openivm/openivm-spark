package org.openivm.spark.commands

import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.catalog.CatalogTableType
import org.openivm.spark.common.{DeltaSourcePolicy, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class OwnedInnerReuseProbe extends IvmParitySpecBase("owned-inner-reuse-probe") with CdfMode {
  it("uses the ordinary grouped writer after its public catalog relation is removed") {
    sql("CREATE TABLE oir_src (k INT, v INT) USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true')")
    sql("INSERT INTO oir_src VALUES (1, 2), (1, 7), (2, 4)")
    sql("""CREATE MATERIALIZED VIEW oir_child REFRESH POLICY INCREMENTAL STRICT AS
          |SELECT k, MIN(v) AS lo, MAX(v) AS hi FROM oir_src
          |WITH ('skipChangeCommits'='false') GROUP BY k""".stripMargin)
    val name = TableIdentifier("oir_child")
    val meta = MvCatalog.lookup(spark, name).get
    meta.properties should contain key DeltaSourcePolicy.Property
    val catalog = spark.sessionState.catalog
    catalog.getTableMetadata(name).tableType shouldBe CatalogTableType.EXTERNAL
    catalog.dropTable(name, ignoreIfNotExists = false, purge = false)
    catalog.tableExists(name) shouldBe false
    sql("DELETE FROM oir_src WHERE k = 1 AND v = 7")
    sql("INSERT INTO oir_src VALUES (2, 9), (3, 6)")
    val query = spark.sql(meta.querySql).queryExecution.analyzed
    val profile = RefreshProfile.start(spark, "oir_child", RefreshProfile.Mode.Refresh)
    val staging = new AgedCdf
    try {
      val result = DeltaInputRefresh.run(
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
      val actual = spark.read.format("delta").option("versionAsOf", result.meta.lastVersion).load(meta.location)
      val expected = sql("SELECT k, MIN(v) AS lo, MAX(v) AS hi FROM oir_src GROUP BY k")
      actual.select("k", "lo", "hi").exceptAll(expected).count() shouldBe 0L
      expected.exceptAll(actual.select("k", "lo", "hi")).count() shouldBe 0L
      result.meta.lastVersion should be > meta.lastVersion
      catalog.tableExists(name) shouldBe false
    } finally {
      staging.release()
      profile.flush()
    }
  }
}
