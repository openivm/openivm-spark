package org.openivm.spark.commands

import java.io.File

import org.openivm.spark.common.FeatureGate

class ManagedReaderRestatementCdfSpec extends SourceHistoryLossScenarios("managed-reader-restatement") {
  override protected def extraSparkConf: Map[String, String] =
    super.extraSparkConf + (FeatureGate.StateSyncUriKey -> new File(warehouseDir, "remote").toURI.toString)

  Seq(("kept", "v + 10", "AUTO"), ("retyped", "CAST(v AS STRING)", "INCREMENTAL STRICT")).foreach {
    case (shape, expr, policy) =>
      it(s"restates a $policy reader in place when its upstream projection is $shape") {
        val db = s"mrs_$shape"
        FabricLakehouseCatalog.schema(spark, db, Some(s"$warehouseDir/${db}_house/Tables"))
        val (base, parent, reader, downstream) = (s"$db.src", s"$db.parent", s"$db.reader", s"$db.downstream")
        sql(s"CREATE TABLE $base (id INT, v INT) USING DELTA")
        sql(s"INSERT INTO $base VALUES (1, 3), (2, 5), (2, 5)")
        val body = s"SELECT v FROM $parent"
        create(parent, "AUTO", s"SELECT id, v FROM $base")
        create(reader, policy, body)
        create(downstream, "AUTO", s"SELECT v FROM $reader")
        val before      = meta(reader)
        val saved       = meta(downstream)
        val replacement = s"SELECT id, $expr AS v FROM $base WHERE id = 2"
        create(parent, "AUTO", replacement, orReplace = true)
        def plainRefresh(): Unit = sql(s"REFRESH MATERIALIZED VIEW $reader").collect()
        val failure              = intercept[SourceIdentityRebindingException](plainRefresh())
        failure.getMessage should include("CREATE OR REPLACE MATERIALIZED VIEW")
        failure.getMessage should not include "DROP"
        backingVersion(reader) shouldBe before.lastVersion
        create(reader, policy, body, orReplace = true)
        meta(reader).location shouldBe before.location
        backingVersion(reader) shouldBe before.lastVersion + 1L
        meta(reader).refreshPolicy shouldBe before.refreshPolicy
        spark.table(reader).schema("v").dataType shouldBe spark.table(parent).schema("v").dataType
        assertMvCorrect(reader, body)
        val historical = s"mrs_history_$shape"
        spark.sql(s"SELECT v FROM $reader VERSION AS OF ${before.lastVersion}").createOrReplaceTempView(historical)
        assertMvCorrect(historical, s"SELECT v FROM $base")
        meta(downstream) shouldBe saved
        assertMvCorrect(downstream, s"SELECT v FROM $base")
        val downBody = s"SELECT v FROM $reader"
        create(downstream, "AUTO", downBody, orReplace = true)
        assertMvCorrect(downstream, downBody)
        sql(s"INSERT INTO $base VALUES (2, 7), (2, 7), (1, 99)")
        refresh(parent)
        assertMvCorrect(parent, replacement)
        plainRefresh()
        assertMvCorrect(reader, body)
        sql(s"DROP MATERIALIZED VIEW $parent CASCADE")
        spark.catalog.tableExists(reader) shouldBe false
        spark.catalog.tableExists(downstream) shouldBe false
      }
  }

  it("rebinds a reader across a table-to-wrapper promotion without trusting a reused former path") {
    val db = "mrs_kind"
    FabricLakehouseCatalog.schema(spark, db, Some(s"$warehouseDir/${db}_house/Tables"))
    val (base, parent, reader) = (s"$db.src", s"$db.parent", s"$db.reader")
    sql(s"CREATE TABLE $base (id INT) USING DELTA")
    sql(s"INSERT INTO $base VALUES (1),(1),(2)")
    create(parent, "AUTO", s"SELECT id FROM $base")
    val former = meta(parent).location
    val body   = s"SELECT id FROM $parent"
    create(reader, "AUTO", body)
    val old = meta(reader)
    create(parent, "AUTO", s"SELECT id, COUNT(*) AS n FROM $base GROUP BY id HAVING COUNT(*) > 1", orReplace = true)
    sql(s"CREATE TABLE delta.`$former` USING DELTA AS SELECT 99 AS id")
    intercept[SourceIdentityRebindingException](refresh(reader)).getMessage should include("CREATE OR REPLACE")
    create(reader, "AUTO", body, orReplace = true)
    meta(reader).refreshType shouldBe old.refreshType
    meta(reader).location shouldBe old.location
    assertMvCorrect(reader, body)
    assertMvCorrect(s"delta.`$former`", "SELECT 99 AS id")
    sql(s"INSERT INTO $base VALUES (2),(3)")
    refresh(parent)
    refresh(reader)
    assertMvCorrect(reader, body)
    sql(s"DROP MATERIALIZED VIEW $reader")
    sql(s"DROP MATERIALIZED VIEW $parent")
  }

  it("names DROP and CREATE only when the stored reader query can no longer resolve") {
    val db = "mrs_removed"
    FabricLakehouseCatalog.schema(spark, db, Some(s"$warehouseDir/${db}_house/Tables"))
    sql(s"CREATE TABLE $db.src (id INT, v INT) USING DELTA")
    sql(s"INSERT INTO $db.src VALUES (1, 3), (2, 5), (2, 5)")
    create(s"$db.parent", "AUTO", s"SELECT id, v FROM $db.src")
    val reader = s"$db.reader"
    val body   = s"SELECT v FROM $db.parent"
    create(reader, "AUTO", body)
    val before = meta(reader)
    create(s"$db.parent", "AUTO", s"SELECT id FROM $db.src", orReplace = true)
    val failure = intercept[SourceIdentityRebindingException](refresh(reader))
    failure.getMessage should include("DROP MATERIALIZED VIEW")
    failure.getMessage should include("CREATE")
    failure.getMessage should not include "CREATE OR REPLACE"
    intercept[Exception](create(reader, "AUTO", body, orReplace = true))
    meta(reader) shouldBe before
    backingVersion(reader) shouldBe before.lastVersion
    assertMvCorrect(reader, s"SELECT v FROM $db.src")
  }
}
