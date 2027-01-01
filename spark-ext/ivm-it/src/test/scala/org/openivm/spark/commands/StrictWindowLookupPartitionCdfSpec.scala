package org.openivm.spark.commands

import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class StrictWindowLookupPartitionCdfSpec extends IvmParitySpecBase("strict-window-lookup") with CdfMode {
  override protected def extraSparkConf: Map[String, String] =
    Map(FeatureGate.ProfileRefreshKey -> "true", FeatureGate.StateSyncAsyncEnabledKey -> "false")
  private val hash = "0123456789abcdef0123456789abcdef"
  private val strict =
    s"TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash') REFRESH POLICY INCREMENTAL STRICT"

  // DISTINCT over ROW_NUMBER whose partition reads the nullable side of LEFT JOINs.
  private def query(p: String, partition: String): String =
    s"""SELECT DISTINCT e.id, a.region, b.tier,
       | ROW_NUMBER() OVER (PARTITION BY $partition ORDER BY e.ts DESC, e.id, b.tier) AS rn
       |FROM ${p}_events e LEFT JOIN ${p}_accounts_current a ON e.k = a.k
       |LEFT JOIN ${p}_tiers_current b ON e.j = b.j""".stripMargin

  private def refresh(p: String, query: String): Unit = {
    Seq("events", "accounts_current", "tiers_current").foreach(n => refreshMv(s"${p}_$n"))
    val view  = s"${p}_dim"
    val start = mvDataVersion(view)
    val row   = sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()
    row.getAs[String]("outcome") shouldBe "incremental_executed"
    row.getAs[String]("reason") shouldBe "window_partition_keys"
    assertMvCorrect(view, query)
    val path     = mvDataLocation(view)
    val previous = spark.read.format("delta").option("versionAsOf", start).load(path)
    val current  = spark.read.format("delta").load(path)
    val feed =
      spark.read.format("delta").option("readChangeFeed", "true").option("startingVersion", start + 1).load(path)
    def images(kinds: String) = feed.where(s"_change_type IN ($kinds)").selectExpr(current.columns.toSeq: _*)
    val added                 = previous.union(images("'insert','update_postimage'"))
    val removed               = current.union(images("'delete','update_preimage'"))
    added.exceptAll(removed).count() shouldBe 0L
    removed.exceptAll(added).count() shouldBe 0L
  }

  private def run(p: String, partition: String): Unit = {
    sql(s"CREATE TABLE ${p}_raw (id INT, k INT, j INT, ts INT) USING DELTA")
    sql(s"CREATE TABLE ${p}_accounts (k INT, region STRING) USING DELTA")
    sql(s"CREATE TABLE ${p}_tiers (j INT, tier STRING) USING DELTA")
    sql(s"INSERT INTO ${p}_raw SELECT id, id % 9, id % 4, id FROM range(60)")
    sql(s"INSERT INTO ${p}_accounts SELECT id, concat('r', id % 3) FROM range(8)")
    sql(s"INSERT INTO ${p}_tiers SELECT id, concat('t', id) FROM range(3)")
    sql(s"CREATE MATERIALIZED VIEW ${p}_events AS SELECT id, k, j, ts FROM ${p}_raw")
    sql(s"CREATE MATERIALIZED VIEW ${p}_accounts_current AS SELECT k, region FROM ${p}_accounts")
    sql(s"CREATE MATERIALIZED VIEW ${p}_tiers_current AS SELECT j, tier FROM ${p}_tiers")
    val q = query(p, partition)
    sql(s"CREATE MATERIALIZED VIEW ${p}_dim $strict AS $q")

    // Every input changes, including a lookup delete that null-extends its events.
    sql(s"INSERT INTO ${p}_raw VALUES (100, 2, 1, 100), (101, 8, 3, 101)")
    sql(s"UPDATE ${p}_raw SET ts = ts + 200 WHERE id = 7")
    sql(s"DELETE FROM ${p}_raw WHERE id = 11")
    sql(s"UPDATE ${p}_accounts SET region = 'r9' WHERE k = 1")
    sql(s"DELETE FROM ${p}_accounts WHERE k = 5")
    sql(s"INSERT INTO ${p}_accounts VALUES (8, 'r0')")
    sql(s"UPDATE ${p}_tiers SET tier = 't9' WHERE j = 2")
    refresh(p, q)

    // Only the lookups change.
    sql(s"UPDATE ${p}_accounts SET region = 'r1' WHERE k = 0")
    sql(s"INSERT INTO ${p}_accounts VALUES (5, 'r2')")
    sql(s"DELETE FROM ${p}_tiers WHERE j = 0")
    refresh(p, q)
  }

  it("refreshes a window partitioned by a LEFT JOIN lookup column without refusing the preserved input") {
    run("swl", "a.region")
  }

  it("refreshes a window partitioned across the preserved input and a LEFT JOIN lookup") {
    run("swlx", "e.k, a.region, b.tier")
  }

  it("repairs a ranked owner when its selected lookup changes or loses a match") {
    sql("CREATE TABLE swr_raw (owner INT, id INT, ts INT) USING DELTA")
    sql("CREATE TABLE swr_labels (id INT, label STRING) USING DELTA")
    sql("INSERT INTO swr_raw VALUES (1,10,1),(1,20,2),(2,20,3),(3,30,1),(NULL,40,1)")
    sql("INSERT INTO swr_labels VALUES (10,'a'),(20,'b'),(20,'b')")
    sql("CREATE MATERIALIZED VIEW swr_events AS SELECT * FROM swr_raw")
    sql("CREATE MATERIALIZED VIEW swr_lookup AS SELECT * FROM swr_labels")
    val q = """WITH ranked AS (
              |  SELECT *, ROW_NUMBER() OVER (PARTITION BY owner ORDER BY ts DESC, id DESC) AS rn FROM swr_events
              |), latest AS (SELECT * FROM ranked WHERE rn = 1)
              |SELECT e.owner,e.id,e.ts,l.label FROM latest e LEFT JOIN swr_lookup l ON e.id=l.id""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW swr_dim $strict AS $q")
    val child = "SELECT owner, id, label FROM swr_dim"
    sql(s"CREATE MATERIALIZED VIEW swr_child AS $child")
    def check(): Unit = {
      refreshMv("swr_events")
      refreshMv("swr_lookup")
      val row = sql(s"REFRESH MATERIALIZED VIEW swr_dim EXPECT QUERY HASH '$hash' IF EXISTS").head()
      row.getAs[String]("reason") shouldBe "window_partition_keys"
      assertMvCorrect("swr_dim", q)
      refreshMv("swr_child")
      assertMvCorrect("swr_child", child.replace("swr_dim", s"($q) dim"))
    }

    // The lookup key differs from the partition key and can serve multiple owners.
    sql("DELETE FROM swr_labels WHERE id = 20")
    sql("INSERT INTO swr_labels VALUES (30,'c'),(40,'d')")
    check()
    sql("DELETE FROM swr_raw WHERE owner = 1 AND id = 20")
    sql("UPDATE swr_raw SET id = 10 WHERE owner = 2")
    sql("INSERT INTO swr_labels VALUES (10,'a')")
    check()
  }
}
