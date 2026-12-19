package org.openivm.spark.commands

import org.openivm.spark.common.{CdfWatermarkCatalog, FeatureGate, MvCatalog, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class WindowOwnerKeysCdfSpec extends IvmParitySpecBase("window-owner-keys") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey                               -> "true",
    "spark.openivm.refresh.groupProjectionAffectedKeys.enabled" -> "true"
  )
  private val policy = "REFRESH POLICY INCREMENTAL STRICT"

  private def check(name: String, query: String, step: String = "window_slice_replace"): Unit = {
    val start = mvDataVersion(name)
    refreshMv(name)
    assertMvCorrect(name, query)
    val steps = RefreshProfileCatalog.scanAll(spark).filter(_.viewName.endsWith(name))
    withClue(steps.filter(s => s.stepName.startsWith("window_")).map(s => s.stepName + " " + s.detail.take(68))) {
      steps.exists(_.stepName == step) shouldBe true
    }
    val cdf = spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", start + 1)
      .load(mvDataLocation(name))
    cdf.where("owner = 'clean'").count() shouldBe 0L
  }

  it("repairs old owners and remaining peers of a window above grouped facts and a lookup") {
    sql("CREATE TABLE usage_rows(device STRING, owner STRING, ts TIMESTAMP, n INT) USING DELTA")
    sql(
      "INSERT INTO usage_rows VALUES ('one','a','2026-01-01',6),('two','b','2026-01-01',5),('last','clean','2026-02-01',9)"
    )
    sql("CREATE TABLE uses(device STRING, note STRING) USING DELTA")
    sql("INSERT INTO uses VALUES ('one','1'),('two','2'),('last','3')")
    sql(s"CREATE MATERIALIZED VIEW usage_feed $policy AS SELECT * FROM uses")
    val q = """WITH f AS (
      | SELECT device,owner,DATE_FORMAT(ts,'yyyyMM') AS period,MAX(n) AS v
      | FROM usage_rows GROUP BY device,owner,DATE_FORMAT(ts,'yyyyMM')
      |), labeled AS (
      | SELECT f.*,d.note,COUNT(d.note) OVER(PARTITION BY SHA2(CONCAT_WS('|',f.device,f.period),256)) AS choices
      | FROM f LEFT JOIN usage_feed d ON f.device=d.device
      |)
      |SELECT owner,SUM(v) AS units FROM labeled WHERE choices=1 GROUP BY owner""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW owners $policy AS $q")
    sql("INSERT INTO usage_rows VALUES ('one','b','2026-01-02',4)")
    check("owners", q)
    sql("DELETE FROM usage_rows WHERE device='one' AND owner='b'")
    sql("INSERT INTO uses VALUES ('two','new')")
    refreshMv("usage_feed")
    check("owners", q)
    sql("DELETE FROM uses WHERE note='new'")
    refreshMv("usage_feed")
    check("owners", q)
  }

  it("uses the cross-input equality to find owners of a conditional minimum before LAG") {
    sql("CREATE TABLE moments(account STRING, link STRING, t INT) USING DELTA")
    sql("""INSERT INTO moments VALUES ('a','K',1),('a','K',1),('b','K',1),
          |('b','other',1),('clean','unrelated',1)""".stripMargin)
    sql("CREATE TABLE labels(link STRING, value INT) USING DELTA")
    sql("INSERT INTO labels VALUES ('K',4),('other',9),('unrelated',7)")
    val q = """WITH grouped AS (
      | SELECT account,t,COUNT(DISTINCT link) n,MIN(link) link FROM moments GROUP BY account,t
      |), events AS (
      | SELECT account,t,n,CASE WHEN n=1 THEN link END id,
      | LAG(link) OVER (PARTITION BY account ORDER BY t) prev FROM grouped
      |), latest AS (
      | SELECT link,value,ROW_NUMBER() OVER (PARTITION BY link ORDER BY value DESC) r FROM labels
      |)
      |SELECT a.account owner,a.t,a.prev,b.value FROM events a
      |LEFT JOIN latest b ON a.n=1 AND a.id=b.link AND b.r=1""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW timeline $policy AS $q")
    sql("UPDATE labels SET value=14 WHERE link='K'")
    check("timeline", q)
    sql("DELETE FROM moments WHERE link='other'")
    sql("DELETE FROM labels WHERE link='K'")
    check("timeline", q)
  }

  it("traces either tied candidate to its partition on lookup-only changes") {
    sql("CREATE TABLE tied_bids(owner STRING, ref INT, score INT) USING DELTA")
    sql("INSERT INTO tied_bids VALUES ('east',1,7),('east',2,7),('clean',3,8)")
    sql("CREATE TABLE tied_labels(ref INT, label STRING, rev INT) USING DELTA")
    sql("INSERT INTO tied_labels VALUES (1,'same',1),(2,'same',1),(3,'stable',1)")
    val query = """WITH bids AS (
      | SELECT *,ROW_NUMBER() OVER(PARTITION BY owner ORDER BY score DESC) rn FROM tied_bids
      |), labels AS (
      | SELECT *,ROW_NUMBER() OVER(PARTITION BY ref ORDER BY rev DESC) rn FROM tied_labels
      |)
      |SELECT b.owner,l.label FROM (SELECT * FROM bids WHERE rn=1) b
      |LEFT JOIN (SELECT * FROM labels WHERE rn=1) l ON b.ref=l.ref""".stripMargin
    val view = "tied_owners"
    sql(s"CREATE MATERIALIZED VIEW $view $policy AS $query")
    val version = mvDataVersion(view)
    // Either winner produces the same bag, but both lookup ids must reach east.
    Seq(1, 2).foreach { id =>
      sql(s"INSERT INTO tied_labels VALUES ($id,'same',2)")
      refreshMv(view)
      assertMvCorrect(view, query)
      mvDataVersion(view) shouldBe version
    }
    val scopes = RefreshProfileCatalog
      .scanAll(spark)
      .filter(r => r.viewName.endsWith(view) && r.stepName == "window_execution_scope")
    scopes.map(_.detail) shouldBe Seq.fill(2)("scope=affected_partitions;changed_keys=0;selected_rows=1")
  }

  it("does not split a tied MAX_BY item across two parents on a parent-only change") {
    sql("CREATE TABLE tied_accounts(owner STRING, rev INT) USING DELTA")
    sql("INSERT INTO tied_accounts VALUES ('a',1),('b',1),('clean',1)")
    sql("CREATE TABLE tied_items(item STRING, owner STRING, amount INT, ts INT, seq INT) USING DELTA")
    sql("INSERT INTO tied_items VALUES ('x','a',7,1,1),('x','b',7,1,1),('y','clean',9,2,1)")
    val query = """WITH ranked AS (
      | SELECT *,ROW_NUMBER() OVER(PARTITION BY owner ORDER BY rev DESC) rn FROM tied_accounts
      |), chosen AS (
      | SELECT MAX_BY(STRUCT(owner,amount),STRUCT(ts,seq)) entry FROM tied_items GROUP BY item
      |), totals AS (SELECT entry.owner AS parent,SUM(entry.amount) AS units FROM chosen GROUP BY entry.owner)
      |SELECT a.owner,a.rev,b.units FROM ranked a LEFT JOIN totals b ON a.owner=b.parent WHERE a.rn=1""".stripMargin
    val view = "tied_totals"
    sql(s"CREATE MATERIALIZED VIEW $view $policy AS $query")
    sql("UPDATE tied_accounts SET rev=2 WHERE owner='a'")
    def state = {
      val metadata = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get
      (metadata.changeWatermarks, mvDataVersion(view), CdfWatermarkCatalog.getAll(spark, view, metadata.sourceTables))
    }
    val before = state
    intercept[WindowPartitionKeys.Unproven](refreshMv(view)).getMessage should include("MAX_BY")
    state shouldBe before
    sql("DELETE FROM tied_items WHERE item='x'")
    check(view, query)
    val scopes = RefreshProfileCatalog
      .scanAll(spark)
      .filter(r => r.viewName.endsWith(view) && r.stepName == "window_execution_scope")
    scopes.map(_.detail.split(";").last) shouldBe Seq("selected_rows=2")
  }

  it("maintains chained rankings under a self join without assuming unique operation ownership") {
    sql("CREATE TABLE action_events(op STRING, account STRING, kind STRING, t INT) USING DELTA")
    sql("""INSERT INTO action_events VALUES ('p','A','create',1),('e','A','end',2),
        |('u','b','create',1),('z','clean','create',1),('w',NULL,'create',1)""".stripMargin)
    sql(s"CREATE MATERIALIZED VIEW action_feed $policy AS SELECT * FROM action_events")
    val q = """WITH ranked AS (
      | SELECT op,LOWER(TRIM(account)) owner,kind,t,ROW_NUMBER() OVER (PARTITION BY op ORDER BY t DESC) r
      | FROM action_feed
      |), starts AS (SELECT * FROM ranked WHERE kind='create' AND r=1),
      | endings AS (SELECT * FROM ranked WHERE kind='end' AND r=1),
      | pairs AS (
      | SELECT a.op AS start_id,b.op AS end_id,b.t,ROW_NUMBER() OVER (PARTITION BY b.op ORDER BY a.t DESC) p
      | FROM endings b JOIN starts a ON a.owner=b.owner AND a.t<b.t
      |), terminal AS (
      | SELECT start_id,t,ROW_NUMBER() OVER (PARTITION BY start_id ORDER BY t DESC) f FROM pairs WHERE p=1
      |)
      |SELECT a.owner,a.t AS started,b.t AS finished
      |FROM starts a LEFT JOIN terminal b ON a.op=b.start_id AND b.f=1""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW journey $policy AS $q")
    def update(change: String): Unit = {
      sql(change)
      refreshMv("action_feed")
      check("journey", q, "window_slice_merge")
    }
    update("INSERT INTO action_events VALUES ('e','B','end',3)")
    update("DELETE FROM action_events WHERE t=3")
    update("UPDATE action_events SET account=NULL WHERE op='e'")
  }
}
