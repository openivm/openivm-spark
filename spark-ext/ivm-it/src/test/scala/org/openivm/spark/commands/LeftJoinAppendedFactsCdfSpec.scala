package org.openivm.spark.commands

import org.apache.spark.OpenIvmCostCountBus
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.execution.{FileSourceScanExec, QueryExecution}
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.util.QueryExecutionListener
import org.openivm.spark.common.{FeatureGate, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** Facts joined to the latest version of a registry, then to lookups by the registry's keys and to members that those
  * lookups name. New facts make rows to append. Only a changed lookup reaches the rows the view already holds.
  */
class LeftJoinAppendedFactsCdfSpec
    extends IvmParitySpecBase("left-join-appended-facts")
    with CdfMode
    with AdaptiveSparkPlanHelper {
  override protected def extraSparkConf: Map[String, String] =
    Map(FeatureGate.StateSyncAsyncEnabledKey -> "false", FeatureGate.ProfileRefreshKey -> "true")

  private val hash = "0123456789abcdef0123456789abcdef"
  private val strict =
    s"TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') REFRESH POLICY INCREMENTAL STRICT"

  /** What a refresh did: its profile steps, the stored rows its scans returned, and the feed's inserts and deletes. */
  private final class Refreshed(steps: Seq[(String, String)], val storedRead: Long, val feed: (Long, Long)) {
    def ran(step: String): Boolean = steps.exists(_._1 == step)
    def changedKeys: Long = {
      val count = "scope=affected_keys;changed_keys=(\\d+);.*".r
      steps.collectFirst { case ("left_join_execution_scope", count(n)) => n.toLong }.getOrElse(fail("no scope"))
    }
    def replaced: Boolean =
      Seq("left_join_slice_merge", "left_join_slice_replace", "left_join_located_replace").exists(ran)
    def appendedOnly: Boolean = ran("slice_append") && !replaced
  }

  private def same(a: DataFrame, b: DataFrame): Unit = {
    a.exceptAll(b).count() shouldBe 0L
    b.exceptAll(a).count() shouldBe 0L
  }

  private def refresh(view: String, body: String, commits: Int = 1): Refreshed = {
    val location = mvDataLocation(view)
    val read     = new java.util.concurrent.atomic.AtomicLong()
    val listener = new QueryExecutionListener {
      override def onSuccess(name: String, qe: QueryExecution, durationNs: Long): Unit =
        collectWithSubqueries(qe.executedPlan) {
          case scan: FileSourceScanExec
              if scan.relation.location.rootPaths.exists(p => location.endsWith("/" + p.getName)) =>
            scan.metrics("numOutputRows").value
        }.foreach(n => read.addAndGet(n))
      override def onFailure(name: String, qe: QueryExecution, error: Exception): Unit = ()
    }
    val before = mvDataVersion(view)
    OpenIvmCostCountBus.drain(spark.sparkContext)
    spark.listenerManager.register(listener)
    val row =
      try {
        val receipt = sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()
        OpenIvmCostCountBus.drain(spark.sparkContext)
        receipt
      } finally spark.listenerManager.unregister(listener)
    row.getAs[String]("outcome") shouldBe "incremental_executed"
    row.getAs[String]("reason") shouldBe "left_join_affected_keys"
    assertMvCorrect(view, body)

    // One commit leads from the old rows to the new ones, and its feed says the same.
    val after = mvDataVersion(view)
    after shouldBe before + commits
    def rows(version: Long) = spark.read.format("delta").option("versionAsOf", version).load(location)
    val columns             = rows(after).columns.map(c => s"`$c`").toSeq
    val feed =
      if (commits == 0) rows(after).limit(0).selectExpr(columns :+ "'' AS _change_type": _*)
      else
        spark.read
          .format("delta")
          .option("readChangeFeed", "true")
          .option("startingVersion", before + 1)
          .load(location)
    def side(kinds: String*) = feed.where(feed("_change_type").isin(kinds: _*)).selectExpr(columns: _*)
    val inserted             = side("insert", "update_postimage")
    val deleted              = side("delete", "update_preimage")
    same(rows(before).selectExpr(columns: _*).unionAll(inserted), rows(after).selectExpr(columns: _*).unionAll(deleted))
    val steps = RefreshProfileCatalog
      .scanAll(spark)
      .filter(_.refreshId == row.getAs[String]("refresh_id"))
      .map(s => s.stepName -> s.detail)
    new Refreshed(steps, read.get(), inserted.count() -> deleted.count())
  }

  it("appends the rows of new facts and replaces only the rows a changed lookup reaches") {
    val view = "ljf_status"
    val body = """WITH base AS (
                 |  SELECT f.ts, f.units, r.path AS owner, r.account, COALESCE(p.platform, 'N/A') AS platform,
                 |    COALESCE(g.active, FALSE) AS active
                 |  FROM ljf_events f
                 |  JOIN (SELECT reg, path, account FROM ljf_registry WHERE rn = 1) r ON f.reg = r.reg
                 |  LEFT JOIN ljf_profiles p ON r.path = p.path
                 |  LEFT JOIN ljf_flags g ON r.path = g.path
                 |)
                 |SELECT b.ts, b.owner, b.units, b.active, COALESCE(m.pkey, 1) AS pkey, COALESCE(o.okey, 1) AS okey
                 |FROM base b
                 |LEFT JOIN ljf_platforms m ON b.platform = m.platform
                 |LEFT JOIN ljf_accounts a ON b.account = a.account
                 |LEFT JOIN ljf_offers o ON COALESCE(a.offer, 'none') = o.offer""".stripMargin
    sql("CREATE TABLE ljf_events (ts INT, reg INT, units DOUBLE) USING DELTA")
    sql("CREATE TABLE ljf_registry (reg INT, path STRING, account INT, rn INT) USING DELTA")
    sql("CREATE TABLE ljf_profiles (path STRING, platform STRING, note STRING) USING DELTA")
    sql("CREATE TABLE ljf_flags (path STRING, active BOOLEAN) USING DELTA")
    sql("CREATE TABLE ljf_platforms (platform STRING, pkey INT) USING DELTA")
    sql("CREATE TABLE ljf_accounts (account INT, offer STRING) USING DELTA")
    sql("CREATE TABLE ljf_offers (offer STRING, okey INT) USING DELTA")
    // Five facts for each of 40 owners. Owner 38 has no path, owner 39 is an older version, and 50 has no row yet.
    sql("INSERT INTO ljf_events SELECT CAST(id AS INT), CAST(id % 40 AS INT), CAST(id AS DOUBLE) FROM range(200)")
    sql("INSERT INTO ljf_events VALUES (900, 50, 1.5), (901, NULL, 2.5), (NULL, 1, NULL), (902, 1, 0.5), (902, 1, 0.5)")
    sql(
      "INSERT INTO ljf_registry SELECT CAST(id AS INT), CASE WHEN id <> 38 THEN concat('p', id) END, " +
        "CASE WHEN id <> 37 THEN CAST(id % 10 AS INT) END, CASE WHEN id = 39 THEN 2 ELSE 1 END FROM range(40)"
    )
    // Registry rows 1 and 60 describe the same owner.
    sql("INSERT INTO ljf_registry VALUES (60, 'p1', 1, 1)")
    sql(
      "INSERT INTO ljf_profiles SELECT concat('p', id), CASE WHEN id % 2 = 0 THEN 'web' ELSE 'app' END, 'x' " +
        "FROM range(30)"
    )
    sql("INSERT INTO ljf_flags SELECT concat('p', id), id % 3 = 0 FROM range(35)")
    sql("INSERT INTO ljf_platforms VALUES ('web', 10), ('app', 20), ('N/A', 30)")
    sql("INSERT INTO ljf_accounts SELECT CAST(id AS INT), concat('o', id % 3) FROM range(9)")
    sql("INSERT INTO ljf_offers VALUES ('o0', 100), ('o1', 101), ('o2', 102), ('none', 103)")
    sql(s"CREATE MATERIALIZED VIEW $view $strict AS $body")
    assertMvCorrect(view, body)
    val child     = "ljf_by_owner"
    val childBody = s"SELECT owner, COUNT(*) AS facts, SUM(pkey) AS pkeys, SUM(okey) AS okeys FROM $view GROUP BY owner"
    sql(s"CREATE MATERIALIZED VIEW $child AS $childBody")
    def round(commits: Int = 1): Refreshed = {
      val done = refresh(view, body, commits)
      sql(s"REFRESH MATERIALIZED VIEW $child")
      assertMvCorrect(child, childBody)
      done
    }

    // New facts, one of them twice and some without an owner, and lookups republished with the values the view reads.
    sql("INSERT INTO ljf_events VALUES (300,1,1.0),(301,2,2.0),(301,2,2.0),(302,38,3.0),(303,NULL,4.0),(304,39,5.0)")
    sql("INSERT INTO ljf_events VALUES (902,1,0.5),(NULL,1,NULL),(305,60,6.0),(306,37,-0.0)")
    sql("UPDATE ljf_profiles SET note = 'y'")
    sql("UPDATE ljf_offers SET okey = okey WHERE okey > 100")
    val facts = round()
    facts.storedRead shouldBe 0L
    facts.appendedOnly shouldBe true
    facts.changedKeys shouldBe 0L
    facts.feed shouldBe (8L -> 0L)

    // New facts of old and new owners, and a changed profile that reaches the seven facts of p4, two of them new.
    sql("INSERT INTO ljf_events VALUES (310,4,1.0),(311,4,2.0),(312,5,3.0)")
    sql("UPDATE ljf_profiles SET platform = 'app' WHERE path = 'p4'")
    val mixed = round()
    (mixed.ran("left_join_slice_merge") || mixed.ran("left_join_located_replace")) shouldBe true
    mixed.changedKeys shouldBe 5L
    mixed.storedRead should be > 0L
    mixed.feed shouldBe (8L -> 5L)

    // A new owner arrives with its lookups and its facts, so nothing the view holds changes.
    sql("INSERT INTO ljf_registry VALUES (70,'p70',70,1),(71,'p71',71,1)")
    sql("INSERT INTO ljf_profiles VALUES ('p70','web','x')")
    sql("INSERT INTO ljf_accounts VALUES (70,'o2')")
    sql("INSERT INTO ljf_events VALUES (320,70,1.0),(321,71,2.0),(322,3,2.0)")
    val arrived = round()
    arrived.appendedOnly shouldBe true
    arrived.changedKeys shouldBe 0L
    arrived.feed shouldBe (3L -> 0L)

    // A registry row arrives for a stored fact that had none, one leaves, and a member reached through a lookup changes.
    sql("INSERT INTO ljf_registry VALUES (50,'p50',3,1)")
    sql("DELETE FROM ljf_registry WHERE reg = 6")
    sql("UPDATE ljf_registry SET account = 8, path = 'p7b' WHERE reg = 7")
    sql("UPDATE ljf_offers SET okey = 777 WHERE offer = 'o1'")
    sql("INSERT INTO ljf_events VALUES (330,50,1.0),(331,6,2.0),(332,7,3.0),(333,1,4.0)")
    round().feed._2 should be > 0L

    // A lookup row that matches twice, and one that leaves its owners unmatched.
    sql("INSERT INTO ljf_flags VALUES ('p9', TRUE), ('p9', FALSE)")
    sql("DELETE FROM ljf_accounts WHERE account = 2")
    sql("INSERT INTO ljf_events VALUES (340,9,1.0),(341,12,2.0)")
    round()

    // The member that every owner without a profile defaults to.
    sql("UPDATE ljf_platforms SET pkey = 31 WHERE platform = 'N/A'")
    sql("INSERT INTO ljf_events VALUES (350,33,1.0),(351,2,2.0)")
    round()

    // Facts that change or leave, with and without a changed lookup.
    sql("UPDATE ljf_events SET units = 50.0 WHERE ts = 14")
    sql("DELETE FROM ljf_events WHERE ts = 15 OR reg = 20")
    sql("DELETE FROM ljf_events WHERE ts = 301")
    sql("INSERT INTO ljf_events VALUES (360,20,1.0),(361,21,2.0),(301,2,2.0)")
    sql("UPDATE ljf_flags SET active = NOT active WHERE path = 'p21'")
    round()
    sql("UPDATE ljf_events SET reg = 11 WHERE ts = 16")
    sql("UPDATE ljf_offers SET okey = okey")
    round()

    // Facts that arrive and leave again within one refresh, or change and change back, leave the new ones to append.
    sql("INSERT INTO ljf_events VALUES (370,22,1.0),(371,22,1.0)")
    sql("DELETE FROM ljf_events WHERE ts = 370")
    sql("UPDATE ljf_events SET units = units + 1 WHERE ts = 23")
    sql("UPDATE ljf_events SET units = units - 1 WHERE ts = 23")
    sql("UPDATE ljf_flags SET active = active")
    val netted = round()
    netted.storedRead shouldBe 0L
    netted.feed shouldBe (1L -> 0L)

    // Lookups that change without a fact, and new facts that make no row.
    sql("UPDATE ljf_profiles SET platform = 'web' WHERE path = 'p5'")
    round().feed._2 should be > 0L
    sql("INSERT INTO ljf_events VALUES (380,39,1.0),(381,NULL,2.0)")
    sql("UPDATE ljf_flags SET active = active")
    round(commits = 0).storedRead shouldBe 0L

    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS")
      .head()
      .getAs[String]("outcome") shouldBe "no_pending_deltas"
  }

  it("appends beside replaced rows where one column, or a filtered or repeated input, identifies the facts") {
    sql("CREATE TABLE ljg_items (id INT, amount DOUBLE) USING DELTA")
    sql("CREATE TABLE ljg_names (id INT, name STRING, live BOOLEAN) USING DELTA")
    sql("INSERT INTO ljg_items SELECT CAST(id AS INT), CAST(id AS DOUBLE) FROM range(50)")
    sql("INSERT INTO ljg_items VALUES (NULL, 1.0), (3, 3.0)")
    sql("INSERT INTO ljg_names SELECT CAST(id AS INT), concat('n', id), id % 7 <> 0 FROM range(40)")
    val views = Map(
      "ljg_direct" -> "SELECT i.id, i.amount, n.name FROM ljg_items i LEFT JOIN ljg_names n ON i.id = n.id",
      "ljg_filtered" -> ("SELECT i.id, i.amount * 2 AS twice, n.name FROM (SELECT * FROM ljg_items WHERE amount < 45) i " +
        "LEFT JOIN (SELECT id, name FROM ljg_names WHERE live) n ON i.id = n.id WHERE COALESCE(n.name, '') <> 'n5'"),
      "ljg_twice" -> ("SELECT i.id, i.amount, n.name, o.amount AS other FROM ljg_items i " +
        "LEFT JOIN ljg_names n ON i.id = n.id LEFT JOIN ljg_items o ON i.id = o.id")
    )
    views.foreach { case (view, body) => sql(s"CREATE MATERIALIZED VIEW $view $strict AS $body") }

    // Item 41 arrives with its name, item 3 is one more duplicate, item 4 is renamed, and name 45 meets a stored item.
    sql("INSERT INTO ljg_items VALUES (41, 1.0), (3, 3.0), (4, 9.0), (60, 2.0), (NULL, 1.0), (61, 99.0)")
    sql("INSERT INTO ljg_names VALUES (41, 'n41', TRUE), (45, 'n45', TRUE)")
    sql("UPDATE ljg_names SET name = 'four' WHERE id = 4")
    views.foreach { case (view, body) => refresh(view, body) }

    sql("DELETE FROM ljg_items WHERE id = 3")
    sql("INSERT INTO ljg_items VALUES (3, 8.0), (5, 5.0), (62, 1.0)")
    sql("UPDATE ljg_names SET live = NOT live WHERE id IN (3, 5, 7)")
    views.foreach { case (view, body) => refresh(view, body) }
  }
}
