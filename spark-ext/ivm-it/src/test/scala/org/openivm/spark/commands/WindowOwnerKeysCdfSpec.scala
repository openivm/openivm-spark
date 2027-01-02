package org.openivm.spark.commands

import org.apache.spark.sql.AnalysisException
import org.openivm.spark.common.{CdfWatermarkCatalog, FeatureGate, MvCatalog, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class WindowOwnerKeysCdfSpec extends IvmParitySpecBase("window-owner-keys") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey                               -> "true",
    "spark.openivm.refresh.groupProjectionAffectedKeys.enabled" -> "true"
  )
  private val policy = "REFRESH POLICY INCREMENTAL STRICT"

  private def check(name: String, query: String, step: String = "window_slice_replace"): Unit = {
    def profile = RefreshProfileCatalog.scanAll(spark).filter(_.viewName == name)
    val prior   = profile.map(_.refreshId).toSet
    val start   = mvDataVersion(name)
    refreshMv(name)
    assertMvCorrect(name, query)
    val steps = profile.filterNot(s => prior(s.refreshId))
    steps.map(_.refreshId).distinct.size shouldBe 1
    withClue(steps.filter(s => s.stepName.startsWith("window_")).map(s => s.stepName + " " + s.detail.take(68))) {
      val written = steps.map(_.stepName).toSet
      (written(step) || (step == "window_slice_replace" && written("window_located_replace"))) shouldBe true
    }
    val cdf = spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", start + 1)
      .load(mvDataLocation(name))
    cdf.where("owner = 'clean'").count() shouldBe 0L
  }

  it("repairs both groups when the winning row moves and when it is retracted") {
    sql("CREATE TABLE readings(id INT, owner STRING, seq INT, v INT) USING DELTA")
    sql("INSERT INTO readings VALUES (1,'a',1,5),(2,'a',1,0),(3,NULL,1,7),(4,'clean',1,1)")
    sql(s"CREATE MATERIALIZED VIEW history $policy AS SELECT * FROM readings")
    val query = """WITH ranked AS (
                  | SELECT *, ROW_NUMBER() OVER (PARTITION BY id ORDER BY seq DESC, STRUCT(*)) AS rn FROM history
                  |)
                  |SELECT owner, COUNT(*) AS n, SUM(CASE WHEN v > 0 THEN 1 ELSE 0 END) AS active
                  |FROM ranked WHERE rn = 1 GROUP BY owner""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW reading_groups $policy AS $query")
    sql(s"CREATE MATERIALIZED VIEW totals $policy AS SELECT * FROM reading_groups")
    def verify(): Unit = {
      refreshMv("history")
      check("reading_groups", query, WindowPartitionKeys.Step)
      refreshMv("totals")
      assertMvCorrect("totals", query)
    }
    sql("INSERT INTO readings VALUES (1,NULL,2,0),(3,'b',2,5)")
    verify()
    sql("DELETE FROM readings WHERE seq=2")
    verify()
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

  private def cut(view: String) = {
    val metadata = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get
    (metadata.changeWatermarks, mvDataVersion(view), CdfWatermarkCatalog.getAll(spark, view, metadata.sourceTables))
  }

  private def rejectWithoutProgress(view: String, operator: String): Unit = {
    val before = cut(view)
    intercept[AnalysisException](refreshMv(view)).getMessage should
      (include("MATERIALIZED_VIEW_NOT_INCREMENTALIZABLE") and include(operator))
    cut(view) shouldBe before
  }

  private def rejectBadWinner(view: String, change: String): Unit = {
    val before = cut(view)
    sql(change)
    val failure = intercept[Exception](refreshMv(view))
    Iterator.iterate[Throwable](failure)(_.getCause).takeWhile(_ != null).exists { e =>
      Option(e.getMessage).exists(_.contains("CAST_INVALID_INPUT"))
    } shouldBe true
    cut(view) shouldBe before
  }

  private def rankedLabels(bids: String, labels: String, key: String = "ref", total: Boolean = false): String = {
    val (bidTie, labelTie) = if (total) (",ref", ",label") else ("", "")
    s"""WITH bids AS (
       | SELECT *,ROW_NUMBER() OVER(PARTITION BY owner ORDER BY score DESC$bidTie) rn FROM $bids
       |), labels AS (
       | SELECT *,ROW_NUMBER() OVER(PARTITION BY ref ORDER BY rev DESC$labelTie) rn FROM $labels
       |)
       |SELECT b.owner,l.label FROM (SELECT owner,$key AS id FROM bids WHERE rn=1) b
       |LEFT JOIN (SELECT * FROM labels WHERE rn=1) l ON b.id=l.ref""".stripMargin
  }

  it("keeps duplicate peers and nullable fields of a structured lookup order exact") {
    sql("CREATE TABLE peer_bids(owner STRING, ref INT, score INT) USING DELTA")
    sql("CREATE TABLE peer_labels(ref INT, label STRING, rev INT) USING DELTA")
    sql("INSERT INTO peer_bids VALUES ('east',1,7),('clean',3,8)")
    sql("INSERT INTO peer_labels VALUES (1,'old',1),(1,'old',1),(3,'stable',1)")
    val q = rankedLabels("peer_bids", "peer_labels")
      .replace("score DESC", "score DESC, STRUCT(*)")
      .replace("rev DESC", "rev DESC, STRUCT(*)")
    sql(s"CREATE MATERIALIZED VIEW peer_owners $policy AS $q")
    sql("INSERT INTO peer_bids VALUES ('west',1,9)")
    check("peer_owners", q)
    sql("INSERT INTO peer_labels VALUES (1,NULL,1),(1,NULL,1)")
    check("peer_owners", q)
  }

  it("traces either tied candidate to its partition on lookup-only changes") {
    sql("CREATE TABLE tied_bids(owner STRING, ref INT, score INT) USING DELTA")
    sql("INSERT INTO tied_bids VALUES ('east',1,7),('east',2,7),('clean',3,8)")
    sql("CREATE TABLE tied_labels(ref INT, label STRING, rev INT) USING DELTA")
    sql("INSERT INTO tied_labels VALUES (1,'same',1),(2,'same',1),(3,'stable',1)")
    val query = rankedLabels("tied_bids", "tied_labels")
    val view  = "tied_owners"
    Incrementalization.asOlderEngine(sql(s"CREATE MATERIALIZED VIEW $view $policy AS $query"))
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

  Seq("ROW_NUMBER", "MAX_BY", "MIN_BY").foreach { operator =>
    it(s"does not split a tied $operator lookup across repaired and retained owners") {
      val view   = s"shared_${operator.toLowerCase(java.util.Locale.ROOT)}"
      val bids   = s"${view}_bids"
      val labels = s"${view}_labels"
      sql(s"CREATE TABLE $bids(owner STRING, ref INT, score INT) USING DELTA")
      sql(s"INSERT INTO $bids VALUES ('east',1,7),('clean',3,8)")
      sql(s"CREATE TABLE $labels(ref INT, label STRING, rev INT) USING DELTA")
      sql(s"INSERT INTO $labels VALUES (1,'A',1),(1,'B',1),(3,'stable',1)")
      val query =
        if (operator == "ROW_NUMBER") rankedLabels(bids, labels)
        else s"""WITH bids AS (
                | SELECT *,ROW_NUMBER() OVER(PARTITION BY LOWER(owner) ORDER BY score DESC) rn FROM $bids
                |), labels AS (SELECT ref,$operator(label,rev) label FROM $labels GROUP BY ref)
                |SELECT LOWER(b.owner) owner,l.label FROM (SELECT * FROM bids WHERE rn=1) b
                |LEFT JOIN labels l ON b.ref=l.ref""".stripMargin
      Incrementalization.asOlderEngine(sql(s"CREATE MATERIALIZED VIEW $view $policy AS $query"))
      sql(s"INSERT INTO $bids VALUES ('west',1,9)")
      rejectWithoutProgress(view, operator)
      val best = if (operator == "MIN_BY") 0 else 2
      sql(s"INSERT INTO $labels VALUES (1,'C',$best),(1,'C',$best)")
      check(view, query)
    }
  }

  it("keeps one zero sign for a completed lookup and refuses ambiguous legacy winners (#570, #589)") {
    sql("CREATE TABLE bit_bids(owner STRING, ref INT, score INT) USING DELTA")
    sql("INSERT INTO bit_bids VALUES ('east',1,7),('clean',3,8)")
    sql("CREATE TABLE bit_labels(ref INT, v DOUBLE, rev INT) USING DELTA")
    sql("INSERT INTO bit_labels VALUES (1,CAST('0.0' AS DOUBLE),1),(1,CAST('-0.0' AS DOUBLE),1),(3,NULL,1)")
    def query(lookup: String, label: String) = s"""WITH bids AS (
      | SELECT *,ROW_NUMBER() OVER(PARTITION BY LOWER(owner) ORDER BY score DESC,struct(*)) rn FROM bit_bids
      |), labels AS ($lookup)
      |SELECT LOWER(b.owner) owner,CAST($label AS STRING) label FROM (SELECT * FROM bids WHERE rn=1) b
      |LEFT JOIN labels l ON b.ref=l.ref""".stripMargin
    val winner = "SELECT ref,MAX_BY(STRUCT(v),STRUCT(rev,v)) AS entry FROM bit_labels GROUP BY ref"
    def ranked(order: String) =
      s"SELECT * FROM (SELECT *,ROW_NUMBER() OVER(PARTITION BY ref ORDER BY $order) rn FROM bit_labels) WHERE rn=1"
    // Each lookup keeps either of the zeros tied at rev 1: a MAX_BY winner, a MAX, and a rank-one row. Adding 0.0 shows
    // the same text for either zero.
    val views = Seq(
      "bit_winner" -> query(winner, "l.entry.v + 0.0"),
      "bit_max"    -> query("SELECT ref,MAX(v) AS v FROM bit_labels GROUP BY ref", "l.v + 0.0"),
      "bit_ranked" -> query(ranked("rev DESC,struct(*)"), "l.v + 0.0")
    )
    val grouped     = query(winner, "l.entry.v")
    val rankedQuery = query(ranked("rev DESC"), "l.v")
    intercept[AnalysisException](sql(s"CREATE MATERIALIZED VIEW bit_shown $policy AS $grouped")).getMessage should
      include("NONDETERMINISTIC_AGGREGATE_ORDER")
    val fresh = "bit_completed"
    sql(s"CREATE MATERIALIZED VIEW $fresh $policy AS $rankedQuery")
    val initial = "('east','-0.0'),('clean',CAST(NULL AS STRING))"
    assertMvCorrect(fresh, s"SELECT * FROM VALUES $initial AS e(owner,label)")
    val legacy = Seq(("bit_shown", "MAX_BY", grouped), ("bit_open", "ROW_NUMBER", rankedQuery))
    legacy.foreach { case (view, _, q) =>
      Incrementalization.asOlderEngine(sql(s"CREATE MATERIALIZED VIEW $view $policy AS $q"))
    }
    views.foreach { case (view, q) => sql(s"CREATE MATERIALIZED VIEW $view $policy AS $q") }
    // West shares east's lookup row. A refresh replays its tie for both owners, which only the older views can tell.
    sql("INSERT INTO bit_bids VALUES ('west',1,9)")
    views.foreach { case (view, q) => check(view, q) }
    check(fresh, s"SELECT * FROM VALUES $initial,('west','-0.0') AS e(owner,label)")
    legacy.foreach { case (view, operator, _) => rejectWithoutProgress(view, operator) }
    // A later winner settles the tie for the older views too, and changes every view's label, so each refresh commits.
    sql("INSERT INTO bit_labels VALUES (1,CAST('2.5' AS DOUBLE),2),(1,CAST('2.5' AS DOUBLE),2)")
    views.foreach { case (view, q) => check(view, q) }
    check(fresh, rankedQuery)
    legacy.foreach { case (view, _, q) => check(view, q) }
  }

  it("does not split a floating reduction across owners while retaining exact shared sums") {
    sql("CREATE TABLE reduction_bids(owner STRING, ref INT, score INT) USING DELTA")
    sql("INSERT INTO reduction_bids VALUES ('east',1,7),('clean',3,8)")
    sql("CREATE TABLE reduction_values(ref INT, v BIGINT) USING DELTA")
    sql("INSERT INTO reduction_values VALUES (1,10000000000000000L),(1,-10000000000000000L),(1,1),(1,NULL),(3,9)")
    def totals(values: String, columns: String) = s"""WITH bids AS (
      | SELECT *,ROW_NUMBER() OVER(PARTITION BY LOWER(owner) ORDER BY score DESC,struct(*)) rn FROM reduction_bids
      |), totals AS (SELECT ref,$values FROM reduction_values GROUP BY ref)
      |SELECT LOWER(b.owner) owner,$columns FROM (SELECT * FROM bids WHERE rn=1) b
      |LEFT JOIN totals t ON b.ref=t.ref""".stripMargin
    val sum   = totals("SUM(CAST(v AS DOUBLE)) AS units", "t.units")
    val avg   = totals("AVG(v) AS units", "t.units")
    val exact = totals("SUM(v) AS units,SUM(CAST(v AS DECIMAL(20,0))) AS precise", "t.units,t.precise")
    val owned = """WITH facts AS (
      | SELECT ref,SUM(CAST(ABS(v) AS DOUBLE)) AS units FROM reduction_values GROUP BY ref
      |), ranked AS (
      | SELECT *,ROW_NUMBER() OVER(PARTITION BY ref ORDER BY score DESC,owner) rn FROM reduction_bids
      |)
      |SELECT f.ref,f.units,b.owner FROM facts f LEFT JOIN ranked b ON f.ref=b.ref AND b.rn=1""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW reduction_sum $policy AS $sum")
    sql(s"CREATE MATERIALIZED VIEW reduction_avg $policy AS $avg")
    sql(s"CREATE MATERIALIZED VIEW reduction_exact $policy AS $exact")
    sql(s"CREATE MATERIALIZED VIEW reduction_owned $policy AS $owned")
    sql("INSERT INTO reduction_bids VALUES ('west',1,9)")
    rejectWithoutProgress("reduction_sum", "SUM")
    rejectWithoutProgress("reduction_avg", "AVG")
    check("reduction_exact", exact)
    check("reduction_owned", owned)
    sql("DELETE FROM reduction_values WHERE ABS(v)>1 AND ref=1")
    check("reduction_sum", sum)
    check("reduction_avg", avg)
  }

  it("does not evaluate a winner-only ANSI lookup cast on a losing candidate") {
    MvCommandHelper.withSessionConf(spark, Map("spark.sql.ansi.enabled" -> "true")) {
      sql("CREATE TABLE cast_bids(owner STRING, ref STRING, score INT) USING DELTA")
      sql("INSERT INTO cast_bids VALUES ('east','1',7),('east','bad',3),('clean','3',8)")
      sql("CREATE TABLE cast_labels(ref INT, label STRING, rev INT) USING DELTA")
      sql("INSERT INTO cast_labels VALUES (1,'A',1),(3,'stable',1)")
      val query = rankedLabels("cast_bids", "cast_labels", "CAST(ref AS INT)", total = true)
      val view  = "cast_winners"
      sql(s"CREATE MATERIALIZED VIEW $view $policy AS $query")
      sql("UPDATE cast_labels SET label='new' WHERE ref=1")
      check(view, query)
      rejectBadWinner(view, "UPDATE cast_bids SET score=9 WHERE ref='bad'")
    }
  }

  it("probes winner-only lookup expressions safely from either feed without hiding a bad winner") {
    MvCommandHelper.withSessionConf(spark, Map("spark.sql.ansi.enabled" -> "true")) {
      sql("CREATE TABLE cast_fact(owner STRING, ref INT, score INT) USING DELTA")
      sql("INSERT INTO cast_fact VALUES ('east',1,7),('clean',3,8)")
      sql("CREATE TABLE cast_history(g INT, ref STRING, label STRING, rev INT) USING DELTA")
      sql("INSERT INTO cast_history VALUES (1,'1','A',2),(1,'bad','ignored',1),(3,'3','stable',1)")
      val query = """WITH bids AS (
        | SELECT *,ROW_NUMBER() OVER(PARTITION BY owner ORDER BY score DESC,ref) rn FROM cast_fact
        |), labels AS (
        | SELECT *,ROW_NUMBER() OVER(PARTITION BY g ORDER BY rev DESC,struct(*)) rn FROM cast_history
        |)
        |SELECT b.owner,b.score,l.label FROM (SELECT * FROM bids WHERE rn=1) b
        |LEFT JOIN (SELECT CAST(ref AS INT) AS id,label FROM labels WHERE rn=1) l ON b.ref=l.id""".stripMargin
      val view = "cast_history_winners"
      sql(s"CREATE MATERIALIZED VIEW $view $policy AS $query")
      sql("UPDATE cast_fact SET score=8 WHERE owner='east'")
      check(view, query)
      sql("UPDATE cast_history SET label='B' WHERE ref='1'")
      check(view, query)
      rejectBadWinner(view, "UPDATE cast_history SET rev=3 WHERE ref='bad'")
    }
  }

  it("does not split a tied MAX_BY or ranked item across two parents on a parent-only change") {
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
    def lookup(order: String) = s"""WITH accounts AS (
      | SELECT *,ROW_NUMBER() OVER(PARTITION BY owner ORDER BY rev DESC) rn FROM tied_accounts
      |), ranked AS (
      | SELECT *,ROW_NUMBER() OVER(PARTITION BY item ORDER BY $order) rn FROM tied_items
      |), parents AS (SELECT item,MIN(owner) parent FROM ranked WHERE rn=1 GROUP BY item)
      |SELECT a.owner,a.rev,b.item FROM accounts a LEFT JOIN parents b ON a.owner=b.parent WHERE a.rn=1""".stripMargin
    val view    = "tied_totals"
    val ordered = lookup("ts DESC,seq DESC,owner,amount")
    Incrementalization.asOlderEngine {
      sql(s"CREATE MATERIALIZED VIEW $view $policy AS $query")
      sql(s"CREATE MATERIALIZED VIEW tied_parents $policy AS ${lookup("ts DESC,seq DESC")}")
    }
    sql(s"CREATE MATERIALIZED VIEW ordered_parents $policy AS $ordered")
    sql("UPDATE tied_accounts SET rev=2 WHERE owner='a'")
    rejectWithoutProgress(view, "MAX_BY")
    rejectWithoutProgress("tied_parents", "ROW_NUMBER")
    check("ordered_parents", ordered)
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
      | SELECT op,LOWER(TRIM(account)) owner,kind,t,ROW_NUMBER() OVER (PARTITION BY op ORDER BY t DESC,struct(*)) r
      | FROM action_feed
      |), starts AS (SELECT * FROM ranked WHERE kind='create' AND r=1),
      | endings AS (SELECT * FROM ranked WHERE kind='end' AND r=1),
      | pairs AS (
      | SELECT a.op AS start_id,b.op AS end_id,b.t,ROW_NUMBER() OVER (PARTITION BY b.op ORDER BY a.t DESC,a.op,b.t) p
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
      MvCommandHelper.withSessionConf(
        spark,
        Map("spark.databricks.delta.merge.deletionVectors.persistent" -> "false")
      ) {
        check("journey", q, "window_slice_merge")
      }
    }
    update("INSERT INTO action_events VALUES ('e','B','end',3)")
    update("DELETE FROM action_events WHERE t=3")
    update("UPDATE action_events SET account=NULL WHERE op='e'")
  }
}
