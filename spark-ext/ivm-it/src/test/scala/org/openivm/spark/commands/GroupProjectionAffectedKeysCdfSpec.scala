package org.openivm.spark.commands

import org.openivm.spark.common.{FeatureGate, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class GroupProjectionAffectedKeysCdfSpec extends IvmParitySpecBase("group-projection-affected-keys") with CdfMode {
  override protected def compiledProgramOnly: Boolean = true

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey                               -> "true",
    "spark.openivm.refresh.groupProjectionAffectedKeys.enabled" -> "true"
  )

  it("repairs all matches when a grouped fact gains and loses lookup rows") {
    sql("CREATE TABLE activity(k STRING, d INT, v INT) USING DELTA")
    sql("CREATE TABLE labels(k STRING, label STRING) USING DELTA")
    sql("INSERT INTO activity VALUES ('a',1,5),('a',1,4),('b',2,2),(NULL,1,1)")
    sql("INSERT INTO labels VALUES ('a','red'), ('a','red'), (NULL,'unused')")
    val q = """WITH totals AS (SELECT k,d,sum(v) AS total FROM activity GROUP BY k,d)
              |SELECT t.k,t.d,t.total,l.label FROM totals t LEFT JOIN labels l ON t.k=l.k""".stripMargin
    val queries = Seq("labeled" -> q, "labeled_inner" -> q.replace("LEFT JOIN", "INNER JOIN"))
    queries.foreach { case (name, query) =>
      sql(s"CREATE MATERIALIZED VIEW $name REFRESH POLICY INCREMENTAL STRICT AS $query")
    }
    def check(): Unit = queries.foreach { case (name, query) =>
      val before = mvDataVersion(name)
      refreshMv(name)
      withClue(s"$name publishes its group repair in one commit: ")(mvDataVersion(name) shouldBe before + 1)
      assertMvCorrect(name, query)
    }
    sql("INSERT INTO labels VALUES ('b','new'),('a','blue')")
    check()
    sql("UPDATE activity SET k='b' WHERE v=4")
    sql("DELETE FROM labels WHERE k='a'")
    check()
    val steps = RefreshProfileCatalog.scanAll(spark)
    queries.foreach { case (name, _) =>
      steps.count(r => r.viewName.endsWith(name) && r.stepName == "scoped_group_repair") shouldBe 2
    }
  }

  it("recounts separate distinct measures when keys move or lose their last copy") {
    sql("CREATE TABLE measures(k INT, d INT, item INT, account INT) USING DELTA")
    sql("INSERT INTO measures VALUES (1,1,1,1),(1,1,1,2),(2,2,2,2),(NULL,3,NULL,4)")
    val q = """WITH facts AS (SELECT * FROM measures)
              |SELECT k,d,COUNT(*) AS n,COUNT(DISTINCT item) AS items,COUNT(DISTINCT account) AS accounts
              |FROM facts GROUP BY k,d""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW measured REFRESH POLICY INCREMENTAL STRICT AS $q")
    def check(): Unit = {
      refreshMv("measured")
      assertMvCorrect("measured", q)
    }
    sql("INSERT INTO measures VALUES (1,1,3,1),(2,2,2,2),(NULL,3,1,4)")
    check()
    sql("UPDATE measures SET k=NULL,d=3 WHERE item=1 AND account=2")
    sql("DELETE FROM measures WHERE k=2")
    check()
    RefreshProfileCatalog
      .scanAll(spark)
      .count(r => r.viewName.endsWith("measured") && r.stepName == "scoped_group_repair") shouldBe 2
  }

  it("filters both images before deriving a distinct group's ANSI cast key") {
    val ansi    = "spark.sql.ansi.enabled"
    val initial = spark.conf.get(ansi)
    spark.conf.set(ansi, "true")
    try {
      sql("CREATE TABLE readings(s STRING, x INT, y INT) USING DELTA")
      sql("INSERT INTO readings VALUES ('1',1,1)")
      val q = """SELECT CAST(s AS INT) k, COUNT(DISTINCT x) nx, COUNT(DISTINCT y) ny
                |FROM readings WHERE s RLIKE '^[0-9]+$' GROUP BY CAST(s AS INT)""".stripMargin
      sql(s"CREATE MATERIALIZED VIEW counted_readings REFRESH POLICY INCREMENTAL STRICT AS $q")
      def check(dml: String): Unit = {
        sql(dml)
        refreshMv("counted_readings")
        assertMvCorrect("counted_readings", q)
      }
      check("INSERT INTO readings VALUES ('bad',2,3)")
      check("UPDATE readings SET s=CASE WHEN s='bad' THEN '2' ELSE 'bad' END")
    } finally spark.conf.set(ansi, initial)
  }

  it("restores later balances across both arms of a grouped event stream") {
    sql("CREATE TABLE periods(id INT, team INT, started INT, ended INT) USING DELTA")
    sql("CREATE TABLE teams(team INT, owner STRING) USING DELTA")
    sql("INSERT INTO periods VALUES (1,1,1,5),(2,1,2,NULL),(3,2,4,6),(4,NULL,3,7)")
    sql("INSERT INTO teams VALUES (1,'old'),(2,'other')")
    val q = """WITH events AS (
              |  SELECT team,started AS d,1 AS delta FROM periods
              |  UNION ALL SELECT team,ended AS d,-1 AS delta FROM periods WHERE ended IS NOT NULL
              |), daily AS (
              |  SELECT e.team,t.owner,e.d,SUM(delta) AS change_count
              |  FROM events e LEFT JOIN teams t ON e.team=t.team
              |  GROUP BY e.team,t.owner,e.d
              |)
              |SELECT team,owner,d,SUM(change_count) OVER (PARTITION BY team,owner ORDER BY d
              |  ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS balance FROM daily""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW balances REFRESH POLICY INCREMENTAL STRICT AS $q")
    def check(): Unit = {
      refreshMv("balances")
      assertMvCorrect("balances", q)
    }
    sql("UPDATE periods SET ended=3 WHERE id=2")
    sql("UPDATE teams SET owner='new' WHERE team=1")
    check()
    sql("UPDATE periods SET team=2 WHERE id=1")
    sql("DELETE FROM teams WHERE team=2")
    sql("DELETE FROM periods WHERE team IS NULL")
    check()
    RefreshProfileCatalog
      .scanAll(spark)
      .count(r => r.viewName.endsWith("balances") && r.stepName == "scoped_group_repair") shouldBe 2
  }
  it("repairs all later streak counts when a group moves or a lookup row vanishes") {
    sql("CREATE TABLE checks(build INT, team STRING, failed INT) USING DELTA")
    sql("CREATE TABLE builds(build INT, branch INT, seq INT) USING DELTA")
    sql("INSERT INTO checks VALUES (1,'a',1),(1,'a',1),(2,'a',1),(3,'a',1),(3,'b',0),(4,'a',1)")
    sql("INSERT INTO builds VALUES (1,9,1),(2,9,2),(3,9,3)")
    val q = """WITH outcomes AS (
              |  SELECT build, team, SUM(failed) AS failures FROM checks GROUP BY build, team
              |), runs AS (
              |  SELECT c.*, b.seq, b.branch FROM outcomes c LEFT JOIN builds b ON c.build=b.build
              |), failed AS (
              |  SELECT *, seq-row_number() OVER (PARTITION BY branch,team ORDER BY seq, struct(*)) AS streak
              |  FROM runs WHERE failures>0
              |), counts AS (
              |  SELECT team, branch, build, COUNT(*) OVER (PARTITION BY branch,team,streak
              |      ORDER BY seq, build ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS n
              |  FROM failed
              |)
              |SELECT r.build, r.branch, r.team, r.failures, COALESCE(c.n,0) AS n FROM runs r
              |LEFT JOIN counts c ON r.team=c.team AND r.branch=c.branch AND r.build=c.build
              |WHERE r.seq IS NOT NULL""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW streaks REFRESH POLICY INCREMENTAL STRICT AS $q")
    def check(): Unit = {
      refreshMv("streaks")
      assertMvCorrect("streaks", q)
    }
    sql("INSERT INTO builds VALUES (4,9,4)")
    check()
    sql("SELECT n FROM streaks WHERE build=4").head().getLong(0) shouldBe 4L
    sql("UPDATE checks SET team='b' WHERE build=2")
    check()
    sql("SELECT n FROM streaks WHERE build=4").head().getLong(0) shouldBe 2L
    sql("DELETE FROM builds WHERE build=3")
    check()
    sql("SELECT n FROM streaks WHERE build=4").head().getLong(0) shouldBe 1L
    RefreshProfileCatalog
      .scanAll(spark)
      .count(r => r.viewName.endsWith("streaks") && r.stepName == "scoped_group_repair") shouldBe 3
  }

  it("counts distinct members and preserves unmatched owners across a second lookup") {
    sql("CREATE TABLE class_owners(id STRING, n INT, d INT) USING DELTA")
    sql("CREATE TABLE members(id STRING, n INT, v INT) USING DELTA")
    sql("CREATE TABLE classes(k STRING, title STRING) USING DELTA")
    sql("INSERT INTO class_owners VALUES ('x1',1,5),('x1',1,8),('y1',1,8),('y2',2,5),(NULL,2,5)")
    sql("INSERT INTO members VALUES ('x1',1,7),('x1',1,7),('y2',2,4)")
    sql("INSERT INTO classes VALUES ('x','a')")
    val q = """WITH totals AS (
              |  SELECT id, n, COUNT(DISTINCT v) AS c FROM members GROUP BY id, n
              |)
              |SELECT p.d, p.id, p.n, COALESCE(t.c,0) c, l.title FROM class_owners p
              |LEFT JOIN totals t ON p.id=t.id AND p.n=t.n
              |LEFT JOIN classes l ON SUBSTRING(p.id,1,1)=l.k""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW counts_by_class REFRESH POLICY INCREMENTAL STRICT AS $q")
    def check(): Unit = {
      refreshMv("counts_by_class")
      assertMvCorrect("counts_by_class", q)
    }
    sql("INSERT INTO members VALUES ('x1',1,6), ('x1',1,7)")
    sql("INSERT INTO classes VALUES ('y','b'), ('y','c')")
    check()
    sql("DELETE FROM classes WHERE k='x'")
    sql("UPDATE class_owners SET id='y2', n=2 WHERE d=8 AND id='x1'")
    sql("DELETE FROM members WHERE v=7")
    check()
    RefreshProfileCatalog
      .scanAll(spark)
      .count(r => r.viewName.endsWith("counts_by_class") && r.stepName == "scoped_group_repair") shouldBe 2
  }

  it("preserves distinct pairs and bag multiplicities across changes in both lookups") {
    sql("CREATE TABLE connections(x INT, y STRING) USING DELTA")
    sql("CREATE TABLE xs(x INT, label STRING) USING DELTA")
    sql("CREATE TABLE ys(y STRING, id INT) USING DELTA")
    sql("INSERT INTO connections VALUES (1,'a'),(1,'a'),(1,'b'),(2,'b'),(NULL,'a'),(3,NULL)")
    sql("INSERT INTO xs VALUES (1,'one'),(2,'two')")
    sql("INSERT INTO ys VALUES ('a',10)")
    val queries = Seq("links" -> "", "pairs" -> "DISTINCT").map { case (name, dedup) =>
      val q = s"""WITH p AS (SELECT $dedup x, y FROM connections)
                 |SELECT p.x, p.y, xs.label, ys.id FROM p
                 |JOIN xs ON p.x=xs.x JOIN ys ON p.y=ys.y""".stripMargin
      sql(s"CREATE MATERIALIZED VIEW $name REFRESH POLICY INCREMENTAL STRICT AS $q")
      name -> q
    }
    def check(): Unit = queries.foreach { case (name, q) =>
      refreshMv(name)
      assertMvCorrect(name, q)
    }
    sql("INSERT INTO ys VALUES ('b',11), ('b',12)")
    sql("INSERT INTO xs VALUES (1,'extra')")
    check()
    sql("DELETE FROM xs WHERE x=1")
    sql("DELETE FROM ys WHERE y='a'")
    sql("UPDATE connections SET y='a' WHERE x=2")
    check()
    val steps = RefreshProfileCatalog.scanAll(spark)
    queries.foreach { case (name, _) =>
      steps.count(r => r.viewName.endsWith(name) && r.stepName == "scoped_group_repair") shouldBe 2
    }
  }

  it("tracks normalized groups across repeated sources and a filtered join") {
    sql("CREATE TABLE tasks(a STRING, b STRING) USING DELTA")
    sql("CREATE TABLE owners(k STRING, name STRING) USING DELTA")
    sql("INSERT INTO tasks VALUES (' A ','B'),('a',' A '),(NULL,'')")
    sql("INSERT INTO owners VALUES ('A','old'),('b','retained')")
    val q = """WITH roles AS (
              |  SELECT lower(trim(a)) k FROM tasks UNION ALL SELECT lower(trim(b)) k FROM tasks),
              |t AS (SELECT k, count(*) n FROM roles GROUP BY k),
              |u AS (SELECT lower(k) k, max(name) name FROM owners GROUP BY lower(k))
              |SELECT t.k AS id, t.n, u.name FROM t LEFT JOIN u ON t.k=u.k WHERE t.k<>''""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW totals REFRESH POLICY INCREMENTAL STRICT AS $q")
    def check(): Unit = {
      refreshMv("totals")
      assertMvCorrect("totals", q)
    }
    sql("INSERT INTO tasks VALUES (' c', ' B ')")
    sql("INSERT INTO owners VALUES ('a','updated')")
    check()
    sql("UPDATE tasks SET b='c' WHERE b='B'")
    sql("DELETE FROM owners WHERE k='b'")
    check()
    RefreshProfileCatalog
      .scanAll(spark)
      .count(r => r.viewName.endsWith("totals") && r.stepName == "scoped_group_repair") shouldBe 2
  }

  it("repairs a grouped join and its UNION ALL projection when an owner switches arms") {
    sql("CREATE TABLE runs(k INT, ok BOOLEAN) USING DELTA")
    sql("CREATE TABLE results(k INT, score INT) USING DELTA")
    sql("INSERT INTO runs VALUES (1,true),(2,false),(3,false),(NULL,true)")
    sql("INSERT INTO results VALUES (1,1),(2,2),(2,3),(3,4),(NULL,5)")
    val q = """WITH active AS (SELECT * FROM runs)
              |SELECT r.k,sum(s.score) AS score FROM active r JOIN results s ON r.k=s.k
              |WHERE NOT r.ok GROUP BY r.k
              |UNION ALL SELECT k,0L AS score FROM active WHERE ok""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW run_scores REFRESH POLICY INCREMENTAL STRICT AS $q")
    def check(): Unit = {
      refreshMv("run_scores")
      assertMvCorrect("run_scores", q)
    }
    sql("UPDATE runs SET ok = NOT ok WHERE k IN (1,2)")
    sql("DELETE FROM results WHERE k=3")
    check()
    sql("UPDATE results SET k=3 WHERE k=1")
    sql("INSERT INTO runs VALUES (2,true),(NULL,true)")
    check()
    RefreshProfileCatalog
      .scanAll(spark)
      .exists(r => r.viewName.endsWith("run_scores") && r.stepName == "scoped_group_repair") shouldBe true
  }

  it("repairs a grouped union when only its literal-key arm changes") {
    sql("CREATE TABLE owners_by_name(k STRING) USING DELTA")
    sql("CREATE TABLE owner_hits(k STRING) USING DELTA")
    sql("CREATE TABLE unassigned(n BIGINT) USING DELTA")
    sql("INSERT INTO owners_by_name VALUES ('other'),('fixed')")
    sql("INSERT INTO owner_hits VALUES ('other'),('fixed')")
    val q = """SELECT a.k, COUNT(*) n FROM owners_by_name a JOIN owner_hits b ON a.k=b.k GROUP BY a.k
              |UNION ALL SELECT 'other', n FROM unassigned""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW hit_totals REFRESH POLICY INCREMENTAL STRICT AS $q")
    for (dml <- Seq("INSERT INTO unassigned VALUES (1),(2)", "DELETE FROM unassigned")) {
      sql(dml)
      refreshMv("hit_totals")
      assertMvCorrect("hit_totals", q)
    }
  }

  it("joins just one UNION ALL arm when every other arm has a disqualifying literal") {
    sql("CREATE TABLE inputs(id INT, v STRING) USING DELTA")
    sql("CREATE TABLE matches(id INT, w STRING) USING DELTA")
    sql("INSERT INTO inputs VALUES (1,'a'),(1,'a'),(2,'b'),(NULL,'c')")
    sql("INSERT INTO matches VALUES (1,'x'),(1,NULL),(NULL,'z')")
    val q = """SELECT a.*, b.w FROM (
             | SELECT 'x' AS product, 'A' AS kind, id, v FROM inputs
             | UNION ALL SELECT 'x', 'B', id, v FROM inputs
             | UNION ALL SELECT CAST(NULL AS STRING), 'B', id, v FROM inputs
             | UNION ALL SELECT 'y', 'B', id, v FROM inputs
             |) a LEFT JOIN matches b ON a.id=b.id AND a.product=CAST('x' AS STRING) AND a.kind='B'""".stripMargin
    def plan(query: String) = UnionKeyLookups.singleArm(spark.sql(query).queryExecution.analyzed)
    val rewritten           = org.apache.spark.sql.openivm.StreamingDatasetAccess.ofRows(spark, plan(q).get)
    rewritten.collect().toSeq should contain theSameElementsAs spark.sql(q).collect().toSeq
    plan(q.replace(" AND a.kind='B'", "")) shouldBe empty
    plan(q.replace(" AND a.kind='B'", " OR a.kind='B'")) shouldBe empty
    plan(q.replace("SELECT 'y'", "SELECT 'x'")) shouldBe empty
  }

  it("shares the ranked inputs of a grouped key union only when each lookup returns at most one row") {
    sql("CREATE TABLE scores(id INT, region INT, ts INT, v STRING) USING DELTA")
    sql("CREATE TABLE tiers(id INT, region INT, ts INT, v STRING) USING DELTA")
    sql("INSERT INTO scores VALUES (1,1,1,'first'), (1,1,2,NULL), (2,1,1,'only'), (NULL,1,1,'hidden')")
    sql("INSERT INTO tiers VALUES (1,1,1,'a'), (1,2,2,'b'), (NULL,1,2,'ignored')")
    def ranked(table: String): String =
      s"""SELECT id AS k, region AS r, v AS value FROM (
         | SELECT id,region,v,ROW_NUMBER() OVER (PARTITION BY id,region ORDER BY ts DESC) AS rn FROM $table
         |) ranked WHERE rn = 1""".stripMargin
    val q = s"""WITH a AS (${ranked("scores")}), b AS (${ranked("tiers")}),
        | labels AS (SELECT k,r FROM a UNION ALL SELECT k,r FROM b),
        | keys AS (SELECT k AS x,r AS y FROM labels GROUP BY k,r)
        | SELECT k.x, k.y, a.value AS score, b.value AS tier
        | FROM keys k LEFT JOIN a ON a.k=k.x AND a.r=k.y LEFT JOIN b ON k.x=b.k AND k.y=b.r""".stripMargin
    def plan(query: String) = UnionKeyLookups.ranked(spark.sql(query).queryExecution.analyzed)
    def check(): Unit = {
      val fused = org.apache.spark.sql.openivm.StreamingDatasetAccess.ofRows(spark, plan(q).get)
      fused.collect().toSeq should contain theSameElementsAs spark.sql(q).collect().toSeq
    }
    check()
    sql("UPDATE scores SET id=3 WHERE ts=2")
    sql("DELETE FROM tiers WHERE region=1")
    check()
    plan(q.replace("rn = 1", "rn <= 2")) shouldBe None
    plan(q.replace("PARTITION BY id,region", "PARTITION BY id,id")) shouldBe None
    plan(q.replace("k.x=b.k", "k.x <=> b.k")) shouldBe None
    plan(q.replace("k.y=b.r", "k.y=1")) shouldBe None
    plan(q.replace("SELECT k,r FROM b", "SELECT k,r FROM a")) shouldBe None
  }

  it("joins a distinct key union to each locked input once and preserves its bag of matches") {
    val policy = "REFRESH POLICY INCREMENTAL STRICT"
    sql("CREATE TABLE offers(k INT, tag STRING, v INT) USING DELTA")
    sql("CREATE TABLE charges(k INT, amount INT) USING DELTA")
    sql("INSERT INTO offers VALUES (1,'sale',1),(1,'sale',1),(NULL,'sale',2),(2,'regular',NULL)")
    sql("INSERT INTO charges VALUES (1,9),(1,9),(NULL,4),(3,NULL)")
    sql(s"CREATE MATERIALIZED VIEW offer_mv $policy AS SELECT * FROM offers")
    sql(s"CREATE MATERIALIZED VIEW charge_mv $policy AS SELECT * FROM charges")
    val keys = "SELECT k,tag FROM offer_mv UNION SELECT k,'sale' tag FROM charge_mv"
    val q = s"""WITH ks AS ($keys), delivered AS (
       | SELECT a.k, a.tag, COALESCE(o.v,0) v FROM ks a LEFT JOIN offer_mv o ON a.k=o.k AND a.tag=o.tag)
       |SELECT a.*,b.amount FROM delivered a LEFT JOIN charge_mv b ON a.k=b.k AND a.tag='sale'""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW delivery $policy AS $q")
    val downstream = "SELECT k, COUNT(*) n FROM delivery GROUP BY k"
    sql(s"CREATE MATERIALIZED VIEW delivery_counts $policy AS $downstream")
    def check(): Unit = {
      refreshMv("offer_mv")
      refreshMv("charge_mv")
      refreshMv("delivery")
      assertMvCorrect("delivery", q)
      refreshMv("delivery_counts")
      assertMvCorrect("delivery_counts", downstream)
    }
    sql("INSERT INTO offers VALUES (1,'sale',NULL),(1,'discount',7),(NULL,'sale',3)")
    sql("INSERT INTO charges VALUES (1,NULL),(NULL,1),(3,NULL)")
    check()
    sql("DELETE FROM charges WHERE k=1")
    sql("UPDATE offers SET k=4 WHERE k IS NULL")
    check()
    RefreshProfileCatalog
      .scanAll(spark)
      .count(r => r.viewName.endsWith("delivery") && r.stepName == "group_projection_lookup_union") shouldBe 2

    val source = WindowRefreshSources.resolve(spark, Seq("default.offer_mv", "default.charge_mv")).get
    def eligible(query: String): Boolean = {
      val parsed =
        org.apache.spark.sql.catalyst.optimizer.InlineCTE(alwaysInline = true)(spark.sql(query).queryExecution.analyzed)
      UnionKeyLookups.rewrite(parsed, source).isDefined
    }
    eligible(q) shouldBe true
    eligible(q.replace("a.k=b.k", "a.k <=> b.k")) shouldBe false
    eligible(q.replace("a.tag='sale'", "a.tag='other'")) shouldBe false
    eligible(q.replace(" AND a.tag=o.tag", "")) shouldBe false
    eligible(q.replace(" UNION ", " UNION ALL ")) shouldBe false
  }

  it("preserves duplicate rows and NULL keys when both fact and lookup rows change") {
    sql("CREATE TABLE repair_inventory(k INT, subscription INT, item STRING) USING DELTA")
    sql("CREATE TABLE repair_billing(k INT, subscription INT, amount INT) USING DELTA")
    sql("CREATE TABLE repair_subscription(subscription INT, name STRING) USING DELTA")
    sql(
      "INSERT INTO repair_inventory VALUES (1, 10, 'a'), (1, 10, 'a'), (2, 20, 'b'), (3, 10, 'c'), (NULL, 30, 'unknown')"
    )
    sql("INSERT INTO repair_billing VALUES (1, 10, 4), (4, 20, 7), (NULL, 30, 8)")
    sql("INSERT INTO repair_subscription VALUES (10, 'first'), (20, 'second'), (30, 'other')")

    val query = """
      WITH resource_keys AS (
        SELECT k, subscription FROM repair_inventory
        UNION
        SELECT k, subscription FROM repair_billing
      )
      SELECT keys.k, keys.subscription, inventory.item, billing.amount, subscriptions.name
      FROM resource_keys AS keys
      LEFT JOIN repair_inventory AS inventory
        ON keys.k = inventory.k AND keys.subscription = inventory.subscription
      LEFT JOIN repair_billing AS billing
        ON keys.k = billing.k AND keys.subscription = billing.subscription
      LEFT JOIN repair_subscription AS subscriptions ON keys.subscription = subscriptions.subscription
    """
    sql(s"CREATE MATERIALIZED VIEW repair_resources REFRESH POLICY INCREMENTAL STRICT AS $query")
    val downstream = "SELECT subscription, COUNT(*) AS n FROM repair_resources GROUP BY subscription"
    sql(s"CREATE MATERIALIZED VIEW repair_counts REFRESH POLICY INCREMENTAL STRICT AS $downstream")

    sql("DELETE FROM repair_inventory WHERE k = 2")
    sql("UPDATE repair_billing SET amount = 9 WHERE k = 1")
    sql("DELETE FROM repair_billing WHERE k IS NULL")
    sql("INSERT INTO repair_billing VALUES (5, 40, 4)")
    sql("UPDATE repair_subscription SET name = 'renamed' WHERE subscription = 10")
    refreshMv("repair_resources")
    RefreshProfileCatalog.scanAll(spark).exists(_.stepName == "group_projection_affected_keys") shouldBe true
    RefreshProfileCatalog
      .scanAll(spark)
      .exists(r => r.stepName == "group_projection_key_count" && r.detail == "columns=1") shouldBe true
    assertMvCorrect("repair_resources", query)
    refreshMv("repair_counts")
    assertMvCorrect("repair_counts", downstream)

    // The lookup stays fixed. Repair both images of a key move without rewriting
    // unrelated rows from the same subscription or losing duplicate inventory.
    sql("UPDATE repair_billing SET k = 6 WHERE k = 1")
    sql("INSERT INTO repair_inventory VALUES (NULL, 30, 'another'), (6, 10, 'new')")
    refreshMv("repair_resources")
    val steps = RefreshProfileCatalog.scanAll(spark).filter(_.viewName.endsWith("repair_resources"))
    steps.exists(r => r.stepName == "group_projection_key_count" && r.detail == "columns=2") shouldBe true
    steps.exists(_.stepName == "generate_refresh_sql.compile") shouldBe false
    assertMvCorrect("repair_resources", query)
    refreshMv("repair_counts")
    assertMvCorrect("repair_counts", downstream)
  }

  it("reranks every row in the old and new partitions of a moved sequence entry") {
    sql("CREATE TABLE history(k INT, seq INT, id INT) USING DELTA")
    sql("INSERT INTO history VALUES (1,1,1),(1,3,2),(2,2,3),(NULL,4,4),(3,1,5)")
    val q = """SELECT k,seq,id,ROW_NUMBER() OVER (PARTITION BY k ORDER BY seq,id) AS position
              |FROM history""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW positions REFRESH POLICY INCREMENTAL STRICT AS $q")
    val version = mvDataVersion("positions")
    def check(): Unit = {
      refreshMv("positions")
      assertMvCorrect("positions", q)
    }
    sql("INSERT INTO history VALUES (1,2,6),(NULL,4,7)")
    check()
    sql("UPDATE history SET k=2,seq=0 WHERE id=2")
    sql("DELETE FROM history WHERE id=4")
    check()
    val changes = spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", version + 1)
      .load(mvDataLocation("positions"))
    changes.where("k=3").count() shouldBe 0L
    RefreshProfileCatalog
      .scanAll(spark)
      .count(r => r.viewName.endsWith("positions") && r.stepName == "ordered_partition_repair") shouldBe 2
  }

  it("renumbers a ranked fact by its visible order after dimension changes and key moves") {
    sql("CREATE TABLE rank_events(day INT, event INT, code INT) USING DELTA")
    sql("CREATE TABLE rank_codes(k INT, label STRING) USING DELTA")
    sql("CREATE TABLE rank_days(d INT, id INT) USING DELTA")
    sql("CREATE TABLE rank_names(id INT, name STRING) USING DELTA")
    sql("INSERT INTO rank_days VALUES (1,20),(3,30),(5,40)")
    sql("INSERT INTO rank_names VALUES (20,'A'),(30,'B')")
    sql("INSERT INTO rank_events VALUES (NULL,1,NULL),(1,2,1),(3,3,2),(3,4,3),(5,5,4)")
    sql("INSERT INTO rank_codes VALUES (1,'early'),(2,'seen'),(4,'last')")
    val q = """SELECT CAST(ROW_NUMBER() OVER (ORDER BY r.day,r.event,c.label,n.name) AS BIGINT) AS pos,
              |       r.day,r.event AS event_id,c.label,n.name
              |FROM rank_events r LEFT JOIN rank_days d ON r.day=d.d
              |LEFT JOIN rank_codes c ON r.code=c.k
              |LEFT JOIN rank_names n ON d.id=n.id""".stripMargin
    val mv = "ranked_events"
    sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS $q")
    val version = mvDataVersion(mv)
    def check(): Unit = {
      refreshMv(mv)
      assertMvCorrect(mv, q)
    }
    sql("UPDATE rank_names SET name='renamed' WHERE id=30")
    check()
    sql("INSERT INTO rank_codes VALUES (3,'new')")
    sql("DELETE FROM rank_codes WHERE k=2")
    check()
    val changes = spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", version + 1)
      .load(mvDataLocation(mv))
    changes.where("pos <= 2").count() shouldBe 0L
    changes.where("pos > 2").count() should be > 0L
    sql("UPDATE rank_days SET id=20 WHERE d=3")
    sql("DELETE FROM rank_names WHERE id=20")
    sql("UPDATE rank_events SET day=NULL WHERE event=4")
    sql("DELETE FROM rank_events WHERE event=5")
    check()
    RefreshProfileCatalog
      .scanAll(spark)
      .count(r => r.viewName.endsWith(mv) && r.stepName == "ordinal_suffix_repair") shouldBe 3
  }

  it("repairs both neighbors of a changed history boundary without rewriting other owners") {
    sql("CREATE TABLE snapshots(k INT,d INT,v STRING) USING DELTA")
    sql("CREATE TABLE events_to_price(k INT,d INT) USING DELTA")
    sql("INSERT INTO snapshots VALUES (1,1,'A'),(1,10,'C'),(2,1,'Z'),(3,3,'other')")
    sql("INSERT INTO events_to_price VALUES (1,0),(1,5),(1,10),(2,2),(3,2),(NULL,4)")
    val q = """WITH ranges AS (
              | SELECT k,v, CASE WHEN ROW_NUMBER() OVER (PARTITION BY k ORDER BY d, v) = 1 THEN 0 ELSE d END AS lo,
              |        COALESCE(LEAD(d) OVER (PARTITION BY k ORDER BY d, v),100) AS hi
              | FROM snapshots
              |)
              |SELECT e.k,e.d,r.v FROM events_to_price e LEFT JOIN ranges r
              |ON e.k=r.k AND e.d>=r.lo AND e.d<r.hi""".stripMargin
    val mv = "priced_events"
    sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS $q")
    val version = mvDataVersion(mv)
    def check(): Unit = {
      refreshMv(mv)
      assertMvCorrect(mv, q)
    }
    sql("INSERT INTO snapshots VALUES (1,4,'B')")
    check()
    sql("UPDATE snapshots SET k=2, d=2 WHERE v='B'")
    sql("DELETE FROM snapshots WHERE v='C'")
    check()
    spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", version + 1)
      .load(mvDataLocation(mv))
      .where("k=3")
      .count() shouldBe 0L
    RefreshProfileCatalog
      .scanAll(spark)
      .count(r => r.viewName.endsWith(mv) && r.stepName == "ordered_partition_repair") shouldBe 2
  }

  it("keeps an aliased history key through sibling windows with different orderings") {
    sql("CREATE TABLE transitions(k INT, seq INT) USING DELTA")
    sql("INSERT INTO transitions VALUES (1,1),(1,3),(2,2),(NULL,4),(3,1)")
    val q = """WITH ranges AS (
              | SELECT k,seq,LEAD(seq) OVER (PARTITION BY k ORDER BY seq) AS next_seq FROM transitions
              |)
              |SELECT a.k AS owner, a.seq, b.seq AS successor, COUNT(b.seq) OVER (PARTITION BY a.k) AS links,
              |       ROW_NUMBER() OVER (PARTITION BY a.k ORDER BY a.seq, b.seq) AS pos
              |FROM ranges a LEFT JOIN transitions b ON a.k = b.k AND a.next_seq = b.seq""".stripMargin
    val mv = "chain_links"
    sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS $q")
    val version = mvDataVersion(mv)
    sql("INSERT INTO transitions VALUES (1,2),(NULL,5)")
    refreshMv(mv)
    assertMvCorrect(mv, q)
    sql("UPDATE transitions SET k=2,seq=5 WHERE k=1 AND seq=2")
    refreshMv(mv)
    assertMvCorrect(mv, q)
    spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", version + 1)
      .load(mvDataLocation(mv))
      .where("owner=3")
      .count() shouldBe 0L
    RefreshProfileCatalog
      .scanAll(spark)
      .count(r => r.viewName.endsWith(mv) && r.stepName == "ordered_partition_repair") shouldBe 2
  }

  it("reranks projected and distinct keys and replaces a removed partition winner") {
    sql("CREATE TABLE rank_runs(k INT,seq INT,v STRING) USING DELTA")
    sql("INSERT INTO rank_runs VALUES(NULL,0,'zero'),(1,1,'first'),(1,3,'second'),(2,2,'other')")
    val rank = "ROW_NUMBER() OVER (ORDER BY k) AS id"
    val queries = Seq(
      "rank_builds"     -> "SELECT ROW_NUMBER() OVER(ORDER BY seq, k, v) AS id,seq,k,v FROM rank_runs",
      "rank_categories" -> s"SELECT $rank,k AS code FROM (SELECT DISTINCT k FROM rank_runs) t",
      "rank_latest" -> s"""SELECT $rank,k,v FROM (
                          |  SELECT *,ROW_NUMBER() OVER (PARTITION BY k ORDER BY seq DESC, v) AS rn FROM rank_runs
                          |) t WHERE rn=1""".stripMargin
    )
    queries.foreach { case (name, q) => sql(s"CREATE MATERIALIZED VIEW $name REFRESH POLICY INCREMENTAL STRICT AS $q") }
    def check(): Unit = queries.foreach { case (name, q) =>
      refreshMv(name)
      assertMvCorrect(name, q)
    }
    sql("INSERT INTO rank_runs VALUES(1,4,'third'),(3,5,'fourth')")
    check()
    sql("UPDATE rank_runs SET k=2,seq=6 WHERE seq=4")
    sql("DELETE FROM rank_runs WHERE k IS NULL OR k=3")
    check()
    val steps = RefreshProfileCatalog.scanAll(spark).filter(_.stepName == "ordinal_suffix_repair")
    queries.foreach { case (name, _) => steps.count(_.viewName.endsWith(name)) shouldBe 2 }
  }

  it("repairs rolling totals by partition before restoring the global row number") {
    sql("CREATE TABLE roll_builds(day INT, suite STRING, passes INT, builds INT) USING DELTA")
    sql("CREATE TABLE roll_dates(d INT, label STRING) USING DELTA")
    sql("INSERT INTO roll_builds VALUES (1,'a',13,27),(2,'a',1,2),(4,'a',2,3),(1,'b',2,2),(3,NULL,4,5)")
    sql("INSERT INTO roll_dates VALUES (1,'first'),(4,'last')")
    val q = """WITH daily AS (SELECT day, suite, SUM(passes) AS p, SUM(builds) AS n
              |                FROM roll_builds GROUP BY day, suite)
              |SELECT ROW_NUMBER() OVER (ORDER BY day,suite) AS pos, day, suite, label,
              |       CAST(SUM(p) OVER (PARTITION BY suite ORDER BY day ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)
              |            * 100.0 / NULLIF(SUM(n) OVER (PARTITION BY suite ORDER BY day
              |                       ROWS BETWEEN 1 PRECEDING AND CURRENT ROW), 0) AS DOUBLE) AS rate
              |FROM daily LEFT JOIN (SELECT d, MAX(label) AS label FROM roll_dates GROUP BY d) dates
              |ON day = d""".stripMargin
    val mv = "roll_by_suite"
    sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS $q")
    def check(): Unit = {
      refreshMv(mv)
      assertMvCorrect(mv, q)
    }
    sql("INSERT INTO roll_builds VALUES (3,'a',1,4),(1,'b',1,0)")
    check()
    sql("INSERT INTO roll_dates VALUES (3,'third')")
    check()
    sql("UPDATE roll_builds SET suite='b' WHERE day=2")
    sql("DELETE FROM roll_builds WHERE day=3 AND suite IS NULL")
    check()
    RefreshProfileCatalog
      .scanAll(spark)
      .count(r => r.viewName.endsWith(mv) && r.stepName == "ordinal_suffix_repair") shouldBe 3

    // A window that reads the global rank must never see the placeholder rank.
    val dependent = spark.sql("""SELECT pos, day, suite, SUM(pos) OVER (PARTITION BY suite ORDER BY day)
                                |FROM (SELECT day, suite, ROW_NUMBER() OVER (ORDER BY day,suite) AS pos
                                |      FROM roll_builds)""".stripMargin)
    OrdinalSuffix.analyze(dependent.queryExecution.analyzed, composite = true) shouldBe None
  }

  it("finds changed streak partitions through an intermediate lookup before reranking") {
    sql("CREATE TABLE streak_events(build INT, suite STRING, failures INT) USING DELTA")
    sql("CREATE TABLE streak_runs(run INT, seq INT) USING DELTA")
    sql("CREATE TABLE streak_builds(build INT, group_id INT) USING DELTA")
    sql("CREATE TABLE streak_groups(id INT, label STRING) USING DELTA")
    sql("INSERT INTO streak_events VALUES (1,'a',1),(2,'a',0),(3,'a',1),(2,'b',1),(3,'b',1)")
    sql("INSERT INTO streak_runs VALUES (1,1),(2,2),(3,3)")
    sql("INSERT INTO streak_builds VALUES (1,5),(2,6),(3,5)")
    sql("INSERT INTO streak_groups VALUES (5,'old')")
    val q = """WITH runs AS (
              |  SELECT e.build, e.suite, r.seq, MAX(e.failures) AS failed
              |  FROM streak_events e INNER JOIN streak_runs r ON e.build=r.run
              |  GROUP BY e.build,e.suite,r.seq),
              |groups_of_failures AS (
              |  SELECT build,suite,seq,seq-ROW_NUMBER() OVER (PARTITION BY suite ORDER BY seq, build) AS g
              |  FROM runs WHERE failed=1),
              |streaks AS (
              |  SELECT build,suite,COUNT(*) OVER (PARTITION BY suite,g ORDER BY seq) AS len
              |  FROM groups_of_failures)
              |SELECT ROW_NUMBER() OVER (ORDER BY r.build,r.suite,s.len,d.label) AS pos, r.build,r.suite,s.len,d.label
              |FROM runs r LEFT JOIN streaks s ON r.build=s.build AND r.suite=s.suite
              |LEFT JOIN streak_builds b ON r.build=b.build
              |LEFT JOIN streak_groups d ON b.group_id=d.id""".stripMargin
    val mv = "ranked_streaks"
    sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS $q")
    def check(): Unit = {
      refreshMv(mv)
      assertMvCorrect(mv, q)
    }
    sql("INSERT INTO streak_groups VALUES (6,'added')")
    check()
    sql("UPDATE streak_events SET failures=1 WHERE build=2 AND suite='a'")
    sql("UPDATE streak_groups SET label='new' WHERE id=5")
    check()
    sql("DELETE FROM streak_builds WHERE build=3")
    sql("DELETE FROM streak_runs WHERE run=1")
    check()
    RefreshProfileCatalog
      .scanAll(spark)
      .count(r => r.viewName.endsWith(mv) && r.stepName == "ordinal_suffix_repair") shouldBe 3
  }

  it("reranks hidden peers across grouped union arms when a key moves or loses its last match") {
    sql("CREATE TABLE roster(k STRING, tag STRING) USING DELTA")
    sql("CREATE TABLE observation(k STRING, note STRING) USING DELTA")
    sql("CREATE TABLE report(k STRING, note STRING) USING DELTA")
    sql("INSERT INTO roster VALUES ('a','two'),('a','one'),('b','three'),('z','last')")
    sql("INSERT INTO observation VALUES ('a','t'),('a','t'),('b','j'),(NULL,'anon')")
    sql("INSERT INTO report VALUES ('a','h'),('m','r')")
    val q = """WITH seen AS (
              | SELECT k, MAX(note) AS label FROM (
              |   SELECT k, note FROM observation UNION ALL SELECT k, note FROM report
              | ) sightings GROUP BY k
              |), ids AS (
              | SELECT k FROM seen UNION SELECT k FROM roster
              |), peers AS (
              | SELECT i.k, r.tag, s.label FROM ids i
              | LEFT JOIN roster r ON i.k = r.k
              | LEFT JOIN seen s ON i.k = s.k
              |)
              |SELECT ROW_NUMBER() OVER (ORDER BY k, STRUCT(*)) AS pos, k, COALESCE(tag, label) AS display
              |FROM peers""".stripMargin
    val mv = "ranked_union_groups"
    sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS $q")
    def check(): Unit = {
      refreshMv(mv)
      assertMvCorrect(mv, q)
    }
    sql("UPDATE report SET k='c' WHERE k='m'")
    check()
    sql("DELETE FROM observation WHERE k='a' OR k IS NULL")
    sql("INSERT INTO roster VALUES ('a','between')")
    check()
    sql("DELETE FROM roster WHERE k='a'")
    sql("UPDATE observation SET k='a' WHERE k='b'")
    check()
    RefreshProfileCatalog
      .scanAll(spark)
      .count(r => r.viewName.endsWith(mv) && r.stepName == "ordinal_suffix_repair") shouldBe 3
  }

  it("reranks grouped facts when only one visible sort column identifies the affected group") {
    sql("CREATE TABLE task_rollups(day INT, team STRING, step INT, attempt INT) USING DELTA")
    sql("CREATE TABLE task_owners(team STRING, label STRING) USING DELTA")
    sql("INSERT INTO task_rollups VALUES (1,'a',1,1),(1,'a',1,1),(2,'b',2,3),(3,'a',1,4),(4,NULL,3,7)")
    sql("INSERT INTO task_owners VALUES ('a','first')")
    val q = """WITH g AS (
              | SELECT day,team,step,COUNT(*) AS n,COUNT(DISTINCT attempt) AS attempts
              | FROM task_rollups GROUP BY day,team,step)
              |SELECT ROW_NUMBER() OVER (ORDER BY g.day,g.team,g.step,o.label) AS pos,
              |       g.day,g.team,g.step,g.n,g.attempts,o.label
              |FROM g LEFT JOIN task_owners o ON g.team=o.team""".stripMargin
    val mv = "ranked_task_rollups"
    sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS $q")
    def check(): Unit = {
      refreshMv(mv)
      assertMvCorrect(mv, q)
    }
    sql("INSERT INTO task_owners VALUES ('b','second')")
    check()
    sql("UPDATE task_rollups SET day=NULL WHERE step=2")
    sql("INSERT INTO task_rollups VALUES (1,'a',1,9),(2,'c',2,1)")
    check()
    sql("DELETE FROM task_rollups WHERE attempt=4")
    sql("DELETE FROM task_owners WHERE team='a'")
    check()
    RefreshProfileCatalog
      .scanAll(spark)
      .count(r => r.viewName.endsWith(mv) && r.stepName == "ordinal_suffix_repair") shouldBe 3
  }

  it("keeps a fixed dimension row out of the suffix even when it shares a key with a winner") {
    sql("CREATE TABLE rank_members(k STRING, revision INT) USING DELTA")
    sql("INSERT INTO rank_members VALUES ('Bob',1),('Bob',2)")
    val q = """SELECT ROW_NUMBER() OVER (ORDER BY k) AS pos, k, revision
              |FROM (SELECT k, revision, ROW_NUMBER() OVER (PARTITION BY k ORDER BY revision DESC) AS rn
              |      FROM rank_members) r WHERE rn=1
              |UNION ALL SELECT -1 AS pos, 'Unknown' AS k, 0 AS revision""".stripMargin
    val mv = "ranked_members"
    sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS $q")
    def check(): Unit = {
      refreshMv(mv)
      assertMvCorrect(mv, q)
    }
    sql("INSERT INTO rank_members VALUES ('Zoe',1)")
    check()
    sql("INSERT INTO rank_members VALUES ('Unknown',2),('Amy',1)")
    check()
    sql("DELETE FROM rank_members WHERE revision=2")
    check()
    RefreshProfileCatalog
      .scanAll(spark)
      .count(r => r.viewName.endsWith(mv) && r.stepName == "ordinal_suffix_repair") shouldBe 3
    val unsafe = spark.sql(q.replace("-1 AS pos", "1 AS pos"))
    OrdinalSuffix.analyze(unsafe.queryExecution.analyzed, composite = true) shouldBe None
    val moving = spark.sql(q.replace("'Unknown' AS k", "CAST(current_date() AS STRING) AS k"))
    OrdinalSuffix.analyze(moving.queryExecution.analyzed, composite = true) shouldBe None
  }

  it("keeps malformed UTF-8 rank keys distinct from the replacement character") {
    sql("CREATE TABLE byte_keys(k STRING) USING DELTA")
    sql("INSERT INTO byte_keys VALUES (NULL),('a'),(CAST(X'EFBFBD' AS STRING))")
    val q = "SELECT k, ROW_NUMBER() OVER (ORDER BY k) AS rn FROM byte_keys"
    sql(s"CREATE MATERIALIZED VIEW byte_ranks REFRESH POLICY INCREMENTAL STRICT AS $q")
    sql("INSERT INTO byte_keys SELECT CAST(X'80' AS STRING)")
    refreshMv("byte_ranks")
    assertMvCorrect("byte_ranks", q)
    sql("DELETE FROM byte_keys WHERE hex(k)='80'")
    refreshMv("byte_ranks")
    assertMvCorrect("byte_ranks", q)
  }

  it("reranks events at microsecond precision and follows an identity cast below the window") {
    sql("CREATE TABLE microsecond_events(id INT, event_time TIMESTAMP, group_id INT) USING DELTA")
    sql("""INSERT INTO microsecond_events VALUES (1,timestamp_micros(1234567),1),
          |(2,timestamp_micros(1234569),1),(3,NULL,2)""".stripMargin)
    val q = """SELECT ROW_NUMBER() OVER (ORDER BY event_time, e.id, group_id) AS seq, event_time,
              |       CAST(e.id AS INT) AS id, group_id FROM microsecond_events e""".stripMargin
    val mv = "microsecond_order"
    sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS $q")
    def check(): Unit = {
      refreshMv(mv)
      assertMvCorrect(mv, q)
    }
    sql("INSERT INTO microsecond_events VALUES (4,timestamp_micros(1234568),3)")
    check()
    sql("UPDATE microsecond_events SET event_time=NULL WHERE id=2")
    check()
    sql("DELETE FROM microsecond_events WHERE id=3")
    check()
    RefreshProfileCatalog
      .scanAll(spark)
      .count(r => r.viewName.endsWith(mv) && r.stepName == "ordinal_suffix_repair") shouldBe 3
    val lost = spark.sql(q.replace("AS INT", "AS SMALLINT"))
    OrdinalSuffix.analyze(lost.queryExecution.analyzed, composite = true) shouldBe None
  }

  it("ranks distinct keys from multiple sources alongside a fixed values relation") {
    sql("CREATE TABLE rank_primary(k STRING) USING DELTA")
    sql("CREATE TABLE rank_secondary(k STRING) USING DELTA")
    sql("INSERT INTO rank_primary VALUES ('a'),('b'),('shared')")
    sql("INSERT INTO rank_secondary VALUES ('c'),('shared')")
    val q = """WITH known(k) AS (VALUES ('a'),('fixed')),
              | members AS (
              | SELECT DISTINCT k FROM rank_primary
              | UNION SELECT DISTINCT k FROM rank_secondary
              | UNION SELECT k FROM known)
              |SELECT ROW_NUMBER() OVER (ORDER BY k) AS pos,k FROM members""".stripMargin
    val mv = "ranked_memberships"
    sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS $q")
    def check(): Unit = {
      refreshMv(mv)
      assertMvCorrect(mv, q)
    }
    sql("DELETE FROM rank_primary WHERE k IN ('a','shared')")
    check()
    sql("INSERT INTO rank_secondary VALUES ('b'),('aa'),(NULL)")
    check()
    sql("UPDATE rank_secondary SET k='moved' WHERE k='shared'")
    check()
    RefreshProfileCatalog
      .scanAll(spark)
      .count(r => r.viewName.endsWith(mv) && r.stepName == "ordinal_suffix_repair") shouldBe 3
  }

  it("repairs grouped union rankings when an old maximum moves between keys") {
    sql("CREATE TABLE rank_observed(k STRING, n INT) USING DELTA")
    sql("CREATE TABLE rank_assigned(k STRING, n INT) USING DELTA")
    sql("INSERT INTO rank_observed VALUES ('a',1),('b',2),('b',5),(NULL,4)")
    sql("INSERT INTO rank_assigned VALUES ('b',3),('c',1),(NULL,1)")
    val q = """WITH entries AS (
              |  SELECT k,n FROM rank_observed UNION ALL SELECT k,n FROM rank_assigned)
              |SELECT ROW_NUMBER() OVER (ORDER BY k) AS pos,k,MAX(n) AS last_seen,COUNT(*) AS sightings
              |FROM entries GROUP BY k""".stripMargin
    val mv = "ranked_entries"
    sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS $q")
    sql("UPDATE rank_observed SET k='d' WHERE n=5 OR k IS NULL")
    sql("DELETE FROM rank_assigned WHERE k='c'")
    refreshMv(mv)
    assertMvCorrect(mv, q)
    RefreshProfileCatalog
      .scanAll(spark)
      .exists(r => r.viewName.endsWith(mv) && r.stepName == "ordinal_scope_keys") shouldBe true
  }

  it("repairs a joined ordinal with repeated and nullable fields in its STRUCT tie breaker") {
    sql("CREATE TABLE ord_events (k INT, seq BIGINT, payload STRING) USING DELTA")
    sql("CREATE TABLE ord_dim (k INT, code STRING) USING DELTA")
    sql("INSERT INTO ord_events VALUES (1, 2, 'b'), (1, 2, NULL), (2, 1, 'a'), (3, 1, 'q')")
    sql("INSERT INTO ord_dim VALUES (1, 'A'), (2, 'B')")
    val query =
      """SELECT ROW_NUMBER() OVER (ORDER BY e.k, e.seq, d.code, STRUCT(e.*)) AS rn,
        |       e.k, e.seq, e.payload, d.code
        |FROM ord_events e LEFT JOIN ord_dim d ON d.k = e.k""".stripMargin
    val view = "ord_struct"
    sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $query")
    Seq(
      "INSERT INTO ord_events VALUES (1, 2, 'a')",
      "UPDATE ord_dim SET code='C' WHERE k=1",
      "DELETE FROM ord_events WHERE k=2"
    ).foreach { change =>
      sql(change)
      refreshMv(view)
      assertMvCorrect(view, query)
    }
    RefreshProfileCatalog
      .scanAll(spark)
      .count(r => r.viewName.endsWith(view) && r.stepName == "ordinal_suffix_repair") shouldBe 3
  }

  it("orders whole groups by a hidden tie breaker and retains the prior order of untouched groups") {
    sql("CREATE TABLE ord_root (k INT, hidden STRING, payload STRING) USING DELTA")
    sql("CREATE TABLE ord_lookup (k INT, label STRING) USING DELTA")
    sql("INSERT INTO ord_root VALUES (1,'a','z'),(1,'b','b'),(2,'z','a'),(2,'a','y'),(NULL,'z','m'),(NULL,NULL,'z')")
    sql("INSERT INTO ord_lookup VALUES (1,'left'),(2,'right')")
    val query =
      """SELECT CAST(ROW_NUMBER() OVER (ORDER BY a.k DESC NULLS LAST, STRUCT(a.*), b.label) AS BIGINT) AS rn,
        |       a.k, a.payload, b.label
        |FROM ord_root a LEFT JOIN ord_lookup b ON b.k = a.k""".stripMargin
    val view = "ord_peers"
    sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $query")
    val changes = Seq(
      "INSERT INTO ord_root VALUES (2,'b','c'),(2,'b','c')",
      "UPDATE ord_root SET hidden = 'zz' WHERE payload = 'z' AND k = 1",
      "UPDATE ord_lookup SET k = 1 WHERE k = 2",
      "DELETE FROM ord_root WHERE k IS NULL AND hidden IS NOT NULL",
      "UPDATE ord_root SET k = 3 WHERE payload = 'b'"
    )
    changes.foreach { change =>
      sql(change)
      refreshMv(view)
      assertMvCorrect(view, query)
    }
    RefreshProfileCatalog
      .scanAll(spark)
      .count(r => r.viewName.endsWith(view) && r.stepName == "ordinal_suffix_repair") shouldBe changes.size
  }

  it("binds a struct peer prefix to the aliases below the ranking window") {
    sql("CREATE TABLE peer_metrics (k INT, n INT, price DECIMAL(27,2), tag STRING) USING DELTA")
    sql("CREATE TABLE peer_groups (k INT, label STRING) USING DELTA")
    sql("INSERT INTO peer_groups VALUES (1,'one'),(2,'two')")
    sql(
      "INSERT INTO peer_metrics VALUES (1,1,9007199254740992.01,'z'),(1,1,9007199254740992.02,'a'),(2,NULL,1,'b')"
    )
    // Spark projects the identity cast below the Window. The two prices
    // collide as doubles, so keep the decimal for ordering within a group.
    val query =
      """SELECT ROW_NUMBER() OVER (ORDER BY a.k, g.label, STRUCT(a.*)) AS rn,
        |       a.k, CAST(a.n AS INT) AS n, CAST(a.price AS DOUBLE) AS price, a.tag, g.label
        |FROM peer_metrics a LEFT JOIN peer_groups g ON a.k = g.k""".stripMargin
    val view = "metric_peers"
    sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $query")
    val changes = Seq(
      "UPDATE peer_metrics SET price = 9007199254740992.03 WHERE tag='z'",
      "UPDATE peer_groups SET k=3 WHERE k=2",
      "DELETE FROM peer_metrics WHERE tag='a'"
    )
    changes.foreach { change =>
      sql(change)
      refreshMv(view)
      assertMvCorrect(view, query)
    }
    RefreshProfileCatalog
      .scanAll(spark)
      .count(r => r.viewName.endsWith(view) && r.stepName == "ordinal_suffix_repair") shouldBe changes.size
  }

  it("reranks complete peer groups when a grouped fact joins a hidden lookup order key") {
    sql("CREATE TABLE ord_sales (team STRING, area INT, amount INT) USING DELTA")
    sql("CREATE TABLE ord_map (team STRING, pos INT, label STRING) USING DELTA")
    sql("INSERT INTO ord_sales VALUES ('a',1,5),('a',1,12),('b',2,3),('a',3,2),('c',1,7)")
    sql("INSERT INTO ord_map VALUES ('a',2,'x'),('a',NULL,'y'),('b',1,'z'),('b',3,'b')")
    val query =
      """WITH totals AS (SELECT team, area, SUM(amount) AS n FROM ord_sales GROUP BY team, area)
        |SELECT CAST(ROW_NUMBER() OVER (ORDER BY a.team, a.area, m.pos, m.label) AS INT) AS rn,
        |       a.team, a.area, a.n, COALESCE(m.pos, -1) AS position_key, m.label
        |FROM totals a LEFT JOIN ord_map m ON m.team = a.team""".stripMargin
    val view = "ord_grouped_peers"
    sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $query")
    val changes = Seq(
      "INSERT INTO ord_sales VALUES ('a',1,3),('b',3,7)",
      "UPDATE ord_map SET pos = 4 WHERE label = 'y'",
      "UPDATE ord_map SET team = 'c' WHERE label = 'x'",
      "DELETE FROM ord_sales WHERE team = 'b' AND area = 2"
    )
    changes.foreach { change =>
      sql(change)
      refreshMv(view)
      assertMvCorrect(view, query)
    }
    RefreshProfileCatalog
      .scanAll(spark)
      .count(r => r.viewName.endsWith(view) && r.stepName == "ordinal_suffix_repair") shouldBe changes.size
  }
}
