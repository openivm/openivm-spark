package org.openivm.spark.commands

import org.openivm.spark.common.RefreshProfileCatalog
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class TypedLeftJoinCdfSpec extends IvmParitySpecBase("typed-left-join-cdf") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.openivm.profile.refresh"                -> "true",
    LeftJoinAffectedKeys.EnabledKey                -> "true",
    NestedLeftJoinAffectedKeys.PhysicalKeysEnabled -> "true",
    AppendOnlyProjection.EnabledKey                -> "true"
  )

  it("scopes the physical projection without compiling the native refresh program") {
    sql("CREATE TABLE typed_facts_source (id BIGINT, item STRING, part STRING, route STRING) USING DELTA")
    sql("CREATE TABLE typed_parts_source (part STRING) USING DELTA")
    sql("CREATE TABLE typed_routes_source (route STRING) USING DELTA")
    sql(
      "INSERT INTO typed_facts_source VALUES (1, 'a', 'p1', 'r1'), (1, 'a', 'p1', 'r1'), " +
        "(2, 'p1', 'p1', 'r2'), (3, 'c', 'p2', 'r2'), (4, 'missing', NULL, NULL)"
    )
    sql("INSERT INTO typed_parts_source VALUES ('p1'), ('p1'), (NULL)")
    sql("INSERT INTO typed_routes_source VALUES ('r1'), ('r1')")
    for (name <- Seq("typed_facts", "typed_parts", "typed_routes"))
      sql(s"CREATE MATERIALIZED VIEW $name REFRESH POLICY INCREMENTAL STRICT AS SELECT * FROM ${name}_source")

    // A retraction from a lookup used twice must reach the typed path even
    // when it needs the signed change views during lookup compaction.
    val query = """SELECT f.id, f.item, p.part, r.route, p2.part AS item_part
                  |FROM default.typed_facts f
                  |LEFT JOIN (SELECT DISTINCT part FROM default.typed_parts WHERE part IS NOT NULL) p ON f.part = p.part
                  |LEFT JOIN (SELECT DISTINCT route FROM default.typed_routes WHERE route IS NOT NULL) r ON f.route = r.route
                  |LEFT JOIN (SELECT DISTINCT part FROM default.typed_parts WHERE part IS NOT NULL) p2 ON f.item = p2.part""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW typed_parent REFRESH POLICY INCREMENTAL STRICT AS $query")
    sql(
      "CREATE MATERIALIZED VIEW typed_child REFRESH POLICY INCREMENTAL STRICT AS SELECT id, item, part, route, item_part FROM typed_parent"
    )

    def refreshAndCheck(): Unit = {
      Seq("typed_facts", "typed_parts", "typed_routes", "typed_parent", "typed_child").foreach(refreshMv)
      assertMvCorrect("typed_parent", query)
      assertMvCorrect("typed_child", query)
    }

    sql("DELETE FROM typed_parts_source WHERE part = 'p1'")
    sql("INSERT INTO typed_parts_source VALUES ('p2')")
    sql("INSERT INTO typed_routes_source VALUES ('r2'), ('r2')")
    sql(
      "INSERT INTO typed_facts_source VALUES (5, 'extra', 'p1', 'r1'), (4, 'missing', NULL, NULL), (4, 'missing', NULL, NULL)"
    )
    refreshMv("typed_facts")
    sql("INSERT INTO typed_facts_source VALUES (4, 'missing', NULL, NULL)")
    val beforeAppend = mvDataVersion("typed_parent")
    refreshAndCheck()

    // ID 4 has an existing duplicate-prone key but no lookup change. Leave
    // the old row in place, including its change-feed identity.
    val changes = spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", (beforeAppend + 1).toString)
      .load(mvDataLocation("typed_parent"))
      .where("id = 4")
      .select("_change_type")
      .collect()
      .map(_.getString(0))
    changes.toSeq shouldBe Seq.fill(3)("insert")

    sql("DELETE FROM typed_facts_source WHERE item = 'extra'")
    sql("UPDATE typed_facts_source SET route = 'r2' WHERE id = 1")
    sql("DELETE FROM typed_routes_source WHERE route = 'r1'")
    refreshAndCheck()

    val steps = sql("SHOW OPENIVM REFRESH PROFILE")
      .where("view_name LIKE '%typed_parent'")
      .select("step_name")
      .collect()
      .map(_.getString(0))
    steps.count(_ == "left_join_typed_reuse_analysis") shouldBe 2
    steps.count(_ == "left_join_typed_cache_keys") shouldBe 2
    steps.count(_ == "left_join_distinct_membership") shouldBe 2
    steps.count(_ == "left_join_typed_append_facts") shouldBe 1
    steps.count(_ == "left_join_typed_keyed_replace") shouldBe 2
    steps should not contain "generate_refresh_sql.compile"
  }

  it("replaces all siblings of appended facts when a lookup changes in the same refresh") {
    val policy = "REFRESH POLICY INCREMENTAL STRICT"
    sql("CREATE TABLE entry_src(k STRING, v INT) USING DELTA")
    sql("CREATE TABLE price_src(k STRING, p INT) USING DELTA")
    sql("INSERT INTO entry_src VALUES ('a',1),('a',1),('b',2),(NULL,3)")
    sql("INSERT INTO price_src VALUES ('a',9),(NULL,5)")
    sql(s"CREATE MATERIALIZED VIEW entries $policy AS SELECT * FROM entry_src")
    sql(s"CREATE MATERIALIZED VIEW prices $policy AS SELECT * FROM price_src")
    val query = "SELECT e.k, e.v, p.p FROM entries e LEFT JOIN prices p ON e.k=p.k"
    sql(s"CREATE MATERIALIZED VIEW rated $policy AS $query")
    sql(s"CREATE MATERIALIZED VIEW rated_copy $policy AS SELECT * FROM rated")
    def check(): Unit = {
      Seq("entries", "prices", "rated", "rated_copy").foreach(refreshMv)
      assertMvCorrect("rated", query)
      assertMvCorrect("rated_copy", query)
    }
    sql("INSERT INTO entry_src VALUES ('a',1), ('c',4), (NULL,3)")
    sql("INSERT INTO price_src VALUES ('b',6), ('b',6), ('c',7)")
    check()
    val steps = RefreshProfileCatalog.scanAll(spark).filter(_.viewName.endsWith("rated")).map(_.stepName)
    steps.count(_ == "left_join_group_replace") shouldBe 1
    if (spark.version.startsWith("4.")) steps.count(_ == "locked_snapshot_files") shouldBe 2
    sql("DELETE FROM price_src WHERE k='b'")
    sql("INSERT INTO entry_src VALUES ('b',2), ('c',5)")
    check()
  }

  it("uses a projected fact group when the hidden lookup key is computed") {
    val policy = "REFRESH POLICY INCREMENTAL STRICT"
    sql("CREATE TABLE changes_src(id BIGINT, code STRING) USING DELTA")
    sql("CREATE TABLE codes_src(code STRING, label STRING) USING DELTA")
    sql("INSERT INTO changes_src VALUES (1,'a'),(1,'a'),(1,'b'),(NULL,'b'),(NULL,NULL)")
    sql("INSERT INTO codes_src VALUES ('A','old')")
    sql(s"CREATE MATERIALIZED VIEW changes $policy AS SELECT * FROM changes_src")
    sql(s"CREATE MATERIALIZED VIEW codes $policy AS SELECT * FROM codes_src")
    val query = """WITH f AS (SELECT id, UPPER(code) AS lookup FROM changes)
                  |SELECT f.id, c.label FROM f LEFT JOIN codes c ON f.lookup=c.code""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW labeled $policy AS $query")
    sql(s"CREATE MATERIALIZED VIEW copied $policy AS SELECT * FROM labeled")
    def check(): Unit = {
      Seq("changes", "codes", "labeled", "copied").foreach(refreshMv)
      assertMvCorrect("labeled", query)
      assertMvCorrect("copied", query)
    }
    val bounded = NestedLeftJoinAffectedKeys.BoundedLookupKeysEnabled
    val parts   = "spark.sql.shuffle.partitions"
    val saved   = Seq(bounded, parts).map(k => k -> spark.conf.getOption(k))
    try {
      spark.conf.set(bounded, "true")
      spark.conf.set(parts, "4")
      sql("INSERT INTO changes_src VALUES (1,'b'),(2,'a')")
      sql("INSERT INTO codes_src VALUES ('B','new'),('B','new')")
      check()
      sql("DELETE FROM codes_src WHERE code='B'")
      sql("UPDATE changes_src SET id=NULL WHERE id=2")
      check()
      val steps = RefreshProfileCatalog.scanAll(spark).filter(_.viewName.endsWith("labeled")).map(_.stepName)
      withClue(steps.mkString(", ")) {
        steps.count(s => s == "left_join_group_replace" || s == "left_join_typed_keyed_replace") shouldBe 2
        if (spark.version.startsWith("4.")) {
          steps should contain("left_join_group_replace")
          steps should contain("left_join_file_replacement")
        }
      }
    } finally
      saved.foreach {
        case (key, Some(value)) => spark.conf.set(key, value)
        case (key, None)        => spark.conf.unset(key)
      }
  }

  it("keeps a multiplying lookup chain distributed when probing a bounded file replacement") {
    val policy = "REFRESH POLICY INCREMENTAL STRICT"
    sql("CREATE TABLE moves_src(id BIGINT, code STRING) USING DELTA")
    sql("CREATE TABLE chain_owners_src(code STRING, owner INT) USING DELTA")
    sql("CREATE TABLE labels_src(owner INT, label STRING) USING DELTA")
    sql("INSERT INTO moves_src VALUES (1,'a'),(1,'b'),(2,'z'),(NULL,'a')")
    sql("INSERT INTO chain_owners_src VALUES ('a',1),('a',2),('b',3)")
    sql("INSERT INTO labels_src VALUES (1,'old'),(2,'two')")
    val sources = Seq("moves", "chain_owners", "labels")
    sources.foreach(n => sql(s"CREATE MATERIALIZED VIEW $n $policy AS SELECT * FROM ${n}_src"))
    val query = """SELECT m.id, o.owner, l.label, other.label AS other_label FROM default.moves m
                  |LEFT JOIN default.chain_owners o ON m.code=o.code
                  |LEFT JOIN default.labels l ON o.owner=l.owner
                  |LEFT JOIN default.labels other ON m.id=other.owner""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW mapped $policy AS $query")
    sql(s"CREATE MATERIALIZED VIEW copied_map $policy AS SELECT * FROM mapped")
    val conf = Map(NestedLeftJoinAffectedKeys.BoundedLookupKeysEnabled -> "true", "spark.sql.shuffle.partitions" -> "8")
    MvCommandHelper.withSessionConf(spark, conf) {
      def check(): Unit = {
        (sources ++ Seq("mapped", "copied_map")).foreach(refreshMv)
        assertMvCorrect("mapped", query)
        assertMvCorrect("copied_map", query)
      }
      sql("INSERT INTO labels_src VALUES (1,'new'),(3,'three')")
      check()
      sql("DELETE FROM labels_src WHERE owner=1")
      check()
      if (spark.version.startsWith("4.")) {
        val steps = RefreshProfileCatalog.scanAll(spark).filter(_.viewName.endsWith("mapped")).map(_.stepName)
        steps should contain("left_join_file_replacement")
        steps should contain("change_images_netted")
        steps should contain("change_images_locked_load")
        steps.count(_ == "left_join_group_replace") shouldBe 2
      }
    }
  }

  it("uses group replacement for mixed lookups only when every key scan fits") {
    val policy = "REFRESH POLICY INCREMENTAL STRICT"
    sql("CREATE TABLE mixed_entries_src(k STRING, v INT) USING DELTA")
    sql("CREATE TABLE mixed_prices_src(k STRING, p INT) USING DELTA")
    sql("CREATE TABLE mixed_units_src(v INT, unit STRING) USING DELTA")
    sql("INSERT INTO mixed_entries_src VALUES ('a',1),('a',1),('b',2),(NULL,3)")
    sql("INSERT INTO mixed_prices_src VALUES ('a',9),(NULL,5)")
    sql(s"CREATE MATERIALIZED VIEW mixed_entries $policy AS SELECT * FROM mixed_entries_src")
    sql(s"CREATE MATERIALIZED VIEW mixed_prices $policy AS SELECT * FROM mixed_prices_src")
    sql(s"CREATE MATERIALIZED VIEW mixed_units $policy AS SELECT * FROM mixed_units_src")
    val query = """SELECT e.k, e.v, p.p, u.unit FROM mixed_entries e
                  |LEFT JOIN mixed_prices p ON e.k=p.k
                  |LEFT JOIN mixed_units u ON e.v=u.v""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW mixed_rates $policy AS $query")
    sql("INSERT INTO mixed_entries_src VALUES ('a',1), ('c',4), (NULL,3)")
    sql("INSERT INTO mixed_prices_src VALUES ('b',6), ('b',6), ('c',7)")
    sql("INSERT INTO mixed_units_src VALUES (1,'one'),(2,'two')")
    def check(): Seq[String] = {
      Seq("mixed_entries", "mixed_prices", "mixed_units", "mixed_rates").foreach(refreshMv)
      assertMvCorrect("mixed_rates", query)
      RefreshProfileCatalog
        .scanAll(spark)
        .filter(_.viewName.endsWith("mixed_rates"))
        .groupBy(_.refreshId)
        .values
        .maxBy(_.head.profileTimestamp.getTime)
        .map(_.stepName)
    }
    val steps = check()
    withClue(steps.mkString(", ")) {
      steps should contain("left_join_direct_lookup_keys")
      steps should contain("left_join_typed_keyed_replace")
      steps should not contain "left_join_group_replace"
    }
    val bounded = NestedLeftJoinAffectedKeys.BoundedLookupKeysEnabled
    val parts   = "spark.sql.shuffle.partitions"
    val cost    = "spark.sql.files.openCostInBytes"
    val saved   = Seq(bounded, parts, cost).map(k => k -> spark.conf.getOption(k))
    try {
      spark.conf.set(bounded, "true")
      spark.conf.set(parts, "4")
      // Reusing an existing fact key must preserve all its siblings. A moved
      // lookup also repairs rows at the old key, including null fact keys.
      sql("INSERT INTO mixed_entries_src VALUES ('a',2), ('d',4), (NULL,3)")
      sql("INSERT INTO mixed_prices_src VALUES ('a',7), ('d',8)")
      sql("UPDATE mixed_units_src SET v=3 WHERE v=1")
      val repair   = check()
      val facts    = spark.table("mixed_entries").queryExecution.analyzed
      val log      = org.openivm.spark.common.DeltaTableVersion.deltaLogFromPlan(facts).get
      val measured = log.update().checksumOpt.isDefined
      if (spark.version.startsWith("4.")) measured shouldBe true
      // Older Delta builds can omit the checksum. Never infer a small scan from missing statistics.
      repair should contain(if (measured) "left_join_group_replace" else "left_join_typed_keyed_replace")

      // A fact update supplies both images directly. Do not append the
      // positive rows a second time when a lookup also changes.
      sql("UPDATE mixed_entries_src SET k='e' WHERE k='b'")
      sql("DELETE FROM mixed_prices_src WHERE k='a'")
      val moved = check()
      // Only the price lookup changed. Its k and both fact images are in the
      // measured feeds, so this probe does not scan the fact snapshot.
      moved should contain("left_join_direct_lookup_keys")
      moved should contain("left_join_group_replace")

      spark.conf.set(cost, "1")
      sql("INSERT INTO mixed_entries_src VALUES ('d',3), ('e',5)")
      sql("INSERT INTO mixed_prices_src VALUES ('c',0)")
      sql("DELETE FROM mixed_units_src WHERE v=2")
      check() should contain("left_join_typed_keyed_replace")
    } finally
      saved.foreach {
        case (key, Some(value)) => spark.conf.set(key, value)
        case (key, None)        => spark.conf.unset(key)
      }
  }

  it("repairs every sibling on both sides of a moved lookup key with extra join conditions") {
    val policy = "REFRESH POLICY INCREMENTAL STRICT"
    sql("CREATE TABLE orders_src(id BIGINT, part STRING, v INT) USING DELTA")
    sql("CREATE TABLE rates_src(id BIGINT, part STRING, price INT) USING DELTA")
    sql("INSERT INTO orders_src VALUES (1,'a',1),(1,'a',1),(1,'b',2),(2,'a',3),(NULL,'x',4)")
    sql("INSERT INTO rates_src VALUES (1,'a',9),(1,'b',7),(NULL,'x',5)")
    sql(s"CREATE MATERIALIZED VIEW orders $policy AS SELECT * FROM orders_src")
    sql(s"CREATE MATERIALIZED VIEW rates $policy AS SELECT * FROM rates_src")
    val query = """SELECT o.id, o.part, o.v, r.price, s.price AS alternate FROM orders o
                  |LEFT JOIN rates r ON r.id = o.id AND o.part = r.part
                  |LEFT JOIN rates s ON o.id = s.id AND s.part = 'b'""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW priced $policy AS $query")
    def check(): Unit = {
      Seq("orders", "rates", "priced").foreach(refreshMv)
      assertMvCorrect("priced", query)
    }
    sql("UPDATE rates_src SET id=2 WHERE price=9")
    sql("INSERT INTO orders_src VALUES (1,'b',2),(2,'a',3)")
    check()
    sql("DELETE FROM rates_src WHERE price=7 OR id IS NULL")
    sql("INSERT INTO rates_src VALUES (2,'a',12),(2,'a',12),(3,'a',13)")
    check()
    val steps = sql("SHOW OPENIVM REFRESH PROFILE")
      .where("view_name LIKE '%priced'")
      .select("step_name")
      .collect()
      .map(_.getString(0))
    withClue(steps.distinct.mkString(" ")) {
      steps.count(_ == "left_join_direct_lookup_keys") shouldBe 2
      steps.count(_ == "left_join_typed_keyed_replace") shouldBe 2
    }
  }

  it("keeps all distinct lookup values per fact and restores unmatched facts") {
    sql("CREATE TABLE owners(id BIGINT, part STRING) USING DELTA")
    sql("CREATE TABLE parts(id INT, part STRING, sku STRING) USING DELTA")
    sql("INSERT INTO owners VALUES (1,'a'),(1,'a'),(2,'b'),(3,NULL)")
    sql("INSERT INTO parts VALUES (1,'a','red'),(2,'a','red'),(3,'a','blue'),(4,NULL,'green')")
    val policy = "REFRESH POLICY INCREMENTAL STRICT"
    sql(s"CREATE MATERIALIZED VIEW existing_parts $policy AS SELECT * FROM parts")
    sql(s"CREATE MATERIALIZED VIEW existing_owners $policy AS SELECT * FROM owners")
    val query = """SELECT o.id, p.item, r.sku
                  |FROM existing_owners o LEFT JOIN
                  |(SELECT DISTINCT part, sku AS item FROM existing_parts) p
                  |ON o.part = p.part
                  |LEFT JOIN existing_parts r ON o.id = r.id""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW by_owner $policy AS $query")
    def check(): Unit = {
      refreshMv("existing_owners")
      refreshMv("existing_parts")
      refreshMv("by_owner")
      assertMvCorrect("by_owner", query)
    }
    sql("DELETE FROM parts WHERE id=2")
    sql("UPDATE parts SET part='b' WHERE id=3")
    check()
    sql("DELETE FROM parts WHERE id IN (1,4)")
    sql("INSERT INTO owners VALUES (4,'b')")
    check()
    val steps = sql("SHOW OPENIVM REFRESH PROFILE")
      .where("view_name LIKE '%by_owner'")
      .select("step_name")
      .collect()
      .map(_.getString(0))
    withClue(steps.distinct.mkString(" ")) {
      steps.count(_ == "left_join_typed_keyed_replace") shouldBe 2
    }
  }

  it("replaces the groups of a key owned by the lookup of an INNER JOIN base") {
    val policy = "REFRESH POLICY INCREMENTAL STRICT"
    sql("CREATE TABLE visit_src(reg BIGINT, seen STRING) USING DELTA")
    sql("CREATE TABLE registry_src(reg BIGINT, account BIGINT, path STRING, rn INT) USING DELTA")
    sql("CREATE TABLE owner_src(path STRING, owner STRING) USING DELTA")
    sql("CREATE TABLE plan_src(account BIGINT, tier STRING) USING DELTA")
    sql("CREATE TABLE tier_src(tier STRING, tier_key INT) USING DELTA")
    sql("INSERT INTO visit_src VALUES (1,'a'),(1,'a'),(2,'b'),(3,'c'),(4,'unregistered'),(NULL,'none'),(5,'e')")
    sql(
      "INSERT INTO registry_src VALUES (1,10,'p1',1),(1,11,'old',2),(2,10,'p2',1),(3,20,'p3',1),(5,NULL,'p5',1),(6,30,'p6',1)"
    )
    sql("INSERT INTO owner_src VALUES ('p1','ann'),('p1','ann'),('p3','cy'),(NULL,'nobody')")
    sql("INSERT INTO plan_src VALUES (10,'gold'),(20,NULL),(NULL,'lost')")
    sql("INSERT INTO tier_src VALUES ('gold',2),('none',3)")
    val sources = Seq("visit", "registry", "owner", "plan", "tier")
    for (name <- sources) sql(s"CREATE MATERIALIZED VIEW ${name}_rows $policy AS SELECT * FROM ${name}_src")
    val query = """SELECT v.seen, r.path, o.owner, COALESCE(t.tier_key, 1) AS tier_key
                  |FROM visit_rows v
                  |INNER JOIN (SELECT reg, account, path FROM registry_rows WHERE rn = 1) r ON v.reg = r.reg
                  |LEFT JOIN owner_rows o ON r.path = o.path
                  |LEFT JOIN plan_rows p ON r.account = p.account
                  |LEFT JOIN tier_rows t ON COALESCE(p.tier, 'none') = t.tier""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW registered_visits $policy AS $query")
    sql(s"CREATE MATERIALIZED VIEW registered_visits_copy $policy AS SELECT * FROM registered_visits")
    def check(): Unit = {
      (sources.map(_ + "_rows") ++ Seq("registered_visits", "registered_visits_copy")).foreach(refreshMv)
      assertMvCorrect("registered_visits", query)
      assertMvCorrect("registered_visits_copy", query)
    }

    // Lookups after the base change, directly and through a computed key.
    sql("UPDATE owner_src SET owner = 'bea' WHERE path = 'p3'")
    sql("INSERT INTO owner_src VALUES ('p2','bo'),('p5','eve')")
    sql("DELETE FROM tier_src WHERE tier = 'none'")
    check()

    // The base lookup moves a key, swaps its current version and registers a
    // fact that had no match, while facts are appended to old and new keys.
    sql("UPDATE registry_src SET rn = 2 WHERE reg = 1 AND rn = 1")
    sql("UPDATE registry_src SET rn = 1 WHERE reg = 1 AND path = 'old'")
    sql("UPDATE registry_src SET account = 20 WHERE reg = 2")
    sql("INSERT INTO registry_src VALUES (4,40,'p4',1),(7,10,'p7',1)")
    sql("INSERT INTO visit_src VALUES (1,'a'),(3,'c2'),(6,'f'),(7,'g'),(NULL,'none')")
    sql("INSERT INTO plan_src VALUES (40,'gold'),(11,'silver')")
    check()

    // Facts and the base lookup retract rows, including the NULL key.
    sql("DELETE FROM visit_src WHERE seen IN ('b','e')")
    sql("UPDATE visit_src SET reg = 3 WHERE seen = 'g'")
    sql("DELETE FROM registry_src WHERE reg IN (5,6)")
    sql("UPDATE registry_src SET account = NULL WHERE reg = 3")
    sql("DELETE FROM plan_src WHERE account = 10")
    sql("INSERT INTO tier_src VALUES ('silver',4),('lost',5)")
    check()

    // Bounded lookup keys can replace whole groups of the same lookup-owned key.
    val bounded = NestedLeftJoinAffectedKeys.BoundedLookupKeysEnabled
    val parts   = "spark.sql.shuffle.partitions"
    val saved   = Seq(bounded, parts).map(k => k -> spark.conf.getOption(k))
    try {
      spark.conf.set(bounded, "true")
      spark.conf.set(parts, "4")
      sql("INSERT INTO visit_src VALUES (2,'b2'),(3,'c3'),(9,'late')")
      sql("UPDATE visit_src SET reg = 2 WHERE seen = 'f'")
      sql("INSERT INTO registry_src VALUES (9,20,'p9',1)")
      sql("UPDATE registry_src SET account = 40 WHERE reg = 7")
      sql("UPDATE owner_src SET owner = 'zed' WHERE path = 'p2'")
      sql("DELETE FROM tier_src WHERE tier = 'gold'")
      check()
    } finally
      saved.foreach {
        case (key, Some(value)) => spark.conf.set(key, value)
        case (key, None)        => spark.conf.unset(key)
      }

    val steps = sql("SHOW OPENIVM REFRESH PROFILE")
      .where("view_name LIKE '%registered_visits'")
      .select("step_name")
      .collect()
      .map(_.getString(0))
    withClue(steps.distinct.mkString(" ")) {
      steps.count(_ == "left_join_typed_keyed_replace") should be >= 3
      steps.count(step => step == "left_join_typed_keyed_replace" || step == "left_join_group_replace") shouldBe 4
      steps should not contain "generate_refresh_sql.compile"
    }
  }

  it("replaces a fact that moves to a NULL key the view does not hold") {
    val policy = "REFRESH POLICY INCREMENTAL STRICT"
    sql("CREATE TABLE moved_orders_src(id BIGINT, v INT) USING DELTA")
    sql("CREATE TABLE moved_rates_src(id BIGINT, part STRING, price INT) USING DELTA")
    sql("INSERT INTO moved_orders_src VALUES (1,1),(2,3)")
    sql("INSERT INTO moved_rates_src VALUES (1,'a',9),(1,'b',7)")
    sql(s"CREATE MATERIALIZED VIEW moved_orders $policy AS SELECT * FROM moved_orders_src")
    sql(s"CREATE MATERIALIZED VIEW moved_rates $policy AS SELECT * FROM moved_rates_src")
    val query = """SELECT o.id, o.v, r.price, s.price AS alternate FROM moved_orders o
                  |LEFT JOIN moved_rates r ON r.id = o.id AND r.part = 'a'
                  |LEFT JOIN moved_rates s ON o.id = s.id AND s.part = 'b'""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW moved_priced $policy AS $query")
    sql("UPDATE moved_orders_src SET id = NULL WHERE v = 3")
    sql("UPDATE moved_rates_src SET id = 2 WHERE price = 9")
    Seq("moved_orders", "moved_rates", "moved_priced").foreach(refreshMv)
    assertMvCorrect("moved_priced", query)
    val steps = RefreshProfileCatalog.scanAll(spark).filter(_.viewName.endsWith("moved_priced")).map(_.stepName)
    steps should contain("left_join_typed_keyed_replace")
  }

  it("emits only the changed fact rows when no lookup changes") {
    sql("CREATE TABLE preserved_fact (row_id BIGINT, sub_id STRING, status STRING) USING DELTA")
    spark.sql("INSERT INTO preserved_fact SELECT id, CONCAT('s', id % 100), 'open' FROM range(2000)")
    sql("CREATE TABLE preserved_dim_src (sub_id STRING, tier STRING) USING DELTA")
    spark.sql("INSERT INTO preserved_dim_src SELECT CONCAT('s', id), CONCAT('t', id % 3) FROM range(99)")
    sql("CREATE MATERIALIZED VIEW preserved_dim REFRESH POLICY INCREMENTAL STRICT AS SELECT * FROM preserved_dim_src")
    // The typed repair reads the locked lookup view. The affected-key repair reads the lookup table.
    val views = Seq("preserved_typed" -> "preserved_dim", "preserved_keys" -> "preserved_dim_src").map {
      case (view, dim) =>
        view -> s"SELECT f.row_id, f.status, COALESCE(d.tier, 'none') AS tier FROM preserved_fact f LEFT JOIN $dim d ON f.sub_id = d.sub_id"
    }
    views.foreach { case (view, query) =>
      sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $query")
    }
    val before = views.map { case (view, _) => view -> mvDataVersion(view) }.toMap
    // Each key has 20 fact rows. Key s99 has no lookup row.
    spark.sql("UPDATE preserved_fact SET status = 'closed' WHERE row_id IN (1, 2, 99)")
    views.foreach { case (view, query) =>
      refreshMv(view)
      assertMvCorrect(view, query)
      val kinds = spark.read
        .format("delta")
        .option("readChangeFeed", "true")
        .option("startingVersion", before(view) + 1)
        .load(mvDataLocation(view))
        .groupBy("_change_type")
        .count()
        .collect()
        .map(r => r.getString(0) -> r.getLong(1))
        .toMap
      withClue(s"$view's change feed for 3 changed fact rows: $kinds: ") {
        kinds.getOrElse("delete", 0L) should be <= 9L
        kinds.getOrElse("insert", 0L) should be <= 9L
      }
    }
  }
}
