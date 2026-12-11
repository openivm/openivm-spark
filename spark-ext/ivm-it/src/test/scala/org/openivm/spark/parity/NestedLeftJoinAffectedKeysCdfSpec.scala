package org.openivm.spark.parity

import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class NestedLeftJoinAffectedKeysCdfSpec extends IvmParitySpecBase("nested-left-join-affected-keys") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.openivm.refresh.leftJoinAffectedKeys.enabled"      -> "true",
    "spark.openivm.refresh.leftJoinPhysicalKeys.enabled"      -> "true",
    "spark.openivm.refresh.leftJoinBoundedLookupKeys.enabled" -> "true",
    "spark.openivm.profile.refresh"                           -> "true"
  )

  it("repairs an exposed base key through computed and repeated lookup joins") {
    sql("CREATE TABLE reports (id INT, category INT, owner STRING) USING DELTA")
    sql("CREATE TABLE assignments (id INT, owner STRING) USING DELTA")
    sql("CREATE TABLE categories (id INT, title STRING) USING DELTA")
    sql("CREATE TABLE owners (alias STRING, label STRING) USING DELTA")
    sql("INSERT INTO reports VALUES (1, 0, ' Bob '), (2, 0, ' Ç '), (2, 0, ' Ç '), (NULL, 0, NULL)")
    sql("INSERT INTO assignments VALUES (1, ' Bob '), (2, 'missing'), (NULL, 'missing')")
    sql("INSERT INTO categories VALUES (0, 'shared')")
    sql("INSERT INTO owners VALUES ('bob', 'Bob'), ('bob', 'Bob'), ('ç', 'Ç')")
    val query =
      """WITH joined AS (
        |  SELECT r.*, a.owner AS assigned
        |  FROM reports r LEFT JOIN assignments a ON r.id <=> a.id
        |)
        |SELECT j.id, j.category, c.title, o.label AS owner, a.label AS assignee
        |FROM joined j
        |LEFT JOIN categories c ON j.category = c.id
        |LEFT JOIN owners o ON LOWER(TRIM(j.owner)) = o.alias
        |LEFT JOIN owners a ON LOWER(TRIM(COALESCE(j.assigned, 'missing'))) = a.alias""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW report_join REFRESH POLICY INCREMENTAL STRICT AS $query")
    sql(
      "CREATE MATERIALIZED VIEW report_assignees REFRESH POLICY INCREMENTAL STRICT AS SELECT id, assignee FROM report_join"
    )

    // When just the repeated lookup changes, its delta still reaches the key
    // through the previous assignment even for a NULL id.
    sql("DELETE FROM owners WHERE alias = 'bob'")
    sql("INSERT INTO owners VALUES ('missing', 'Missing')")
    refreshMv("report_join")
    assertMvCorrect("report_join", query)
    refreshMv("report_assignees")
    assertMvCorrect("report_assignees", s"SELECT id, assignee FROM ($query)")

    sql("DELETE FROM reports WHERE id = 1")
    sql("UPDATE reports SET owner = 'missing' WHERE id = 2")
    sql("UPDATE assignments SET owner = 'Ç' WHERE id = 2")
    sql("DELETE FROM owners WHERE alias = 'missing'")
    refreshMv("report_join")
    assertMvCorrect("report_join", query)
    refreshMv("report_assignees")
    assertMvCorrect("report_assignees", s"SELECT id, assignee FROM ($query)")

    sql("SHOW OPENIVM REFRESH PROFILE").collect().count { row =>
      row.getAs[String]("view_name").endsWith("report_join") &&
      row.getAs[String]("step_name") == "left_join_affected_keys" &&
      row.toSeq.contains("scope=nested")
    } shouldBe 2
    sql("SHOW OPENIVM REFRESH PROFILE").collect().count { row =>
      row.getAs[String]("view_name").endsWith("report_join") &&
      row.getAs[String]("step_name") == "left_join_keyed_replace"
    } shouldBe 2
  }

  it("replaces a single lookup's affected keys in one CDF commit") {
    sql("CREATE TABLE observations (k INT, v STRING) USING DELTA")
    sql("CREATE TABLE labels (k INT, label STRING) USING DELTA")
    sql("INSERT INTO observations VALUES (1, 'a'), (1, 'a'), (2, 'b'), (NULL, 'missing')")
    sql("INSERT INTO labels VALUES (1, 'old'), (1, 'old'), (NULL, 'old')")
    val query = "SELECT o.k, o.v, l.label FROM observations o LEFT JOIN labels l ON o.k <=> l.k"
    sql(s"CREATE MATERIALIZED VIEW labeled REFRESH POLICY INCREMENTAL STRICT AS $query")
    sql("CREATE MATERIALIZED VIEW label_projection REFRESH POLICY INCREMENTAL STRICT AS SELECT k, label FROM labeled")

    sql("DELETE FROM labels WHERE label = 'old'")
    sql("INSERT INTO labels VALUES (1, 'new'), (1, 'new'), (NULL, 'new')")
    refreshMv("labeled")
    assertMvCorrect("labeled", query)
    refreshMv("label_projection")
    assertMvCorrect("label_projection", s"SELECT k, label FROM ($query)")

    sql("SHOW OPENIVM REFRESH PROFILE").collect().count { row =>
      row.getAs[String]("view_name").endsWith("labeled") &&
      row.getAs[String]("step_name") == "left_join_keyed_replace"
    } shouldBe 1
  }

  it("uses the compiled base key when the public projection exposes only a derived identifier") {
    sql("CREATE TABLE events (id INT, owner STRING) USING DELTA")
    sql("CREATE TABLE aliases (name STRING, label STRING) USING DELTA")
    sql("CREATE TABLE event_labels (id INT, label STRING) USING DELTA")
    sql("INSERT INTO events VALUES (1, 'AB'), (2, 'missing'), (2, 'missing'), (NULL, 'missing')")
    sql("INSERT INTO aliases VALUES ('ab', 'Original')")
    sql("INSERT INTO event_labels VALUES (1, 'First'), (NULL, 'Unknown')")
    val query =
      """SELECT concat('event-', e.id) AS event_id, a.label AS owner, l.label
        |FROM events e
        |LEFT JOIN aliases a ON lower(e.owner) = a.name
        |LEFT JOIN event_labels l ON e.id <=> l.id""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW event_join REFRESH POLICY INCREMENTAL STRICT AS $query")
    sql(
      "CREATE MATERIALIZED VIEW event_owners REFRESH POLICY INCREMENTAL STRICT AS SELECT event_id, owner FROM event_join"
    )

    sql("INSERT INTO aliases VALUES ('missing', 'Second'), ('missing', 'Second')")
    sql("UPDATE event_labels SET label = 'None' WHERE id IS NULL")
    sql("DELETE FROM events WHERE id = 1")
    refreshMv("event_join")
    refreshMv("event_owners")
    assertMvCorrect("event_join", query)
    assertMvCorrect("event_owners", s"SELECT event_id, owner FROM ($query)")
    sql("SHOW OPENIVM REFRESH PROFILE").collect().count { row =>
      row.getAs[String]("view_name").endsWith("event_join") &&
      row.getAs[String]("step_name") == "left_join_affected_keys" &&
      row.getAs[String]("detail") == "scope=nested"
    } shouldBe 1
  }

  it("shares the fact scan for bounded independent lookup changes, including the first and last match") {
    sql("""CREATE TABLE shipment_facts USING DELTA AS
          |SELECT id, IF(id % 19 = 0, NULL, CAST(id AS STRING)) AS sku FROM range(24000)""".stripMargin)
    sql("CREATE TABLE shipment_assignments (fact_id BIGINT, lane INT) USING DELTA")
    sql("CREATE TABLE shipment_labels (sku STRING, label STRING) USING DELTA")
    sql("CREATE TABLE shipment_lanes (lane INT, route STRING) USING DELTA")
    sql("INSERT INTO shipment_assignments VALUES (1, 1), (2, 1)")
    sql("INSERT INTO shipment_labels VALUES ('1', 'old'), ('2', 'old'), (NULL, 'unmatched')")
    sql("INSERT INTO shipment_lanes VALUES (1, 'north'), (2, 'south')")
    val query = """SELECT f.id, a.lane, l.label, r.route
                  |FROM shipment_facts f
                  |LEFT JOIN shipment_assignments a ON f.id = a.fact_id
                  |LEFT JOIN shipment_labels l ON f.sku = l.sku
                  |LEFT JOIN shipment_lanes r ON a.lane = r.lane""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW shipment_summary REFRESH POLICY INCREMENTAL STRICT AS $query")
    sql("DELETE FROM shipment_assignments WHERE fact_id = 1")
    sql("INSERT INTO shipment_assignments VALUES (3, 2), (3, 2)")
    sql("DELETE FROM shipment_labels WHERE sku = '2'")
    sql("INSERT INTO shipment_labels VALUES ('4', 'new'), ('4', 'new')")
    sql("UPDATE shipment_lanes SET route = 'east' WHERE lane = 2")
    sql("INSERT INTO shipment_facts VALUES (4, '4'), (19, NULL)")
    refreshMv("shipment_summary")
    assertMvCorrect("shipment_summary", query)

    def boundedProbes = sql("SHOW OPENIVM REFRESH PROFILE").collect().count { row =>
      row.getAs[String]("view_name").endsWith("shipment_summary") &&
      row.getAs[String]("step_name") == "left_join_bounded_lookup_keys"
    }
    boundedProbes shouldBe 1

    sql("INSERT INTO shipment_assignments VALUES (5, 1)")
    sql("INSERT INTO shipment_labels SELECT REPEAT('🙂', 80), 'wide'")
    sql("INSERT INTO shipment_facts SELECT 24000L, REPEAT('🙂', 80)")
    refreshMv("shipment_summary")
    assertMvCorrect("shipment_summary", query)
    boundedProbes shouldBe 1
  }

  it("only repairs DISTINCT lookup keys that enter or leave the lookup") {
    sql("SET spark.openivm.refresh.leftJoinLookupPresence.enabled=true")
    try {
      sql("CREATE TABLE usage_rows (id BIGINT, owner BIGINT, product BIGINT) USING DELTA")
      sql("CREATE TABLE owner_entries (id BIGINT, owner BIGINT) USING DELTA")
      sql("CREATE TABLE product_entries (id BIGINT, product BIGINT) USING DELTA")
      sql("INSERT INTO usage_rows VALUES (1, 21, 31), (1, 21, 31), (2, 22, 32), (3, NULL, NULL)")
      sql("INSERT INTO owner_entries VALUES (101, 21), (102, 21), (103, 22), (104, NULL)")
      sql("INSERT INTO product_entries VALUES (201, 31), (202, 31)")
      val query =
        """SELECT f.id, o.key AS owner, p.product
          |FROM usage_rows f
          |LEFT JOIN (SELECT DISTINCT owner AS key FROM owner_entries WHERE owner IS NOT NULL) o
          |  ON f.owner = o.key
          |LEFT JOIN (SELECT DISTINCT product FROM product_entries WHERE product IS NOT NULL) p
          |  ON f.product = p.product""".stripMargin
      sql(s"CREATE MATERIALIZED VIEW usage_view REFRESH POLICY INCREMENTAL STRICT AS $query")
      sql("CREATE MATERIALIZED VIEW usage_output REFRESH POLICY INCREMENTAL STRICT AS SELECT * FROM usage_view")

      def refreshAndCompare(): Unit = {
        refreshMv("usage_view")
        refreshMv("usage_output")
        assertMvCorrect("usage_view", query)
        assertMvCorrect("usage_output", query)
      }

      sql("UPDATE owner_entries SET id = 1101 WHERE id = 101")
      sql("DELETE FROM owner_entries WHERE id = 102")
      sql("INSERT INTO product_entries VALUES (204, 31), (205, NULL)")
      sql("INSERT INTO usage_rows VALUES (4, 21, 31)")
      refreshAndCompare()

      sql("DELETE FROM owner_entries WHERE id = 1101")
      sql("UPDATE owner_entries SET owner = 21 WHERE id = 103")
      sql("INSERT INTO product_entries VALUES (206, 32), (207, 32)")
      refreshAndCompare()

      sql("DELETE FROM owner_entries WHERE id = 103")
      sql("DELETE FROM product_entries WHERE product = 31")
      refreshAndCompare()

      val steps = sql("SHOW OPENIVM REFRESH PROFILE")
        .where("view_name LIKE '%usage_view' AND (step_name LIKE 'left_join%' OR step_name = 'total_refresh')")
        .select("step_name", "detail")
        .collect()
      withClue(steps.mkString(", ")) {
        steps.count(row =>
          row.getString(0) == "left_join_lookup_presence" && row.getString(1) == "lookup_count=2"
        ) shouldBe 3
      }
    } finally sql("RESET spark.openivm.refresh.leftJoinLookupPresence.enabled")
  }

  it("appends only new fact rows when the changed lookups keep the same keys") {
    sql("SET spark.openivm.refresh.leftJoinLookupPresence.enabled=true")
    sql("SET spark.openivm.refresh.appendOnlyProjection.enabled=true")
    try {
      sql("CREATE TABLE lookup_append_fact (k BIGINT, item STRING) USING DELTA")
      sql("CREATE TABLE lookup_append_source (k BIGINT, payload STRING) USING DELTA")
      sql("INSERT INTO lookup_append_fact VALUES (1, 'a'), (1, 'a'), (2, 'b')")
      sql("INSERT INTO lookup_append_source VALUES (1, 'original'), (1, 'other')")
      sql(
        "CREATE MATERIALIZED VIEW lookup_append_dim REFRESH POLICY INCREMENTAL STRICT " +
          "AS SELECT k, payload FROM lookup_append_source"
      )
      val query =
        """SELECT f.k, f.item, d.present
          |FROM lookup_append_fact f
          |LEFT JOIN (SELECT DISTINCT k AS present FROM lookup_append_dim WHERE k IS NOT NULL) d
          |  ON f.k = d.present""".stripMargin
      sql(s"CREATE MATERIALIZED VIEW lookup_append_view REFRESH POLICY INCREMENTAL STRICT AS $query")
      sql(
        "CREATE MATERIALIZED VIEW lookup_append_child REFRESH POLICY INCREMENTAL STRICT AS SELECT * FROM lookup_append_view"
      )
      def refreshJoin(): Unit = {
        refreshMv("lookup_append_dim")
        refreshMv("lookup_append_view")
        refreshMv("lookup_append_child")
        assertMvCorrect("lookup_append_view", query)
        assertMvCorrect("lookup_append_child", query)
      }

      sql("UPDATE lookup_append_source SET payload = 'revised' WHERE payload = 'original'")
      sql("INSERT INTO lookup_append_fact VALUES (1, 'append'), (3, 'missing')")
      refreshJoin()

      sql("INSERT INTO lookup_append_source VALUES (1, 'repeat'), (NULL, 'unmatched')")
      sql("INSERT INTO lookup_append_fact VALUES (1, 'repeat'), (1, 'repeat')")
      refreshJoin()

      sql("DELETE FROM lookup_append_source WHERE k = 1")
      sql("INSERT INTO lookup_append_source VALUES (2, 'new')")
      sql("INSERT INTO lookup_append_fact VALUES (2, 'append')")
      refreshJoin()

      val profile = sql("SHOW OPENIVM REFRESH PROFILE")
        .where("view_name LIKE '%lookup_append_view' AND step_name LIKE 'left_join%'")
        .select("step_name", "detail")
        .collect()
      val steps = profile.map(_.getString(0))
      val metadata = org.openivm.spark.common.MvCatalog
        .lookup(spark, org.apache.spark.sql.catalyst.TableIdentifier("lookup_append_view"))
        .get
      val physical = metadata.properties.getOrElse(
        org.openivm.spark.compiler.SparkExpressionPrepass.RestoredInitialLoadProperty,
        query
      )
      withClue(profile.mkString(", ") + "\n" + sql(physical).queryExecution.analyzed.treeString) {
        steps.count(_ == "left_join_lookup_append") shouldBe 2
        steps.count(_ == "left_join_keyed_replace") shouldBe 1
      }
    } finally {
      sql("RESET spark.openivm.refresh.appendOnlyProjection.enabled")
      sql("RESET spark.openivm.refresh.leftJoinLookupPresence.enabled")
    }
  }

  it("appends through dependent lookups only when their projected row bags are unchanged") {
    sql("SET spark.openivm.refresh.leftJoinLookupPresence.enabled=true")
    sql("SET spark.openivm.refresh.appendOnlyProjection.enabled=true")
    try {
      sql("CREATE TABLE bridge_facts (id BIGINT, k BIGINT) USING DELTA")
      sql("CREATE TABLE bridge_source (k BIGINT, path BIGINT, note STRING) USING DELTA")
      sql("CREATE TABLE bridge_label_source (path BIGINT, title STRING, note STRING) USING DELTA")
      sql("INSERT INTO bridge_facts VALUES (1, 21), (1, 21), (2, 22), (3, NULL)")
      sql("INSERT INTO bridge_source VALUES (21, 31, 'before'), (22, 32, 'before')")
      sql("INSERT INTO bridge_label_source VALUES (31, 'a', 'before'), (31, 'a', 'before'), (32, 'b', 'before')")
      sql("CREATE MATERIALIZED VIEW bridge_links REFRESH POLICY INCREMENTAL STRICT AS SELECT * FROM bridge_source")
      sql(
        "CREATE MATERIALIZED VIEW bridge_labels REFRESH POLICY INCREMENTAL STRICT AS SELECT * FROM bridge_label_source"
      )
      val query = """SELECT f.id, f.k, l.title FROM bridge_facts f
                    |LEFT JOIN bridge_links b ON f.k = b.k
                    |LEFT JOIN bridge_labels l ON b.path = l.path""".stripMargin
      sql(s"CREATE MATERIALIZED VIEW bridge_result REFRESH POLICY INCREMENTAL STRICT AS $query")

      def refreshJoin(): Unit = {
        refreshMv("bridge_links")
        refreshMv("bridge_labels")
        refreshMv("bridge_result")
        assertMvCorrect("bridge_result", query)
      }

      sql("UPDATE bridge_source SET note = 'after' WHERE k = 21")
      sql("UPDATE bridge_label_source SET note = 'after' WHERE path = 31")
      sql("INSERT INTO bridge_facts VALUES (4, 21), (5, NULL)")
      refreshJoin()

      sql("UPDATE bridge_source SET path = 32 WHERE k = 21")
      sql("INSERT INTO bridge_facts VALUES (6, 21)")
      refreshJoin()

      val profile = sql("SHOW OPENIVM REFRESH PROFILE")
        .where("view_name LIKE '%bridge_result' AND step_name LIKE 'left_join%'")
        .select("step_name", "detail")
        .collect()
      withClue(profile.mkString(", ")) {
        val steps = profile.map(_.getString(0))
        steps.count(_ == "left_join_lookup_append_projected_net_zero") shouldBe 1
        steps.count(_ == "left_join_lookup_append") shouldBe 1
        steps.count(_ == "left_join_keyed_replace") shouldBe 1
      }
    } finally {
      sql("RESET spark.openivm.refresh.appendOnlyProjection.enabled")
      sql("RESET spark.openivm.refresh.leftJoinLookupPresence.enabled")
    }
  }
}
