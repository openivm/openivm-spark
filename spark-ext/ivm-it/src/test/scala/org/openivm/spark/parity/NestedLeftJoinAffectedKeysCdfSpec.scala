package org.openivm.spark.parity

import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class NestedLeftJoinAffectedKeysCdfSpec extends IvmParitySpecBase("nested-left-join-affected-keys") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.openivm.refresh.leftJoinAffectedKeys.enabled"      -> "true",
    "spark.openivm.refresh.leftJoinPhysicalKeys.enabled"      -> "true",
    "spark.openivm.refresh.leftJoinBoundedLookupKeys.enabled" -> "true",
    "spark.openivm.profile.refresh"                           -> "true"
  )
  override protected def keepCompiledProgram: Boolean = true

  it("keeps unaffected revisions out of the change feed on a composite lookup match") {
    sql("CREATE TABLE nla_parts (item INT, rev INT) USING DELTA")
    sql("CREATE TABLE nla_codes (item INT, rev INT, code INT) USING DELTA")
    sql("INSERT INTO nla_parts VALUES (1,1),(1,2),(2,1)")
    sql("INSERT INTO nla_codes VALUES (1,2,8),(2,1,9)")
    val query = "SELECT f.item,f.rev,c.code FROM nla_parts f LEFT JOIN `default`.`nla_codes` c " +
      "ON f.item=c.item AND f.rev=c.rev"
    sql(s"CREATE MATERIALIZED VIEW nla_join REFRESH POLICY INCREMENTAL STRICT AS $query")
    val before = mvDataVersion("nla_join")
    sql("INSERT INTO nla_codes VALUES (1,1,7)")
    refreshMv("nla_join")
    assertMvCorrect("nla_join", query)
    spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", before + 1)
      .load(mvDataLocation("nla_join"))
      .where("item <> 1 OR rev <> 1")
      .count() shouldBe 0L
  }

  it("keeps the previous owner when a single equality reads a joined lookup") {
    sql("CREATE TABLE nla_buckets (code STRING) USING DELTA")
    sql("CREATE TABLE nla_links (item INT) USING DELTA")
    sql("CREATE TABLE nla_tags (item INT, tag STRING) USING DELTA")
    sql("INSERT INTO nla_buckets VALUES (NULL),('next')")
    sql("INSERT INTO nla_links VALUES (1)")
    val body = """SELECT b.code,r.item FROM nla_buckets b LEFT JOIN (
                 |  SELECT l.item,t.tag FROM nla_links l LEFT JOIN nla_tags t ON l.item=t.item
                 |) r ON b.code <=> r.tag""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW nla_items REFRESH POLICY INCREMENTAL STRICT AS $body")
    sql("INSERT INTO nla_tags VALUES (1,'next')")
    refreshMv("nla_items")
    assertMvCorrect("nla_items", body)
  }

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
          |SELECT id, CASE WHEN id = 81 THEN CAST(X'318032' AS STRING)
          |                WHEN id = 82 THEN CAST(X'31EFBFBD32' AS STRING)
          |                WHEN id = 83 THEN CAST(X'318132' AS STRING)
          |                WHEN id % 19 <> 0 THEN CAST(id AS STRING) END AS sku FROM range(24000)""".stripMargin)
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

    // Three different keys collapse onto the same JVM string. Only the
    // byte-identical key may match when the group is repaired.
    sql("INSERT INTO shipment_assignments VALUES (6, 1)")
    sql("INSERT INTO shipment_labels SELECT CAST(X'318032' AS STRING), 'bytes'")
    refreshMv("shipment_summary")
    assertMvCorrect("shipment_summary", query)
    sql("SELECT label FROM shipment_summary WHERE id = 81").head().getString(0) shouldBe "bytes"
    sql("SELECT count(label) FROM shipment_summary WHERE id IN (82, 83)").head().getLong(0) shouldBe 0L
    boundedProbes shouldBe 2

    sql("INSERT INTO shipment_assignments VALUES (5, 1)")
    sql("INSERT INTO shipment_labels SELECT REPEAT('🙂', 80), 'wide'")
    sql("INSERT INTO shipment_facts SELECT 24000L, REPEAT('🙂', 80)")
    refreshMv("shipment_summary")
    assertMvCorrect("shipment_summary", query)
    boundedProbes shouldBe 2
  }

  it("probes a shared fact attribute once for overlapping signed changes from different tables") {
    sql("CREATE TABLE payload (id INT, k STRING) USING DELTA")
    sql("CREATE TABLE history_a (first_key STRING, label STRING) USING DELTA")
    sql("CREATE TABLE history_b (other_key STRING, label STRING) USING DELTA")
    sql("CREATE TABLE history_labels (label STRING, code INT) USING DELTA")
    sql("INSERT INTO history_labels VALUES ('new', 1), ('new', 2)")
    sql("INSERT INTO payload VALUES (1, 'a'), (1, 'a'), (1, 'b'), (2, 'c'), (3, NULL), (NULL, 'b')")
    sql("INSERT INTO history_a VALUES ('a', 'gone'), ('b', 'before')")
    sql("INSERT INTO history_b VALUES ('c', 'old')")
    val query = """SELECT p.id, p.k, a.label AS first_label, b.label AS second_label, l.code
                  |FROM payload p
                  |LEFT JOIN history_a a ON p.k = a.first_key
                  |LEFT JOIN history_b b ON b.other_key = p.k
                  |LEFT JOIN history_labels l ON l.label = a.label""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW joined_payload REFRESH POLICY INCREMENTAL STRICT AS $query")
    sql("DELETE FROM history_a WHERE first_key = 'a'")
    sql("INSERT INTO history_a VALUES ('b', 'new'), ('b', 'new'), (NULL, 'no')")
    sql("UPDATE history_b SET other_key = 'b' WHERE other_key = 'c'")
    sql("INSERT INTO history_b VALUES ('b', 'another'), (NULL, 'no')")
    refreshMv("joined_payload")
    assertMvCorrect("joined_payload", query)
    sql("SHOW OPENIVM REFRESH PROFILE").collect().count { row =>
      row.getAs[String]("view_name").endsWith("joined_payload") &&
      row.getAs[String]("step_name") == "left_join_shared_semijoin"
    } shouldBe 1
  }
}
