package org.openivm.spark.commands

import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** The shape of an SF100 refresh that ran for hours: a fact INNER JOINed with a
  * deduplicated registry, whose account owns the repair key, then LEFT JOINs on
  * low-cardinality keys, directly and through another lookup's column.
  */
class LeftJoinKeyedRepairGuardCdfSpec extends IvmParitySpecBase("left-join-keyed-repair-guard") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.openivm.profile.refresh"                     -> "true",
    "spark.sql.shuffle.partitions"                      -> "4",
    LeftJoinAffectedKeys.EnabledKey                     -> "true",
    NestedLeftJoinAffectedKeys.PhysicalKeysEnabled      -> "true",
    NestedLeftJoinAffectedKeys.BoundedLookupKeysEnabled -> "true"
  )
  override protected def keepCompiledProgram: Boolean = true

  private val policy  = "REFRESH POLICY INCREMENTAL STRICT"
  private val sources = Seq("visit", "registry", "owner", "platform", "plan", "tier")
  // Expose the repeated account key first. With a computed native key the first
  // projected visit would otherwise make every repair group a singleton.
  private val query =
    """WITH base AS (
      |  SELECT v.seen, r.account, r.path, COALESCE(o.platform, 'N/A') AS platform, o.owner
      |  FROM visit_rows v
      |  INNER JOIN (SELECT reg, account, path FROM registry_rows WHERE rn = 1) r ON v.reg = r.reg
      |  LEFT JOIN owner_rows o ON r.path = o.path)
      |SELECT b.account, b.seen, b.path, b.owner, COALESCE(pf.platform_key, 1) AS platform_key,
      |  COALESCE(t.tier_key, 1) AS tier_key
      |FROM base b
      |LEFT JOIN platform_rows pf ON b.platform = pf.platform
      |LEFT JOIN plan_rows p ON b.account = p.account
      |LEFT JOIN tier_rows t ON COALESCE(p.tier, 'none') = t.tier""".stripMargin

  private def check(): Unit = {
    (sources.map(_ + "_rows") ++ Seq("account_visits", "account_visits_copy")).foreach(refreshMv)
    assertMvCorrect("account_visits", query)
    assertMvCorrect("account_visits_copy", query)
  }

  /** Profile steps of the latest refresh of the view. */
  private def lastRefresh(): Seq[(String, String)] = {
    val rows = sql("SHOW OPENIVM REFRESH PROFILE")
      .where("view_name LIKE '%account_visits'")
      .select("refresh_id", "profile_timestamp", "step_order", "step_name", "detail")
      .collect()
    val latest = rows.maxBy(_.getTimestamp(1).getTime).getString(0)
    rows.filter(_.getString(0) == latest).sortBy(_.getInt(2)).map(r => r.getString(3) -> r.getString(4)).toSeq
  }

  private def guard(steps: Seq[(String, String)]): Map[String, String] = {
    val details = steps.collect { case (LeftJoinKeyedRepairGuard.StepName, detail) => detail }
    withClue(steps.map(_._1).mkString(" ")) { details should have size 1 }
    details.head.split(';').map(_.split("=", 2)).map(kv => kv(0) -> kv(1)).toMap
  }

  it("replaces selective key groups and falls back when the measured groups do not bound the MERGE") {
    sql("CREATE TABLE visit_src(reg BIGINT, seen STRING) USING DELTA")
    sql("CREATE TABLE registry_src(reg BIGINT, account BIGINT, path STRING, rn INT) USING DELTA")
    sql("CREATE TABLE owner_src(path STRING, platform STRING, owner STRING) USING DELTA")
    sql("CREATE TABLE platform_src(platform STRING, platform_key INT) USING DELTA")
    sql("CREATE TABLE plan_src(account BIGINT, tier STRING) USING DELTA")
    sql("CREATE TABLE tier_src(tier STRING, tier_key INT) USING DELTA")
    // 300 accounts of ten visits each, and one account that owns a quarter of the view.
    sql("INSERT INTO visit_src SELECT id % 600 + 1, concat('s', id) FROM range(3000)")
    sql("INSERT INTO visit_src SELECT 1000, concat('h', id) FROM range(1100)")
    sql("INSERT INTO visit_src VALUES (7777, 'unregistered'), (NULL, 'none')")
    sql("INSERT INTO registry_src SELECT id, id % 300, concat('p', id), 1 FROM range(1, 601)")
    sql("INSERT INTO registry_src SELECT id, 9999, 'old', 2 FROM range(1, 51)")
    sql("INSERT INTO registry_src VALUES (1000, 5000, 'hot', 1), (1001, NULL, 'p1001', 1)")
    sql(
      "INSERT INTO owner_src SELECT concat('p', id), " +
        "CASE id % 3 WHEN 0 THEN 'web' WHEN 1 THEN 'app' END, concat('o', id % 7) FROM range(1, 601)"
    )
    sql("INSERT INTO owner_src VALUES ('hot', 'kiosk', 'big'), (NULL, 'web', 'nobody')")
    sql("INSERT INTO platform_src VALUES ('web', 2), ('app', 3), ('kiosk', 4)")
    sql("INSERT INTO plan_src SELECT id, CASE WHEN id % 10 = 0 THEN 'gold' END FROM range(300)")
    sql("INSERT INTO plan_src VALUES (5000, 'vip'), (NULL, 'lost')")
    sql("INSERT INTO tier_src VALUES ('gold', 2), ('none', 3), ('vip', 4), ('silver', 5)")
    for (name <- sources) sql(s"CREATE MATERIALIZED VIEW ${name}_rows $policy AS SELECT * FROM ${name}_src")
    sql(s"CREATE MATERIALIZED VIEW account_visits $policy AS $query")
    sql(s"CREATE MATERIALIZED VIEW account_visits_copy $policy AS SELECT * FROM account_visits")
    spark.table("account_visits").count() shouldBe 4100L

    // Several lookups, the registry and the fact change, each for a few accounts.
    sql("UPDATE owner_src SET owner = 'changed', platform = 'web' WHERE path = 'p7'")
    sql("UPDATE plan_src SET tier = 'silver' WHERE account = 12")
    sql("UPDATE registry_src SET account = 21 WHERE reg = 20")
    sql("INSERT INTO tier_src VALUES ('bronze', 6)")
    sql("INSERT INTO visit_src VALUES (33, 'late'), (33, 'later')")
    check()
    val selective = lastRefresh()
    val bounded   = guard(selective)
    withClue(selective.mkString("\n")) {
      bounded("outcome") shouldBe "keyed"
      bounded("reason") shouldBe "bounded"
      bounded("base") shouldBe "4100"
      bounded("affected").toLong should (be >= 40L and be <= 100L)
      bounded("largest").toLong should be <= 11L
      selective.map(_._1) should contain("left_join_typed_keyed_replace")
      selective.map(_._1) should not contain "generate_refresh_sql.compile"
    }

    // One row of a low-cardinality lookup matches nine accounts in ten, while
    // other lookups and the registry change too.
    sql("UPDATE tier_src SET tier_key = 30 WHERE tier = 'none'")
    sql("UPDATE platform_src SET platform_key = 20 WHERE platform = 'web'")
    sql("UPDATE registry_src SET account = 41 WHERE reg = 40")
    sql("UPDATE owner_src SET owner = 'moved' WHERE path = 'p9'")
    sql("INSERT INTO visit_src VALUES (50, 'again')")
    check()
    val wide     = lastRefresh()
    val fraction = guard(wide)
    withClue(wide.mkString("\n")) {
      fraction("outcome") shouldBe "fallback"
      fraction("reason") shouldBe "affected_fraction"
      fraction("affected").toLong should be > 2050L
      wide.map(_._1) should not contain "left_join_typed_keyed_replace"
      wide.map(_._1) should contain("generate_refresh_sql.compile")
    }

    // A lookup row reaches a single account, but that account owns 1100 rows:
    // replacing it would compare more than a million pairs of its rows.
    sql("UPDATE platform_src SET platform_key = 40 WHERE platform = 'kiosk'")
    sql("UPDATE owner_src SET owner = 'other' WHERE path = 'p11'")
    sql("INSERT INTO registry_src VALUES (601, 77, 'p601', 1)")
    sql("INSERT INTO visit_src VALUES (601, 'new')")
    check()
    val skewed = lastRefresh()
    val pairs  = guard(skewed)
    withClue(skewed.mkString("\n")) {
      pairs("outcome") shouldBe "fallback"
      pairs("reason") shouldBe "pair_work"
      pairs("largest") shouldBe "1100"
      pairs("affected").toLong should be < 2050L
      skewed.map(_._1) should not contain "left_join_typed_keyed_replace"
      skewed.map(_._1) should contain("generate_refresh_sql.compile")
    }

    // The keyed replacement resumes on the state the compiled program left.
    sql("UPDATE plan_src SET tier = 'gold' WHERE account = 15")
    sql("DELETE FROM registry_src WHERE reg = 22")
    sql("DELETE FROM visit_src WHERE seen = 'late'")
    sql("UPDATE owner_src SET platform = NULL WHERE path = 'p3'")
    check()
    val resumed = lastRefresh()
    withClue(resumed.mkString("\n")) {
      guard(resumed)("outcome") shouldBe "keyed"
      resumed.map(_._1) should contain("left_join_typed_keyed_replace")
    }
  }
}
