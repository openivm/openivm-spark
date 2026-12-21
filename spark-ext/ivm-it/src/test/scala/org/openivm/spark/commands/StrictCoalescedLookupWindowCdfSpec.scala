package org.openivm.spark.commands

import org.openivm.spark.common.{FeatureGate, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class StrictCoalescedLookupWindowCdfSpec extends IvmParitySpecBase("strict-coalesced-lookup") with CdfMode {
  override protected def extraSparkConf: Map[String, String] =
    Map(FeatureGate.ProfileRefreshKey -> "true", FeatureGate.StateSyncAsyncEnabledKey -> "false")
  private val hash = "0123456789abcdef0123456789abcdef"
  private val strict =
    s"TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash') REFRESH POLICY INCREMENTAL STRICT"
  private val inputs =
    Seq(
      "events",
      "eligible",
      "household",
      "version_latest",
      "tier_dim",
      "version_dim",
      "profile",
      "pref_dim",
      "policy",
      "channel"
    )

  private def branch(p: String, mode: String, day: String): String =
    s"""SELECT isf.erk, isf.obs_time, isf.ingest_time, isf.akey
       |FROM ${p}_events AS isf INNER JOIN ${p}_eligible AS ei ON isf.erk = ei.erk
       |WHERE ei.mode = '$mode'
       |  AND $day >= TRY_CAST('2024-01-31' AS DATE) + INTERVAL '-27' DAY
       |  AND $day <= TRY_CAST('2024-01-31' AS DATE)""".stripMargin

  // The latest assessment per engagement, then lookups keyed through COALESCE over earlier nullable lookups.
  private def query(p: String): String =
    s"""SELECT lis.erk, lis.akey,
       |  COALESCE(dc.hh_key, 1) AS hh_key, COALESCE(ei.units, 0.0) AS units,
       |  COALESCE(die.tier_key, 1) AS tier_key, COALESCE(dv.version_key, 1) AS version_key,
       |  COALESCE(dos.pref_key, 1) AS pref_key, mh.cpath, COALESCE(mh.cap, 0) AS cap,
       |  llc.policy_type, ms.store,
       |  TRY_CAST(CASE WHEN ms.store IN ('ready', 'notready') THEN 1 ELSE 0 END AS BOOLEAN) AS is_evaluated
       |FROM (
       |  SELECT x.erk, x.akey FROM (
       |    SELECT csr.erk, csr.akey, ROW_NUMBER() OVER (
       |      PARTITION BY csr.erk ORDER BY COALESCE(csr.obs_time, csr.ingest_time) DESC, csr.akey DESC) AS rn
       |    FROM (
       |      ${branch(p, "observed", "isf.event_date")}
       |      UNION ALL
       |      ${branch(p, "reported", "CAST(isf.obs_time AS DATE)")}
       |    ) AS csr
       |  ) AS x WHERE x.rn = 1
       |) AS lis
       |INNER JOIN ${p}_eligible AS ei ON lis.erk = ei.erk
       |LEFT JOIN ${p}_household AS dc ON COALESCE(ei.hh_id, -2147483648) = dc.hh_id
       |LEFT JOIN ${p}_version_latest AS iv ON ei.path = iv.path_norm
       |LEFT JOIN ${p}_tier_dim AS die ON COALESCE(iv.tier, 'UNKNOWN') = die.tier
       |LEFT JOIN ${p}_version_dim AS dv ON COALESCE(iv.version, 'UNKNOWN') = dv.version
       |LEFT JOIN ${p}_profile AS mh ON ei.cpath = mh.cpath
       |LEFT JOIN ${p}_pref_dim AS dos
       |  ON COALESCE(mh.ptype, 'unknown') = dos.ptype AND COALESCE(mh.psku, 'Unknown') = dos.psku
       |LEFT JOIN ${p}_policy AS llc ON ei.cpath = llc.cpath_norm
       |LEFT JOIN ${p}_channel AS ms ON lis.akey = ms.akey""".stripMargin

  private def refreshDim(p: String, names: Seq[String]): org.apache.spark.sql.Row = {
    names.foreach(n => refreshMv(s"${p}_$n"))
    sql(s"REFRESH MATERIALIZED VIEW ${p}_dim EXPECT QUERY HASH '$hash' IF EXISTS").head()
  }

  /** Refresh incrementally, compare the view and its signed CDF, and return its profile steps. */
  private def refresh(p: String, query: String, names: Seq[String] = inputs): Map[String, String] = {
    val view  = s"${p}_dim"
    val start = mvDataVersion(view)
    val row   = refreshDim(p, names)
    row.getAs[String]("outcome") shouldBe "incremental_executed"
    row.getAs[String]("reason") shouldBe "window_partition_keys"
    assertMvCorrect(view, query)
    val path     = mvDataLocation(view)
    val previous = spark.read.format("delta").option("versionAsOf", start).load(path)
    val current  = spark.read.format("delta").load(path)
    if (mvDataVersion(view) > start) {
      val feed =
        spark.read.format("delta").option("readChangeFeed", "true").option("startingVersion", start + 1).load(path)
      def images(kinds: String) = feed.where(s"_change_type IN ($kinds)").selectExpr(current.columns.toSeq: _*)
      val added                 = previous.union(images("'insert','update_postimage'"))
      val removed               = current.union(images("'delete','update_preimage'"))
      added.exceptAll(removed).count() shouldBe 0L
      removed.exceptAll(added).count() shouldBe 0L
    } else {
      previous.exceptAll(current).count() shouldBe 0L
      current.exceptAll(previous).count() shouldBe 0L
    }
    RefreshProfileCatalog
      .scanAll(spark)
      .filter(_.refreshId == row.getAs[String]("refresh_id"))
      .map(s => s.stepName -> s.detail)
      .toMap
  }

  private def time(seconds: String) = s"timestamp_seconds(1706000000 + $seconds)"

  private def setup(p: String): String = {
    sql(
      s"CREATE TABLE ${p}_events_raw (erk INT, obs_time TIMESTAMP, ingest_time TIMESTAMP, akey INT, " +
        "event_date DATE) USING DELTA"
    )
    sql(
      s"CREATE TABLE ${p}_eligible_raw (erk INT, mode STRING, hh_id INT, path STRING, cpath STRING, units DOUBLE) " +
        "USING DELTA"
    )
    sql(s"CREATE TABLE ${p}_household_raw (hh_id INT, hh_key INT) USING DELTA")
    sql(s"CREATE TABLE ${p}_version_latest_raw (path_norm STRING, tier STRING, version STRING) USING DELTA")
    sql(s"CREATE TABLE ${p}_tier_dim_raw (tier STRING, tier_key INT) USING DELTA")
    sql(s"CREATE TABLE ${p}_version_dim_raw (version STRING, version_key INT) USING DELTA")
    sql(s"CREATE TABLE ${p}_profile_raw (cpath STRING, ptype STRING, psku STRING, cap INT) USING DELTA")
    sql(s"CREATE TABLE ${p}_pref_dim_raw (ptype STRING, psku STRING, pref_key INT) USING DELTA")
    sql(s"CREATE TABLE ${p}_policy_raw (cpath_norm STRING, policy_type STRING) USING DELTA")
    sql(s"CREATE TABLE ${p}_channel_raw (akey INT, store STRING) USING DELTA")
    // Three events per engagement; some lack an observation time or fall outside the 28-day window.
    sql(
      s"""INSERT INTO ${p}_events_raw SELECT id % 20,
         | CASE WHEN id % 7 = 0 THEN NULL ELSE ${time("id * 3600")} END, ${time("id * 3600 + 60")},
         | id, DATE '2024-01-31' - CAST(id % 35 AS INT) FROM range(60)""".stripMargin
    )
    sql(
      s"""INSERT INTO ${p}_eligible_raw SELECT id, CASE WHEN id % 2 = 0 THEN 'observed' ELSE 'reported' END,
         | CASE WHEN id % 5 = 0 THEN NULL ELSE CAST(id % 4 AS INT) END, concat('p', id % 6), concat('c', id % 4),
         | CAST(id AS DOUBLE) FROM range(20)""".stripMargin
    )
    sql(s"INSERT INTO ${p}_household_raw SELECT id, id + 100 FROM range(3)")
    sql(s"""INSERT INTO ${p}_version_latest_raw VALUES ('p0', 'T0', 'V0'), ('p1', 'T1', 'V1'), ('p2', NULL, 'V0'),
           | ('p3', 'T2', NULL), ('p4', 'T1', 'V1')""".stripMargin)
    sql(s"INSERT INTO ${p}_tier_dim_raw VALUES ('T0', 10), ('T1', 11), ('T2', 12), ('UNKNOWN', 19)")
    sql(s"INSERT INTO ${p}_version_dim_raw VALUES ('V0', 20), ('V1', 21), ('UNKNOWN', 29)")
    sql(s"""INSERT INTO ${p}_profile_raw VALUES ('c0', 'pa', 's1', 5), ('c1', 'pb', NULL, 6),
           | ('c2', NULL, 's2', 7)""".stripMargin)
    sql(s"""INSERT INTO ${p}_pref_dim_raw VALUES ('pa', 's1', 30), ('pb', 'Unknown', 31), ('unknown', 's2', 32),
           | ('unknown', 'Unknown', 39)""".stripMargin)
    sql(s"INSERT INTO ${p}_policy_raw VALUES ('c0', 'gold'), ('c1', 'silver')")
    sql(s"""INSERT INTO ${p}_channel_raw SELECT id, CASE id % 3 WHEN 0 THEN 'ready' WHEN 1 THEN 'notready'
           | ELSE 'off' END FROM range(0, 60, 2)""".stripMargin)
    inputs.foreach { n =>
      val columns = spark.table(s"${p}_${n}_raw").columns.mkString(", ")
      sql(s"CREATE MATERIALIZED VIEW ${p}_$n AS SELECT $columns FROM ${p}_${n}_raw")
    }
    val q = query(p)
    sql(s"CREATE MATERIALIZED VIEW ${p}_dim $strict AS $q")
    q
  }

  it("refreshes the latest assessment through COALESCE-keyed lookups of nullable lookups") {
    val p = "scol"
    val q = setup(p)

    // Lookups reached only through COALESCE over an earlier nullable lookup, including a two-key preference.
    sql(s"UPDATE ${p}_tier_dim_raw SET tier_key = 13 WHERE tier = 'T1'")
    sql(s"UPDATE ${p}_version_dim_raw SET version_key = 22 WHERE version = 'V0'")
    sql(s"UPDATE ${p}_pref_dim_raw SET pref_key = 33 WHERE ptype = 'pa' AND psku = 's1'")
    refresh(p, q)

    // The nullable lookups themselves change: a version disappears, a tier becomes NULL, a preference type
    // becomes NULL, and a household appears.
    sql(s"DELETE FROM ${p}_version_latest_raw WHERE path_norm = 'p1'")
    sql(s"UPDATE ${p}_version_latest_raw SET tier = NULL WHERE path_norm = 'p0'")
    sql(s"INSERT INTO ${p}_version_latest_raw VALUES ('p5', 'T2', 'V1')")
    sql(s"UPDATE ${p}_profile_raw SET ptype = NULL WHERE cpath = 'c0'")
    sql(s"INSERT INTO ${p}_profile_raw VALUES ('c3', 'pb', 'Unknown', 8)")
    sql(s"INSERT INTO ${p}_household_raw VALUES (3, 103)")
    refresh(p, q)

    // Winners shift: a newer assessment, an older one, a mode change and a channel change.
    sql(s"INSERT INTO ${p}_events_raw VALUES (3, ${time("400000")}, ${time("400000")}, 900, DATE '2024-01-30')")
    sql(s"INSERT INTO ${p}_events_raw VALUES (5, ${time("10")}, ${time("10")}, 901, DATE '2024-01-20')")
    sql(s"UPDATE ${p}_eligible_raw SET mode = 'reported' WHERE erk = 4")
    sql(s"UPDATE ${p}_channel_raw SET store = 'ready' WHERE akey = 4")
    sql(s"DELETE FROM ${p}_events_raw WHERE erk = 6 AND akey = 46")
    refresh(p, q)

    // A lookup and a dimension change in the same refresh.
    sql(s"UPDATE ${p}_version_latest_raw SET tier = 'T0' WHERE path_norm = 'p0'")
    sql(s"UPDATE ${p}_tier_dim_raw SET tier_key = 14 WHERE tier = 'T0'")
    sql(s"UPDATE ${p}_policy_raw SET policy_type = 'bronze' WHERE cpath_norm = 'c1'")
    refresh(p, q)
  }

  it("refreshes when the changed lookup key is the value a missing lookup row evaluates to") {
    val p = "scolu"
    val q = setup(p)
    // Every engagement without a version row or tier maps to this key.
    sql(s"UPDATE ${p}_tier_dim_raw SET tier_key = 18 WHERE tier = 'UNKNOWN'")
    refresh(p, q)
  }

  private val nullInputs = Seq("events", "eligible", "cohort", "tier_dim")

  // The latest event per engagement, then a lookup on an ordinary and a null-safe key.
  private def nullSetup(p: String): String = {
    sql(s"CREATE TABLE ${p}_events_raw (erk INT, ingest_time TIMESTAMP, akey INT) USING DELTA")
    sql(s"CREATE TABLE ${p}_eligible_raw (erk INT, path STRING, cpath STRING) USING DELTA")
    sql(s"CREATE TABLE ${p}_cohort_raw (path_norm STRING, cpath STRING, tier STRING) USING DELTA")
    sql(s"CREATE TABLE ${p}_tier_dim_raw (tier STRING, tier_key INT) USING DELTA")
    sql(s"INSERT INTO ${p}_events_raw SELECT id % 12, ${time("id * 60")}, id FROM range(36)")
    sql(
      s"""INSERT INTO ${p}_eligible_raw SELECT id, CASE WHEN id % 4 = 0 THEN NULL ELSE concat('p', id % 3) END,
         | CASE WHEN id % 5 = 0 THEN NULL ELSE concat('c', id % 2) END FROM range(12)""".stripMargin
    )
    // A NULL path never matches, not even a NULL lookup path; a NULL cpath matches a NULL lookup cpath.
    sql(s"""INSERT INTO ${p}_cohort_raw VALUES ('p1', NULL, 'T1'), ('p1', 'c1', NULL), ('p2', 'c0', 'T2'),
           | ('p2', 'c1', 'T1'), ('p0', 'c1', 'T0'), ('p0', 'c0', 'T1'), (NULL, NULL, 'T0'),
           | (NULL, 'c0', 'T0')""".stripMargin)
    sql(s"INSERT INTO ${p}_tier_dim_raw VALUES ('T0', 10), ('T1', 11), ('T2', 12), ('UNKNOWN', 19)")
    nullInputs.foreach { n =>
      val columns = spark.table(s"${p}_${n}_raw").columns.mkString(", ")
      sql(s"CREATE MATERIALIZED VIEW ${p}_$n AS SELECT $columns FROM ${p}_${n}_raw")
    }
    val q =
      s"""SELECT lis.erk, lis.akey, ei.path, ei.cpath, COALESCE(iv.tier, 'UNKNOWN') AS tier,
         |  COALESCE(die.tier_key, 1) AS tier_key
         |FROM (
         |  SELECT x.erk, x.akey FROM (
         |    SELECT e.erk, e.akey,
         |      ROW_NUMBER() OVER (PARTITION BY e.erk ORDER BY e.ingest_time DESC, e.akey DESC) AS rn
         |    FROM ${p}_events AS e
         |  ) AS x WHERE x.rn = 1
         |) AS lis
         |INNER JOIN ${p}_eligible AS ei ON lis.erk = ei.erk
         |LEFT JOIN ${p}_cohort AS iv ON ei.path = iv.path_norm AND ei.cpath IS NOT DISTINCT FROM iv.cpath
         |LEFT JOIN ${p}_tier_dim AS die ON COALESCE(iv.tier, 'UNKNOWN') = die.tier""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW ${p}_dim $strict AS $q")
    q
  }

  it("reads the owners without a lookup row through NULL ordinary and null-safe keys") {
    val p = "scnul"
    val q = nullSetup(p)
    // Without a cohort row: NULL paths (0, 4, 8, one beside a NULL lookup path) and an unmatched NULL
    // cpath (5). With one: a NULL tier (1, 7). A NULL cpath that matches through IS NOT DISTINCT FROM
    // (10) and every other match keep their tier.
    def owners = spark.table(s"${p}_dim").where("tier = 'UNKNOWN'").select("erk").collect().map(_.getInt(0)).toSet
    owners shouldBe Set(0, 1, 4, 5, 7, 8)
    sql(s"UPDATE ${p}_tier_dim_raw SET tier_key = 18 WHERE tier = 'UNKNOWN'")
    val steps = refresh(p, q, nullInputs)
    steps.get("window_execution_scope").getOrElse("") should endWith(";selected_rows=6")
    steps.get("window_lookup_net") shouldBe Some(s"ranked=default.${p}_events;netted=default.${p}_tier_dim")

    // Ownership moves through NULL keys while the default changes again: 5 gains a NULL-cpath row,
    // 10 loses one and 3's path becomes NULL.
    sql(s"INSERT INTO ${p}_cohort_raw VALUES ('p2', NULL, 'T2')")
    sql(s"DELETE FROM ${p}_cohort_raw WHERE path_norm = 'p1' AND cpath IS NULL")
    sql(s"UPDATE ${p}_eligible_raw SET path = NULL WHERE erk = 3")
    sql(s"UPDATE ${p}_tier_dim_raw SET tier_key = 17 WHERE tier = 'UNKNOWN'")
    refresh(p, q, nullInputs)
    owners shouldBe Set(0, 1, 3, 4, 7, 8, 10)

    // Duplicate lookup rows, including a second NULL key, while the default is removed and restored.
    sql(s"INSERT INTO ${p}_cohort_raw VALUES ('p0', 'c1', 'T0'), (NULL, NULL, 'T0')")
    sql(s"DELETE FROM ${p}_tier_dim_raw WHERE tier = 'UNKNOWN'")
    refresh(p, q, nullInputs)
    sql(s"INSERT INTO ${p}_tier_dim_raw VALUES ('UNKNOWN', 16)")
    refresh(p, q, nullInputs)
  }
}
