package org.openivm.spark.commands

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{FeatureGate, MvCatalog, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.time.{Instant, ZoneOffset}

/** An update of only columns a view does not read changes none of its rows: the before and after images of each
  * updated row cancel on the columns the view reads, so its refresh rewrites none of the view rows they reach (#544).
  * A refresh's rewrite is the rows it deletes and inserts in the view's data table, read from its change data feed.
  */
class CancelledImagesCdfSpec extends IvmParitySpecBase("cancelled-images") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey        -> "true",
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    "spark.sql.session.timeZone"         -> "UTC"
  )

  private val Ids      = 200
  private val Versions = 10L
  private val Feed     = "TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')"
  private val T0       = Instant.parse("2026-03-10T10:30:00Z")

  /** A fact of `Ids` entities `e<n>` with `Versions` versions each. */
  private def fact(prefix: String): Unit =
    spark.sql(
      s"CREATE TABLE ${prefix}_f USING DELTA $Feed AS SELECT CONCAT('e', id % $Ids) AS id, id DIV $Ids AS version, " +
        s"CONCAT('e', id % $Ids, ':', id DIV $Ids) AS iv, TIMESTAMP_SECONDS(1772323200 + id) AS seen_at, " +
        s"MD5(CAST(id AS STRING)) AS payload FROM range(${Ids * Versions})"
    )

  /** A table keying every entity but the last, observed at a time no view reads. */
  private def dimension(table: String, keyed: Boolean = true): Unit = {
    val key = if (keyed) "MD5(CONCAT('e', id)) AS k, " else ""
    spark.sql(
      s"CREATE TABLE $table USING DELTA $Feed AS SELECT ${key}CONCAT('e', id) AS id, " +
        s"TIMESTAMP '2026-03-01 00:00:00' AS observed_at FROM range(${Ids - 1})"
    )
  }

  /** The newest row of each entity version with its key, as #544's view deduplicates a fact and looks up a key. */
  private def windowed(prefix: String, keys: String): String =
    s"WITH s AS (SELECT *, ROW_NUMBER() OVER (PARTITION BY iv ORDER BY seen_at DESC, STRUCT(*)) AS rn " +
      s"FROM ${prefix}_f), dk AS (SELECT k, id FROM $keys WHERE k <> '-1') SELECT s.id, s.version, s.iv, " +
      "s.payload, COALESCE(dk.k, '-1') AS k FROM s LEFT JOIN dk ON s.id = dk.id WHERE s.rn = 1"

  /** Observes the first `observed` entities again and adds the last one; `key` sets the key of each. */
  private def observe(table: String, observed: Int, key: String = "MD5(CONCAT('e', id))"): Unit =
    spark.sql(
      s"MERGE INTO $table t USING (SELECT $key AS k, CONCAT('e', id) AS id, TIMESTAMP '2026-03-02 00:00:00' AS " +
        s"observed_at FROM range($observed) UNION ALL SELECT MD5('e${Ids - 1}'), 'e${Ids - 1}', " +
        "TIMESTAMP '2026-03-02 00:00:00') s ON t.id = s.id WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN " +
        "INSERT *"
    )

  private def create(view: String, query: String, expected: Option[String] = None): Unit = {
    spark.sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $query").collect()
    assertMvCorrect(view, expected.getOrElse(query))
  }

  /** The rows `refresh` deletes and inserts in `view`'s data table. */
  private def rewritten(view: String)(refresh: => Unit): (Long, Long) = {
    val location = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get.location
    def version  = DeltaLog.forTable(spark, new Path(location)).update().version
    val before   = version
    refresh
    val after = version
    if (after == before) (0L, 0L)
    else {
      val kinds = spark.read
        .format("delta")
        .option("readChangeFeed", "true")
        .option("startingVersion", before + 1L)
        .option("endingVersion", after)
        .load(location)
        .groupBy("_change_type")
        .count()
        .collect()
        .map(row => row.getString(0) -> row.getLong(1))
        .toMap
      def rows(types: String*): Long = types.map(kinds.getOrElse(_, 0L)).sum
      (rows("delete", "update_preimage"), rows("insert", "update_postimage"))
    }
  }

  private def profiled(view: String, step: String): Seq[String] =
    RefreshProfileCatalog.scanAll(spark).filter(r => r.viewName.endsWith(view) && r.stepName == step).map(_.detail)

  it("rewrites only the rows of a new key when a dimension also updates a column the view does not read") {
    fact("cimg1")
    dimension("cimg1_d")
    val query = windowed("cimg1", "cimg1_d")
    create("cimg1_v", query)
    observe("cimg1_d", 20)
    rewritten("cimg1_v")(refreshMv("cimg1_v")) shouldBe ((Versions, Versions))
    assertMvCorrect("cimg1_v", query)
  }

  it("rewrites only the rows of a new key when a dimension view rewrites rows a view does not read") {
    fact("cimg2")
    dimension("cimg2_src", keyed = false)
    create("cimg2_d", "SELECT MD5(id) AS k, id, observed_at FROM cimg2_src")
    val query = windowed("cimg2", "cimg2_d")
    create("cimg2_v", query)
    spark.sql(
      "MERGE INTO cimg2_src t USING (SELECT CONCAT('e', id) AS id, TIMESTAMP '2026-03-02 00:00:00' AS observed_at " +
        s"FROM range(20) UNION ALL SELECT 'e${Ids - 1}', TIMESTAMP '2026-03-02 00:00:00') s ON t.id = s.id " +
        "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *"
    )
    refreshMv("cimg2_d")
    rewritten("cimg2_v")(refreshMv("cimg2_v")) shouldBe ((Versions, Versions))
    assertMvCorrect("cimg2_v", query)
  }

  it("regroups only a new key when a dimension view rewrites rows a grouped reader does not read") {
    dimension("cimg3_src", keyed = false)
    create("cimg3_d", "SELECT MD5(id) AS k, id, observed_at FROM cimg3_src")
    val query = "SELECT k, MAX(id) AS id FROM cimg3_d GROUP BY k"
    create("cimg3_g", query)
    spark.sql(
      "MERGE INTO cimg3_src t USING (SELECT CONCAT('e', id) AS id, TIMESTAMP '2026-03-02 00:00:00' AS observed_at " +
        s"FROM range(20) UNION ALL SELECT 'e${Ids - 1}', TIMESTAMP '2026-03-02 00:00:00') s ON t.id = s.id " +
        "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *"
    )
    refreshMv("cimg3_d")
    rewritten("cimg3_g")(refreshMv("cimg3_g")) shouldBe ((0L, 1L))
    assertMvCorrect("cimg3_g", query)
  }

  it("rewrites the rows of every key a dimension moves") {
    fact("cimg4")
    dimension("cimg4_d")
    val query = windowed("cimg4", "cimg4_d")
    create("cimg4_v", query)
    observe("cimg4_d", 20, "IF(id < 5, CONCAT('moved-', id), MD5(CONCAT('e', id)))")
    rewritten("cimg4_v")(refreshMv("cimg4_v")) shouldBe ((6 * Versions, 6 * Versions))
    assertMvCorrect("cimg4_v", query)
  }

  it("rewrites the rows of a key whose malformed bytes change to others a converted change row cannot tell apart") {
    fact("cimg5")
    dimension("cimg5_d")
    spark.sql("UPDATE cimg5_d SET k = CAST(X'FF' AS STRING) WHERE id = 'e0'")
    val query = windowed("cimg5", "cimg5_d")
    create("cimg5_v", query)
    spark.sql(
      "UPDATE cimg5_d SET k = CAST(X'FE' AS STRING), observed_at = TIMESTAMP '2026-03-02 00:00:00' WHERE id = 'e0'"
    )
    rewritten("cimg5_v")(refreshMv("cimg5_v")) shouldBe ((Versions, Versions))
    assertMvCorrect("cimg5_v", query)
  }

  it("nets a subscription lookup before nominating ranked owners at a mixed input cut") {
    fact("cimg7")
    dimension("cimg7_d")
    val view = "cimg7_v"
    val hash = "0123456789abcdef0123456789abcdef"
    def query(events: String, dimension: String): String =
      s"""WITH r AS (SELECT *, row_number() OVER (PARTITION BY id, version ORDER BY seen_at DESC, STRUCT(*)) AS rn
         | FROM $events), d AS (SELECT id, k FROM $dimension WHERE k <> '-1')
         | SELECT md5(concat(r.id, '-', cast(r.version AS STRING))) AS digest, r.id, r.version, r.payload, d.k
         | FROM r LEFT JOIN d ON r.id = d.id WHERE r.rn = 1""".stripMargin
    val body = query(
      "default.cimg7_f WITH ('changeFeedMode'='log','skipChangeCommits'='true')",
      "default.cimg7_d WITH ('changeFeedMode'='cdf')"
    )
    val expected = query("cimg7_f", "cimg7_d")
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
        s"REFRESH POLICY INCREMENTAL STRICT AS $body"
    )
    def outcome =
      sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head().getAs[String]("outcome")
    observe("cimg7_d", 20)
    sql("INSERT INTO cimg7_f VALUES ('new', 1, 'new:1', TIMESTAMP '2026-03-02 12:00:00', 'fresh')")
    val writes = rewritten(view)(refreshMv(view))
    assertMvCorrect(view, expected)
    profiled(view, "digest_key_repair") should have size 1
    writes shouldBe ((Versions, Versions + 1))
    profiled(view, "change_images_netted") shouldBe Seq("inputs=1")

    val before = mvDataVersion(view)
    sql("UPDATE cimg7_d SET observed_at = NULL")
    outcome shouldBe "cdf_net_zero_skip"
    mvDataVersion(view) shouldBe before
    outcome shouldBe "no_pending_deltas"

    sql(
      "INSERT INTO cimg7_f VALUES (NULL, 2, 'x', TIMESTAMP '2026-03-03', 'first'), " +
        "(NULL, 2, 'x', TIMESTAMP '2026-03-04', 'second')"
    )
    rewritten(view)(refreshMv(view)) shouldBe ((0L, 1L))
    assertMvCorrect(view, expected)
    profiled(view, "slice_append") should have size 1
    sql(
      "INSERT INTO cimg7_f VALUES (NULL, 2, 'x', TIMESTAMP '2026-03-05', 'third'), " +
        "('new', 3, 'n', TIMESTAMP '2026-03-05', 'fourth')"
    )
    rewritten(view)(refreshMv(view)) shouldBe ((1L, 2L))
    assertMvCorrect(view, expected)
    profiled(view, "slice_append") should have size 1

    sql("INSERT INTO cimg7_d SELECT * FROM cimg7_d WHERE id = 'e1'")
    sql("UPDATE cimg7_d SET k = '-1' WHERE id = 'e2'")
    sql("DELETE FROM cimg7_d WHERE id = 'e3'")
    refreshMv(view)
    assertMvCorrect(view, expected)
  }

  it("nets the lookup of a projected membership subscription without losing its filter") {
    fact("cimg8")
    dimension("cimg8_d")
    val view = "cimg8_v"
    def query(events: String, lookup: String): String =
      s"""SELECT f.id, CASE WHEN EXISTS (SELECT 1 FROM $lookup d WHERE d.id = f.id AND d.k <> '-1')
         | THEN 1 ELSE 0 END AS hit FROM $events f""".stripMargin
    val expected = """SELECT f.id, IF(d.id IS NULL, 0, 1) AS hit FROM cimg8_f f
                     |LEFT JOIN (SELECT DISTINCT id FROM cimg8_d WHERE k <> '-1') d ON f.id = d.id""".stripMargin
    create(
      view,
      query(
        "default.cimg8_f WITH ('changeFeedMode'='log','skipChangeCommits'='true')",
        "default.cimg8_d WITH ('changeFeedMode'='cdf')"
      ),
      Some(expected)
    )
    sql("UPDATE cimg8_d SET observed_at = NULL")
    refreshMv(view)
    profiled(view, "total_refresh").exists(_.contains("outcome=cdf_net_zero_skip")) shouldBe true
    sql("UPDATE cimg8_d SET k = '-1' WHERE id = 'e1'")
    refreshMv(view)
    profiled(view, "membership_key_repair") should have size 1
    assertMvCorrect(view, expected)
  }

  it("repairs no group of a calendar flag view when a dimension updates a column the view does not read") {
    spark.sql(
      s"CREATE TABLE cimg6_f USING DELTA $Feed AS SELECT id, CAST(id % 8 AS INT) AS k1, CAST(id % 9 AS INT) AS k2, " +
        "DATE_ADD(DATE '2026-03-01', CAST(id % 5 AS INT)) AS day, TIMESTAMP_SECONDS(1772323200 + id % 5 * 86400 + " +
        "id % 3600) AS seen_at, id % 500 AS cnt FROM range(6000)"
    )
    Seq(1 -> 8, 2 -> 9).foreach { case (d, size) =>
      spark.sql(
        s"CREATE TABLE cimg6_d$d USING DELTA $Feed AS SELECT /*+ REPARTITION(2) */ CAST(id AS INT) AS k$d, " +
          s"CONCAT('l$d-', id) AS label$d, 'unread' AS note$d FROM range($size)"
      )
    }
    val query = "WITH g AS (SELECT f.k1, f.k2, f.day, d1.label1, d2.label2, MAX(f.seen_at) AS last_seen, " +
      "SUM(f.cnt) AS total FROM cimg6_f f INNER JOIN cimg6_d1 d1 ON f.k1 = d1.k1 INNER JOIN cimg6_d2 d2 ON " +
      "f.k2 = d2.k2 GROUP BY f.k1, f.k2, f.day, d1.label1, d2.label2) SELECT *, " +
      "COALESCE(DATEDIFF(current_date(), TO_DATE(last_seen)) > 7, TRUE) AS is_stale FROM g"
    val frozen = query.replace("current_date()", s"DATE '${T0.atOffset(ZoneOffset.UTC).toLocalDate}'")
    EvaluationClock.withFixedClock(T0)(create("cimg6_v", query, Some(frozen)))
    val meta = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier("cimg6_v")).get
    ClockedCdf
      .prepare(spark, meta.querySql, spark.sql(meta.querySql).queryExecution.analyzed, meta.sourceTables, T0)
      .get
      .plan
      .reason shouldBe "calendar_flag_repair"
    spark.sql("UPDATE cimg6_d1 SET note1 = 'observed' WHERE k1 < 4")
    rewritten("cimg6_v")(EvaluationClock.withFixedClock(T0)(refreshMv("cimg6_v"))) shouldBe ((0L, 0L))
    assertMvCorrect("cimg6_v", frozen)
    profiled("cimg6_v", "change_images_netted") shouldBe Seq("inputs=1")
  }
}
