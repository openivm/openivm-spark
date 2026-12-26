package org.openivm.spark.parity

import org.apache.logging.log4j.LogManager
import org.openivm.spark.common.{FeatureGate, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A latest-delivery view, one row per (entity, day), whose compiled program scopes its window recompute by one key
  * set a partition column. A refresh replaces the (entity, day) partitions a change reaches, not every partition that
  * shares an entity or a day with one (#548).
  */
class WindowTupleSliceCdfSpec extends IvmParitySpecBase("window-tuple-slice") with CdfMode {
  override protected def compiledProgramOnly: Boolean = true

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey        -> "true",
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    "spark.sql.session.timeZone"         -> "UTC"
  )

  private val log  = LogManager.getLogger(getClass)
  private val Base = "2026-12-20 00:00:00"

  private def latest(src: String): String =
    s"""WITH ranked AS (
       |  SELECT *, ROW_NUMBER() OVER (
       |    PARTITION BY entity, usage_date ORDER BY delivery_time DESC, quantity DESC, meter, STRUCT(*)) AS rn
       |  FROM $src)
       |SELECT entity, usage_date AS event_day, delivery_time, quantity, meter FROM ranked WHERE rn = 1""".stripMargin

  private def create(mv: String, query: String): Unit =
    sql(
      s"CREATE MATERIALIZED VIEW $mv TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true') " +
        s"REFRESH POLICY INCREMENTAL STRICT AS $query"
    ).collect()

  private def seed(src: String, entities: Int, days: Int): Unit = {
    sql(
      s"CREATE TABLE $src (entity STRING, usage_date STRING, delivery_time TIMESTAMP, quantity DECIMAL(18,1), " +
        "meter STRING) USING DELTA"
    )
    sql(
      s"""INSERT INTO $src SELECT CONCAT('e', CAST(id DIV $days AS STRING)),
         |  DATE_FORMAT(DATE_SUB(DATE '2026-12-20', CAST(id % $days AS INT)), 'yyyyMMdd'),
         |  TIMESTAMP '$Base', CAST((id % 1000) / 10 AS DECIMAL(18,1)), CONCAT('m', CAST(id % 13 AS STRING))
         |FROM range(${entities.toLong * days})""".stripMargin
    )
  }

  /** About `n` of the `cells` first deliveries, picked by `salt`. */
  private def picked(n: Int, cells: Long, salt: Int): String =
    s"delivery_time = TIMESTAMP '$Base' AND pmod(xxhash64(entity, usage_date, $salt), $cells) < $n"

  private def cells(src: String, where: String): Long =
    spark.sql(s"SELECT DISTINCT entity, usage_date FROM $src WHERE $where").count()

  /** The rows of `mv` sharing an entity or a day with a picked cell. */
  private def sharing(mv: String, src: String, where: String): Long =
    spark
      .sql(
        s"""SELECT COUNT(*) FROM $mv WHERE entity IN (SELECT entity FROM $src WHERE $where)
           |  OR event_day IN (SELECT usage_date FROM $src WHERE $where)""".stripMargin
      )
      .head()
      .getLong(0)

  private def steps(mv: String): Seq[(String, String)] =
    RefreshProfileCatalog
      .scanAll(spark)
      .filter(_.viewName.split("\\.").last == mv)
      .map(r => r.stepName -> r.detail)

  private def sliced(mv: String): Boolean = steps(mv).exists(_._1 == "window_tuple_slice")

  /** The rows `mv`'s table deletes and inserts while it refreshes, by its change feed, and the refresh's time. */
  private def refresh(mv: String, narrowed: Boolean = true): (Long, Long, Long) = {
    RefreshProfileCatalog.removeAll(spark)
    val before  = mvDataVersion(mv)
    val started = System.nanoTime()
    if (narrowed) refreshMv(mv)
    else {
      spark.conf.set(FeatureGate.WindowTupleSliceEnabledKey, "false")
      try refreshMv(mv)
      finally spark.conf.unset(FeatureGate.WindowTupleSliceEnabledKey)
    }
    val ms    = (System.nanoTime() - started) / 1000000L
    val after = mvDataVersion(mv)
    if (after == before) (0L, 0L, ms)
    else {
      val feed = spark.read
        .format("delta")
        .option("readChangeFeed", "true")
        .option("startingVersion", before + 1)
        .option("endingVersion", after)
        .load(mvDataLocation(mv))
        .groupBy("_change_type")
        .count()
        .collect()
        .map(r => r.getString(0) -> r.getLong(1))
        .toMap
      def n(kinds: String*): Long = kinds.map(feed.getOrElse(_, 0L)).sum
      (n("delete", "update_preimage"), n("insert", "update_postimage"), ms)
    }
  }

  describe("a window partitioned by two columns") {
    it("rewrites ten rows for ten new deliveries in ten partitions (#548)") {
      sql(
        "CREATE TABLE wts_ev (resource_id STRING, usage_date STRING, rk STRING, delivery_time TIMESTAMP, " +
          "quantity INT) USING DELTA"
      )
      sql(
        """INSERT INTO wts_ev
          |SELECT CONCAT('r', id DIV 30), DATE_FORMAT(DATE_SUB(DATE '2026-12-20', CAST(id % 30 AS INT)), 'yyyyMMdd'),
          |       CONCAT('r', id DIV 30, '|', DATE_FORMAT(DATE_SUB(DATE '2026-12-20', CAST(id % 30 AS INT)), 'yyyyMMdd')),
          |       TIMESTAMP '2026-12-20 00:00:00', CAST(id % 97 AS INT)
          |FROM range(30000)""".stripMargin
      )
      val two =
        """SELECT resource_id, usage_date, delivery_time, quantity FROM (
          |  SELECT *, ROW_NUMBER() OVER (PARTITION BY resource_id, usage_date
          |                               ORDER BY delivery_time DESC, quantity DESC, STRUCT(*)) AS rn
          |  FROM wts_ev
          |) ranked WHERE rn = 1""".stripMargin
      create("wts_two", two)
      create("wts_two_off", two)
      val keys = (0 until 10)
        .map(i =>
          s"(resource_id = 'r${i * 37}' AND usage_date = DATE_FORMAT(DATE_SUB(DATE '2026-12-20', $i), 'yyyyMMdd'))"
        )
        .mkString(" OR ")
      sql(
        s"""INSERT INTO wts_ev
           |SELECT resource_id, usage_date, rk, TIMESTAMP '2026-12-26 00:00:00', quantity + 1 FROM wts_ev
           |WHERE delivery_time = TIMESTAMP '2026-12-20 00:00:00' AND ($keys)""".stripMargin
      )
      val (deleted, inserted, _) = refresh("wts_two")
      assertMvCorrect("wts_two", two)
      (deleted, inserted) shouldBe ((10L, 10L))
      val (wide, _, _) = refresh("wts_two_off", narrowed = false)
      assertMvCorrect("wts_two_off", two)
      wide shouldBe 10200L
    }

    it("replaces the changed partitions alone, upstream of a consumer") {
      seed("wts_src", entities = 60, days = 20)
      create("wts_mv", latest("wts_src"))
      val consumer = "SELECT entity, COUNT(*) AS days, SUM(quantity) AS quantity FROM wts_mv GROUP BY entity"
      create("wts_fact", consumer)

      val where = picked(8, 1200L, 1)
      val n     = cells("wts_src", where)
      n should be > 0L
      sql(s"UPDATE wts_src SET quantity = quantity + 1 WHERE $where")
      val (deleted, inserted, _) = refresh("wts_mv")
      sliced("wts_mv") shouldBe true
      assertMvCorrect("wts_mv", latest("wts_src"))
      (deleted, inserted) shouldBe ((n, n))
      refreshMv("wts_fact")
      assertMvCorrect("wts_fact", consumer)
    }

    it("keeps NULL keys, deletes and updates exact") {
      seed("wts_n_src", entities = 10, days = 5)
      sql(
        s"""INSERT INTO wts_n_src VALUES (NULL, '20261220', TIMESTAMP '$Base', 1.0, 'm1'),
           |  (NULL, '20261219', TIMESTAMP '$Base', 2.0, 'm2'), ('e0', NULL, TIMESTAMP '$Base', 3.0, 'm3'),
           |  ('e1', NULL, TIMESTAMP '$Base', 4.0, 'm4')""".stripMargin
      )
      create("wts_n_mv", latest("wts_n_src"))

      // Five cells change: one loses its only delivery, two NULL-keyed cells and one updated cell get new winners,
      // and one gains a delivery that loses.
      sql("DELETE FROM wts_n_src WHERE entity = 'e2' AND usage_date = '20261218'")
      sql(
        s"""INSERT INTO wts_n_src VALUES (NULL, '20261219', TIMESTAMP '$Base' + INTERVAL 1 HOURS, 5.0, 'm5'),
           |  ('e1', NULL, TIMESTAMP '$Base' + INTERVAL 1 HOURS, 6.0, 'm6'),
           |  ('e4', '20261216', TIMESTAMP '$Base' - INTERVAL 1 HOURS, 7.0, 'm7')""".stripMargin
      )
      sql("UPDATE wts_n_src SET quantity = quantity + 100 WHERE entity = 'e3' AND usage_date = '20261217'")
      val (first, _, _) = refresh("wts_n_mv")
      sliced("wts_n_mv") shouldBe true
      assertMvCorrect("wts_n_mv", latest("wts_n_src"))
      first shouldBe 5L

      // Five cells leave with their entity, and a new cell replaces nothing.
      sql("DELETE FROM wts_n_src WHERE entity = 'e5'")
      sql(s"INSERT INTO wts_n_src VALUES ('e10', '20261220', TIMESTAMP '$Base', 8.0, 'm8')")
      val (second, _, _) = refresh("wts_n_mv")
      sliced("wts_n_mv") shouldBe true
      assertMvCorrect("wts_n_mv", latest("wts_n_src"))
      second shouldBe 5L
    }

    it("rewrites the changed partitions alone as the change grows, against the per-column scope") {
      val (entities, days) = (400, 40)
      val total            = entities.toLong * days
      seed("wts_m_src", entities, days)
      create("wts_m_on", latest("wts_m_src"))
      create("wts_m_off", latest("wts_m_src"))
      // The later rounds change more rows than the per-column key lists hold, so neither side can skip files by them.
      val rounds = Seq(10, 100, 1000, 4000, 12000).zipWithIndex.map { case (n, i) =>
        val where   = picked(n, total, i + 1)
        val changed = cells("wts_m_src", where)
        val wide    = sharing("wts_m_off", "wts_m_src", where)
        sql(s"UPDATE wts_m_src SET quantity = quantity + ${i + 1} WHERE $where")
        val (off, _, offMs) = refresh("wts_m_off", narrowed = false)
        val (on, _, onMs)   = refresh("wts_m_on")
        sliced("wts_m_on") shouldBe true
        assertMvCorrect("wts_m_on", latest("wts_m_src"))
        assertMvCorrect("wts_m_off", latest("wts_m_src"))
        off shouldBe wide
        on shouldBe changed
        s"changed=$changed per_column=$off (${offMs}ms) tuples=$on (${onMs}ms)"
      }
      log.info(s"rows replaced over $total partitions: ${rounds.mkString("; ")}")
    }

    it("leaves views whose windows partition by one column each to the per-column scope") {
      seed("wts_w_src", entities = 12, days = 6)
      val each =
        """SELECT entity, usage_date, quantity,
          |  ROW_NUMBER() OVER (PARTITION BY entity ORDER BY usage_date, quantity) AS rn_entity,
          |  COUNT(*) OVER (PARTITION BY usage_date) AS n_day
          |FROM wts_w_src""".stripMargin
      sql(s"CREATE MATERIALIZED VIEW wts_w_mv AS $each")
      sql(s"INSERT INTO wts_w_src VALUES ('e3', '20261217', TIMESTAMP '$Base', 9.0, 'm9')")
      sql("DELETE FROM wts_w_src WHERE entity = 'e7' AND usage_date = '20261219'")
      refresh("wts_w_mv")
      sliced("wts_w_mv") shouldBe false
      assertMvCorrect("wts_w_mv", each)
    }

    it("leaves a view over a join to the native scope") {
      seed("wts_j_src", entities = 12, days = 6)
      sql("CREATE TABLE wts_j_meters (meter STRING, label STRING) USING DELTA")
      sql(
        "INSERT INTO wts_j_meters SELECT CONCAT('m', CAST(id AS STRING)), CONCAT('l', CAST(id AS STRING)) FROM range(13)"
      )
      val joined =
        """SELECT entity, usage_date, quantity, label FROM (
          |  SELECT s.entity, s.usage_date, s.quantity, m.label, ROW_NUMBER() OVER (
          |    PARTITION BY s.entity, s.usage_date ORDER BY s.quantity DESC, m.label) AS rn
          |  FROM wts_j_src s JOIN wts_j_meters m ON s.meter = m.meter
          |) ranked WHERE rn = 1""".stripMargin
      sql(s"CREATE MATERIALIZED VIEW wts_j_mv AS $joined")
      sql("UPDATE wts_j_meters SET label = 'relabelled' WHERE meter = 'm4'")
      sql(s"INSERT INTO wts_j_src VALUES ('e2', '20261218', TIMESTAMP '$Base', 99.0, 'm4')")
      refresh("wts_j_mv")
      sliced("wts_j_mv") shouldBe false
      assertMvCorrect("wts_j_mv", joined)
    }
  }
}
