package org.openivm.spark.commands

import org.apache.spark.sql.DataFrame
import org.openivm.spark.common.{FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A daily rollup of a fact, LEFT JOINed to a dimension on the rollup's entity key. The view holds one row per (k, day)
  * group and joins the dimension on k alone. The fact holds 100 keys and 30 days, one row each. Changing the fact on
  * the last day of 2 keys changes 2 groups, so the view's change feed for that refresh should carry only those 2
  * groups. A dimension change to a column the view doesn't read changes no group. A dimension change to a column the
  * view reads changes every day of its keys, so that refresh may replace them all.
  *
  * The fact changes by UPDATE: an insert-only batch takes a file-replacement write that only a local Spark context
  * uses.
  */
class ScopedGroupSliceSpec extends IvmParitySpecBase("scoped-group-slice") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    "spark.sql.session.timeZone"         -> "UTC"
  )

  private val keys    = 100
  private val days    = 30
  private val last    = 20260101 + days - 1
  private val touched = "('k0','k1')"

  private def query(p: String): String =
    s"""WITH daily AS (
       |  SELECT k, day, COUNT(*) AS n, SUM(v) AS total, MAX(v) AS top FROM ${p}_fact GROUP BY k, day
       |), labels AS (SELECT k, label FROM ${p}_dim WHERE label != '-1')
       |SELECT daily.k, daily.day, daily.n, daily.total, daily.top, COALESCE(labels.label, '-1') AS label
       |FROM daily LEFT JOIN labels ON daily.k = labels.k""".stripMargin

  /** Creates the fact, the dimension and the view under prefix `p`; returns the view's query. */
  private def setup(p: String): String = {
    sql(s"CREATE TABLE ${p}_fact (k STRING, day INT, v BIGINT) USING DELTA")
    spark.sql(
      s"INSERT INTO ${p}_fact SELECT CONCAT('k', id % $keys), 20260101 + CAST(id DIV $keys AS INT), id " +
        s"FROM range(${keys * days})"
    )
    sql(s"CREATE TABLE ${p}_dim (k STRING, label STRING, note STRING) USING DELTA")
    spark.sql(s"INSERT INTO ${p}_dim SELECT CONCAT('k', id), CONCAT('l', id % 7), 'n' FROM range($keys)")
    val q       = query(p)
    val sources = Seq(s"default.${p}_fact", s"default.${p}_dim")
    withClue("plan family: ") {
      ClockedCdf.prepare(spark, q, spark.sql(q).queryExecution.analyzed, sources).map(_.plan.reason) shouldBe
        Some("scoped_group_repair")
    }
    sql(s"CREATE MATERIALIZED VIEW ${p}_v REFRESH POLICY INCREMENTAL STRICT AS $q").collect()
    val meta = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(s"${p}_v")).get
    withClue("clocked view: ")(meta.properties.contains(ClockedCdf.Property) shouldBe true)
    q
  }

  /** The Delta table that stores the view's rows: its backing table when it keeps hidden columns. */
  private def stored(view: String): String =
    if (spark.catalog.tableExists(s"${view}__ivm_data")) s"${view}__ivm_data" else view

  private def lastVersion(table: String): Long =
    spark.sql(s"DESCRIBE HISTORY $table LIMIT 1").head().getAs[Long]("version")

  /** The table's change feed after `version`. */
  private def feed(table: String, version: Long): DataFrame =
    spark.read.format("delta").option("readChangeFeed", "true").option("startingVersion", version + 1).table(table)

  /** The replaceWhere predicates the table's commits after `version` recorded. */
  private def predicates(table: String, version: Long): String =
    spark
      .sql(s"DESCRIBE HISTORY $table")
      .where(s"version > $version")
      .selectExpr("operationParameters['predicate'] AS p")
      .collect()
      .flatMap(r => Option(r.getString(0)))
      .map(_.take(60))
      .mkString("; ")

  /** Refreshes `view`, checks it against `q` and returns its change feed rows outside the changed groups: rows of
    * other days of the changed keys, and rows of other keys.
    */
  private def refreshAndCount(view: String, q: String)(change: => Unit): (Long, Long, Long, String) = {
    val table  = stored(view)
    val before = lastVersion(table)
    change
    refreshMv(view)
    assertMvCorrect(view, q)
    val rows = feed(table, before)
    (
      rows.count(),
      rows.where(s"k IN $touched AND day != $last").count(),
      rows.where(s"k NOT IN $touched").count(),
      predicates(table, before)
    )
  }

  it("replaces only the changed (k, day) groups when a fact change stays inside one day") {
    val q = setup("sgsa")
    val (total, sameKey, other, predicate) = refreshAndCount("sgsa_v", q) {
      spark.sql(s"UPDATE sgsa_fact SET v = v + 1 WHERE k IN $touched AND day = $last")
    }
    withClue(
      s"change feed for 2 changed groups: $total rows, $sameKey of other days of the changed keys, " +
        s"$other of other keys; predicates: $predicate: "
    ) {
      sameKey shouldBe 0L
      other shouldBe 0L
    }
  }

  it("replaces only the changed groups when a dimension column the view doesn't read also changes") {
    val q = setup("sgsb")
    val (total, sameKey, other, predicate) = refreshAndCount("sgsb_v", q) {
      spark.sql(s"UPDATE sgsb_fact SET v = v + 1 WHERE k IN $touched AND day = $last")
      spark.sql("UPDATE sgsb_dim SET note = 'm' WHERE k IN ('k5','k6','k7')")
    }
    withClue(
      s"change feed for 2 changed groups: $total rows, $sameKey of other days of the changed keys, " +
        s"$other of other keys; predicates: $predicate: "
    ) {
      sameKey shouldBe 0L
      other shouldBe 0L
    }
  }

  it("replaces every day of a key whose dimension row changes a column the view reads") {
    val q      = setup("sgsc")
    val table  = stored("sgsc_v")
    val before = lastVersion(table)
    spark.sql("UPDATE sgsc_dim SET label = 'z' WHERE k IN ('k3','k4')")
    refreshMv("sgsc_v")
    assertMvCorrect("sgsc_v", q)
    val rows = feed(table, before)
    withClue("change feed rows of keys whose label didn't change: ") {
      rows.where("k NOT IN ('k3','k4')").count() shouldBe 0L
    }
  }

  it("replaces only the changed fact groups when the batch also relabels other keys") {
    val q = setup("sgsd")
    val (total, sameKey, other, predicate) = refreshAndCount("sgsd_v", q) {
      spark.sql(s"UPDATE sgsd_fact SET v = v + 1 WHERE k IN $touched AND day = $last")
      spark.sql("UPDATE sgsd_dim SET label = 'z' WHERE k IN ('k3','k4')")
    }
    withClue(
      s"change feed for 2 changed fact groups and 2 relabelled keys: $total rows, $sameKey of other days of the " +
        s"fact-touched keys, $other of other keys; predicates: $predicate: "
    ) {
      // Each rewritten row shows up twice in the feed: the 2 fact groups and every day of the 2 relabelled keys.
      sameKey shouldBe 0L
      other shouldBe 2L * days * 2
      total shouldBe (2L + 2L * days) * 2
    }
  }
}
