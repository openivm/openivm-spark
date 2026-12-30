package org.openivm.spark.commands

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Join, Window}
import org.apache.spark.sql.execution.columnar.InMemoryRelation
import org.openivm.spark.common.{FeatureGate, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** The most frequent spelling of each member, found without a window over all rows that share a default. */
class NestedCountRankSpec extends IvmParitySpecBase("nested-count-rank") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey                        -> "false",
    FeatureGate.ProfileRefreshKey                               -> "true",
    "spark.openivm.refresh.groupProjectionAffectedKeys.enabled" -> "true"
  )

  private val order =
    "cnt_name DESC, cnt_combo DESC, seen DESC, loaded DESC, COALESCE(NULLIF(name, ''), 'Unknown') ASC NULLS FIRST, " +
      "region ASC NULLS LAST, vip DESC NULLS LAST, units DESC NULLS FIRST, name ASC NULLS FIRST"

  private def winners(source: String, order: String = order, shown: String = "", inner: String = "*"): String =
    s"""SELECT id, name, region, vip, units$shown FROM (
       |  SELECT $inner, ROW_NUMBER() OVER (PARTITION BY id ORDER BY $order) AS rn FROM (
       |    SELECT id, name, region, vip, units, seen, loaded, weight,
       |      COUNT(*) OVER (PARTITION BY id, name) AS cnt_name,
       |      COUNT(*) OVER (PARTITION BY id, name, region, vip, units) AS cnt_combo
       |    FROM $source) scored
       |) ranked WHERE rn = 1""".stripMargin

  private def windows(frame: DataFrame): Int = frame.queryExecution.analyzed.collect { case w: Window => w }.size

  /** Few values per column, so that counts tie at each level, and NULLs in every one of them. */
  private def fill(table: String, rows: Int): Unit = {
    sql(
      s"CREATE TABLE $table (id INT, name STRING, region STRING, vip BOOLEAN, units INT, seen TIMESTAMP, " +
        "loaded TIMESTAMP, weight DOUBLE) USING DELTA"
    )
    def pick(salt: Int, n: Int) = s"CAST(pmod(xxhash64(id, $salt), $n) AS INT)"
    sql(
      s"""INSERT INTO $table SELECT
         |  CASE WHEN ${pick(1, 10)} < 5 THEN -1 WHEN ${pick(1, 10)} = 5 THEN NULL ELSE ${pick(2, 300)} END,
         |  CASE ${pick(3, 6)} WHEN 0 THEN NULL WHEN 1 THEN '' WHEN 2 THEN 'Unknown' ELSE concat('n', ${pick(
          4,
          3
        )}) END,
         |  CASE ${pick(5, 4)} WHEN 0 THEN NULL ELSE concat('r', ${pick(5, 4)}) END,
         |  CASE ${pick(6, 3)} WHEN 0 THEN NULL WHEN 1 THEN true ELSE false END,
         |  nullif(${pick(7, 3)}, 0) - 1,
         |  CASE WHEN ${pick(8, 5)} = 0 THEN NULL ELSE timestamp_seconds(${pick(8, 5)} - 3) END,
         |  timestamp_seconds(${pick(9, 4)}), 1.0D
         |FROM range($rows)""".stripMargin
    )
  }

  private def same(query: String, rewritten: Boolean): Unit = {
    val expected = sql(query)
    NestedCountRank(sql(query)) match {
      case Some(actual) =>
        withClue(query)(rewritten shouldBe true)
        windows(actual) shouldBe 0
        actual.exceptAll(expected).count() shouldBe 0L
        expected.exceptAll(actual).count() shouldBe 0L
      case None => withClue(query)(rewritten shouldBe false)
    }
  }

  it("finds the rows the windows rank first, over ties and NULLs at every level") {
    Seq(50, 3000, 40000).foreach { rows =>
      fill(s"ncr_$rows", rows)
      same(winners(s"ncr_$rows"), rewritten = true)
      same(winners(s"ncr_$rows", shown = ", cnt_name, cnt_combo, rn"), rewritten = true)
      same(winners(s"(SELECT * FROM ncr_$rows WHERE id <=> -1)"), rewritten = true)
      same(winners(s"(SELECT * FROM ncr_$rows WHERE false)"), rewritten = true)
    }
  }

  it("keeps the windows where the first row is not that of nested groups") {
    fill("ncr_kept", 500)
    val total = "name ASC NULLS FIRST, region ASC, vip ASC, units ASC"
    // Descending text, a floating key, and a column the counted groups do not determine.
    same(winners("ncr_kept", s"cnt_name DESC, name DESC, $total"), rewritten = false)
    same(winners("ncr_kept", s"cnt_name DESC, weight DESC, $total"), rewritten = false)
    same(winners("ncr_kept", s"cnt_name DESC, $total, seen DESC, loaded DESC", ", seen"), rewritten = false)
    // Groups that cross.
    same(
      """SELECT id, name, region FROM (
        |  SELECT *, ROW_NUMBER() OVER (PARTITION BY id ORDER BY a DESC, b DESC, name ASC, region ASC) AS rn FROM (
        |    SELECT id, name, region, COUNT(*) OVER (PARTITION BY id, name) AS a,
        |      COUNT(*) OVER (PARTITION BY id, region) AS b FROM ncr_kept) s) r WHERE rn = 1""".stripMargin,
      rewritten = false
    )
  }

  it("keeps the windows where a count partitions another count") {
    fill("ncr_counted", 500)
    same(
      """SELECT id, name FROM (
        |  SELECT *, ROW_NUMBER() OVER (PARTITION BY id ORDER BY a DESC, b DESC, name ASC) AS rn FROM (
        |    SELECT *, COUNT(*) OVER (PARTITION BY id, name, a) AS b FROM (
        |      SELECT id, name, COUNT(*) OVER (PARTITION BY id, name) AS a FROM ncr_counted) s) t) r
        |WHERE rn = 1""".stripMargin,
      rewritten = false
    )
  }

  it("aggregates only the changed partitions, without broadcasting them") {
    fill("ncr_changed", 500)
    // A fixed member and a second rank lie between the changed keys and the counts, as in a dimension.
    val query =
      s"""SELECT id, name FROM (
         |  SELECT id, name, ROW_NUMBER() OVER (PARTITION BY id ORDER BY priority) AS rn FROM (
         |    SELECT id, name, 1 AS priority FROM (${winners("ncr_changed")}) w
         |    UNION ALL SELECT -7 AS id, 'fixed' AS name, 2 AS priority) u) r WHERE rn = 1""".stripMargin
    sql("CREATE TABLE ncr_keys (id INT) USING DELTA")
    sql("INSERT INTO ncr_keys VALUES (-1), (NULL), (-7), (3)")
    val keys     = spark.table("ncr_keys").distinct()
    val expected = UnionRepairKeys.restrict(sql(query), keys)
    keys.persist()
    try {
      val actual  = NestedCountRank(UnionRepairKeys.restrict(sql(query), keys)).get
      val plan    = actual.queryExecution.optimizedPlan
      val counted = plan.collect { case a: Aggregate => a }
      counted should not be empty
      counted.foreach(a => withClue(plan)(a.exists(_.isInstanceOf[Join]) shouldBe true))
      withClue("reads the cached keys: ")(plan.exists(_.isInstanceOf[InMemoryRelation]) shouldBe true)
      actual.count() should be > 0L
      actual.exceptAll(expected).count() shouldBe 0L
      expected.exceptAll(actual).count() shouldBe 0L
    } finally keys.unpersist()
  }

  it("maintains a numbered view of the winners") {
    fill("ncr_source", 5000)
    val body =
      s"""SELECT CAST(ROW_NUMBER() OVER (ORDER BY id NULLS FIRST) AS INT) AS member_key, id,
         |  COALESCE(NULLIF(name, ''), 'Unknown') AS name, region, vip, units
         |FROM (${winners("ncr_source", inner = "id, name, region, vip, units")}) w""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW ncr_members REFRESH POLICY INCREMENTAL STRICT AS $body")
    assertMvCorrect("ncr_members", body)
    def rewrites = RefreshProfileCatalog.scanAll(spark).count(_.stepName == "ordinal_nested_counts")
    Seq(
      "INSERT INTO ncr_source SELECT -1, 'n1', 'r1', true, 1, timestamp_seconds(9), timestamp_seconds(9), 1.0D FROM range(400)",
      "INSERT INTO ncr_source VALUES (1000, 'new', NULL, NULL, 3, NULL, NULL, 1.0D), (-5, 'low', 'r1', false, 1, NULL, NULL, 1.0D)",
      "DELETE FROM ncr_source WHERE id = -1 AND name = 'n1'",
      "UPDATE ncr_source SET name = 'moved' WHERE id IS NULL"
    ).foreach { change =>
      sql(change)
      val before = rewrites
      refreshMv("ncr_members")
      withClue(change)(assertMvCorrect("ncr_members", body))
      withClue(change)(rewrites shouldBe before + 1)
    }
  }
}
