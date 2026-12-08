package org.openivm.spark.parity

import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.plans.{Inner, LeftOuter, RightOuter}
import org.apache.spark.sql.catalyst.plans.logical.{Join, LogicalPlan, Union}
import org.apache.spark.sql.types._
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** Exact bags and applicability for joining delta rows before unchanged outer joins. */
class DeltaFirstOuterJoinCdfSpec extends IvmParitySpecBase("delta-first-outer-join") with CdfMode {
  private val RuleName = "org.openivm.spark.optimizer.DeltaFirstOuterJoinRule"

  // The benchmark writes refresh deletes through deletion vectors.
  override protected def extraSparkConf: Map[String, String] =
    Map("spark.openivm.delta.enableDeletionVectors" -> "true")
  private val Excluded = "spark.sql.optimizer.excludedRules"

  private def register(name: String, schema: StructType, rows: Seq[Row]): Unit =
    spark.createDataFrame(spark.sparkContext.parallelize(rows, 2), schema).createOrReplaceTempView(name)
  // Local relations carry their real size, so Spark estimates them below the RDD-backed inputs.
  private def registerLocal(name: String, schema: StructType, rows: Seq[Row]): Unit =
    spark.createDataFrame(java.util.Arrays.asList(rows: _*), schema).createOrReplaceTempView(name)

  /** Inner joins evaluated below an outer join. */
  private def innerBelowOuter(p: LogicalPlan): Int = p.collect {
    case j: Join if j.joinType == LeftOuter || j.joinType == RightOuter =>
      j.children.map(_.collect { case i: Join if i.joinType == Inner => i }.size).sum
  }.sum

  private case class Result(rows: Seq[Row], plan: LogicalPlan)
  private def execute(query: String, enabled: Boolean): Result = {
    val old       = spark.conf.getOption(Excluded)
    val unrelated = old.toSeq.flatMap(_.split(",")).map(_.trim).filter(r => r.nonEmpty && r != RuleName)
    spark.conf.set(Excluded, (unrelated ++ (if (enabled) Seq.empty else Seq(RuleName))).mkString(","))
    try {
      val df = spark.sql(query)
      Result(df.collect().toVector, df.queryExecution.optimizedPlan)
    } finally
      old match {
        case Some(v) => spark.conf.set(Excluded, v)
        case None    => spark.conf.unset(Excluded)
      }
  }
  private def bag(rows: Seq[Row]): Map[Row, Int] = rows.groupBy(identity).map { case (r, rs) => r -> rs.size }
  private def compare(query: String, rewrites: Boolean): Unit = {
    val baseline  = execute(query, enabled = false)
    val candidate = execute(query, enabled = true)
    bag(candidate.rows) shouldBe bag(baseline.rows)
    withClue(candidate.plan.treeString) {
      if (rewrites) innerBelowOuter(candidate.plan) should be > innerBelowOuter(baseline.plan)
      else innerBelowOuter(candidate.plan) shouldBe innerBelowOuter(baseline.plan)
    }
  }

  private val deltaSchema = new StructType()
    .add("k", LongType)
    .add("v", StringType)
    .add("t1_openivm_multiplicity", LongType)
  private val plainSchema = new StructType().add("k", LongType).add("v", StringType)
  private val regSchema   = new StructType().add("registry_key", LongType).add("path", StringType)
  private val profSchema  = new StructType().add("path", StringType).add("plat", StringType)
  private val flagSchema  = new StructType().add("path", StringType).add("flag", BooleanType)

  private val deltaRows = Vector(
    Row(1L, "a", 1L),
    Row(1L, "a", 1L),
    Row(2L, "p2", -1L),
    Row(3L, "c", 1L),
    Row(null, "n", 1L),
    Row(9L, "u", 1L),
    Row(5L, "p5", 2L)
  )
  private def setup(): Unit = {
    registerLocal("df_delta", deltaSchema, deltaRows)
    register("df_delta_rdd", deltaSchema, deltaRows)
    registerLocal("df_plain", plainSchema, deltaRows.map(r => Row(r.get(0), r.get(1))))
    register(
      "df_reg",
      regSchema,
      Vector(Row(1L, "p1"), Row(2L, "p2"), Row(3L, null), Row(null, "pn"), Row(5L, "p5"), Row(5L, "p5b"), Row(6L, "p6"))
    )
    register(
      "df_prof",
      profSchema,
      Vector(Row("p1", "win"), Row("p1", "mac"), Row("p5", "lin"), Row(null, "nul"), Row("p6", "win"))
    )
    register("df_flags", flagSchema, Vector(Row("p1", true), Row("p2", false), Row("p2", true), Row(null, true)))
  }

  /** Benchmark shape: the delta is a change-feed scan (no size estimate) and the
    * outer-join inputs are Delta tables with real statistics.
    */
  private def registerChangeFeed(): Unit = {
    if (!spark.catalog.tableExists("df_cdf_src")) {
      sql(
        "CREATE TABLE df_cdf_src(k BIGINT, v STRING) USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')"
      )
      sql("INSERT INTO df_cdf_src VALUES (1, 'a'), (2, 'b')")
      sql("INSERT INTO df_cdf_src VALUES (1, 'a'), (5, 'e'), (NULL, 'n')")
      sql("DELETE FROM df_cdf_src WHERE k = 2")
      Seq("df_reg", "df_prof", "df_flags").foreach(t => spark.table(t).write.format("delta").saveAsTable(s"${t}_tbl"))
    }
    spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", "2")
      .table("df_cdf_src")
      .selectExpr("k", "v", "CASE WHEN _change_type = 'delete' THEN -1 ELSE 1 END AS t1_openivm_multiplicity")
      .createOrReplaceTempView("df_delta_cdf")
  }

  // Native refresh shape: the delta joins an unchanged RIGHT JOIN over a LEFT JOIN.
  private val unchangedTree =
    """SELECT f.flag, x.registry_key, x.path, x.plat, COALESCE(x.path, 'none') AS path_key
      |FROM df_flags f RIGHT JOIN (
      |  SELECT r.registry_key, r.path, p.plat FROM df_reg r LEFT JOIN df_prof p ON r.path = p.path
      |) x ON f.path = x.path""".stripMargin
  private val delta =
    "SELECT k, v, SUM(t1_openivm_multiplicity) AS t2_openivm_multiplicity FROM df_delta GROUP BY k, v"

  describe("delta joined to an unchanged outer-join tree") {
    it("joins the delta first with exact bags on either side, through projected keys") {
      setup()
      compare(s"SELECT d.*, j.* FROM ($delta) d INNER JOIN ($unchangedTree) j ON d.k = j.registry_key", rewrites = true)
      compare(s"SELECT d.*, j.* FROM ($unchangedTree) j INNER JOIN ($delta) d ON j.registry_key = d.k", rewrites = true)
      compare(
        "SELECT d.*, j.* FROM df_delta d INNER JOIN " +
          s"($unchangedTree) j ON d.v = j.path_key AND d.k <=> j.registry_key",
        rewrites = true
      )
      compare(
        s"SELECT d.v, j.plat, j.flag FROM ($delta) d INNER JOIN ($unchangedTree) j ON d.k = j.registry_key " +
          "WHERE d.t2_openivm_multiplicity <> 0",
        rewrites = true
      )
    }

    it("joins a delta without a size estimate first, as a change-feed scan is") {
      setup()
      registerChangeFeed()
      val tree = unchangedTree
        .replace("df_reg r", "df_reg_tbl r")
        .replace("df_prof p", "df_prof_tbl p")
        .replace("df_flags f", "df_flags_tbl f")
      compare(s"SELECT d.*, j.* FROM df_delta_cdf d INNER JOIN ($tree) j ON d.k = j.registry_key", rewrites = true)
      compare(s"SELECT d.*, j.* FROM df_delta_rdd d INNER JOIN ($tree) j ON d.k = j.registry_key", rewrites = true)
    }

    it("joins a change-feed delta first into a tree and UNION ALL that carry another delta") {
      setup()
      registerChangeFeed()
      // Term for a changed lookup: its change feed joins the reconstructed old state of the
      // fact side (current rows UNION ALL the retracted fact delta) under unchanged outer joins.
      val state =
        """SELECT r.registry_key, r.path, 1 AS m FROM df_reg_tbl r
          |UNION ALL
          |SELECT k AS registry_key, v AS path, -1 * t1_openivm_multiplicity AS m FROM df_delta_rdd""".stripMargin
      val tree =
        s"""SELECT f.flag, s.registry_key, s.path, s.m, p.plat
           |FROM df_flags_tbl f RIGHT JOIN (
           |  SELECT x.registry_key, x.path, x.m, p.plat FROM df_prof_tbl p RIGHT JOIN ($state) x ON p.path = x.path
           |) s ON f.path = s.path
           |LEFT JOIN df_prof_tbl p ON s.path = p.path""".stripMargin
      compare(s"SELECT d.*, j.* FROM df_delta_cdf d INNER JOIN ($tree) j ON d.k = j.registry_key", rewrites = true)
      def unionBranchJoins(sql: String, enabled: Boolean): Int =
        execute(sql, enabled).plan.collect { case u: Union =>
          u.children.count(_.collectFirst { case j: Join if j.joinType == Inner => j }.nonEmpty)
        }.sum
      val direct = s"SELECT d.*, s.* FROM df_delta_cdf d INNER JOIN ($state) s ON d.k = s.registry_key"
      compare(direct, rewrites = false)
      unionBranchJoins(direct, enabled = false) shouldBe 0
      unionBranchJoins(direct, enabled = true) shouldBe 2
      // A delta that also reads a full table does not move below another delta's joins.
      compare(s"SELECT d.*, j.* FROM df_delta_rdd d INNER JOIN ($tree) j ON d.k = j.registry_key", rewrites = false)
    }

    it("keeps the plan when the condition reads the NULL-extended side, a hint is set or no delta is joined") {
      setup()
      // NULL-safe, so Spark keeps both outer joins and the condition reads the NULL-extended side.
      compare(
        s"SELECT d.*, j.* FROM ($delta) d INNER JOIN ($unchangedTree) j ON d.v <=> CAST(j.flag AS STRING)",
        rewrites = false
      )
      compare(
        s"SELECT /*+ BROADCAST(d) */ d.*, j.* FROM ($delta) d INNER JOIN ($unchangedTree) j ON d.k = j.registry_key",
        rewrites = false
      )
      compare(
        s"SELECT d.*, j.* FROM df_plain d INNER JOIN ($unchangedTree) j ON d.k = j.registry_key",
        rewrites = false
      )
      // A delta Spark estimates larger than the preserved input stays above the outer joins.
      compare(
        s"SELECT d.*, j.* FROM df_delta d INNER JOIN (" +
          "SELECT r.registry_key, p.plat FROM VALUES (1L, 'p1'), (5L, 'p5') AS r(registry_key, path) " +
          "LEFT JOIN df_prof p ON r.path = p.path) j ON d.k = j.registry_key",
        rewrites = false
      )
      // The delta side of the outer join tree itself changes.
      compare(
        s"SELECT d.*, j.* FROM ($delta) d INNER JOIN (" +
          "SELECT r.registry_key, p.t1_openivm_multiplicity FROM df_reg r LEFT JOIN df_delta p ON r.path = p.v" +
          ") j ON d.k = j.registry_key",
        rewrites = false
      )
    }
  }

  describe("refreshes of a fact joined to latest registry rows and outer lookups") {
    it("match the view query after fact changes, lookup changes and registry appends") {
      sql("CREATE TABLE df_events(registry_key BIGINT, event_time INT, status STRING) USING DELTA")
      sql("CREATE TABLE df_registry(registry_key BIGINT, account_id STRING, path STRING, rn INT) USING DELTA")
      sql("CREATE TABLE df_profile(path STRING, plat STRING, capacity INT) USING DELTA")
      sql("CREATE TABLE df_channel(path STRING, store BOOLEAN) USING DELTA")
      sql("CREATE TABLE df_platform(plat STRING, plat_key INT) USING DELTA")
      sql("INSERT INTO df_events VALUES (1, 10, 'a'), (2, 11, 'b'), (NULL, 12, 'c'), (4, 13, 'd')")
      sql(
        "INSERT INTO df_registry VALUES (1, 'acc1', 'p1', 1), (2, 'acc2', 'p2', 1), (2, 'acc2', 'p2x', 2), " +
          "(3, NULL, 'p3', 1), (4, 'acc4', NULL, 1)"
      )
      sql("INSERT INTO df_profile VALUES ('p1', 'win', 3), ('p1', 'mac', 4), ('p3', NULL, 1)")
      sql("INSERT INTO df_channel VALUES ('p1', true), ('p2', false), (NULL, true)")
      sql("INSERT INTO df_platform VALUES ('win', 7), ('mac', 8), ('N/A', 9)")
      val viewSql =
        """WITH base AS (
          |  SELECT e.event_time, acd.account_id, acd.path,
          |         COALESCE(p.plat, 'N/A') AS plat, COALESCE(p.capacity, 0) AS capacity,
          |         COALESCE(c.store, FALSE) AS store
          |  FROM df_events AS e
          |  INNER JOIN (SELECT registry_key, account_id, path FROM df_registry WHERE rn = 1) AS acd
          |    ON e.registry_key = acd.registry_key
          |  LEFT JOIN df_profile AS p ON acd.path = p.path
          |  LEFT JOIN df_channel AS c ON acd.path = c.path
          |)
          |SELECT b.event_time, b.path, COALESCE(pl.plat_key, 1) AS plat_key,
          |       b.account_id, b.capacity, b.store
          |FROM base AS b
          |LEFT JOIN df_platform AS pl ON b.plat = pl.plat""".stripMargin
      sql(s"CREATE MATERIALIZED VIEW df_status AS $viewSql")

      sql("INSERT INTO df_events VALUES (1, 20, 'e'), (1, 20, 'e'), (3, 21, 'f'), (NULL, 22, 'g'), (9, 23, 'h')")
      refreshMv("df_status")
      assertMvCorrect("df_status", viewSql)

      sql("DELETE FROM df_events WHERE event_time IN (10, 21)")
      sql("INSERT INTO df_events VALUES (2, 30, 'i'), (2, 30, 'i'), (NULL, 31, 'k')")
      refreshMv("df_status")
      assertMvCorrect("df_status", viewSql)

      sql("UPDATE df_profile SET plat = 'mac' WHERE path = 'p3'")
      sql("INSERT INTO df_channel VALUES ('p3', true)")
      sql("INSERT INTO df_events VALUES (3, 32, 'm')")
      refreshMv("df_status")
      assertMvCorrect("df_status", viewSql)

      // A new latest registry row: the registry side changes, so its delta arm is not reassociated.
      sql("INSERT INTO df_registry VALUES (9, 'acc9', 'p1', 1)")
      sql("INSERT INTO df_events VALUES (4, 40, 'j'), (9, 41, 'l')")
      refreshMv("df_status")
      assertMvCorrect("df_status", viewSql)
    }
  }
}
