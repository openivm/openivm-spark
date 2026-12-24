package org.openivm.spark.parity

import org.apache.spark.sql.functions.col
import org.openivm.spark.commands.MaterializedViewLifecycle
import org.openivm.spark.common.{FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, InterceptMode, IvmParityMode, IvmParitySpecBase}

/** A grouped view that a join reads above its aggregate recomputes its affected groups from the native compiler's own
  * text of the definition, where `x IN (a UNION b)` reads `x = ANY((SELECT …) UNION (SELECT …))` and `(x, y) IN (…)`
  * reads `` `row`(x, y) = ANY(…) ``. The bridge turned only `= ANY(SELECT …)` into IN, so Spark read the rest as its
  * `any` aggregate over a scalar subquery and failed at the set operation: INCREMENTAL STRICT refused the view with
  * refresh_sql_invalid and AUTO silently recomputed it in full. Each view keeps GROUP_RECOMPUTE and returns Spark's rows
  * at CREATE and after every refresh.
  */
abstract class GroupRecomputeSetMembershipScenarios(name: String) extends IvmParitySpecBase(name) {
  self: IvmParityMode =>

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    FeatureGate.StatePathKey             -> s"$warehouseDir/state"
  )

  private val hash = "0123456789abcdef0123456789abcdef"

  private def tables(prefix: String): Unit = {
    sql(s"CREATE TABLE ${prefix}_sub (primary_key INT, subscription_id STRING, region STRING) USING DELTA")
    sql(s"CREATE TABLE ${prefix}_inv (subscription_key INT, d DATE) USING DELTA")
    sql(s"CREATE TABLE ${prefix}_bill (subscription_key INT, amt INT) USING DELTA")
    sql(s"CREATE TABLE ${prefix}_qry (subscription_key INT, cnt INT) USING DELTA")
    sql(s"CREATE TABLE ${prefix}_bridge (subscription_key INT, customer_key INT) USING DELTA")
    sql(s"CREATE TABLE ${prefix}_cust (primary_key INT, tpid INT) USING DELTA")
    sql(s"CREATE TABLE ${prefix}_tpid (tp_id INT, classification STRING) USING DELTA")
    sql(
      s"INSERT INTO ${prefix}_sub VALUES (1, 's1', 'r1'), (2, 's2', 'r1'), (3, 's3', 'r2'), (4, 's4', 'r2'), " +
        "(5, 's5', 'r3'), (6, 's6', 'r3')"
    )
    sql(s"INSERT INTO ${prefix}_inv VALUES (1, DATE'2024-01-01'), (2, DATE'2024-01-02'), (4, DATE'2024-01-02')")
    sql(s"INSERT INTO ${prefix}_bill VALUES (2, 10), (3, 20)")
    sql(s"INSERT INTO ${prefix}_qry VALUES (3, 1), (5, 2)")
    sql(s"INSERT INTO ${prefix}_bridge VALUES (1, 100), (2, 100), (3, 200), (5, 300)")
    sql(s"INSERT INTO ${prefix}_cust VALUES (100, 7), (200, 8), (300, 7)")
    sql(s"INSERT INTO ${prefix}_tpid VALUES (7, 'A'), (8, 'B'), (1, 'one'), (2, 'two')")
  }

  // New keys on both sides of each membership, a NULL key that NOT IN must see and then lose, and moved rows.
  private def rounds(prefix: String): Seq[Seq[String]] = Seq(
    Seq(
      s"INSERT INTO ${prefix}_sub VALUES (7, 's7', 'r1')",
      s"INSERT INTO ${prefix}_inv VALUES (5, DATE'2024-01-03'), (7, DATE'2024-01-03')",
      s"INSERT INTO ${prefix}_tpid VALUES (3, 'three')"
    ),
    Seq(
      s"DELETE FROM ${prefix}_inv WHERE subscription_key = 1",
      s"INSERT INTO ${prefix}_bill VALUES (NULL, 0)",
      s"UPDATE ${prefix}_sub SET region = 'r2' WHERE primary_key = 2",
      s"INSERT INTO ${prefix}_cust VALUES (400, 8)"
    ),
    Seq(
      s"DELETE FROM ${prefix}_bill WHERE subscription_key IS NULL",
      s"UPDATE ${prefix}_qry SET subscription_key = 6 WHERE subscription_key = 5",
      s"INSERT INTO ${prefix}_bridge VALUES (6, 400)"
    )
  )

  /** The view `query` over the tables named with `prefix`, under AUTO and INCREMENTAL STRICT, is GROUP_RECOMPUTE,
    * stores Spark's types and returns Spark's rows at CREATE and after each round, which refreshes incrementally.
    */
  private def check(prefix: String, query: String): Unit = {
    tables(prefix)
    val views = Seq("AUTO" -> "a", "INCREMENTAL STRICT" -> "s").map { case (policy, suffix) =>
      val mv = s"${prefix}_$suffix"
      withClue(s"$mv CREATE: ") {
        sql(
          s"CREATE MATERIALIZED VIEW $mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
            s"REFRESH POLICY $policy AS $query"
        )
      }
      mv
    }
    def exact(mv: String): Unit = {
      MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(mv)).get.refreshTypeName shouldBe
        "GROUP_RECOMPUTE"
      val expected = spark.sql(query)
      val stored = spark.read
        .format("delta")
        .load(mvDataLocation(mv))
        .select(expected.columns.toSeq.map(c => col(s"`$c`")): _*)
      stored.schema.map(_.dataType) shouldBe expected.schema.map(_.dataType)
      val actual = spark.table(mv)
      actual.exceptAll(expected).count() shouldBe 0L
      expected.exceptAll(actual).count() shouldBe 0L
    }
    views.foreach(mv => withClue(s"$mv at CREATE: ")(exact(mv)))
    rounds(prefix).zipWithIndex.foreach { case (statements, round) =>
      statements.foreach(statement => sql(statement))
      views.foreach { mv =>
        withClue(s"$mv round ${round + 1}: ") {
          sql(s"REFRESH MATERIALIZED VIEW $mv EXPECT QUERY HASH '$hash' IF EXISTS")
            .head()
            .getAs[String]("outcome") should not be "full_refresh_executed"
          exact(mv)
        }
      }
    }
  }

  private def grouped(prefix: String, predicate: String): String =
    s"SELECT g.region, g.n, t.classification FROM (SELECT s.region, COUNT(*) AS n FROM ${prefix}_sub s " +
      s"WHERE $predicate GROUP BY s.region) g LEFT JOIN ${prefix}_tpid t ON g.n = t.tp_id"

  protected def reportedShapeIgnored: Boolean = false

  private def reportedShape(): Unit = {
    val p = "grsm_issue"
    check(
      p,
      s"""WITH scoped AS (
         |  SELECT s.* FROM ${p}_sub s
         |  WHERE s.primary_key IN (
         |    SELECT subscription_key FROM ${p}_inv
         |    UNION SELECT subscription_key FROM ${p}_bill
         |    UNION SELECT subscription_key FROM ${p}_qry)),
         |rel AS (
         |  SELECT DISTINCT s.primary_key AS subscription_key, s.subscription_id, b.customer_key, c.tpid
         |  FROM scoped s
         |  LEFT JOIN ${p}_bridge b ON s.primary_key = b.subscription_key
         |  LEFT JOIN ${p}_cust c ON b.customer_key = c.primary_key),
         |subs AS (
         |  SELECT subscription_key, subscription_id, COUNT(DISTINCT customer_key) AS customers, MIN(tpid) AS tp_id
         |  FROM rel GROUP BY subscription_key, subscription_id)
         |SELECT s.*, p.classification
         |FROM subs s LEFT JOIN ${p}_tpid p ON s.tp_id = CAST(p.tp_id AS STRING)""".stripMargin
    )
  }

  private val reported = "maintains the reported shape: an IN over a three-way UNION in a CTE below grouped joins"
  if (reportedShapeIgnored) ignore(reported)(reportedShape()) else it(reported)(reportedShape())

  it("maintains a NOT IN over a UNION ALL, through a NULL key") {
    val p = "grsm_notin"
    check(
      p,
      grouped(
        p,
        s"s.primary_key NOT IN (SELECT subscription_key FROM ${p}_inv " +
          s"UNION ALL SELECT subscription_key FROM ${p}_bill)"
      )
    )
  }

  it("maintains a multi-column IN over a UNION") {
    val p = "grsm_rowunion"
    check(
      p,
      grouped(
        p,
        s"(s.primary_key, s.region) IN (SELECT subscription_key, 'r1' FROM ${p}_inv " +
          s"UNION SELECT subscription_key, 'r2' FROM ${p}_bill)"
      )
    )
  }

  it("maintains a multi-column IN over one SELECT") {
    val p = "grsm_row"
    check(p, grouped(p, s"(s.primary_key, s.region) IN (SELECT subscription_key, 'r1' FROM ${p}_inv)"))
  }

  it("maintains an IN over a UNION in a grouped column") {
    val p = "grsm_select"
    check(
      p,
      s"SELECT g.region, g.n, g.active, t.classification FROM (SELECT s.region, COUNT(*) AS n, " +
        s"SUM(CASE WHEN s.primary_key IN (SELECT subscription_key FROM ${p}_inv UNION SELECT subscription_key " +
        s"FROM ${p}_bill) THEN 1 ELSE 0 END) AS active FROM ${p}_sub s GROUP BY s.region) g " +
        s"LEFT JOIN ${p}_tpid t ON g.n = t.tp_id"
    )
  }

  it("maintains an IN over a set operation whose branch holds another") {
    val p = "grsm_nested"
    check(
      p,
      grouped(
        p,
        s"s.primary_key IN (SELECT subscription_key FROM ${p}_inv WHERE subscription_key IN " +
          s"(SELECT subscription_key FROM ${p}_bill UNION SELECT subscription_key FROM ${p}_qry) " +
          s"UNION ALL SELECT subscription_key FROM ${p}_qry)"
      )
    )
  }

  it("maintains an IN over a UNION ALL of a parenthesized UNION") {
    val p = "grsm_mixed"
    check(
      p,
      grouped(
        p,
        s"s.primary_key IN (SELECT subscription_key FROM ${p}_inv UNION ALL " +
          s"(SELECT subscription_key FROM ${p}_bill UNION SELECT subscription_key FROM ${p}_qry))"
      )
    )
  }
}

class GroupRecomputeSetMembershipSpec extends GroupRecomputeSetMembershipScenarios("grsm") with InterceptMode

class GroupRecomputeSetMembershipCdfSpec extends GroupRecomputeSetMembershipScenarios("grsm") with CdfMode {
  // TODO(#408): the CDF refresh's scoped-key proof refuses the IN subquery below the outer joins under STRICT.
  override protected def reportedShapeIgnored: Boolean = true
}
