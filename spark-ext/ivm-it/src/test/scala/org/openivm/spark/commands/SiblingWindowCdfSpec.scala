package org.openivm.spark.commands

import org.apache.spark.sql.{AnalysisException, Row}
import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class SiblingWindowCdfSpec extends IvmParitySpecBase("sibling-window") with CdfMode {
  override protected def extraSparkConf: Map[String, String] =
    Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")

  private val hash = "0123456789abcdef0123456789abcdef"

  private def create(view: String, policy: String, query: String): Unit =
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash') " +
        s"REFRESH POLICY $policy AS $query"
    )

  private def refresh(view: String): Row =
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()

  private def explained(view: String, query: String): String =
    sql(s"EXPLAIN CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $query")
      .head()
      .getAs[String]("plan")

  it("uses one winner for a ranked CTE read both directly and through an aggregate") {
    sql("CREATE TABLE ssk_shared (k INT, g INT, y INT, h INT, a STRING) USING DELTA")
    sql("INSERT INTO ssk_shared VALUES (1,1,8,2,'b'),(1,1,8,2,'a'),(1,2,9,2,'c')")
    val query =
      """WITH r AS (
        |  SELECT k,g,a,y FROM (
        |    SELECT *, row_number() OVER (PARTITION BY k,g ORDER BY y DESC,h DESC) rn FROM (
        |      SELECT *, CAST(concat('x',a) AS INT) unused FROM ssk_shared
        |    ) s
        |  ) ranked WHERE rn=1
        |)
        |SELECT x.k,x.g,x.a,z.m FROM r x LEFT JOIN (SELECT k,max(y) m FROM r GROUP BY k) z ON x.k=z.k""".stripMargin
    MvCommandHelper.withSessionConf(spark, Map("spark.sql.ansi.enabled" -> "true")) {
      val view = "ssk_shared_mv"
      explained(view, query) should include("The Materialized View can be incrementally refreshed.")
      create(view, "INCREMENTAL STRICT", query)
      assertMvCorrect(view, "SELECT * FROM VALUES (1,1,'a',9),(1,2,'c',9) t(k,g,a,m)")
      sql("INSERT INTO ssk_shared VALUES (1,1,11,2,'z'),(1,1,11,2,'d')")
      refresh(view).getAs[String]("outcome") shouldBe "incremental_executed"
      assertMvCorrect(view, "SELECT * FROM VALUES (1,1,'d',11),(1,2,'c',11) t(k,g,a,m)")
    }
  }

  it("uses a prior winner's key instead of forcing derived values in a nested shared window") {
    sql("CREATE TABLE ssk_nested(k INT, id INT, t INT, v STRING) USING DELTA")
    sql("INSERT INTO ssk_nested VALUES (1,1,8,'7'),(1,1,8,'5'),(1,2,8,'3')")
    val query = """WITH one AS (
      |  SELECT k,id,t,CAST(v AS INT) amount FROM (
      |    SELECT *,row_number() OVER (PARTITION BY k,id ORDER BY t DESC) n FROM ssk_nested
      |  ) a WHERE n=1
      |), picked AS (
      |  SELECT k,id,t,amount FROM (
      |    SELECT *,row_number() OVER (PARTITION BY k ORDER BY t DESC) n FROM one
      |  ) b WHERE n=1
      |)
      |SELECT x.k,x.amount,z.m FROM picked x JOIN (SELECT k,max(t) m FROM picked GROUP BY k) z ON x.k=z.k
      |""".stripMargin
    MvCommandHelper.withSessionConf(spark, Map("spark.sql.ansi.enabled" -> "true")) {
      create("ssk_nested_mv", "INCREMENTAL STRICT", query)
      assertMvCorrect("ssk_nested_mv", "SELECT * FROM VALUES (1,5,8) t(k,amount,m)")
      sql("INSERT INTO ssk_nested VALUES (1,2,9,'6')")
      refresh("ssk_nested_mv").getAs[String]("outcome") shouldBe "incremental_executed"
      assertMvCorrect("ssk_nested_mv", "SELECT * FROM VALUES (1,6,9) t(k,amount,m)")
    }
  }

  it("does not order a shared winner by an upstream identity the query never reads") {
    sql("CREATE TABLE ssk_identity(k INT, stamp INT, t INT, v STRING) USING DELTA")
    sql("INSERT INTO ssk_identity VALUES (1,2,5,'4'),(1,1,5,'9')")
    sql("""CREATE MATERIALIZED VIEW ssk_keyed TBLPROPERTIES ('openivm.contract.uniqueKey'='["stamp"]')
      |REFRESH POLICY INCREMENTAL STRICT AS SELECT * FROM ssk_identity""".stripMargin)
    val query = """WITH r AS (
      |  SELECT k,t,amount FROM (
      |    SELECT *,row_number() OVER (PARTITION BY k ORDER BY t) n
      |    FROM (SELECT *,CAST(v AS INT) amount FROM ssk_keyed) s
      |  ) ranked WHERE n=1
      |)
      |SELECT x.k,x.amount,z.m FROM (SELECT k,max(t) m FROM r GROUP BY k) z JOIN r x ON z.k=x.k""".stripMargin
    create("ssk_identity_mv", "INCREMENTAL STRICT", query)
    assertMvCorrect("ssk_identity_mv", "SELECT * FROM VALUES (1,4,5) t(k,amount,m)")
    sql("UPDATE ssk_identity SET stamp=3 WHERE stamp=1")
    refreshMv("ssk_keyed")
    refresh("ssk_identity_mv")
    assertMvCorrect("ssk_identity_mv", "SELECT * FROM VALUES (1,4,5) t(k,amount,m)")
  }

  it("refuses a shared winner when omitting a pruned cast leaves an observable tie") {
    sql("CREATE TABLE ssk_partial(k INT, t INT, v STRING) USING DELTA")
    val query = """WITH r AS (
      |  SELECT k,t,amount FROM (
      |    SELECT *,row_number() OVER (PARTITION BY k ORDER BY t) n
      |    FROM (SELECT k,t,CAST(v AS INT) amount FROM ssk_partial) s
      |  ) ranked WHERE n=1
      |)
      |SELECT x.k,x.amount,z.m FROM (SELECT k,max(t) m FROM r GROUP BY k) z JOIN r x ON z.k=x.k""".stripMargin
    MvCommandHelper.withSessionConf(spark, Map("spark.sql.ansi.enabled" -> "true")) {
      intercept[AnalysisException](create("ssk_partial_mv", "INCREMENTAL STRICT", query)).getMessage should include(
        "NONDETERMINISTIC_WINDOW_ORDER"
      )
    }
  }

  it("completes tied sibling-window orders at CREATE and EXPLAIN but never rewrites an existing view at ALTER") {
    sql("CREATE TABLE ssk_s (k STRING, t TIMESTAMP, v INT, x STRING) USING DELTA")
    sql("CREATE TABLE ssk_f (k STRING, t TIMESTAMP, v INT, x STRING) USING DELTA")
    sql(
      """INSERT INTO ssk_s VALUES ('a', TIMESTAMP'2026-12-20 01:00:00', 1, 'p'),
        |('a', TIMESTAMP'2026-12-20 01:00:00', 2, NULL), ('b', TIMESTAMP'2026-12-20 02:00:00', 3, 'q')""".stripMargin
    )
    sql(
      """INSERT INTO ssk_f VALUES ('a', TIMESTAMP'2026-12-19 01:00:00', 7, 'r'),
        |('a', TIMESTAMP'2026-12-19 01:00:00', 8, 's'), ('c', TIMESTAMP'2026-12-18 01:00:00', 9, NULL)""".stripMargin
    )
    // The windows of one SELECT share the projection that computes struct(*), and a window with another OVER clause
    // passes on only the columns the SELECT reads, not every column the struct holds (#508).
    def single(order: String) =
      s"""SELECT k, COALESCE(x, 'z') AS xx, COUNT(v) OVER (PARTITION BY k) AS n,
         |ROW_NUMBER() OVER (PARTITION BY k ORDER BY $order) AS rn FROM ssk_s""".stripMargin
    def joined(order: String) =
      s"""SELECT c.k, c.t, COALESCE(f.x, c.x) AS xx, COUNT(f.v) OVER (PARTITION BY c.k, c.t) AS n,
         |ROW_NUMBER() OVER (PARTITION BY c.k, c.t ORDER BY f.t DESC, $order) AS rn
         |FROM ssk_s c LEFT JOIN ssk_f f ON c.k = f.k""".stripMargin
    val accepted = Seq("ssk_single" -> single("t DESC, STRUCT(*)"), "ssk_joined" -> joined("STRUCT(*)"))
    accepted.foreach { case (view, query) =>
      withClue(s"$view: ") {
        explained(view, query) should include("The Materialized View can be incrementally refreshed.")
        create(view, "INCREMENTAL STRICT", query)
        create(s"${view}_auto", "AUTO", query)
        sql(s"ALTER MATERIALIZED VIEW ${view}_auto SET REFRESH POLICY INCREMENTAL STRICT")
      }
    }
    Seq(
      ("ssk_tied", single("t DESC"), single("t DESC, STRUCT(*)")),
      ("ssk_subset", single("t DESC, STRUCT(k, t)"), single("t DESC, STRUCT(k, t), STRUCT(*)")),
      ("ssk_halves", joined("STRUCT(c.k, c.t, c.v)"), joined("STRUCT(c.k, c.t, c.v), STRUCT(*)"))
    ).foreach { case (view, query, expected) =>
      withClue(s"$view: ") {
        explained(view, query) should include("The Materialized View can be incrementally refreshed.")
        create(view, "INCREMENTAL STRICT", query)
        assertMvCorrect(view, expected)
        create(s"${view}_auto", "AUTO", query)
        intercept[AnalysisException](
          sql(s"ALTER MATERIALIZED VIEW ${view}_auto SET REFRESH POLICY INCREMENTAL STRICT")
        ).getMessage should include("NONDETERMINISTIC_WINDOW_ORDER")
      }
    }
    Seq(
      "INSERT INTO ssk_s VALUES ('a', TIMESTAMP'2026-12-20 01:00:00', 4, 'p'), " +
        "('c', TIMESTAMP'2026-12-21 01:00:00', 5, NULL)",
      "INSERT INTO ssk_f VALUES ('b', TIMESTAMP'2026-12-21 01:00:00', 6, 'u'), " +
        "('a', TIMESTAMP'2026-12-19 01:00:00', 7, 'r')",
      "UPDATE ssk_s SET x = 'w' WHERE v = 2",
      "DELETE FROM ssk_f WHERE v = 8"
    ).foreach { change =>
      sql(change)
      accepted.foreach { case (view, query) =>
        // The single-table view doesn't read ssk_f, so a change to it leaves that view nothing to apply.
        val outcome =
          if (view == "ssk_single" && change.contains("ssk_f")) "no_pending_deltas" else "incremental_executed"
        Seq(view, s"${view}_auto").foreach { refreshed =>
          withClue(s"$refreshed after $change: ") {
            refresh(refreshed).getAs[String]("outcome") shouldBe outcome
            assertMvCorrect(refreshed, query)
          }
        }
      }
    }
  }
}
