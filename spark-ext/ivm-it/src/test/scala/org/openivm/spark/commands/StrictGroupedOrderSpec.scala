package org.openivm.spark.commands

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{MvCatalog, RefreshPolicy}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class StrictGroupedOrderSpec extends IvmParitySpecBase("strict-grouped-order") with CdfMode {
  private val strict = RefreshPolicy.IncrementalStrict

  private def completed(query: String): String = {
    val result = StrictWindowOrder.inspect(spark, query, strict)
    result.groupedOrders should not be empty
    result.sql
  }

  private def sameRows(actual: String, expected: String): Unit = {
    val a = sql(actual)
    val b = sql(expected)
    a.exceptAll(b).count() shouldBe 0L
    b.exceptAll(a).count() shouldBe 0L
  }

  it("keeps an all-NULL group and changes its whole-row winner on insert, update and delete") {
    sql("CREATE TABLE sgo_history (k INT, t INT, v STRING) USING DELTA")
    sql("INSERT INTO sgo_history VALUES (1, 1, 'a'), (1, 1, 'z'), (1, NULL, 'x'), (2, NULL, 'b')")
    val query = "SELECT last_known.* FROM (" +
      "SELECT max_by(STRUCT(*), t) AS last_known FROM sgo_history GROUP BY k) latest"
    val oracle = "SELECT IF(COUNT(t)=0, NULL, k) AS k, MAX(t) AS t, " +
      "MAX_BY(v, struct(t, v)) FILTER (WHERE t IS NOT NULL) AS v FROM sgo_history GROUP BY k"
    val create = s"CREATE MATERIALIZED VIEW IF NOT EXISTS sgo_latest REFRESH POLICY INCREMENTAL STRICT AS $query"
    sql(create)
    val report = new ObjectMapper().readTree(sql("EXPLAIN " + create.replace(" IF NOT EXISTS", "")).head().getString(0))
    withClue(report.toString)(report.get("eligible").asBoolean() shouldBe true)
    report.get("completed_grouped_orders").size() shouldBe 1
    def stored = MvCatalog.lookupReadOnly(spark, TableIdentifier("sgo_latest")).get
    stored.properties(MaterializedViewReplacement.AuthoredQueryKey) shouldBe query
    val initial = stored.querySql
    assertMvCorrect("sgo_latest", oracle)
    Seq(
      "DELETE FROM sgo_history WHERE k = 1 AND v = 'z'",
      "UPDATE sgo_history SET t = 3 WHERE k = 2",
      "INSERT INTO sgo_history VALUES (2, 3, 'z'), (3, NULL, 'only')"
    ).foreach { change =>
      sql(change)
      sql("REFRESH MATERIALIZED VIEW sgo_latest")
      assertMvCorrect("sgo_latest", oracle)
    }
    sql(create)
    stored.querySql shouldBe initial
  }

  it("selects sibling values from one row and applies each original filter before picking its winner") {
    sql("CREATE TABLE sgo_pairs (k INT, t INT, a INT, b INT, enabled BOOLEAN) USING DELTA")
    sql(
      "INSERT INTO sgo_pairs VALUES (1, 2, 1, 9, true), (1, 2, 9, 1, false), (1, NULL, 99, 99, true)," +
        "(2, NULL, 7, 8, true), (3, 3, 6, 5, false)"
    )
    def body(fn: String) =
      s"SELECT k, $fn(a, t) AS a, $fn(b, t) AS b, " +
        s"$fn(b, t) FILTER (WHERE enabled OR a = 6) AS kept FROM sgo_pairs GROUP BY k"
    sameRows(completed(body("MAX_BY")), "SELECT * FROM VALUES (1,9,1,9),(2,NULL,NULL,NULL),(3,6,5,5) v(k,a,b,kept)")
    sameRows(completed(body("MIN_BY")), "SELECT * FROM VALUES (1,1,9,9),(2,NULL,NULL,NULL),(3,6,5,5) v(k,a,b,kept)")
    val noTies = body("MAX_BY").replace("GROUP BY", "WHERE (a <> 1 OR k <> 1) GROUP BY")
    sameRows(completed(noTies), noTies)
  }

  it("takes FIRST and LAST from opposite ends of one row order without changing NULL treatment") {
    sql("CREATE TABLE sgo_ends (k INT, a INT, b INT) USING DELTA")
    sql("INSERT INTO sgo_ends VALUES (1,NULL,8), (1,1,9), (1,9,1), (2,NULL,4)")
    val body = "SELECT k, FIRST_VALUE(a) AS a, FIRST_VALUE(b) AS b, FIRST_VALUE(a,true) AS nonnull, " +
      "LAST_VALUE(b) AS last_b FROM sgo_ends GROUP BY k"
    sameRows(completed(body), "SELECT * FROM VALUES (1,NULL,8,1,1),(2,NULL,4,NULL,4) v(k,a,b,nonnull,last_b)")
  }

  it("keeps the signed-zero payloads of sibling winners from the same row") {
    sql("CREATE TABLE sgo_zero (k INT, t INT, x STRING, y STRING) USING DELTA")
    sql("INSERT INTO sgo_zero VALUES (1,1,'0.0','-0.0'),(1,1,'-0.0','0.0'),(2,NULL,'0.0','0.0')")
    val query = "SELECT k,MAX_BY(a,t) a,MAX_BY(b,t) b FROM " +
      "(SELECT k,t,cast(x AS DOUBLE) a,cast(y AS FLOAT) b FROM sgo_zero) q GROUP BY k"
    val expected = "SELECT * FROM VALUES (1,'0.0','-0.0'),(2,NULL,NULL) z(k,a,b)"
    sql(s"CREATE MATERIALIZED VIEW sgo_zero_mv REFRESH POLICY INCREMENTAL STRICT AS $query")
    def check(): Unit = sameRows("SELECT k,cast(a AS STRING),cast(b AS STRING) FROM sgo_zero_mv", expected)
    check()
    sql("INSERT OVERWRITE sgo_zero VALUES (1,1,'-0.0','0.0'),(1,1,'0.0','-0.0'),(2,NULL,'0.0','0.0')")
    sql("REFRESH MATERIALIZED VIEW sgo_zero_mv")
    check()
    sql("REFRESH MATERIALIZED VIEW sgo_zero_mv FULL")
    check()
  }

  it("replays grouped and window offsets in the authored SQL even when an earlier grouped call changes length") {
    sql("CREATE TABLE sgo_offset (k INT, t INT, v STRING) USING DELTA")
    val q = "/* \ud83d\ude00 */ WITH g AS (SELECT k, max_by(v,t) AS x FROM sgo_offset GROUP BY k) " +
      "SELECT k,x,ROW_NUMBER() OVER (ORDER BY x) AS n FROM g"
    val chosen = StrictWindowOrder.inspect(spark, q, strict)
    chosen.offsets shouldBe Set(q.indexOf("max_by"), q.indexOf("ROW_NUMBER"))
    StrictWindowOrder.inspect(spark, q, strict, Some(chosen.offsets)) shouldBe chosen
    StrictWindowOrder.inspect(spark, q, strict, Some(Set.empty)).sql shouldBe q
    StrictWindowOrder.complete(spark, q, RefreshPolicy.Auto) shouldBe q
  }

  it("reuses the original shared precedence when the same source columns change ordinal positions") {
    sql("CREATE TABLE sgo_replay (k INT,t INT,a INT,b INT) USING DELTA")
    sql("INSERT INTO sgo_replay VALUES (1,1,1,9), (1,1,9,1)")
    val body = "SELECT k, MAX_BY(a,t) a, MAX_BY(b,t) b FROM sgo_replay GROUP BY k"
    val name = TableIdentifier("sgo_replay_mv")
    val ddl  = s"CREATE MATERIALIZED VIEW IF NOT EXISTS sgo_replay_mv REFRESH POLICY INCREMENTAL STRICT AS $body"
    sql(ddl)
    val initial = MvCatalog.lookupReadOnly(spark, name).get.querySql
    sql("ALTER TABLE sgo_replay ALTER COLUMN b FIRST")
    val fresh = StrictWindowOrder.inspect(spark, body, strict)
    fresh.sql should not be initial
    sql(ddl)
    MvCatalog.lookupReadOnly(spark, name).get.querySql shouldBe initial
    assertMvCorrect("sgo_replay_mv", "SELECT * FROM VALUES (1,9,1) v(k,a,b)")
  }

  it("leaves a total ranking, a mixed-direction pair, an unorderable payload and an approximate sketch alone") {
    sql("CREATE TABLE sgo_refuse (k INT, t INT, a INT, b INT, payload MAP<STRING,INT>) USING DELTA")
    def query(expr: String) = s"SELECT k, $expr FROM sgo_refuse GROUP BY k"
    val map                 = query("MAX_BY(payload,t) AS p")
    Seq(
      query("MAX_BY(a,struct(t,a)) AS a"),
      query("MAX_BY(a,t) AS a, MIN_BY(b,t) AS b"),
      map,
      query("PERCENTILE_APPROX(a,0.5) AS p")
    ).foreach { body =>
      StrictWindowOrder.complete(spark, body, strict) shouldBe body
    }
    val findings = TieOrder.findings(spark, sql(map).queryExecution.analyzed)
    findings.map(_.code) should contain(TieOrder.AggregateCode)
    findings.map(_.message).mkString should include("payload MAP")
  }
}
