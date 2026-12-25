package org.openivm.spark.commands

import org.apache.spark.sql.Row
import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A filter on IN (SELECT ...) over a table that changes keeps the rows whose key the subquery returns, the semi join
  * it rewrites to. A refresh traces a change on either side of that join to the groups or window partitions it
  * reaches. NOT IN rewrites to a null-aware join instead, which the refresh refuses with a typed reason.
  */
class InSubqueryLookupCdfSpec extends IvmParitySpecBase("in-subquery-lookup") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")

  private val hash = "0123456789abcdef0123456789abcdef"

  private def create(view: String, query: String): Unit = {
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash') " +
        s"REFRESH POLICY INCREMENTAL STRICT AS $query"
    )
    assertMvCorrect(view, query)
  }

  private def refresh(view: String): Row =
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()

  private def maintains(view: String, query: String, changes: Seq[String]): Unit = {
    create(view, query)
    changes.foreach { change =>
      sql(change)
      withClue(s"after $change: ") {
        refresh(view).getAs[String]("outcome") shouldBe "incremental_executed"
        assertMvCorrect(view, query)
      }
    }
  }

  it("keeps groups of the keys an IN subquery selects, under LEFT JOINs and a lookup") {
    sql("CREATE TABLE isq_a_s (pk STRING, gid STRING) USING DELTA")
    sql("CREATE TABLE isq_a_inv (sk STRING, src STRING) USING DELTA")
    sql("CREATE TABLE isq_a_b (sk STRING, ck STRING) USING DELTA")
    sql("CREATE TABLE isq_a_c (pk STRING, num STRING) USING DELTA")
    sql("CREATE TABLE isq_a_p (num STRING, cls STRING) USING DELTA")
    sql("INSERT INTO isq_a_s VALUES ('s1', 'G-1'), ('s2', 'G-2'), ('s3', 'G-3')")
    sql("INSERT INTO isq_a_inv VALUES ('s1', 'x'), ('s2', 'x'), ('s2', 'y')")
    sql("INSERT INTO isq_a_b VALUES ('s1', 'c1'), ('s1', 'c2'), ('s2', 'c2')")
    sql("INSERT INTO isq_a_c VALUES ('c1', 't1'), ('c2', 't2')")
    sql("INSERT INTO isq_a_p VALUES ('t1', 'gold')")
    maintains(
      "isq_a_mv",
      """WITH scoped AS (SELECT s.* FROM isq_a_s s WHERE s.pk IN (SELECT sk FROM isq_a_inv)),
        |rel AS (
        | SELECT DISTINCT s.pk AS sk, s.gid, b.ck, c.num
        | FROM scoped s LEFT JOIN isq_a_b b ON s.pk = b.sk LEFT JOIN isq_a_c c ON b.ck = c.pk
        |),
        |grouped AS (SELECT sk, gid, COUNT(DISTINCT ck) AS members, MIN(num) AS num FROM rel GROUP BY sk, gid)
        |SELECT s.*, p.cls FROM grouped s LEFT JOIN isq_a_p p ON s.num = p.num""".stripMargin,
      Seq(
        "INSERT INTO isq_a_inv VALUES ('s3', 'x')",
        "DELETE FROM isq_a_inv WHERE sk = 's1'",
        "DELETE FROM isq_a_inv WHERE sk = 's2' AND src = 'y'",
        "DELETE FROM isq_a_inv WHERE sk = 's2'",
        "INSERT INTO isq_a_inv VALUES ('s1', 'y'), ('s9', 'x')",
        "INSERT INTO isq_a_s VALUES ('s9', 'G-9')",
        "UPDATE isq_a_b SET ck = 'c1' WHERE sk = 's2'",
        "UPDATE isq_a_c SET num = 't1' WHERE pk = 'c2'",
        "INSERT INTO isq_a_p VALUES ('t2', 'silver')",
        "DELETE FROM isq_a_s WHERE pk = 's3'"
      )
    )
  }

  it("keeps the latest row per key among the keys an IN subquery selects") {
    sql("CREATE TABLE isq_b_e (k STRING, ts INT, v INT) USING DELTA")
    sql("CREATE TABLE isq_b_keys (k STRING) USING DELTA")
    sql("INSERT INTO isq_b_e VALUES ('a', 1, 10), ('a', 2, 20), ('b', 1, 30), ('c', 5, 50)")
    sql("INSERT INTO isq_b_keys VALUES ('a'), ('b')")
    maintains(
      "isq_b_latest",
      """SELECT k, ts, v FROM (
        | SELECT e.k, e.ts, e.v, ROW_NUMBER() OVER (PARTITION BY e.k ORDER BY e.ts DESC, STRUCT(*)) AS rn
        | FROM isq_b_e e WHERE e.k IN (SELECT k FROM isq_b_keys)
        |) WHERE rn = 1""".stripMargin,
      Seq(
        "INSERT INTO isq_b_keys VALUES ('c')",
        "DELETE FROM isq_b_keys WHERE k = 'a'",
        "INSERT INTO isq_b_e VALUES ('b', 3, 31), ('d', 1, 1)",
        "UPDATE isq_b_e SET ts = 9 WHERE k = 'c'",
        "INSERT INTO isq_b_keys VALUES ('a'), ('d')"
      )
    )
  }

  it("fails closed with a typed reason when NOT IN filters by a table that changes") {
    sql("CREATE TABLE isq_c_e (k STRING, ts INT, v INT) USING DELTA")
    sql("CREATE TABLE isq_c_keys (k STRING) USING DELTA")
    sql("INSERT INTO isq_c_e VALUES ('a', 1, 10), ('a', 2, 20), ('b', 1, 30)")
    sql("INSERT INTO isq_c_keys VALUES ('b')")
    val query =
      """SELECT k, ts, v FROM (
        | SELECT e.k, e.ts, e.v, ROW_NUMBER() OVER (PARTITION BY e.k ORDER BY e.ts DESC, STRUCT(*)) AS rn
        | FROM isq_c_e e WHERE e.k NOT IN (SELECT k FROM isq_c_keys)
        |) WHERE rn = 1""".stripMargin
    val created = scala.util.Try(create("isq_c_latest", query))
    created.failed.foreach(e => e.getMessage should include("INCREMENTAL STRICT"))
    if (created.isSuccess) {
      sql("DELETE FROM isq_c_keys WHERE k = 'b'")
      val failure = intercept[Exception](refresh("isq_c_latest"))
      failure.getMessage should include("INCREMENTAL STRICT")
      sql("SELECT * FROM isq_c_latest").collect().map(_.getString(0)).toSet shouldBe Set("a")
    }
  }
}
