package org.openivm.spark.commands

import org.openivm.spark.common.MvCatalog
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class OrdinalSuffixCdfSpec extends IvmParitySpecBase("ordinal-suffix") with CdfMode {
  it("renumbers the suffix after an insertion, key movement or deletion and leaves earlier ranks intact") {
    sql("CREATE TABLE elapsed (day INT, duration INT) USING DELTA")
    sql("INSERT INTO elapsed VALUES (NULL,4),(1,10),(3,12),(3,21),(8,15)")
    val q  = """WITH g AS (SELECT day, SUM(duration) AS seconds FROM elapsed GROUP BY day)
      SELECT ROW_NUMBER() OVER (ORDER BY day) AS id, day, seconds FROM g"""
    val mv = "elapsed_by_day"
    sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS $q")
    val id       = spark.sessionState.sqlParser.parseTableIdentifier(mv)
    val baseline = MvCatalog.lookup(spark, id).get
    assertMvCorrect(mv, q)
    sql("INSERT INTO elapsed VALUES (3,1),(6,11)")
    refreshMv(mv)
    assertMvCorrect(mv, q)
    val change = spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", baseline.lastVersion + 1L)
      .load(baseline.location)
    change.where("id <= 2").count() shouldBe 0L
    change.where("id > 2").count() should be > 0L
    val beforeAppend = mvDataVersion(mv)
    sql("INSERT INTO elapsed VALUES (9,5)")
    refreshMv(mv)
    assertMvCorrect(mv, q)
    val appended = spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", beforeAppend + 1L)
      .load(baseline.location)
    appended.select("day", "_change_type").collect().map(row => row.getInt(0) -> row.getString(1)).toSeq shouldBe
      Seq(9 -> "insert")
    sql("UPDATE elapsed SET day=2 WHERE day=8")
    refreshMv(mv)
    assertMvCorrect(mv, q)
    sql("DELETE FROM elapsed WHERE day IS NULL OR day=3")
    refreshMv(mv)
    assertMvCorrect(mv, q)
  }

  it("propagates a lookup-only change and an empty tail to a consumer") {
    sql("CREATE TABLE releases (k STRING, fk INT) USING DELTA")
    sql("CREATE TABLE actions (fk INT, v INT) USING DELTA")
    sql("INSERT INTO releases VALUES (NULL,1),('a',1),('b',2),('c',2)")
    sql("INSERT INTO actions VALUES (1,9)")
    val q = """WITH a AS (SELECT fk, COUNT(*) AS n FROM actions GROUP BY fk)
      SELECT CAST(ROW_NUMBER() OVER (ORDER BY r.k, a.n) AS INT) AS rank_id, r.k, a.n
      FROM releases r LEFT JOIN a ON r.fk=a.fk"""
    sql(s"CREATE MATERIALIZED VIEW ranked REFRESH POLICY INCREMENTAL STRICT AS $q")
    sql(
      "CREATE MATERIALIZED VIEW active_ranks REFRESH POLICY INCREMENTAL STRICT AS SELECT rank_id,k FROM ranked WHERE n > 0"
    )
    def check(): Unit = {
      refreshMv("ranked")
      refreshMv("active_ranks")
      assertMvCorrect("ranked", q)
      assertMvCorrect("active_ranks", s"SELECT rank_id,k FROM ($q) t WHERE n > 0")
    }
    val meta = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier("ranked")).get
    sql("INSERT INTO actions VALUES (2,1)")
    check()
    val changes = spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", meta.lastVersion + 1L)
      .load(meta.location)
    changes.where("k IS NULL OR k='a'").count() shouldBe 0L
    sql("UPDATE releases SET k='aa' WHERE k='c'")
    check()
    sql("DELETE FROM releases WHERE fk=2")
    check()
  }

  it("keeps a fixed member out of a byte-exact suffix over changed partition winners") {
    sql("CREATE TABLE suffix_members(k STRING, revision INT) USING DELTA")
    sql("INSERT INTO suffix_members VALUES ('a',1),('z',1),(CAST(X'EFBFBD' AS STRING),1)")
    val query = """SELECT ROW_NUMBER() OVER (ORDER BY k) AS pos,k,revision FROM (
                  | SELECT *,ROW_NUMBER() OVER (PARTITION BY k ORDER BY revision DESC) AS rn FROM suffix_members
                  |) winners WHERE rn=1
                  |UNION ALL SELECT -1 AS pos,'z' AS k,0 AS revision""".stripMargin
    val mv = "suffix_winners"
    sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS $query")
    val start = mvDataVersion(mv)
    sql("INSERT INTO suffix_members VALUES ('z',2),(CAST(X'80' AS STRING),1)")
    refreshMv(mv)
    assertMvCorrect(mv, query)
    spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", start + 1L)
      .load(mvDataLocation(mv))
      .where("pos = -1 OR k = 'a'")
      .count() shouldBe 0L
  }

  it("rejects consumed ranks and missing or transformed ordering keys") {
    val g                  = "(SELECT k,count(*) n FROM VALUES(1),(2) t(k) GROUP BY k) g"
    val rank               = "ROW_NUMBER() OVER (ORDER BY k)"
    def analyze(q: String) = OrdinalSuffix.analyze(sql(q).queryExecution.analyzed)
    analyze(s"SELECT k, $rank AS id FROM $g").isDefined shouldBe true
    analyze(s"SELECT k, $rank + 1 AS id FROM $g") shouldBe None
    analyze(s"SELECT n, $rank AS id FROM $g") shouldBe None
    analyze(s"SELECT k, ROW_NUMBER() OVER (ORDER BY k + 1) AS id FROM $g") shouldBe None
    analyze(s"SELECT * FROM (SELECT k, $rank AS id FROM $g) t WHERE id=1") shouldBe None
    analyze(s"SELECT k, $rank AS id, $rank AS other FROM $g") shouldBe None
  }
}
