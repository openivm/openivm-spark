package org.openivm.spark.commands

import org.openivm.spark.common.MvCatalog
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class ClockedUnionPartitionCdfSpec extends IvmParitySpecBase("union-clock") with CdfMode {
  it("replaces a clocked branch and preserves overlapping tags, NULLs, duplicates and key moves") {
    sql("CREATE TABLE timed_arm (id INT) USING DELTA")
    sql("CREATE TABLE fixed_arm (tag STRING, id INT, ts TIMESTAMP) USING DELTA")
    sql("INSERT INTO timed_arm VALUES (1), (2)")
    sql("""INSERT INTO fixed_arm VALUES
          | ('a',4,TIMESTAMP '2000-01-01'),('b',5,NULL),('a',4,TIMESTAMP '2000-01-01'),(NULL,6,NULL)""".stripMargin)
    val sqlText = """WITH live AS (
                    | SELECT cast('a' AS STRING) tag, id, CAST(current_timestamp() AS TIMESTAMP) ts FROM timed_arm
                    |)
                    |SELECT tag,id,ts FROM (
                    | SELECT * FROM fixed_arm
                    | UNION ALL SELECT * FROM live
                    |)""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW timed_union REFRESH POLICY INCREMENTAL STRICT AS $sqlText")
    val name = spark.sessionState.sqlParser.parseTableIdentifier("timed_union")
    def check(): Unit = {
      refreshMv("timed_union")
      val meta    = MvCatalog.lookup(spark, name).get
      val instant = java.time.Instant.parse(meta.properties(ClockedCdf.Property).takeWhile(_ != '|'))
      val micros  = org.apache.spark.sql.catalyst.util.DateTimeUtils.instantToMicros(instant)
      assertMvCorrect("timed_union", sqlText.replace("current_timestamp()", s"timestamp_micros($micros)"))
      meta.properties.contains(ForwardedClock.Property) shouldBe false
    }
    val start = mvDataVersion("timed_union")
    check()
    spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", start + 1)
      .load(mvDataLocation("timed_union"))
      .where("tag IS NULL OR tag <> 'a'")
      .count() shouldBe 0L
    sql("UPDATE fixed_arm SET tag='c' WHERE tag='b' OR tag IS NULL")
    sql("DELETE FROM timed_arm WHERE id=2")
    check()
    sql("DELETE FROM fixed_arm WHERE tag='a'")
    sql("INSERT INTO timed_arm VALUES (3)")
    check()
    val unstamped = sqlText.replace("cast('a' AS STRING)", "cast(id AS STRING)")
    ClockedUnionPartition.plan(
      spark,
      sql(unstamped).queryExecution.analyzed,
      Seq("default.timed_arm", "default.fixed_arm"),
      java.time.Instant.now()
    ) shouldBe None
  }
}
