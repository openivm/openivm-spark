package org.openivm.spark.commands

import org.openivm.spark.common.{FeatureGate, MvCatalog, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class ClockedUnionPartitionCdfSpec extends IvmParitySpecBase("union-clock") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.ProfileRefreshKey -> "true")

  it("finds changed window partitions across UNION ALL arms through both sides of each lookup") {
    sql("CREATE TABLE counts_a (d INT, k INT) USING DELTA")
    sql("CREATE TABLE counts_b (d INT, k INT) USING DELTA")
    sql("CREATE TABLE label_a (k INT, v STRING) USING DELTA")
    sql("CREATE TABLE label_b (k INT, v STRING) USING DELTA")
    sql("INSERT INTO counts_a VALUES (1,1),(1,1),(2,2),(NULL,1),(9,9)")
    sql("INSERT INTO counts_b VALUES (1,3),(3,4),(9,9)")
    sql("INSERT INTO label_a VALUES (1,'x'),(1,'x'),(2,'z')")
    sql("INSERT INTO label_b VALUES (3,'y')")
    def arm(tag: String) = s"""SELECT '$tag' tag, f.d, MAX(f.total) total, COUNT(DISTINCT l.v) matched
        |FROM (SELECT d, k, SUM(n) OVER (PARTITION BY d) AS total
        |      FROM (SELECT d, k, COUNT(*) n FROM counts_$tag GROUP BY d,k)) f
        |LEFT JOIN (SELECT DISTINCT k,v FROM label_$tag) l ON l.k = f.k
        |GROUP BY f.d""".stripMargin
    val query = arm("a") + " UNION ALL " + arm("b")
    val view  = "union_daily_counts"
    sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $query")
    val name = spark.sessionState.sqlParser.parseTableIdentifier(view)
    val meta = MvCatalog.lookup(spark, name).get
    meta.properties.contains(ClockedCdf.Property) shouldBe true
    val version = mvDataVersion(view)
    def check(): Unit = {
      refreshMv(view)
      assertMvCorrect(view, query)
    }
    sql("UPDATE label_a SET k=2 WHERE k=1")
    check()
    sql("DELETE FROM counts_b WHERE d=3")
    sql("UPDATE counts_a SET d=4 WHERE k=2")
    sql("INSERT INTO label_b VALUES (3,'z')")
    check()
    spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", version + 1)
      .load(mvDataLocation(view))
      .where("d = 9")
      .count() shouldBe 0L
  }

  it("reads a locked upstream feed once and preserves malformed text and both images") {
    sql("CREATE TABLE timed_source (k STRING, payload STRING) USING DELTA")
    sql("CREATE TABLE constant_source (id INT) USING DELTA")
    sql("INSERT INTO timed_source VALUES ('x', 'old'), (NULL, 'kept')")
    sql("INSERT INTO constant_source VALUES (1)")
    sql("CREATE MATERIALIZED VIEW timed_parent REFRESH POLICY INCREMENTAL STRICT AS SELECT * FROM timed_source")
    val query =
      """SELECT k, hex(payload) payload_hex, CAST(NULL AS TIMESTAMP) ts FROM timed_parent
        |UNION ALL
        |SELECT CAST('tick' AS STRING), CAST(id AS STRING), current_timestamp() FROM constant_source""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW clock_child REFRESH POLICY INCREMENTAL STRICT AS $query")
    def check(): Unit = {
      refreshMv("timed_parent")
      refreshMv("clock_child")
      val name    = spark.sessionState.sqlParser.parseTableIdentifier("clock_child")
      val saved   = MvCatalog.lookup(spark, name).get.properties(ClockedCdf.Property)
      val instant = java.time.Instant.parse(saved.takeWhile(_ != '|'))
      val micros  = org.apache.spark.sql.catalyst.util.DateTimeUtils.instantToMicros(instant)
      assertMvCorrect("clock_child", query.replace("current_timestamp()", s"timestamp_micros($micros)"))
    }
    sql("INSERT INTO timed_source VALUES ('y', CAST(X'80' AS STRING)), ('y', CAST(X'EFBFBD' AS STRING))")
    check()
    sql("SELECT payload_hex FROM clock_child WHERE k='y'").collect().map(_.getString(0)).toSet shouldBe
      Set("80", "EFBFBD")
    sql("UPDATE timed_source SET k = 'z' WHERE k = 'x'")
    sql("DELETE FROM timed_source WHERE hex(payload) = '80'")
    check()
    val steps = RefreshProfileCatalog.scanAll(spark).filter(_.viewName.endsWith("clock_child"))
    steps.exists(_.stepName == "clocked_locked_change_feed") shouldBe true
  }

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
    compactAndVacuum(s"delta.`${mvDataLocation("timed_union")}`")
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
    // More rows than the driver can collect as keys, but just one new tag.
    // All copies must survive and the write should stay a bounded overwrite.
    sql("INSERT INTO fixed_arm SELECT 'repeated', CAST(id AS INT), NULL FROM range(140000)")
    check()
    val steps = RefreshProfileCatalog.scanAll(spark).filter(_.viewName.endsWith("timed_union"))
    // Only the second refresh included every old tag (a, b and NULL).
    // The following two retained c, so their writes must stay filtered.
    steps.count(_.stepName == "clocked_tag_all_matched") shouldBe 1
    if (spark.version.startsWith("4.")) steps.count(_.stepName == "clock_file_replacement") shouldBe 1
    steps.count(_.stepName == "clocked_slice_replace") shouldBe 4
    steps.exists(_.stepName == "clocked_slice_relational") shouldBe false
    val unstamped = sqlText.replace("cast('a' AS STRING)", "cast(id AS STRING)")
    ClockedUnionPartition.plan(
      spark,
      sql(unstamped).queryExecution.analyzed,
      Seq("default.timed_arm", "default.fixed_arm"),
      java.time.Instant.now()
    ) shouldBe None
  }
}
