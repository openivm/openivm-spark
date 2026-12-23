package org.openivm.spark.commands

import org.openivm.spark.common.{DeltaTableVersion, FeatureGate, MvCatalog, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class ClockedUnionPartitionCdfSpec extends IvmParitySpecBase("union-clock") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.ProfileRefreshKey -> "true")

  private def timedUnion(fixed: String, timed: String): String =
    s"""WITH live AS (
       | SELECT cast('a' AS STRING) tag, id, CAST(current_timestamp() AS TIMESTAMP) ts FROM $timed
       |)
       |SELECT tag,id,ts FROM (
       | SELECT * FROM $fixed
       | UNION ALL SELECT * FROM live
       |)""".stripMargin

  private def refreshAndCheck(view: String, query: String): Unit = {
    refreshMv(view)
    val meta    = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get
    val instant = java.time.Instant.parse(meta.properties(ClockedCdf.Property).takeWhile(_ != '|'))
    val micros  = org.apache.spark.sql.catalyst.util.DateTimeUtils.instantToMicros(instant)
    assertMvCorrect(view, query.replace("current_timestamp()", s"timestamp_micros($micros)"))
    meta.properties.contains(ForwardedClock.Property) shouldBe false
  }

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

  it("replaces a clocked branch and preserves overlapping tags, NULLs, duplicates and key moves") {
    sql("CREATE TABLE timed_arm (id INT) USING DELTA")
    sql("CREATE TABLE fixed_arm (tag STRING, id INT, ts TIMESTAMP) USING DELTA")
    sql("INSERT INTO timed_arm VALUES (1), (2)")
    sql("""INSERT INTO fixed_arm VALUES
          | ('a',4,TIMESTAMP '2000-01-01'),('b',5,NULL),('a',4,TIMESTAMP '2000-01-01'),(NULL,6,NULL)""".stripMargin)
    val sqlText = timedUnion(fixed = "fixed_arm", timed = "timed_arm")
    sql(s"CREATE MATERIALIZED VIEW timed_union REFRESH POLICY INCREMENTAL STRICT AS $sqlText")
    def check(): Unit = refreshAndCheck("timed_union", sqlText)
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

  it("rewrites a dense clocked arm file by file without triggering a compaction") {
    sql("CREATE TABLE dense_arm (id INT) USING DELTA")
    sql("CREATE TABLE light_arm (tag STRING, id INT, ts TIMESTAMP) USING DELTA")
    sql("INSERT INTO dense_arm SELECT CAST(id AS INT) FROM range(0, 40000, 1, 4)")
    // One file per tag. Adding every tag again lets the refresh replace the whole target.
    val tags = "INSERT INTO light_arm SELECT concat('t',id), CAST(id AS INT), NULL FROM range(0, 8, 1, 8)"
    sql(tags)
    val query = timedUnion(fixed = "light_arm", timed = "dense_arm")
    // CREATE and REFRESH need the same SQL settings. Both also run Delta's compaction hook,
    // which only counts files from a table's second commit onwards.
    val settings = Map(
      "spark.sql.shuffle.partitions"                   -> "8",
      "spark.sql.files.minPartitionNum"                -> "32",
      "spark.databricks.delta.autoCompact.enabled"     -> "true",
      "spark.databricks.delta.autoCompact.minNumFiles" -> "12"
    )
    MvCommandHelper.withSessionConf(spark, settings) {
      sql(s"CREATE MATERIALIZED VIEW dense_union REFRESH POLICY INCREMENTAL STRICT AS $query")
    }
    val start = mvDataVersion("dense_union")
    sql(tags)
    val measured = Seq("dense_arm", "light_arm").forall { name =>
      DeltaTableVersion.deltaLogOption(spark, name).get.update().checksumOpt.isDefined
    }
    MvCommandHelper.withSessionConf(spark, settings) { refreshAndCheck("dense_union", query) }
    val steps = RefreshProfileCatalog.scanAll(spark).filter(_.viewName.endsWith("dense_union"))
    steps.count(_.stepName == "clocked_tag_all_matched") shouldBe 1
    if (measured) {
      mvDataVersion("dense_union") shouldBe start + 1
      val files = sql(s"SELECT count(*) FROM delta.`${mvDataLocation("dense_union")}` GROUP BY input_file_name()")
        .collect()
        .map(_.getLong(0))
      // One writer for each of the four dense files, and one for up to three of the sixteen tiny ones.
      files.length shouldBe 10
      files.max shouldBe 10000L
    }
  }
}
