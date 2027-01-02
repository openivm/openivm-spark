package org.openivm.spark.commands

import com.fasterxml.jackson.databind.ObjectMapper
import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** Delta stores an empty text partition value as NULL, so a filter built from computed values must look for NULL. */
class EmptyPartitionFilterCdfSpec extends IvmParitySpecBase("empty-partition-filter") with CdfMode {
  override protected def sparkMaster: String = "local[2]"
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey        -> "true",
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    FeatureGate.DeltaAutoCompactKey      -> "false",
    // These rows can still be stored from before such keys were refused.
    EmptyTextPartitions.Refuse   -> "false",
    "spark.sql.session.timeZone" -> "UTC"
  )

  private val json = new ObjectMapper()
  private val hash = "a1f3b5a7c9e1f3a5b7d9f1a3c5e7b9d1"

  private def compare(view: String, partition: String, query: String): Unit = {
    val expected = NetProjection.storedPartitions(spark.sql(query), Set(partition))
    val actual   = spark.table(view).selectExpr(expected.columns.toSeq: _*)
    withClue(s"extra and missing rows of $view: ") {
      actual.exceptAll(expected).collect().toSeq shouldBe empty
      expected.exceptAll(actual).collect().toSeq shouldBe empty
    }
  }

  private def check(view: String, key: String, partition: String, query: String): Unit = {
    compare(view, partition, query)
    val keys = spark.table(view).select(key)
    keys.distinct().count() shouldBe keys.count()
  }

  private def steps(view: String): Seq[String] =
    sql("SHOW OPENIVM REFRESH PROFILE")
      .collect()
      .toSeq
      .filter(_.getAs[String]("view_name").endsWith(view))
      .map(_.getAs[String]("step_name"))

  private def summarized(p: String, options: String): String =
    s"""WITH base AS (
       |  SELECT k, MAX_BY(NAMED_STRUCT('d', d, 'r', r), STRUCT(seq, *)) AS winner
       |  FROM ${p}_base $options GROUP BY k
       |), attrs AS (
       |  SELECT k, MAX_BY(value, STRUCT(seq, *)) AS value FROM ${p}_attrs $options GROUP BY k
       |)
       |SELECT b.k, a.value, b.winner.d AS d, b.winner.r AS r FROM base b LEFT JOIN attrs a ON b.k <=> a.k""".stripMargin

  private class Groups(p: String) {
    private var seq = 0

    def place(key: String, day: String, region: String): Unit = {
      seq += 1
      sql(s"INSERT INTO ${p}_base VALUES ('$key', DATE'$day', $region, $seq)").collect()
      ()
    }

    def touch(key: String): Unit = {
      seq += 1
      sql(s"INSERT INTO ${p}_attrs VALUES ('$key', $seq, 'value $seq')").collect()
      ()
    }

    def refresh(): Unit = {
      val receipt  = sql(s"REFRESH MATERIALIZED VIEW ${p}_mv EXPECT QUERY HASH '$hash' IF EXISTS").head()
      val evidence = json.readTree(RefreshEvidence.evidence(spark, s"${p}_mv", receipt.getString(4)))
      evidence.path("append_state").path("shape").asText() shouldBe "summarized"
      check(s"${p}_mv", "k", "r", summarized(p, ""))
    }

    sql(s"CREATE TABLE ${p}_base (k STRING, d DATE, r STRING, seq BIGINT) USING DELTA")
    sql(s"CREATE TABLE ${p}_attrs (k STRING, seq BIGINT, value STRING) USING DELTA")
    // Only a view of at least 64 files is read through a filter on its partitions.
    sql(
      s"INSERT INTO ${p}_base SELECT concat('k', id), date_add(DATE'2026-01-01', CAST(id AS INT)), " +
        "concat('r', CAST(id % 3 AS STRING)), 0 FROM range(96)"
    ).collect()
    sql(s"INSERT INTO ${p}_attrs SELECT concat('k', id), 0, 'original' FROM range(96)").collect()
    sql(
      s"CREATE MATERIALIZED VIEW ${p}_mv USING DELTA " +
        s"TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
        "PARTITIONED BY (d, r) REFRESH POLICY INCREMENTAL STRICT AS " +
        summarized(p, "WITH ('changeFeedMode'='log','skipChangeCommits'='true')")
    ).collect()
    touch("k90")
  }

  it("replaces a changed group whose region is empty") {
    val groups = new Groups("epf_changed")
    groups.place("k1", "2026-01-02", "''")
    groups.refresh()
    groups.touch("k1")
    groups.refresh()
  }

  it("moves a group from an empty region to a real one and back") {
    val groups = new Groups("epf_moved")
    groups.place("k1", "2026-01-02", "''")
    groups.refresh()
    groups.place("k1", "2026-01-02", "'r9'")
    groups.refresh()
    groups.place("k1", "2026-01-02", "''")
    groups.refresh()
    groups.touch("k1")
    groups.refresh()
  }

  it("moves a group from an empty region to NULL") {
    val groups = new Groups("epf_null")
    groups.place("k1", "2026-01-02", "''")
    groups.refresh()
    // On the same day the filter for the new row would find the old one as well.
    groups.place("k1", "2026-01-03", "NULL")
    groups.refresh()
    groups.place("k1", "2026-01-04", "''")
    groups.refresh()
  }

  it("keeps a group with an empty region and one with NULL apart") {
    val groups = new Groups("epf_both")
    groups.place("k1", "2026-01-02", "''")
    groups.place("k2", "2026-01-02", "NULL")
    groups.refresh()
    groups.touch("k1")
    groups.refresh()
    groups.touch("k2")
    groups.refresh()
    groups.touch("k1")
    groups.touch("k2")
    groups.refresh()
  }

  private class Projected(p: String) {
    private def query(options: String) = s"SELECT id, v, k FROM ${p}_s $options"

    def change(statement: String): Unit = {
      sql(statement).collect()
      refreshMv(s"${p}_mv")
      check(s"${p}_mv", "id", "k", query(""))
    }

    def nets: Int = steps(s"${p}_mv").count(_ == "calendar_projection_net")

    sql(s"CREATE TABLE ${p}_s (id INT, v INT, k STRING) USING DELTA")
    Seq(0, 100).foreach { first =>
      sql(s"INSERT INTO ${p}_s SELECT id + $first, 0, concat('k', id + $first) FROM range(100)").collect()
    }
    sql(
      s"CREATE MATERIALIZED VIEW ${p}_mv PARTITIONED BY (k) REFRESH POLICY INCREMENTAL STRICT AS " +
        query("WITH ('changeFeedMode'='cdf','skipChangeCommits'='false')")
    ).collect()
    change(s"INSERT INTO ${p}_s VALUES (1000, 0, ''), (1001, 0, NULL)")
  }

  it("replaces the projected rows of an empty partition value") {
    val rows = new Projected("epf_rows")
    rows.change("UPDATE epf_rows_s SET v = 1 WHERE k = ''")
    rows.change("UPDATE epf_rows_s SET k = 'k1' WHERE id = 1000")
    rows.change("UPDATE epf_rows_s SET k = '' WHERE id = 1000")
    rows.change("UPDATE epf_rows_s SET k = NULL, v = 2 WHERE id = 1000")
    rows.nets should be >= 4
  }

  it("replaces them among more changed partitions than a filter names") {
    val rows = new Projected("epf_wide")
    rows.change("UPDATE epf_wide_s SET v = 1 WHERE id < 70 OR k = ''")
    rows.nets shouldBe 1
  }

  // The latest pull stays the same, but its rows with an empty region change beside an equal one with NULL.
  Seq(
    "deleted from" -> "DELETE FROM %s WHERE r = ''",
    "changed in"   -> "UPDATE %s SET v = 1 WHERE r = ''",
    "repeated in"  -> "INSERT INTO %s VALUES (2, 5, 2, 0, '')"
  ).zipWithIndex.foreach { case ((name, change), i) =>
    it(s"keeps the exact copies of rows $name the latest pull") {
      val (src, view) = (s"epf_pull_$i", s"epf_pull_${i}_mv")
      val query =
        s"""WITH p AS (SELECT max(part) AS part FROM default.$src),
           | s AS (SELECT a.part, max(a.stamp) AS stamp FROM default.$src a JOIN p ON a.part = p.part GROUP BY a.part)
           | SELECT t.id, t.v, t.r FROM default.$src t JOIN s ON t.part = s.part AND t.stamp = s.stamp""".stripMargin
      def refresh(statement: String): Unit = {
        sql(statement).collect()
        refreshMv(view)
        compare(view, "r", query)
      }
      sql(s"CREATE TABLE $src (part INT, stamp INT, id INT, v INT, r STRING) USING DELTA")
      sql(s"INSERT INTO $src VALUES (1, 1, 1, 0, 'a'), (2, 5, 1, 0, 'a')").collect()
      sql(s"CREATE MATERIALIZED VIEW $view PARTITIONED BY (r) REFRESH POLICY INCREMENTAL STRICT AS $query").collect()
      refresh(s"INSERT INTO $src VALUES (2, 5, 2, 0, ''), (2, 5, 2, 0, NULL)")
      refresh(change.format(src))
      steps(view).count(_ == "latest_distinct_snapshot") shouldBe 2
    }
  }

  it("removes a deleted row with an empty partition value from a bounded sample") {
    sql("CREATE TABLE epf_any (id INT, r STRING) USING DELTA")
    sql("INSERT INTO epf_any VALUES (1, 'a')").collect()
    spark.conf.set(AnyRowsLimit.Enabled, "true")
    try
      sql(
        "CREATE MATERIALIZED VIEW epf_any_mv PARTITIONED BY (r) REFRESH POLICY INCREMENTAL STRICT AS " +
          "SELECT id, r FROM epf_any LIMIT 3"
      ).collect()
    finally spark.conf.unset(AnyRowsLimit.Enabled)
    Seq(
      Seq("INSERT INTO epf_any VALUES (2, ''), (3, NULL)"),
      // The source again holds as many rows as the view may, so the view has to hold them all.
      Seq("INSERT INTO epf_any VALUES (4, 'd')", "DELETE FROM epf_any WHERE r = ''")
    ).foreach { night =>
      night.foreach(sql(_).collect())
      refreshMv("epf_any_mv")
      check("epf_any_mv", "id", "r", "SELECT id, r FROM epf_any")
    }
    steps("epf_any_mv").count(_ == AnyRowsLimit.Step) shouldBe 2
  }
}
