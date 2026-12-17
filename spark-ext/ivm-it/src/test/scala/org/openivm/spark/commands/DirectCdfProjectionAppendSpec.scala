package org.openivm.spark.commands

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.catalyst.expressions.{Alias, Literal}
import org.apache.spark.sql.catalyst.plans.logical.Project
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.apache.spark.sql.types.DoubleType
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class DirectCdfProjectionAppendSpec extends IvmParitySpecBase("direct-cdf-projection-append") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.openivm.profile.refresh"         -> "true",
    AppendOnlyProjection.EnabledKey         -> "true",
    AppendOnlyProjection.CdfUnionEnabledKey -> "true",
    LeftJoinAffectedKeys.EnabledKey         -> "true"
  )
  it("appends bounded inserts to a public backing projection without compiling or duplicating consumed rows") {
    val source = "projection_src"
    val parent = "projection_parent"
    val child  = "projection_child"
    val query  = s"SELECT id, lower(payload) AS value FROM $source WHERE included"
    sql(s"CREATE TABLE $source (id BIGINT, payload STRING, included BOOLEAN) USING DELTA")
    sql(s"INSERT INTO $source VALUES (1, 'INITIAL', true)")
    sql(s"CREATE MATERIALIZED VIEW $parent REFRESH POLICY INCREMENTAL STRICT AS $query")
    sql(s"CREATE MATERIALIZED VIEW $child REFRESH POLICY INCREMENTAL STRICT AS SELECT id FROM $parent")
    for (id <- 2 to 3) {
      sql(s"INSERT INTO $source VALUES ($id, 'NEW', true), ($id, 'FILTERED', false)")
      refreshMv(parent)
      refreshMv(child)
      assertMvCorrect(parent, query)
      assertMvCorrect(child, s"SELECT id FROM ($query)")
    }
    val steps = sql("SHOW OPENIVM REFRESH PROFILE").collect().filter { row =>
      row.getAs[String]("view_name").endsWith(parent)
    }
    steps.count(_.getAs[String]("step_name") == "direct_cdf_projection_append") shouldBe 2
    steps.count(_.getAs[String]("step_name") == "generate_refresh_sql.compile") shouldBe 0

    sql(s"DELETE FROM $source WHERE id = 2")
    refreshMv(parent)
    refreshMv(child)
    assertMvCorrect(parent, query)
    assertMvCorrect(child, s"SELECT id FROM ($query)")
  }

  it("appends the preserved side with locked lookup snapshots and repairs lookup changes normally") {
    val facts        = "lookup_append_facts"
    val rawDimension = "lookup_append_raw_dim"
    val dimension    = "lookup_append_dim"
    val target       = "lookup_append_target"
    val query        = s"SELECT f.id, d.value FROM $facts f LEFT JOIN $dimension d ON f.k = d.k"
    sql(s"CREATE TABLE $facts (id BIGINT, k INT) USING DELTA")
    sql(s"CREATE TABLE $rawDimension (k INT, value STRING) USING DELTA")
    sql(s"INSERT INTO $facts VALUES (1, 1)")
    sql(s"INSERT INTO $rawDimension VALUES (1, 'a'), (1, 'b')")
    sql(s"CREATE MATERIALIZED VIEW $dimension REFRESH POLICY INCREMENTAL STRICT AS SELECT * FROM $rawDimension")
    sql(s"CREATE MATERIALIZED VIEW $target REFRESH POLICY INCREMENTAL STRICT AS $query")

    sql(s"INSERT INTO $facts VALUES (2, 1), (3, 2), (4, NULL)")
    refreshMv(target)
    assertMvCorrect(target, query)

    sql(s"INSERT INTO $rawDimension VALUES (2, 'new lookup')")
    refreshMv(dimension)
    sql(s"INSERT INTO $facts VALUES (5, 2)")
    refreshMv(target)
    assertMvCorrect(target, query)

    sql("SHOW OPENIVM REFRESH PROFILE").collect().count { row =>
      row.getAs[String]("view_name").endsWith(target) &&
      row.getAs[String]("step_name") == "direct_cdf_projection_append"
    } shouldBe 1
  }

  it("appends changed UNION ALL arms once and retains lookup and retraction repairs") {
    val first        = "union_append_first"
    val second       = "union_append_second"
    val third        = "union_append_third"
    val rawDimension = "union_append_raw_dim"
    val dimension    = "union_append_dim"
    val target       = "union_append_target"
    val consumer     = "union_append_consumer"
    val query =
      s"""WITH bag AS (
         |  SELECT id, k FROM default.$first UNION ALL SELECT id, k FROM $second
         |  UNION ALL SELECT id, k FROM default.$third UNION ALL SELECT id, k FROM default.$first
         |)
         |SELECT f.id, d.value FROM bag f LEFT JOIN $dimension d ON f.k = d.k""".stripMargin
    for (source <- Seq(first, second, third)) {
      sql(s"CREATE TABLE $source (id BIGINT, k INT) USING DELTA")
      sql(s"INSERT INTO $source VALUES (1, 1)")
    }
    sql(s"CREATE TABLE $rawDimension (k INT, value STRING) USING DELTA")
    sql(s"INSERT INTO $rawDimension VALUES (1, 'a'), (1, 'b')")
    sql(s"CREATE MATERIALIZED VIEW $dimension REFRESH POLICY INCREMENTAL STRICT AS SELECT * FROM $rawDimension")
    sql(s"CREATE MATERIALIZED VIEW $target REFRESH POLICY INCREMENTAL STRICT AS $query")
    sql(s"CREATE MATERIALIZED VIEW $consumer REFRESH POLICY INCREMENTAL STRICT AS SELECT id FROM $target")

    def refreshBoth(): Unit = {
      refreshMv(target)
      refreshMv(consumer)
      assertMvCorrect(target, query)
      assertMvCorrect(consumer, s"SELECT id FROM ($query)")
    }

    sql(s"INSERT INTO $first VALUES (2, 1), (2, 1), (3, NULL)")
    sql(s"INSERT INTO $third VALUES (2, 1), (4, 2)")
    refreshBoth()
    sql(s"INSERT INTO $second VALUES (5, 1)")
    refreshBoth()

    sql(s"INSERT INTO $rawDimension VALUES (2, 'new lookup')")
    refreshMv(dimension)
    sql(s"INSERT INTO $first VALUES (6, 2)")
    refreshBoth()

    sql(s"DELETE FROM $third WHERE id = 4")
    refreshBoth()

    val steps   = sql("SHOW OPENIVM REFRESH PROFILE").collect().filter(_.getAs[String]("view_name").endsWith(target))
    val appends = steps.filter(_.getAs[String]("step_name") == "direct_cdf_union_append")
    val rebound = steps
      .filter(_.getAs[String]("step_name") == "cdf_union_reuse_analysis")
      .map(_.getAs[String]("refresh_id"))
      .toSet
    appends should have size 2
    appends.forall(row => rebound(row.getAs[String]("refresh_id"))) shouldBe true
    val checked = steps.filter(_.getAs[String]("step_name") == "direct_cdf_union_checked_appends")
    checked should have size 1
    checked.head.getAs[String]("detail") should include("source_count=2;reused_logs=2")
    val checkedId    = checked.head.getAs[String]("refresh_id")
    val checkedSteps = steps.filter(_.getAs[String]("refresh_id") == checkedId).map(_.getAs[String]("step_name"))
    checkedSteps should not contain "cdf_commit_classify"
  }

  it("shares only identical checked UNION copies and preserves nullable bag rows") {
    val source    = "union_shared_source"
    val other     = "union_shared_other"
    val unchanged = "union_shared_unchanged"
    val target    = "union_shared_target"
    val consumer  = "union_shared_consumer"
    for (name <- Seq(source, other, unchanged)) {
      sql(s"CREATE TABLE $name (`Quoted_Payload` STRING, id BIGINT) USING DELTA")
      sql(s"INSERT INTO $name VALUES ('initial', 0), (NULL, NULL)")
    }
    val first = s"SELECT id, `Quoted_Payload` AS payload FROM $source WHERE id IS NULL OR id >= 0"
    val query = s"""$first
      |UNION ALL SELECT id, `Quoted_Payload` AS payload FROM $other
      |UNION ALL $first
      |UNION ALL SELECT id, `Quoted_Payload` AS payload FROM $source WHERE id > 7
      |UNION ALL SELECT id, `Quoted_Payload` AS payload FROM $unchanged""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW $target REFRESH POLICY INCREMENTAL STRICT AS $query")
    sql(s"CREATE MATERIALIZED VIEW $consumer REFRESH POLICY INCREMENTAL STRICT AS SELECT payload, id FROM $target")
    sql(s"INSERT INTO $source VALUES (NULL, NULL), ('new', 8), ('new', 8)")
    sql(s"INSERT INTO $other VALUES ('other', 3)")

    def refreshBoth(): Unit = {
      refreshMv(target)
      refreshMv(consumer)
      assertMvCorrect(target, query)
      assertMvCorrect(consumer, s"SELECT payload, id FROM ($query)")
    }
    refreshBoth()
    sql(s"DELETE FROM $source WHERE id = 8")
    refreshBoth()

    val steps  = sql("SHOW OPENIVM REFRESH PROFILE").collect().filter(_.getAs[String]("view_name").endsWith(target))
    val shared = steps.filter(_.getAs[String]("step_name") == "direct_cdf_union_shared_scans")
    shared should have size 1
    steps
      .filter(_.getAs[String]("refresh_id") == shared.head.getAs[String]("refresh_id"))
      .map(_.getAs[String]("step_name")) should contain("direct_cdf_union_append")
  }

  it("does not collapse native projections with floating literals that may encode different bits") {
    val table = "union_shared_bits"
    sql(s"CREATE TABLE $table (id BIGINT) USING DELTA")
    sql(s"INSERT INTO $table VALUES (1), (1)")
    val path = sql(s"DESCRIBE DETAIL $table").head().getAs[String]("location")
    val feed = spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", 1)
      .option("endingVersion", 1)
      .load(path)
      .select("id")

    def projected(bits: Long): DataFrame = {
      val child = feed.queryExecution.analyzed
      val value = Alias(Literal.create(java.lang.Double.longBitsToDouble(bits), DoubleType), "value")()
      StreamingDatasetAccess.ofRows(spark, Project(child.output :+ value, child))
    }
    def payloads(rows: DataFrame): Seq[Long] =
      rows.queryExecution.executedPlan
        .executeCollect()
        .map(row => java.lang.Double.doubleToRawLongBits(row.getDouble(1)))
        .toSeq
        .sorted

    val pairs = Seq(0L -> Long.MinValue, 0x7ff8000000000001L -> 0x7ff8000000000002L)
    for ((a, b) <- pairs) {
      val left  = projected(a)
      val right = projected(b)
      val rows  = left.union(right)
      SharedProjectionUnion.shareCheckedCdfCopies(rows, Seq(feed)) shouldBe None
      payloads(rows) shouldBe (payloads(left) ++ payloads(right)).sorted
      if (a == 0L) payloads(rows) shouldBe Seq(b, b, a, a)
    }
  }

}
