package org.openivm.spark.commands

import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.functions.{abs, coalesce, col, lit}
import org.openivm.spark.common.{FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A STRICT view that a STRING input feeds proves, on the first refresh of each driver and, where a build records the
  * proof, under each new build, that its stored rows are its definition's (#363). Spark adds the values of a FLOAT or
  * DOUBLE `SUM` or `AVG` in no fixed order, and a refresh sums a changed group again in another order than the
  * definition, so the two can differ in the last digits. The proof accepts such a value within what two orders of
  * adding its group's values can differ by, and compares groups, counts and every other value exactly (#563).
  */
class FloatingSumProofCdfSpec extends IvmParitySpecBase("floating-sum-proof") with CdfMode {

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey   -> "false",
    FeatureGate.StatePathKey               -> s"$warehouseDir/state",
    "spark.databricks.delta.stats.collect" -> "true"
  )

  private val hash = "0123456789abcdef0123456789abcdef"

  // The build a driver claims to be where a build records the proof (#481); every new driver proves it otherwise.
  private val BuildKey = "spark.openivm.test.maintenanceBuild"

  private def create(view: String, query: String): Unit =
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
        s"REFRESH POLICY INCREMENTAL STRICT AS $query"
    )

  private def refresh(view: String): String =
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head().getAs[String]("outcome")

  /** Refreshes `view` as the first refresh of a new driver of another build. */
  private def refreshUnder(build: String, view: String): String = {
    ExactTextCdf.forgetProofsForTesting()
    spark.conf.set(BuildKey, build)
    try refresh(view)
    finally spark.conf.unset(BuildKey)
  }

  /** Stores `values` in the rows of `view` that `where` selects, in a commit the view records as its own. */
  private def store(view: String, where: String, values: (String, Any)*): Unit = {
    val location = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get.location
    val set = values.map {
      case (column, value: Double) => s"$column = CAST('${java.lang.Double.toString(value)}' AS DOUBLE)"
      case (column, value)         => s"$column = $value"
    }
    CommandLocalState.withDmlBypass {
      sql(s"UPDATE delta.`$location` SET ${set.mkString(", ")} WHERE $where").collect()
    }
    acknowledgeTarget(view)
  }

  /** The result `finish` makes of adding `values` in an order that does not give `derived`. */
  private def otherOrder(values: Seq[Double], derived: Double)(finish: Double => Double = identity): Double =
    values.permutations
      .map(order => finish(order.foldLeft(0.0)(_ + _)))
      .find(_ != derived)
      .getOrElse(fail(s"every order of adding $values gives $derived"))

  private def single(query: String): Double = spark.sql(query).head().getDouble(0)

  private def values(query: String): Seq[Double] = spark.sql(query).collect().toSeq.map(_.getDouble(0))

  /** `view` holds the rows of `query`, exactly but for each column of `scales` other than `keys`, which may differ
    * by 1e-12 of the scale `scales` gives its group.
    */
  private def assertCorrect(view: String, query: String, keys: Seq[String], scales: String): Unit = {
    val expected      = spark.sql(query)
    val stored        = spark.table(view).select(expected.columns.toSeq.map(c => col(s"`$c`")): _*)
    val scale         = spark.sql(scales)
    val floating      = scale.columns.toSeq.filterNot(keys.contains)
    val (left, right) = (stored.drop(floating: _*), expected.drop(floating: _*))
    withClue(s"$view EXCEPT ALL <expected>: ")(left.exceptAll(right).count() shouldBe 0L)
    withClue(s"<expected> EXCEPT ALL $view: ")(right.exceptAll(left).count() shouldBe 0L)
    def on(a: String, b: String) = keys.map(k => col(s"$a.`$k`") <=> col(s"$b.`$k`")).reduce(_ && _)
    val joined                   = stored.as("s").join(expected.as("e"), on("s", "e")).join(scale.as("m"), on("s", "m"))
    joined.count() shouldBe expected.count()
    floating.foreach { c =>
      val (s, e) = (col(s"s.`$c`"), col(s"e.`$c`"))
      val close  = s.isNull && e.isNull || s.isNotNull && e.isNotNull && abs(s - e) <= col(s"m.`$c`") * 1e-12
      withClue(s"$view.$c: ")(joined.where(!coalesce(close, lit(false))).count() shouldBe 0L)
    }
  }

  it("refreshes a STRING-grouped DOUBLE sum whose refreshes left other last digits, on a new driver of a new build") {
    val (src, view) = ("fsp_natural_src", "fsp_natural")
    val query = s"SELECT event_date, region, COUNT(*) AS n, SUM(value) AS total FROM $src GROUP BY event_date, region"
    sql(
      s"CREATE TABLE $src (id BIGINT, region STRING, value DOUBLE, event_date DATE) USING DELTA " +
        "PARTITIONED BY (event_date, region)"
    )
    // Several files a partition, of values whose sum depends on the order it adds them in.
    def append(cycle: Int): Unit =
      sql(
        s"INSERT INTO $src SELECT /*+ REPARTITION(4) */ id, CONCAT('r', CAST(id % 3 AS STRING)), " +
          "SQRT(CAST(id AS DOUBLE)) * 1000.0 / 7.0 + 1.0E9 / (id + 3), " +
          s"DATE_ADD(DATE'2027-01-01', $cycle - CAST(id % 2 AS INT)) FROM range(${cycle * 1000L}, ${cycle * 1000L + 60})"
      )
    append(1)
    create(view, query)
    (2 to 4).foreach { cycle =>
      append(cycle)
      refresh(view) shouldBe "incremental_executed"
    }
    val rows = s"SELECT event_date, region, n, total FROM $view"
    withClue("the refreshes left no other last digits to prove: ") {
      spark.sql(rows).exceptAll(spark.sql(query)).count() should be > 0L
    }
    append(5)
    refreshUnder("fsp-natural", view) shouldBe "incremental_executed"
    assertCorrect(
      view,
      query,
      Seq("event_date", "region"),
      s"SELECT event_date, region, SUM(ABS(value)) AS total FROM $src GROUP BY event_date, region"
    )
  }

  it("refreshes a DOUBLE AVG and a FLOAT SUM and AVG stored in another order of adding them, a cancelling one too") {
    val (src, view) = ("fsp_kinds_src", "fsp_kinds")
    val query =
      s"SELECT region, COUNT(*) AS n, AVG(value) AS mean, SUM(f) AS fsum, AVG(f) AS fmean FROM $src GROUP BY region"
    sql(s"CREATE TABLE $src (id BIGINT, region STRING, value DOUBLE, f FLOAT) USING DELTA")
    // In 'c', another order of adding the values changes the sum by a whole unit, which is still far within what
    // their magnitudes let two orders differ by.
    sql(
      s"INSERT INTO $src VALUES (1, 'a', 0.1, 0.1), (2, 'a', 0.2, 0.2), (3, 'a', 0.3, 0.3), " +
        "(4, 'c', 1.0E16, 1.0E18), (5, 'c', 1.0, 1.0), (6, 'c', -1.0E16, -1.0E18)"
    )
    create(view, query)
    sql(s"INSERT INTO $src VALUES (7, 'b', 1.0, 1.0)")
    refresh(view) shouldBe "incremental_executed"

    def group(column: String, region: String) =
      values(s"SELECT CAST($column AS DOUBLE) FROM $src WHERE region = '$region' ORDER BY id")
    def derived(column: String, region: String) = single(s"SELECT $column FROM ($query) WHERE region = '$region'")
    def mean(column: String, region: String) = {
      val of = group(column, region)
      otherOrder(of, derived(if (column == "f") "fmean" else "mean", region))(_ / of.size)
    }
    store(view, "region = 'a'", "mean" -> mean("value", "a"))
    store(
      view,
      "region = 'c'",
      "mean"  -> mean("value", "c"),
      "fsum"  -> otherOrder(group("f", "c"), derived("fsum", "c"))(),
      "fmean" -> mean("f", "c")
    )
    sql(s"INSERT INTO $src VALUES (8, 'b', 2.0, 2.0)")
    refreshUnder("fsp-kinds", view) shouldBe "incremental_executed"
    assertCorrect(
      view,
      query,
      Seq("region"),
      s"SELECT region, AVG(ABS(value)) AS mean, SUM(ABS(CAST(f AS DOUBLE))) AS fsum, " +
        s"AVG(ABS(CAST(f AS DOUBLE))) AS fmean FROM $src GROUP BY region"
    )
  }

  it("refreshes a DOUBLE sum over a join to a STRING-labelled dimension stored in another order of adding it") {
    val (fact, dim, view) = ("fsp_join_fact", "fsp_join_dim", "fsp_join")
    val query =
      s"SELECT d.label, COUNT(*) AS n, SUM(f.amount) AS total FROM $fact f JOIN $dim d ON f.k = d.k GROUP BY d.label"
    sql(s"CREATE TABLE $dim (k INT, label STRING) USING DELTA")
    sql(s"CREATE TABLE $fact (id BIGINT, k INT, amount DOUBLE) USING DELTA")
    sql(s"INSERT INTO $dim VALUES (1, 'x'), (2, 'y'), (3, 'z')")
    sql(s"INSERT INTO $fact VALUES (1, 1, 0.1), (2, 1, 0.2), (3, 1, 0.3), (4, 2, 0.7)")
    create(view, query)
    sql(s"INSERT INTO $fact VALUES (5, 3, 1.5)")
    refresh(view) shouldBe "incremental_executed"

    val amounts = values(s"SELECT amount FROM $fact WHERE k = 1 ORDER BY id")
    store(
      view,
      "label = 'x'",
      "total" -> otherOrder(amounts, single(s"SELECT total FROM ($query) WHERE label = 'x'"))()
    )
    sql(s"INSERT INTO $fact VALUES (6, 2, 0.9)")
    refreshUnder("fsp-join", view) shouldBe "incremental_executed"
    assertCorrect(
      view,
      query,
      Seq("label"),
      s"SELECT d.label, SUM(ABS(f.amount)) AS total FROM $fact f JOIN $dim d ON f.k = d.k GROUP BY d.label"
    )
  }

  it("refreshes dataops fact_pipeline_run_daily's aggregate in another order of adding, and refuses a count off by 1") {
    val (src, view) = ("fsp_pipeline_job_events", "fsp_pipeline_run_daily")
    // The `daily` aggregate of dbt-openivm-insights-dataops fact_pipeline_run_daily over its `terminal_events`, from
    // a source that records fractional milliseconds.
    val query =
      s"""SELECT
         |  workspace_id, workspace_name, pipeline_name,
         |  CAST(job_end_date AS DATE) AS run_date,
         |  CAST(DATE_FORMAT(CAST(job_end_date AS DATE), 'yyyyMMdd') AS INT) AS date_key,
         |  COUNT(*) AS run_count,
         |  SUM(CASE WHEN job_status = 'Completed' THEN 1 ELSE 0 END) AS completed_run_count,
         |  SUM(CASE WHEN job_status = 'Failed' THEN 1 ELSE 0 END) AS failed_run_count,
         |  SUM(CASE WHEN job_status = 'Cancelled' THEN 1 ELSE 0 END) AS cancelled_run_count,
         |  SUM(CASE WHEN job_status IN ('Completed', 'Failed') THEN 1 ELSE 0 END) AS eligible_run_count,
         |  SUM(CAST(duration_ms AS DOUBLE)) AS duration_ms_sum,
         |  COUNT(duration_ms) AS duration_run_count,
         |  AVG(CAST(duration_ms AS DOUBLE)) AS average_duration_ms
         |FROM $src
         |WHERE job_end_time IS NOT NULL AND job_end_date IS NOT NULL
         |  AND job_status IN ('Completed', 'Failed', 'Cancelled')
         |GROUP BY workspace_id, workspace_name, pipeline_name, CAST(job_end_date AS DATE),
         |  CAST(DATE_FORMAT(CAST(job_end_date AS DATE), 'yyyyMMdd') AS INT)""".stripMargin
    sql(
      s"CREATE TABLE $src (workspace_id STRING, workspace_name STRING, item_id STRING, pipeline_name STRING, " +
        "job_instance_id STRING, job_status STRING, job_end_date TIMESTAMP, job_end_time TIMESTAMP, " +
        "duration_ms DOUBLE) USING DELTA"
    )
    def run(id: Int, pipeline: String, status: String, day: Int, duration: String): String =
      s"('w1', 'Workspace One', 'i-$pipeline', '$pipeline', 'j$id', '$status', " +
        s"TIMESTAMP'2027-01-0$day 10:00:00', TIMESTAMP'2027-01-0$day 10:05:00', $duration)"
    sql(
      s"INSERT INTO $src VALUES " + Seq(
        run(1, "load", "Completed", 1, "0.1"),
        run(2, "load", "Failed", 1, "0.2"),
        run(3, "load", "Completed", 1, "0.3"),
        run(4, "load", "Running", 1, "9.9"),
        run(5, "copy", "Completed", 1, "1234.567")
      ).mkString(", ")
    )
    create(view, query)
    sql(s"INSERT INTO $src VALUES ${run(6, "copy", "Cancelled", 2, "NULL")}")
    refresh(view) shouldBe "incremental_executed"

    val load = "pipeline_name = 'load' AND run_date = DATE'2027-01-01'"
    val durations = values(
      s"SELECT duration_ms FROM $src WHERE pipeline_name = 'load' AND job_status <> 'Running' ORDER BY job_instance_id"
    )
    def derived(column: String) = single(s"SELECT $column FROM ($query) WHERE $load")
    store(
      view,
      load,
      "duration_ms_sum"     -> otherOrder(durations, derived("duration_ms_sum"))(),
      "average_duration_ms" -> otherOrder(durations, derived("average_duration_ms"))(_ / durations.size)
    )
    sql(s"INSERT INTO $src VALUES ${run(7, "copy", "Completed", 2, "17.25")}")
    refreshUnder("fsp-pipeline", view) shouldBe "incremental_executed"
    val scales =
      s"""SELECT workspace_id, workspace_name, pipeline_name, CAST(job_end_date AS DATE) AS run_date,
         |  CAST(DATE_FORMAT(CAST(job_end_date AS DATE), 'yyyyMMdd') AS INT) AS date_key,
         |  SUM(ABS(duration_ms)) AS duration_ms_sum, AVG(ABS(duration_ms)) AS average_duration_ms
         |FROM $src
         |WHERE job_end_time IS NOT NULL AND job_end_date IS NOT NULL
         |  AND job_status IN ('Completed', 'Failed', 'Cancelled')
         |GROUP BY 1, 2, 3, 4, 5""".stripMargin
    assertCorrect(view, query, Seq("workspace_id", "workspace_name", "pipeline_name", "run_date", "date_key"), scales)

    // Integer columns stay exact: a count an earlier build got wrong by one run fails the proof.
    store(view, load, "completed_run_count" -> "completed_run_count + 1")
    val before = mvDataVersion(view)
    sql(s"INSERT INTO $src VALUES ${run(8, "copy", "Failed", 2, "3.5")}")
    intercept[AnalysisException](refreshUnder("fsp-pipeline-count", view)).getMessage should
      include("historical CDF text cut")
    mvDataVersion(view) shouldBe before
  }

  it("accepts a stored sum within what two orders of adding can differ by, and refuses a row's value just past it") {
    val (src, view) = ("fsp_bound_src", "fsp_bound")
    val query       = s"SELECT region, SUM(value) AS total FROM $src GROUP BY region"
    sql(s"CREATE TABLE $src (id BIGINT, region STRING, value DOUBLE) USING DELTA")
    // Whole numbers add exactly in any order, so every derivation gives each group the same sum.
    sql(
      s"INSERT INTO $src SELECT id, CONCAT('r', CAST(id % 2 AS STRING)), CAST(id * 37 % 1000 AS DOUBLE) " +
        "FROM range(0, 80)"
    )
    create(view, query)
    sql(s"INSERT INTO $src VALUES (1000, 'r1', 5.0)")
    refresh(view) shouldBe "incremental_executed"

    val group = spark.sql(s"SELECT COUNT(value), SUM(ABS(value)), SUM(value) FROM $src WHERE region = 'r0'").head()
    val (n, magnitude, sum) = (group.getLong(0), group.getDouble(1), group.getDouble(2))
    val k                   = (n - 1).toDouble * math.ulp(1.0) / 2
    val bound               = 2 * (k / (1 - k)) * magnitude / (1 - k / (1 - k))
    val (inside, outside)   = (sum + 0.9 * bound, sum + 1.1 * bound)
    FloatingSums.within(false, inside, sum, n, magnitude) shouldBe true
    FloatingSums.within(false, outside, sum, n, magnitude) shouldBe false

    // An extra row whose value is within the bound cannot be told from another order of adding the group's values.
    store(view, "region = 'r0'", "total" -> inside)
    sql(s"INSERT INTO $src VALUES (1001, 'r1', 6.0)")
    refreshUnder("fsp-inside", view) shouldBe "incremental_executed"

    // One just past it is no order's sum of the group's values, so STRICT refuses it before writing.
    store(view, "region = 'r0'", "total" -> outside)
    val before = mvDataVersion(view)
    sql(s"INSERT INTO $src VALUES (1002, 'r1', 7.0)")
    intercept[AnalysisException](refreshUnder("fsp-outside", view)).getMessage should include("historical CDF text cut")
    mvDataVersion(view) shouldBe before
  }
}
