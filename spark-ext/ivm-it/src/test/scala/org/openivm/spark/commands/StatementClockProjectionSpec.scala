package org.openivm.spark.commands

import org.openivm.spark.common.{MvCatalog, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class StatementClockProjectionSpec extends IvmParitySpecBase("statement-clock") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map("spark.openivm.profile.refresh" -> "true")

  private def clockSteps: Int =
    RefreshProfileCatalog.scanAll(spark).count(_.stepName == "full_refresh_clock_projection")

  private def hasProof(name: String): Boolean =
    MvCatalog
      .lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(name))
      .get
      .properties
      .contains(StatementClockProjection.Property)

  it("reuses stable ranked inputs but refreshes the timestamp and emits a full CDF for its consumers") {
    sql("CREATE TABLE c_skus (id BIGINT, zones STRING, region STRING) USING DELTA")
    sql("CREATE TABLE c_quotas (id BIGINT, n INT) USING DELTA")
    sql("INSERT INTO c_skus VALUES (1, 'a,b', 'east'), (2, 'c', 'west')")
    sql("INSERT INTO c_quotas VALUES (1, 21), (1, 29)")
    sql("CREATE MATERIALIZED VIEW c_s REFRESH POLICY INCREMENTAL STRICT AS SELECT * FROM c_skus")
    sql("CREATE MATERIALIZED VIEW c_q REFRESH POLICY INCREMENTAL STRICT AS SELECT * FROM c_quotas")
    val view = "c_clock"
    val query = """WITH skus AS (SELECT id, region, explode(split(zones, ',')) zone FROM c_s),
      |quotas AS (SELECT id, n, row_number() OVER (PARTITION BY id ORDER BY n DESC) rn FROM c_q),
      |ranked AS (SELECT s.id, s.region, s.zone, q.n, row_number() OVER (PARTITION BY s.id,s.zone ORDER BY q.n DESC) rn
      |           FROM skus s LEFT JOIN (SELECT * FROM quotas WHERE rn=1) q ON s.id=q.id)
      |SELECT id, zone, n, current_timestamp() AS generated FROM ranked WHERE rn=1
      |SORT BY region, zone""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY AUTO AS $query")
    assert(hasProof(view))
    val downstream = s"SELECT id, zone, generated FROM $view WHERE n IS NOT NULL"
    sql(s"CREATE MATERIALIZED VIEW c_child AS $downstream")

    def check(reuse: Boolean): Unit = {
      val before     = mvDataVersion(view)
      val old        = sql(s"SELECT DISTINCT generated FROM $view").collect().head.getTimestamp(0)
      val priorSteps = clockSteps
      refreshMv(view)
      val current = sql(s"SELECT DISTINCT generated FROM $view").collect()
      current.length shouldBe 1
      assert(current.head.getTimestamp(0).after(old))
      val expected = spark.sql(query).drop("generated")
      val actual   = spark.table(view).drop("generated")
      actual.exceptAll(expected).take(1) shouldBe empty
      expected.exceptAll(actual).take(1) shouldBe empty
      val changes = spark.read
        .format("delta")
        .option("readChangeFeed", "true")
        .option("startingVersion", before + 1)
        .load(mvDataLocation(view))
      changes.select("_change_type").collect().map(_.getString(0)).sorted.toList shouldBe
        List("delete", "delete", "delete", "insert", "insert", "insert")
      refreshMv("c_child")
      assertMvCorrect("c_child", downstream)
      clockSteps shouldBe priorSteps + (if (reuse) 1 else 0)
    }
    check(true)
    check(true)
    sql("INSERT INTO c_quotas VALUES (2,99)")
    refreshMv("c_q")
    check(false)
    check(true)
    val id      = spark.sessionState.sqlParser.parseTableIdentifier(view)
    val current = MvCatalog.lookup(spark, id).get
    MvCatalog.upsert(spark, current.copy(properties = current.properties - StatementClockProjection.Property))
    check(false)
    assert(hasProof(view))
    check(true)
    val key  = "spark.sql.session.timeZone"
    val prev = spark.conf.get(key)
    try {
      spark.conf.set(key, if (prev == "Europe/London") "Europe/Paris" else "Europe/London")
      check(false)
    } finally spark.conf.set(key, prev)
  }

  it("does not reuse rows that otherwise depend on the clock, session or nondeterministic expressions") {
    sql("CREATE TABLE clock_base (id BIGINT) USING DELTA")
    sql("CREATE MATERIALIZED VIEW clock_src AS SELECT * FROM clock_base")
    Seq(
      "SELECT id, current_timestamp() AS generated FROM clock_src WHERE id < unix_timestamp(current_timestamp())",
      "SELECT id, current_timestamp() AS generated, current_date() AS d FROM clock_src",
      "SELECT id, current_timestamp() AS generated, rand() AS r FROM clock_src",
      "SELECT id, current_timestamp() + INTERVAL 1 HOUR AS generated FROM clock_src",
      "SELECT id, current_timestamp() AS generated FROM clock_src LIMIT 1",
      "SELECT id, current_timestamp() AS generated, current_user() AS u FROM clock_src"
    ).zipWithIndex.foreach { case (raw, i) =>
      val query = raw.replace(
        "FROM clock_src",
        "FROM (SELECT id, row_number() OVER (PARTITION BY id ORDER BY id) rn FROM clock_src) s"
      )
      val name = "varying_" + i
      val plan = spark.sql(query).queryExecution.analyzed
      assert(
        StatementClockProjection
          .capture(
            spark,
            query,
            plan,
            CdfCreateSnapshots.capture(
              spark,
              Seq("default.clock_src"),
              Map("default.clock_src" -> spark.table("clock_src").schema),
              Nil,
              plan
            )
          )
          .isEmpty,
        name
      )
    }
  }
}
