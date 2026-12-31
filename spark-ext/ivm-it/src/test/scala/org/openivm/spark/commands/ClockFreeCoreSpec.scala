package org.openivm.spark.commands

import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class ClockFreeCoreSpec extends IvmParitySpecBase("clock-free-core") with CdfMode {
  it("keeps an aggregate over a join independent of its clock projection and filter") {
    sql("CREATE TABLE cfcs_left (id INT, n INT) USING DELTA")
    sql("CREATE TABLE cfcs_right (id INT, kind STRING) USING DELTA")
    sql("INSERT INTO cfcs_left VALUES (1,4),(1,4),(2,NULL),(3,0)")
    sql("INSERT INTO cfcs_right VALUES (1,'x'),(1,'x'),(2,'y')")
    val query = """WITH params AS (SELECT current_timestamp() AS as_of),
      |core AS (SELECT kind, sum(n) AS total FROM cfcs_left l JOIN cfcs_right r ON l.id=r.id GROUP BY kind)
      |SELECT kind, total, as_of FROM core CROSS JOIN params WHERE as_of >= TIMESTAMP '2020-01-01'""".stripMargin
    val plan  = sql(query).queryExecution.analyzed
    val split = ClockFreeCore.split(spark, query, plan).getOrElse(fail(plan.treeString))
    split.coreSql.toLowerCase(java.util.Locale.ROOT) should not include "current_timestamp"
    val stored   = sql(split.coreSql)
    val pinned   = StreamingDatasetAccess.fromInternalRows(spark, stored.queryExecution.toRdd, stored.schema)
    val rebound  = split.bind(pinned.queryExecution.analyzed).get
    val micros   = 1660000000000000L
    val actual   = MaintainedReads.rowsOf(spark, ClockWindow.freeze(spark, rebound, micros).get)
    val expected = sql(query.replace("current_timestamp()", s"timestamp_micros($micros)"))
    actual.exceptAll(expected).count() shouldBe 0L
    expected.exceptAll(actual).count() shouldBe 0L
    split.bind(pinned.selectExpr("total", "kind").queryExecution.analyzed) shouldBe None
  }

  it("proves recovered core SQL only against the recorded source schema") {
    val name = "default.cfcs_recover"
    sql(s"CREATE TABLE $name USING DELTA AS SELECT 4 AS n")
    val schema = spark.table(name).schema
    val pinned = StreamingDatasetAccess.fromInternalRows(spark, spark.sparkContext.emptyRDD, schema)
    val query = s"""WITH core AS (SELECT SUM(n) AS total FROM $name)
      |SELECT total, current_timestamp() AS as_of FROM core""".stripMargin
    val inputs             = Map(name -> pinned)
    def bound(sql: String) = AppendOnlyProjection.analyzeWithResolvedSources(spark, sql, inputs, Map(name -> name))
    val parent             = bound(query).get
    sql(s"DROP TABLE $name")
    sql(s"CREATE TABLE $name USING DELTA AS SELECT 'new schema' AS replacement")
    ClockFreeCore.split(spark, query, parent) shouldBe None
    val recovered = ClockFreeCore.split(spark, query, parent, bound).get
    recovered.bind(bound(recovered.coreSql).get).isDefined shouldBe true
    ClockFreeCore.split(spark, query, parent, _ => None) shouldBe None
  }

  it("does not lift a clock filter through an aggregate or treat a data join as a singleton clock") {
    sql("CREATE TABLE cfcs_unsafe (id INT, stamp TIMESTAMP) USING DELTA")
    val queries = Seq(
      "SELECT id, COUNT(*) AS n FROM cfcs_unsafe WHERE stamp < current_timestamp() GROUP BY id",
      "SELECT l.id FROM cfcs_unsafe l JOIN (SELECT id,current_timestamp() AS t FROM cfcs_unsafe) r ON l.stamp<r.t"
    )
    queries.foreach(q => ClockFreeCore.split(spark, q, sql(q).queryExecution.analyzed) shouldBe None)
  }
}
