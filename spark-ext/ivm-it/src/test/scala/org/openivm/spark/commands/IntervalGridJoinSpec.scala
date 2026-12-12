package org.openivm.spark.commands

import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class IntervalGridJoinSpec extends IvmParitySpecBase("interval-grid") with CdfMode {
  override protected def sparkMaster: String                 = "local[2]"
  override protected def extraSparkConf: Map[String, String] = Map("spark.sql.shuffle.partitions" -> "1")
  private val query                                          = """
    WITH keys AS (
      SELECT * FROM VALUES (1), (1), (2), (3), (4), (5), (CAST(NULL AS INT)) AS l(k)
    ), points AS (
      SELECT explode(sequence(0, 7)) AS i
    ), spans AS (
      SELECT k,a,b,v,SUM(v) OVER (PARTITION BY k) AS total FROM VALUES
        (1, 1, 2, 1), (1, 2, 3, 5), (1, 6, 6, NULL),
        (1, 6, 6, NULL), (2, 2, -3, 3), (2, 11, 5, 6),
        (3, 7, 0, 11), (3, 3, 4, 17), (4, 8, 11, 1),
        (4, NULL, 5, 0), (4, 0, NULL, 1), (NULL, 0, 7, 13)
      AS r(k,a,b,v)
    ), intervals AS (
      SELECT k, explode(sequence(a,b)) AS j, v, total FROM spans
    )
    SELECT l.k AS input_key, t.i, r.k AS matched_key, r.j, r.v, r.total
    FROM keys l CROSS JOIN points t LEFT JOIN intervals r ON l.k=r.k AND t.i=r.j
  """

  it("preserves duplicate intervals, gaps, descending ranges, nullable payloads and null extension on every column") {
    val reference = spark.sql(query)
    val result =
      IntervalGridJoin.rewrite(reference).getOrElse(fail(reference.queryExecution.optimizedPlan.toString)).rows
    assert(result.schema == reference.schema)
    assert(result.exceptAll(reference).take(1).isEmpty)
    assert(reference.exceptAll(result).take(1).isEmpty)
  }

  it("leaves non-unit grids, explicit steps, outer generators and extra predicates untouched") {
    for (
      other <- Seq(
        query.replace("sequence(0, 7)", "sequence(0, 7, 2)"),
        query.replace("sequence(0, 7)", "array(0, 1, 1, 2)"),
        query.replace("sequence(a,b)", "sequence(a,b,1)"),
        query.replace("explode(sequence(a,b))", "explode_outer(sequence(a,b))"),
        query.replace("r.total", "r.total, rand() AS random_value"),
        query.replace("l.k=r.k", "l.k<=>r.k"),
        query.replace("t.i=r.j", "t.i=r.j AND t.i < r.total")
      )
    ) assert(IntervalGridJoin.rewrite(spark.sql(other)).isEmpty, other)
  }

  it("can distribute compact spans before expansion without changing keys or multiplicities") {
    val base = query.substring(query.indexOf("SELECT"), query.indexOf("), points"))
    sql(s"CREATE TABLE grid_keys USING DELTA AS $base")
    val input  = spark.sql(query.replace(base, "SELECT * FROM grid_keys"))
    val before = spark.sessionState.conf.numShufflePartitions
    val spread = IntervalGridJoin.rewrite(input, unpartitioned = true).get
    assert(IntervalGridJoin.rewrite(input).get.writers == 1)
    assert(spread.writers == 2)
    val output = spread.rows
    assert(output.queryExecution.analyzed.exists(_.nodeName == "RepartitionByExpression"))
    assert(spark.sessionState.conf.numShufflePartitions == before)
    assert(output.schema == input.schema)
    assert(input.exceptAll(output).take(1).isEmpty)
    assert(output.exceptAll(input).take(1).isEmpty)
  }

  it("reads the current compaction budget without changing the table or session policy") {
    val session = spark.newSession()
    val enabled = "spark.databricks.delta.autoCompact.enabled"
    val files   = "spark.databricks.delta.autoCompact.minNumFiles"
    session.conf.set(enabled, "true")
    session.conf.set(files, "7")
    assert(IntervalGridJoin.writerBudget(session, 12) == 4)
    assert(IntervalGridJoin.writerBudget(session, 5) == 5)
    session.conf.set(files, "1")
    assert(IntervalGridJoin.writerBudget(session, 12) == 1)
    session.conf.set(enabled, "false")
    assert(IntervalGridJoin.writerBudget(session, 12) == 12)
    assert(session.conf.get(files) == "1")
  }

  it("does not split small bounded grids, partitioned targets, an unknown layout or a parallel join") {
    assert(IntervalGridJoin.rewrite(spark.sql(query), true).get.writers == 1)
    val input = spark.sql(query.replace("sequence(0, 7)", "sequence(0, 10000)"))
    assert(IntervalGridJoin.rewrite(input, false).get.writers == 1)
    assert(IntervalGridJoin.rewrite(input, throw new IllegalStateException("unknown")).get.writers == 1)
    val conf  = "spark.sql.shuffle.partitions"
    val saved = spark.conf.get(conf)
    try {
      spark.conf.set(conf, "2")
      assert(IntervalGridJoin.rewrite(input, true).get.writers == 1)
    } finally spark.conf.set(conf, saved)
  }
}
