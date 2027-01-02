package org.openivm.spark.commands

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.catalyst.expressions.BloomFilterMightContain
import org.apache.spark.sql.catalyst.plans.logical.{Filter, LogicalPlan, Window}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A restriction to changed keys reads only their rows below the windows the keys partition, as an SCD over a long
  * history does, and returns exactly the rows of those keys.
  */
class RepairKeyPrefilterSpec extends IvmParitySpecBase("repair-key-prefilter") with CdfMode {
  // A test history is small: filter any input, as a production history of at least 1 GiB is.
  override protected def extraSparkConf: Map[String, String] = Map(UnionRepairKeys.PrefilterInputBytesKey -> "1")

  private def history: DataFrame = spark.sql(
    """WITH ranked AS (
      |  SELECT arm_id, t, state, ROW_NUMBER() OVER (PARTITION BY arm_id, t ORDER BY state DESC) AS tie FROM rkp_obs
      |), changes AS (
      |  SELECT arm_id, t, state, LAG(state) OVER (PARTITION BY arm_id ORDER BY t) AS prev FROM ranked WHERE tie = 1
      |), scd AS (
      |  SELECT arm_id, t, state, LEAD(t) OVER (PARTITION BY arm_id ORDER BY t) AS valid_to FROM changes
      |  WHERE prev IS NULL OR prev <> state
      |)
      |SELECT s.arm_id, s.t, s.state, s.valid_to, d.name FROM scd s LEFT JOIN rkp_dim d ON s.arm_id = d.arm_id""".stripMargin
  )

  /** Whether a window of `plan` reads its input through a Bloom filter of the keys. */
  private def prefiltered(plan: LogicalPlan): Boolean =
    plan
      .collect { case w: Window => w.child }
      .exists(_.exists {
        case f: Filter => f.condition.exists(_.isInstanceOf[BloomFilterMightContain])
        case _         => false
      })

  it("reads only the rows of NULL, repeated and moved keys below their windows, and returns exactly those keys") {
    spark.sql("CREATE TABLE rkp_obs (arm_id STRING, t BIGINT, state STRING) USING DELTA")
    spark.sql("CREATE TABLE rkp_dim (arm_id STRING, name STRING) USING DELTA")
    spark.sql("INSERT INTO rkp_obs SELECT CONCAT('arm', id % 50), id DIV 50, CAST(id % 3 AS STRING) FROM range(1000)")
    spark.sql("INSERT INTO rkp_obs VALUES (NULL, 1, 'x'), (NULL, 2, 'y'), ('arm7', 3, 'z'), ('arm7', 3, 'z')")
    spark.sql("UPDATE rkp_obs SET arm_id = 'arm_moved' WHERE arm_id = 'arm9' AND t = 5")
    spark.sql("INSERT INTO rkp_dim SELECT CONCAT('arm', id), CONCAT('m', id) FROM range(40)")
    val keys =
      spark.sql("SELECT * FROM VALUES ('arm7'), ('arm7'), (NULL), ('arm9'), ('arm_moved') AS k(arm_id)").persist()
    val expected = history.where("arm_id IS NULL OR arm_id IN ('arm7', 'arm9', 'arm_moved')")
    try {
      val restricted = UnionRepairKeys.restrict(history, keys)
      prefiltered(restricted.queryExecution.optimizedPlan) shouldBe true
      restricted.exceptAll(expected).count() shouldBe 0
      expected.exceptAll(restricted).count() shouldBe 0
      // A history smaller than the session's threshold sorts as quickly as the filter is built.
      spark.conf.set(UnionRepairKeys.PrefilterInputBytesKey, (1L << 30).toString)
      try prefiltered(UnionRepairKeys.restrict(history, keys).queryExecution.optimizedPlan) shouldBe false
      finally spark.conf.set(UnionRepairKeys.PrefilterInputBytesKey, "1")
    } finally keys.unpersist(blocking = true)
    // Keys that are not held in memory could be a query of their own: leave the plan as it is.
    prefiltered(UnionRepairKeys.restrict(history, keys).queryExecution.optimizedPlan) shouldBe false
  }
}
