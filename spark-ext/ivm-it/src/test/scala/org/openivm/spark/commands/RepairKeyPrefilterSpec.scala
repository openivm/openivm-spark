package org.openivm.spark.commands

import org.apache.spark.sql.DataFrame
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

  private def keyFiltered(filter: Filter): Boolean = filter.condition.exists(_.isInstanceOf[KeyFilter])

  /** Whether a window of `plan` reads its input through a filter of the keys. */
  private def belowWindows(plan: LogicalPlan): Boolean =
    plan
      .collect { case w: Window => w.child }
      .exists(_.exists {
        case f: Filter => keyFiltered(f)
        case _         => false
      })

  /** Whether `rows`, restricted to `keys`, is read through a filter of the keys anywhere. */
  private def filtered(rows: DataFrame, keys: DataFrame): Boolean =
    UnionRepairKeys.restrict(rows, keys).queryExecution.optimizedPlan.exists {
      case f: Filter => keyFiltered(f)
      case _         => false
    }

  private def sameRows(actual: DataFrame, expected: DataFrame): Unit = {
    actual.exceptAll(expected).count() shouldBe 0
    expected.exceptAll(actual).count() shouldBe 0
  }

  it("reads only the rows of NULL, repeated and moved keys below their windows, and returns exactly those keys") {
    spark.sql("CREATE TABLE rkp_obs (arm_id STRING, t BIGINT, state STRING) USING DELTA")
    spark.sql("CREATE TABLE rkp_dim (arm_id STRING, name STRING) USING DELTA")
    spark.sql("INSERT INTO rkp_obs SELECT CONCAT('arm', id % 50), id DIV 50, CAST(id % 3 AS STRING) FROM range(1000)")
    spark.sql("INSERT INTO rkp_obs VALUES (NULL, 1, 'x'), (NULL, 2, 'y'), ('arm7', 3, 'z'), ('arm7', 3, 'z')")
    spark.sql("UPDATE rkp_obs SET arm_id = 'arm_moved' WHERE arm_id = 'arm9' AND t = 5")
    spark.sql("INSERT INTO rkp_dim SELECT CONCAT('arm', id), CONCAT('m', id) FROM range(40)")
    val keys =
      spark.sql("SELECT * FROM VALUES ('arm7'), ('arm7'), (NULL), ('arm9'), ('arm_moved') AS k(arm_id)").persist()
    try {
      val restricted = UnionRepairKeys.restrict(history, keys)
      belowWindows(restricted.queryExecution.optimizedPlan) shouldBe true
      sameRows(restricted, history.where("arm_id IS NULL OR arm_id IN ('arm7', 'arm9', 'arm_moved')"))
      // A history smaller than the session's threshold sorts as quickly as the filter is built.
      spark.conf.set(UnionRepairKeys.PrefilterInputBytesKey, (1L << 30).toString)
      try filtered(history, keys) shouldBe false
      finally spark.conf.set(UnionRepairKeys.PrefilterInputBytesKey, "1")
    } finally keys.unpersist(blocking = true)
    // Keys that are not held in memory could be a query of their own: leave the plan as it is.
    filtered(history, keys) shouldBe false
  }

  it("keeps the plan for more than four key columns, keys a normalizing group, window or set derives, unequal types") {
    spark.sql("CREATE TABLE rkp_wide (a INT, b INT, c INT, d INT, e INT, v INT) USING DELTA")
    spark.sql("INSERT INTO rkp_wide SELECT id % 3, id % 5, id % 7, id % 11, id % 13, id FROM range(500)")
    val wide = spark.sql("SELECT * FROM VALUES (1, 2, 3, 4, 5) AS k(a, b, c, d, e)").persist()
    try filtered(spark.table("rkp_wide"), wide) shouldBe false
    finally wide.unpersist(blocking = true)

    // 0.0 and -0.0 form one group, partition or set member, whose key is one text, while below it they are two.
    spark.sql("CREATE TABLE rkp_float (d DOUBLE, v INT) USING DELTA")
    spark.sql("INSERT INTO rkp_float VALUES (0.0, 1), (-0.0, 2), (1.5, 3)")
    val text = spark.sql("SELECT * FROM VALUES ('0.0') AS k(k)").persist()
    try
      Seq(
        "SELECT CAST(d AS STRING) AS k, count(*) AS n FROM rkp_float GROUP BY d",
        "SELECT CAST(d AS STRING) AS k, sum(v) OVER (PARTITION BY d) AS n FROM rkp_float",
        "SELECT CAST(d AS STRING) AS k FROM (SELECT DISTINCT d FROM rkp_float)",
        "SELECT CAST(d AS STRING) AS k FROM (SELECT d FROM rkp_float INTERSECT SELECT d FROM rkp_float)"
      ).foreach(query => withClue(query)(filtered(spark.sql(query), text) shouldBe false))
    finally text.unpersist(blocking = true)

    // A collated group is one value above for strings that differ below.
    if (!spark.version.startsWith("3.")) {
      spark.sql("CREATE TABLE rkp_text (name STRING, v INT) USING DELTA")
      spark.sql("INSERT INTO rkp_text VALUES ('a', 1), ('A', 2)")
      val names = spark.sql("SELECT 'a' AS k").persist()
      val grouped = "SELECT CAST(name AS STRING) AS k, count(*) AS n FROM " +
        "(SELECT name COLLATE UTF8_LCASE AS name FROM rkp_text) GROUP BY name"
      try filtered(spark.sql(grouped), names) shouldBe false
      finally names.unpersist(blocking = true)
    }

    spark.sql("CREATE TABLE rkp_decimal (amount DECIMAL(38,18), v INT) USING DELTA")
    spark.sql("INSERT INTO rkp_decimal VALUES (1.25, 1), (2.5, 2)")
    val amounts = spark.sql("SELECT CAST(1.25 AS DECIMAL(10,2)) AS amount").persist()
    try {
      filtered(spark.table("rkp_decimal"), amounts) shouldBe false
      sameRows(UnionRepairKeys.restrict(spark.table("rkp_decimal"), amounts), spark.table("rkp_decimal").where("v = 1"))
    } finally amounts.unpersist(blocking = true)

    // Spark pads CHAR values before it compares them: 'ab' of a CHAR(5) equals 'ab' of a CHAR(10) in other bytes.
    spark.sql("CREATE TABLE rkp_char (c CHAR(5), v INT) USING DELTA")
    spark.sql("CREATE TABLE rkp_char_keys (c CHAR(10)) USING DELTA")
    spark.sql("INSERT INTO rkp_char VALUES ('ab', 1), ('cd', 2)")
    spark.sql("INSERT INTO rkp_char_keys VALUES ('ab')")
    val padded = spark.table("rkp_char_keys").persist()
    try filtered(spark.table("rkp_char"), padded) shouldBe false
    finally padded.unpersist(blocking = true)
  }

  it("fails, never drops rows, when the keys computed again after their cached blocks are lost differ") {
    spark.sql("CREATE TABLE rkp_lost (k STRING, t BIGINT) USING DELTA")
    spark.sql("INSERT INTO rkp_lost SELECT CONCAT('k', id % 20), id FROM range(400)")
    spark.sql("CREATE TABLE rkp_lost_keys (k STRING) USING DELTA")
    spark.sql("INSERT INTO rkp_lost_keys VALUES ('k1'), ('k2')")
    val rows = spark.sql("SELECT k, t, LAG(t) OVER (PARTITION BY k ORDER BY t) AS prev FROM rkp_lost")
    val keys = spark.table("rkp_lost_keys").persist()
    keys.count()
    val restricted = UnionRepairKeys.restrict(rows, keys)
    belowWindows(restricted.queryExecution.optimizedPlan) shouldBe true
    // The same keys computed again: the filter holds every one.
    keys.unpersist(blocking = true)
    sameRows(restricted, rows.where("k IN ('k1', 'k2')"))
    // A key the filter was not built from: stop, rather than lose its rows.
    spark.sql("INSERT INTO rkp_lost_keys VALUES ('k3')")
    val error = intercept[Exception](restricted.select("*").collect())
    Iterator
      .iterate[Throwable](error)(_.getCause)
      .takeWhile(_ != null)
      .exists(e => String.valueOf(e.getMessage).contains("its key filter does not hold")) shouldBe true
  }

  it("reads only the rows of wide keys: NULL struct fields, empty arrays, binary, NTZ and decimal(38)") {
    spark.sql(
      "CREATE TABLE rkp_nested (k STRUCT<a: INT, b: STRING, c: DECIMAL(38,18)>, " +
        "tags ARRAY<STRUCT<x: BIGINT, y: BINARY>>, at TIMESTAMP_NTZ, amount DECIMAL(38,18), t BIGINT) USING DELTA"
    )
    spark.sql(
      """INSERT INTO rkp_nested VALUES
        |(named_struct('a', 1, 'b', NULL, 'c', 1.5), array(), TIMESTAMP_NTZ '2026-01-01 00:00:00', 2.25, 1),
        |(named_struct('a', 1, 'b', NULL, 'c', 1.5), array(), TIMESTAMP_NTZ '2026-01-01 00:00:00', 2.25, 2),
        |(named_struct('a', 2, 'b', 'x', 'c', 1.5), array(named_struct('x', 1, 'y', X'01')),
        | TIMESTAMP_NTZ '2026-01-01 00:00:00', 2.25, 3),
        |(NULL, array(), NULL, NULL, 4),
        |(named_struct('a', 1, 'b', NULL, 'c', 1.5), array(named_struct('x', 2, 'y', X'')),
        | TIMESTAMP_NTZ '2026-01-01 00:00:00', 2.25, 5),
        |(named_struct('a', 1, 'b', NULL, 'c', 1.5), array(), TIMESTAMP_NTZ '2026-01-02 00:00:00', 2.25, 6)""".stripMargin
    )
    val rows = spark.sql(
      "SELECT k, tags, at, amount, t, LAG(t) OVER (PARTITION BY k, tags, at, amount ORDER BY t) AS prev FROM rkp_nested"
    )
    // The keys are not nullable where the table's are: they still hash as its rows do.
    val keys = spark
      .sql(
        "SELECT named_struct('a', 1, 'b', CAST(NULL AS STRING), 'c', CAST(1.5 AS DECIMAL(38,18))) AS k, " +
          "CAST(array() AS ARRAY<STRUCT<x: BIGINT, y: BINARY>>) AS tags, TIMESTAMP_NTZ '2026-01-01 00:00:00' AS at, " +
          "CAST(2.25 AS DECIMAL(38,18)) AS amount"
      )
      .persist()
    try {
      val restricted = UnionRepairKeys.restrict(rows, keys)
      belowWindows(restricted.queryExecution.optimizedPlan) shouldBe true
      sameRows(restricted, rows.where("t IN (1, 2)"))
    } finally keys.unpersist(blocking = true)
  }
}
