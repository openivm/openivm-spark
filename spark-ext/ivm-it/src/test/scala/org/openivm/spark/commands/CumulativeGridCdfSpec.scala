package org.openivm.spark.commands

import org.apache.spark.sql.catalyst.expressions.XxHash64
import org.apache.spark.sql.catalyst.plans.logical.{Filter, Join, OneRowRelation, Window}
import org.openivm.spark.common.{FeatureGate, MvCatalog, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class CumulativeGridCdfSpec extends IvmParitySpecBase("cumulative-grid") with CdfMode {
  override protected def sparkMaster: String = "local[2]"
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.openivm.profile.refresh" -> "true",
    FeatureGate.RepairLimitMinMsKey -> Long.MaxValue.toString,
    "spark.sql.ansi.enabled"        -> "false"
  )

  private val query = """
    WITH keys AS (SELECT k, z FROM grid_hours GROUP BY k, z),
    edges AS (
      SELECT * FROM grid_edges WHERE ord > 0
      UNION ALL SELECT * FROM grid_edges WHERE ord < 0
    ),
    running AS (
      SELECT *, SUM(weight) OVER (PARTITION BY k,z ORDER BY ord, lo, hi, bin, weight ROWS UNBOUNDED PRECEDING) AS n
      FROM edges
    ),
    histogram AS (
      SELECT k,z,bin,n,explode(sequence(lo,hi)) AS i FROM running
    ),
    starts AS (SELECT explode(sequence(0,2)) AS i),
    levels AS (SELECT explode(sequence(0,4)) AS t),
    grid AS (SELECT k,z,i,t FROM keys CROSS JOIN starts CROSS JOIN levels),
    counts AS (
      SELECT g.k,g.z,g.i,g.t,SUM(COALESCE(h.n,0)) AS hits FROM grid g
      LEFT JOIN histogram h ON g.k=h.k AND g.z=h.z AND g.i=h.i AND g.t>=h.bin
      GROUP BY g.k,g.z,g.i,g.t
    )
    SELECT c.k,c.z,c.i+1 AS hr,c.t,c.hits,f.tag FROM counts c
    JOIN grid_hours f ON c.k=f.k AND c.z=f.z AND c.i+1=f.hr
  """

  it("uses both CDF images for cumulative grids while preserving gaps, ties, nulls and fact multiplicities") {
    sql("CREATE TABLE grid_f(k STRING,z STRING,hr INT,tag STRING) USING DELTA")
    sql("CREATE TABLE grid_h(k STRING,z STRING,ord INT,lo INT,hi INT,bin INT,weight BIGINT) USING DELTA")
    sql("""INSERT INTO grid_f VALUES ('a','u',1,'x'),('a','u',1,'x'),('a','u',2,'y'),('b','u',2,'m'),
      ('b','u',3,'n'),('a','v',1,'stable'),(NULL,'v',1,'null')""")
    sql("""INSERT INTO grid_h VALUES ('a','u',1,0,1,-1,2),('a','u',2,0,0,0,3),('a','u',-3,0,1,3,-7),
      ('a','u',4,0,1,3,4),('b','u',1,1,1,2,5),('b','u',2,2,2,5,8),('b','u',3,2,2,NULL,9),
      ('a','v',1,0,0,0,NULL),(NULL,'v',1,0,0,0,10)""")
    val strict = "REFRESH POLICY INCREMENTAL STRICT"
    sql(s"CREATE MATERIALIZED VIEW grid_hours $strict AS SELECT * FROM grid_f")
    sql(s"CREATE MATERIALIZED VIEW grid_edges $strict AS SELECT * FROM grid_h")
    val rows      = sql(query)
    val rewritten = CumulativeGridJoin.rewrite(rows, true).getOrElse(fail(rows.queryExecution.optimizedPlan.toString))
    rewritten.rows.schema shouldBe rows.schema
    rewritten.writers shouldBe 2
    // The pair domain is redundant only when it contains every matching
    // fact. A restriction on tag can exclude other facts in the same group.
    def groupCount(frame: org.apache.spark.sql.DataFrame): Int =
      frame.queryExecution.optimizedPlan.collect { case a: org.apache.spark.sql.catalyst.plans.logical.Aggregate =>
        a
      }.size
    groupCount(rewritten.rows) shouldBe 0
    // The native initial load adds independent aliases on both key projections.
    val aliased = sql(
      query
        .replace("SELECT k, z FROM grid_hours", "SELECT k AS kk, z FROM grid_hours")
        .replace("SELECT k,z,i,t FROM keys", "SELECT kk,z,i,t FROM keys")
        .replace("SELECT g.k,g.z,g.i,g.t,", "SELECT g.k AS category,g.z,g.i AS slot,g.t,")
        .replace("g.k", "g.kk")
        .replace("c.k", "c.category")
        .replace("c.i+", "c.slot+")
        .replace("JOIN grid_hours f", "JOIN (SELECT k AS id,z,hr,tag FROM grid_hours) f")
        .replace("=f.k", "=f.id")
    )
    val initial = CumulativeGridJoin.rewrite(aliased, false).get.rows
    groupCount(initial) shouldBe 0
    initial.exceptAll(aliased).take(1) shouldBe empty
    aliased.exceptAll(initial).take(1) shouldBe empty
    val restricted = sql(query.replace("FROM grid_hours GROUP", "FROM grid_hours WHERE tag='x' GROUP"))
    val guarded    = CumulativeGridJoin.rewrite(restricted, false).get.rows
    groupCount(guarded) shouldBe 1
    guarded.exceptAll(restricted).take(1) shouldBe empty
    restricted.exceptAll(guarded).take(1) shouldBe empty
    rewritten.rows.exceptAll(rows).take(1) shouldBe empty
    rows.exceptAll(rewritten.rows).take(1) shouldBe empty
    // A folded parameter table can leave a zero-column cross join after expansion.
    val parameterized = sql(query + " CROSS JOIN (SELECT 1 AS step) p")
    val simplified    = CumulativeGridJoin.rewrite(parameterized, false).get.rows
    simplified.queryExecution.optimizedPlan.exists {
      case Join(_, _: OneRowRelation, _, None, _) => true
      case _                                      => false
    } shouldBe false
    simplified.exceptAll(rows).take(1) shouldBe empty
    rows.exceptAll(simplified).take(1) shouldBe empty
    val scope    = "xxhash64(k,z) = xxhash64('a','u')"
    val selected = CumulativeGridJoin.restrictInputs(rewritten.rows.where(scope))
    val windows  = selected.queryExecution.optimizedPlan.collect { case w: Window => w }
    windows.size shouldBe 2
    windows.foreach { w =>
      w.child.exists {
        case f: Filter => f.condition.exists(_.isInstanceOf[XxHash64])
        case _         => false
      } shouldBe true
    }
    selected.exceptAll(rows.where(scope)).take(1) shouldBe empty
    rows.where(scope).exceptAll(selected).take(1) shouldBe empty
    for (
      other <- Seq(
        query.replace("GROUP BY k, z", ""),
        query.replace("sequence(0,4)", "array(0,1,1,4)"),
        query.replace("g.t>=h.bin", "g.t>h.bin"),
        query.replace("c.i+1=f.hr", "c.i+c.t=f.hr"),
        query.replace("SUM(COALESCE", "try_sum(COALESCE"),
        query.replace("COALESCE(h.n,0)", "COALESCE(h.n,1)")
      )
    ) CumulativeGridJoin.rewrite(sql(other), false) shouldBe empty

    sql(s"CREATE MATERIALIZED VIEW curve $strict AS $query")
    def check(): Unit = {
      val start  = mvDataVersion("curve")
      val before = profiles
      refreshMv("curve")
      profiles shouldBe before + 1
      mvDataVersion("curve") shouldBe start + 1
      assertMvCorrect("curve", query)
      val cdf = spark.read
        .format("delta")
        .option("readChangeFeed", "true")
        .option("startingVersion", start + 1)
        .load(mvDataLocation("curve"))
      cdf.where("tag='stable'").count() shouldBe 0L
    }
    sql("UPDATE grid_h SET k='b',ord=8 WHERE k='a' AND ord=2")
    refreshMv("grid_edges")
    // The first refresh that could measure either repairs the grid, though its load allows a computation.
    spark.conf.set(FeatureGate.RepairLimitMinMsKey, "1")
    try check()
    finally spark.conf.set(FeatureGate.RepairLimitMinMsKey, Long.MaxValue.toString)
    sql("DELETE FROM grid_h WHERE k='b'")
    sql("UPDATE grid_f SET tag='new' WHERE k='a' AND z='u'")
    sql("INSERT INTO grid_f VALUES ('c','u',1,'empty')")
    refreshMv("grid_edges")
    refreshMv("grid_hours")
    check()
    def covered = RefreshProfileCatalog.scanAll(spark).count(_.stepName == "grid_target_covered")
    def replacements = RefreshProfileCatalog.scanAll(spark).count { step =>
      step.viewName.endsWith("curve") && step.stepName == "clock_file_replacement"
    }
    covered shouldBe 0
    replacements shouldBe 0
    val before = spark.table("curve").collect().toSeq
    val start  = mvDataVersion("curve")
    sql("UPDATE grid_f SET tag=concat(tag,'!')")
    refreshMv("grid_hours")
    val settings = Map(
      "spark.sql.shuffle.partitions"                   -> "8",
      "spark.sql.adaptive.enabled"                     -> "true",
      "spark.sql.adaptive.coalescePartitions.enabled"  -> "true",
      "spark.databricks.delta.autoCompact.enabled"     -> "true",
      "spark.databricks.delta.autoCompact.minNumFiles" -> "6"
    )
    val previous = settings.keys.map(k => k -> spark.conf.getOption(k)).toMap
    try {
      settings.foreach { case (k, v) => spark.conf.set(k, v) }
      CumulativeGridJoin.rewrite(sql(query), true).get.writers shouldBe 2
      CumulativeGridJoin.rewrite(sql(query), false).get.writers shouldBe 1
      refreshMv("curve")
      spark.conf.get("spark.sql.shuffle.partitions") shouldBe "8"
    } finally previous.foreach { case (k, v) => v.fold(spark.conf.unset(k))(x => spark.conf.set(k, x)) }
    covered shouldBe 1
    RefreshProfileCatalog.scanAll(spark).count(_.stepName == "grid_compact_writers") shouldBe 1
    assertMvCorrect("curve", query)
    val changes = spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", start + 1)
      .load(mvDataLocation("curve"))
    def images(kind: String) = changes
      .where(s"_change_type='$kind'")
      .drop("_change_type", "_commit_version", "_commit_timestamp")
      .collect()
      .toSeq
    images("delete") should contain theSameElementsAs before
    images("insert") should contain theSameElementsAs spark.table("curve").collect().toSeq

    // A prior partial overwrite can leave deletion vectors, which require
    // Delta's own write. The next complete grid has a clean file set.
    val clean = replacements
    sql("UPDATE grid_f SET tag=concat(tag,'?')")
    refreshMv("grid_hours")
    refreshMv("curve")
    covered shouldBe 2
    if (spark.version.startsWith("4.")) replacements shouldBe clean + 1
    assertMvCorrect("curve", query)

    // OPTIMIZE preserves the rows but VACUUM may remove the recorded files.
    // The following refresh must use the live target and its ordinary filter.
    val recorded = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier("curve")).get
    spark.sql(s"OPTIMIZE delta.`${recorded.location}` ZORDER BY (k)").collect()
    mvDataVersion("curve") should be > recorded.lastVersion
    StatementClockProjection.coversTarget(spark, recorded, "tag IS NOT NULL") shouldBe false
  }

  private def profiles = RefreshProfileCatalog.scanAll(spark).count(_.stepName == "window_cumulative_grid")
}
