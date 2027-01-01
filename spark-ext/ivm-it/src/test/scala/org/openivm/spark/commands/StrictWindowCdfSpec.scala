package org.openivm.spark.commands

import org.apache.spark.OpenIvmCostCountBus
import org.apache.spark.scheduler.{SparkListener, SparkListenerEvent, SparkListenerJobStart}
import org.apache.spark.sql.{AnalysisException, DataFrame, SparkSession}
import org.apache.spark.sql.delta.actions.CommitInfo
import org.apache.spark.sql.execution.{QueryExecution, SparkPlan, SparkPlanInfo}
import org.apache.spark.sql.execution.adaptive.{AdaptiveSparkPlanExec, QueryStageExec}
import org.apache.spark.sql.execution.ui.{SparkListenerSQLAdaptiveExecutionUpdate, SparkListenerSQLExecutionStart}
import org.apache.spark.sql.util.QueryExecutionListener
import org.openivm.spark.common.{
  CdfWatermarkCatalog,
  DeltaCommitClassifier,
  DeltaTableVersion,
  FeatureGate,
  MvCatalog,
  MvMetadata,
  RefreshPolicy,
  RefreshProfileCatalog
}
import org.openivm.spark.executor.DistributedRowNumberExec
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import scala.collection.mutable

class StrictWindowCdfSpec extends IvmParitySpecBase("strict-window") with CdfMode {
  override protected def extraSparkConf: Map[String, String] =
    Map(FeatureGate.ProfileRefreshKey -> "true", FeatureGate.StateSyncAsyncEnabledKey -> "false")
  private val hash = "0123456789abcdef0123456789abcdef"
  private val strict =
    s"TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash') REFRESH POLICY INCREMENTAL STRICT"

  // A filter on the result can keep CDF sparse while still ranking every input group.
  private def refresh(
      view: String,
      query: String,
      stable: String,
      limit: Long = 5L,
      windows: Int = 1,
      netted: Boolean = false
  ): Unit = {
    val version     = mvDataVersion(view)
    val plans       = mutable.Map.empty[Long, SparkPlanInfo]
    val observed    = mutable.Map.empty[Long, Long]
    val rowMetrics  = Set("number of output rows", "shuffle records written")
    var largestPlan = 0
    val listener = new SparkListener with QueryExecutionListener {
      // Stage events can omit zero-valued accumulators. Read the actual SQL
      // metrics and match their IDs against the last plan for each execution.
      private def measure(node: SparkPlan): Unit = node match {
        case a: AdaptiveSparkPlanExec => measure(a.executedPlan)
        case s: QueryStageExec        => measure(s.plan)
        case other =>
          other.metrics.values.filter(_.name.exists(rowMetrics)).foreach(m => observed(m.id) = m.value)
          other.children.foreach(measure)
          other.subqueries.foreach(measure)
      }
      override def onSuccess(name: String, qe: QueryExecution, durationNs: Long): Unit = measure(qe.executedPlan)
      override def onFailure(name: String, qe: QueryExecution, error: Exception): Unit = ()
      override def onOtherEvent(event: SparkListenerEvent): Unit = event match {
        case s: SparkListenerSQLExecutionStart =>
          largestPlan = math.max(largestPlan, s.physicalPlanDescription.length)
          plans(s.executionId) = s.sparkPlanInfo
        case s: SparkListenerSQLAdaptiveExecutionUpdate =>
          largestPlan = math.max(largestPlan, s.physicalPlanDescription.length)
          plans(s.executionId) = s.sparkPlanInfo
        case _ => ()
      }
    }
    val sc = spark.sparkContext
    OpenIvmCostCountBus.drain(sc)
    sc.addSparkListener(listener)
    spark.listenerManager.register(listener)
    val result =
      try {
        val row = sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()
        OpenIvmCostCountBus.drain(sc)
        row
      } finally {
        spark.listenerManager.unregister(listener)
        sc.removeSparkListener(listener)
      }
    assertMvCorrect(view, query)
    def inputRows(n: SparkPlanInfo): Long =
      n.metrics.find(m => rowMetrics(m.name)) match {
        case Some(m) =>
          observed.getOrElse(m.accumulatorId, fail(s"Missing ${m.name} for ${n.simpleString} in $view"))
        case None if n.children.size == 1 || (n.nodeName == "Union" && n.children.nonEmpty) =>
          n.children.iterator.map(inputRows).sum
        case _ => fail(s"No input row metric for ${n.simpleString} in $view")
      }
    // Netting an input's change images (#544) sums over a window of those images alone, not over a ranking's input.
    def windowRows(n: SparkPlanInfo): Vector[Long] = {
      val below   = n.children.toVector.flatMap(windowRows)
      val ranking = Set("Window", "RepairWindow", DistributedRowNumberExec.NodeName)(n.nodeName)
      if (!ranking || n.simpleString.contains(" AS openivm_image_net_")) below
      else {
        n.children.size shouldBe 1
        inputRows(n.children.head) +: below
      }
    }
    val counts    = plans.valuesIterator.flatMap(windowRows).toVector
    val refreshId = result.getAs[String]("refresh_id")
    val taken     = RefreshProfileCatalog.scanAll(spark).filter(_.refreshId == refreshId)
    val steps     = taken.filter(_.stepName.startsWith("window"))
    // The repair nets the feeds itself. Staging their images would plan every feed for a copy nothing reads.
    taken.map(_.stepName) should not contain "change_images_staged"
    if (netted) taken.map(_.stepName) should contain("change_images_netted")
    val cdf = spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", version + 1)
      .load(mvDataLocation(view))
      .where(stable)
      .count()
    withClue(s"window inputs=$counts, stable CDF=$cdf, ${steps.map(s => s.stepName -> s.detail)}") {
      // windows = 0 proves an empty current input: every executed ranking reads no rows.
      if (windows == 0) all(counts) shouldBe 0L else counts.count(_ > 0) should be >= windows
      if (counts.nonEmpty) counts.max should be <= limit
      largestPlan should be < 1024 * 1024
      cdf shouldBe 0L
      result.getAs[String]("outcome") shouldBe "incremental_executed"
      result.getAs[String]("reason") shouldBe "window_partition_keys"
      steps.exists(_.stepName == "window_partition_keys") shouldBe true
      RefreshEvidence.evidence(spark, view, refreshId) should include("\"reason\":\"window_partition_keys\"")
    }
  }

  it("compares small window images without exchanges and keeps duplicate, NULL and signed zero changes") {
    val session = spark.newSession()
    session.conf.set("spark.sql.adaptive.enabled", "false")
    session.conf.set("spark.sql.shuffle.partitions", "4")
    // Supply signed zeros as stored rows. Spark can fold IF(..., -0.0, 0.0) into one literal.
    def staged(values: (Option[Long], Double)*) =
      session.createDataFrame(session.sparkContext.parallelize(values.toList, 4)).toDF("k", "v")
    val before  = staged(Some(0L) -> 0.0, Some(1L) -> 1.0, Some(1L) -> 1.0, Some(2L) -> 0.0, None -> 0.0)
    val after   = staged(Some(0L) -> 0.0, Some(1L) -> 1.0, Some(2L) -> -0.0)
    val changed = WindowActiveKeys.changedKeys(after, before, Seq("k"), compact = true)
    changed.collect().map(_.get(0)).toSeq should contain theSameElementsAs Seq[Any](null, 1L, 2L)
    changed.queryExecution.executedPlan.toString should not include "Exchange"
  }

  it("preserves exact statistics for small staged keys without estimating a truncated measurement") {
    val input = spark.range(5).selectExpr("CAST(id AS INT) k")
    val keys = org.apache.spark.sql.openivm.StreamingDatasetAccess.fromInternalRows(
      spark,
      input.queryExecution.toRdd.map(_.copy()),
      input.schema
    )
    val bounded = WindowPartitionKeys.measuredKeys(keys, 5L, 80L, 81L)
    bounded.queryExecution.optimizedPlan.stats.sizeInBytes shouldBe BigInt(80)
    bounded.queryExecution.optimizedPlan.stats.rowCount shouldBe Some(BigInt(5))
    bounded.collect().map(_.getInt(0)).sorted.toList shouldBe List(0, 1, 2, 3, 4)
    WindowPartitionKeys.measuredKeys(keys, 5L, 80L, 80L) should be theSameInstanceAs keys
    WindowPartitionKeys.measuredKeys(keys, 5L, 0L, 0L) should be theSameInstanceAs keys
  }

  it("uses the complete staged key reply without launching a second job to collect it") {
    import org.apache.spark.sql.catalyst.plans.logical.LocalRelation
    import org.apache.spark.sql.openivm.StreamingDatasetAccess
    import org.openivm.spark.optimizer.BroadcastBoundedSides
    val session = spark.newSession()
    session.conf.set("spark.sql.adaptive.enabled", "false")
    session.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
    session.conf.set(BroadcastBoundedSides.BudgetKey, "10485760")
    val keys             = session.range(0, 6, 1, 2).selectExpr("id % 3 AS k")
    val input            = keys.queryExecution.toRdd.map(_.copy())
    val (_, bytes, rows) = WindowPartitionKeys.stagedKeys(input, 1024L, keepKeys = true)
    rows.size shouldBe 6
    WindowPartitionKeys.stagedKeys(input, bytes, keepKeys = true)._3 shouldBe empty
    val skew = session.range(0, 300, 1, 2).where("id < 151").queryExecution.toRdd
    WindowPartitionKeys.stagedKeys(skew, 1048576L, keepKeys = true)._3 shouldBe empty
    val room                 = 1048576L
    val (count, _, retained) = WindowPartitionKeys.stagedKeys(skew, room, keepKeys = true, localRoom = room)
    count shouldBe 151L
    retained.map(_.getLong(0)).sorted shouldBe (0L until 151L)
    WindowPartitionKeys.stagedKeys(skew, room, keepKeys = false, localRoom = room)._3 shouldBe empty
    WindowPartitionKeys.stagedKeys(skew, room, keepKeys = true, localRoom = 65536L)._3 shouldBe empty
    val wide = session.range(4).selectExpr("repeat('x', 40000) as k").queryExecution.toRdd
    WindowPartitionKeys.stagedKeys(wide, room, keepKeys = true, localRoom = 131072L)._3 shouldBe empty
    val local = StreamingDatasetAccess.ofRows(session, LocalRelation(keys.queryExecution.analyzed.output, rows))
    val probe = session.range(0, 10, 1, 2).selectExpr("id AS k").join(local, Seq("k"), "left_semi")
    val sc    = session.sparkContext
    val group = "tiny-staged-build"
    sc.setJobGroup(group, group)
    try probe.collect().map(_.getLong(0)).sorted.toList shouldBe List(0L, 1L, 2L)
    finally sc.clearJobGroup()
    OpenIvmCostCountBus.drain(sc)
    sc.statusTracker.getJobIdsForGroup(group).length shouldBe 1
  }

  it("ships the built hash table only if it fits the execution-time budget") {
    import org.apache.spark.sql.execution.joins.BudgetedHashJoinExec
    import org.openivm.spark.optimizer.BroadcastBoundedSides
    val session = spark.newSession()
    session.conf.set("spark.sql.adaptive.enabled", "false")
    session.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
    val source = session.range(100).selectExpr("id AS k")
    val keys   = session.createDataFrame(Seq(Tuple1(1L), Tuple1(1L), Tuple1(2L))).toDF("k")
    Seq(10485760L, 128L, 1L).foreach { limit =>
      session.conf.set(BroadcastBoundedSides.BudgetKey, "10485760")
      val query = source.join(keys, Seq("k"), "left_outer")
      val join  = query.queryExecution.executedPlan.collectFirst { case j: BudgetedHashJoinExec => j }.get
      session.conf.set(BroadcastBoundedSides.BudgetKey, limit.toString)
      query.collect().length shouldBe 101
      join.metrics("numOutputRows").value shouldBe 101L
      join.metrics("fallback").value shouldBe (if (limit == 10485760L) 0L else 1L)
      join.metrics("dataSize").value should be <= limit
      if (limit == 10485760L) join.metrics("dataSize").value should be > 0L
    }
  }

  it("reads a build side of many partitions in one job, whether or not it fits the budget") {
    import org.apache.spark.sql.execution.joins.BudgetedHashJoinExec
    import org.openivm.spark.optimizer.BroadcastBoundedSides
    val session = spark.newSession()
    session.conf.set("spark.sql.adaptive.enabled", "false")
    session.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
    session.conf.set("spark.sql.defaultSizeInBytes", "1024")
    val source = session.range(0, 100, 1, 2).selectExpr("id AS k")
    val rows   = session.range(0, 50, 1, 200).selectExpr("id AS k")
    val keys   = session.createDataFrame(rows.rdd, rows.schema)
    val sc     = session.sparkContext
    // Every reply fits the smaller budget. Only their sum exceeds it.
    Seq(10485760L -> 0L, 512L -> 1L).foreach { case (limit, fallbacks) =>
      session.conf.set(BroadcastBoundedSides.BudgetKey, "10485760")
      val query = source.join(keys, Seq("k"), "left_semi")
      val join  = query.queryExecution.executedPlan.collectFirst { case j: BudgetedHashJoinExec => j }.get
      session.conf.set(BroadcastBoundedSides.BudgetKey, limit.toString)
      val group = s"budgeted-build-$limit"
      sc.setJobGroup(group, group)
      try query.collect().map(_.getLong(0)).sorted.toList shouldBe (0L until 50L).toList
      finally sc.clearJobGroup()
      org.apache.spark.OpenIvmCostCountBus.drain(sc)
      join.metrics("fallback").value shouldBe fallbacks
      // The rejected side is followed by one read of the other side, which exceeds the budget too.
      sc.statusTracker.getJobIdsForGroup(group).length should be <= 2 + fallbacks.toInt
    }
  }

  it("measures the build sides of one query together") {
    import org.apache.spark.sql.execution.joins.BudgetedHashJoinExec
    import org.openivm.spark.optimizer.BroadcastBoundedSides
    val s = spark.newSession()
    s.conf.set("spark.sql.adaptive.enabled", "false")
    s.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
    s.conf.set("spark.sql.defaultSizeInBytes", "1024")
    s.conf.set(BroadcastBoundedSides.BudgetKey, "10485760")
    // Each lookup waits until both of them have a job. Measured one after the other, the first times out.
    StrictWindowCdfSpec.jobs = new java.util.concurrent.CountDownLatch(2)
    def lookup = {
      val rows = s.range(0, 5, 1, 1).selectExpr("id AS k")
      s.createDataFrame(
        rows.rdd.mapPartitions { it =>
          if (!StrictWindowCdfSpec.jobs.await(60, java.util.concurrent.TimeUnit.SECONDS))
            throw new IllegalStateException("The other build side was not being measured")
          it
        },
        rows.schema
      )
    }
    val query =
      s.range(20).selectExpr("id AS k").join(lookup, Seq("k"), "left_semi").join(lookup, Seq("k"), "left_semi")
    val joins = query.queryExecution.executedPlan.collect { case j: BudgetedHashJoinExec => j }
    joins.size shouldBe 2
    val listener = new SparkListener {
      override def onJobStart(job: SparkListenerJobStart): Unit = StrictWindowCdfSpec.jobs.countDown()
    }
    OpenIvmCostCountBus.drain(s.sparkContext)
    s.sparkContext.addSparkListener(listener)
    try query.collect().map(_.getLong(0)).sorted.toList shouldBe (0L until 5L).toList
    finally s.sparkContext.removeSparkListener(listener)
    all(joins.map(_.metrics("fallback").value)) shouldBe 0L
  }

  it("broadcasts a few text or composite keys whatever the memory page size") {
    import org.apache.spark.sql.execution.joins.BudgetedHashJoinExec
    import org.openivm.spark.optimizer.BroadcastBoundedSides
    val session = spark.newSession()
    session.conf.set("spark.sql.adaptive.enabled", "false")
    session.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
    val budget = org.apache.spark.SparkEnv.get.memoryManager.pageSizeBytes.min(10485760L)
    session.conf.set(BroadcastBoundedSides.BudgetKey, budget.toString)
    val source = session.range(100).selectExpr("CAST(id AS STRING) AS k", "id AS n")
    val keys   = session.createDataFrame(Seq(("1", 1L), ("2", 2L))).toDF("k", "n")
    Seq(Seq("k"), Seq("k", "n")).foreach { on =>
      val query = source.join(keys.select(on.map(keys(_)): _*), on, "left_semi")
      val join  = query.queryExecution.executedPlan.collectFirst { case j: BudgetedHashJoinExec => j }.get
      query.collect().map(_.getString(0)).sorted.toList shouldBe List("1", "2")
      join.metrics("fallback").value shouldBe 0L
      join.metrics("dataSize").value should (be > 0L and be <= budget)
    }
  }

  it("ships only the matching rows of a lookup over the budget that a few rows probe") {
    import org.apache.spark.sql.execution.joins.BudgetedHashJoinExec
    import org.openivm.spark.optimizer.BroadcastBoundedSides
    val s = spark.newSession()
    s.conf.set("spark.sql.adaptive.enabled", "false")
    s.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
    s.range(8192)
      .selectExpr("IF(id % 64 = 0, NULL, CAST(id % 4096 AS STRING)) AS k", "id AS v", "repeat('a', 256) AS payload")
      .coalesce(1)
      .write
      .format("parquet")
      .saveAsTable("sw_large_lookup")
    // Two matches, a lookup without any, a NULL key and a duplicate.
    s.sql("SELECT * FROM VALUES ('1', 1L), ('1', 2L), ('none', 3L), (CAST(NULL AS STRING), 4L), ('7', 5L) t(k, n)")
      .write
      .format("parquet")
      .saveAsTable("sw_few_rows")
    val lookup = s.table("sw_large_lookup")
    val few    = s.table("sw_few_rows")
    val on     = few("k") === lookup("k") && lookup("v") > few("n")
    Seq("inner", "left_outer", "left_semi", "left_anti").foreach { how =>
      def query = few.join(lookup, on, how)
      s.conf.set(BroadcastBoundedSides.BudgetKey, "1048576")
      val q    = query
      val join = q.queryExecution.executedPlan.collectFirst { case j: BudgetedHashJoinExec => j }.get
      withClue(how) {
        val actual = q.collect().map(_.toString).sorted.toList
        // An inner join may build the smaller side, which fits as it is.
        join.metrics("fallback").value shouldBe 0L
        join.metrics("dataSize").value should (be > 0L and be <= 2 * 1048576L)
        s.conf.set(BroadcastBoundedSides.BudgetKey, "-1")
        actual shouldBe query.collect().map(_.toString).sorted.toList
      }
    }
  }

  it("counts serialized key and row bytes before broadcasting a wide text key") {
    import org.apache.spark.sql.execution.joins.BudgetedHashJoinExec
    import org.openivm.spark.optimizer.BroadcastBoundedSides
    val s = spark.newSession()
    s.conf.set("spark.sql.adaptive.enabled", "false")
    s.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
    s.conf.set("spark.sql.defaultSizeInBytes", "1")
    val key  = new scala.util.Random(407L).alphanumeric.take(73728).mkString
    val data = s.createDataFrame(Seq(Tuple1(key))).toDF("k")
    val keys = s.createDataFrame(data.rdd, data.schema)
    Seq(73744L -> 1L, 10485760L -> 0L).foreach { case (budget, fallbacks) =>
      s.conf.set(BroadcastBoundedSides.BudgetKey, budget.toString)
      val query = data.join(keys, Seq("k"), "left_semi")
      val join  = query.queryExecution.executedPlan.collectFirst { case j: BudgetedHashJoinExec => j }.get
      query.collect().map(_.getString(0)).toList shouldBe List(key)
      join.metrics("fallback").value shouldBe fallbacks
      if (fallbacks == 0L) join.metrics("dataSize").value should (be > 73744L and be <= budget)
      else join.metrics("dataSize").value shouldBe 0L
    }
  }

  it("shuffles compressed and underreported build sides without replaying a nested join") {
    import org.apache.spark.sql.execution.joins.BudgetedHashJoinExec
    import org.openivm.spark.optimizer.BroadcastBoundedSides

    val s = spark.newSession()
    s.conf.set("spark.sql.adaptive.enabled", "false")
    s.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
    s.conf.set("spark.sql.defaultSizeInBytes", "1024")
    val wide = s.range(8192).selectExpr("id % 1024 AS k", "repeat('a', 1024) AS payload")
    wide.coalesce(1).write.format("parquet").saveAsTable("sw_compressed_lookup")
    val compressed = s.table("sw_compressed_lookup")
    val unknown    = s.createDataFrame(wide.rdd, wide.schema)
    val nested     = unknown.join(unknown.select("k"), Seq("k"), "left_semi")
    val source     = s.range(2048).selectExpr("id AS k")
    Seq(compressed -> 1, nested -> 2).foreach { case (lookup, count) =>
      s.conf.set(BroadcastBoundedSides.BudgetKey, "65536")
      val query = source.join(lookup, Seq("k"), "left_outer")
      val joins = query.queryExecution.executedPlan.collect { case j: BudgetedHashJoinExec => j }
      joins.size shouldBe count
      val actual = s.createDataFrame(s.sparkContext.parallelize(query.collect().toIndexedSeq), query.schema)
      joins.foreach { j =>
        j.metrics("fallback").value shouldBe 1L
        j.metrics("dataSize").value shouldBe 0L
      }
      s.conf.set(BroadcastBoundedSides.BudgetKey, "-1")
      val expected = source.join(lookup, Seq("k"), "left_outer")
      actual.exceptAll(expected).count() shouldBe 0L
      expected.exceptAll(actual).count() shouldBe 0L
    }
  }

  it("finds historical owners through grouped period keys and a nullable customer lookup") {
    sql(
      "CREATE TABLE sw_seen (sku INT, host INT, sub STRING, yr INT, plan STRING, day_id INT, person STRING) USING DELTA"
    )
    sql("CREATE TABLE sw_people (sub STRING, person STRING) USING DELTA")
    sql("INSERT INTO sw_seen SELECT 5,id,CAST(id AS STRING),2023,'basic',50,CAST(id AS STRING) FROM range(30)")
    sql("INSERT INTO sw_people SELECT sub,CASE WHEN host=1 THEN '2' ELSE person END FROM sw_seen WHERE host<>9")
    val query = """WITH periods AS (
      | SELECT sku,host,sub,yr,plan,MIN(day_id) AS first_day FROM sw_seen GROUP BY sku,host,sub,yr,plan
      |), active AS (
      | SELECT *,MIN(first_day) OVER (PARTITION BY sku,host,sub,yr) AS first_yr,
      | MIN(first_day) OVER (PARTITION BY sku,host,sub) AS first_ever FROM periods
      |), identities AS (
      | SELECT DISTINCT sub,person FROM sw_people
      |), history AS (
      | SELECT sku,CONCAT('p:',person) AS who,MIN(day_id) AS first_seen FROM sw_seen GROUP BY sku,CONCAT('p:',person)
      |)
      |SELECT a.*,h.first_seen FROM active a LEFT JOIN identities i ON a.sub=i.sub
      |LEFT JOIN history h ON a.sku=h.sku AND h.who=CASE WHEN i.person IS NOT NULL THEN CONCAT('p:',i.person)
      | ELSE CONCAT('s:',i.sub) END""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW sw_first_days $strict AS $query")
    // Host 1 has no input change, but its customer acquired an earlier first day on host 2.
    sql("INSERT INTO sw_seen VALUES (5,2,'2',2022,'plus',3,'2')")
    refresh("sw_first_days", query, "host NOT IN (1,2)")
    sql("DELETE FROM sw_seen WHERE host=2")
    refresh("sw_first_days", query, "host NOT IN (1,2)")
    sql("UPDATE sw_people SET person='3' WHERE sub='1'")
    refresh("sw_first_days", query, "host <> 1", netted = true)
  }

  it("finds historical status keys through the preserved side of ranked lookups") {
    sql("CREATE TABLE sw_sensor_events(sensor INT,host INT,ts INT,kind STRING,active BOOLEAN) USING DELTA")
    sql("CREATE TABLE sw_sensors(sensor INT,label STRING,live BOOLEAN) USING DELTA")
    sql("CREATE TABLE sw_hosts(host INT,since INT,location STRING) USING DELTA")
    sql("INSERT INTO sw_sensor_events SELECT CAST(id AS INT),CAST(id AS INT),1,'blue',true FROM range(30)")
    sql("INSERT INTO sw_sensor_events VALUES (1,9,2,'blue',true),(1,9,3,'red',false),(2,9,4,'red',true)")
    sql("INSERT INTO sw_sensors VALUES (1,'one',true),(2,'two',false)")
    sql("INSERT INTO sw_hosts VALUES (9,2,'east')")
    val query = """WITH observed AS (
      |  SELECT sensor, host, ts, kind,
      |    sha2(to_json(named_struct('sensor',sensor,'kind',kind)),256) AS status_id,
      |    min(ts) OVER(PARTITION BY sensor) AS first_time
      |  FROM sw_sensor_events WHERE active
      |), ranked AS (
      |  SELECT *,row_number() OVER(PARTITION BY status_id ORDER BY ts DESC, struct(*)) AS position,
      |    count(*) OVER(PARTITION BY status_id) AS copies
      |  FROM observed
      |)
      |SELECT r.status_id,r.sensor,r.host,r.first_time,r.ts,r.copies,d.label,h.location
      |FROM ranked r
      |LEFT JOIN sw_sensors d ON r.sensor=d.sensor AND d.live
      |LEFT JOIN sw_hosts h ON r.host=h.host AND r.ts>=h.since
      |WHERE r.position=1""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW sw_status $strict AS $query")
    sql("UPDATE sw_hosts SET since=3,location='west' WHERE host=9")
    refresh("sw_status", query, "sensor NOT IN (1,2)", limit = 6)
    sql("DELETE FROM sw_sensor_events WHERE sensor=1 AND ts=2")
    sql("UPDATE sw_sensors SET live=true WHERE sensor=2")
    refresh("sw_status", query, "sensor NOT IN (1,2)", limit = 6)
  }

  it("uses the source partition and literal branch when a window count in a DISTINCT key changes") {
    Seq("a", "b").foreach { t =>
      sql(s"CREATE TABLE sw_bill_$t USING DELTA AS SELECT id customer, 4 units FROM range(80)")
    }
    val body = """WITH charges AS (
                 | SELECT 'a' product, customer, units FROM sw_bill_a
                 | UNION ALL SELECT 'b' product, customer, units FROM sw_bill_b
                 |)
                 |SELECT DISTINCT product,customer,total,n FROM (
                 | SELECT product,customer,
                 |   SUM(units) OVER(PARTITION BY product,customer ORDER BY units
                 |     ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) total,
                 |   COUNT(*) OVER(PARTITION BY product,customer) n
                 | FROM charges)""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW sw_reports $strict AS $body")
    sql("INSERT INTO sw_bill_a VALUES (5,8)")
    refresh("sw_reports", body, "customer<>5 OR product='b'", limit = 2)
    val steps                 = RefreshProfileCatalog.scanAll(spark).filter(_.viewName.endsWith("sw_reports"))
    def details(name: String) = steps.filter(_.stepName == name).map(_.detail)
    details("window_execution_scope") shouldBe Seq("scope=affected_partitions;changed_keys=1;selected_rows=1")
    details("window_selected_rows_stage") shouldBe Seq("rows=1")
    details("window_changed_keys_stage") shouldBe Seq("rows=1")
    sql("DELETE FROM sw_bill_a WHERE customer=5 AND units=4")
    refresh("sw_reports", body, "customer<>5 OR product='b'", limit = 1)
  }

  it("finds both owners across a ranked inner join without ranking the unaffected histories") {
    sql("CREATE TABLE sw_ops (op INT, client INT, step INT, ts INT, rev INT) USING DELTA")
    sql("INSERT INTO sw_ops SELECT id, id, 0, 0, 1 FROM range(100, 140)")
    sql("INSERT INTO sw_ops SELECT id + 100, id, 1, 1, 1 FROM range(100, 140)")
    sql("INSERT INTO sw_ops VALUES (1,1,0,1,1),(2,1,1,5,1),(3,1,1,8,1),(4,1,0,9,1),(5,NULL,0,1,1),(6,NULL,1,2,1)")
    val body = """WITH tagged AS (
                 |  SELECT *,MIN(ts) OVER (PARTITION BY op) started,
                 |    ROW_NUMBER() OVER (PARTITION BY op ORDER BY rev DESC, ts DESC, struct(*)) ver FROM sw_ops
                 |), attempts AS (
                 |  SELECT op, client, ts, started FROM tagged WHERE step=0 AND ver=1
                 |), choices AS (
                 |  SELECT t.op, t.ts, a.op owner,
                 |    ROW_NUMBER() OVER (PARTITION BY t.op ORDER BY a.ts DESC, a.op DESC) choice
                 |  FROM tagged t JOIN attempts a ON t.client <=> a.client AND t.started >= a.started
                 |  WHERE t.step=1 AND t.ver=1
                 |), paired AS (
                 |  SELECT op, owner, ROW_NUMBER() OVER (PARTITION BY owner ORDER BY ts DESC, op) pos
                 |  FROM choices WHERE choice=1
                 |)
                 |SELECT a.op, p.op latest FROM attempts a LEFT JOIN paired p ON p.owner=a.op AND p.pos=1""".stripMargin
    val view = "sw_routed_inner"
    sql(s"CREATE MATERIALIZED VIEW $view $strict AS $body")
    // A later attempt takes the last event from owner 1. A newer revision
    // moves a different event across the null-safe join edge.
    sql("INSERT INTO sw_ops VALUES (7,1,0,6,1),(2,NULL,1,5,2)")
    refresh(view, body, "op >= 100", limit = 16L)
    sql("DELETE FROM sw_ops WHERE op = 7 OR (op = 2 AND rev = 2)")
    refresh(view, body, "op >= 100", limit = 16L)
  }

  it("bounds every ranking and follows a changed lookup back to unchanged winners") {
    sql("CREATE TABLE sw_bids (slot INT, item INT, ts INT) USING DELTA")
    sql("CREATE TABLE sw_rates (item INT, since INT, until INT, category INT) USING DELTA")
    sql("CREATE TABLE sw_tags (category INT, team INT, rev INT) USING DELTA")
    sql("CREATE TABLE sw_teams (team INT, label STRING, rev INT) USING DELTA")
    sql("CREATE TABLE sw_names (item INT, label STRING, rev INT) USING DELTA")
    sql("INSERT INTO sw_bids SELECT id,id,10 FROM range(16)")
    sql("INSERT INTO sw_bids VALUES (NULL,40,10),(-1,41,10)")
    sql("INSERT INTO sw_rates SELECT id,0,NULL,id FROM range(16)")
    sql("INSERT INTO sw_tags SELECT id,id,1 FROM range(16)")
    sql("INSERT INTO sw_teams SELECT id,concat('T',id),1 FROM range(16)")
    sql("INSERT INTO sw_names SELECT id,concat('N',id),1 FROM range(16)")
    val query = """WITH bids AS (
      | SELECT *,ROW_NUMBER() OVER(PARTITION BY slot ORDER BY ts DESC,item) rn FROM sw_bids
      |), matches AS (
      | SELECT b.slot,b.item,r.category,ROW_NUMBER() OVER(PARTITION BY b.slot ORDER BY r.since DESC,r.category) rn
      | FROM bids b LEFT JOIN (SELECT * FROM sw_rates WHERE category>=0) r
      |   ON b.item=r.item AND b.ts>=r.since AND b.ts<COALESCE(r.until,100)
      | WHERE b.rn=1
      |), tags AS (
      | SELECT *,ROW_NUMBER() OVER(PARTITION BY category ORDER BY rev DESC,team) rn FROM sw_tags
      |), teams AS (
      | SELECT *,ROW_NUMBER() OVER(PARTITION BY team ORDER BY rev DESC,label) rn FROM sw_teams
      |), names AS (
      | SELECT *,ROW_NUMBER() OVER(PARTITION BY item ORDER BY rev DESC,label) rn FROM sw_names
      |)
      |SELECT COALESCE(CAST(m.slot AS STRING),'-1') AS id,t.label AS team,n.label AS item_name
      |FROM matches m LEFT JOIN tags g ON g.category=m.category AND g.rn=1
      |LEFT JOIN teams t ON t.team=g.team AND t.rn=1
      |LEFT JOIN names n ON n.item=m.item AND n.rn=1 WHERE m.rn=1""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW sw_prices $strict AS $query")
    val child = "SELECT id,team FROM sw_prices WHERE item_name IS NOT NULL"
    sql(s"CREATE MATERIALIZED VIEW sw_price_copy $strict AS $child")
    // The later rate no longer passes the lookup filter. The unchanged bid
    // must pick the replacement despite its earlier effective date.
    sql("UPDATE sw_rates SET category=-1 WHERE item=1")
    sql("INSERT INTO sw_rates VALUES (1,-1,NULL,3)")
    refresh("sw_prices", query, "id <> '1'", windows = 5)
    refreshMv("sw_price_copy")
    assertMvCorrect("sw_price_copy", child)
    val version = mvDataVersion("sw_prices")
    sql("INSERT INTO sw_bids VALUES (1,9,5)")
    refreshMv("sw_prices")
    mvDataVersion("sw_prices") shouldBe version
    refreshMv("sw_prices")
    mvDataVersion("sw_prices") shouldBe version
    sql("UPDATE sw_teams SET label='changed' WHERE team=3")
    refresh("sw_prices", query, "id NOT IN ('1','3')")
    sql("UPDATE sw_bids SET slot=17 WHERE slot=1")
    sql("DELETE FROM sw_tags WHERE category=3")
    refresh("sw_prices", query, "id NOT IN ('1','3','17')")
    refreshMv("sw_price_copy")
    assertMvCorrect("sw_price_copy", child)

    // Two partitions share the same projected key and identical old rows. The
    // signed CDF must cancel exactly one copy when only one gets a match.
    val start = mvDataVersion("sw_prices")
    sql("INSERT INTO sw_rates VALUES (40,0,NULL,4)")
    refresh("sw_prices", query, "id <> '-1'")
    assertSignedFeed("sw_prices", start, "id <=> '-1'")
  }

  private def assertSignedFeed(view: String, start: Long, affected: String, exactChanges: Boolean = false): Unit = {
    val path     = mvDataLocation(view)
    val end      = mvDataVersion(view)
    val previous = spark.read.format("delta").option("versionAsOf", start).load(path)
    val current  = spark.read.format("delta").option("versionAsOf", end).load(path)
    val feed = spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", start + 1)
      .option("endingVersion", end)
      .load(path)
    feed.where(s"NOT ($affected)").count() shouldBe 0L
    def images(kinds: String) = feed.where(s"_change_type IN ($kinds)").selectExpr(current.columns.toSeq: _*)
    def sameRows(left: DataFrame, right: DataFrame): Unit = {
      left.exceptAll(right).count() shouldBe 0L
      right.exceptAll(left).count() shouldBe 0L
    }
    val added   = images("'insert','update_postimage'")
    val removed = images("'delete','update_preimage'")
    sameRows(previous.union(added), current.union(removed))
    if (exactChanges) {
      sameRows(added, current.exceptAll(previous))
      sameRows(removed, previous.exceptAll(current))
    }
  }

  it("publishes complete keyed replacements to a child even when data-column CDF is disabled") {
    val setting = "spark.databricks.delta.replaceWhere.dataColumnsWithCDF.enabled"
    val parent  = "sw_slice"
    val child   = "sw_copy"
    sql("CREATE TABLE sw_facts(id INT, day_id INT, amount INT, score INT) USING DELTA")
    sql("CREATE TABLE sw_lookup(id INT, bonus INT, cutoff INT) USING DELTA")
    sql("INSERT INTO sw_facts VALUES (1,1,1,1),(2,2,2,2),(3,3,3,3),(4,1,4,4)")
    sql("INSERT INTO sw_lookup VALUES (1,10,10),(2,20,10),(3,30,10)")
    val query = """WITH j AS (
      | SELECT DATE_ADD(DATE '2026-01-01',day_id) AS d,amount+COALESCE(bonus,0) AS v,score
      | FROM sw_facts f LEFT JOIN sw_lookup l ON f.id=l.id AND score<=cutoff
      |)
      |SELECT d,v,ROW_NUMBER() OVER (PARTITION BY d ORDER BY score,v) AS rn,
      |SUM(v) OVER (PARTITION BY d ORDER BY score ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS total
      |FROM j""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW $parent $strict AS $query")
    sql(s"CREATE MATERIALIZED VIEW $child $strict AS SELECT d,v,rn,total FROM $parent")
    def guarded(view: String) =
      MvCommandHelper.withSessionConf(
        spark,
        Map("spark.databricks.delta.merge.deletionVectors.persistent" -> "false")
      ) {
        sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()
      }
    def configured = spark.sessionState.conf.getAllConfs.get(setting)
    def rejectWrite(): Unit = {
      val before = mvDataVersion(parent)
      val caller = configured
      var writer = Option.empty[SparkSession]
      val failure = intercept[AnalysisException] {
        CommandConcurrencyInjection.withAfterRefreshCollect {
          val isolated = SparkSession.active
          assert(isolated ne spark)
          writer = Some(isolated)
          // Have Delta reject the data-column predicate inside save, before committing.
          isolated.conf.set("spark.databricks.delta.replaceWhere.dataColumns.enabled", "false")
        }(guarded(parent))
      }
      failure.getMessage should include("non-partition column")
      writer.get.sessionState.conf.getAllConfs.get(setting) shouldBe caller
      configured shouldBe caller
      mvDataVersion(parent) shouldBe before
    }
    def check(day: String, selected: Int): Unit = withClue(s"day=$day setting=$configured") {
      def metadata(name: String) = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(name)).get
      val prior                  = metadata(parent)
      val cursors                = RefreshCommitEvidence.cursors(spark, parent, prior)
      val binding                = RefreshCommitEvidence.binding(prior, cursors)
      val ends = prior.sourceTables.sorted.map { source =>
        val end = DeltaTableVersion.requireLatest(spark, source)
        if (cursors(source) == end) "" else end.toString
      }
      val before  = mvDataVersion(parent)
      val caller  = configured
      val receipt = guarded(parent)
      receipt.getAs[String]("outcome") shouldBe "incremental_executed"
      receipt.getAs[String]("reason") shouldBe "window_partition_keys"
      val steps = RefreshProfileCatalog.scanAll(spark).filter(_.refreshId == receipt.getAs[String]("refresh_id"))
      steps.map(_.stepName) should contain("window_slice_replace")
      steps.filter(_.stepName == "window_execution_scope").map(_.detail) shouldBe
        Seq(s"scope=affected_partitions;changed_keys=1;selected_rows=$selected")
      configured shouldBe caller
      mvDataVersion(parent) shouldBe before + 1
      val head = DeltaTableVersion.requireSnapshot(spark, prior.location)
      val commit = head.deltaLog
        .getChanges(head.version, failOnDataLoss = true)
        .next()
        ._2
        .collectFirst { case info: CommitInfo =>
          info
        }
        .get
      val refreshId = DeltaCommitClassifier.refreshIdField(receipt.getAs[String]("refresh_id"))
      // The slice's one write is the refresh's final one, which recovery may publish if the refresh stops (#389).
      commit.userMetadata shouldBe Some(
        s"${DeltaCommitClassifier.WindowCdfCommit};b=$binding;mv=${head.metadata.id};id=$refreshId;x=${ends.mkString(",")}" +
          s";${DeltaCommitClassifier.FinalCommitField}=1"
      )
      RefreshCommitEvidence.provenBase(spark, prior, binding, cursors, head).map(_.version) shouldBe Some(before)
      assertMvCorrect(parent, query)
      assertSignedFeed(parent, before, s"d <=> DATE '$day'", exactChanges = true)
      guarded(child).getAs[String]("outcome") shouldBe "incremental_executed"
      assertMvCorrect(child, query)
      RefreshCommitEvidence.cursors(spark, child, metadata(child)).values.toSet shouldBe Set(head.version)
      configured shouldBe caller
    }
    val saved = configured
    try {
      spark.conf.set(setting, "false")
      sql("UPDATE sw_lookup SET bonus=27 WHERE id=2")
      rejectWrite()
      check("2026-01-03", 1)
      Seq(parent, child).foreach { view =>
        val before = mvDataVersion(view)
        guarded(view).getAs[String]("outcome") shouldBe "no_pending_deltas"
        mvDataVersion(view) shouldBe before
        assertMvCorrect(view, query)
      }
      sql("INSERT INTO sw_facts VALUES (5,2,5,1)")
      check("2026-01-03", 2)
      sql("DELETE FROM sw_facts WHERE id=3")
      check("2026-01-04", 0)
      spark.conf.set(setting, "true")
      sql("UPDATE sw_lookup SET bonus=28 WHERE id=2")
      rejectWrite()
      check("2026-01-03", 2)
      spark.conf.unset(setting)
      sql("UPDATE sw_lookup SET bonus=29 WHERE id=2")
      rejectWrite()
      check("2026-01-03", 2)
    } finally saved.fold(spark.conf.unset(setting))(spark.conf.set(setting, _))
  }

  it("expands a hidden partition to both old and new rollups, including unchanged contributors") {
    sql("CREATE TABLE sw_measures (meter INT, site INT, zone STRING, ts TIMESTAMP, n INT) USING DELTA")
    sql("CREATE TABLE sw_periods (site INT, zone STRING, owner INT, start_at DATE, end_at DATE) USING DELTA")
    sql("INSERT INTO sw_measures SELECT id,id,'west',TIMESTAMP '2026-01-01',1 FROM range(16)")
    sql("INSERT INTO sw_measures VALUES (20,20,'west','2026-01-01',2)")
    sql("INSERT INTO sw_periods SELECT id,'west',id,DATE '2025-10-01',NULL FROM range(16)")
    sql("INSERT INTO sw_periods VALUES (20,'west',1,'2025-10-01',NULL)")
    sql(s"CREATE MATERIALIZED VIEW sw_observed $strict AS SELECT * FROM sw_measures")
    val query = """WITH daily AS (
      | SELECT meter,site,zone,CAST(ts AS DATE) AS d,SUM(n) AS units
      | FROM sw_observed GROUP BY meter,site,zone,CAST(ts AS DATE)
      |), candidates AS (
      | SELECT a.*,b.owner,COUNT(b.owner) OVER(PARTITION BY SHA2(CONCAT_WS('|',a.meter,a.d),256)) AS matches
      | FROM daily a LEFT JOIN sw_periods b ON a.site=b.site AND a.zone=b.zone
      | AND a.d>=b.start_at AND (b.end_at IS NULL OR a.d<b.end_at)
      |)
      |SELECT owner,zone,d,SUM(units) AS total FROM candidates
      |WHERE matches=1 AND owner IS NOT NULL GROUP BY owner,zone,d""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW sw_rollup $strict AS $query")
    sql("INSERT INTO sw_measures VALUES (1,2,'west','2026-01-01',4)")
    refreshMv("sw_observed")
    refresh("sw_rollup", query, "owner <> 1")
    sql("DELETE FROM sw_measures WHERE meter=1 AND site=2")
    sql("UPDATE sw_periods SET owner=4 WHERE site=1")
    refreshMv("sw_observed")
    refresh("sw_rollup", query, "owner NOT IN (1,4)")
    sql("UPDATE sw_periods SET end_at='2025-12-31' WHERE site=1")
    refresh("sw_rollup", query, "owner <> 4")
  }

  it("restricts both ordered interval histories before LAG and LEAD, including lookup-only changes") {
    // This case asserts the STRICT partition-key gate, which runs only when the clocked keyed program is off.
    restartSpark(extraSparkConf + ("spark.openivm.refresh.groupProjectionAffectedKeys.enabled" -> "false"))
    try {
      sql("CREATE TABLE sw_events (entity INT, region STRING, moment INT, ref STRING) USING DELTA")
      sql("CREATE TABLE sw_codes (code STRING, moment INT, amount INT) USING DELTA")
      sql("INSERT INTO sw_events SELECT id,'e',1,concat('k',id) FROM range(16)")
      sql("INSERT INTO sw_codes SELECT concat(' K',id),1,5 FROM range(16)")
      sql("INSERT INTO sw_codes VALUES ('k1',1,8)")
      def intervals(order: String) = s"""WITH grouped AS (
        | SELECT entity,region,moment,COUNT(DISTINCT ref) AS n,MIN(ref) AS v
        | FROM sw_events GROUP BY entity,region,moment
        |), ordered AS (
        | SELECT *,CASE WHEN n=1 THEN v END AS ref,LAG(v) OVER(PARTITION BY entity,region ORDER BY moment) AS prev
        | FROM grouped
        |), spans AS (
        | SELECT *,LEAD(moment) OVER(PARTITION BY entity,region ORDER BY moment) AS finish
        | FROM ordered WHERE NOT (v <=> prev) OR n<>1
        |), prices AS (
        | SELECT LOWER(TRIM(code)) AS k,moment,amount FROM sw_codes
        |), transitions AS (
        | SELECT *,LAG(amount) OVER(PARTITION BY k ORDER BY $order) AS prev FROM prices
        |), periods AS (
        | SELECT *,LEAD(moment) OVER(PARTITION BY k ORDER BY moment) AS finish
        | FROM transitions WHERE NOT (amount <=> prev)
        |)
        |SELECT s.entity,s.region,s.moment,COALESCE(p.k,s.ref) AS k,p.moment AS started,p.amount
        |FROM spans s LEFT JOIN periods p ON s.n=1 AND s.ref=p.k AND s.moment<COALESCE(p.finish,99)
        |AND p.moment<COALESCE(s.finish,99)""".stripMargin
      val query      = intervals("moment")
      val orderedLag = intervals("moment,amount")
      // Covers tied STRICT views created before the determinism check.
      Incrementalization.asOlderEngine {
        sql(s"CREATE MATERIALIZED VIEW sw_intervals $strict AS $query")
        sql(s"CREATE MATERIALIZED VIEW sw_ordered_lag $strict AS $orderedLag")
      }
      sql("INSERT INTO sw_events VALUES (17,'e',1,'k1')")
      rejectWithoutProgress("sw_intervals").getMessage should include("shared")
      rejectWithoutProgress("sw_ordered_lag").getMessage should include("shared")
      sql("DELETE FROM sw_codes WHERE code='k1' AND amount=8")
      refresh("sw_intervals", query, "entity NOT IN (1,17)", windows = 4)
      refresh("sw_ordered_lag", orderedLag, "entity NOT IN (1,17)", windows = 4)
      sql("INSERT INTO sw_events VALUES (1,'e',5,'k2'),(1,'e',5,'k2')")
      refresh("sw_intervals", query, "entity <> 1", windows = 4)
      sql("INSERT INTO sw_codes VALUES ('k2 ',6,8)")
      refresh("sw_intervals", query, "entity NOT IN (1,2)")
      sql("INSERT INTO sw_events VALUES (1,'e',5,'k3')")
      sql("UPDATE sw_codes SET code=' K4' WHERE moment=6")
      refresh("sw_intervals", query, "entity NOT IN (1,2,4)")
      sql("DELETE FROM sw_events WHERE ref='k3' AND entity=1")
      refresh("sw_intervals", query, "entity <> 1")
    } finally restartSpark(extraSparkConf)
  }

  it("distinguishes position-sensitive lookups from whole and RANGE frames across tied peers") {
    sql("CREATE TABLE sw_frame_facts(owner INT, item INT, rev INT) USING DELTA")
    sql("CREATE TABLE sw_frame_values(g INT, item INT, rev INT, amount INT) USING DELTA")
    sql("INSERT INTO sw_frame_facts SELECT id,id,1 FROM range(1,17) WHERE id<>2")
    sql("INSERT INTO sw_frame_values SELECT id,id,1,5 FROM range(1,17) WHERE id<>2")
    sql("INSERT INTO sw_frame_values VALUES (1,2,1,8)")
    def balances(value: String) = s"""WITH ranked AS (
      | SELECT *,ROW_NUMBER() OVER(PARTITION BY owner ORDER BY rev DESC) rn FROM sw_frame_facts
      |), balances AS (
      | SELECT item,$value AS balance FROM sw_frame_values
      |)
      |SELECT f.owner,b.balance FROM ranked f LEFT JOIN balances b ON f.item=b.item WHERE f.rn=1""".stripMargin
    val order   = "PARTITION BY g ORDER BY rev"
    val running = balances(s"SUM(amount) OVER ($order ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)")
    val last    = balances(s"LAST_VALUE(amount) OVER ($order)")
    val whole = balances(
      s"SUM(amount) OVER ($order RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) + " +
        s"SUM(amount) OVER ($order ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)"
    )
    // Covers tied STRICT views created before the determinism check.
    Incrementalization.asOlderEngine {
      sql(s"CREATE MATERIALIZED VIEW sw_running $strict AS $running")
      sql(s"CREATE MATERIALIZED VIEW sw_last $strict AS $last")
      sql(s"CREATE MATERIALIZED VIEW sw_whole $strict AS $whole")
    }
    sql("INSERT INTO sw_frame_facts VALUES (2,2,1)")
    rejectWithoutProgress("sw_running").getMessage should include("shared")
    rejectWithoutProgress("sw_last").getMessage should include("shared")
    refresh("sw_whole", whole, "owner<>2", windows = 2)
    sql("UPDATE sw_frame_values SET rev=2 WHERE item=2")
    refresh("sw_running", running, "owner>2", windows = 2)
    refresh("sw_last", last, "owner>2", windows = 2)
  }

  it("matches grouped extrema from different rows of a ranked owner's lookup") {
    sql("CREATE TABLE sw_bounds (id INT,lo INT,hi INT,rev INT) USING DELTA")
    sql("INSERT INTO sw_bounds SELECT id,id*10+1,id*10+3,1 FROM range(16)")
    sql("CREATE TABLE sw_samples (g INT,x INT) USING DELTA")
    sql("INSERT INTO sw_samples VALUES (1,11),(1,13),(2,21),(2,23),(3,11),(3,17)")
    val query = """WITH a AS (
      | SELECT *,ROW_NUMBER() OVER (PARTITION BY id ORDER BY rev DESC,lo,hi) rn FROM sw_bounds
      |), b AS (SELECT g,MIN(x) lo,MAX(x) hi FROM sw_samples GROUP BY g)
      |SELECT a.id,a.rev,b.g FROM a LEFT JOIN b ON a.lo=b.lo AND a.hi=b.hi WHERE a.rn=1""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW sw_bound_matches $strict AS $query")
    sql("INSERT INTO sw_bounds VALUES (1,11,13,2)")
    refresh("sw_bound_matches", query, "id<>1")
    sql("DELETE FROM sw_samples WHERE x=13")
    refresh("sw_bound_matches", query, "id<>1")
  }

  it("accepts tied lookup winners only for grouped results independent of their payload") {
    sql("CREATE TABLE sw_orders(k INT, ref INT, rev INT) USING DELTA")
    sql("CREATE TABLE sw_votes(ref INT, who INT, ts INT, v INT) USING DELTA")
    sql("INSERT INTO sw_orders VALUES (1,9,1),(2,9,1),(3,7,1)")
    sql("INSERT INTO sw_votes VALUES (9,1,1,10),(9,1,1,20),(9,2,1,30),(7,3,1,40)")
    def query(metric: String) = s"""WITH ranked AS (
      | SELECT *,ROW_NUMBER() OVER (PARTITION BY k ORDER BY rev DESC) rn FROM sw_orders
      |), latest AS (
      | SELECT *,ROW_NUMBER() OVER (PARTITION BY ref,who ORDER BY ts DESC) pos FROM sw_votes
      |), votes AS (
      | SELECT ref,$metric AS amount FROM latest WHERE pos=1 GROUP BY ref
      |)
      |SELECT a.k,a.rev,b.amount FROM ranked a LEFT JOIN votes b ON a.ref=b.ref WHERE a.rn=1""".stripMargin
    val counts = query("COUNT(*)")
    val values = query("SUM(v)")
    // Covers tied STRICT views created before the determinism check.
    Incrementalization.asOlderEngine {
      sql(s"CREATE MATERIALIZED VIEW sw_counts $strict AS $counts")
      sql(s"CREATE MATERIALIZED VIEW sw_values $strict AS $values")
    }
    sql("INSERT INTO sw_orders VALUES (1,9,2)")
    refresh("sw_counts", counts, "k<>1")
    rejectWithoutProgress("sw_values").getMessage should include("ROW_NUMBER")
  }

  it("ignores unprojected winner fields unless a predicate observes them") {
    sql("CREATE TABLE sw_winner_items(k INT, ref INT, rev INT) USING DELTA")
    sql("CREATE TABLE sw_winner_prices(ref INT, price INT, seller INT) USING DELTA")
    sql("INSERT INTO sw_winner_items VALUES (1,9,1),(2,9,1),(3,7,1)")
    sql("INSERT INTO sw_winner_prices VALUES (9,10,1),(9,10,2),(7,8,1)")
    def query(filter: String) = s"""WITH items AS (
      | SELECT *,ROW_NUMBER() OVER (PARTITION BY k ORDER BY rev DESC) rn FROM sw_winner_items
      |), quotes AS (
      | SELECT *,ROW_NUMBER() OVER (PARTITION BY ref ORDER BY price) pos FROM sw_winner_prices
      |), prices AS (
      | SELECT ref,price FROM quotes WHERE pos=1 $filter
      |)
      |SELECT i.k,i.rev,p.price FROM items i LEFT JOIN prices p ON i.ref=p.ref WHERE i.rn=1""".stripMargin
    val projected = query("")
    // Covers tied STRICT views created before the determinism check.
    Incrementalization.asOlderEngine {
      sql(s"CREATE MATERIALIZED VIEW sw_projected $strict AS $projected")
      sql(s"CREATE MATERIALIZED VIEW sw_filtered $strict AS ${query("AND seller=1")}")
    }
    sql("INSERT INTO sw_winner_items VALUES (1,9,2)")
    refresh("sw_projected", projected, "k<>1")
    rejectWithoutProgress("sw_filtered").getMessage should include("ROW_NUMBER")
  }

  it("carries a first-place filter through an anti join but checks the fields that decide membership") {
    sql("CREATE TABLE sw_stock(k INT, ref INT, rev INT) USING DELTA")
    sql("CREATE TABLE sw_quotes(ref INT, price INT, seller INT) USING DELTA")
    sql("CREATE TABLE sw_blocked(id INT) USING DELTA")
    sql("INSERT INTO sw_stock VALUES (1,9,1),(2,9,1),(3,7,1)")
    sql("INSERT INTO sw_quotes VALUES (9,10,1),(9,10,2),(7,8,2)")
    sql("INSERT INTO sw_blocked VALUES (1)")
    def query(field: String) = s"""WITH items AS (
      | SELECT *,ROW_NUMBER() OVER (PARTITION BY k ORDER BY rev DESC) rn FROM sw_stock
      |), quotes AS (
      | SELECT *,ROW_NUMBER() OVER (PARTITION BY ref ORDER BY price) pos FROM sw_quotes
      |), prices AS (
      | SELECT q.ref,q.price FROM quotes q LEFT ANTI JOIN sw_blocked b ON q.$field=b.id WHERE q.pos=1
      |)
      |SELECT i.k,i.rev,p.price FROM items i LEFT JOIN prices p ON i.ref=p.ref WHERE i.rn=1""".stripMargin
    val safe = query("ref")
    // Covers tied STRICT views created before the determinism check.
    Incrementalization.asOlderEngine {
      sql(s"CREATE MATERIALIZED VIEW sw_available $strict AS $safe")
      sql(s"CREATE MATERIALIZED VIEW sw_by_seller $strict AS ${query("seller")}")
    }
    sql("INSERT INTO sw_stock VALUES (1,9,2)")
    refresh("sw_available", safe, "k<>1")
    rejectWithoutProgress("sw_by_seller").getMessage should include("ROW_NUMBER")
  }

  it("counts ranked partitions independently of tied payloads but refuses a sum of the winners") {
    sql("CREATE TABLE sw_devices_by_room(id INT, room INT, ts INT) USING DELTA")
    sql("CREATE TABLE sw_readings_by_room(meter INT, room INT, seq INT, amount INT) USING DELTA")
    sql("CREATE TABLE sw_spare_meters(meter INT, room INT, amount INT) USING DELTA")
    sql("INSERT INTO sw_devices_by_room VALUES (1,1,1),(2,1,1),(3,2,1)")
    sql("INSERT INTO sw_readings_by_room VALUES (7,1,1,10),(7,1,1,20),(8,1,1,30),(9,2,1,40)")
    sql("INSERT INTO sw_spare_meters VALUES (8,1,5),(10,1,15)")
    def query(measure: String) = s"""WITH readings AS (
      | SELECT *,ROW_NUMBER() OVER (PARTITION BY meter,room ORDER BY seq DESC) pos FROM sw_readings_by_room
      |), combined AS (
      | SELECT meter,room,amount FROM readings WHERE pos=1 UNION DISTINCT SELECT * FROM sw_spare_meters
      |), chosen AS (
      | SELECT *,ROW_NUMBER() OVER (PARTITION BY meter,room ORDER BY amount DESC) best FROM combined
      |), totals AS (
      | SELECT room,$measure AS n FROM chosen WHERE best=1 GROUP BY room
      |), devices AS (
      | SELECT *,ROW_NUMBER() OVER (PARTITION BY id ORDER BY ts DESC) rn FROM sw_devices_by_room
      |)
      |SELECT d.id,d.ts,t.n FROM devices d LEFT JOIN totals t ON d.room=t.room WHERE d.rn=1""".stripMargin
    val count = query("COUNT(*)")
    val sum   = query("SUM(amount)")
    // Covers tied STRICT views created before the determinism check.
    Incrementalization.asOlderEngine {
      sql(s"CREATE MATERIALIZED VIEW sw_device_count $strict AS $count")
      sql(s"CREATE MATERIALIZED VIEW sw_device_amount $strict AS $sum")
    }
    sql("INSERT INTO sw_devices_by_room VALUES (1,1,2)")
    refresh("sw_device_count", count, "id<>1")
    rejectWithoutProgress("sw_device_amount").getMessage should include("ROW_NUMBER")
    sql("DELETE FROM sw_readings_by_room WHERE meter=7")
    refresh("sw_device_count", count, "id=3")
    // A copy in the other branch and two equal new rows add just one meter.
    sql("INSERT INTO sw_spare_meters VALUES (8,1,30),(11,1,17),(11,1,17)")
    refresh("sw_device_count", count, "id=3")
  }

  it("keeps the sort and filter columns of a nested rank that supplies group membership") {
    sql("CREATE TABLE sw_readers(id INT, room INT, ts INT) USING DELTA")
    sql("CREATE TABLE sw_history(meter INT, room INT, seq INT, active INT, note STRING) USING DELTA")
    sql("INSERT INTO sw_readers VALUES (1,1,1),(2,2,1)")
    sql("INSERT INTO sw_history VALUES (7,2,1,1,'old'),(7,1,2,1,'new'),(8,1,1,0,'hidden'),(9,2,1,1,'other')")
    val query = """WITH history AS (
      | SELECT *,ROW_NUMBER() OVER (PARTITION BY meter ORDER BY seq DESC,struct(*)) pos FROM sw_history
      |), members AS (
      | SELECT meter,COALESCE(room,-1) AS room,seq FROM history WHERE pos=1 AND active=1
      |), chosen AS (
      | SELECT *,ROW_NUMBER() OVER (PARTITION BY meter,room ORDER BY seq DESC) best FROM members
      |), totals AS (
      | SELECT room,COUNT(*) AS n FROM chosen WHERE best=1 GROUP BY room
      |), readers AS (
      | SELECT *,ROW_NUMBER() OVER (PARTITION BY id ORDER BY ts DESC,room) rn FROM sw_readers
      |)
      |SELECT r.id,r.ts,t.n FROM readers r LEFT JOIN totals t ON r.room=t.room WHERE r.rn=1""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW sw_reader_count $strict AS $query")
    sql("INSERT INTO sw_readers VALUES (1,1,2)")
    refresh("sw_reader_count", query, "id=2")
    val steps = RefreshProfileCatalog.scanAll(spark).filter(_.viewName.endsWith("sw_reader_count"))
    steps.exists(_.stepName == "window_member_columns_pruned") shouldBe true
  }

  it("uses rank membership only when an exclusion joins partitions without looking at the winners") {
    sql("CREATE TABLE sw_versions(id INT,rev INT) USING DELTA")
    sql("CREATE TABLE sw_installed(id INT,rev INT) USING DELTA")
    sql("CREATE TABLE sw_previous(id INT,rev INT) USING DELTA")
    sql("INSERT INTO sw_versions SELECT IF(id<=20,1,2),CAST((id-1)%20+1 AS INT) FROM range(1,41)")
    sql("INSERT INTO sw_installed VALUES (1,20)")
    sql("INSERT INTO sw_previous VALUES (1,1),(2,2),(3,3)")
    val byKey = """WITH a AS (
      | SELECT id,rev FROM (
      |   SELECT id,rev,ROW_NUMBER() OVER (PARTITION BY id ORDER BY rev DESC) rn FROM sw_versions
      | ) v WHERE rn=1
      |), b AS (
      | SELECT id,rev FROM (
      |   SELECT id,rev,ROW_NUMBER() OVER (PARTITION BY id ORDER BY rev DESC) rn FROM sw_installed
      | ) i WHERE rn=1
      |), live AS (
      | SELECT a.id FROM a INNER JOIN b ON a.id=b.id
      |), history AS (
      | SELECT h.id,h.rev,ROW_NUMBER() OVER (PARTITION BY h.id ORDER BY h.rev DESC) rn
      | FROM sw_previous h LEFT ANTI JOIN live l ON h.id=l.id
      |)
      |SELECT id,rev FROM history WHERE rn=1""".stripMargin
    val byValue = byKey.replace("a.id=b.id", "a.id=b.id AND a.rev=b.rev")
    sql(s"CREATE MATERIALIZED VIEW sw_missing $strict AS $byKey")
    sql(s"CREATE MATERIALIZED VIEW sw_unmatched $strict AS $byValue")
    // Revision 19 exists for machine 2, but its latest revision is 20.
    sql("UPDATE sw_installed SET id=2,rev=19 WHERE id=1")
    refresh("sw_missing", byKey, "id=3")
    refresh("sw_unmatched", byValue, "id=3", limit = 40)
    sql("DELETE FROM sw_versions WHERE id=2")
    refresh("sw_missing", byKey, "id=3")
  }

  it("keeps every changed owner but does not expand a shared zero total to unrelated members") {
    sql("CREATE TABLE sw_count_a(id INT,team STRING,rev INT) USING DELTA")
    sql("CREATE TABLE sw_count_b(id INT,team STRING,rev INT) USING DELTA")
    sql("INSERT INTO sw_count_a VALUES (1,'private',1),(2,'shared',2),(3,'shared',3),(4,NULL,4)")
    sql("INSERT INTO sw_count_b SELECT CAST(id AS INT),'private',1 FROM range(10,40)")
    val members = """WITH items AS (
      | SELECT id,team,rev FROM sw_count_a
      | UNION SELECT id,team,rev FROM sw_count_b
      |), ranked AS (
      | SELECT *,ROW_NUMBER() OVER(PARTITION BY id,team ORDER BY rev DESC) rn FROM items
      |), members AS (
      | SELECT id,team,rev FROM ranked WHERE rn=1
      |)""".stripMargin
    val score = "SUM(CASE WHEN upper(team)='PRIVATE' THEN 0 ELSE 1 END)"
    def joined(filter: String) = s"""totals AS (
      | SELECT team,$score n FROM members $filter GROUP BY team
      |), scored AS (
      | SELECT a.id,a.team,a.rev,t.n FROM members a LEFT JOIN totals t ON a.team=t.team
      |)""".stripMargin
    def query(body: String) = s"""$members, $body, choice AS (
      | SELECT *,ROW_NUMBER() OVER(PARTITION BY id ORDER BY rev DESC,team) pos FROM scored
      |)
      |SELECT id,team,rev,n FROM choice WHERE pos=1""".stripMargin
    val counts   = query(joined(""))
    val window   = query(s"scored AS (SELECT id,team,rev,$score OVER(PARTITION BY team) n FROM members)")
    val filtered = query(joined("WHERE rev>5"))
    sql(s"CREATE MATERIALIZED VIEW sw_count_lookup $strict AS $counts")
    sql(s"CREATE MATERIALIZED VIEW sw_count_window $strict AS $window")
    sql(s"CREATE MATERIALIZED VIEW sw_count_filter $strict AS $filtered")
    sql("INSERT INTO sw_count_a VALUES (1,'private',8)")
    refresh("sw_count_lookup", counts, "id<>1")
    refresh("sw_count_window", window, "id<>1")
    // The filter admits the first contributor. Every private group member
    // must now see zero in place of a missing total.
    refresh("sw_count_filter", filtered, "id IN (2,3,4)", limit = 40)
    sql("UPDATE sw_count_a SET team='shared' WHERE rev=8")
    refresh("sw_count_lookup", counts, "id>3")
    refresh("sw_count_window", window, "id>3")
  }

  it("shares a zero total when the rank filter follows the lookup but not when the total has another filter") {
    sql("CREATE TABLE sw_late_a(id INT,team STRING,rev INT) USING DELTA")
    sql("CREATE TABLE sw_late_b(id INT,team STRING,rev INT) USING DELTA")
    sql("CREATE TABLE sw_late_raw(id INT,team STRING,rev INT,seq INT) USING DELTA")
    sql("INSERT INTO sw_late_a VALUES (1,'private',1),(2,'shared',2),(3,'shared',3),(4,NULL,4),(5,'solo',5)")
    sql("INSERT INTO sw_late_b SELECT CAST(id AS INT),'private',1 FROM range(10,40)")
    sql(
      "INSERT INTO sw_late_raw VALUES (6,'private',1,1),(6,'private',3,2),(7,'shared',1,1),(8,'Private',2,1)"
    )
    def query(filter: String) = s"""WITH latest AS (
      | SELECT *,ROW_NUMBER() OVER(PARTITION BY id,team ORDER BY seq DESC,rev) pos FROM sw_late_raw
      |), items AS (
      | SELECT id,team,rev FROM sw_late_a
      | UNION SELECT id,team,rev FROM sw_late_b
      | UNION SELECT id,team,rev FROM latest WHERE pos=1
      |), ranked AS (
      | SELECT *,ROW_NUMBER() OVER(PARTITION BY id,team ORDER BY rev DESC) rn FROM items
      |), totals AS (
      | SELECT team,SUM(CASE WHEN upper(team)='PRIVATE' THEN 0 ELSE 1 END) n
      | FROM ranked WHERE rn=1 $filter GROUP BY team
      |), choice AS (
      | SELECT d.id,d.team,d.rev,t.n,ROW_NUMBER() OVER(PARTITION BY d.id ORDER BY d.rev DESC,d.team) best
      | FROM ranked d LEFT JOIN totals t ON d.team=t.team WHERE d.rn=1
      |)
      |SELECT id,team,rev,n FROM choice WHERE best=1""".stripMargin
    val counts   = query("")
    val filtered = query("AND rev>5")
    sql(s"CREATE MATERIALIZED VIEW sw_late_lookup $strict AS $counts")
    sql(s"CREATE MATERIALIZED VIEW sw_late_filter $strict AS $filtered")
    sql("INSERT INTO sw_late_a VALUES (1,'private',8)")
    refresh("sw_late_lookup", counts, "id<>1")
    // The first private row above the filter turns every private NULL into zero.
    refresh("sw_late_filter", filtered, "id IN (2,3,4,5,7,8)", limit = 45)
    def moved(view: String) = RefreshProfileCatalog
      .scanAll(spark)
      .exists(s => s.viewName.endsWith(view) && s.stepName == "window_shared_total_rank")
    moved("sw_late_lookup") shouldBe true
    moved("sw_late_filter") shouldBe false
    // A nonzero group must still reach all of its members, before and after a move.
    sql("UPDATE sw_late_a SET team='shared' WHERE rev=8")
    refresh("sw_late_lookup", counts, "id NOT IN (1,2,3,7)", limit = 8)
    sql("UPDATE sw_late_a SET team=NULL WHERE id=2")
    sql("DELETE FROM sw_late_a WHERE rev=8 OR team='solo'")
    refresh("sw_late_lookup", counts, "id NOT IN (1,2,3,5,7)", limit = 8)
    // Remove a lower-ranked winner and the only member of another zero group.
    sql("DELETE FROM sw_late_raw WHERE id=8 OR seq=2")
    refresh("sw_late_lookup", counts, "id NOT IN (6,8)")
  }

  it("finds old rooms and surviving winners when membership changes below a rank") {
    sql("CREATE TABLE sw_meter_hosts(id INT,room INT,version_id INT) USING DELTA")
    sql("CREATE TABLE sw_meter_history(meter INT,room INT,rev INT) USING DELTA")
    sql("CREATE TABLE sw_meter_exclusions(meter INT) USING DELTA")
    sql("INSERT INTO sw_meter_hosts VALUES (1,1,1),(2,2,1),(3,-1,1),(4,4,1)")
    sql("INSERT INTO sw_meter_history VALUES (7,1,1),(7,2,2),(8,NULL,1),(9,4,1)")
    sql("INSERT INTO sw_meter_exclusions VALUES (8)")
    val q = """WITH readings AS (
      | SELECT h.*,ROW_NUMBER() OVER(PARTITION BY h.meter ORDER BY h.rev DESC,h.room) pos
      | FROM sw_meter_history h LEFT ANTI JOIN sw_meter_exclusions x ON x.meter=h.meter
      |), shown AS (
      | SELECT r.meter,coalesce(r.room,-1) AS room FROM readings r WHERE pos=1
      |), totals AS (
      | SELECT room,COUNT(*) n FROM shown GROUP BY room
      |), devices AS (
      | SELECT *,ROW_NUMBER() OVER(PARTITION BY id ORDER BY version_id DESC,room) pos FROM sw_meter_hosts
      |)
      |SELECT d.id,d.room,t.n FROM devices d LEFT JOIN totals t ON d.room=t.room WHERE d.pos=1""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW sw_meter_counts $strict AS $q")
    sql("DELETE FROM sw_meter_history WHERE meter=7 AND rev=2")
    refresh("sw_meter_counts", q, "id IN (3,4)")
    sql("UPDATE sw_meter_exclusions SET meter=7 WHERE meter=8")
    refresh("sw_meter_counts", q, "id IN (2,4)")
  }

  it("follows only the old and new winners' groups when a changed partition has a long history") {
    sql("CREATE TABLE sw_past_hosts(id INT,room STRING,rev INT) USING DELTA")
    sql("CREATE TABLE sw_past_log(meter STRING,room STRING,rev INT,active INT) USING DELTA")
    sql("CREATE TABLE sw_past_reported(meter STRING) USING DELTA")
    // Hosts 100 to 139 share a room that meter A visited but never ends in.
    sql("INSERT INTO sw_past_hosts VALUES (1,'one',1),(2,'two',1),(3,'none',1),(4,'three',1)")
    sql("INSERT INTO sw_past_hosts SELECT CAST(id AS INT),'crowd',1 FROM range(100,140)")
    sql("""INSERT INTO sw_past_log VALUES ('A','crowd',1,1),('a','ONE',2,1),('A','crowd',99,0),
      |('b','crowd',1,1),('B',NULL,2,1),('c','three',1,1)""".stripMargin)
    sql("INSERT INTO sw_past_reported VALUES ('c')")
    val q = """WITH latest AS (
      | SELECT *,ROW_NUMBER() OVER(PARTITION BY LOWER(meter) ORDER BY rev DESC,meter,room,active) pos
      | FROM sw_past_log WHERE active=1
      |), shown AS (
      | SELECT LOWER(COALESCE(l.room,'NONE')) AS room
      | FROM latest l LEFT ANTI JOIN sw_past_reported x ON LOWER(l.meter)=x.meter WHERE l.pos=1
      |), totals AS (
      | SELECT room,COUNT(*) n FROM shown GROUP BY room
      |), hosts AS (
      | SELECT *,ROW_NUMBER() OVER(PARTITION BY id ORDER BY rev DESC,room) pos FROM sw_past_hosts
      |)
      |SELECT h.id,h.room,t.n FROM hosts h LEFT JOIN totals t ON h.room=t.room WHERE h.pos=1""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW sw_past_counts $strict AS $q")
    // The old winner survives below a new one. The inactive row must not hide it.
    sql("INSERT INTO sw_past_log VALUES ('A','two',3,1)")
    refresh("sw_past_counts", q, "id>2", limit = 8)
    RefreshProfileCatalog
      .scanAll(spark)
      .exists(s => s.viewName.endsWith("sw_past_counts") && s.stepName == "window_surviving_winners") shouldBe true
    // Removing the winner exposes the previous one again.
    sql("DELETE FROM sw_past_log WHERE rev=3")
    refresh("sw_past_counts", q, "id>2", limit = 8)
    // Only membership moves. The winners of both partitions have no row change.
    sql("UPDATE sw_past_reported SET meter='b' WHERE meter='c'")
    refresh("sw_past_counts", q, "id NOT IN (3,4)", limit = 8)
  }

  it("checks ties only in admitted partitions of a shared lookup") {
    sql("CREATE TABLE sw_jobs(k INT, ref STRING, rev INT) USING DELTA")
    sql("CREATE TABLE sw_sellers(ref STRING, price INT, seller INT) USING DELTA")
    sql("CREATE TABLE sw_hidden(ref STRING) USING DELTA")
    sql("INSERT INTO sw_jobs VALUES (1,'a',1),(2,'a',1),(3,'b',1)")
    sql("INSERT INTO sw_sellers VALUES ('A',10,1),('a',10,2),('b',8,3)")
    sql("INSERT INTO sw_hidden VALUES ('a')")
    val query = """WITH items AS (
      | SELECT *,ROW_NUMBER() OVER (PARTITION BY k ORDER BY rev DESC) rn FROM sw_jobs
      |), quotes AS (
      | SELECT *,ROW_NUMBER() OVER (PARTITION BY LOWER(ref) ORDER BY price) pos FROM sw_sellers
      |), prices AS (
      | SELECT LOWER(q.ref) AS ref,q.seller FROM quotes q LEFT ANTI JOIN sw_hidden b
      | ON LOWER(q.ref)=b.ref WHERE q.pos=1
      |)
      |SELECT i.k,i.rev,p.seller FROM items i LEFT JOIN prices p ON i.ref=p.ref WHERE i.rn=1""".stripMargin
    // Covers a tied STRICT view created before the determinism check.
    Incrementalization.asOlderEngine(sql(s"CREATE MATERIALIZED VIEW sw_eligible_sellers $strict AS $query"))
    sql("INSERT INTO sw_jobs VALUES (1,'a',2)")
    refresh("sw_eligible_sellers", query, "k<>1")
    sql("DELETE FROM sw_hidden WHERE ref='a'")
    rejectWithoutProgress("sw_eligible_sellers").getMessage should include("ROW_NUMBER")
  }

  it("preserves membership filters and derived spellings of a ranked equality key") {
    sql("CREATE TABLE sw_devices_log(k STRING, ts INT) USING DELTA")
    sql("CREATE TABLE sw_suspended(k STRING, enabled BOOLEAN) USING DELTA")
    sql("CREATE TABLE sw_markers(k STRING, flag INT) USING DELTA")
    sql("INSERT INTO sw_devices_log VALUES (' A ',1), ('a',2), ('b',3), ('stable',4)")
    sql("INSERT INTO sw_suspended VALUES (' A ',true), ('a',false), ('b',true)")
    sql("INSERT INTO sw_markers VALUES (' A ',1), (' A ',2), ('a',1)")
    def query(guard: String) = s"""WITH priority AS (
      | SELECT s.k, s.enabled, m.flag FROM sw_suspended s LEFT JOIN sw_markers m ON s.k=m.k WHERE s.enabled $guard
      |), latest AS (
      | SELECT *,ROW_NUMBER() OVER (PARTITION BY k ORDER BY ts DESC) rn FROM sw_devices_log
      |), other AS (
      | SELECT d.k, d.ts FROM latest d LEFT ANTI JOIN priority e ON d.k=e.k WHERE d.rn=1
      |), all_items AS (
      | SELECT k,flag AS ts FROM priority UNION DISTINCT SELECT k,ts FROM other
      |), final AS (
      | SELECT *,ROW_NUMBER() OVER (PARTITION BY k ORDER BY ts DESC) pos FROM all_items
      |)
      |SELECT k, LOWER(TRIM(k)) AS normalized, ts FROM final WHERE pos=1""".stripMargin
    val any    = query("")
    val marked = query("AND m.flag=1")
    sql(s"CREATE MATERIALIZED VIEW sw_any_excluded $strict AS $any")
    sql(s"CREATE MATERIALIZED VIEW sw_marked_excluded $strict AS $marked")
    sql("UPDATE sw_suspended SET enabled=false WHERE k=' A '")
    sql("INSERT INTO sw_devices_log VALUES ('a',5)")
    refresh("sw_any_excluded", any, "k='stable'")
    refresh("sw_marked_excluded", marked, "k='stable'")
    sql("INSERT INTO sw_markers VALUES ('b',1)")
    refresh("sw_marked_excluded", marked, "k<>'b'")
    // Only the raw key distinguishes " A " from "a". The normalized
    // spelling is redundant, and a one-key replacement must leave "a" intact.
    sql("INSERT INTO sw_devices_log VALUES (' A ',6), (NULL,7)")
    refresh("sw_any_excluded", any, "k='a' OR k='stable'")
    val latest = RefreshProfileCatalog.latestEvidence(spark, "sw_any_excluded").get.refreshId
    val steps  = RefreshProfileCatalog.scanAll(spark).filter(_.refreshId == latest)
    steps.count(s => s.stepName == "window_slice_replace" || s.stepName == "window_located_replace") shouldBe 1
  }

  it("uses extra membership witnesses only to find owners across shared ranked groups") {
    sql("CREATE TABLE sw_primary(id INT, site STRING) USING DELTA")
    sql("CREATE TABLE sw_factor(id INT, points INT) USING DELTA")
    sql("CREATE TABLE sw_backup(id INT, attrs STRING, points INT) USING DELTA")
    sql("INSERT INTO sw_primary VALUES (1,'a'),(9,'z')")
    sql("INSERT INTO sw_factor VALUES (1,1),(9,2)")
    sql("""INSERT INTO sw_backup VALUES (1,'{"site":"B"}',30),(2,'{"site":"A"}',2)""")
    val q = """WITH entries AS (
      | SELECT p.id,p.site,f.points FROM sw_primary p LEFT JOIN sw_factor f ON p.id=f.id
      | UNION DISTINCT
      | SELECT b.id,LOWER(GET_JSON_OBJECT(b.attrs,'$.site')),b.points
      | FROM sw_backup b LEFT ANTI JOIN sw_primary p ON b.id=p.id
      |), ranked AS (
      | SELECT *,ROW_NUMBER() OVER (PARTITION BY id,site ORDER BY points DESC) rn FROM entries
      |), counts AS (
      | SELECT site,COUNT(*) AS n FROM ranked WHERE rn=1 GROUP BY site
      |), result AS (
      | SELECT r.id,r.site,r.points,c.n,
      | ROW_NUMBER() OVER (PARTITION BY r.id ORDER BY r.points DESC, r.site) pos
      | FROM ranked r LEFT JOIN counts c ON r.site=c.site WHERE r.rn=1
      |)
      |SELECT id,site,points,n FROM result WHERE pos=1""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW sw_sites $strict AS $q")
    sql("INSERT INTO sw_factor VALUES (1,7)")
    sql("""INSERT INTO sw_backup VALUES (2,'{"site":"A"}',1),(3,'{"site":"A"}',3)""")
    refresh("sw_sites", q, "id=9", limit = 8)
    sql("DELETE FROM sw_primary WHERE id=1")
    refresh("sw_sites", q, "id=9", limit = 8)
    sql("INSERT INTO sw_factor VALUES (9,5)")
    refresh("sw_sites", q, "id<>9", limit = 8)
  }

  it("uses only the first ordering value for integer lookups with nulls last") {
    sql("CREATE TABLE sw_requests (item INT, shard INT) USING DELTA")
    sql("CREATE TABLE sw_scores (shard INT, points INT, note STRING) USING DELTA")
    sql("INSERT INTO sw_requests VALUES (0,0),(1,1),(3,2)")
    sql("INSERT INTO sw_scores VALUES (0,4,'a'),(1,9,'b'),(1,9,'c'),(1,2,'d'),(1,NULL,'e'),(2,NULL,'f')")
    def query(order: String) = s"""WITH votes AS (
      | SELECT shard,points,ROW_NUMBER() OVER (PARTITION BY shard ORDER BY points $order) AS rn FROM sw_scores
      |), best AS (SELECT shard, points FROM votes WHERE rn=1),
      |requests AS (
      | SELECT r.item,r.shard,b.points,ROW_NUMBER() OVER (PARTITION BY r.item ORDER BY r.shard,b.points) pos
      | FROM sw_requests r LEFT JOIN best b ON r.shard=b.shard
      |)
      |SELECT item,shard,points FROM requests WHERE pos=1""".stripMargin
    val high = query("DESC NULLS LAST")
    val low  = query("ASC NULLS LAST")
    val nil  = query("DESC NULLS FIRST")
    sql(s"CREATE MATERIALIZED VIEW sw_high $strict AS $high")
    sql(s"CREATE MATERIALIZED VIEW sw_low $strict AS $low")
    sql(s"CREATE MATERIALIZED VIEW sw_nil $strict AS $nil")
    sql("INSERT INTO sw_requests VALUES (2,1),(4,2),(5,3)")
    refresh("sw_high", high, "item=0")
    refresh("sw_low", low, "item=0")
    refresh("sw_nil", nil, "item=0", limit = 8, windows = 2)
    sql("DELETE FROM sw_scores WHERE points=9")
    refresh("sw_high", high, "item=0", limit = 8)
  }

  it("uses surviving raw keys from a normalized partition when a winner changes spelling") {
    sql("CREATE TABLE sw_urls(url STRING, ts INT, v DOUBLE, alive BOOLEAN) USING DELTA")
    sql("CREATE TABLE sw_flags(k STRING, n INT) USING DELTA")
    sql(
      "INSERT INTO sw_urls VALUES ('X',1,CAST('-0.0' AS DOUBLE),true),('x/',2,7,true),('Y/',3,4,true),('y',4,1,false),('z',1,1,true),(NULL,0,9,true)"
    )
    sql("INSERT INTO sw_flags VALUES ('x',1),('x',1),('z',3)")
    val q = """WITH r AS (
      | SELECT *,ROW_NUMBER() OVER (PARTITION BY REGEXP_REPLACE(LOWER(url),'/$','') ORDER BY ts DESC,struct(*)) rn
      | FROM sw_urls WHERE alive
      |)
      | SELECT DISTINCT r.url,r.ts,r.v,f.n
      | FROM r LEFT JOIN sw_flags f ON REGEXP_REPLACE(LOWER(r.url),'/$','')=f.k WHERE rn=1""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW sw_winners $strict AS $q")
    def negativeCount: Long = {
      val stored  = spark.read.format("delta").load(mvDataLocation("sw_winners"))
      val counter = stored.columns.filter(_.startsWith("openivm_group_sign_count_"))
      counter.length shouldBe 1
      stored.where("url='X'").head().getAs[Long](counter.head)
    }
    sql("DELETE FROM sw_urls WHERE url='x/'")
    refresh("sw_winners", q, "url='z'")
    negativeCount shouldBe 2L
    // Changing only the sign also updates the physical count produced
    // by the DISTINCT compiler for this group, including both matches.
    sql("UPDATE sw_urls SET v=0.0 WHERE url='X'")
    refresh("sw_winners", q, "url='z'")
    negativeCount shouldBe 0L
    sql("UPDATE sw_urls SET alive=true WHERE url='y'")
    sql("INSERT INTO sw_urls VALUES ('X/',6,8,true),(NULL,7,10,true)")
    refresh("sw_winners", q, "url='z'", limit = 6)
    sql("DELETE FROM sw_urls WHERE ts >= 6")
    sql("UPDATE sw_flags SET n=4 WHERE k='x'")
    refresh("sw_winners", q, "url='z'")
  }

  it("repairs DISTINCT lookup rows when the spelling of a ranked key changes") {
    sql("CREATE TABLE sw_devices(id STRING, ts INT, alt STRING) USING DELTA")
    sql("CREATE TABLE sw_detail(id STRING, v INT) USING DELTA")
    sql("INSERT INTO sw_devices VALUES ('A',1,NULL),('a',2,'x'),('B',1,NULL),('c',1,NULL),(NULL,4,'missing')")
    sql("INSERT INTO sw_detail VALUES ('a',11), ('a',11), ('b',20), ('c',30)")
    val query = """WITH ranked AS (
      | SELECT *,ROW_NUMBER() OVER (PARTITION BY LOWER(id) ORDER BY ts DESC,id,alt) pos FROM sw_devices
      | WHERE id IS NOT NULL
      |)
      |SELECT DISTINCT COALESCE(r.id,d.id) AS k, COALESCE(r.alt,d.id) AS details,d.v
      |FROM ranked r LEFT JOIN sw_detail d ON LOWER(r.id)=d.id WHERE r.pos=1""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW sw_device_rows $strict AS $query")
    sql("DELETE FROM sw_devices WHERE ts=2")
    sql("UPDATE sw_detail SET v=21 WHERE id='b'")
    refresh("sw_device_rows", query, "k='c'", limit = 4)
  }

  it("follows changed edges through repeated UNION paths without changing other roots") {
    sql("CREATE TABLE sw_edges(src INT, dst INT) USING DELTA")
    sql("INSERT INTO sw_edges VALUES (1,2),(2,3),(3,4),(1,5),(5,4),(5,4),(10,11),(11,12)")
    val query = """WITH edges AS (SELECT DISTINCT src,dst FROM sw_edges),
      |one AS (SELECT dst AS k,src AS ancestor,1 AS depth FROM edges),
      |two AS (
      | SELECT DISTINCT p.k,e.src AS ancestor,2 AS depth FROM one p JOIN edges e ON p.ancestor=e.dst
      | WHERE e.src<>p.k
      |), three AS (
      | SELECT DISTINCT p.k,e.src AS ancestor,3 AS depth FROM two p JOIN edges e ON p.ancestor=e.dst
      | WHERE e.src<>p.k
      |), paths AS (SELECT * FROM one UNION ALL SELECT * FROM two UNION ALL SELECT * FROM three),
      |ranked AS (SELECT *,ROW_NUMBER() OVER (PARTITION BY k,ancestor ORDER BY depth) pos FROM paths)
      |SELECT k,ancestor,depth FROM ranked WHERE pos=1""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW sw_paths $strict AS $query")
    sql("DELETE FROM sw_edges WHERE src=2 AND dst=3")
    sql("INSERT INTO sw_edges VALUES (3,2),(4,5),(3,4),(7,1)")
    refresh("sw_paths", query, "k>=10", limit = 30)
  }

  it("renumbers distinct tuples only within changed owners when no ordinal escapes") {
    sql("CREATE TABLE sw_team_events(team INT, event INT) USING DELTA")
    sql("CREATE TABLE sw_fixes(team INT, ts INT) USING DELTA")
    sql("INSERT INTO sw_team_events SELECT id,10 FROM range(18)")
    sql("INSERT INTO sw_fixes SELECT id,20 FROM range(18)")
    val body = """WITH failures AS (
      | SELECT *,ROW_NUMBER() OVER (ORDER BY team,event) id FROM (SELECT DISTINCT team,event FROM sw_team_events)
      |), matches AS (
      | SELECT f.id,b.ts,ROW_NUMBER() OVER (PARTITION BY f.id ORDER BY b.ts) rn
      | FROM failures f JOIN sw_fixes b ON f.team=b.team AND b.ts>f.event
      |)
      |SELECT f.team,f.event,m.ts FROM failures f LEFT JOIN matches m ON f.id=m.id AND m.rn=1""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW sw_repairs $strict AS $body")
    val leaks = body.replace("SELECT f.team", "SELECT f.id,f.team")
    intercept[AnalysisException](sql(s"CREATE MATERIALIZED VIEW sw_exposed $strict AS $leaks")).getMessage should
      include("OPERATOR_NOT_INCREMENTALIZABLE: row_number() over all rows sits in a view with a partitioned window")
    sql("INSERT INTO sw_team_events VALUES (1,1),(1,1)")
    refresh("sw_repairs", body, "team<>1", limit = 3)
    sql("UPDATE sw_fixes SET ts=7 WHERE team=1")
    refresh("sw_repairs", body, "team<>1", limit = 3)
    sql("DELETE FROM sw_team_events WHERE team=1 AND event=1")
    refresh("sw_repairs", body, "team<>1", limit = 3)
  }

  it("patches global extrema without reranking untouched partitions") {
    sql("CREATE TABLE sw_patch_jobs(k INT,ts INT,t INT) USING DELTA")
    sql("INSERT INTO sw_patch_jobs SELECT id,10, NULL FROM range(18)")
    val query = """SELECT k,ts,t,mx AS last_seen,mn AS first_seen,rn FROM (
      | SELECT *,MAX(t) OVER () AS mx,MIN(t) OVER () AS mn,
      | ROW_NUMBER() OVER (PARTITION BY k ORDER BY ts DESC,struct(*)) rn FROM sw_patch_jobs
      |) WHERE rn=1""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW sw_job_status $strict AS $query")
    intercept[AnalysisException](
      sql(s"CREATE MATERIALIZED VIEW sw_latest_only $strict AS $query AND mx IS NOT NULL")
    ).getMessage should include("OPERATOR_NOT_INCREMENTALIZABLE: max() over all rows sits in a view with a partitioned")
    sql("INSERT INTO sw_patch_jobs VALUES (1,9,99),(1,8,2)")
    refresh("sw_job_status", query, "false", limit = 3)
    sql("INSERT INTO sw_patch_jobs VALUES (3,12,10)")
    refresh("sw_job_status", query, "k<>3", limit = 2)
    sql("DELETE FROM sw_patch_jobs WHERE k=1 AND ts<10")
    refresh("sw_job_status", query, "false", limit = 1)
  }

  it("traces an exploded member to its ranked owner and keeps a losing member out of the result") {
    sql("CREATE TABLE sw_groups(k INT,ts INT,members ARRAY<INT>) USING DELTA")
    sql("CREATE TABLE sw_health(id INT,v INT) USING DELTA")
    sql("INSERT INTO sw_groups VALUES (1,1,array(7)),(1,2,array(8)),(2,1,array(7,7)),(3,1,array(4))")
    sql("INSERT INTO sw_health VALUES (7,1),(8,2),(4,5)")
    val query = """WITH ranked AS (
      | SELECT *, ROW_NUMBER() OVER (PARTITION BY k ORDER BY ts DESC, members) rn FROM sw_groups),
      |members AS (SELECT k,member FROM ranked LATERAL VIEW EXPLODE(members) m AS member WHERE rn=1),
      |scored AS (SELECT k,member,h.v,ROW_NUMBER() OVER (PARTITION BY k,member ORDER BY v DESC) chosen
      | FROM members m LEFT JOIN sw_health h ON m.member=h.id)
      |SELECT k,member,v FROM scored WHERE chosen=1""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW sw_team $strict AS $query")
    sql("UPDATE sw_health SET v=6 WHERE id=7")
    refresh("sw_team", query, "k<>2")
    sql("INSERT INTO sw_groups VALUES (2,2,array(8))")
    refresh("sw_team", query, "k<>2")
  }

  it("retains a constant UNION member even when it shares a key with a ranked row") {
    sql("CREATE TABLE sw_nodes(k STRING,t INT) USING DELTA")
    sql("INSERT INTO sw_nodes VALUES ('unknown',1),('kept',2)")
    val q = """WITH r AS (SELECT *,ROW_NUMBER() OVER (PARTITION BY k ORDER BY t DESC) rn FROM sw_nodes)
      |SELECT k,t FROM r WHERE rn=1 UNION ALL SELECT 'unknown',1""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW sw_members $strict AS $q")
    sql("INSERT INTO sw_nodes VALUES ('unknown',3)")
    refresh("sw_members", q, "k='kept'")
    sql("DELETE FROM sw_nodes WHERE k='unknown'")
    refreshMv("sw_members")
    assertMvCorrect("sw_members", q)
  }

  it("restricts the ranked dimension before crossing its rows with an unchanged date grid") {
    sql("CREATE TABLE sw_days(d INT) USING DELTA")
    sql("INSERT INTO sw_days VALUES (1),(2),(3),(4)")
    sql("CREATE TABLE sw_readings(k INT,d INT,v INT) USING DELTA")
    sql("INSERT INTO sw_readings SELECT CAST(id AS INT),1,10 FROM range(30)")
    val q = """WITH days AS (SELECT d FROM sw_days WHERE d IN (SELECT EXPLODE(SEQUENCE(1,3)))),
      |ranked AS (SELECT *,ROW_NUMBER() OVER (PARTITION BY k,d ORDER BY v DESC) rn FROM sw_readings),
      |latest AS (SELECT k,d,v FROM ranked WHERE rn=1),
      |keys AS (SELECT DISTINCT k FROM latest)
      |SELECT days.d,keys.k,l.v FROM days CROSS JOIN keys
      |LEFT JOIN latest l ON keys.k=l.k AND days.d=l.d""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW sw_grid $strict AS $q")
    sql("INSERT INTO sw_readings VALUES (3,1,20),(31,2,4)")
    refresh("sw_grid", q, "k NOT IN (3,31)")
    sql("DELETE FROM sw_readings WHERE k=31 OR (k=3 AND v=20)")
    refresh("sw_grid", q, "k NOT IN (3,31)")
  }

  it("repairs every spelling of a normalized full join key without changing the join predicate") {
    sql("CREATE TABLE sw_arrivals(k STRING,t INT) USING DELTA")
    sql("CREATE TABLE sw_departures(k STRING,t INT) USING DELTA")
    sql("INSERT INTO sw_arrivals VALUES ('X',1),('x',2),(NULL,3)")
    sql("INSERT INTO sw_departures VALUES ('X',4),(NULL,5)")
    sql("INSERT INTO sw_arrivals SELECT CAST(id AS STRING), 6 FROM range(30)")
    val q = """WITH l AS (SELECT *,ROW_NUMBER() OVER (PARTITION BY k ORDER BY t) rn FROM sw_arrivals),
      |r AS (SELECT *,ROW_NUMBER() OVER (PARTITION BY k ORDER BY t DESC) rn FROM sw_departures)
      |SELECT LOWER(COALESCE(r.k,l.k)) AS id,l.t AS arrived,r.t AS departed
      |FROM (SELECT * FROM l WHERE rn=1) l FULL JOIN (SELECT * FROM r WHERE rn=1) r
      |ON l.k=r.k""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW sw_timeline $strict AS $q")
    sql("INSERT INTO sw_departures VALUES ('x',7)")
    refresh("sw_timeline", q, "id IS NULL OR id <> 'x'", windows = 2)
    sql("DELETE FROM sw_arrivals WHERE k='X'")
    refresh("sw_timeline", q, "id IS NULL OR id <> 'x'", windows = 2)
  }

  it("rejects a full join key that invents an owner on the null-extended side") {
    sql("CREATE TABLE sw_open(k INT,t INT) USING DELTA")
    sql("CREATE TABLE sw_close(k INT,t INT) USING DELTA")
    sql("INSERT INTO sw_open VALUES (1,1),(2,2)")
    sql("INSERT INTO sw_close VALUES (1,2),(7,3)")
    val query = """WITH l AS (SELECT *,ROW_NUMBER() OVER (PARTITION BY k ORDER BY t) rn FROM sw_open),
      |r AS (SELECT *,ROW_NUMBER() OVER (PARTITION BY k ORDER BY t DESC) rn FROM sw_close)
      |SELECT COALESCE(COALESCE(l.k,-1),r.k) AS id,l.t AS opened,r.t AS closed
      |FROM (SELECT * FROM l WHERE rn=1) l FULL JOIN (SELECT * FROM r WHERE rn=1) r
      |ON COALESCE(l.k,-1)=r.k""".stripMargin
    val view = "sw_unsafe_full"
    sql(s"CREATE MATERIALIZED VIEW $view $strict AS $query")
    sql("DELETE FROM sw_close WHERE k=7")
    rejectWithoutProgress(view)
  }

  // The refresh refuses, typed, before it advances the view, its watermarks or its source cursors.
  private def rejectWithoutProgress(view: String): AnalysisException = {
    val failure = unchanged(view)(intercept[AnalysisException](refreshMv(view)))
    failure.getMessage should include("MATERIALIZED_VIEW_NOT_INCREMENTALIZABLE")
    failure
  }

  private def unchanged[T](view: String)(refused: => T): T = {
    def meta  = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get
    def state = (mvDataVersion(view), meta.changeWatermarks, CdfWatermarkCatalog.getAll(spark, view, meta.sourceTables))
    val before  = state
    val failure = refused
    state shouldBe before
    failure
  }

  it("rejects a session zone change before consuming a date-keyed deletion") {
    val zone = "spark.sql.session.timeZone"
    MvCommandHelper.withSessionConf(spark, Map(zone -> "UTC")) {
      sql("CREATE TABLE sw_moments(id INT, ts TIMESTAMP) USING DELTA")
      sql("INSERT INTO sw_moments VALUES (1,'2026-01-01 12:00:00'),(2,'2026-01-01 00:30:00'),(3,'2026-01-03 12:00:00')")
      sql("CREATE TABLE sw_labels(d DATE, label STRING) USING DELTA")
      sql("INSERT INTO sw_labels VALUES (DATE '2026-01-01','first'),(DATE '2026-01-03','stable')")
      val query = """WITH ranked AS (
        | SELECT id,CAST(ts AS DATE) d,ROW_NUMBER() OVER(PARTITION BY CAST(ts AS DATE) ORDER BY id DESC,ts) rn
        | FROM sw_moments
        |), labels AS (
        | SELECT *,ROW_NUMBER() OVER(PARTITION BY d ORDER BY label) rn FROM sw_labels
        |)
        |SELECT COALESCE(r.d,l.d) AS d,r.id,l.label FROM (SELECT * FROM ranked WHERE rn=1) r
        |FULL JOIN (SELECT * FROM labels WHERE rn=1) l ON r.d=l.d""".stripMargin
      sql(s"CREATE MATERIALIZED VIEW sw_daily $strict AS $query")
      sql("DELETE FROM sw_moments WHERE id=2")
      MvCommandHelper.withSessionConf(spark, Map(zone -> "America/Los_Angeles")) {
        unchanged("sw_daily")(intercept[WindowPartitionKeys.Unproven](refreshMv("sw_daily"))).getMessage should
          include(zone)
      }
      refresh("sw_daily", query, "d <> DATE '2026-01-01'")
    }
  }

  it("refuses an unanchored window join at CREATE and at ALTER, and without repairing a lagging cursor once STRICT") {
    sql("CREATE TABLE sw_input_rows (k INT, fk INT, t INT) USING DELTA")
    sql("CREATE TABLE sw_text (id INT, v STRING) USING DELTA")
    sql("INSERT INTO sw_input_rows VALUES (1,1,2),(2,2,3)")
    sql("INSERT INTO sw_text VALUES (1,'old'),(2,'same')")
    val q = """WITH a AS (SELECT k,fk,ROW_NUMBER() OVER(PARTITION BY k ORDER BY t,fk) r FROM sw_input_rows)
      |SELECT a.k,b.v FROM a LEFT JOIN sw_text b ON a.fk<b.id WHERE a.r=1""".stripMargin
    intercept[AnalysisException](sql(s"CREATE MATERIALIZED VIEW sw_no_owner $strict AS $q")).getMessage should
      include("equality anchor")
    // ALTER refuses it as CREATE does, and the view keeps its policy (#458).
    val view = "sw_no_owner_later"
    val id   = spark.sessionState.sqlParser.parseTableIdentifier(view)
    sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY AUTO AS $q")
    intercept[AnalysisException](
      sql(s"ALTER MATERIALIZED VIEW $view SET REFRESH POLICY INCREMENTAL STRICT")
    ).getMessage should include("equality anchor")
    val meta = MvCatalog.lookup(spark, id).get
    meta.refreshPolicy shouldBe RefreshPolicy.Auto
    // A view an engine without that check made STRICT still reaches the refresh, which refuses it before writing.
    MvCatalog.upsert(
      spark,
      meta.copy(properties = meta.properties ++ MvMetadata.refreshPolicyProperties(RefreshPolicy.IncrementalStrict))
    )
    meta.sourceTables.foreach(s => CdfWatermarkCatalog.put(spark, view, s, 0L))
    sql("UPDATE sw_text SET v='new' WHERE id=2")
    rejectWithoutProgress(view).getMessage should include("equality anchor")
  }

  it("reconstructs complete MAX_BY child groups before using their winning parent keys") {
    sql("CREATE TABLE sw_accounts (account INT, rev INT) USING DELTA")
    sql("CREATE TABLE sw_items (item STRING, account INT, amount INT, ts INT, seq INT) USING DELTA")
    sql("INSERT INTO sw_accounts SELECT id,1 FROM range(16)")
    sql("INSERT INTO sw_items SELECT concat('p',id),id,1,1,0 FROM range(16)")
    sql("INSERT INTO sw_items VALUES ('P1',2,4,2,0)")
    val query = """WITH ranked AS (
      | SELECT *,ROW_NUMBER() OVER(PARTITION BY account ORDER BY rev DESC) AS rn FROM sw_accounts
      |), chosen AS (
      | SELECT MAX_BY(STRUCT(account,amount),STRUCT(ts,seq,account,amount)) AS entry FROM sw_items GROUP BY LOWER(item)
      |), totals AS (
      | SELECT entry.account AS parent,SUM(CASE WHEN entry.amount>0 THEN entry.amount END) AS units,
      | COUNT(CASE WHEN entry.amount>0 THEN 1 END) AS n FROM chosen GROUP BY entry.account
      |)
      |SELECT a.account AS id,a.rev,b.units,b.n FROM ranked a LEFT JOIN totals b ON a.account=b.parent
      |WHERE a.rn=1""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW sw_totals $strict AS $query")
    sql("INSERT INTO sw_accounts VALUES (1,2)")
    refresh("sw_totals", query, "id <> 1")
    sql("DELETE FROM sw_items WHERE item='P1'")
    refresh("sw_totals", query, "id NOT IN (1,2)")
    sql("UPDATE sw_items SET account=3 WHERE item='p1'")
    refresh("sw_totals", query, "id NOT IN (1,3)")
    // Inserting a new winner does not retract the old parent in the source feed.
    sql("INSERT INTO sw_items VALUES ('P1',4,7,5,0)")
    refresh("sw_totals", query, "id NOT IN (3,4)")
    // Moving the winner to a different group exposes losers in both partitions.
    sql("UPDATE sw_items SET item='P5', account=6 WHERE item='P1'")
    refresh("sw_totals", query, "id NOT IN (3,4,5,6)")
  }

  it("keeps a lookup shared when a different union arm selects only one owner of a composite key") {
    sql("CREATE TABLE sw_tuple_bids(owner STRING, ref INT, score INT) USING DELTA")
    sql("CREATE TABLE sw_tuple_labels(ref INT, label STRING, rev INT) USING DELTA")
    sql("CREATE TABLE sw_tuple_extras(owner STRING, ref INT, label STRING) USING DELTA")
    sql("INSERT INTO sw_tuple_bids VALUES ('east',1,7),('west',1,8)")
    sql("INSERT INTO sw_tuple_bids SELECT concat('other',id),id,9 FROM range(2,17)")
    sql("INSERT INTO sw_tuple_labels VALUES (1,'A',1),(1,'B',1)")
    sql("INSERT INTO sw_tuple_labels SELECT id,'stable',1 FROM range(2,17)")
    def combined(join: String) = s"""WITH bids AS (
      | SELECT *,ROW_NUMBER() OVER(PARTITION BY owner ORDER BY score DESC) rn FROM sw_tuple_bids
      |), labels AS (
      | SELECT *,ROW_NUMBER() OVER(PARTITION BY ref ORDER BY rev DESC) rn FROM sw_tuple_labels
      |)
      |$join
      |UNION ALL SELECT owner,ref,label FROM sw_tuple_extras""".stripMargin
    val bids   = "(SELECT * FROM bids WHERE rn=1) b"
    val labels = "(SELECT * FROM labels WHERE rn=1) l"
    val right  = combined(s"SELECT b.owner,l.ref,l.label FROM $bids JOIN $labels ON b.ref=l.ref")
    val left = combined(
      s"SELECT b.owner,l.ref,MIN(l.label) AS label FROM $labels LEFT JOIN $bids ON b.ref=l.ref GROUP BY b.owner,l.ref"
    )
    // Covers tied STRICT views created before the determinism check.
    Incrementalization.asOlderEngine {
      sql(s"CREATE MATERIALIZED VIEW sw_tuple $strict AS $right")
      sql(s"CREATE MATERIALIZED VIEW sw_left_tuple $strict AS $left")
    }
    sql("INSERT INTO sw_tuple_extras VALUES ('west',1,'extra')")
    rejectWithoutProgress("sw_tuple").getMessage should include("ROW_NUMBER")
    rejectWithoutProgress("sw_left_tuple").getMessage should include("ROW_NUMBER")
    sql("INSERT INTO sw_tuple_labels VALUES (1,'C',2)")
    refresh("sw_tuple", right, "ref<>1", windows = 2)
    refresh("sw_left_tuple", left, "ref<>1", windows = 2)

    sql("INSERT INTO sw_tuple_bids VALUES ('gone',17,7),('gone',18,7)")
    sql("INSERT INTO sw_tuple_labels VALUES (17,'X',1),(18,'Y',1)")
    // One extra at each possible old tuple makes incomplete discovery observable
    // even when replay happens to pick the same winner as CREATE.
    sql("INSERT INTO sw_tuple_extras VALUES ('gone',17,'extra'),('gone',18,'extra')")
    Incrementalization.asOlderEngine {
      sql(s"CREATE MATERIALIZED VIEW sw_removed $strict AS $right")
      sql(s"CREATE MATERIALIZED VIEW sw_left_removed $strict AS $left")
    }
    sql("DELETE FROM sw_tuple_bids WHERE owner='gone'")
    // The only changed owner was deleted: no current bid ranks, and its labels are reached
    // only through that owner, so neither ranking has input while both extras survive.
    refresh("sw_removed", right, "ref<17", windows = 0)
    val scopes = RefreshProfileCatalog
      .scanAll(spark)
      .filter(r => r.viewName.endsWith("sw_removed") && r.stepName == "window_execution_scope")
    scopes.map(_.detail) shouldBe Seq("scope=affected_partitions;changed_keys=1;selected_rows=2")
    rejectWithoutProgress("sw_left_removed").getMessage should include("ROW_NUMBER")
  }

  it("uses branch tags only on the matching side of a lookup over the same union") {
    sql("CREATE TABLE sw_tag_items (id INT,sku INT,points INT) USING DELTA")
    sql("CREATE TABLE sw_rateset (id INT,sku INT,points INT) USING DELTA")
    sql("CREATE TABLE sw_tagged (tag STRING,id INT,sku INT,points INT) USING DELTA")
    sql("INSERT INTO sw_tag_items SELECT id,id,10 FROM range(18)")
    sql("INSERT INTO sw_rateset SELECT 100+id,id,1 FROM range(18)")
    sql("INSERT INTO sw_tagged VALUES ('item',205,5,8), ('rate',207,7,9), (NULL,305,5,6)")
    val q = """WITH feed AS (
      | SELECT 'item' AS tag, id, sku, points FROM sw_tag_items
      | UNION ALL SELECT 'rate' AS tag, id, sku, points FROM sw_rateset
      | UNION ALL SELECT tag, id, sku, points FROM sw_tagged
      |), rates AS (
      | SELECT sku, points FROM feed WHERE tag='rate'
      |), ranked AS (
      | SELECT l.id,l.points AS units,r.points AS rate,
      |   ROW_NUMBER() OVER (PARTITION BY l.id ORDER BY l.points DESC,r.points DESC) AS rn
      | FROM feed l LEFT JOIN rates r ON l.sku=r.sku AND l.tag='item'
      |)
      |SELECT id,units,rate FROM ranked WHERE rn=1""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW sw_tag_mv $strict AS $q")
    sql("UPDATE sw_rateset SET points=3 WHERE sku=5")
    refresh("sw_tag_mv", q, "id NOT IN (5,105,205)")
    sql("UPDATE sw_tagged SET tag='item' WHERE id=207")
    refresh("sw_tag_mv", q, "id NOT IN (7,207)")
    sql("UPDATE sw_tag_items SET points=2 WHERE id=6")
    refresh("sw_tag_mv", q, "id<>6")
  }

  it("traces a changed lookup occurrence even when the same feed is filtered out of the ranked union") {
    sql("CREATE TABLE sw_routes (code STRING, lane INT, ts INT, shown BOOLEAN) USING DELTA")
    sql("CREATE TABLE sw_spares (code STRING, lane INT, ts INT) USING DELTA")
    sql("INSERT INTO sw_routes SELECT concat(' P',id),id,1,true FROM range(16)")
    sql("INSERT INTO sw_spares SELECT concat('p',id),id,0 FROM range(16)")
    val q = """WITH pool AS (
      | SELECT code,lane,ts FROM sw_routes WHERE shown UNION ALL SELECT code,lane,ts FROM sw_spares
      |), best AS (
      | SELECT *,ROW_NUMBER() OVER(PARTITION BY lower(trim(code)) ORDER BY ts DESC,struct(*)) AS rn FROM pool
      |), latest AS (
      | SELECT *,ROW_NUMBER() OVER(PARTITION BY lane ORDER BY ts DESC,struct(*)) AS rn FROM sw_routes
      |)
      |SELECT lower(trim(b.code)) AS k, l.code AS marker FROM best b
      |LEFT JOIN latest l ON b.lane=l.lane AND l.rn=1 WHERE b.rn=1""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW sw_routed $strict AS $q")
    sql("INSERT INTO sw_routes VALUES ('side',1,3,false)")
    refresh("sw_routed", q, "k <> 'p1'", windows = 2)
    sql("UPDATE sw_routes SET lane=3 WHERE NOT shown")
    refresh("sw_routed", q, "k NOT IN ('p1','p3')")

    spark.conf.set(FeatureGate.StrictRepairEnabledKey, "true")
    try {
      sql("INSERT OVERWRITE sw_spares VALUES ('new',6,1)")
      val reset = sql(s"REFRESH MATERIALIZED VIEW sw_routed EXPECT QUERY HASH '$hash' IF EXISTS").head()
      reset.getAs[String]("outcome") shouldBe "incremental_executed"
      assertMvCorrect("sw_routed", q)
      sql("DROP TABLE sw_spares")
      sql("CREATE TABLE sw_spares (code STRING, lane INT, ts INT) USING DELTA")
      val start = mvDataVersion("sw_routed")
      intercept[IllegalStateException](refreshMv("sw_routed")).getMessage should include("INCREMENTAL STRICT")
      mvDataVersion("sw_routed") shouldBe start
    } finally spark.conf.unset(FeatureGate.StrictRepairEnabledKey)
  }

  it("restricts all repeated union arms beyond the literal limit after restart without losing null keys or copies") {
    val conf = extraSparkConf ++ Map(
      "spark.sql.catalogImplementation"             -> "hive",
      "spark.hadoop.javax.jdo.option.ConnectionURL" -> s"jdbc:derby:;databaseName=$warehouseDir/metastore;create=true",
      "spark.openivm.refresh.groupProjectionAffectedKeys.enabled" -> "true",
      FeatureGate.WindowSinglePassReplaceEnabledKey               -> "false"
    )
    restartSpark(conf)
    Seq("sw_red", "sw_blue").foreach { table =>
      sql(s"CREATE TABLE $table (k STRING, ts INT) USING DELTA")
      sql(s"INSERT INTO $table SELECT IF(id=0,NULL,CAST(id AS STRING)),1 FROM range(2501)")
      sql(s"CREATE MATERIALIZED VIEW ${table}_feed $strict AS SELECT * FROM $table")
    }
    def arm(feed: String, order: String) =
      s"""SELECT k,ts FROM (
         | SELECT *, ROW_NUMBER() OVER(PARTITION BY k ORDER BY ts $order) AS rn FROM $feed
         |) r WHERE rn=1""".stripMargin
    val q =
      Seq(arm("sw_red_feed", "ASC"), arm("sw_red_feed", "DESC"), arm("sw_blue_feed", "DESC")).mkString(" UNION ALL ")
    sql(s"CREATE MATERIALIZED VIEW sw_colors $strict AS $q")
    sql("INSERT INTO sw_red SELECT IF(id=0,NULL,CAST(id AS STRING)),2 FROM range(1001)")
    refreshMv("sw_red_feed")
    restartSpark(conf)
    // Without persistent MERGE deletion vectors the rows cannot be located, so the union arms keep their keyed MERGE.
    MvCommandHelper.withSessionConf(spark, Map("spark.databricks.delta.merge.deletionVectors.persistent" -> "false")) {
      refresh("sw_colors", q, "CAST(k AS INT) >= 1001", limit = 2002L, windows = 3)
    }
    val steps = RefreshProfileCatalog.scanAll(spark).filter(_.viewName.endsWith("sw_colors"))
    steps.map(_.stepName) should contain("union_rank_keys_merge")
    steps.filter(_.stepName == "window_execution_scope").map(_.detail) shouldBe
      Seq("scope=affected_partitions;changed_keys=1001;selected_rows=3003")
  }

  it("tracks the first qualifying group without resolving lookups against an empty ordinal target") {
    sql("CREATE TABLE sw_first_events(g INT, n INT) USING DELTA")
    sql("CREATE TABLE sw_first_labels(g INT, v INT) USING DELTA")
    sql("INSERT INTO sw_first_events VALUES (41,1),(42,1)")
    sql("INSERT INTO sw_first_labels VALUES (1,10)")
    sql("CREATE TABLE sw_first_groups(id INT, code INT) USING DELTA")
    sql("INSERT INTO sw_first_groups VALUES (41,1),(42,2)")
    val q = """WITH events AS (
        | SELECT x.n,m.code AS g FROM sw_first_events x JOIN sw_first_groups m ON x.g=m.id
        |), r AS (
        | SELECT g,n,n-ROW_NUMBER() OVER (PARTITION BY g ORDER BY n) AS start FROM events
        |), a AS (SELECT g,start,MAX(n) AS last_n FROM r GROUP BY g,start HAVING COUNT(*) >= 3),
        | candidates AS (
        | SELECT a.g,a.start,l.v,ROW_NUMBER() OVER (PARTITION BY a.g,a.start ORDER BY l.v) AS pos
        | FROM a LEFT JOIN sw_first_labels l ON l.g=a.g AND l.v>a.last_n
        |), resolved AS (SELECT * FROM candidates WHERE pos=1)
        | SELECT ROW_NUMBER() OVER (ORDER BY a.g,a.start,end_label.v) AS ord,
        | a.g,a.start,a.last_n,r.v,end_label.v AS end_v
        | FROM a LEFT JOIN resolved r ON a.g=r.g AND a.start=r.start
        | LEFT JOIN sw_first_labels end_label ON a.last_n=end_label.g""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW sw_first $strict AS $q")
    val initial = mvDataVersion("sw_first")
    def check(): Unit = {
      val result = sql(s"REFRESH MATERIALIZED VIEW sw_first EXPECT QUERY HASH '$hash' IF EXISTS").head()
      withClue(result) {
        result.getAs[String]("outcome") shouldBe "incremental_executed"
        result.getAs[String]("reason") shouldBe "window_partition_keys"
      }
      assertMvCorrect("sw_first", q)
    }
    sql("INSERT INTO sw_first_events VALUES (41,2)")
    sql("INSERT INTO sw_first_labels VALUES (2,20)")
    check()
    mvDataVersion("sw_first") shouldBe initial
    sql("INSERT INTO sw_first_events VALUES (42,2),(42,3)")
    check()
    sql("INSERT INTO sw_first_labels VALUES (3,30)")
    check()
    sql("DELETE FROM sw_first_events WHERE n=3")
    check()
  }

  it("cancels unused changes across a shared window source but retains filters, distinct keys and aggregates") {
    sql("CREATE TABLE sw_shared_items (k INT, v INT, tag STRING, visible BOOLEAN, stamp INT) USING DELTA")
    sql("INSERT INTO sw_shared_items VALUES (1,5,'a',true,1),(1,5,'b',true,1),(2,6,'c',true,1)")
    val q = """WITH owners AS (
      | SELECT k,v,tag,visible, k + 1 AS bucket FROM sw_shared_items
      |), tags AS (
      | SELECT DISTINCT bucket,tag FROM owners WHERE visible
      |), levels AS (
      | SELECT bucket,ROW_NUMBER() OVER (PARTITION BY bucket ORDER BY tag) AS pos FROM tags
      |), summary AS (
      | SELECT bucket, COUNT(*) AS n FROM levels GROUP BY bucket
      |) SELECT l.k,l.v,s.n FROM owners l LEFT JOIN summary s ON l.bucket=s.bucket""".stripMargin
    val view = "sw_shared_levels"
    sql(s"CREATE MATERIALIZED VIEW $view $strict AS $q")
    def check(change: String, unchanged: Boolean): Unit = {
      val start = mvDataVersion(view)
      sql(change)
      val id =
        sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head().getAs[String]("refresh_id")
      val steps = RefreshProfileCatalog.scanAll(spark).filter(_.refreshId == id)
      if (unchanged) steps.map(_.stepName) should contain("change_images_netted")
      steps.exists(s =>
        s.stepName == "runtime_empty_delta_skip" && s.detail.contains("signal=limit1_empty")
      ) shouldBe unchanged
      (mvDataVersion(view) == start) shouldBe unchanged
      assertMvCorrect(view, q)
    }
    check("UPDATE sw_shared_items SET stamp=2", unchanged = true)
    check("UPDATE sw_shared_items SET tag='a' WHERE tag='b'", unchanged = false)
    check("UPDATE sw_shared_items SET visible=false WHERE k=1", unchanged = false)
    check("INSERT INTO sw_shared_items VALUES (2,6,'c',true,3)", unchanged = false)
  }
}

object StrictWindowCdfSpec {
  @volatile private var jobs: java.util.concurrent.CountDownLatch = _
}
