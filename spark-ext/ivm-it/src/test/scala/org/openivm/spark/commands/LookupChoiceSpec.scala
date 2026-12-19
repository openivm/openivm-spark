package org.openivm.spark.commands

import java.io.{File, PrintWriter}
import java.lang.management.ManagementFactory
import java.util.concurrent.{CountDownLatch, Executors, TimeUnit}
import java.util.zip.GZIPOutputStream
import java.io.FileOutputStream

import org.apache.spark.scheduler._
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.execution.ui.{SparkListenerSQLAdaptiveExecutionUpdate, SparkListenerSQLExecutionEnd, SparkListenerSQLExecutionStart}
import org.apache.spark.sql.functions._
import org.openivm.spark.common.{MvCatalog, RefreshPolicy, RefreshTypeCode}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class LookupChoiceSpec extends IvmParitySpecBase("lookup-choice") with CdfMode {
  private val root = new File(sys.env("LOOKUP_DIR"))
  private val rounds = sys.env("LOOKUP_ROUNDS").split(",").toList
  private val skew = rounds.forall(_.startsWith("hot"))
  private val compact = rounds.contains("qauto1")
  private val compactConf = "spark.databricks.delta.autoCompact.enabled"
  private val identityByView = scala.collection.mutable.Map.empty[String,String]
  private val out = new PrintWriter(new File(root, "steps.tsv"))
  private def record(xs: Any*): Unit = out.synchronized {
    out.println(xs.mkString("\t").replace('\n', ' '))
    out.flush()
  }
  override protected def sparkMaster = "local[16]"
  override protected def extraSparkConf = Map(
    "spark.openivm.profile.refresh" -> "true", "spark.openivm.queryLog.enabled" -> "true",
    "spark.openivm.delta.autoCompact" -> compact.toString,
    "spark.sql.shuffle.partitions" -> "64", "spark.sql.adaptive.enabled" -> "true",
    "spark.sql.autoBroadcastJoinThreshold" -> "10485760",
    "spark.openivm.refresh.adaptiveBroadcast.enabled" -> "false",
    "spark.databricks.delta.history.metricsEnabled" -> "true",
    "spark.databricks.delta.stats.collect" -> "true",
    "spark.databricks.delta.dataSkipping.numIndexedCols" -> "32",
    "spark.sql.ui.retainedExecutions" -> "30",
    "spark.default.parallelism" -> "16"
  )

  private class Trace(tag: String) extends SparkListener {
    val events = new PrintWriter(new File(root, tag + ".tsv"))
    val plans = new PrintWriter(new GZIPOutputStream(new FileOutputStream(new File(root, tag + ".plans.gz"))))
    override def onOtherEvent(event: SparkListenerEvent): Unit = event match {
      case s: SparkListenerSQLExecutionStart =>
        events.println(s"sql\t${s.executionId}\t${s.time}\t${s.description.replace('\n',' ').take(150)}")
        plans.println(s"START ${s.executionId} ${s.description}\n${s.physicalPlanDescription}")
      case u: SparkListenerSQLAdaptiveExecutionUpdate =>
        plans.println(s"AQE ${u.executionId}\n${u.physicalPlanDescription}")
      case e: SparkListenerSQLExecutionEnd => events.println(s"end\t${e.executionId}\t${e.time}")
      case _ => ()
    }
    override def onJobStart(j: SparkListenerJobStart): Unit =
      events.println(Seq("job", j.jobId, j.time, j.properties.getProperty("spark.jobGroup.id"),
        j.properties.getProperty("spark.sql.execution.id"), j.stageIds.mkString(",")).mkString("\t"))
    override def onStageSubmitted(s: SparkListenerStageSubmitted): Unit =
      events.println(Seq("stage", s.stageInfo.stageId, s.stageInfo.submissionTime.getOrElse(0L),
        s.properties.getProperty("spark.jobGroup.id"), s.properties.getProperty("spark.sql.execution.id"),
        s.stageInfo.name).mkString("\t"))
    override def onTaskEnd(e: SparkListenerTaskEnd): Unit = Option(e.taskMetrics).foreach { m =>
      events.println(Seq("task", e.stageId, e.taskInfo.launchTime, e.taskInfo.finishTime, m.executorRunTime,
        m.executorCpuTime, m.inputMetrics.recordsRead, m.inputMetrics.bytesRead, m.outputMetrics.recordsWritten,
        m.shuffleReadMetrics.recordsRead, m.shuffleWriteMetrics.recordsWritten, m.diskBytesSpilled).mkString("\t"))
    }
  }

  private val policy = "REFRESH POLICY INCREMENTAL STRICT"
  private val tables = List("lk_base", "lk_one", "lk_two")
  private val names = "engagement_path,v1,v2,v3,v4"
  private val query =
    """SELECT a.engagement_path, COALESCE(a.x,'na') AS v1, COALESCE(a.y,'ny') AS v2,
      | COALESCE(b.x,'nb') AS v3, COALESCE(c.x,'nc') AS v4
      | FROM (SELECT * FROM lk_base WHERE active = 1) a
      | LEFT JOIN (SELECT * FROM lk_one WHERE active = 1) b ON a.engagement_path = b.engagement_path
      | LEFT JOIN (SELECT * FROM lk_two WHERE active = 1) c ON a.engagement_path = c.engagement_path""".stripMargin
  private def meta(v: String) = MvCatalog.lookup(spark, TableIdentifier(v, Some("default"))).get
  private def costs(v: String): String = meta(v).properties.toSeq.filter(_._1.endsWith("_ms")).sorted.mkString(";")
  private def put(v: String, ms: Long): Unit = {
    val m = meta(v)
    MvCatalog.upsert(spark, m.copy(properties = m.properties + (RecomputeDiff.LoadMsProperty -> ms.toString)))
  }
  private def init(): Unit = {
    tables.zipWithIndex.foreach { case (t,i) =>
      val n = if (i == 2) 137965 else 137976
      val key = List("WHEN id=200 THEN 201", "WHEN id=6 THEN 166006", "WHEN id=8 THEN 166008")(i) +
        (if (skew && i==0) " WHEN id BETWEEN 1250 AND 2499 THEN 1250" else "")
      sql(s"CREATE TABLE $t (rid BIGINT, engagement_path STRING, x STRING, y STRING, active INT) USING DELTA")
      sql(s"""INSERT INTO $t SELECT /*+ COALESCE(${if (compact) 7 else 4}) */ id,
        | IF(id=0,NULL,concat('path-', CASE $key WHEN id%109=108 THEN id-1 ELSE id END)),
        | IF(id%13=0,NULL,concat('x',id%17)), IF(id%11=0,NULL,concat('y',id%7)), IF(id%109=108,0,1)
        | FROM range($n)""".stripMargin)
    }
  }
  private def b2(): Unit = {
    sql("UPDATE lk_base SET x=IF(rid=10,NULL,'new'), y=IF(rid=11,'old',NULL) WHERE rid BETWEEN 10 AND 12")
    sql("UPDATE lk_one SET engagement_path='path-6' WHERE rid=7")
    sql("UPDATE lk_two SET engagement_path='path-8' WHERE rid=9")
    if (skew) {
      sql("UPDATE lk_one SET x=NULL WHERE rid=1250")
      sql("UPDATE lk_base SET engagement_path=CASE WHEN rid=0 THEN 'path-7' ELSE NULL END WHERE rid IN (0,8)")
    }
    tables.zipWithIndex.foreach { case (t,i) => sql(s"""INSERT INTO $t SELECT /*+ COALESCE(1) */ id,
      | concat('path-',IF(id<200021,id,id+${i*1000})), IF(id%2=0,NULL,'new'),'y',1 FROM range(200000,200122)""".stripMargin) }
  }
  private def setupLoad(): Unit = (1 to 7).foreach { i =>
    sql(s"""CREATE TABLE load$i USING DELTA AS SELECT /*+ COALESCE(6) */ id, id % 35001 AS k,
       | sha2(concat('$i-',id),256) AS payload FROM range(650000)""".stripMargin)
  }
  private def load(ss: SparkSession, i: Int, start: CountDownLatch, stop: CountDownLatch): Long = {
    SparkSession.setActiveSession(ss)
    ss.sparkContext.setJobGroup(s"peer$i", s"peer$i")
    start.await()
    val t = System.nanoTime()
    var n = 0
    while (n < 3 && stop.getCount > 0) {
      ss.sql(s"""CREATE OR REPLACE TABLE roll$i USING DELTA AS SELECT a.k, count(*) AS n,
      | max(sha2(concat(a.payload,b.payload),256)) AS last_payload
      | FROM load$i a INNER JOIN load$i b ON a.id=b.id GROUP BY a.k""".stripMargin).collect()
      n += 1
    }
    (System.nanoTime()-t)/1000000L
  }

  private def run(v: String, tag: String, concurrent: Boolean): Unit = {
    val sc = spark.sparkContext
    val pool = Executors.newFixedThreadPool(7)
    val latch = new CountDownLatch(1)
    val stop = new CountDownLatch(1)
    val peers = (1 to (if (concurrent) 7 else 0)).map { i =>
      val ss = spark.newSession()
      pool.submit(new java.util.concurrent.Callable[Long] { def call(): Long = load(ss, i, latch, stop) })
    }
    org.apache.spark.OpenIvmCostCountBus.drain(sc)
    val tr = new Trace(tag)
    sc.addSparkListener(tr)
    sc.setJobGroup(tag, tag)
    val bean = ManagementFactory.getThreadMXBean
    if (bean.isThreadContentionMonitoringSupported && !bean.isThreadContentionMonitoringEnabled)
      bean.setThreadContentionMonitoringEnabled(true)
    val tid = Thread.currentThread().getId
    val before = bean.getThreadInfo(tid)
    val cpu = bean.getCurrentThreadCpuTime
    val start = System.currentTimeMillis()
    latch.countDown()
    try refreshMv(v)
    finally {
      val end = System.currentTimeMillis()
      stop.countDown()
      val after = bean.getThreadInfo(tid)
      record(tag, "wall", start, end, end-start, (bean.getCurrentThreadCpuTime-cpu)/1000000L,
        after.getBlockedTime-before.getBlockedTime, after.getWaitedTime-before.getWaitedTime)
      sc.clearJobGroup()
      pool.shutdown()
      require(pool.awaitTermination(180,TimeUnit.SECONDS))
      org.apache.spark.OpenIvmCostCountBus.drain(sc)
      sc.removeSparkListener(tr)
      tr.events.close()
      tr.plans.close()
      if (concurrent) record(tag,"peers",peers.map(_.get()).mkString(","))
    }
    record(tag,"cost",costs(v))
    val profiles = sql("SHOW OPENIVM REFRESH PROFILE").collect().filter(_.getString(1).endsWith(v))
    val latest = profiles.maxBy(_.getTimestamp(2).getTime).getString(0)
    profiles.filter(_.getString(0)==latest).sortBy(_.getInt(3)).foreach(r =>
      record(tag,"step",r.getInt(3),r.getString(4),r.getLong(5),r.getString(6)))
    val logs = sql("SHOW OPENIVM QUERY LOG").collect()
    val q = new PrintWriter(new File(root, tag+".sql"))
    try logs.filter(r => r.toString.contains(v)).foreach(r => q.println(r.getString(9)+";"))
    finally q.close()
  }
  private def check(tag: String, kind: String, a: DataFrame, b: DataFrame): Unit = {
    val extra = a.exceptAll(b).count()
    val missing = b.exceptAll(a).count()
    record(tag,kind,extra,missing)
    require(extra==0 && missing==0,s"$tag $kind: $extra extra, $missing missing")
  }
  private def inventory(v: String, tag: String): Unit = {
    val m = meta(v)
    val table = s"delta.`${m.location}`"
    val detail = sql(s"DESCRIBE DETAIL $table").select("id","numFiles","sizeInBytes").head()
    val props = sql(s"SHOW TBLPROPERTIES $table").collect().map(r=>r.getString(0)->r.getString(1)).toMap
    val auto = props.get("delta.autoOptimize.autoCompact")
    record(tag,"inventory",detail,m.lastVersion,auto,spark.conf.getOption(compactConf),spark.conf.getOption("spark.databricks.delta.autoCompact.minNumFiles"))
    require(identityByView.getOrElseUpdate(v,detail.getString(0)) == detail.getString(0))
    require(m.lastVersion == mvDataVersion(v))
    if (compact) {
      require(auto.contains("true") && spark.conf.getOption(compactConf).isEmpty)
      require(props.get("delta.enableChangeDataFeed").contains("true"))
    }
  }
  private def verify(v: String, tag: String, old: Long): Unit = {
    val path = meta(v).location
    val version = mvDataVersion(v)
    inventory(v,tag)
    val expected = sql(query).withColumn("openivm_left_key", col("engagement_path"))
    val cols = expected.columns.toList
    def stored(n: Long) = spark.read.format("delta").option("versionAsOf",n).load(path).selectExpr(cols:_*)
    val prior = stored(old)
    val history = sql(s"DESCRIBE HISTORY delta.`$path`").where(s"version>$old").select("version","operation","operationMetrics")
    history.collect().foreach(r=>record(tag,"delta",r))
    check(tag,"physical",stored(version),expected)
    if (version > old) {
      val feed = spark.read.format("delta").option("readChangeFeed","true").option("startingVersion",old+1)
        .option("endingVersion",version).load(path)
      feed.groupBy("_change_type").count().collect().foreach(r=>record(tag,"cdf",r))
      val plus = feed.where("_change_type IN ('insert','update_postimage')").selectExpr(cols:_*)
      val minus = feed.where("_change_type IN ('delete','update_preimage')").selectExpr(cols:_*)
      if (compact) {
        check(tag,"rawPlus",plus,expected.exceptAll(prior))
        check(tag,"rawMinus",minus,prior.exceptAll(expected))
      }
      check(tag,"netCDF",prior.union(plus),expected.union(minus))
    } else check(tag,"unchanged",prior,expected)
    refreshMv(v+"_child")
    assertMvCorrect(v+"_child",query)
    record(tag,"downstream","ok")
  }
  it("compares matched direct-key first refreshes") {
    if (compact) {
      spark.conf.unset(compactConf)
      require(spark.sparkContext.getConf.getBoolean("spark.openivm.delta.autoCompact",false))
      require(spark.conf.getOption(compactConf).isEmpty)
      record("policy","spark.openivm.delta.autoCompact",spark.sparkContext.getConf.get("spark.openivm.delta.autoCompact"),
        compactConf,spark.conf.getOption(compactConf))
    }
    record("settings",spark.version,Runtime.getRuntime.maxMemory(),spark.sparkContext.master,rounds)
    init()
    if (rounds.exists(_.startsWith("c"))) setupLoad()
    rounds.foreach { r =>
      val v = "lk_"+r
      sql(s"CREATE MATERIALIZED VIEW $v $policy AS $query")
      val m = meta(v)
      val schema = spark.read.format("delta").load(m.location).schema
      inventory(v,r)
      sql("SHOW OPENIVM REFRESH PROFILE").collect().filter(row=>row.getString(1).endsWith(v) &&
        row.getString(6).contains("compaction_deferred_small_files")).foreach(row=>record(r,"create_detail",row.getString(6)))
      record(r,"create",m.refreshPolicy,m.refreshTypeName,m.sourceTables,schema.simpleString,costs(v))
      require(m.refreshType == RefreshTypeCode.SimpleProjection && m.refreshPolicy == RefreshPolicy.IncrementalStrict)
      require(schema.fieldNames.contains("openivm_left_key"))
      if (skew) {
        val guard = LeftJoinKeyedRepairGuard.evaluate(spark.read.format("delta").load(m.location),
          "openivm_left_key",sql("SELECT 'path-1250' AS k"))(())
        record(r,"stored_guard",guard.detail)
        require(!guard.keyed && guard.reason=="pair_work")
      }
      sql(s"CREATE MATERIALIZED VIEW ${v}_child $policy AS SELECT $names FROM $v")
    }
    b2()
    rounds.foreach { r =>
      val v = "lk_"+r
      val version = mvDataVersion(v)
      val actual = meta(v).properties(RecomputeDiff.LoadMsProperty).toLong
      if (r.contains("diff")) put(v,0L)
      else if (r.contains("prog")) put(v,Long.MaxValue/8)
      else if (r.contains("pin")) put(v,3058L)
      run(v,r+"B2",r.startsWith("c"))
      if (!r.contains("auto")) put(v,if (compact || r.contains("pin")) 3058L else actual)
      verify(v,r+"B2",version)
    }
    val selected = if (compact) rounds else rounds.filter(r=>r.endsWith("1") && r.startsWith("q"))
    tables.foreach(t=>sql(s"INSERT INTO $t VALUES(300000,'path-300000',NULL,'b3',1)"))
    selected.foreach { r =>
      val v = "lk_"+r
      val old = mvDataVersion(v)
      run(v,r+"B3",r.startsWith("c"))
      verify(v,r+"B3",old)
      if (!compact) {
        val stable = mvDataVersion(v)
        run(v,r+"Idle",false)
        require(stable==mvDataVersion(v))
        verify(v,r+"Idle",stable)
      }
    }
    if (!compact) {
    sql("UPDATE lk_base SET engagement_path=CASE WHEN rid=0 THEN 'path-7' ELSE NULL END WHERE rid IN (0,8)")
    sql("INSERT INTO lk_one VALUES(400000,'path-201','x14',NULL,1),(400001,NULL,'never',NULL,1)")
    sql("INSERT INTO lk_two VALUES(400000,'path-201','x14',NULL,1)")
    selected.take(2).foreach { r =>
      val v = "lk_"+r
      val old = mvDataVersion(v)
      run(v,r+"Null",false)
      verify(v,r+"Null",old)
    }
    }
    out.close()
  }
}
