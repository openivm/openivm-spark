package org.openivm.spark.commands

import java.io.{File, FileOutputStream, PrintWriter}
import java.lang.management.ManagementFactory
import java.util.concurrent.{Callable, CountDownLatch, Executors, TimeUnit}
import java.util.zip.GZIPOutputStream

import scala.collection.mutable

import org.apache.spark.scheduler._
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.execution.ui.{
  SparkListenerSQLAdaptiveExecutionUpdate,
  SparkListenerSQLExecutionEnd,
  SparkListenerSQLExecutionStart
}
import org.apache.spark.sql.functions._
import org.openivm.spark.common.{FeatureGate, MvCatalog, RefreshPolicy, RefreshTypeCode, SparkRefreshRewriter}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** Linked B2+B3 comparison of the native LEFT JOIN tail (two MERGEs) against one fused MERGE.
  * Rounds are `<condition><arm><n>`: condition w (warm-up, natural cost), n (quiet, natural cost), q (quiet),
  * l (fixed-work peer wave), g (quiet guarded refresh) or p (quiet, program at every step). q, l and g keep the B2
  * program and use the SF100 load
  * cost afterwards. Arm c runs two MERGEs, t one MERGE over the inline source, m one MERGE over the cached source
  * view and r one MERGE over the cached source relation.
  */
class LookupChoiceSpec extends IvmParitySpecBase("lookup-choice") with CdfMode {
  private val root       = new File(sys.env("LOOKUP_DIR"))
  private val rounds     = sys.env("LOOKUP_ROUNDS").split(",").toList
  private val skew       = sys.env.get("LOOKUP_SKEW").contains("true")
  private val edge       = sys.env.getOrElse("LOOKUP_EDGE", "")
  private val peerRuns   = sys.env.getOrElse("LOOKUP_PEER_RUNS", "2").toInt
  private val seam       = "openivm.tm.tailApply"
  private val compactConf = "spark.databricks.delta.autoCompact.enabled"
  private val programLoad = 600000L
  private val identityByView = mutable.Map.empty[String, String]
  private val out            = new PrintWriter(new File(root, "steps.tsv"))
  private def record(xs: Any*): Unit = out.synchronized {
    out.println(xs.mkString("\t").replace('\n', ' '))
    out.flush()
  }
  override protected def sparkMaster = "local[16]"
  override protected def extraSparkConf = Map(
    "spark.openivm.profile.refresh"                                 -> "true",
    "spark.openivm.queryLog.enabled"                                -> "true",
    "spark.openivm.delta.autoCompact"                               -> "true",
    "spark.openivm.refresh.adaptiveBroadcast.enabled"               -> "false",
    "spark.sql.shuffle.partitions"                                  -> "64",
    "spark.databricks.delta.snapshotPartitions"                     -> "64",
    "spark.sql.adaptive.enabled"                                    -> "true",
    "spark.sql.autoBroadcastJoinThreshold"                          -> "104857600",
    "spark.databricks.delta.merge.materializeSource"                -> "none",
    "spark.databricks.delta.merge.failSourceCachedAfterMaterialization" -> "false",
    "spark.databricks.delta.history.metricsEnabled"                 -> "true",
    "spark.databricks.delta.stats.collect"                          -> "true",
    "spark.sql.ui.retainedExecutions"                               -> "30",
    "spark.default.parallelism"                                     -> "16"
  )

  private final class Trace(tag: String) extends SparkListener {
    val events                    = new PrintWriter(new File(root, tag + ".tsv"))
    private val plans             = mutable.LinkedHashMap.empty[Long, StringBuilder]
    private val groups            = mutable.Map.empty[Long, String]
    private def line(xs: Any*): Unit = events.synchronized(events.println(xs.mkString("\t").replace('\n', ' ')))
    private def plan(id: Long, text: String): Unit = plans.synchronized {
      plans.getOrElseUpdate(id, new StringBuilder).append(text).append('\n')
    }
    override def onOtherEvent(event: SparkListenerEvent): Unit = event match {
      case s: SparkListenerSQLExecutionStart =>
        line("sql", s.executionId, s.time, s.description.take(150))
        plan(s.executionId, s"START ${s.executionId} ${s.description}\n${s.physicalPlanDescription}")
      case u: SparkListenerSQLAdaptiveExecutionUpdate =>
        plan(u.executionId, s"AQE ${u.executionId}\n${u.physicalPlanDescription}")
      case e: SparkListenerSQLExecutionEnd => line("end", e.executionId, e.time)
      case _                               => ()
    }
    override def onJobStart(j: SparkListenerJobStart): Unit = {
      val group = Option(j.properties.getProperty("spark.jobGroup.id")).getOrElse("")
      val exec  = Option(j.properties.getProperty("spark.sql.execution.id"))
      exec.foreach(e => groups.synchronized(groups.getOrElseUpdate(e.toLong, group)))
      line("job", j.jobId, j.time, group, exec.getOrElse(""), j.stageIds.mkString(","))
    }
    override def onJobEnd(j: SparkListenerJobEnd): Unit = line("jobend", j.jobId, j.time)
    override def onStageSubmitted(s: SparkListenerStageSubmitted): Unit =
      line(
        "stage",
        s.stageInfo.stageId,
        s.stageInfo.submissionTime.getOrElse(0L),
        Option(s.properties).map(_.getProperty("spark.jobGroup.id")).orNull,
        Option(s.properties).map(_.getProperty("spark.sql.execution.id")).orNull,
        s.stageInfo.numTasks,
        s.stageInfo.name
      )
    override def onTaskEnd(e: SparkListenerTaskEnd): Unit = Option(e.taskMetrics).foreach { m =>
      line(
        "task",
        e.stageId,
        e.taskInfo.launchTime,
        e.taskInfo.finishTime,
        m.executorRunTime,
        m.executorCpuTime / 1000000L,
        m.inputMetrics.recordsRead,
        m.inputMetrics.bytesRead,
        m.outputMetrics.recordsWritten,
        m.shuffleReadMetrics.recordsRead,
        m.shuffleWriteMetrics.recordsWritten,
        m.shuffleReadMetrics.fetchWaitTime,
        m.diskBytesSpilled
      )
    }
    def close(target: String): Unit = {
      events.close()
      val gz = new PrintWriter(new GZIPOutputStream(new FileOutputStream(new File(root, tag + ".plans.gz"))))
      try plans.synchronized {
        plans.foreach { case (id, text) =>
          if (groups.synchronized(groups.get(id)).forall(_ == target)) gz.println(text)
        }
      }
      finally gz.close()
    }
  }

  private val policy = "REFRESH POLICY INCREMENTAL STRICT"
  private val tables = List("lk_base", "lk_one", "lk_two")
  private val names  = "engagement_path,v1,v2,v3,v4"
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
  private def guarded(r: String) = r.startsWith("g")
  private def hash(r: String) =
    java.security.MessageDigest.getInstance("MD5").digest(r.getBytes("UTF-8")).map(b => f"$b%02x").mkString
  private def refreshTarget(v: String): Unit = {
    val r = v.stripPrefix("lk_")
    // A guarded refresh requires synchronous state synchronization; this condition checks routing only.
    if (guarded(r)) {
      spark.conf.set(FeatureGate.StateSyncAsyncEnabledKey, "false")
      try sql(s"REFRESH MATERIALIZED VIEW $v EXPECT QUERY HASH '${hash(r)}' IF EXISTS").collect()
      finally spark.conf.unset(FeatureGate.StateSyncAsyncEnabledKey)
    }
    else refreshMv(v)
  }
  private def arm(r: String): Unit =
    System.setProperty(seam, Map('c' -> "false", 't' -> "inline", 'm' -> "cached", 'r' -> "leaf")(r.charAt(1)))

  private def init(): Unit = {
    tables.zipWithIndex.foreach { case (t, i) =>
      val n = if (i == 2) 137965 else 137976
      val key = List("WHEN id=200 THEN 201", "WHEN id=6 THEN 166006", "WHEN id=8 THEN 166008")(i) +
        (if (skew && i == 0) " WHEN id BETWEEN 1250 AND 2499 THEN 1250" else "")
      sql(s"CREATE TABLE $t (rid BIGINT, engagement_path STRING, x STRING, y STRING, active INT) USING DELTA")
      sql(s"""INSERT INTO $t SELECT /*+ COALESCE(7) */ id,
             | IF(id=0 AND ${edge != "absent_null"},NULL,concat('path-', CASE $key WHEN id%109=108 THEN id-1 ELSE id END)),
             | IF(id%13=0,NULL,concat('x',id%17)), IF(id%11=0,NULL,concat('y',id%7)), IF(id%109=108,0,1)
             | FROM range($n)""".stripMargin)
    }
  }
  private def b2(): Unit = {
    sql("UPDATE lk_base SET x=IF(rid=10,NULL,'new'), y=IF(rid=11,'old',NULL) WHERE rid BETWEEN 10 AND 12")
    sql("UPDATE lk_one SET engagement_path='path-6' WHERE rid=7")
    if (edge != "partial") sql("UPDATE lk_two SET engagement_path='path-8' WHERE rid=9")
    if (skew)
      sql("UPDATE lk_one SET x=NULL WHERE rid=1250")
    if (edge == "absent_null")
      sql("UPDATE lk_base SET engagement_path=CASE WHEN rid=0 THEN 'path-7' ELSE NULL END WHERE rid IN (0,8)")
    tables.zipWithIndex.filterNot { case (_, i) => edge == "partial" && i == 2 }.foreach { case (t, i) =>
      sql(s"""INSERT INTO $t SELECT /*+ COALESCE(1) */ id,
             | concat('path-',IF(id<200021,id,id+${i * 1000})), IF(id%2=0,NULL,'new'),'y',1
             | FROM range(200000,200122)""".stripMargin)
    }
  }
  private def b4(): Unit = {
    sql("UPDATE lk_base SET engagement_path=CASE WHEN rid=0 THEN 'path-7' ELSE NULL END WHERE rid IN (0,8)")
    sql("INSERT INTO lk_one VALUES(400000,'path-201','x14',NULL,1),(400001,NULL,'never',NULL,1)")
    sql("INSERT INTO lk_two VALUES(400000,'path-201','x14',NULL,1)")
  }
  private def setupLoad(): Unit = (1 to 7).foreach { i =>
    sql(s"""CREATE TABLE load$i USING DELTA AS SELECT /*+ COALESCE(6) */ id, id % 35001 AS k,
           | sha2(concat('$i-',id),256) AS payload FROM range(650000)""".stripMargin)
  }
  private def peer(ss: SparkSession, i: Int, start: CountDownLatch, t0: Long): String = {
    SparkSession.setActiveSession(ss)
    ss.sparkContext.setJobGroup(s"peer$i", s"peer$i")
    start.await()
    val ends = (1 to peerRuns).map { _ =>
      ss.sql(s"""CREATE OR REPLACE TABLE roll$i USING DELTA AS SELECT a.k, count(*) AS n,
                | max(sha2(concat(a.payload,b.payload),256)) AS last_payload
                | FROM load$i a INNER JOIN load$i b ON a.id=b.id GROUP BY a.k""".stripMargin).collect()
      (System.nanoTime() - t0) / 1000000L
    }
    ends.mkString("/")
  }

  private def run(v: String, tag: String, loaded: Boolean): Unit = {
    val sc     = spark.sparkContext
    val pool   = Executors.newFixedThreadPool(7)
    val latch  = new CountDownLatch(1)
    val origin = System.nanoTime()
    val peers = (1 to (if (loaded) 7 else 0)).map { i =>
      val ss = spark.newSession()
      pool.submit(new Callable[String] { def call(): String = peer(ss, i, latch, origin) })
    }
    org.apache.spark.OpenIvmCostCountBus.drain(sc)
    val tr = new Trace(tag)
    sc.addSparkListener(tr)
    sc.setJobGroup(tag, tag)
    val bean = ManagementFactory.getThreadMXBean
    if (bean.isThreadContentionMonitoringSupported && !bean.isThreadContentionMonitoringEnabled)
      bean.setThreadContentionMonitoringEnabled(true)
    val tid    = Thread.currentThread().getId
    val before = bean.getThreadInfo(tid)
    val cpu    = bean.getCurrentThreadCpuTime
    val start  = System.currentTimeMillis()
    latch.countDown()
    try refreshTarget(v)
    finally {
      val end   = System.currentTimeMillis()
      val after = bean.getThreadInfo(tid)
      record(
        tag,
        "wall",
        start,
        end,
        end - start,
        (bean.getCurrentThreadCpuTime - cpu) / 1000000L,
        after.getBlockedTime - before.getBlockedTime,
        after.getWaitedTime - before.getWaitedTime,
        System.getProperty(seam)
      )
      sc.clearJobGroup()
      val ends = peers.map(_.get())
      val wave = (System.nanoTime() - origin) / 1000000L
      pool.shutdown()
      require(pool.awaitTermination(600, TimeUnit.SECONDS))
      org.apache.spark.OpenIvmCostCountBus.drain(sc)
      sc.removeSparkListener(tr)
      tr.close(tag)
      if (loaded) record(tag, "peers", wave, ends.mkString(","))
    }
    record(tag, "cost", costs(v))
    val profiles = sql("SHOW OPENIVM REFRESH PROFILE").collect().filter(_.getString(1).endsWith(v))
    val latest   = profiles.maxBy(_.getTimestamp(2).getTime).getString(0)
    profiles
      .filter(_.getString(0) == latest)
      .sortBy(_.getInt(3))
      .foreach(r => record(tag, "step", r.getInt(3), r.getString(4), r.getLong(5), r.getString(6)))
    val logs = sql("SHOW OPENIVM QUERY LOG").collect()
    val q    = new PrintWriter(new File(root, tag + ".sql"))
    try logs.filter(r => r.toString.contains(v)).foreach(r => q.println(r.getString(9) + ";"))
    finally q.close()
  }
  private def check(tag: String, kind: String, a: DataFrame, b: DataFrame, strict: Boolean = true): Unit = {
    val extra   = a.exceptAll(b).count()
    val missing = b.exceptAll(a).count()
    record(tag, kind, extra, missing)
    require(!strict || (extra == 0 && missing == 0), s"$tag $kind: $extra extra, $missing missing")
  }
  private def inventory(v: String, tag: String): Unit = {
    val m      = meta(v)
    val table  = s"delta.`${m.location}`"
    val detail = sql(s"DESCRIBE DETAIL $table").select("id", "numFiles", "sizeInBytes").head()
    val props  = sql(s"SHOW TBLPROPERTIES $table").collect().map(r => r.getString(0) -> r.getString(1)).toMap
    val auto   = props.get("delta.autoOptimize.autoCompact")
    record(
      tag,
      "inventory",
      detail,
      m.lastVersion,
      auto,
      props.get("delta.enableDeletionVectors"),
      spark.conf.getOption(compactConf)
    )
    require(identityByView.getOrElseUpdate(v, detail.getString(0)) == detail.getString(0))
    require(m.lastVersion == mvDataVersion(v))
    require(auto.contains("true") && spark.conf.getOption(compactConf).isEmpty)
    require(props.get("delta.enableChangeDataFeed").contains("true"))
  }
  private def signed(
      tag: String,
      path: String,
      cols: Seq[String],
      old: Long,
      now: Long,
      expected: DataFrame,
      strictRaw: Boolean = true
  ): Unit = {
    def stored(n: Long) = spark.read.format("delta").option("versionAsOf", n).load(path).selectExpr(cols: _*)
    val prior = stored(old)
    if (now > old) {
      val feed = spark.read
        .format("delta")
        .option("readChangeFeed", "true")
        .option("startingVersion", old + 1)
        .option("endingVersion", now)
        .load(path)
      feed.groupBy("_commit_version", "_change_type").count().collect().foreach(r => record(tag, "cdf", r))
      val plus  = feed.where("_change_type IN ('insert','update_postimage')").selectExpr(cols: _*)
      val minus = feed.where("_change_type IN ('delete','update_preimage')").selectExpr(cols: _*)
      check(tag, "rawPlus", plus, expected.exceptAll(prior), strictRaw)
      check(tag, "rawMinus", minus, prior.exceptAll(expected), strictRaw)
      check(tag, "netCDF", prior.union(plus), expected.union(minus))
    } else check(tag, "unchanged", prior, expected)
  }
  private def verify(v: String, tag: String, old: Long): Unit = {
    val path    = meta(v).location
    val version = mvDataVersion(v)
    inventory(v, tag)
    val expected = sql(query).withColumn("openivm_left_key", col("engagement_path"))
    val cols     = expected.columns.toList
    sql(s"DESCRIBE HISTORY delta.`$path`")
      .where(s"version>$old")
      .select("version", "operation", "operationMetrics")
      .collect()
      .foreach(r => record(tag, "delta", r))
    check(tag, "physical", spark.read.format("delta").load(path).selectExpr(cols: _*), expected)
    // A native repair may delete and reinsert unchanged rows of an affected key; the net feed must be exact.
    signed(tag, path, cols, old, version, expected, strictRaw = false)
    val child     = v + "_child"
    val childPath = meta(child).location
    val childOld  = mvDataVersion(child)
    refreshMv(child)
    assertMvCorrect(child, query)
    val childCols = names.split(",").toSeq
    sql(s"DESCRIBE HISTORY delta.`$childPath`")
      .where(s"version>$childOld")
      .select("version", "operation", "operationMetrics")
      .collect()
      .foreach(r => record(tag + "Child", "delta", r))
    check(tag + "Child", "physical", spark.read.format("delta").load(childPath).selectExpr(childCols: _*), sql(query))
    signed(tag + "Child", childPath, childCols, childOld, mvDataVersion(child), sql(query), strictRaw = false)
    record(tag, "downstream", "ok")
  }

  private def negatives(): Unit = {
    val vd     = "file:/tmp/vd/x"
    val loc    = "file:/tmp/mv/t__ivm_data"
    val target = TableIdentifier("t__ivm_data")
    val cols   = Seq("engagement_path", "v1", "openivm_left_key")
    val aff    = s"WITH openivm_affected AS (\n  SELECT DISTINCT openivm_left_key FROM delta.`$vd`\n)\n"
    val ctas   = s"CREATE OR REPLACE TABLE delta.`$vd` USING DELTA AS SELECT 1 AS openivm_multiplicity"
    val delete = s"MERGE INTO `t__ivm_data` AS v\nUSING (\n${aff}SELECT * FROM openivm_affected\n) AS d\n" +
      "ON d.openivm_left_key  <=>  v.openivm_left_key\nWHEN MATCHED THEN DELETE"
    val body = "SELECT openivm_lj.`engagement_path`, openivm_lj.`v1`, openivm_lj.`openivm_left_key` FROM (" +
      "SELECT a.engagement_path, a.x AS v1, a.engagement_path AS openivm_left_key FROM (SELECT openivm_lj_src.* " +
      "FROM `default`.`src` openivm_lj_src INNER JOIN openivm_affected openivm_lj_aff ON " +
      "openivm_lj_src.engagement_path  <=>  openivm_lj_aff.openivm_left_key) AS a) openivm_lj " +
      "WHERE EXISTS (SELECT 1 FROM openivm_affected _d WHERE _d.openivm_left_key <=> openivm_lj.openivm_left_key)"
    def insert(target: String = s"delta.`$loc`", body: String = body, on: String = "false", list: Seq[String] = cols) =
      s"MERGE INTO $target AS v\nUSING (\n$aff$body\n) AS d\nON $on\nWHEN NOT MATCHED THEN INSERT (" +
        list.map(c => s"`$c`").mkString(", ") + ") VALUES (" + list.map(c => s"d.`$c`").mkString(", ") + ")"
    def fuse(statements: Seq[String], columns: Seq[String] = cols) =
      SparkRefreshRewriter.fuseLeftJoinTailApply(statements, vd, target, loc, columns, "tail_probe").map(_._1)
    val fused = fuse(Seq(ctas, delete, insert()))
    record("negative", "positive", fused.isDefined, fused.getOrElse("").replace('\n', ' '))
    require(fused.exists(_.contains("named_struct('key', v.`openivm_left_key`, 'delete', true)")))
    val cases = Seq(
      "other_insert_target" -> fuse(Seq(ctas, delete, insert(target = "delta.`file:/tmp/mv/other`"))),
      "case_changed_path"   -> fuse(Seq(ctas, delete, insert(target = "delta.`file:/tmp/MV/t__ivm_data`"))),
      "mismatched_delete"   -> fuse(Seq(ctas, delete.replace("<=>", "="), insert())),
      "non_distinct"        -> fuse(Seq(ctas, delete.replace("DISTINCT ", ""), insert())),
      "unscoped"            -> fuse(Seq(ctas, delete, insert(body = body.split(" WHERE EXISTS").head))),
      "swapped_values"      -> fuse(Seq(ctas, delete, insert().replace("d.`v1`","d.`engagement_path`"))),
      "other_delete_target" -> fuse(Seq(ctas, delete.replace("`t__ivm_data`", "`other`"), insert())),
      "column_order"        -> fuse(Seq(ctas, delete, insert(list = cols.reverse))),
      "matching_insert"     -> fuse(Seq(ctas, delete, insert(on = "v.`v1` <=> d.`v1`"))),
      "direct_delete" -> fuse(
        Seq(ctas, s"MERGE INTO `t__ivm_data` AS v USING delta.`$vd` AS d " +
          "ON d.openivm_left_key <=> v.openivm_left_key WHEN MATCHED THEN DELETE", insert())
      ),
      "reads_target"  -> fuse(Seq(ctas, delete, insert(body = body.replace("`default`.`src`", s"delta.`$loc`")))),
      "missing_key"   -> fuse(Seq(ctas, delete, insert()), cols.filterNot(_ == "openivm_left_key")),
      "extra_stmt"    -> fuse(Seq(ctas, delete, insert(), "DROP VIEW IF EXISTS x")),
      "flag_collides" -> fuse(Seq(ctas, delete, insert()), cols :+ "__openivm_tail_delete")
    )
    cases.foreach { case (name, result) =>
      record("negative", name, result.isEmpty)
      require(result.isEmpty, name)
    }
  }

  it("compares the native LEFT JOIN tail with one fused MERGE on linked refreshes") {
    negatives()
    spark.conf.unset(compactConf)
    require(spark.sparkContext.getConf.getBoolean("spark.openivm.delta.autoCompact", false))
    val effective = Seq(
      "spark.sql.shuffle.partitions",
      "spark.databricks.delta.snapshotPartitions",
      "spark.sql.adaptive.enabled",
      "spark.sql.autoBroadcastJoinThreshold",
      "spark.databricks.delta.merge.materializeSource",
      "spark.databricks.delta.merge.failSourceCachedAfterMaterialization",
      "spark.databricks.delta.stats.collect",
      "spark.databricks.delta.dataSkipping.numIndexedCols",
      "spark.databricks.delta.optimizeWrite.enabled",
      "spark.databricks.delta.checkpointInterval",
      compactConf
    ).map(k => k + "=" + spark.conf.getOption(k).getOrElse("<unset>"))
    record("settings", spark.version, Runtime.getRuntime.maxMemory(), spark.sparkContext.master, rounds.mkString(","))
    record("settings", "effective", effective.mkString(";"))
    val flags = Seq("leftJoinAffectedKeys", "leftJoinPhysicalKeys", "leftJoinBoundedLookupKeys")
      .map(name => "spark.openivm.refresh." + name + ".enabled")
    require(flags.forall(k => !spark.sparkContext.getConf.getBoolean(k, false)))
    record("settings","optIns",flags.map(k => k + "=" + spark.sparkContext.getConf.getOption(k)).mkString(";"),edge,skew)
    record(
      "settings",
      "sparkConf",
      spark.sparkContext.getConf.getOption("spark.openivm.refresh.adaptiveBroadcast.enabled"),
      spark.sparkContext.getConf.getOption("spark.openivm.delta.autoCompact")
    )
    init()
    if (rounds.exists(_.startsWith("l"))) setupLoad()
    rounds.foreach { r =>
      val v = "lk_" + r
      val props =
        if (guarded(r)) s"TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='${hash(r)}') " else ""
      sql(s"CREATE MATERIALIZED VIEW $v $props$policy AS $query")
      val m      = meta(v)
      val schema = spark.read.format("delta").load(m.location).schema
      inventory(v, r)
      sql("SHOW OPENIVM REFRESH PROFILE")
        .collect()
        .filter(row => row.getString(1).endsWith(v) && row.getString(6).contains("compaction_deferred_small_files"))
        .foreach(row => record(r, "create_detail", row.getString(6)))
      record(r, "create", m.refreshPolicy, m.refreshTypeName, m.sourceTables, schema.simpleString, costs(v))
      require(m.refreshType == RefreshTypeCode.SimpleProjection && m.refreshPolicy == RefreshPolicy.IncrementalStrict)
      require(schema.fieldNames.contains("openivm_left_key"))
      sql(s"CREATE MATERIALIZED VIEW ${v}_child $policy AS SELECT $names FROM $v")
    }
    def pin(r: String, label: String): Unit =
      if (r.startsWith("p")) put("lk_" + r, programLoad)
      else if (!r.startsWith("n") && !r.startsWith("w")) put("lk_" + r, if (label == "B2") programLoad else 3058L)
    def step(label: String): Unit = rounds.foreach { r =>
      val v   = "lk_" + r
      val old = mvDataVersion(v)
      pin(r, label)
      arm(r)
      run(v, r + label, loaded = label != "Null" && label != "Idle" && r.startsWith("l"))
      verify(v, r + label, old)
      if (label == "Idle") require(old == mvDataVersion(v), s"$r no-op advanced the target")
    }
    b2()
    step("B2")
    if (sys.env.get("LOOKUP_B2_ONLY").contains("true")) out.close()
    else {
    tables.foreach(t => sql(s"INSERT INTO $t VALUES(300000,'path-300000',NULL,'b3',1)"))
    step("B3")
    step("Idle")
    b4()
    step("Null")
    System.clearProperty(seam)
    out.close()
    }
  }
}
