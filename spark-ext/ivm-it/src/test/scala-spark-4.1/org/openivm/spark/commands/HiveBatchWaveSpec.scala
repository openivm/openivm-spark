package org.openivm.spark.commands

import java.io.{File,PrintWriter}
import java.lang.management.{ManagementFactory, ThreadInfo}
import java.util.UUID
import java.util.concurrent.{Callable,ConcurrentLinkedQueue,CountDownLatch,Executors,TimeUnit}
import java.util.concurrent.atomic.AtomicBoolean
import scala.jdk.CollectionConverters._
import org.apache.logging.log4j.{Level,LogManager}
import org.apache.logging.log4j.core.{LogEvent,Logger}
import org.apache.logging.log4j.core.appender.AbstractAppender
import org.apache.logging.log4j.core.config.{Configurator,Property}
import org.apache.logging.log4j.core.layout.PatternLayout
import org.apache.spark.scheduler.{SparkListener,SparkListenerJobStart,SparkListenerTaskEnd}
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.catalog.DeltaCatalog
import org.apache.spark.sql.execution.datasources.LogicalRelation
import org.apache.spark.sql.openivm.SparkSessionAccess
import org.openivm.spark.common.{DeltaTableVersion,MvCatalog,RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode,IvmParitySpecBase}

class HiveBatchWaveSpec extends IvmParitySpecBase("hive-batch-wave") with CdfMode {
  private val root = new File(sys.env("HIVE_WAVE"))
  private val events = new PrintWriter(new File(root,"events.tsv"))
  private val bean = ManagementFactory.getThreadMXBean
  private def emit(xs: Any*): Unit = events.synchronized {
    events.println(xs.mkString("\t").replace('\n',' '))
    events.flush()
  }
  private val derby = "jdbc:derby:memory:hivewave"+UUID.randomUUID().toString.replace("-","")+";create=true"
  private val options = Seq("noopFastExit","guardResolutionReuse","groupProjectionAffectedKeys","leftJoinAffectedKeys",
    "appendOnlyProjection","countedDistinctProjection","terminalCurrentDiffMerge","windowUpstreamDisjoint",
    "windowSnapshotCache","appendOnlyUnionProjection","leftJoinPhysicalKeys","leftJoinBoundedLookupKeys",
    "windowTopOneAppend","maxByKeyedRecompute","maxByStoredWinners").map(n=>s"spark.openivm.refresh.$n.enabled") :+
    "spark.openivm.compile.classificationCache.enabled"
  override protected def sparkMaster = "local[27]"
  override protected def extraSparkConf = options.map(_ -> "true").toMap ++ Map(
    "spark.openivm.profile.refresh" -> "true",
    "spark.databricks.delta.properties.defaults.enableChangeDataFeed" -> "true",
    "spark.sql.shuffle.partitions" -> "64", "spark.databricks.delta.snapshotPartitions" -> "64",
    "spark.sql.adaptive.enabled" -> "true", "spark.sql.session.timeZone" -> "UTC",
    "spark.sql.catalogImplementation" -> "hive",
    "spark.hadoop.hive.metastore.pre.event.listeners" -> classOf[WaveReads].getName,
    "javax.jdo.option.ConnectionURL" -> derby, "spark.hadoop.javax.jdo.option.ConnectionURL" -> derby)

  private val names=(0 until 56).map(i=>f"wave_db.src$i%02d")
  private val query = "WITH bag AS ("+names.map(n=>
    s"SELECT id,k,ts FROM $n WHERE day_id=20241201 AND ts >= TIMESTAMP '2024-12-01 00:00:00' AND ts < TIMESTAMP '2024-12-02 00:00:00'"
  ).mkString(" UNION ALL ")+") SELECT f.id,f.k,f.ts,d.label FROM bag f LEFT JOIN default.wave_dim d ON f.k=d.k"
  private val policy="REFRESH POLICY INCREMENTAL STRICT"
  private val views=List("wave_quiet","wave_loaded","wave_after")
  private val auditName="org.apache.hadoop.hive.metastore.HiveMetaStore.audit"
  private class Audit(tag:String,tid:Long,latch:CountDownLatch)
      extends AbstractAppender("audit-"+tag,null,PatternLayout.createDefaultLayout(),false,Property.EMPTY_ARRAY) {
    val lines = new ConcurrentLinkedQueue[String]()
    private var beforeSchema = 0
    override def append(event:LogEvent):Unit = {
      val msg=event.getMessage.getFormattedMessage
      val cmd=msg.indexOf("cmd=")
      val id=Thread.currentThread().getId
      if(cmd>=0) {
        val action=msg.substring(cmd+4).takeWhile(c=>c!=' ' && c!=':' && c!='\t')
        lines.add(s"${event.getTimeMillis}\t$id\t$action")
      } else if(id==tid && msg.contains("[openivm-perf]") && msg.contains("phase='cdf_change_availability'")) {
        lines.add(s"${event.getTimeMillis}\t$id\ttrigger")
        latch.countDown()
      } else if(id==tid && tag!="wave_loaded" && msg.contains("[openivm-perf]")) {
        if(msg.contains("phase='deltas_resolved'")) beforeSchema=WaveReads.n.get()
        if(msg.contains("phase='schema_resolve'")) emit(tag,"prereads",WaveReads.n.get()-beforeSchema)
      }
    }
  }
  private def trace(i:ThreadInfo):String = if(i==null) "-" else i.getStackTrace.iterator
    .filter(x=>x.getClassName.contains("hive") || x.getClassName.contains("Hive") ||
      x.getClassName.contains("Catalog") || x.getClassName.contains("openivm") ||
      x.getClassName.contains("Delta") || x.getClassName.contains("derby"))
    .take(18).map(x=>s"${x.getClassName}.${x.getMethodName}:${x.getLineNumber}").mkString("|")

  private def runWave(v:String, target:SparkSession, readers:Seq[SparkSession]): Unit = {
    val tid=Thread.currentThread().getId
    val sc=spark.sparkContext
    val latch=new CountDownLatch(1)
    val ready=new CountDownLatch(readers.size)
    val stop=new AtomicBoolean(false)
    val pool=Executors.newFixedThreadPool(readers.size+1)
    val tasks=new ConcurrentLinkedQueue[String]()
    val listener=new SparkListener {
      override def onJobStart(j:SparkListenerJobStart):Unit =
        tasks.add(s"job\t${j.time}\t${j.properties.getProperty("spark.jobGroup.id")}\t${j.jobId}")
      override def onTaskEnd(e:SparkListenerTaskEnd):Unit = Option(e.taskMetrics).foreach { m =>
        tasks.add(s"task\t${e.taskInfo.launchTime}\t${e.taskInfo.finishTime}\t${m.executorCpuTime}\t${m.inputMetrics.recordsRead}")
      }
    }
    val peers=readers.zipWithIndex.map { case (s,i) =>
      pool.submit(new Callable[Int] {
        def call():Int = {
          SparkSession.setActiveSession(s)
          sc.setJobGroup(s"reader$i",s"reader$i")
          emit(v,"reader",i,Thread.currentThread().getId)
          ready.countDown()
          require(latch.await(180,TimeUnit.SECONDS))
          val t=System.currentTimeMillis()
          val n=(0 until 112).map(j=>s.table(names((i*7+j)%56)).schema.size).sum
          emit(v,"finished",i,t,System.currentTimeMillis(),n)
          n
        }
      })
    }
    require(ready.await(30,TimeUnit.SECONDS))
    org.apache.spark.OpenIvmCostCountBus.drain(sc)
    val audit=new Audit(v,tid,latch)
    val logger=LogManager.getRootLogger.asInstanceOf[Logger]
    val hms=LogManager.getLogger(auditName).asInstanceOf[Logger]
    val prev=hms.isAdditive
    hms.setAdditive(false)
    audit.start()
    hms.addAppender(audit)
    logger.addAppender(audit)
    sc.addSparkListener(listener)
    val sample=pool.submit(new Callable[Unit] {
      def call():Unit = {
        val out=new PrintWriter(new File(root,v+".samples"))
        try while(!stop.get()) {
          val ts=System.currentTimeMillis()
          val info=bean.getThreadInfo(tid,80)
          val owner=info.getLockOwnerId
          val stack=if(owner>0) trace(bean.getThreadInfo(owner,80)) else "-"
          out.println(Seq(ts,bean.getThreadCpuTime(tid),info.getBlockedTime,info.getWaitedTime,info.getThreadState,
            info.getLockName,owner,info.getLockOwnerName,trace(info),stack).mkString("\t"))
          Thread.sleep(10)
        } finally out.close()
      }
    })
    sc.setJobGroup(v,v)
    SparkSession.setActiveSession(target)
    val start=System.currentTimeMillis()
    emit(v,"begin",tid,start)
    try target.sql(s"REFRESH MATERIALIZED VIEW default.$v").collect()
    finally {
      emit(v,"end",System.currentTimeMillis(),latch.getCount)
      stop.set(true)
      latch.countDown()
      pool.shutdown()
      sc.clearJobGroup()
      SparkSession.setActiveSession(spark)
      require(pool.awaitTermination(240,TimeUnit.SECONDS))
      org.apache.spark.OpenIvmCostCountBus.drain(sc)
      sc.removeSparkListener(listener)
      logger.removeAppender(audit)
      hms.removeAppender(audit)
      hms.setAdditive(prev)
      audit.stop()
      val out=new PrintWriter(new File(root,v+".audit"))
      try audit.lines.iterator().asScala.foreach(out.println) finally out.close()
      val jobs=new PrintWriter(new File(root,v+".tasks"))
      try tasks.iterator().asScala.foreach(jobs.println) finally jobs.close()
      sample.get()
      peers.foreach(f=>require(f.get()==448))
    }
    val rows=RefreshProfileCatalog.scanAll(spark).filter(r=>r.viewName.endsWith(v) && r.profileTimestamp.getTime>=start)
    rows.sortBy(_.stepOrder).foreach(r=>emit(v,"step",r.profileTimestamp.getTime,r.durationMs,r.stepName,r.detail.take(340)))
    require(rows.exists(_.stepName=="direct_cdf_union_append"))
    require(rows.exists(r=>r.stepName=="direct_cdf_union_checked_appends" && r.detail.contains("source_count=43;reused_logs=43")))
    require(!rows.exists(_.stepName=="generate_refresh_sql.compile"))
    require(audit.lines.iterator().asScala.exists(_.endsWith("\tget_table")))
    require(audit.lines.iterator().asScala.exists(_.endsWith("\ttrigger")))
  }
  private def tableFor(v:String):String =
    "delta.`"+MvCatalog.lookup(spark,TableIdentifier(v,Some("default"))).get.location+"`"

  private def observeOnly(session: SparkSession): Unit = SparkSessionAccess.withIsolatedSession(session) { s =>
    val cat = s.sessionState.catalogManager.catalog("spark_catalog")
    require(cat.getClass == classOf[DeltaCatalog])
    def measure[A](mode:String)(f: => A): A = {
      WaveReads.n.set(0)
      val result=f
      emit("probe",mode,WaveReads.n.get())
      result
    }
    def inspect(frame:DataFrame) = {
      val plan=frame.queryExecution.analyzed
      val lr=plan.collectFirst {case r:LogicalRelation=>r}.get
      val log=DeltaTableVersion.deltaLogFromPlan(plan).get
      (WindowRefreshSources.identifier(plan),lr.catalogTable,log.dataPath,log.update().metadata.id,
        frame.schema,plan.output.map(_.qualifier))
    }
    def normal()=names.map(n=>s.table(n))
    def grouped()={
      val tables=s.sessionState.catalog.getTablesByName(names.map(s.sessionState.sqlParser.parseTableIdentifier)).sortBy(_.identifier.table)
      require(tables.map(t=>t.database+"."+t.identifier.table)==names)
      WaveBatchConversion.resolve(s,cat.asInstanceOf[DeltaCatalog],tables).get
    }
    for((before,after)<-Seq(("analyzer1","batch1"),("batch2","analyzer2"))) {
      def load(key:String)=measure(key){ if(key.startsWith("analyzer")) normal() else grouped() }
      val a=load(before)
      val b=load(after)
      val pairs=a.zip(b)
      val exact=pairs.count { case(x,y)=>inspect(x)==inspect(y) }
      val same=pairs.count { case(x,y)=>x.queryExecution.analyzed.sameResult(y.queryExecution.analyzed) }
      emit("probe",before,after,"identity",exact,"sameResult",same,"total",pairs.size)
      require(pairs.size==56)
    }
  }
  private def inventory(v:String):Long = {
    val t=tableFor(v)
    val detail=sql(s"DESCRIBE DETAIL $t").select("numFiles","sizeInBytes","id").head()
    val version=sql(s"DESCRIBE HISTORY $t").select("version").head().getLong(0)
    val props=sql(s"SHOW TBLPROPERTIES $t").collect().map(r=>r.getString(0)->r.getString(1)).toMap
    emit(v,"snapshot",version,detail,props.get("delta.autoOptimize.autoCompact"),props.get("delta.enableChangeDataFeed"))
    require(props.get("delta.autoOptimize.autoCompact").contains("true"))
    version
  }
  it("compares a 56-arm schema pass with simultaneous independent catalog readers") {
    bean.setThreadContentionMonitoringEnabled(true)
    Configurator.setRootLevel(Level.WARN)
    Configurator.setLevel("DataNucleus",Level.WARN)
    Configurator.setLevel("org.openivm",Level.WARN)
    Configurator.setLevel(auditName,Level.INFO)
    Configurator.setLevel("org.openivm.spark.commands.RefreshPerf",Level.INFO)
    emit("logging",LogManager.getLogger("DataNucleus.Transaction").getLevel,LogManager.getRootLogger.getLevel)
    val ext=spark.sharedState.externalCatalog.unwrapped
    val cat=spark.sessionState.catalogManager.catalog("spark_catalog")
    emit("config",spark.version,spark.sparkContext.master,ext.getClass.getName,cat.getClass.getName,
      spark.sparkContext.hadoopConfiguration.get("javax.jdo.option.ConnectionURL")==derby,Runtime.getRuntime.maxMemory())
    require(ext.getClass.getName.endsWith("HiveExternalCatalog") && cat.getClass.getName.endsWith("DeltaCatalog"))
    require(spark.sparkContext.hadoopConfiguration.get("javax.jdo.option.ConnectionURL")==derby)
    extraSparkConf.keys.filterNot(_.contains("ConnectionURL")).toList.sorted.foreach { k =>
      emit("setting",k,spark.sparkContext.getConf.getOption(k),spark.conf.getOption(k))
    }
    options.foreach(k=>require(spark.sparkContext.getConf.getBoolean(k,false)))
    Seq("spark.openivm.changeFeed.mode","spark.databricks.delta.autoCompact.enabled",
      "spark.openivm.delta.autoCompact","spark.sql.autoBroadcastJoinThreshold",
      "spark.openivm.refresh.reusePositiveProjection.enabled","spark.databricks.delta.stats.collect").foreach(k=>
        emit("default",k,spark.sparkContext.getConf.getOption(k),spark.conf.getOption(k)))
    require(spark.conf.getOption("spark.databricks.delta.autoCompact.enabled").isEmpty)
    require(!spark.sparkContext.getConf.contains("spark.openivm.refresh.reusePositiveProjection.enabled"))
    sql("CREATE DATABASE wave_db")
    sql("CREATE TABLE default.wave_raw(k INT, label STRING) USING DELTA")
    sql("INSERT INTO default.wave_raw VALUES(1,'alpha'),(1,'beta'),(2,'two'),(NULL,'unknown')")
    sql(s"CREATE MATERIALIZED VIEW default.wave_dim $policy AS SELECT * FROM default.wave_raw")
    names.zipWithIndex.foreach { case(n,i)=>
      val day=if(i<4) "2024-12-01" else "2024-11-30"
      sql(s"""CREATE TABLE $n USING DELTA PARTITIONED BY (day_id) AS SELECT
         | CAST($i*100+id AS BIGINT) id, CAST(id%4 AS INT) k, TIMESTAMP '$day 12:00:00' ts,
         | ${day.replace("-","")} day_id FROM range(0,8,1,1)""".stripMargin)
      if(i%14==13) emit("setup","sources",i+1)
    }
    val initial=views.map{v=>
      sql(s"CREATE MATERIALIZED VIEW default.$v $policy AS $query")
      v->inventory(v)
    }.toMap
    names.take(43).zipWithIndex.foreach { case(n,i)=>
      sql(s"""INSERT INTO $n SELECT $i*100+10+id DIV 2, IF(id=6,NULL,CAST((id DIV 2)%4 AS INT)),
        | IF(id=7,TIMESTAMP '2024-12-02 00:00:00',TIMESTAMP '2024-12-01 13:00:00'),20241201
        | FROM range(0,8,1,1)""".stripMargin)
      if(i%14==13) emit("setup","changed",i+1)
    }
    val clients=(0 to 16).map { i=>
      val s=spark.newSession()
      require(s.sharedState.externalCatalog.unwrapped eq ext)
      require(s.sessionState.catalogManager.catalog("spark_catalog").getClass==cat.getClass)
      require(s.table(names(i)).schema.size==4)
      s
    }
    emit("clients",clients.size,"same_external_catalog")
    observeOnly(clients.head)
    views.foreach { v=>
      runWave(v,clients.head,if(v=="wave_loaded") clients.tail else Seq.empty)
      val version=inventory(v)
      val ops=sql(s"DESCRIBE HISTORY ${tableFor(v)}").where(s"version>${initial(v)}").select("operation","operationMetrics").collect()
      ops.foreach(r=>emit(v,"history",r))
      require(version==initial(v)+1 && ops.length==1 && ops.head.getString(0)=="WRITE")
    }
    val expected=sql(query).cache()
    try {
      val count=expected.count()
      views.foreach { v=>
        val actual=spark.table("default."+v).select("id","k","ts","label")
        val extra=actual.exceptAll(expected).count()
        val missing=expected.exceptAll(actual).count()
        emit(v,"parity",count,extra,missing)
        require(extra==0 && missing==0)
        val changes=spark.read.format("delta").option("readChangeFeed","true")
          .option("startingVersion",initial(v)+1).option("endingVersion",initial(v)+1)
          .load(MvCatalog.lookup(spark,TableIdentifier(v,Some("default"))).get.location)
          .selectExpr("id","k","ts","label","_change_type")
        val inserted=expected.where("id % 100 >= 10").selectExpr("id","k","ts","label","'insert' AS _change_type")
        val over=changes.exceptAll(inserted).count()
        val under=inserted.exceptAll(changes).count()
        emit(v,"cdf",changes.count(),over,under)
        require(over==0 && under==0)
      }
    } finally expected.unpersist()
    events.close()
  }
}
