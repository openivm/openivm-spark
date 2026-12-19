package org.openivm.spark.commands

import java.io.{File,PrintWriter}
import java.time.Instant
import scala.collection.mutable
import org.apache.logging.log4j.Level
import org.apache.logging.log4j.core.config.Configurator
import org.apache.spark.scheduler._
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.catalyst.util.DateTimeUtils
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.apache.spark.sql.execution.SparkPlanInfo
import org.apache.spark.sql.execution.ui.{SparkListenerDriverAccumUpdates,SparkListenerSQLAdaptiveExecutionUpdate,SparkListenerSQLExecutionStart}
import org.openivm.spark.common.{ChangeWatermark, DeltaTableVersion, FeatureGate, MvCatalog, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class ClockedUnionLayoutSpec extends IvmParitySpecBase("clocked-layout") with CdfMode {
  private val root = new File(sys.env("LAYOUT_DIR"))
  private val out = new PrintWriter(new File(root,"layout.tsv"))
  private def emit(fields:Any*): Unit = out.synchronized {
    out.println(fields.mkString("\t").replace('\n',' '))
    out.flush()
  }
  private val options = Seq("noopFastExit","guardResolutionReuse","groupProjectionAffectedKeys","leftJoinAffectedKeys",
    "appendOnlyProjection","countedDistinctProjection","terminalCurrentDiffMerge","windowUpstreamDisjoint",
    "windowSnapshotCache","appendOnlyUnionProjection","leftJoinPhysicalKeys","leftJoinBoundedLookupKeys",
    "windowTopOneAppend","maxByKeyedRecompute","maxByStoredWinners").map(n=>s"spark.openivm.refresh.$n.enabled") :+
    "spark.openivm.compile.classificationCache.enabled"
  override protected def sparkMaster = "local[27]"
  override protected def extraSparkConf = options.map(_ -> "true").toMap ++ Map(
    "spark.openivm.profile.refresh" -> "true",
    "spark.openivm.refresh.adaptiveBroadcast.enabled" -> "false",
    "spark.databricks.delta.properties.defaults.enableChangeDataFeed" -> "true",
    "spark.sql.shuffle.partitions" -> "64", "spark.databricks.delta.snapshotPartitions" -> "64",
    "spark.sql.adaptive.enabled" -> "true", "spark.sql.session.timeZone" -> "UTC")

  private class Trace(name:String) extends SparkListener {
    private val events=new PrintWriter(new File(root,name+".tsv"))
    private val plans=mutable.Map.empty[Long,SparkPlanInfo]
    private val metrics=mutable.Map.empty[Long,Long]
    private def row(xs: Any*): Unit = events.println(xs.mkString("\t").replace('\n',' '))
    override def onJobStart(j:SparkListenerJobStart):Unit =
      row("job",j.jobId,j.time,j.properties.getProperty("spark.sql.execution.id"),j.stageIds.mkString(","))
    override def onStageCompleted(e:SparkListenerStageCompleted):Unit = {
      val i=e.stageInfo
      row("stage",i.stageId,i.submissionTime.getOrElse(0L),i.completionTime.getOrElse(0L),i.numTasks,i.name)
      i.accumulables.foreach { case(id,a)=>a.value.foreach {
        case x:java.lang.Number=>metrics(id)=x.longValue()
        case _=>()
      }}
    }
    override def onTaskEnd(t:SparkListenerTaskEnd):Unit = Option(t.taskMetrics).foreach { m=>
      row("task",t.stageId,t.taskInfo.launchTime,t.taskInfo.finishTime,m.inputMetrics.recordsRead,m.inputMetrics.bytesRead,
        m.outputMetrics.recordsWritten,m.outputMetrics.bytesWritten,m.executorCpuTime,m.shuffleReadMetrics.recordsRead,
        m.shuffleWriteMetrics.recordsWritten,t.taskInfo.successful)
    }
    override def onOtherEvent(e:SparkListenerEvent):Unit = e match {
      case s:SparkListenerSQLExecutionStart=>plans(s.executionId)=s.sparkPlanInfo
      case u:SparkListenerSQLAdaptiveExecutionUpdate=>plans(u.executionId)=u.sparkPlanInfo
      case u:SparkListenerDriverAccumUpdates=>u.accumUpdates.foreach{case(id,x)=>metrics(id)=x}
      case _=>()
    }
    def finish():Unit={
      def visit(id:Long,n:SparkPlanInfo):Unit={
        if(n.nodeName.contains("Scan") || n.nodeName.contains("Write") || n.nodeName.contains("Coalesce") || n.nodeName=="Union")
          row("plan",id,n.nodeName,n.simpleString.take(330),n.metrics.map(m=>s"${m.name}=${metrics.getOrElse(m.accumulatorId,-1L)}").mkString(";"))
        n.children.foreach(visit(id,_))
      }
      plans.toList.sortBy(_._1).foreach {case(i,n)=>visit(i,n)}
      events.close()
    }
  }
  private def measure(name:String)(f: => Unit):Long = {
    val sc=spark.sparkContext
    org.apache.spark.OpenIvmCostCountBus.drain(sc)
    val listener=new Trace(name)
    sc.addSparkListener(listener)
    val start=System.nanoTime()
    try {
      f
      val elapsed=(System.nanoTime()-start)/1000000L
      emit("elapsed",name,elapsed)
      elapsed
    } finally {
      org.apache.spark.OpenIvmCostCountBus.drain(sc)
      sc.removeSparkListener(listener)
      listener.finish()
    }
  }
  private def meta(v:String) = MvCatalog.lookup(spark,spark.sessionState.sqlParser.parseTableIdentifier(v)).get
  private def clock(v:String) = DateTimeUtils.instantToMicros(Instant.parse(meta(v).properties(ClockedCdf.Property).takeWhile(_!='|')))
  private def snapshot(name:String,table:String,expected:Int,view:Boolean) = {
    val path=if(view) mvDataLocation(table) else table
    val s=DeltaTableVersion.deltaLogOption(spark,path).get.update()
    val compact=s.metadata.configuration.get("delta.autoOptimize.autoCompact")
    val feed=s.metadata.configuration.get("delta.enableChangeDataFeed")
    val files=if(view) spark.read.format("delta").load(path).inputFiles.length else spark.table(table).inputFiles.length
    val read=s.checksumOpt.map(c=>s"${c.numFiles}:${c.tableSizeBytes}").getOrElse("-")
    emit("snapshot",name,table,s.version,files,s.sizeInBytes,read,compact,feed,s.metadata.id)
    require(files==s.numOfFiles && (expected<0 || files==expected),s"$name: $files not $expected")
    require(feed.contains("true"))
    if(view) require(compact.contains("true") && s.metadata.partitionColumns.isEmpty)
    s.version
  }
  private def seed(i:Int,lo:Int,n:Int,partitions:Int):String = {
    val tag=Seq("IF((id DIV 2)%11=0,NULL,'a')","'b'","'live'","'b'")(i)
    s"""SELECT $tag tag,'held' retained_tag,
       |IF((id DIV 2)%29=0,NULL,$i*1000000+(id DIV 2)) item,
       |IF((id DIV 2)%7=0,NULL,sha2(CAST($i*1000000+(id DIV 2) AS STRING),256)) payload,
       |IF((id DIV 2)%3=0,NULL,TIMESTAMP '2000-01-02 00:00:00') ts
       |FROM range($lo,${lo+n},1,$partitions)""".stripMargin
  }
  private def assertBag(name:String,actual:DataFrame,expected:DataFrame):Unit={
    val more=actual.exceptAll(expected).count()
    val less=expected.exceptAll(actual).count()
    emit("bag",name,actual.count(),more,less)
    require(more==0L && less==0L,s"$name: $more extra, $less missing")
  }
  private def history(name:String,table:String):Unit={
    sql(s"DESCRIBE HISTORY $table").select("version","operation","operationMetrics").collect()
      .foreach(r=>emit("history",name,r.getLong(0),r.getString(1),r.get(2)))
  }
  private def fixture(group:String):Unit = {
    val nFiles=if(group.startsWith("wide")) 37 else 1
    val targetFiles=if(group.endsWith("one")) 1 else 4
    val parents=(0 to 3).map(i=>s"lay_${group}_p$i")
    val views=List(false,true).map{retain=>
      val view="lay_"+group+(if(retain) "_keep" else "_all")
      val query=parents.zipWithIndex.map{case(p,i)=>
        val tag=if(i==2) "'live'" else if(i==3 && retain) "retained_tag" else "tag"
        val time=if(i==2) "current_timestamp()" else "ts"
        s"SELECT $tag AS tag,item,payload,$time AS ts FROM default.$p"
      }.mkString(" UNION ALL ")
      (view,query,retain)
    }
    val setup=measure(group+"_setup"){
      parents.zipWithIndex.foreach {case(p,i)=>
        sql(s"CREATE TABLE $p USING DELTA AS "+seed(i,0,2000,1)).collect()
      }
      views.foreach{case(v,q,_)=>
        sql(s"CREATE MATERIALIZED VIEW $v REFRESH POLICY INCREMENTAL STRICT AS $q").collect()
      }
    }
    parents.foreach(p=>require(snapshot("initial",p,1,false)==0L))
    views.foreach{case(v,_,_)=>snapshot("created",v,4,true)}
    val precompact=if(targetFiles==1) measure(group+"_optimize"){
      views.foreach{case(v,_,_)=>sql(s"OPTIMIZE delta.`${mvDataLocation(v)}`").collect()}
    } else 0L
    val old=views.map{case(v,q,_)=>
      val version=snapshot("initial",v,targetFiles,true)
      val micros=clock(v)
      val before=spark.read.format("delta").option("versionAsOf",version).load(mvDataLocation(v))
      assertBag(v+"_before",before,sql(q.replace("current_timestamp()",s"timestamp_micros($micros)")))
      emit("watermarks",v,"before",meta(v).changeWatermarks.toSeq.sortBy(_._1).mkString(";"))
      v->(version,micros,before)
    }.toMap
    val parentCost=measure(group+"_p01"){
      sql("INSERT INTO "+parents.head+" "+seed(0,2000,18000,9)).collect()
      sql("INSERT INTO "+parents(1)+" "+seed(1,2000,4000,2)).collect()
    }
    val thirdPath=DeltaTableVersion.deltaLogOption(spark,parents(2)).get.dataPath.toString
    val layoutCost=measure(group+"_p2"){
      sql(seed(2,2000,74000,nFiles)).write.format("delta").mode("overwrite").option("replaceWhere","item IS NULL OR item >= 0").save(thirdPath)
    }
    val counts=Seq(10,3,nFiles,1)
    val cut=parents.zipWithIndex.map{case(p,i)=>
      val ver=snapshot("B2",p,counts(i),false)
      require(ver==(if(i==3) 0L else 1L))
      history(p,p)
      ("default."+p)->ChangeWatermark.DeltaVersion(ver)
    }.toMap
    val result=views.map{case(v,q,retain)=>
      val start=System.currentTimeMillis()
      val elapsed=measure(v){refreshMv(v)}
      val steps=RefreshProfileCatalog.scanAll(spark).filter(r=>r.viewName.endsWith(v) && r.profileTimestamp.getTime>=start)
      steps.sortBy(_.stepOrder).foreach(r=>emit("profile",v,r.profileTimestamp.getTime,r.durationMs,r.stepName,r.detail.take(175)))
      val (from,previous,_)=old(v)
      val to=snapshot("refreshed",v,-1,true)
      history(v,s"delta.`${mvDataLocation(v)}`")
      emit("watermarks",v,"after",meta(v).changeWatermarks.toSeq.sortBy(_._1).mkString(";"))
      require(meta(v).changeWatermarks==cut)
      val next=clock(v)
      require(next>previous)
      val coverage=steps.exists(_.stepName=="clocked_tag_all_matched")
      val writers=steps.filter(_.stepName=="slice_compact_writers").map(_.detail).mkString(",")
      val slice=steps.find(_.stepName=="clocked_slice_replace").map(_.durationMs).getOrElse(-1L)
      emit("case",v,counts.mkString(","),targetFiles,coverage,writers,slice,elapsed,parentCost,layoutCost,parentCost+layoutCost+elapsed,
        setup,precompact,from,to,previous,next)
      (v,q,retain,from,to,next)
    }
    val parentFeed=spark.read.format("delta").option("readChangeFeed","true").option("startingVersion",1)
      .option("endingVersion",1).load(thirdPath).select("tag","retained_tag","item","payload","ts","_change_type")
    val parentExpected=sql(seed(2,0,2000,1)).selectExpr("*","'delete' AS _change_type")
      .unionByName(sql(seed(2,2000,74000,1)).selectExpr("*","'insert' AS _change_type"))
    assertBag(group+"_parent_feed",parentFeed,parentExpected)
    assertBag(group+"_parent",spark.table(parents(2)),sql(seed(2,2000,74000,1)))
    result.foreach{case(v,q,retain,from,to,next)=>
      val expected=sql(q.replace("current_timestamp()",s"timestamp_micros($next)"))
      val target=spark.table(v).select("tag","item","payload","ts")
      assertBag(v+"_current",target,expected)
      val affected=if(retain) "NOT (tag <=> 'held')" else "true"
      val removed=old(v)._3.where(affected).selectExpr("tag","item","payload","ts","'delete' AS _change_type")
      val added=expected.where(affected).selectExpr("tag","item","payload","ts","'insert' AS _change_type")
      val feed=spark.read.format("delta").option("readChangeFeed","true").option("startingVersion",from+1)
        .option("endingVersion",to).load(mvDataLocation(v)).select("tag","item","payload","ts","_change_type")
      emit("signed",v,feed.groupBy("_change_type").count().collect().mkString(";"))
      assertBag(v+"_feed",feed,removed.unionByName(added))
      val checks=target.selectExpr("count(*)","count_if(tag IS NULL)","count_if(item IS NULL)","count_if(payload IS NULL)",
        "count_if(tag='live')","count_if(tag='held')","count(DISTINCT IF(tag='live',ts,NULL))").head()
      emit("data",v,checks)
      require(checks.getLong(1)>0 && checks.getLong(2)>0 && checks.getLong(3)>0 && checks.getLong(4)==74000 && checks.getLong(6)==1)
    }
  }
  it("keeps the parent cut fixed while varying only timed-arm fan-out") {
    Configurator.setRootLevel(Level.WARN)
    Configurator.setLevel("org.openivm",Level.WARN)
    val conf=spark.sessionState.conf
    val compact=spark.conf.getOption("spark.databricks.delta.autoCompact.enabled")
    val trigger=conf.getConf(DeltaSQLConf.DELTA_AUTO_COMPACT_MIN_NUM_FILES)
    emit("runtime",spark.version,spark.sparkContext.master,conf.filesMaxPartitionBytes,conf.filesOpenCostInBytes,
      conf.numShufflePartitions,trigger,compact,FeatureGate.autoCompactEnabled(spark))
    require(compact.isEmpty && trigger==50 && FeatureGate.autoCompactEnabled(spark))
    extraSparkConf.keys.toList.sorted.foreach { k=>
      emit("setting",k,spark.sparkContext.getConf.get(k))
      require(spark.sparkContext.getConf.get(k)==extraSparkConf(k))
    }
    sys.env("LAYOUT_ORDER").split(",").foreach(fixture)
    out.close()
  }
}
