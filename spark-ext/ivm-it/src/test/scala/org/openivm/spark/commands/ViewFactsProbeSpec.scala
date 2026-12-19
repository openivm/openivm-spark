package org.openivm.spark.commands

import java.io.{File, PrintWriter}
import java.net.URI
import java.util.UUID
import scala.collection.mutable.ArrayBuffer
import scala.util.Try
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FSDataInputStream, FileStatus, LocalFileSystem, Path, RawLocalFileSystem}
import org.apache.hadoop.hive.metastore.MetaStorePreEventListener
import org.apache.hadoop.hive.metastore.events.{PreEventContext, PreReadTableEvent}
import org.apache.logging.log4j.Level
import org.apache.logging.log4j.core.config.Configurator
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.catalyst.catalog.CatalogTableType
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common._
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

object ViewTrace {
  val root = new File(sys.env("FACT_DIR"))
  val cwd = new File(root, "cwd").getAbsolutePath
  @volatile var active = false
  val events = ArrayBuffer.empty[(String,String,String,String)]
  def add(op:String,name:String): Unit = if(active) {
    val stack = Thread.currentThread.getStackTrace
    val origin = stack.find(_.getClassName.contains(".WorkloadFactsRegistry")).map(x =>
      x.getMethodName+":"+x.getLineNumber).getOrElse("other")
    val caller = stack.filter(x => x.getClassName.contains(".DeltaLog") || x.getClassName.contains("LogStore") ||
      x.getClassName.contains(".SnapshotManagement")).map(_.getMethodName).distinct.take(7).mkString(",")
    events.synchronized { events += ((op,name,origin,caller)) }
  }
}

class ViewTraceReads(conf:Configuration) extends MetaStorePreEventListener(conf) {
  override def onEvent(e:PreEventContext):Unit = e match {
    case r:PreReadTableEvent if r.getTable.getTableName.startsWith("vf_") =>
      ViewTrace.add("preRead",r.getTable.getDbName+"."+r.getTable.getTableName)
    case _=>()
  }
}

class ViewTraceRaw extends RawLocalFileSystem {
  override def initialize(uri:URI,conf:Configuration):Unit = {
    super.initialize(uri,conf)
    setWorkingDirectory(new Path(ViewTrace.cwd))
  }
  private def record(op:String,p:Path):Unit = if(ViewTrace.active && p.toString.contains("_delta_log")) {
    val file = if(p.isAbsolute) p.toUri.getPath else new Path(getWorkingDirectory,p).toUri.getPath
    if(file.startsWith(ViewTrace.cwd+"/")) ViewTrace.add(op,"relative/"+file.stripPrefix(ViewTrace.cwd+"/"))
    else if(file.contains("vf_")) ViewTrace.add(op,"physical/"+file.split("/").takeRight(3).mkString("/"))
  }
  override def open(p:Path,size:Int):FSDataInputStream = {record("open",p);super.open(p,size)}
  override def getFileStatus(p:Path):FileStatus = {record("status",p);super.getFileStatus(p)}
  override def listStatus(p:Path):Array[FileStatus] = {record("list",p);super.listStatus(p)}
}

class ViewTraceFs extends LocalFileSystem(new ViewTraceRaw) {
  override def makeQualified(p:Path):Path = {
    val path = super.makeQualified(p)
    if(ViewTrace.active && p.toString.contains("_delta_log") && path.toUri.getPath.startsWith(ViewTrace.cwd+"/"))
      ViewTrace.add("qualify",path.toUri.getPath.stripPrefix(ViewTrace.cwd+"/"))
    path
  }
}

class ViewFactsProbeSpec extends IvmParitySpecBase("view-facts") with CdfMode {
  private val root=ViewTrace.root
  private val out=new PrintWriter(new File(root,"results.tsv"))
  private val raw=new PrintWriter(new File(root,"events.tsv"))
  private val derby="jdbc:derby:memory:viewfacts"+UUID.randomUUID().toString.replace("-","")+";create=true"
  private val guarded=sys.env("FACT_GUARDED")=="1"
  private def emit(xs:Any*): Unit={out.println(xs.mkString("\t").replace('\n',' '));out.flush()}
  override protected def sparkMaster="local[4]"
  override protected def extraSparkConf=Map(
    "spark.openivm.profile.refresh"->"true",
    "spark.openivm.compile.classificationCache.enabled"->"true",
    "spark.databricks.delta.properties.defaults.enableChangeDataFeed"->"true",
    "spark.sql.catalogImplementation"->"hive",
    "spark.sql.shuffle.partitions"->"4",
    "spark.databricks.delta.snapshotPartitions"->"4",
    "javax.jdo.option.ConnectionURL"->derby,
    "spark.hadoop.javax.jdo.option.ConnectionURL"->derby,
    "spark.hadoop.hive.metastore.pre.event.listeners"->classOf[ViewTraceReads].getName,
    "spark.hadoop.fs.file.impl"->classOf[ViewTraceFs].getName,
    "spark.hadoop.fs.file.impl.disable.cache"->"true")

  private def measure[A](name:String)(f: => A):A = {
    ViewTrace.events.synchronized {ViewTrace.events.clear()}
    val t=System.nanoTime()
    ViewTrace.active=true
    try f finally {
      ViewTrace.active=false
      val elapsed=(System.nanoTime()-t)/1000000L
      val events=ViewTrace.events.synchronized {ViewTrace.events.toVector}
      events.foreach{e=>raw.println(Seq(name,e._1,e._2,e._3,e._4).mkString("\t"))}
      raw.flush()
      val own=events.filterNot(_._3=="other")
      val rel=own.filter(_._2.startsWith("relative/"))
      emit("counts",name,elapsed,own.count(_._1=="preRead"),events.count(_._1=="preRead"),
        own.count(_._1=="qualify"),rel.count(_._1=="status"),rel.count(_._1=="list"),rel.count(_._1=="open"),
        own.count(_._2.startsWith("physical/")),rel.map(_._2.split("/")(1)).distinct.sorted.mkString(","))
    }
  }
  private def facts(label:String,names:Seq[String],supply:Boolean=true,configured:Boolean=false):WorkloadConstraintFacts={
    val schemas=if(supply) names.map(n=>n->spark.table(n).schema).toMap else Map.empty[String,org.apache.spark.sql.types.StructType]
    val result=measure(label){
      WorkloadFactsRegistry.forRefresh().discover(spark,names,
        configuredUniqueKeys=if(configured) Seq(UniqueKey(names.head,Seq("v","id"))) else Nil,resolvedSourceSchemas=schemas)
    }
    val tier=MvMetadata.compileCacheTier(WorkloadFacts(fkRelations=result.fkRelations,uniqueKeys=result.uniqueKeys))
    emit("facts",label,tier,result.fkRelations.mkString(";"),result.uniqueKeys.mkString(";"),
      result.deltaConstraints.mkString(";"),result.generatedColumns.mkString(";"))
    result
  }
  private def cat(n:String)=spark.sessionState.catalog.getTableMetadata(spark.sessionState.sqlParser.parseTableIdentifier(n))
  private def meta(n:String)=MvCatalog.lookup(spark,spark.sessionState.sqlParser.parseTableIdentifier(n)).get
  private def probe(n:String):Unit={
    val c=cat(n)
    val call=Try(DeltaLog.forTable(spark,c))
    emit("catalog",n,c.tableType.name,c.storage.locationUri.isDefined,call.isSuccess,
      call.failed.toOption.map(_.getClass.getName).getOrElse("-"),
      call.failed.toOption.toSeq.flatMap(_.getStackTrace.filter(x=>x.getMethodName=="location" || x.getMethodName=="forTable"))
        .take(5).map(x=>x.getClassName+"."+x.getMethodName).mkString(";"))
    require(c.tableType==CatalogTableType.VIEW && c.storage.locationUri.isEmpty && call.isFailure)
  }
  private def report(n:String,kind:String,since:Long):Unit={
    val m=meta(n)
    val keys=m.properties.keys.filter(k=>k.startsWith("_ivm_compile_cache:") && k.endsWith(":refresh_type_name"))
    val digests=keys.map(_.split(":").takeRight(2).head).toList.sorted
    val rows=RefreshProfileCatalog.scanAll(spark).filter(r=>r.viewName.endsWith(n) && r.profileTimestamp.getTime>=since)
    emit("meta",kind,n,m.refreshTypeName,m.usesBackingDataTable,m.sourceTables.sorted.mkString(","),digests.mkString(","))
    rows.sortBy(_.stepOrder).foreach {r=>
      if(r.stepName.contains("collect_workload")||r.stepName.contains("compile")||r.stepName.contains("cache")||
        r.stepName=="create_mv_user_view"||r.stepName=="refresh_evidence")
        emit("phase",kind,n,r.stepName,r.durationMs,r.detail.take(320))
    }
    require(m.refreshType!=RefreshTypeCode.FullRefresh)
  }
  private def create(n:String,q:String):Unit={
    val t=System.currentTimeMillis()
    measure("create_"+n){sql(s"CREATE MATERIALIZED VIEW $n REFRESH POLICY INCREMENTAL STRICT AS $q").collect()}
    report(n,"create",t)
  }
  private def refresh(n:String):Unit={
    val t=System.currentTimeMillis()
    measure("refresh_"+n){refreshMv(n)}
    report(n,"refresh",t)
  }
  private def same(label:String,left:DataFrame,right:DataFrame):Unit={
    val extra=left.exceptAll(right).count()
    val missing=right.exceptAll(left).count()
    emit("bag",label,left.count(),extra,missing)
    require(extra==0 && missing==0)
  }
  it("separates resolved public VIEW metadata from physical Delta paths under real Hive") {
    Configurator.setRootLevel(Level.WARN)
    Configurator.setLevel("DataNucleus",Level.WARN)
    val fs=new Path("default.vf_explicit").getFileSystem(spark.sessionState.newHadoopConf())
    emit("runtime",spark.version,guarded,fs.getClass.getName,fs.getWorkingDirectory.toUri.getPath==ViewTrace.cwd,
      spark.sharedState.externalCatalog.unwrapped.getClass.getName,spark.sessionState.catalogManager.catalog("spark_catalog").getClass.getName)
    require(fs.getWorkingDirectory.toUri.getPath==ViewTrace.cwd)
    sql("CREATE TABLE vf_src (id INT,v INT) USING DELTA TBLPROPERTIES ('spark.openivm.unique_key'='v','delta.constraints.real_check'='v IS NULL OR v >= 0')")
    sql("INSERT INTO vf_src VALUES (1,10),(1,20),(2,30),(3,NULL)")
    val src="default.vf_src"
    val view="default.vf_explicit"
    sql(s"CREATE VIEW $view TBLPROPERTIES ('spark.openivm.unique_key'='id','spark.openivm.fk.id'='default.vf_src.id') AS SELECT id,v FROM $src")
    probe(view)
    val base=facts("ordinary",Seq(src))
    require(base.deltaConstraints.exists(_.name=="real_check") && base.uniqueKeys.contains(UniqueKey(src,Seq("v"))))
    val qualified=facts("qualified",Seq(view))
    require(qualified.uniqueKeys==Seq(UniqueKey(view,Seq("id"))) && qualified.deltaConstraints.isEmpty)
    require(qualified.fkRelations.contains(ForeignKeyRelation(view,Seq("id"),src,Seq("id"))))
    require(facts("repeat",Seq(view))==qualified)
    require(facts("schema_lookup",Seq(view),supply=false)==qualified)
    facts("unqualified",Seq("vf_explicit"))
    facts("quoted",Seq("`default`.`vf_explicit`"))
    sql("CREATE TEMP VIEW vf_temp AS SELECT 1 AS id")
    facts("temp",Seq("vf_temp"),supply=false)
    require(facts("missing",Seq("default.vf_missing"),supply=false)==WorkloadConstraintFacts())
    val path=cat(src).location.toString
    require(facts("delta_path",Seq(s"delta.`$path`"),supply=false).deltaConstraints.exists(_.name=="real_check"))
    require(facts("raw_path",Seq(path),supply=false).deltaConstraints.exists(_.name=="real_check"))
    spark.conf.set("spark.openivm.fk."+view,"v->default.vf_src.v")
    val declared=facts("session_config",Seq(view,src),configured=true)
    require(declared.fkRelations.contains(ForeignKeyRelation(view,Seq("v"),src,Seq("v"))))
    require(declared.uniqueKeys.contains(UniqueKey(view,Seq("v","id"))))
    spark.conf.unset("spark.openivm.fk."+view)
    sql(s"ALTER VIEW $view SET TBLPROPERTIES ('spark.openivm.pk.new'='id,v')")
    val changed=facts("changed",Seq(view))
    require(changed.uniqueKeys.contains(UniqueKey(view,Seq("id","v"))))
    val unrelated=new File(ViewTrace.cwd,view).toURI.toString
    sql(s"""CREATE TABLE vf_unrelated (id INT,v INT) USING DELTA LOCATION '$unrelated'
       |TBLPROPERTIES ('spark.openivm.unique_key.extra'='v','spark.openivm.fk.v'='bogus.id',
       |'delta.constraints.unrelated'='v>0')""".stripMargin)
    val collision=facts("collision",Seq(view))
    emit("collision",collision==changed,collision.deltaConstraints.map(_.name).mkString(","))
    if(guarded) require(collision==changed)
    val aggregate="SELECT id,SUM(v) AS total,COUNT(*) AS n FROM default.vf_src GROUP BY id"
    create("vf_parent",aggregate)
    require(meta("vf_parent").usesBackingDataTable)
    probe("default.vf_parent")
    require(facts("openivm",Seq("default.vf_parent"))==WorkloadConstraintFacts())
    val project="SELECT id,total,n FROM default.vf_parent"
    create("vf_child",project)
    create("vf_second",aggregate)
    create("vf_pair",project+" UNION ALL SELECT id,total,n FROM default.vf_second")
    val ids=Seq("vf_parent","vf_child","vf_second","vf_pair")
    val versions=ids.map(n=>n->mvDataVersion(n)).toMap
    val identities=ids.map(n=>n->DeltaLog.forTable(spark,new Path(mvDataLocation(n))).update().metadata.id).toMap
    val prior=spark.read.format("delta").option("versionAsOf",versions("vf_child")).load(mvDataLocation("vf_child")).select("id","total","n")
    same("initial",prior,sql(aggregate))
    sql("INSERT INTO vf_src VALUES (1,40),(4,NULL),(5,50)")
    ids.foreach(refresh)
    val expected=sql(aggregate)
    ids.foreach{n=>
      val path=mvDataLocation(n)
      require(identities(n)==DeltaLog.forTable(spark,new Path(path)).update().metadata.id)
      val from=versions(n)
      val to=mvDataVersion(n)
      val after=spark.table(n).select("id","total","n")
      val current=if(n=="vf_pair") expected.unionByName(expected) else expected
      same(n,after,current)
      val feed=spark.read.format("delta").option("readChangeFeed","true").option("startingVersion",from+1)
        .option("endingVersion",to).load(path)
      val ins=feed.where("_change_type IN ('insert','update_postimage')").select("id","total","n")
      val del=feed.where("_change_type IN ('delete','update_preimage')").select("id","total","n")
      emit("cdf",n,from,to,feed.groupBy("_change_type").count().collect().mkString(";"))
      val before=if(n=="vf_pair") prior.unionByName(prior) else prior
      same(n+"_signed",before.unionByName(ins),current.unionByName(del))
    }
    raw.close()
    out.close()
  }
}
