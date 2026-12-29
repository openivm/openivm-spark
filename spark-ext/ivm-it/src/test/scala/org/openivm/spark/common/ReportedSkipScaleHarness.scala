package org.openivm.spark.common

import java.io.File
import java.nio.file.{Files, StandardOpenOption}
import java.nio.charset.StandardCharsets
import java.time.{LocalDate, ZoneOffset}
import java.util.concurrent.atomic.AtomicLong
import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.spark.OpenIvmCostCountBus
import org.apache.spark.scheduler.{SparkListener, SparkListenerStageCompleted, SparkListenerTaskEnd}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.commands.EvaluationClock
import org.openivm.spark.common.rocksdb.{OpenIvmRocksDBRegistry, RocksDBCodec}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class ReportedSkipScaleHarness extends IvmParitySpecBase("reported-skip-scale") with CdfMode {
  private def root = new File(sys.env("SKIP_REPRO_ROOT"))
  private def day = sys.env("SKIP_REPRO_DAY").toInt
  override protected def sparkMaster: String = "local[4]"
  override protected def extraSparkConf: Map[String,String] = Map(
    FeatureGate.StatePathKey -> new File(warehouseDir,"state").getAbsolutePath,
    FeatureGate.StateSyncUriKey -> new File(root,"remote").toURI.toString,
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    FeatureGate.DeltaInputsSkipChangeCommitsDatabasesKey -> "rs_landing",
    "spark.sql.warehouse.dir" -> new File(root,"warehouse").getAbsolutePath,
    "spark.sql.session.timeZone" -> "UTC", "spark.sql.shuffle.partitions" -> "8",
    "spark.sql.catalogImplementation" -> "hive",
    "spark.hadoop.javax.jdo.option.ConnectionURL" -> s"jdbc:derby:;databaseName=${root.getAbsolutePath}/metastore;create=true"
  )
  private def bytes(f:File):Long = if(f.isDirectory) f.listFiles().iterator.map(bytes).sum else f.length()
  it("measures the reported 600k baseline and daily 20k append in a fresh application") {
    val d0 = LocalDate.of(2026,12,20)
    val now = d0.plusDays(day)
    val src = "rs_landing.events"
    val low = if(day==0) 0L else 600000L+(day-1)*20000L
    val high = if(day==0) 600000L else low+20000L
    if(day==0) {
      sql("CREATE DATABASE rs_landing").collect()
      sql(s"CREATE TABLE $src (id BIGINT,event_date DATE,k INT,kind STRING,payload STRING) USING DELTA PARTITIONED BY(event_date)").collect()
    }
    sql(s"INSERT INTO $src SELECT id,date_add(DATE '${d0.minusDays(29)}',int(id DIV 20000)), int(id % 10000), IF(id%10=0,'other','signal'), concat_ws('',transform(sequence(1,3),i->sha2(concat(cast(id as string),'-',cast(i as string)),512))) FROM range($low,$high)").collect()
    def shapes(clock:String) = {
      val floor=s"event_date >= date_sub($clock,90)"; val cols="id,event_date,k,kind,payload"
      Seq("rs_proj"->s"SELECT $cols FROM $src WHERE kind='signal'",
        "rs_clock_proj"->s"SELECT $cols FROM $src WHERE $floor",
        "rs_clock_rank"->s"SELECT $cols FROM (SELECT *,row_number() OVER (PARTITION BY k ORDER BY id DESC,struct(*)) AS rn FROM $src WHERE $floor) x WHERE rn=1",
        "rs_rank"->s"SELECT k,id,event_date FROM (SELECT k,id,event_date,row_number() OVER (PARTITION BY k ORDER BY id DESC,struct(k,id,event_date)) AS rn FROM $src) x WHERE rn=1",
        "rs_agg"->s"SELECT k,count(*) AS n,max(id) AS max_id FROM $src GROUP BY k")
    }
    for(((v,q),(_,oracle)) <- shapes("current_date()").zip(shapes(s"DATE '$now'"))) {
      val records=new AtomicLong(); val parts=new AtomicLong(); val sc=spark.sparkContext
      val listener=new SparkListener {
        override def onTaskEnd(e:SparkListenerTaskEnd):Unit=Option(e.taskMetrics).foreach(m=>records.addAndGet(m.inputMetrics.recordsRead))
        override def onStageCompleted(e:SparkListenerStageCompleted):Unit=e.stageInfo.rddInfos.filter(_.callSite.contains("RetainedDeltaRows")).foreach(r=>parts.addAndGet(r.numPartitions))
      }
      EvaluationClock.withFixedClock(now.atTime(12,0).toInstant(ZoneOffset.UTC)) {
        sql(s"CREATE MATERIALIZED VIEW IF NOT EXISTS $v REFRESH POLICY INCREMENTAL STRICT AS $q").collect()
        OpenIvmCostCountBus.drain(sc); sc.addSparkListener(listener)
        try { refreshMv(v); OpenIvmCostCountBus.drain(sc) } finally sc.removeSparkListener(listener)
      }
      val meta=MvCatalog.lookup(spark,TableIdentifier(v)).get; val name=meta.name.database.fold(v)(db=>s"$db.$v")
      val state=RetainedDeltaRows.statePath(spark,name); val db=OpenIvmRocksDBRegistry.getOrOpen(spark,state,Seq.empty)
      val kv=db.withSession { Seq("default","retained_blocks").filter(db.hasColumnFamily).flatMap(cf=>db.prefixScan(cf,RocksDBCodec.utf8("accepted_input:v1:")).map(_._2.length.toLong)).toVector }
      val entry=new ObjectMapper().readTree(meta.properties(DeltaSourcePolicy.Property)).path("sources").get(0)
      assertMvCorrect(v,oracle)
      val rows=spark.table(v).count(); val data=DeltaTableVersion.requireSnapshot(spark,meta.location).sizeInBytes
      val line=Seq(spark.version,day,v,rows,entry.path("accepted_source").asText(),kv.size,kv.sum,bytes(new File(state)),data,parts.get(),records.get(),sc.applicationId).mkString("\t")+"\n"
      Files.write(new File(root,"reads-state.tsv").toPath,line.getBytes(StandardCharsets.UTF_8),StandardOpenOption.CREATE,StandardOpenOption.APPEND)
      kv shouldBe empty; parts.get() shouldBe 0L
    }
  }
}
