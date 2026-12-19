package org.openivm.spark.commands

import java.io.{File, PrintWriter}
import java.util.UUID
import java.util.concurrent.atomic.AtomicInteger
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.hive.metastore.MetaStorePreEventListener
import org.apache.hadoop.hive.metastore.events.{PreEventContext, PreReadTableEvent}
import org.apache.logging.log4j.Level
import org.apache.logging.log4j.core.config.Configurator
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.catalyst.catalog.CatalogTable
import org.apache.spark.sql.delta.catalog.DeltaCatalog
import org.apache.spark.sql.execution.datasources.LogicalRelation
import org.openivm.spark.common.DeltaTableVersion
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

object WaveReads {
  val n = new AtomicInteger()
}

class WaveReads(conf: Configuration) extends MetaStorePreEventListener(conf) {
  override def onEvent(event: PreEventContext): Unit = event match {
    case read: PreReadTableEvent if read.getTable.getDbName == "wave_db" =>
      WaveReads.n.incrementAndGet()
      ()
    case _ => ()
  }
}

class HiveBatchBoundarySpec extends IvmParitySpecBase("batch-boundary") with CdfMode {
  private val out = new PrintWriter(new File(sys.env("HIVE_WAVE"), "boundary.tsv"))
  private def emit(fields:Any*): Unit = { out.println(fields.mkString("\t")); out.flush() }
  private val derby = "jdbc:derby:memory:batch"+UUID.randomUUID().toString.replace("-","")+";create=true"
  private val listener = "hive.metastore.pre.event.listeners"
  override protected def sparkMaster = "local[4]"
  override protected def extraSparkConf = Map(
    "spark.openivm.profile.refresh" -> "true",
    "spark.databricks.delta.properties.defaults.enableChangeDataFeed" -> "true",
    "spark.sql.shuffle.partitions" -> "64", "spark.databricks.delta.snapshotPartitions" -> "64",
    "spark.sql.adaptive.enabled" -> "true", "spark.sql.session.timeZone" -> "UTC",
    "spark.sql.catalogImplementation" -> "hive",
    "javax.jdo.option.ConnectionURL" -> derby, "spark.hadoop.javax.jdo.option.ConnectionURL" -> derby,
    ("spark.hadoop."+listener) -> classOf[WaveReads].getName)

  private val names = Seq("wave_db.src00","wave_db.src01")
  private def measure[A](label:String)(body: => A): A = {
    WaveReads.n.set(0)
    val result = body
    emit("read_events", label, WaveReads.n.get)
    result
  }
  private def bulk(): Seq[CatalogTable] = {
    val ids = names.map(spark.sessionState.sqlParser.parseTableIdentifier)
    val rows = spark.sessionState.catalog.getTablesByName(ids).sortBy(_.identifier.table)
    require(rows.map(_.identifier.copy(catalog=None)) == ids)
    rows
  }
  private def identity(df:DataFrame) = {
    val plan = df.queryExecution.analyzed
    val meta = plan.collectFirst {case r:LogicalRelation => r.catalogTable.get}.get
    val log = DeltaTableVersion.deltaLogFromPlan(plan).get
    (WindowRefreshSources.identifier(plan),meta.storage,log.dataPath,log.update().metadata.id,df.schema,
      plan.output.map(_.qualifier))
  }

  it("compares fresh name lookup and per-database metadata with an observational Hive read listener") {
    Configurator.setRootLevel(Level.WARN)
    Configurator.setLevel("DataNucleus",Level.WARN)
    val cat = spark.sessionState.catalogManager.catalog("spark_catalog")
    emit("runtime",spark.version,cat.getClass.getName,spark.sessionState.catalog.getClass.getName,
      spark.sharedState.externalCatalog.unwrapped.getClass.getName,spark.sparkContext.hadoopConfiguration.get("javax.jdo.option.ConnectionURL")==derby)
    require(cat.getClass==classOf[DeltaCatalog])
    sql("CREATE DATABASE wave_db")
    names.zipWithIndex.foreach { case(n,i) =>
      sql(s"CREATE TABLE $n USING DELTA PARTITIONED BY(day_id) AS SELECT $i id, 20241201 day_id")
    }
    val ordinary = measure("analyzer") { names.map(n=>spark.table(n)) }
    val standard = measure("separate_metadata") {
      names.map(n=>spark.sessionState.catalog.getTableMetadata(spark.sessionState.sqlParser.parseTableIdentifier(n)))
    }
    val tables = measure("batched_metadata") { bulk() }
    emit("catalog_metadata_equal",standard==tables,tables.size)
    val resolved = measure("from_batch") { WaveBatchConversion.resolve(spark,cat.asInstanceOf[DeltaCatalog],tables) }
    resolved.foreach { frames =>
      require(frames.size==ordinary.size)
      frames.zip(ordinary).foreach { case(b,a) =>
        val eq = identity(b)==identity(a)
        emit("equivalence",WindowRefreshSources.identifier(a.queryExecution.analyzed),eq,
          b.queryExecution.analyzed.sameResult(a.queryExecution.analyzed),a.schema.simpleString,b.schema.simpleString)
        require(eq)
      }
    }
    measure("fresh_analyzer_again") { names.map(n=>spark.table(n).schema) }
    require(WaveReads.n.get>0)
    out.close()
  }
}
