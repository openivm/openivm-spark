package org.openivm.spark.commands

import java.nio.file.{Files, Paths}

import org.apache.spark.sql.{AnalysisException, SparkSession}
import org.openivm.spark.common.rocksdb.OpenIvmStateSync
import org.openivm.spark.common.MvCatalog
import org.openivm.spark.streaming.StreamingTableMetadata

/** Run `seed` with 30.2.1 and `recover` with the candidate assembly in separate JVMs sharing only the warehouse,
  * metastore, checkpoint archive and published state. The test classpath must exclude the other extension classes.
  */
object PublishedScopeUpgrade {
  def main(args: Array[String]): Unit = {
    val root = Paths.get(args(0)).toAbsolutePath
    val seed = args(1) match {
      case "seed"    => true
      case "recover" => false
      case other     => sys.error(s"Unknown phase $other")
    }
    val local = root.resolve(args(1))
    require(!Files.exists(local), s"Expected a cold driver at $local")
    val spark = SparkSession
      .builder()
      .master("local[2]")
      .appName("published-scope-upgrade")
      .config("spark.ui.enabled", "false")
      .config("spark.sql.shuffle.partitions", "2")
      .config("spark.sql.session.timeZone", "UTC")
      .config("spark.sql.ansi.enabled", "false")
      .config(
        "spark.sql.extensions",
        "io.delta.sql.DeltaSparkSessionExtension,org.openivm.spark.OpenIvmSparkExtensions"
      )
      .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
      .config("spark.sql.catalogImplementation", "hive")
      .config("spark.hadoop.javax.jdo.option.ConnectionURL", s"jdbc:derby:;databaseName=$root/metastore;create=true")
      .config("spark.sql.warehouse.dir", root.resolve("warehouse").toFile.toURI.toString)
      .config("spark.openivm.enabled", "true")
      .config("spark.openivm.changeFeed.mode", "cdf")
      .config("spark.openivm.catalog.backend", "rocksdb")
      .config("spark.openivm.statePath", local.toString)
      .config("spark.openivm.stateSync.uri", root.resolve("remote").toFile.toURI.toString)
      .config("spark.openivm.stateSync.async.enabled", "false")
      .config("spark.openivm.streaming.checkpointArchive.uri", root.resolve("archive").toFile.toURI.toString)
      .config("spark.openivm.deltaInputs.skipChangeCommits.databases", "default")
      .getOrCreate()
    try run(spark, seed)
    finally spark.stop()
  }

  private def run(spark: SparkSession, seed: Boolean): Unit = {
    def exec(stmt: String): Unit = { spark.sql(stmt).collect(); () }
    def cine(view: String, query: String): String =
      s"CREATE MATERIALIZED VIEW IF NOT EXISTS $view REFRESH POLICY INCREMENTAL STRICT AS $query"
    val log = "SELECT id, payload FROM pub_log WITH ('changeFeedMode'='log','skipChangeCommits'='true')"
    val cdf = "SELECT id, payload FROM pub_cdf WITH ('changeFeedMode'='cdf','skipChangeCommits'='false')"
    val stream = "CREATE STREAMING TABLE pub_st TBLPROPERTIES ('delta.enableChangeDataFeed'='true') AS " +
      "SELECT e.id, d.payload FROM STREAM(pub_events) WITH ('changeFeedMode'='log') e " +
      "JOIN (SELECT id, payload FROM pub_log WITH ('changeFeedMode'='log','skipChangeCommits'='true')) d ON e.id=d.id"
    def scope = StreamingTableMetadata
      .readManifest(spark, StreamingTableMetadata.resolveDeltaTarget(spark, Seq("pub_st"), requireTableIdMarker = true))
      .inputScopeDigest
    if (seed) {
      Seq("pub_log", "pub_cdf").foreach { table =>
        exec(
          s"CREATE TABLE $table (id INT, payload STRING) USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='${table == "pub_cdf"}')"
        )
        exec(s"INSERT INTO $table VALUES (1,'one'),(2,'two')")
      }
      exec("CREATE TABLE pub_events (id INT) USING DELTA")
      exec("INSERT INTO pub_events VALUES (1),(1),(2)")
    } else OpenIvmStateSync.maybeRestore(spark)
    val before = if (seed) None else scope
    val id     = spark.sql(stream).head().getAs[String]("query_id")
    try spark.streams.get(id).processAllAvailable()
    finally exec("ALTER STREAMING TABLE pub_st STOP")
    require(scope.nonEmpty && (seed || before == scope), "Streaming scope changed on upgrade")
    Seq(
      ("pub_v_log", log, "pub_log"),
      ("pub_v_cdf", cdf, "pub_cdf"),
      ("pub_v_st", "SELECT id, payload FROM pub_st", "pub_st")
    ).foreach { case (view, query, source) =>
      def registered = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get
      val prior      = if (seed) None else Some(registered)
      val create     = cine(view, query)
      if (!seed && source != "pub_st") {
        val digest = DeltaInputPlan.inspect(spark, spark.sessionState.sqlParser.parsePlan(create)).get.digest
        val policy =
          new com.fasterxml.jackson.databind.ObjectMapper().readTree(registered.properties("_ivm_delta_inputs_v1"))
        require(policy.get("definition").asText() == digest, s"$source scope changed")
      }
      exec(create)
      require(prior.forall(_ == registered), s"$view was not preserved")
      exec(s"REFRESH MATERIALIZED VIEW $view")
      val actual   = spark.table(view).select("id", "payload")
      val expected = spark.table(source).select("id", "payload")
      require(actual.exceptAll(expected).count() == 0 && expected.exceptAll(actual).count() == 0, view)
    }
    if (!seed) {
      try {
        exec(cine("pub_v_log", log + " WHERE id = 1"))
        sys.error("Changed subscription accepted")
      } catch {
        case e: AnalysisException if e.getMessage.contains("MATERIALIZED_VIEW_SUBSCRIPTION_CHANGE_REFUSED") => ()
      }
    }
  }
}
