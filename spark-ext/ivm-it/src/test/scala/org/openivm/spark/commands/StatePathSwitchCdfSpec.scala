package org.openivm.spark.commands

import java.io.File

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.spark.sql.SparkSession
import org.openivm.spark.common.{FeatureGate, MvCatalog, MvMetadata}
import org.openivm.spark.common.rocksdb.OpenIvmStateSync
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A new driver that restores the published state of a lakehouse's views into another empty `spark.openivm.statePath`
  * keeps refreshing them all exactly, also views over a Delta input without a change data feed: a view's identity holds
  * where a driver keeps its local state only relative to that state's root (#484).
  */
class StatePathSwitchCdfSpec extends IvmParitySpecBase("state-path-switch") with CdfMode {

  private def lake                = s"file:$warehouseDir/spsw_lake"
  private def state(name: String) = s"$warehouseDir/spsw-state-$name"

  private def conf(statePath: String) = Map(
    "spark.sql.catalogImplementation"             -> "hive",
    "spark.hadoop.javax.jdo.option.ConnectionURL" -> s"jdbc:derby:;databaseName=$warehouseDir/metastore;create=true",
    FeatureGate.StatePathKey                      -> statePath,
    FeatureGate.StateSyncAsyncEnabledKey          -> "false",
    // VERIFY replays the refresh evidence each refresh records.
    FeatureGate.ProfileRefreshKey -> "true"
  )

  override protected def extraSparkConf: Map[String, String] = conf(state("a"))

  // Like a Fabric session, open no OpenIVM state before the first view command binds the lakehouse.
  override protected def startSpark(extraConf: Map[String, String]): Unit = {
    val builder = SparkSession
      .builder()
      .master(sparkMaster)
      .appName(s"openivm-spark-$specSlug-$modeLabel")
      .config(
        "spark.sql.extensions",
        "io.delta.sql.DeltaSparkSessionExtension,org.openivm.spark.OpenIvmSparkExtensions"
      )
      .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
      .config("spark.openivm.enabled", "true")
      .config("spark.openivm.changeFeed.mode", changeFeedMode.value)
      .config("spark.sql.warehouse.dir", warehouseDir)
      .config("spark.ui.enabled", "false")
      .config("spark.sql.shuffle.partitions", "1")
    extraConf.foreach { case (k, v) => builder.config(k, v) }
    spark = builder.getOrCreate()
  }

  // A new driver, whose local state at `statePath` starts empty.
  private def restart(statePath: String): Unit = {
    stopSpark()
    deleteDir(new File(statePath))
    startSpark(conf(statePath))
  }

  private val Hash = "0123456789abcdef0123456789abcdef"

  private val views = Seq(
    ("spsw.v_seed", "SELECT k, name FROM spsw.seed", ""),
    ("spsw.v_join", "SELECT f.id, f.v, s.name FROM spsw.fact f JOIN spsw.seed s ON f.k = s.k", ""),
    ("spsw.v_fact", "SELECT k, SUM(v) AS s FROM spsw.fact GROUP BY k", ""),
    ("spsw.v_dim", "SELECT k, name FROM spsw.seed", s", '${MvColumnContract.UniqueKeyProperty}'='" + """["k"]""" + "'")
  )

  private def meta(view: String): MvMetadata =
    MvCatalog
      .lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view))
      .getOrElse(fail(s"$view is not registered"))

  // What dbt runs for each view: the same CREATE ... IF NOT EXISTS, then REFRESH. Each stays exact and incremental.
  private def round(): Unit = views.foreach { case (view, query, key) =>
    sql(
      s"CREATE MATERIALIZED VIEW IF NOT EXISTS $view TBLPROPERTIES " +
        s"('${MaterializedViewLifecycle.QueryHashKey}'='$Hash'$key) REFRESH POLICY INCREMENTAL STRICT AS $query"
    )
    refreshMv(view)
    assertMvCorrect(view, query)
    val verified = sql(s"VERIFY MATERIALIZED VIEW $view").head()
    withClue(s"$view: ${verified.getAs[String]("reason")} ${verified.getAs[String]("message")}: ") {
      verified.getAs[String]("status") shouldBe "PASS"
    }
  }

  private def insert(k: String, n: Int): Unit = {
    sql(s"INSERT INTO spsw.seed VALUES ('$k', 'n$n')")
    sql(s"INSERT INTO spsw.fact VALUES ($n, '$k', ${n * 10})")
  }

  it("keeps refreshing views over log-mode inputs on drivers whose state paths differ, under one identity") {
    sql(s"CREATE DATABASE spsw LOCATION '$lake/Tables/spsw'")
    sql(
      "CREATE TABLE spsw.seed (k STRING, name STRING) USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='false')"
    )
    sql(
      "CREATE TABLE spsw.fact (id INT, k STRING, v INT) USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true')"
    )
    sql("INSERT INTO spsw.seed VALUES ('a', 'n1'), ('b', 'n2')")
    sql("INSERT INTO spsw.fact VALUES (1, 'a', 10), (2, 'b', 20)")
    insert("c", 3)
    round()
    def identities = views.map { case (view, _, _) => meta(view).properties.get(MvMetadata.DefinitionIdentityKey) }
    val recorded   = identities
    recorded.take(2).flatten should have size 2

    Seq("b" -> ("d", 4), "a" -> ("e", 5), "b" -> ("f", 6)).foreach { case (path, (k, n)) =>
      restart(state(path))
      insert(k, n)
      round()
      identities shouldBe recorded
    }

    // The inspection a client approves names this driver's own state root, and the view's unchanged identity.
    val report = new ObjectMapper().readTree(DeltaInputPlan.explain(spark, "REFRESH MATERIALIZED VIEW spsw.v_seed"))
    report.get("state_root").asText() shouldBe OpenIvmStateSync.publicationBinding(spark).localRoot
    report.get("state_root").asText() should startWith(new File(state("b")).getCanonicalPath)
    Some(report.get("scope_sha256").asText()) shouldBe recorded.head
  }
}
