package org.openivm.spark.commands

import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.util.JsonUtils
import org.openivm.spark.common.{FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** Fabric collects extended statistics with extra jobs on every write of a Delta table and, while
  * `delta.stats.extended.inject` is true, gives them to the optimizer, where deletion vectors leave them stale. Each
  * new view's own table gets `delta.stats.extended.collect=false` and `delta.stats.extended.inject=false` at its
  * CREATE; a view created before gets them once, after its next REFRESH or CREATE IF NOT EXISTS, when
  * `spark.openivm.delta.disableExtendedStats.existingViews` asks for it. A property the view names itself keeps its
  * value. Open-source Delta accepts the keys only as arbitrary properties, which this suite allows in place of Fabric.
  */
class ExtendedStatsStampSpec extends IvmParitySpecBase("extended-stats-stamp") with CdfMode {
  private val Collect   = FeatureGate.StatsCollectProperty
  private val Inject    = FeatureGate.StatsInjectProperty
  private val Arbitrary = "spark.databricks.delta.allowArbitraryProperties.enabled"
  private val hash      = "5c1f0a9e2b7d4c6e8a0b1c2d3e4f5a6b"
  private val Off       = (Some("false"), Some("false"))
  private val Unset     = (Option.empty[String], Option.empty[String])

  override protected def extraSparkConf: Map[String, String] = Map(
    Arbitrary                                     -> "true",
    FeatureGate.StateSyncAsyncEnabledKey          -> "false",
    "spark.sql.catalogImplementation"             -> "hive",
    "spark.hadoop.javax.jdo.option.ConnectionURL" -> s"jdbc:derby:;databaseName=$warehouseDir/metastore;create=true"
  )

  // RefreshWritePropertyLogStore adds actions that Delta's own transaction does not see, so every snapshot is read
  // from the log rather than derived from that transaction's checksum.
  private val RecordingWrites = Map(
    "spark.databricks.delta.writeChecksumFile.enabled"                   -> "false",
    "spark.databricks.delta.incremental.commit.enabled"                  -> "false",
    "spark.databricks.delta.readProtocolAndMetadataFromChecksum.enabled" -> "false",
    "spark.delta.logStore.file.impl" -> classOf[RefreshWritePropertyLogStore].getName
  )

  /** The `(collect, inject)` properties of the table at `location`. */
  private def stats(location: String): (Option[String], Option[String]) = {
    val conf             = DeltaLog.forTable(spark, location).update().metadata.configuration
    def get(key: String) = conf.collectFirst { case (name, value) if name.equalsIgnoreCase(key) => value }
    (get(Collect), get(Inject))
  }

  private def tableLocation(table: String): String =
    spark.sql(s"DESCRIBE DETAIL $table").head().getAs[String]("location")

  /** The operation of each commit of the table at `location` after `version`, oldest first. */
  private def operations(location: String, version: Long): Seq[String] =
    spark
      .sql(s"DESCRIBE HISTORY delta.`$location`")
      .where(s"version > $version")
      .orderBy("version")
      .select("operation")
      .collect()
      .toSeq
      .map(_.getString(0))

  /** The properties the commit at `version` of the table at `location` set. */
  private def setProperties(location: String, version: Long): Map[String, String] =
    JsonUtils.fromJson[Map[String, String]](
      spark
        .sql(s"DESCRIBE HISTORY delta.`$location`")
        .where(s"version = $version")
        .selectExpr("operationParameters['properties']")
        .head()
        .getString(0)
    )

  private def guarded(view: String): String =
    spark
      .sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS")
      .head()
      .getAs[String]("outcome")

  private def create(view: String, body: String, ifNotExists: Boolean = false, properties: String = ""): Unit = {
    val exists = if (ifNotExists) "IF NOT EXISTS " else ""
    sql(
      s"CREATE MATERIALIZED VIEW $exists$view " +
        s"TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash'$properties) " +
        s"REFRESH POLICY INCREMENTAL STRICT AS $body"
    ).collect()
    ()
  }

  /** As a release without the stamp created views. Open-source Delta applies no session default to an unregistered
    * property, so such a view has neither property, where Fabric gives it both, true; the stamp treats both alike.
    */
  private def unstamped[A](body: => A): A = {
    spark.conf.set(FeatureGate.DeltaExtendedStatsKey, "false")
    try body
    finally spark.conf.unset(FeatureGate.DeltaExtendedStatsKey)
  }

  it("turns extended statistics off on a new view's own table at CREATE, and on no source, user or streaming table") {
    val body = "SELECT k, SUM(v) AS total FROM sis_src GROUP BY k"
    sql("CREATE TABLE sis_src (k INT, v BIGINT) USING DELTA")
    sql("INSERT INTO sis_src VALUES (1, 10), (2, 20)")
    sql("CREATE TABLE sis_user (k INT) USING DELTA")
    create("sis_new", body)
    val view = mvDataLocation("sis_new")
    stats(view) shouldBe Off

    sql("INSERT INTO sis_src VALUES (3, 30)")
    guarded("sis_new") shouldBe "incremental_executed"
    assertMvCorrect("sis_new", body)

    def stream(): Unit = {
      val status = spark
        .sql(
          "CREATE STREAMING TABLE IF NOT EXISTS sis_stream OPTIONS ('trigger'='availableNow') AS SELECT k, v FROM " +
            "STREAM(default.sis_src) WITH ('ignoreChanges'='true', 'ignoreDeletes'='true')"
        )
        .head()
      Option(status.getAs[String]("query_id"))
        .flatMap(id => Option(spark.streams.get(id)))
        .foreach(_.awaitTermination(120000L) shouldBe true)
    }
    stream()
    // Asked to stamp views created before, a stream that CREATE restates and a stamped view stay as they are.
    spark.conf.set(FeatureGate.DeltaExtendedStatsExistingKey, "true")
    try {
      sql("INSERT INTO sis_src VALUES (4, 40)")
      stream()
      guarded("sis_new") shouldBe "incremental_executed"
    } finally spark.conf.unset(FeatureGate.DeltaExtendedStatsExistingKey)
    operations(view, -1L) should not contain "SET TBLPROPERTIES"
    Seq("sis_src", "sis_user", "sis_stream").map(tableLocation).foreach(stats(_) shouldBe Unset)
    assertMvCorrect("sis_new", body)
  }

  it("sets nothing where Delta refuses the properties, and CREATE and REFRESH still succeed") {
    val body = "SELECT k, SUM(v) AS total FROM sis_oss_src GROUP BY k"
    spark.conf.set(Arbitrary, "false")
    try {
      sql("CREATE TABLE sis_oss_src (k INT, v BIGINT) USING DELTA")
      sql("INSERT INTO sis_oss_src VALUES (1, 10)")
      create("sis_oss", body)
      sql("INSERT INTO sis_oss_src VALUES (2, 20)")
      guarded("sis_oss") shouldBe "incremental_executed"
    } finally spark.conf.set(Arbitrary, "true")
    stats(mvDataLocation("sis_oss")) shouldBe Unset
    operations(mvDataLocation("sis_oss"), -1L) should not contain "SET TBLPROPERTIES"
    assertMvCorrect("sis_oss", body)
  }

  it("stamps a view created before once, in a commit that its refreshes and the readers of its changes pass over") {
    val upBody   = "SELECT k, SUM(v) AS total, COUNT(*) AS n FROM sis_old_src GROUP BY k"
    val downBody = "SELECT SUM(total) AS grand, SUM(n) AS cnt FROM sis_old_up"
    sql("CREATE TABLE sis_old_src (k INT, v BIGINT) USING DELTA")
    sql("INSERT INTO sis_old_src VALUES (1, 10), (2, 20)")
    unstamped {
      create("sis_old_up", upBody)
      create("sis_old_down", downBody)
    }
    val up = mvDataLocation("sis_old_up")
    stats(up) shouldBe Unset
    stats(mvDataLocation("sis_old_down")) shouldBe Unset
    val created = mvDataVersion("sis_old_up")

    // The release that stamps leaves a view created before alone unless asked to stamp such views.
    restartSpark(extraSparkConf)
    sql("INSERT INTO sis_old_src VALUES (1, 5), (3, 30)")
    guarded("sis_old_up") shouldBe "incremental_executed"
    stats(up) shouldBe Unset
    operations(up, created) should not contain "SET TBLPROPERTIES"

    // Asked, its next refresh applies its change, then stamps the view's table once.
    spark.conf.set(FeatureGate.DeltaExtendedStatsExistingKey, "true")
    sql("INSERT INTO sis_old_src VALUES (5, 50)")
    guarded("sis_old_up") shouldBe "incremental_executed"
    stats(up) shouldBe Off
    val stamped = operations(up, created)
    stamped.count(_ == "SET TBLPROPERTIES") shouldBe 1
    stamped.last shouldBe "SET TBLPROPERTIES"
    val stamp = mvDataVersion("sis_old_up")
    setProperties(up, stamp) shouldBe Map(Collect -> "false", Inject -> "false")
    spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", stamp)
      .option("endingVersion", stamp)
      .load(up)
      .count() shouldBe 0L
    guarded("sis_old_down") shouldBe "incremental_executed"
    assertMvCorrect("sis_old_up", upBody)
    assertMvCorrect("sis_old_down", downBody)

    // The next refresh proves the stamp as maintenance and records its own write after it.
    sql("INSERT INTO sis_old_src VALUES (2, 2)")
    guarded("sis_old_up") shouldBe "incremental_executed"
    MvCatalog.lookupStored(spark, TableIdentifier("sis_old_up")).get.lastVersion should be > stamp
    guarded("sis_old_down") shouldBe "incremental_executed"

    // A later application stamps nothing more.
    restartSpark(extraSparkConf + (FeatureGate.DeltaExtendedStatsExistingKey -> "true"))
    sql("INSERT INTO sis_old_src VALUES (4, 40)")
    guarded("sis_old_up") shouldBe "incremental_executed"
    guarded("sis_old_up") shouldBe "no_pending_deltas"
    guarded("sis_old_down") shouldBe "incremental_executed"
    operations(up, created).count(_ == "SET TBLPROPERTIES") shouldBe 1
    operations(mvDataLocation("sis_old_down"), -1L).count(_ == "SET TBLPROPERTIES") shouldBe 1
    assertMvCorrect("sis_old_up", upBody)
    assertMvCorrect("sis_old_down", downBody)
  }

  it("stamps a view created before when CREATE IF NOT EXISTS restates it") {
    val body  = "SELECT k, SUM(v) AS total FROM sis_re_src GROUP BY k"
    val plain = "SELECT k, v FROM sis_re_src"
    sql("CREATE TABLE sis_re_src (k INT, v BIGINT) USING DELTA")
    sql("INSERT INTO sis_re_src VALUES (1, 10)")
    // A view with Delta input options of its own returns from another existence check than one without.
    val views = Seq(
      "sis_re"     -> body,
      "sis_re_opt" -> s"$plain WITH ('changeFeedMode'='cdf', 'skipChangeCommits'='true')"
    )
    unstamped(views.foreach { case (view, query) => create(view, query) })
    val created = views.map { case (view, _) => view -> (mvDataLocation(view), mvDataVersion(view)) }.toMap

    spark.conf.set(FeatureGate.DeltaExtendedStatsExistingKey, "true")
    try {
      views.foreach { case (view, query) =>
        create(view, query, ifNotExists = true)
        val (location, version) = created(view)
        withClue(view) {
          stats(location) shouldBe Off
          operations(location, version) shouldBe Seq("SET TBLPROPERTIES")
        }
      }

      sql("INSERT INTO sis_re_src VALUES (2, 20)")
      views.foreach { case (view, query) =>
        withClue(view)(guarded(view) shouldBe "incremental_executed")
        create(view, query, ifNotExists = true)
      }
    } finally spark.conf.unset(FeatureGate.DeltaExtendedStatsExistingKey)
    created.foreach { case (view, (location, version)) =>
      withClue(view)(operations(location, version).count(_ == "SET TBLPROPERTIES") shouldBe 1)
    }
    assertMvCorrect("sis_re", body)
    assertMvCorrect("sis_re_opt", plain)
  }

  it("keeps a statistics property the view names, and leaves both to Fabric when switched off") {
    val body = "SELECT k, SUM(v) AS total FROM sis_own_src GROUP BY k"
    sql("CREATE TABLE sis_own_src (k INT, v BIGINT) USING DELTA")
    sql("INSERT INTO sis_own_src VALUES (1, 10)")
    create("sis_own", body, properties = s", '$Collect'='true'")
    stats(mvDataLocation("sis_own")) shouldBe ((Some("true"), Some("false")))

    unstamped(create("sis_own_old", body, properties = s", '$Collect'='true'"))
    val old = mvDataLocation("sis_own_old")
    stats(old) shouldBe ((Some("true"), None))
    val created = mvDataVersion("sis_own")
    spark.conf.set(FeatureGate.DeltaExtendedStatsExistingKey, "true")
    try {
      sql("INSERT INTO sis_own_src VALUES (2, 20)")
      guarded("sis_own_old") shouldBe "incremental_executed"
      guarded("sis_own") shouldBe "incremental_executed"
    } finally spark.conf.unset(FeatureGate.DeltaExtendedStatsExistingKey)
    stats(old) shouldBe ((Some("true"), Some("false")))
    setProperties(old, mvDataVersion("sis_own_old")) shouldBe Map(Inject -> "false")
    stats(mvDataLocation("sis_own")) shouldBe ((Some("true"), Some("false")))
    operations(mvDataLocation("sis_own"), created) should not contain "SET TBLPROPERTIES"

    unstamped(create("sis_fabric", body))
    stats(mvDataLocation("sis_fabric")) shouldBe Unset
    assertMvCorrect("sis_own", body)
    assertMvCorrect("sis_own_old", body)
  }

  it("turns off collect=true that a STRICT view's own refresh write recorded, and its next refresh proves the stamp") {
    // A writer can record a read-neutral property inside a refresh's own write (#590). The log store records
    // collect=true there, so the view's table carries it as a table Fabric collects statistics for does.
    restartSpark(extraSparkConf ++ RecordingWrites)
    try
      Seq(
        ("sis_rec_p", "", "DELETE FROM sis_rec_p_src WHERE k = 2", "openivm.projection."),
        (
          "sis_rec_i",
          " WITH ('changeFeedMode'='cdf', 'skipChangeCommits'='false')",
          "INSERT INTO sis_rec_i_src VALUES (4, 40)",
          "openivm.inputs."
        )
      ).foreach { case (view, options, change, writer) =>
        withClue(view) {
          val query = s"SELECT k, v FROM ${view}_src"
          sql(s"CREATE TABLE ${view}_src (k INT, v BIGINT) USING DELTA")
          sql(s"INSERT INTO ${view}_src VALUES (1, 10), (2, 20), (3, 30)")
          unstamped(create(view, query + options))
          val location = mvDataLocation(view)
          val table    = RefreshWritePropertyLogStore.table(location)

          sql(change)
          val before = DeltaLog.forTable(spark, location).update().metadata
          RefreshWritePropertyLogStore.arm(
            location,
            before.copy(configuration = before.configuration + (Collect -> "true"))
          )
          guarded(view) shouldBe "incremental_executed"
          RefreshWritePropertyLogStore.stamped.collect { case (`table`, _, appId) => appId } match {
            case Seq(appId) => appId should startWith(writer)
            case other      => fail(s"expected one write of $view to record collect=true, found $other")
          }
          stats(location) shouldBe ((Some("true"), None))
          val written = mvDataVersion(view)

          spark.conf.set(FeatureGate.DeltaExtendedStatsExistingKey, "true")
          try {
            sql(s"INSERT INTO ${view}_src VALUES (5, 50)")
            guarded(view) shouldBe "incremental_executed"
            stats(location) shouldBe Off
            val stamp = mvDataVersion(view)
            operations(location, written).last shouldBe "SET TBLPROPERTIES"
            setProperties(location, stamp) shouldBe Map(Collect -> "false", Inject -> "false")

            // The refreshes after it prove the stamp: no state_lag and no refusal.
            guarded(view) shouldBe "no_pending_deltas"
            sql(s"INSERT INTO ${view}_src VALUES (6, 60)")
            guarded(view) shouldBe "incremental_executed"
            MvCatalog.lookupStored(spark, TableIdentifier(view)).get.lastVersion should be > stamp
          } finally spark.conf.unset(FeatureGate.DeltaExtendedStatsExistingKey)
          operations(location, written).count(_ == "SET TBLPROPERTIES") shouldBe 1
          assertMvCorrect(view, query)
        }
      }
    finally restartSpark(extraSparkConf)
  }
}
