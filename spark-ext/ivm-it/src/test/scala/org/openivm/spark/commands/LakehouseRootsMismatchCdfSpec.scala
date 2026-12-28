package org.openivm.spark.commands

import java.io.File

import org.apache.hadoop.fs.Path
import org.apache.spark.SparkContext
import org.openivm.spark.common.{FeatureGate, LakehouseRootMismatchException, LakehouseRoots, MvCatalog, MvMetadata}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** One Spark environment serves several lakehouses. A setting that puts one of OpenIVM's locations in another
  * lakehouse than a view's own fails before any change and names the setting, both lakehouses and the remedy: a stale
  * environment once created other lakehouses' views in one lakehouse's `Tables` folder. A setting inside the view's
  * own lakehouse keeps working, and an environment that names none derives every location as before.
  */
class LakehouseRootsMismatchCdfSpec extends IvmParitySpecBase("lakehouse-roots-mismatch") with CdfMode {

  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")

  private def north = s"$warehouseDir/lhmm_north"
  private def south = s"$warehouseDir/lhmm_south"

  private def path(location: String): String = new Path(location).toUri.getPath.stripSuffix("/")

  private def meta(view: String): Option[MvMetadata] =
    MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view))

  private def sumSql(db: String): String = s"SELECT k, SUM(v) AS total FROM $db.lhmm_src GROUP BY k"

  /** A database `db` in the lakehouse at `house`, holding a source table. */
  private def database(db: String, house: String): Unit = {
    sql(s"CREATE DATABASE $db LOCATION '$house/Tables/$db'")
    sql(s"CREATE TABLE $db.lhmm_src (k INT, v BIGINT) USING DELTA")
    sql(s"INSERT INTO $db.lhmm_src VALUES (1, 10), (2, 20)")
  }

  /** CREATE of `db`.lhmm_sum fails on `key`, whose location is in the lakehouse at `other`, and changes nothing. */
  private def refused(db: String, key: String, other: String, target: String): Unit = {
    val view  = s"$db.lhmm_sum"
    val error = intercept[LakehouseRootMismatchException](sql(s"CREATE MATERIALIZED VIEW $view AS ${sumSql(db)}"))
    (error.key, path(error.lakehouse), path(error.target)) shouldBe ((key, path(other), path(target)))
    Seq(view, s"Unset $key", path(other), path(target), "Nothing was changed").foreach { text =>
      error.getMessage should include(text)
    }
    meta(view) shouldBe None
    new File(s"$other/Tables/$db").exists() shouldBe false
    Option(new File(s"$target/Tables/$db").list()).toSeq.flatten.filter(_.startsWith("lhmm_sum")) shouldBe empty
  }

  private def maintained(db: String): Unit = {
    sql(s"INSERT INTO $db.lhmm_src VALUES (3, 30), (1, 1)")
    refreshMv(s"$db.lhmm_sum")
    assertMvCorrect(s"$db.lhmm_sum", sumSql(db))
  }

  /** Runs `body` as an application on OneLake runs it. */
  private def onOneLake[A](body: => A): A = {
    val field = LakehouseRoots.getClass.getDeclaredFields.find(_.getName.endsWith("oneLake")).get
    field.setAccessible(true)
    val cache = field.get(LakehouseRoots).asInstanceOf[java.util.WeakHashMap[SparkContext, java.lang.Boolean]]
    cache.synchronized(cache.put(spark.sparkContext, java.lang.Boolean.TRUE))
    try body
    finally cache.synchronized(cache.remove(spark.sparkContext))
  }

  it("refuses a managedTablesRoot in another lakehouse before any change, and keeps one in the view's own") {
    database("lhmm_a", south)
    spark.conf.set(LakehouseRoots.ManagedTablesRootKey, s"$north/Tables")
    try {
      refused("lhmm_a", LakehouseRoots.ManagedTablesRootKey, north, south)
      spark.conf.set(LakehouseRoots.ManagedTablesRootKey, s"$south/Tables")
      sql(s"CREATE MATERIALIZED VIEW lhmm_a.lhmm_sum AS ${sumSql("lhmm_a")}")
    } finally spark.conf.unset(LakehouseRoots.ManagedTablesRootKey)
    path(meta("lhmm_a.lhmm_sum").get.location) should startWith(s"${path(south)}/Tables/lhmm_a/lhmm_sum")
    new File(north).exists() shouldBe false
    maintained("lhmm_a")
  }

  it("refuses a state-sync, archive or telemetry location in another lakehouse, and keeps each in the view's own") {
    val stateSync = s"$south/Files/lhmm_state_sync"
    restartSpark(
      extraSparkConf ++ Map(
        FeatureGate.StateSyncUriKey -> stateSync,
        FeatureGate.StatePathKey    -> s"$warehouseDir/lhmm_state_b"
      )
    )
    database("lhmm_b", south)
    database("lhmm_b_north", north)
    Seq(
      FeatureGate.StreamingCheckpointArchiveUriKey -> s"$north/Files/_openivm-archive",
      FeatureGate.OneLakeTelemetryDirKey           -> s"$north/Files/_openivm-telemetry"
    ).foreach { case (key, value) =>
      spark.conf.set(key, value)
      try withClue(s"$key: ")(refused("lhmm_b", key, north, south))
      finally spark.conf.unset(key)
    }
    val own = Seq(
      FeatureGate.StreamingCheckpointArchiveUriKey -> s"$south/Files/_openivm-archive",
      FeatureGate.OneLakeTelemetryDirKey           -> s"$south/Files/_openivm-telemetry"
    )
    own.foreach { case (key, value) => spark.conf.set(key, value) }
    try {
      sql(s"CREATE MATERIALIZED VIEW lhmm_b.lhmm_sum AS ${sumSql("lhmm_b")}")
      maintained("lhmm_b")
      // The state-sync location is in the other lakehouse for a view in the north lakehouse.
      refused("lhmm_b_north", FeatureGate.StateSyncUriKey, south, north)
    } finally own.foreach { case (key, _) => spark.conf.unset(key) }
    new File(stateSync).list() should not be empty
  }

  it("derives every location from the view's own lakehouse when no setting names one, as before") {
    restartSpark(extraSparkConf + (FeatureGate.StatePathKey -> s"$warehouseDir/lhmm_state_c"))
    database("lhmm_c", north)
    sql(s"CREATE MATERIALIZED VIEW lhmm_c.lhmm_sum AS ${sumSql("lhmm_c")}")
    path(meta("lhmm_c.lhmm_sum").get.location) should startWith(s"${path(north)}/Tables/lhmm_c/lhmm_sum")
    Seq(
      FeatureGate.stateSyncUri(spark),
      FeatureGate.streamingCheckpointArchiveUri(spark),
      FeatureGate.oneLakeTelemetryDir(spark)
    ).map(_.map(path)) shouldBe
      Seq(LakehouseRoots.StateSyncFolder, LakehouseRoots.ArchiveFolder, LakehouseRoots.TelemetryFolder)
        .map(folder => Some(path(s"$north/$folder")))
    maintained("lhmm_c")
  }

  it("refuses on OneLake a view whose table would land under a warehouse in a lakehouse, and keeps it elsewhere") {
    val warehouse = s"$north/Files/lhmm_spark_warehouse"
    restartSpark(
      extraSparkConf ++ Map(
        FeatureGate.StateSyncUriKey -> s"$warehouseDir/lhmm_remote",
        FeatureGate.StatePathKey    -> s"$warehouseDir/lhmm_state_d",
        "spark.sql.warehouse.dir"   -> warehouse
      )
    )
    sql(s"CREATE DATABASE lhmm_d LOCATION '$warehouseDir/lhmm_d'")
    sql("CREATE TABLE lhmm_d.lhmm_src (k INT, v BIGINT) USING DELTA")
    sql("INSERT INTO lhmm_d.lhmm_src VALUES (1, 10), (2, 20)")
    val create = s"CREATE MATERIALIZED VIEW lhmm_d.lhmm_sum AS ${sumSql("lhmm_d")}"
    val error  = onOneLake(intercept[LakehouseRootMismatchException](sql(create)))
    (error.key, path(error.lakehouse)) shouldBe (("spark.sql.warehouse.dir", path(north)))
    Seq("lhmm_d.lhmm_sum", path(warehouse), LakehouseRoots.ManagedTablesRootKey, "Nothing was changed").foreach {
      text => error.getMessage should include(text)
    }
    meta("lhmm_d.lhmm_sum") shouldBe None
    new File(s"$warehouse/_ivm").exists() shouldBe false
    // Off OneLake the warehouse keeps such a view, as before.
    sql(create)
    path(meta("lhmm_d.lhmm_sum").get.location) should startWith(s"${path(warehouse)}/_ivm/views/lhmm_d/lhmm_sum")
    maintained("lhmm_d")
  }
}
