package org.openivm.spark.common.rocksdb

import java.io.File
import java.net.URI
import java.security.MessageDigest

import org.apache.spark.sql.Row
import org.openivm.spark.commands.MaterializedViewLifecycle
import org.openivm.spark.common.{FeatureGate, MvCatalog, MvMetadata}
import org.openivm.spark.parity.base.{IvmParityMode, IvmParitySpecBase}

/** A column of a column-mapped Delta source that is dropped and added again with the same name and type reads NULL
  * in every existing row, and no change row records that. A view over it must be recomputed or refused, never keep
  * the dropped values.
  */
abstract class ColumnMappingReAddScenarios(slug: String) extends IvmParitySpecBase(slug) {
  self: IvmParityMode =>

  protected lazy val stateRoot: String = new File(warehouseDir + "-state").getAbsolutePath
  private lazy val remote              = new File(warehouseDir + "-remote").toURI.toString

  // Fabric's configuration: an explicit state path, synchronous state sync and a persistent metastore.
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StatePathKey                      -> stateRoot,
    FeatureGate.StateSyncUriKey                   -> remote,
    FeatureGate.StateSyncAsyncEnabledKey          -> "false",
    "spark.sql.catalogImplementation"             -> "hive",
    "spark.hadoop.javax.jdo.option.ConnectionURL" -> s"jdbc:derby:;databaseName=$warehouseDir/metastore;create=true"
  )

  override def afterAll(): Unit =
    try super.afterAll()
    finally {
      deleteDir(new File(stateRoot))
      deleteDir(new File(new URI(remote)))
    }

  /** Reason a guarded REFRESH reports when it recomputes a view whose source changes it cannot apply. */
  protected def rebuildReason: String

  private def hash(mv: String): String =
    MessageDigest.getInstance("MD5").digest(mv.getBytes("UTF-8")).map(b => f"${b & 0xff}%02x").mkString

  protected def run(statement: String): Unit = spark.sql(statement).collect()

  protected def mappedSource(src: String, columns: String, statement: String = "CREATE TABLE"): Unit =
    run(
      s"$statement $src ($columns) USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true', " +
        "'delta.columnMapping.mode' = 'name', 'delta.minReaderVersion' = '2', 'delta.minWriterVersion' = '5')"
    )

  protected def createView(mv: String, query: String, policy: String = ""): Unit = define("CREATE", mv, query, policy)

  /** A `CREATE OR REPLACE` that restates the definition, as dbt --full-refresh issues it. */
  protected def replaceView(mv: String, query: String, policy: String = ""): Unit =
    define("CREATE OR REPLACE", mv, query, policy)

  private def define(statement: String, mv: String, query: String, policy: String): Unit =
    run(
      s"$statement MATERIALIZED VIEW $mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}' = '${hash(mv)}') " +
        (if (policy.isEmpty) "" else s"REFRESH POLICY $policy ") + s"AS $query"
    )

  protected def refresh(mv: String): Row =
    spark.sql(s"REFRESH MATERIALIZED VIEW $mv EXPECT QUERY HASH '${hash(mv)}' IF EXISTS").head()

  protected def assertRefresh(mv: String, query: String, outcome: String, reason: Option[String] = None): Unit = {
    val receipt = refresh(mv)
    receipt.getAs[String]("outcome") shouldBe outcome
    reason.foreach(expected => receipt.getAs[String]("reason") shouldBe expected)
    assertMvCorrect(mv, query)
  }

  private def meta(mv: String): MvMetadata =
    MvCatalog
      .lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(mv))
      .getOrElse(fail(s"Missing materialized view $mv"))

  private def state(mv: String) = {
    val stored = meta(mv)
    (
      stored.lastVersion,
      stored.changeWatermarks,
      mvDataVersion(mv),
      spark.table(mv).collect().map(_.toString).sorted.toSeq
    )
  }

  /** The REFRESH of `mv` fails with every fragment and leaves the view's rows, version and cursors as they were. */
  protected def assertRefused(mv: String, fragments: String*): Unit = {
    val before = state(mv)
    val error  = intercept[Exception](refresh(mv))
    fragments.foreach(fragment => error.getMessage should include(fragment))
    state(mv) shouldBe before
  }

  protected def policy(mv: String): String = if (mv.endsWith("_strict")) "INCREMENTAL STRICT" else ""

  /** A projection, an aggregate and an INCREMENTAL STRICT projection that read `c`. */
  protected def views(src: String): Seq[(String, String)] = Seq(
    s"${src}_proj"   -> s"SELECT k, c FROM $src",
    s"${src}_agg"    -> s"SELECT k, COUNT(*) AS n, SUM(c) AS total FROM $src GROUP BY k",
    s"${src}_strict" -> s"SELECT k, c FROM $src"
  )

  protected def strictView(src: String): (String, String) = views(src).last

  protected def prepare(src: String): Unit = {
    mappedSource(src, "k INT, v INT, c INT")
    run(s"INSERT INTO $src VALUES (1, 10, 100), (2, 20, 200), (3, 30, 300)")
    views(src).foreach { case (mv, query) => createView(mv, query, policy(mv)) }
    run(s"INSERT INTO $src VALUES (4, 40, 400)")
    views(src).foreach { case (mv, query) => assertRefresh(mv, query, "incremental_executed") }
  }

  protected def reAdd(src: String, dataType: String = "INT"): Unit = {
    run(s"ALTER TABLE $src DROP COLUMN c")
    run(s"ALTER TABLE $src ADD COLUMNS (c $dataType)")
  }

  /** The AUTO views recompute from the current source and the STRICT view refuses without writing anything. */
  protected def assertRecomputedOrRefused(src: String, strictFragments: String*): Unit = {
    views(src).init.foreach { case (mv, query) =>
      assertRefresh(mv, query, "full_refresh_executed", Some(rebuildReason))
    }
    assertRefused(strictView(src)._1, "INCREMENTAL STRICT refuses a full refresh" +: strictFragments: _*)
  }

  /** After another insert the recomputed views refresh incrementally and stay exact. */
  protected def assertIncrementalAfterInsert(src: String, mvs: Seq[(String, String)]): Unit = {
    run(s"INSERT INTO $src VALUES (5, 50, 500)")
    mvs.foreach { case (mv, query) => assertRefresh(mv, query, "incremental_executed") }
  }

  protected def restoreFromStateSync(): Unit = {
    stopSpark()
    OpenIvmRocksDBRegistry.closeAll()
    deleteDir(new File(stateRoot))
    OpenIvmStateSync.resetForTesting()
    startSpark(extraSparkConf)
  }
}
