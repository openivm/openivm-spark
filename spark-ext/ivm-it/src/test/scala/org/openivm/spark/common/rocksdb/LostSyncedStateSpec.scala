package org.openivm.spark.common.rocksdb

import java.io.File

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.commands.MaterializedViewLifecycle
import org.openivm.spark.common.{DeltaTableVersion, FeatureGate, MvCatalog, OpenIvmViewStateLostException}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** With state sync, the state an application restores can lack a view whose relations OpenIVM made and refreshed: its
  * state-sync location was emptied, or the application now uses another one. Every statement that would maintain such
  * a view refuses typed before it changes anything, naming the state-sync location to restore and the rebuild that
  * recover it. CREATE IF NOT EXISTS adopts the table of a view that reads its inputs exactly instead. DROP and CREATE
  * OR REPLACE remove any other view only where what its CREATE recorded at this state-sync location proves it, and
  * refuse typed otherwise, naming that location.
  */
class LostSyncedStateSpec extends IvmParitySpecBase("lost-synced-state") with CdfMode {
  private val Land = "lss_land"
  private val Hash = "0123456789abcdef0123456789abcdef"

  private def conf(remote: String): Map[String, String] = Map(
    FeatureGate.StateSyncUriKey                          -> new File(warehouseDir, remote).toURI.toString,
    FeatureGate.StateSyncAsyncEnabledKey                 -> "false",
    FeatureGate.DeltaInputsSkipChangeCommitsDatabasesKey -> Land,
    "spark.sql.catalogImplementation"                    -> "hive",
    "spark.hadoop.javax.jdo.option.ConnectionURL" -> s"jdbc:derby:;databaseName=$warehouseDir/metastore;create=true"
  )

  override protected def extraSparkConf: Map[String, String] = conf("remote")

  /** The next application, with an empty local root, at the state-sync location `remote`, which `emptied` removes. */
  private def nextRun(remote: String, emptied: Boolean = false): Unit = {
    stopSpark()
    OpenIvmRocksDBRegistry.closeAll()
    OpenIvmStateSync.resetForTesting()
    DeltaLog.clearCache()
    deleteDir(new File(warehouseDir, "_openivm"))
    if (emptied) deleteDir(new File(warehouseDir, remote))
    startSpark(conf(remote))
  }

  private def definition(view: String, query: String) =
    s"$view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$Hash') REFRESH POLICY INCREMENTAL STRICT " +
      s"AS $query"

  private def id(view: String): TableIdentifier = spark.sessionState.sqlParser.parseTableIdentifier(view)

  /** A source and two views over it, one in its own Delta table and one behind a public view, created and refreshed.
    * Returns each view with its query and its Delta table's location.
    */
  private def created(prefix: String): Seq[(String, String, String)] = {
    sql("CREATE DATABASE IF NOT EXISTS lss")
    sql(s"CREATE TABLE lss.${prefix}_src (id INT, k STRING, v INT) USING DELTA")
    sql(s"INSERT INTO lss.${prefix}_src VALUES (1, 'a', 10), (2, 'b', 20), (3, 'a', 30)")
    val views = Seq(
      s"lss.${prefix}_v" -> s"SELECT id, k, v FROM lss.${prefix}_src",
      s"lss.${prefix}_h" -> s"SELECT k, SUM(v) AS s FROM lss.${prefix}_src GROUP BY k HAVING SUM(v) > 15"
    )
    views.foreach { case (view, query) => sql(s"CREATE MATERIALIZED VIEW IF NOT EXISTS ${definition(view, query)}") }
    sql(s"INSERT INTO lss.${prefix}_src VALUES (4, 'c', 40)")
    views.map { case (view, query) =>
      refreshMv(view)
      assertMvCorrect(view, query)
      (view, query, mvDataLocation(view))
    }
  }

  private def exists(location: String): Boolean = {
    val path = new Path(location)
    path.getFileSystem(spark.sessionState.newHadoopConf()).exists(path)
  }

  /** `statement` refuses with [[OpenIvmViewStateLostException]] for `view`, naming the state-sync location to restore
    * and the rebuild, and returns the refusal's message.
    */
  private def refuses(statement: String, view: String): String = {
    val failure = intercept[Exception](sql(statement).collect())
    withClue(s"$statement: ${failure.getMessage}: ") {
      Iterator
        .iterate[Throwable](failure)(_.getCause)
        .takeWhile(_ != null)
        .collectFirst { case lost: OpenIvmViewStateLostException => lost.view.replace("`", "") } shouldBe
        Some(MvCatalog.qualifiedName(spark, id(view)).copy(catalog = None).unquotedString)
      Seq("DROP MATERIALIZED VIEW", s"set ${FeatureGate.StateSyncUriKey} back", "Nothing was changed")
        .foreach(text => failure.getMessage should include(text))
    }
    failure.getMessage
  }

  /** `views` stay exact through an append, a delete and an update, each refreshed incrementally. */
  private def maintained(prefix: String, views: Seq[(String, String, String)]): Unit =
    Seq(
      s"INSERT INTO lss.${prefix}_src VALUES (6, 'b', 7), (7, 'e', 50)",
      s"DELETE FROM lss.${prefix}_src WHERE id = 1",
      s"UPDATE lss.${prefix}_src SET v = v + 10 WHERE k = 'c'"
    ).foreach { change =>
      sql(change)
      views.foreach { case (view, query, _) =>
        refreshMv(view)
        assertMvCorrect(view, query)
      }
    }

  /** CREATE IF NOT EXISTS adopts each of `views`: the same Delta table, with its history, holds its rows again. */
  private def adopted(views: Seq[(String, String, String)]): Unit =
    views.foreach { case (view, query, location) =>
      val before = DeltaLog.forTable(spark, new Path(location)).update()
      sql(s"CREATE MATERIALIZED VIEW IF NOT EXISTS ${definition(view, query)}")
      MvCatalog.lookup(spark, id(view)) should not be empty
      val after = DeltaLog.forTable(spark, new Path(location)).update()
      after.metadata.id shouldBe before.metadata.id
      after.version should be > before.version
      assertMvCorrect(view, query)
    }

  it("refuses every statement that would maintain a view whose state-sync location moved, until CREATE adopts it") {
    nextRun("remote-ref")
    val views = created("ref")
    nextRun("remote-ref-moved")
    sql("INSERT INTO lss.ref_src VALUES (5, 'd', 60)")
    views.foreach { case (view, query, location) =>
      val version = DeltaTableVersion.requireLatest(spark, location)
      Seq(
        s"CREATE MATERIALIZED VIEW ${definition(view, query)}",
        s"REFRESH MATERIALIZED VIEW $view",
        s"REFRESH MATERIALIZED VIEW $view FULL",
        s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$Hash' IF EXISTS",
        s"ALTER MATERIALIZED VIEW $view SET REFRESH POLICY FULL",
        s"VERIFY MATERIALIZED VIEW $view"
      ).foreach(refuses(_, view))
      sql(s"SHOW OPENIVM REFRESH ELIGIBILITY $view EXPECT QUERY HASH '$Hash'").head().getAs[String]("reason") shouldBe
        "state_lost"
      DeltaTableVersion.requireLatest(spark, location) shouldBe version
      MvCatalog.lookup(spark, id(view)) shouldBe None
      spark.catalog.tableExists(view) shouldBe true
    }
    adopted(views)
    maintained("ref", views)
  }

  it("adopts at CREATE IF NOT EXISTS the tables of exact views after their state-sync location was emptied") {
    nextRun("remote-emp")
    val views = created("emp")
    nextRun("remote-emp", emptied = true)
    sql("INSERT INTO lss.emp_src VALUES (5, 'd', 60)")
    adopted(views)
    maintained("emp", views)
  }

  it("keeps refusing a view whose table changed outside OpenIVM, or that another query hash names") {
    nextRun("remote-fgn")
    val views = created("fgn")
    nextRun("remote-fgn", emptied = true)
    val (direct, directQuery, directLocation) = views.head
    val (backed, backedQuery, _)              = views(1)
    spark.sql(s"UPDATE delta.`$directLocation` SET v = v + 1 WHERE id = 2").collect()
    refuses(s"CREATE MATERIALIZED VIEW IF NOT EXISTS ${definition(direct, directQuery)}", direct)
    val other =
      s"$backed TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='fedcba9876543210fedcba9876543210')"
    refuses(s"CREATE MATERIALIZED VIEW IF NOT EXISTS $other REFRESH POLICY INCREMENTAL STRICT AS $backedQuery", backed)
    views.foreach { case (view, _, _) => MvCatalog.lookup(spark, id(view)) shouldBe None }
  }

  it("refuses to remove views whose state-sync location moved, naming it, and the original location drops them") {
    nextRun("remote-drp")
    val views = created("drp")
    nextRun("remote-drp-moved")
    val moved = new File(warehouseDir, "remote-drp-moved").toURI.toString.stripSuffix("/")
    views.foreach { case (view, query, location) =>
      val version = DeltaTableVersion.requireLatest(spark, location)
      Seq(
        s"DROP MATERIALIZED VIEW $view",
        s"DROP MATERIALIZED VIEW IF EXISTS $view",
        s"CREATE OR REPLACE MATERIALIZED VIEW ${definition(view, query)}"
      ).foreach(statement => refuses(statement, view) should include(moved))
      DeltaTableVersion.requireLatest(spark, location) shouldBe version
      spark.catalog.tableExists(view) shouldBe true
    }
    nextRun("remote-drp")
    sql("DROP MATERIALIZED VIEW lss.drp_h")
    sql("DROP MATERIALIZED VIEW IF EXISTS lss.drp_v")
    views.foreach { case (view, _, location) =>
      spark.catalog.tableExists(view) shouldBe false
      exists(location) shouldBe false
    }
    spark.catalog.tableExists("lss.drp_h__ivm_data") shouldBe false
    nextRun("remote-drp-moved")
    sql("INSERT INTO lss.drp_src VALUES (5, 'd', 60)")
    views.foreach { case (view, query, _) =>
      sql(s"CREATE MATERIALIZED VIEW IF NOT EXISTS ${definition(view, query)}")
      assertMvCorrect(view, query)
    }
    maintained("drp", views)
  }

  it("keeps every row another table reads at a lost view's location: DROP and CREATE OR REPLACE refuse") {
    nextRun("remote-als")
    val views = created("als")
    nextRun("remote-als", emptied = true)
    views.foreach { case (view, query, location) =>
      val alias = s"${view}_alias"
      spark.sql(s"CREATE TABLE $alias USING DELTA LOCATION '$location'").collect()
      val rows    = spark.table(alias).collect().toSet
      val version = DeltaTableVersion.requireLatest(spark, location)
      rows should not be empty
      Seq(
        s"DROP MATERIALIZED VIEW $view",
        s"DROP MATERIALIZED VIEW IF EXISTS $view",
        s"CREATE OR REPLACE MATERIALIZED VIEW ${definition(view, query)}"
      ).foreach { statement =>
        withClue(statement)(intercept[Exception](sql(statement).collect()))
        spark.table(alias).collect().toSet shouldBe rows
        DeltaTableVersion.requireLatest(spark, location) shouldBe version
        spark.catalog.tableExists(view) shouldBe true
      }
      sql(s"DROP TABLE $alias")
    }
    // With nothing else reading their data, what their CREATE recorded here removes them.
    views.foreach { case (view, _, location) =>
      sql(s"DROP MATERIALIZED VIEW $view")
      spark.catalog.tableExists(view) shouldBe false
      exists(location) shouldBe false
    }
  }

  it("releases at CREATE OR REPLACE what an emptied state-sync location lost, and creates the view again") {
    nextRun("remote-rpl")
    val views = created("rpl")
    nextRun("remote-rpl", emptied = true)
    sql("INSERT INTO lss.rpl_src VALUES (5, 'd', 60)")
    views.foreach { case (view, query, _) =>
      sql(s"CREATE OR REPLACE MATERIALIZED VIEW ${definition(view, query)}")
      assertMvCorrect(view, query)
    }
    maintained("rpl", views)
  }

  it("names the rows a rebuild drops for a view whose inputs skip change commits, and keeps them until it runs") {
    nextRun("remote-skp")
    sql(s"CREATE DATABASE IF NOT EXISTS $Land")
    sql(s"CREATE TABLE $Land.skp_src (k INT, v INT) USING DELTA")
    sql(s"INSERT INTO $Land.skp_src VALUES (1, 10), (2, 20)")
    val view  = "lss.skp_v"
    val query = s"SELECT k, v FROM $Land.skp_src"
    val kept  = "SELECT * FROM VALUES (1, 10), (2, 20), (3, 30) AS kept(k, v)"
    sql(s"CREATE MATERIALIZED VIEW IF NOT EXISTS ${definition(view, query)}")
    refreshMv(view)
    // A skipped DELETE: the view keeps the row its input removed.
    sql(s"DELETE FROM $Land.skp_src WHERE k = 1")
    sql(s"INSERT INTO $Land.skp_src VALUES (3, 30)")
    refreshMv(view)
    assertMvCorrect(view, kept)
    nextRun("remote-skp", emptied = true)
    refuses(s"CREATE MATERIALIZED VIEW IF NOT EXISTS ${definition(view, query)}", view) should include(
      "Its inputs skip change commits"
    )
    assertMvCorrect(view, kept)
    sql(s"DROP MATERIALIZED VIEW $view")
    sql(s"CREATE MATERIALIZED VIEW IF NOT EXISTS ${definition(view, query)}")
    assertMvCorrect(view, query)
  }
}
