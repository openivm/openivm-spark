package org.openivm.spark.commands

import java.io.File

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{DeltaTableVersion, FeatureGate, MvCatalog, OpenIvmViewStateLostException}
import org.openivm.spark.parity.base.{IvmParityMode, IvmParitySpecBase}

/** Without state sync, a view outside every lakehouse keeps its OpenIVM state only on its driver. A new driver finds
  * the view's relations and Delta table, and none of its state (#486). Every statement that would maintain such a view
  * refuses typed before it changes anything, naming the DROP that removes what OpenIVM left of it; that DROP, also with
  * IF EXISTS, and CREATE OR REPLACE then let the view be created again and maintained exactly. A view no refresh
  * committed to is still adopted by CREATE ... IF NOT EXISTS, as a first CREATE that stopped is.
  */
abstract class LostViewStateScenarios extends IvmParitySpecBase("lost-view-state") {
  self: IvmParityMode =>

  private def state = s"$warehouseDir/lvs-state"

  private def conf = Map(
    "spark.sql.catalogImplementation"             -> "hive",
    "spark.hadoop.javax.jdo.option.ConnectionURL" -> s"jdbc:derby:;databaseName=$warehouseDir/metastore;create=true",
    FeatureGate.StatePathKey                      -> state,
    FeatureGate.StateSyncAsyncEnabledKey          -> "false"
  )

  override protected def extraSparkConf: Map[String, String] = conf

  // A new driver: its local state is gone, and only the catalog and the views' tables remain.
  private def newDriver(): Unit = {
    stopSpark()
    deleteDir(new File(state))
    startSpark(conf)
  }

  private val Hash = "0123456789abcdef0123456789abcdef"

  private def definition(view: String, query: String) =
    s"$view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$Hash') REFRESH POLICY INCREMENTAL STRICT " +
      s"AS $query"

  private def id(view: String): TableIdentifier = spark.sessionState.sqlParser.parseTableIdentifier(view)

  /** A source and two views over it, one in its own Delta table and one behind a public view, created and refreshed
    * by a first driver. Returns each view with its query and its Delta table's location.
    */
  private def created(prefix: String): Seq[(String, String, String)] = {
    sql("CREATE DATABASE IF NOT EXISTS lvs")
    sql(s"CREATE TABLE lvs.${prefix}_src (id INT, k STRING, v INT) USING DELTA")
    sql(s"INSERT INTO lvs.${prefix}_src VALUES (1, 'a', 10), (2, 'b', 20), (3, 'a', 30)")
    val views = Seq(
      s"lvs.${prefix}_v" -> s"SELECT id, k, v FROM lvs.${prefix}_src",
      s"lvs.${prefix}_h" -> s"SELECT k, SUM(v) AS s FROM lvs.${prefix}_src GROUP BY k HAVING SUM(v) > 15"
    )
    views.foreach { case (view, query) => sql(s"CREATE MATERIALIZED VIEW IF NOT EXISTS ${definition(view, query)}") }
    sql(s"INSERT INTO lvs.${prefix}_src VALUES (4, 'c', 40)")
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

  /** `statement` refuses with [[OpenIvmViewStateLostException]] for `view`, naming the DROP that removes it. */
  private def refuses(statement: String, view: String, also: String*): Unit = {
    val failure = intercept[Exception](sql(statement).collect())
    val ident   = MvCommandHelper.sqlIdent(MvCatalog.qualifiedName(spark, id(view)))
    withClue(s"$statement: ${failure.getMessage}: ") {
      Iterator
        .iterate[Throwable](failure)(_.getCause)
        .takeWhile(_ != null)
        .collectFirst { case lost: OpenIvmViewStateLostException => lost.view } shouldBe Some(ident)
      (Seq(s"DROP MATERIALIZED VIEW $ident", FeatureGate.StateSyncUriKey, "Nothing was changed") ++ also)
        .foreach(text => failure.getMessage should include(text))
    }
  }

  /** `views` stay exact through an append, a delete and an update, each refreshed incrementally. */
  private def maintained(prefix: String, views: Seq[(String, String, String)]): Unit =
    Seq(
      s"INSERT INTO lvs.${prefix}_src VALUES (6, 'b', 7), (7, 'e', 50)",
      s"DELETE FROM lvs.${prefix}_src WHERE id = 1",
      s"UPDATE lvs.${prefix}_src SET v = v + 10 WHERE k = 'c'"
    ).foreach { change =>
      sql(change)
      views.foreach { case (view, query, _) =>
        refreshMv(view)
        assertMvCorrect(view, query)
      }
    }

  it("refuses every statement that would maintain a view a new driver has no state for, before any change") {
    val views = created("ref")
    newDriver()
    sql("INSERT INTO lvs.ref_src VALUES (5, 'd', 60)")
    views.foreach { case (view, query, location) =>
      val version = DeltaTableVersion.requireLatest(spark, location)
      Seq(
        s"CREATE MATERIALIZED VIEW IF NOT EXISTS ${definition(view, query)}",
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
  }

  it("drops what an earlier driver left, with IF EXISTS too, so that CREATE maintains each view again") {
    val views = created("drp")
    newDriver()
    sql("DROP MATERIALIZED VIEW lvs.drp_v")
    sql("DROP MATERIALIZED VIEW IF EXISTS lvs.drp_h")
    views.foreach { case (view, _, location) =>
      spark.catalog.tableExists(view) shouldBe false
      exists(location) shouldBe false
    }
    spark.catalog.tableExists("lvs.drp_h__ivm_data") shouldBe false
    sql("INSERT INTO lvs.drp_src VALUES (5, 'd', 60)")
    views.foreach { case (view, query, _) =>
      sql(s"CREATE MATERIALIZED VIEW IF NOT EXISTS ${definition(view, query)}")
      assertMvCorrect(view, query)
    }
    maintained("drp", views)
  }

  it("releases at CREATE OR REPLACE what an earlier driver left, and creates the view again") {
    val views = created("rpl")
    newDriver()
    sql("INSERT INTO lvs.rpl_src VALUES (5, 'd', 60)")
    views.foreach { case (view, query, _) =>
      sql(s"CREATE OR REPLACE MATERIALIZED VIEW ${definition(view, query)}")
      assertMvCorrect(view, query)
    }
    maintained("rpl", views)
  }

  it("names the views this driver registered that read it, and drops it only after them") {
    val views  = created("rdr")
    val reader = "lvs.rdr_r"
    newDriver()
    sql(s"CREATE MATERIALIZED VIEW $reader AS SELECT id, k FROM lvs.rdr_v WHERE v > 15")
    val readerIdent = MvCommandHelper.sqlIdent(MvCatalog.qualifiedName(spark, id(reader)))
    refuses("REFRESH MATERIALIZED VIEW lvs.rdr_v", "lvs.rdr_v", readerIdent)
    refuses("DROP MATERIALIZED VIEW lvs.rdr_v", "lvs.rdr_v", readerIdent)
    spark.catalog.tableExists("lvs.rdr_v") shouldBe true
    sql(s"DROP MATERIALIZED VIEW $reader")
    sql("DROP MATERIALIZED VIEW lvs.rdr_v")
    spark.catalog.tableExists("lvs.rdr_v") shouldBe false
    exists(views.head._3) shouldBe false
  }

  itCdf("adopts at CREATE IF NOT EXISTS a view no refresh committed to, as a first CREATE that stopped") {
    sql("CREATE DATABASE IF NOT EXISTS lvs")
    sql("CREATE TABLE lvs.new_src (id INT, k STRING, v INT) USING DELTA")
    sql("INSERT INTO lvs.new_src VALUES (1, 'a', 10), (2, 'b', 20)")
    val query = "SELECT id, k, v FROM lvs.new_src"
    sql(s"CREATE MATERIALIZED VIEW IF NOT EXISTS ${definition("lvs.new_v", query)}")
    newDriver()
    sql(s"CREATE MATERIALIZED VIEW IF NOT EXISTS ${definition("lvs.new_v", query)}")
    MvCatalog.lookup(spark, id("lvs.new_v")) should not be empty
    sql("INSERT INTO lvs.new_src VALUES (3, 'c', 30)")
    refreshMv("lvs.new_v")
    assertMvCorrect("lvs.new_v", query)
  }
}
