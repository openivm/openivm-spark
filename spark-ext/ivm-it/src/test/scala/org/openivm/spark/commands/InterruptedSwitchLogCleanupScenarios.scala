package org.openivm.spark.commands

import java.io.File
import java.net.URI

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{DeltaTableVersion, FeatureGate, MvCatalog, MvMetadata}
import org.openivm.spark.parity.base.{IvmParityMode, IvmParitySpecBase}

import scala.util.Try

/** A refresh policy switch journals the latest version of a view's own table, pins a HAVING or Top-K view's public
  * view to it, and reads it again after rewriting the table (#344). A view whose own log aged past its retention
  * finishes the switch, and a switch stopped after its rewrite recovers. A view already wedged, by a switch that
  * stopped after log cleanup removed the version it pinned, refuses every refresh typed until DROP and CREATE, or
  * CREATE OR REPLACE, rebuild it, by a bare or a database-qualified name, and its dependents then refresh exactly.
  */
abstract class InterruptedSwitchLogCleanupScenarios extends IvmParitySpecBase("interrupted-switch-log-cleanup") {
  self: IvmParityMode =>
  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")

  private val Hash = "0123456789abcdef0123456789abcdef"

  private def id(view: String) = spark.sessionState.sqlParser.parseTableIdentifier(view)

  private def having(src: String) =
    s"SELECT region, SUM(amount) AS total FROM $src GROUP BY region HAVING SUM(amount) > 25"
  private def topK(src: String) =
    s"SELECT region, SUM(amount) AS total FROM $src GROUP BY region ORDER BY total DESC, region LIMIT 3"
  private def plain(src: String)  = s"SELECT region, SUM(amount) AS total FROM $src GROUP BY region"
  private def reads(view: String) = s"SELECT region, total FROM $view WHERE total > 30"

  private def source(src: String): Unit = {
    sql(s"CREATE TABLE $src (id INT, region STRING, amount INT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1, 'a', 10), (2, 'b', 30), (3, 'c', 20), (4, 'a', 25), (5, 'd', 40)")
  }

  private def definition(view: String, body: String) =
    s"$view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$Hash') REFRESH POLICY FULL AS $body"

  /** CREATE under REFRESH POLICY FULL, with a checkpoint at every commit of the view's table. */
  private def create(view: String, body: String): Unit = {
    val interval = "spark.databricks.delta.properties.defaults.checkpointInterval"
    spark.conf.set(interval, "1")
    try sql(s"CREATE MATERIALIZED VIEW ${definition(view, body)}")
    finally spark.conf.unset(interval)
  }

  /** Dates the log files of the table at `location` up to version `upTo` a month back, past the log retention. */
  private def age(location: String, upTo: Long = Long.MaxValue): Unit = {
    val month = System.currentTimeMillis() - 31L * 24 * 3600 * 1000
    new File(new URI(s"$location/_delta_log"))
      .listFiles()
      .filter(f => f.isFile && f.getName.matches("\\d{20}\\..*") && f.getName.take(20).toLong <= upTo)
      .foreach(f => require(f.setLastModified(month)))
    DeltaLog.clearCache()
  }

  private def switch(view: String): Unit = sql(s"ALTER MATERIALIZED VIEW $view SET REFRESH POLICY INCREMENTAL")

  private def stopped(failure: Throwable): Unit =
    Iterator.iterate[Throwable](failure)(_.getCause).takeWhile(_ != null).map(_.getMessage).toList should
      contain("stopped")

  /** Stops `view`'s switch after the rewrite, once log cleanup removed the version the switch pinned, as a switch that
    * stopped before #344 left it, with `view`_dep reading it when `dependent`. Returns the view's location and its
    * registration with the switch's journal.
    */
  private def wedge(view: String, src: String, body: String, dependent: Boolean = false): (String, MvMetadata) = {
    source(src)
    create(view, body)
    if (dependent) sql(s"CREATE MATERIALIZED VIEW ${view}_dep AS ${reads(view)}")
    sql(s"INSERT INTO $src VALUES (10, 'c', 45), (11, 'e', 7)")
    val location  = mvDataLocation(view)
    val pinned    = DeltaTableVersion.requireLatest(spark, location)
    var journaled = Option.empty[MvMetadata]
    val failure = intercept[Exception] {
      CommandConcurrencyInjection.withBeforeRefreshFinalize {
        journaled = MvCatalog.lookup(spark, id(view))
        age(location, upTo = pinned)
        // A month without a commit: the next checkpoint lets log cleanup delete the version the switch pinned.
        spark.sql(s"VACUUM delta.`$location` RETAIN 168 HOURS").collect()
        DeltaLog.clearCache()
        require(Try(DeltaLog.forTable(spark, new Path(location)).getSnapshotAt(pinned)).isFailure, "pin kept")
        throw new IllegalStateException("stopped")
      }(switch(view))
    }
    stopped(failure)
    intercept[Exception](spark.table(view).collect())
    (location, journaled.getOrElse(fail(s"$view was not journaled")))
  }

  private def refuses(statement: String, expected: String*): Unit = {
    val refused = intercept[Exception](sql(statement).collect())
    withClue(s"$statement: ${refused.getMessage}: ") {
      refused shouldBe an[AnalysisException]
      expected.foreach(text => refused.getMessage should include(text))
      refused.getMessage should not include "RESTORE"
    }
  }

  /** Each plain or `guarded` refresh (EXPECT QUERY HASH, as dbt runs it) refuses typed and names DROP and CREATE, and
    * that the DROP also drops the view's `readers`.
    */
  private def refreshRefuses(view: String, readers: Boolean, guarded: Boolean*): Unit =
    guarded.foreach { guard =>
      refuses(
        s"REFRESH MATERIALIZED VIEW $view" + (if (guard) s" EXPECT QUERY HASH '$Hash' IF EXISTS" else ""),
        "interrupted refresh policy change",
        "DROP MATERIALIZED VIEW",
        if (readers) "which also drops the views and streaming tables that read it, and CREATE them again"
        else "and CREATE it again"
      )
    }

  private def rows(view: String): Seq[MvMetadata] =
    Seq(id(view), MvCatalog.qualifiedName(spark, id(view)), TableIdentifier(id(view).table)).distinct
      .flatMap(MvCatalog.lookupStored(spark, _))

  /** One registration, with neither a journal nor a pin left. */
  private def settled(view: String): Unit = {
    val registered = rows(view)
    registered should have size 1
    val pending = Set(
      MvMetadata.SourceVersionAdvancePreMvVersionKey,
      MvMetadata.SourceVersionAdvanceCascadePathKey,
      RefreshPolicyTransition.ViewPinVersionKey
    )
    registered.head.properties.keySet.intersect(pending) shouldBe empty
  }

  /** DROP removed the public view, the backing table, the registration and the files. */
  private def dropped(view: String, location: String): Unit = {
    spark.catalog.tableExists(view) shouldBe false
    spark.catalog.tableExists(s"${view}__ivm_data") shouldBe false
    rows(view) shouldBe empty
    val files = new Path(location)
    files.getFileSystem(spark.sessionState.newHadoopConf()).exists(files) shouldBe false
  }

  /** `view` and its `dependents` are exact, and stay exact over changes and refreshes. */
  private def exact(view: String, src: String, body: String, dependents: String*): Unit = {
    def check(): Unit = {
      assertMvCorrect(view, body)
      dependents.foreach(dependent => assertMvCorrect(dependent, s"SELECT region, total FROM ($body) WHERE total > 30"))
    }
    dependents.foreach(refreshMv)
    check()
    sql(s"INSERT INTO $src VALUES (12, 'e', 30), (13, 'f', 26)")
    sql(s"DELETE FROM $src WHERE id = 2")
    refreshMv(view)
    dependents.foreach(refreshMv)
    check()
    sql(s"UPDATE $src SET amount = amount + 20 WHERE id = 3")
    refreshMv(view)
    dependents.foreach(refreshMv)
    check()
  }

  it("finishes the switch of a HAVING view whose own log aged past retention, and keeps its dependent exact") {
    source("iswl_a_src")
    create("iswl_a", having("iswl_a_src"))
    sql(s"CREATE MATERIALIZED VIEW iswl_a_dep AS ${reads("iswl_a")}")
    sql("INSERT INTO iswl_a_src VALUES (10, 'c', 45), (11, 'e', 7)")
    age(mvDataLocation("iswl_a"))
    switch("iswl_a")
    settled("iswl_a")
    exact("iswl_a", "iswl_a_src", having("iswl_a_src"), "iswl_a_dep")
  }

  it("finishes the switch of a database-qualified Top-K view whose own log aged past retention") {
    source("iswl_t_src")
    create("default.iswl_t", topK("iswl_t_src"))
    sql("INSERT INTO iswl_t_src VALUES (10, 'c', 45), (11, 'e', 7)")
    age(mvDataLocation("default.iswl_t"))
    switch("default.iswl_t")
    settled("default.iswl_t")
    exact("default.iswl_t", "iswl_t_src", topK("iswl_t_src"))
  }

  it("recovers Top-K and plain switches stopped after their rewrite on an aged log, and their retries finish") {
    Seq("iswl_s" -> topK _, "default.iswl_u" -> plain _).foreach { case (view, query) =>
      val src = s"${id(view).table}_src"
      source(src)
      sql(s"INSERT INTO $src VALUES (10, 'c', 45), (11, 'e', 7)")
      create(view, query(src))
      age(mvDataLocation(view))
      stopped(intercept[Exception] {
        CommandConcurrencyInjection.withBeforeRefreshFinalize(throw new IllegalStateException("stopped"))(switch(view))
      })
      settled(view)
      assertMvCorrect(view, query(src))
      switch(view)
      settled(view)
      exact(view, src, query(src))
    }
  }

  it("refuses REFRESH of a wedged view and of its dependent typed, until DROP and CREATE rebuild both") {
    val (location, _) = wedge("iswl_r", "iswl_r_src", having("iswl_r_src"), dependent = true)
    refreshRefuses("iswl_r", true, false, false, true)
    refuses(
      "REFRESH MATERIALIZED VIEW iswl_r_dep",
      "cannot read upstream materialized view",
      "DROP MATERIALIZED VIEW",
      "CREATE both again"
    )
    sql("DROP MATERIALIZED VIEW iswl_r CASCADE")
    dropped("iswl_r", location)
    spark.catalog.tableExists("iswl_r_dep") shouldBe false
    create("iswl_r", having("iswl_r_src"))
    sql(s"CREATE MATERIALIZED VIEW iswl_r_dep AS ${reads("iswl_r")}")
    switch("iswl_r")
    exact("iswl_r", "iswl_r_src", having("iswl_r_src"), "iswl_r_dep")
  }

  it("drops a database-qualified wedged view before any refresh, and CREATE rebuilds it") {
    val (location, _) = wedge("default.iswl_p", "iswl_p_src", having("iswl_p_src"))
    sql("DROP MATERIALIZED VIEW default.iswl_p")
    dropped("default.iswl_p", location)
    create("default.iswl_p", having("iswl_p_src"))
    switch("default.iswl_p")
    exact("default.iswl_p", "iswl_p_src", having("iswl_p_src"))
  }

  it("rebuilds a database-qualified wedged view with CREATE OR REPLACE of the same definition") {
    wedge("default.iswl_c", "iswl_c_src", having("iswl_c_src"))
    refreshRefuses("default.iswl_c", false, true)
    sql(s"CREATE OR REPLACE MATERIALIZED VIEW ${definition("default.iswl_c", having("iswl_c_src"))}")
    settled("default.iswl_c")
    switch("default.iswl_c")
    exact("default.iswl_c", "iswl_c_src", having("iswl_c_src"))
  }

  it("drops and replaces wedged views an earlier release left with their stopped switch's journal") {
    val (location, journaledJ) = wedge("default.iswl_j", "iswl_j_src", having("iswl_j_src"))
    val (_, journaledK)        = wedge("iswl_k", "iswl_k_src", having("iswl_k_src"))
    Seq(journaledJ, journaledK).foreach { journaled =>
      journaled.properties.keySet should contain(MvMetadata.SourceVersionAdvancePreMvVersionKey)
      MvCatalog.upsert(spark, journaled)
    }
    sql("DROP MATERIALIZED VIEW default.iswl_j")
    dropped("default.iswl_j", location)
    create("default.iswl_j", having("iswl_j_src"))
    exact("default.iswl_j", "iswl_j_src", having("iswl_j_src"))
    sql(s"CREATE OR REPLACE MATERIALIZED VIEW ${definition("iswl_k", having("iswl_k_src"))}")
    settled("iswl_k")
    exact("iswl_k", "iswl_k_src", having("iswl_k_src"))
  }
}
