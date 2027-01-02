package org.openivm.spark.commands

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{
  FeatureGate,
  LakehouseRoots,
  MvCatalog,
  MvMetadata,
  OpenIvmPinnedVersionRemovedException
}
import org.openivm.spark.parity.base.{IvmParityMode, IvmParitySpecBase}

/** A refresh policy change pins a HAVING or Top-K view's public view to the latest version of its own table, rewrites
  * the table, then republishes the view. A change stopped after the rewrite leaves the pin, and once VACUUM removes the
  * pinned files the view cannot be read in either layout (#379). Reads, refreshes and the view's reader refuse typed
  * until CREATE OR REPLACE, or DROP and CREATE, rebuild it. The view's own refusals name DROP and CREATE, a DROP that
  * also drops the views that read it. CREATE OR REPLACE refuses a view that another view reads or whose table
  * locations a catalog manages. A refresh with strict repair refuses too. OPTIMIZE and VACUUM at the default
  * retention, which run between refreshes, keep the pinned files, so the view stays readable and its next refresh
  * recovers it. A plain view's change pins nothing.
  */
abstract class InterruptedSwitchVacuumScenarios extends IvmParitySpecBase("interrupted-switch-vacuum") {
  self: IvmParityMode =>
  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")

  private val Hash = "0123456789abcdef0123456789abcdef"

  // What a refusal names for a view nothing reads, and for one another view reads.
  private val Rebuild  = Seq("DROP MATERIALIZED VIEW", "and CREATE it again")
  private val ReadByIt = Seq("which also drops the views and streaming tables that read it, and CREATE them again")

  private def having(src: String) =
    s"SELECT region, SUM(amount) AS total, COUNT(*) AS n FROM $src GROUP BY region HAVING SUM(amount) > 25"
  private def topK(src: String)   = s"SELECT id, region, amount FROM $src ORDER BY amount DESC, id LIMIT 3"
  private def plain(src: String)  = s"SELECT region, SUM(amount) AS total, COUNT(*) AS n FROM $src GROUP BY region"
  private def reads(view: String) = s"SELECT region, total FROM $view WHERE total > 30"

  private def source(src: String): Unit = {
    sql(s"CREATE TABLE $src (id INT, region STRING, amount INT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1, 'a', 10), (2, 'b', 30), (3, 'c', 20), (4, 'a', 25), (5, 'd', 40)")
  }

  private def definition(view: String, policy: String, body: String) =
    s"$view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$Hash') REFRESH POLICY $policy AS $body"

  private def stopped(failure: Throwable): Unit =
    Iterator.iterate[Throwable](failure)(_.getCause).takeWhile(_ != null).map(_.getMessage).toList should
      contain("stopped")

  /** Deletes every file the latest version of the table at `location` no longer reads. */
  private def vacuumAll(location: String): Unit = {
    val check = "spark.databricks.delta.retentionDurationCheck.enabled"
    spark.conf.set(check, "false")
    try spark.sql(s"VACUUM delta.`$location` RETAIN 0 HOURS").collect()
    finally spark.conf.unset(check)
  }

  /** CREATE under policy `from`, with `view`_dep reading it when `dependent`, then a change to `to` that stops after
    * its rewrite, once `during` ran on the view's location. Returns that location.
    */
  private def stop(view: String, src: String, body: String, from: String, to: String, dependent: Boolean = false)(
      during: String => Unit
  ): String = {
    source(src)
    sql(s"CREATE MATERIALIZED VIEW ${definition(view, from, body)}")
    if (dependent) sql(s"CREATE MATERIALIZED VIEW ${view}_dep AS ${reads(view)}")
    sql(s"INSERT INTO $src VALUES (10, 'c', 45), (11, 'e', 7)")
    // A changed stored row takes the file that holds it out of the version the rewrite commits.
    sql(s"UPDATE $src SET amount = 41 WHERE id = 5")
    val location = mvDataLocation(view)
    stopped(intercept[Exception] {
      CommandConcurrencyInjection.withBeforeRefreshFinalize {
        during(location)
        throw new IllegalStateException("stopped")
      }(sql(s"ALTER MATERIALIZED VIEW $view SET REFRESH POLICY $to"))
    })
    location
  }

  /** `statement` refuses with [[OpenIvmPinnedVersionRemovedException]] and every `expected` text. Spark reports a
    * refused read as its own analysis exception, so the condition in the message is what identifies it.
    */
  private def refused(statement: => Any, expected: String*): Unit = {
    val failure = intercept[Exception](statement)
    withClue(s"${failure.getMessage}: ") {
      failure.getMessage should include(s"[${OpenIvmPinnedVersionRemovedException.Condition}]")
      expected.foreach(text => failure.getMessage should include(text))
    }
  }

  /** Neither SQL nor the DataFrame API scans the view's files: both refuse typed, and SQL names `remedy`. */
  private def readRefused(view: String, remedy: String*): Unit = {
    refused(sql(s"SELECT * FROM $view").collect(), ("cannot be read" +: "DROP MATERIALIZED VIEW" +: remedy): _*)
    refused(spark.table(view).count(), "cannot be read")
  }

  private def rows(view: String): Seq[MvMetadata] = {
    val id = spark.sessionState.sqlParser.parseTableIdentifier(view)
    Seq(id, MvCatalog.qualifiedName(spark, id), TableIdentifier(id.table)).distinct
      .flatMap(MvCatalog.lookupStored(spark, _))
  }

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

  it("refuses reads and refreshes of a Top-K view that lost its pinned files, then CREATE OR REPLACE rebuilds it") {
    stop("iswv_t", "iswv_t_src", topK("iswv_t_src"), "FULL", "AUTO")(vacuumAll)
    readRefused("iswv_t", Rebuild: _*)
    refused(sql("REFRESH MATERIALIZED VIEW iswv_t"), ("interrupted refresh policy change" +: Rebuild): _*)
    Seq("SELECT * FROM iswv_t", "REFRESH MATERIALIZED VIEW iswv_t").foreach { statement =>
      intercept[Exception](sql(statement).collect()).getMessage should not include "CREATE OR REPLACE"
    }
    // Strict repair rebuilds a view from its sources' snapshots when their history is gone, not from its own table.
    spark.conf.set(FeatureGate.StrictRepairEnabledKey, "true")
    try
      refused(
        sql(s"REFRESH MATERIALIZED VIEW iswv_t EXPECT QUERY HASH '$Hash' IF EXISTS"),
        ("interrupted refresh policy change" +: Rebuild): _*
      )
    finally spark.conf.unset(FeatureGate.StrictRepairEnabledKey)
    sql(s"CREATE OR REPLACE MATERIALIZED VIEW ${definition("iswv_t", "AUTO", topK("iswv_t_src"))}")
    settled("iswv_t")
    exact("iswv_t", "iswv_t_src", topK("iswv_t_src"))
  }

  it("refuses reads, the reader's refresh and the replacement of a HAVING view whose stopped switch lost its files") {
    val location = stop("iswv_h", "iswv_h_src", having("iswv_h_src"), "FULL", "AUTO", dependent = true)(vacuumAll)
    readRefused("iswv_h", ReadByIt: _*)
    refused(sql("REFRESH MATERIALIZED VIEW iswv_h_dep"), "cannot read upstream materialized view", "CREATE both again")
    sql("SELECT * FROM iswv_h_dep").collect()
    // CREATE OR REPLACE cannot redefine a view another view reads, and leaves it as it was.
    val replaced = intercept[Exception] {
      sql(s"CREATE OR REPLACE MATERIALIZED VIEW ${definition("iswv_h", "AUTO", having("iswv_h_src"))}")
    }
    withClue(s"${replaced.getMessage}: ") {
      replaced.getMessage should include("other materialized views or streaming tables read it")
      replaced.getMessage should include(ReadByIt.last)
    }
    readRefused("iswv_h", ReadByIt: _*)
    sql("DROP MATERIALIZED VIEW iswv_h CASCADE")
    dropped("iswv_h", location)
    spark.catalog.tableExists("iswv_h_dep") shouldBe false
    sql(s"CREATE MATERIALIZED VIEW ${definition("iswv_h", "AUTO", having("iswv_h_src"))}")
    sql(s"CREATE MATERIALIZED VIEW iswv_h_dep AS ${reads("iswv_h")}")
    exact("iswv_h", "iswv_h_src", having("iswv_h_src"), "iswv_h_dep")
  }

  it("refuses reads of a database-qualified HAVING view stopped switching to FULL, and switching it back") {
    val location = stop("default.iswv_f", "iswv_f_src", having("iswv_f_src"), "AUTO", "FULL")(vacuumAll)
    readRefused("default.iswv_f")
    refused(sql("ALTER MATERIALIZED VIEW default.iswv_f SET REFRESH POLICY AUTO"), "interrupted refresh policy change")
    sql("DROP MATERIALIZED VIEW default.iswv_f")
    dropped("default.iswv_f", location)
    sql(s"CREATE MATERIALIZED VIEW ${definition("default.iswv_f", "FULL", having("iswv_f_src"))}")
    exact("default.iswv_f", "iswv_f_src", having("iswv_f_src"))
  }

  it("keeps a stopped switch's view readable through OPTIMIZE and VACUUM at the default retention, and recovers it") {
    var committed = Array.empty[Row]
    val location = stop("iswv_n", "iswv_n_src", having("iswv_n_src"), "FULL", "AUTO") { _ =>
      committed = spark.table("iswv_n").collect()
    }
    committed should not be empty
    Seq(s"delta.`$location`", "iswv_n_src").foreach { table =>
      spark.sql(s"OPTIMIZE $table").collect()
      spark.sql(s"VACUUM $table").collect()
    }
    spark.table("iswv_n").collect() should contain theSameElementsAs committed
    refreshMv("iswv_n")
    settled("iswv_n")
    assertMvCorrect("iswv_n", having("iswv_n_src"))
    sql("ALTER MATERIALIZED VIEW iswv_n SET REFRESH POLICY AUTO")
    settled("iswv_n")
    exact("iswv_n", "iswv_n_src", having("iswv_n_src"))
  }

  it("keeps a plain view readable after its stopped switch's replaced files are vacuumed") {
    stop("iswv_p", "iswv_p_src", plain("iswv_p_src"), "FULL", "AUTO")(vacuumAll)
    spark.table("iswv_p").collect() should not be empty
    refreshMv("iswv_p")
    settled("iswv_p")
    exact("iswv_p", "iswv_p_src", plain("iswv_p_src"))
  }

  it("names only DROP and CREATE where the catalog manages table locations, which CREATE OR REPLACE cannot redefine") {
    val location = stop("iswv_m", "iswv_m_src", topK("iswv_m_src"), "FULL", "AUTO")(vacuumAll)
    spark.conf.set(LakehouseRoots.ManagedTablesRootKey, s"$warehouseDir/iswv_m_tables")
    try {
      readRefused("iswv_m", "and CREATE it again")
      refused(sql("REFRESH MATERIALIZED VIEW iswv_m"), "interrupted refresh policy change", "and CREATE it again")
      Seq("SELECT * FROM iswv_m", "REFRESH MATERIALIZED VIEW iswv_m").foreach { statement =>
        intercept[Exception](sql(statement).collect()).getMessage should not include "CREATE OR REPLACE"
      }
      val replaced = intercept[Exception] {
        sql(s"CREATE OR REPLACE MATERIALIZED VIEW ${definition("iswv_m", "AUTO", topK("iswv_m_src"))}")
      }
      withClue(s"${replaced.getMessage}: ") {
        replaced.getMessage should include(s"${LakehouseRoots.ManagedTablesRootKey} is set")
        replaced.getMessage should include("and CREATE it again")
      }
    } finally spark.conf.unset(LakehouseRoots.ManagedTablesRootKey)
    sql("DROP MATERIALIZED VIEW iswv_m")
    dropped("iswv_m", location)
    sql(s"CREATE MATERIALIZED VIEW ${definition("iswv_m", "AUTO", topK("iswv_m_src"))}")
    exact("iswv_m", "iswv_m_src", topK("iswv_m_src"))
  }
}
