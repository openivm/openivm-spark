package org.openivm.spark.commands

import java.util.{Locale, UUID}

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{MvCatalog, StagingCatalog}
import org.openivm.spark.parity.base.{InterceptMode, IvmParitySpecBase}

class InterceptReaderInventoryReproSpec extends IvmParitySpecBase("intercept-reader-inventory") with InterceptMode {
  override protected def extraSparkConf: Map[String, String] = Map("spark.openivm.catalog.backend" -> "rocksdb")

  private val NotNull = """TBLPROPERTIES ('openivm.contract.notNullColumns'='["id"]')"""

  private def causes(failure: Throwable): List[Throwable] =
    Iterator.iterate[Throwable](failure)(_.getCause).takeWhile(_ != null).toList

  private def sources(view: String): Seq[String] = MvCatalog.lookup(spark, TableIdentifier(view)).get.sourceTables

  private def latestStage(source: String, reader: String): String =
    StagingCatalog.collectFor(spark, reader, Seq(source)).maxBy(_.txnTs.getTime).stagingPath

  private def assertQuietReplay(view: String, query: String): Unit = {
    assertMvCorrect(view, query)
    val version = mvDataVersion(view)
    refreshMv(view)
    mvDataVersion(view) shouldBe version
    assertMvCorrect(view, query)
  }

  /** An interrupted NOT NULL load: declared, never sealed, with the edge its attempt prepared. */
  private def seedPendingLoad(reader: TableIdentifier, query: String, inputs: Seq[String]): Unit = {
    val props    = Map(MvCommandHelper.InterceptLoadKey -> UUID.randomUUID().toString)
    val location = MvCommandHelper.mvLocation(spark, reader)
    val edge     = MvCommandHelper.interceptLoadEdge(query, inputs, props, location)
    MvCatalog.prepareCreateAsync(spark, reader, inputs, edge).await()
    val pending = props + (MvCommandHelper.CreateRecoveryWatermarksMarker -> "pending")
    sql(
      s"CREATE TABLE delta.`$location` (id INT NOT NULL) USING DELTA " +
        s"TBLPROPERTIES (${MvCommandHelper.renderTableProperties(pending).mkString(", ")})"
    ).collect()
  }

  it("retires a reclaimed pending load's edge when its retry fails") {
    val source  = "default.iri_reclaim_fail_src"
    val query   = s"SELECT id FROM $source"
    val fast    = "iri_reclaim_fail_fast"
    val pending = TableIdentifier("iri_reclaim_fail_pending", Some("default"))
    sql(s"CREATE TABLE $source (id INT) USING DELTA")
    sql(s"INSERT INTO $source VALUES (NULL)")
    sql(s"CREATE MATERIALIZED VIEW $fast AS $query")
    seedPendingLoad(pending, query, sources(fast))
    val failure = intercept[Exception](
      sql(s"CREATE MATERIALIZED VIEW ${pending.unquotedString} $NotNull AS $query").collect()
    )
    causes(failure).map(_.getMessage).mkString(" ").toLowerCase(Locale.ROOT) should include("not null")
    MvCatalog.lookup(spark, pending) shouldBe empty
    sql(s"INSERT INTO $source VALUES (2)")
    val stage = latestStage(source, fast)
    refreshMv(fast)
    StagingCatalog.referencedStagingPaths(spark) should not contain stage
    assertMvCorrect(fast, query)
  }

  it("lets a retry adopt the load it committed after reclaiming an interrupted pending load") {
    val source  = "default.iri_reclaim_commit_src"
    val query   = s"SELECT id FROM $source"
    val fast    = "iri_reclaim_commit_fast"
    val pending = TableIdentifier("iri_reclaim_commit_pending", Some("default"))
    val ddl     = s"CREATE MATERIALIZED VIEW ${pending.unquotedString} $NotNull AS $query"
    sql(s"CREATE TABLE $source (id INT) USING DELTA")
    sql(s"INSERT INTO $source VALUES (1)")
    sql(s"CREATE MATERIALIZED VIEW $fast AS $query")
    val inputs = sources(fast)
    val text   = MvCatalog.lookup(spark, TableIdentifier(fast)).get.querySql
    seedPendingLoad(pending, query, inputs)

    val location  = MvCommandHelper.mvLocation(spark, pending)
    val path      = new Path(location)
    val fs        = path.getFileSystem(spark.sessionState.newHadoopConf())
    val aside     = new Path(path.getParent, "iri_reclaim_commit_saved")
    val stop      = new IllegalStateException("after CTAS")
    var committed = Option.empty[(String, Boolean)]
    val failure = intercept[Exception] {
      CommandConcurrencyInjection.withAfterCreateDataWrite {
        val load = MvCommandHelper.recoverCreateWatermarkProperties(spark, location).get
        val edge = MvCommandHelper.interceptLoadEdge(text, inputs, load, location)
        committed = Some(edge -> MvCatalog.protectsLoad(spark, pending, inputs, edge))
        // Keep the committed CTAS apart from the in-process rollback, as on a lost driver.
        fs.rename(path, aside)
        throw stop
      }(sql(ddl).collect())
    }
    causes(failure) should contain(stop)
    committed.map(_._2) shouldBe Some(true)
    fs.rename(aside, path) shouldBe true
    // A lost driver never discards: restore the edge observed when the load committed.
    MvCatalog.prepareCreateAsync(spark, pending, inputs, committed.get._1).await()

    sql(s"INSERT INTO $source VALUES (2)")
    val stage = latestStage(source, fast)
    refreshMv(fast)
    StagingCatalog.referencedStagingPaths(spark) should contain(stage)
    sql(ddl).collect()
    refreshMv(pending.unquotedString)
    StagingCatalog.referencedStagingPaths(spark) should not contain stage
    assertQuietReplay(pending.unquotedString, query)
  }

  it("retires the edge to a new source once a crashed swap is restored") {
    val old  = "default.iri_swap_old"
    val next = "default.iri_swap_next"
    val view = "iri_swap_mv"
    val fast = "iri_swap_fast"
    Seq(old, next).foreach { table =>
      sql(s"CREATE TABLE $table (id INT) USING DELTA")
      sql(s"INSERT INTO $table VALUES (1)")
    }
    sql(s"CREATE MATERIALIZED VIEW $view AS SELECT id FROM $old")
    sql(s"CREATE MATERIALIZED VIEW $fast AS SELECT id FROM $next")
    val failure = intercept[Exception] {
      CommandConcurrencyInjection.withBeforeReplacePublication(throw new SimulatedReplaceCrash) {
        sql(s"CREATE OR REPLACE MATERIALIZED VIEW $view AS SELECT id FROM $next").collect()
      }
    }
    causes(failure).exists(_.isInstanceOf[SimulatedReplaceCrash]) shouldBe true
    refreshMv(view)
    sources(view).map(_.split('.').last) shouldBe Seq("iri_swap_old")

    sql(s"INSERT INTO $next VALUES (2)")
    val stage = latestStage(next, fast)
    refreshMv(fast)
    StagingCatalog.referencedStagingPaths(spark) should not contain stage
    assertMvCorrect(fast, s"SELECT id FROM $next")
    sql(s"INSERT INTO $old VALUES (3)")
    refreshMv(view)
    assertQuietReplay(view, s"SELECT id FROM $old")
  }

  it("ignores a registered reader's leftover edge on a source it no longer reads") {
    val first  = "default.iri_moved_first"
    val second = "default.iri_moved_second"
    val view   = "iri_moved_mv"
    val fast   = "iri_moved_fast"
    Seq(first, second).foreach { table =>
      sql(s"CREATE TABLE $table (id INT) USING DELTA")
      sql(s"INSERT INTO $table VALUES (1)")
    }
    sql(s"CREATE MATERIALIZED VIEW $view AS SELECT id FROM $first")
    sql(s"CREATE MATERIALIZED VIEW $fast AS SELECT id FROM $first")
    sql(s"CREATE OR REPLACE MATERIALIZED VIEW $view AS SELECT id FROM $second")
    // A swap stopped after its metadata batch keeps the old source's edge. Name a committed load in it.
    val meta = MvCatalog.lookup(spark, TableIdentifier(view)).get
    val load = MvCommandHelper.recoverCreateWatermarkProperties(spark, meta.location).get
    val edge = MvCommandHelper.interceptLoadEdge(meta.querySql, sources(fast), load, meta.location)
    MvCatalog.prepareCreateAsync(spark, meta.name, sources(fast), edge).await()

    sql(s"INSERT INTO $first VALUES (2)")
    val stage = latestStage(first, fast)
    refreshMv(fast)
    StagingCatalog.referencedStagingPaths(spark) should not contain stage
    assertMvCorrect(fast, s"SELECT id FROM $first")
    sql(s"INSERT INTO $second VALUES (2)")
    refreshMv(view)
    assertQuietReplay(view, s"SELECT id FROM $second")
  }

  it("keeps a stage for a reader that turned incremental after the pruning inventory was read") {
    val source    = "default.iri_inventory_src"
    val query     = s"SELECT id FROM $source"
    val redefined = s"SELECT id, id + 1 AS next FROM $source"
    val slow      = "iri_inventory_slow"
    val other     = "iri_inventory_other"
    sql(s"CREATE TABLE $source (id INT) USING DELTA")
    sql(s"INSERT INTO $source VALUES (1)")
    sql(s"CREATE MATERIALIZED VIEW $slow REFRESH POLICY FULL AS $query")
    sql(s"CREATE MATERIALIZED VIEW $other AS $query")
    val stale = MvCatalog.lookup(spark, TableIdentifier(slow)).get
    sql(s"ALTER MATERIALIZED VIEW $slow SET REFRESH POLICY INCREMENTAL")
    sql(s"INSERT INTO $source VALUES (2)")
    val stage = latestStage(source, slow)
    sql(s"CREATE OR REPLACE MATERIALIZED VIEW $other AS $redefined")
    val inventory = Seq(stale, MvCatalog.lookup(spark, TableIdentifier(other)).get)
    StagingCatalog.pruneAfterRefresh(spark, other, inventory, pruneOwnDelta = false)
    StagingCatalog.referencedStagingPaths(spark) should contain(stage)
    refreshMv(slow)
    assertQuietReplay(slow, query)
    assertMvCorrect(other, redefined)
  }

  it("recovers an interrupted FULL CREATE while another reader has unconsumed stages") {
    val source = "default.iri_full_src"
    val query  = s"SELECT id FROM $source"
    val fast   = "iri_full_fast"
    val full   = TableIdentifier("iri_full_mv", Some("default"))
    val ddl    = s"CREATE MATERIALIZED VIEW ${full.unquotedString} REFRESH POLICY FULL AS $query"
    sql(s"CREATE TABLE $source (id INT) USING DELTA")
    sql(s"INSERT INTO $source VALUES (1)")
    sql(s"CREATE MATERIALIZED VIEW $fast AS $query")
    sql(s"INSERT INTO $source VALUES (2)")

    val path  = new Path(MvCommandHelper.mvLocation(spark, MvCommandHelper.dataTableId(full)))
    val fs    = path.getFileSystem(spark.sessionState.newHadoopConf())
    val aside = new Path(path.getParent, "iri_full_saved")
    val stop  = new IllegalStateException("after CTAS")
    val failure = intercept[Exception] {
      CommandConcurrencyInjection.withAfterCreateDataWrite {
        fs.rename(path, aside)
        throw stop
      }(sql(ddl).collect())
    }
    causes(failure) should contain(stop)
    fs.rename(aside, path) shouldBe true
    sql(ddl).collect()
    assertMvCorrect(full.unquotedString, query)
    sql(s"INSERT INTO $source VALUES (3)")
    refreshMv(full.unquotedString)
    assertMvCorrect(full.unquotedString, query)
    refreshMv(fast)
    assertMvCorrect(fast, query)
  }
}
