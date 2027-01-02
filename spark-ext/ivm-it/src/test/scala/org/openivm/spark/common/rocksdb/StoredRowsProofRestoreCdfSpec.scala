package org.openivm.spark.commands {

  /** A new driver starts without a proof of stored rows of its own. */
  private[spark] object StoredRowsProofSessions {
    def forget(): Unit = ExactTextCdf.forgetProofsForTesting()
  }
}

package org.openivm.spark.common.rocksdb {

  import org.apache.commons.io.FileUtils
  import org.apache.hadoop.fs.Path
  import org.apache.spark.OpenIvmCostCountBus
  import org.apache.spark.scheduler.{SparkListener, SparkListenerTaskEnd}
  import org.apache.spark.sql.delta.DeltaLog
  import org.openivm.spark.commands.{MaterializedViewLifecycle, StoredRowsProofSessions}
  import org.openivm.spark.common.{FeatureGate, MvCatalog, RefreshProfileCatalog}
  import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

  import java.io.File
  import java.util.concurrent.atomic.AtomicLong

  /** A driver that restores the views' state from state sync, as each Fabric session starts, restores the proof of
    * their rows that their last refresh recorded, so its first refresh reads only its changes (#481). A driver that
    * restores an older generation holds neither that proof nor a record of the refreshes after it.
    */
  class StoredRowsProofRestoreCdfSpec extends IvmParitySpecBase("stored-rows-proof-restore") with CdfMode {

    private val local  = new File(warehouseDir, "local")
    private val remote = new File(warehouseDir, "remote")

    override protected val extraSparkConf: Map[String, String] = Map(
      "spark.sql.catalogImplementation"             -> "hive",
      "spark.hadoop.javax.jdo.option.ConnectionURL" -> s"jdbc:derby:;databaseName=$warehouseDir/metastore;create=true",
      FeatureGate.StatePathKey                      -> local.getCanonicalPath,
      FeatureGate.StateSyncUriKey                   -> remote.toURI.toString,
      FeatureGate.StateSyncAsyncEnabledKey          -> "false",
      FeatureGate.ProfileRefreshKey                 -> "true",
      "spark.databricks.delta.stats.collect"        -> "true"
    )

    private val hash = "0123456789abcdef0123456789abcdef"
    private val rows = 20000

    private def projection(src: String) = s"SELECT id AS dim_key, name, g, x FROM $src"
    private def aggregate(src: String)  = s"SELECT g, COUNT(*) AS n, SUM(x) AS s FROM $src GROUP BY g"

    private def backingVersion(view: String): Long = {
      val name = spark.sessionState.sqlParser.parseTableIdentifier(view)
      DeltaLog.forTable(spark, new Path(MvCatalog.lookup(spark, name).get.location)).update().version
    }

    /** Stops the driver, runs `whileStopped`, and starts one with an empty local root, which restores the state that
      * `sync` holds.
      */
    private def newDriver(sync: File = remote)(whileStopped: => Unit = ()): Unit = {
      DeltaLog.clearCache()
      stopSpark()
      OpenIvmRocksDBRegistry.closeAll()
      deleteDir(local)
      OpenIvmStateSync.resetForTesting()
      whileStopped
      startSpark(extraSparkConf + (FeatureGate.StateSyncUriKey -> sync.toURI.toString))
      StoredRowsProofSessions.forget()
    }

    private var added = 0L
    private def change(src: String): Unit = {
      added += 1
      sql(s"INSERT INTO $src VALUES (${1000000L + added}, 'late$added', 'g${added % 3}', 0.0000004444)")
    }

    private def create(view: String, query: String): Unit = {
      val key = if (query.contains("dim_key")) """, 'openivm.contract.uniqueKey'='["dim_key"]'""" else ""
      sql(
        s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash'$key) " +
          s"REFRESH POLICY INCREMENTAL STRICT AS $query"
      )
    }

    /** The outcome of a refresh of `view` and the outcome its stored-rows proof reports. */
    private def refresh(view: String): (String, String) = {
      val row = sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()
      val id  = row.getAs[String]("refresh_id")
      val proof = RefreshProfileCatalog
        .scanAll(spark)
        .filter(_.refreshId == id)
        .find(_.stepName == "stored_rows_proof")
        .fold("none") { step =>
          val at = step.detail.indexOf("outcome=")
          if (at < 0) "failed" else step.detail.substring(at)
        }
      row.getAs[String]("outcome") -> proof
    }

    /** The rows the tasks of `body` read from files. */
    private def rowsRead(body: => Unit): Long = {
      val sc   = spark.sparkContext
      val read = new AtomicLong()
      val listener = new SparkListener {
        override def onTaskEnd(event: SparkListenerTaskEnd): Unit =
          Option(event.taskMetrics).foreach(metrics => read.addAndGet(metrics.inputMetrics.recordsRead))
      }
      OpenIvmCostCountBus.drain(sc)
      sc.addSparkListener(listener)
      try {
        body
        OpenIvmCostCountBus.drain(sc)
        read.get()
      } finally sc.removeSparkListener(listener)
    }

    it("restores the grouped proof with an empty input and accepts that input's first rows") {
      val sync = new File(new java.net.URI(spark.conf.get(FeatureGate.StateSyncUriKey)))
      val view = "prg_empty_view"
      sql("CREATE TABLE prg_spans(k STRING, d DATE) USING DELTA")
      sql("CREATE TABLE prg_hits(k STRING, d DATE) USING DELTA")
      sql("INSERT INTO prg_spans VALUES ('a',DATE'2026-01-03'),('a',DATE'2026-01-03'),('b',DATE'2026-01-04')")
      val query = """WITH spans AS (SELECT k, d AS hi, date_sub(d,2) AS lo FROM prg_spans),
        |counts AS (SELECT s.k, s.hi, count(h.d) AS n FROM spans s LEFT JOIN prg_hits h
        |ON s.k=h.k AND s.hi>=h.d AND s.lo<=h.d GROUP BY s.k,s.hi)
        |SELECT k,hi,n FROM counts""".stripMargin
      create(view, query)
      sql("INSERT INTO prg_spans VALUES ('c',DATE'2026-02-01')")
      refresh(view)._1 shouldBe "incremental_executed"
      newDriver(sync)()
      sql("INSERT INTO prg_spans VALUES ('d',DATE'2026-02-02')")
      refresh(view) shouldBe ("incremental_executed" -> "none")
      assertMvCorrect(view, query)
      sql("INSERT INTO prg_hits VALUES ('a',DATE'2026-01-03'),('a',DATE'2026-01-03')")
      newDriver(sync)()
      refresh(view) shouldBe ("incremental_executed" -> "none")
      assertMvCorrect(view, query)
    }

    it("reads only its changes on the first refresh of a driver that restored the views' state") {
      val src         = "prs_src"
      val (proj, agg) = ("prs_proj", "prs_agg")
      sql(s"CREATE TABLE $src (id BIGINT, name STRING, g STRING, x DECIMAL(38,10)) USING DELTA")
      sql(
        s"INSERT INTO $src SELECT id, CONCAT('n', CAST(id AS STRING)), CONCAT('g', CAST(id % 7 AS STRING)), " +
          s"CAST(id % 97 AS DECIMAL(38,10)) / 7 FROM range(1, ${rows + 1})"
      )
      create(proj, projection(src))
      create(agg, aggregate(src))
      change(src)
      Seq(proj, agg).foreach(refresh(_) shouldBe ("incremental_executed" -> "outcome=skipped;reason=create_cut"))
      // This generation of the state records the proof of the rows that refresh published.
      val older = new File(warehouseDir, "remote-older")
      newDriver()(FileUtils.copyDirectory(remote, older))
      def measured(from: String): Seq[Long] = Seq(proj, agg).map { view =>
        var proof = ""
        val read  = rowsRead { proof = refresh(view)._2 }
        withClue(s"$view: ")(proof should startWith(s"outcome=reused;from=$from"))
        read
      }
      change(src)
      val cold = measured("recorded")
      change(src)
      val warm = measured("session")
      Seq(proj, agg).zip(cold.zip(warm)).foreach { case (view, (first, later)) =>
        withClue(s"$view read $first rows on a restored driver's first refresh and $later on the next: ") {
          first should be < rows / 4L
          first should be <= later + rows / 20L
        }
      }
      assertMvCorrect(proj, projection(src))
      assertMvCorrect(agg, aggregate(src))

      // A driver that restores the older generation holds no proof of the rows the views' tables hold now, and no
      // record of the refreshes that wrote them. INCREMENTAL STRICT refuses that state lag before any write, and the
      // remedy it names rebuilds the views exactly.
      newDriver(older)()
      change(src)
      Seq(proj -> projection(src), agg -> aggregate(src)).foreach { case (view, query) =>
        withClue(s"$view after restoring an older generation: ") {
          val version = backingVersion(view)
          intercept[IllegalStateException](refresh(view)).getMessage should include("state_lag")
          backingVersion(view) shouldBe version
          sql(s"ALTER MATERIALIZED VIEW $view SET REFRESH POLICY FULL")
          sql(s"ALTER MATERIALIZED VIEW $view SET REFRESH POLICY INCREMENTAL STRICT")
          assertMvCorrect(view, query)
        }
      }
      change(src)
      Seq(proj -> projection(src), agg -> aggregate(src)).foreach { case (view, query) =>
        withClue(s"$view after its rebuild: ") {
          refresh(view)._1 shouldBe "incremental_executed"
          assertMvCorrect(view, query)
        }
      }
    }
  }
}
