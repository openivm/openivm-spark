package org.openivm.spark.commands

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{FeatureGate, StatementSnapshots}

import java.io.{File, IOException}
import java.util.concurrent.{ConcurrentHashMap, ConcurrentLinkedQueue, CountDownLatch, TimeUnit}

import scala.jdk.CollectionConverters._

/** A refresh with the lookup cache decides, writes and refuses what one without it does. */
class LookupCacheSpec extends LookupCacheTwins("lookup-cache") {

  it("follows its inputs through every kind of change") {
    same("writes")(p => Seq.fill(3) { change(p); refresh(p) } :+ refresh(p)).last shouldBe "no_pending_deltas"
    same("replaced") { p =>
      change(p)
      val first = refresh(p)
      sql(s"CREATE OR REPLACE TABLE ${p}_dim USING DELTA AS SELECT id AS k, id * 3 AS v FROM range(5)")
      Seq(first, refresh(p), { change(p); refresh(p) })
    }
    for ((name, other) <- Seq[(String, String => Unit)]("again" -> again _, "moved" -> moved _)) same(name) { p =>
      change(p)
      Seq(refresh(p), { other(p); refresh(p) }, { change(p); refresh(p) })
    }
    same("restored") { p =>
      change(p)
      val first = refresh(p)
      change(p)
      sql(s"RESTORE TABLE ${p}_dim TO VERSION AS OF 1")
      Seq(first, refresh(p), { change(p); refresh(p) })
    }
    same("columns") { p =>
      sql(s"ALTER TABLE ${p}_fact ADD COLUMNS (note STRING)")
      sql(s"INSERT INTO ${p}_fact VALUES (100, 1, 5, 'x')")
      Seq(refresh(p), refresh(p))
    }
  }

  it("follows an input whose old commits or files are gone") {
    same("cleaned") { p =>
      sql(s"ALTER TABLE ${p}_fact SET TBLPROPERTIES ('delta.checkpointInterval' = '2')")
      change(p)
      val first = refresh(p)
      (1 to 5).foreach(_ => change(p))
      val log    = new File(warehouseDir, s"${p}_fact/_delta_log")
      val files  = log.listFiles().toSeq
      val newest = files.map(_.getName).filter(_.contains(".checkpoint.")).map(_.take(20)).max
      files.filter(f => f.getName.endsWith(".json") && f.getName.take(20) < newest).foreach(_.delete())
      Seq(first, refresh(p), { change(p); refresh(p) })
    }
    same("vacuumed") { p =>
      change(p)
      val first = refresh(p)
      change(p)
      sql(s"DELETE FROM ${p}_fact WHERE id < 3")
      sql(s"OPTIMIZE ${p}_fact")
      sql(s"VACUUM ${p}_fact RETAIN 0 HOURS")
      Seq(first, refresh(p), { change(p); refresh(p) })
    }
  }

  it("publishes what a refresh without it publishes") {
    same("published", setUp = createPublished) { p =>
      change(p)
      Seq(
        refresh(p),
        refresh(p),
        { repeatRow(s"${p}_out"); change(p); refresh(p) },
        { change(p); refresh(p) }
      )
    }
    // The CREATE stopped after its first publication, before it recorded that.
    def stopped(p: String): Unit = {
      import CommandConcurrencyInjection._
      intercept[SimulatedCrash](
        withPublicationPoint(committed => if (committed) throw new SimulatedCrash("publication"))(createPublished(p))
      )
      ()
    }
    same("unrecorded", setUp = stopped)(p => Seq(refresh(p), { change(p); refresh(p) }, refresh(p)))
  }

  it("asks for the user's rights to its inputs in every refresh") {
    for (table <- Seq("fact", "dim")) same(s"rights_$table") { p =>
      change(p)
      val first = refresh(p)
      change(p)
      def denied = LookupCacheTwins.withoutRights(s"${p}_$table")(refresh(p))
      Seq(first, denied, refresh(p))
    }.apply(1) should startWith("SecurityException")
  }

  it("keeps nothing between refreshes of a storage without ETags") {
    LookupCacheTwins.withoutTags {
      same("untagged") { p =>
        change(p)
        Seq(refresh(p), { again(p); refresh(p) }, { change(p); refresh(p) })
      }
    }
  }

  it("takes the files of a table from its commits only where the log lists each of them") {
    sql("CREATE TABLE lc_late USING DELTA AS SELECT 1L AS id")
    sql("INSERT OVERWRITE lc_late SELECT 2L AS id")
    val snapshot = DeltaLog.forTable(spark, new Path(warehouseDir, "lc_late")).update()
    spark.conf.set(FeatureGate.LookupCacheEnabledKey, "true")
    try {
      // Delta 3.2 records no checksum to compare the files with.
      val expected = snapshot.checksumOpt.map(_ => snapshot.allFiles.collect().map(_.path).toSeq)
      def files    = LockedDeltaScan.committedFiles(snapshot, spark.sessionState.conf, whole = true).map(_.map(_.path))
      StatementSnapshots.refreshing(uses = true)(files) shouldBe expected
      StatementSnapshots.refreshing(uses = true)(LookupCacheTwins.withLateListings(files)) shouldBe expected
    } finally spark.conf.unset(FeatureGate.LookupCacheEnabledKey)
  }

  it("opens the logs of its inputs, and reads their catalog entries, at the same time") {
    // Each of the first two to arrive waits for the other.
    final class Meeting {
      private val arrived = ConcurrentHashMap.newKeySet[String]()
      private val both    = new CountDownLatch(2)
      @volatile var met   = false
      def arrive(name: String): Unit = if (both.getCount > 0 && arrived.add(name)) {
        both.countDown()
        if (both.await(10, TimeUnit.SECONDS)) met = true
      }
    }
    val p = "lc_together"
    create(p)
    change(p)
    DeltaLog.clearCache()
    val (logs, entries) = (new Meeting, new Meeting)
    spark.conf.set(FeatureGate.LookupCacheEnabledKey, "true")
    FabricLakehouseCatalog.missWhile(
      spark,
      "default",
      Some { stack =>
        if (stack.exists(_.getMethodName.contains("registrations"))) entries.arrive(Thread.currentThread().getName)
        false
      }
    )
    try
      LookupCacheTwins.seeing { path =>
        if (path.getName == "_delta_log" && Seq(s"${p}_fact", s"${p}_dim").contains(path.getParent.getName))
          logs.arrive(path.getParent.getName)
      }(refresh(p)) shouldBe "incremental_executed"
    finally {
      FabricLakehouseCatalog.missWhile(spark, "default", None)
      spark.conf.unset(FeatureGate.LookupCacheEnabledKey)
    }
    logs.met shouldBe true
    entries.met shouldBe true
    assertMvCorrect(s"${p}_view", query(p))
  }

  it("looks again only at the tables a query names, and finds what changed behind a view it names") {
    Seq("a", "b").foreach(t => sql(s"CREATE TABLE lc_named_$t USING DELTA AS SELECT 1L AS id"))
    sql("CREATE VIEW lc_named_v AS SELECT id FROM lc_named_a")
    spark.conf.set(FeatureGate.LookupCacheEnabledKey, "true")
    try
      StatementSnapshots.refreshing(uses = true) {
        StatementSnapshots.admit()
        def columns(table: String) =
          StatementSnapshots.analysis(spark, s"SELECT * FROM lc_named_$table").output.map(_.name)
        Seq("a", "b").foreach(columns(_) shouldBe Seq("id"))
        val listed = ConcurrentHashMap.newKeySet[String]()
        LookupCacheTwins.seeing(path => if (path.getName == "_delta_log") listed.add(path.getParent.getName)) {
          columns("b")
        }
        listed.asScala shouldBe Set("lc_named_b")
        StatementSnapshots.outside {
          sql("CREATE OR REPLACE TABLE lc_named_a (id LONG, later INT) USING DELTA")
          sql("CREATE OR REPLACE VIEW lc_named_v AS SELECT * FROM lc_named_a")
        }
        columns("v") shouldBe Seq("id", "later")
        columns("a") shouldBe Seq("id", "later")
      }
    finally spark.conf.unset(FeatureGate.LookupCacheEnabledKey)
  }

  it("reads a commit once for every view over its table, and again where a look ahead failed") {
    spark.conf.set(FeatureGate.LookupCacheEnabledKey, "true")
    try {
      val p = "lc_shared"
      create(p)
      sql(s"CREATE MATERIALIZED VIEW ${p}_second REFRESH POLICY INCREMENTAL STRICT AS ${query(p)}")
      // The commits of the fact table that OpenIVM itself reads, not those Delta replays into a snapshot.
      def commits(view: String): Seq[String] = {
        val read = new ConcurrentLinkedQueue[String]()
        LookupCacheTwins.seeing { path =>
          if (
            path.toString.contains(s"/${p}_fact/_delta_log/") && path.getName.matches("[0-9]{20}\\.json") &&
            Thread
              .currentThread()
              .getStackTrace
              .exists(_.getClassName.startsWith("org.openivm.spark.common.DeltaCommits"))
          ) read.add(path.getName)
          ()
        }(sql(s"REFRESH MATERIALIZED VIEW $view"))
        read.asScala.toSeq
      }
      (1 to 6).foreach(_ => change(p))
      val first = commits(s"${p}_view")
      first.distinct.size should be >= 6
      first.diff(first.distinct) shouldBe empty
      commits(s"${p}_second").intersect(first) shouldBe empty

      change(p)
      LookupCacheTwins.seeing { _ =>
        if (Thread.currentThread().getName.startsWith("openivm-lookup")) throw new IOException("injected")
      }(Seq("view", "second").foreach(view => sql(s"REFRESH MATERIALIZED VIEW ${p}_$view")))
      Seq("view", "second").foreach(view => assertMvCorrect(s"${p}_$view", query(p)))
    } finally spark.conf.unset(FeatureGate.LookupCacheEnabledKey)
  }
}
