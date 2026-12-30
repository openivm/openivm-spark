package org.openivm.spark.commands

import java.io.{File, OutputStream, PrintStream}
import java.util.concurrent.{Callable, CountDownLatch, FutureTask, TimeUnit}

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{
  ChangeWatermark,
  FeatureGate,
  MvCatalog,
  RefreshPolicy,
  RefreshTypeCode,
  RewriteLineage
}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class HiddenMvParentRefreshSpec extends IvmParitySpecBase("hidden-mv-parent-refresh") with CdfMode {
  override protected def extraSparkConf: Map[String, String] =
    super.extraSparkConf + (FeatureGate.ProfileRefreshKey -> "true")

  it("publishes child maintenance and the clock layer through normal parent REFRESH at one input cut") {
    sql(
      "CREATE TABLE hmpr_source (id INT, amount BIGINT) USING DELTA " +
        "TBLPROPERTIES ('delta.enableChangeDataFeed'='true')"
    )
    sql("INSERT INTO hmpr_source VALUES (1, 10), (1, 20), (2, 5)")
    val coreSql = "SELECT id, SUM(amount) AS total FROM hmpr_source GROUP BY id"
    val body = s"WITH core AS ($coreSql) SELECT id, total, current_timestamp() AS tick FROM core " +
      "WHERE total > dayofmonth(current_date())"
    val parent = TableIdentifier("hmpr_parent", Some("default"))
    val child  = TableIdentifier("hmpr_child", Some("default"))
    val pair = ReservedCreate.reserveDiscoverablePair(
      spark,
      body,
      MvCommandHelper.mvLocation(spark, parent),
      new File(warehouseDir, "hmpr-private").toURI.toString
    )
    var operationNumber = 0

    def publish(micros: Long, concurrent: Boolean = false)(afterCapture: => Unit): Unit = {
      val plan = spark.sql(body).queryExecution.analyzed
      val childVersion = MvCatalog.lookupStored(spark, child).fold(-1L) { meta =>
        val log  = DeltaLog.forTable(spark, new Path(pair.child.path))
        val head = log.update()
        require(DeltaInputRefresh.provesMaintenance(log, meta.lastVersion, head))
        head.version
      }
      val split = (if (childVersion < 0L) HiddenMvDefinition.admit(spark, child, body, plan, Nil)
                   else ClockFreeCore.split(spark, body, plan)).get
      val (names, schemas, _, _) = MvCommandHelper.collectSourceSchemas(plan)
      val cut                    = CdfCreateSnapshots.capture(spark, names, schemas, Nil, plan)
      val parentVersion          = DeltaLog.forTable(spark, new Path(pair.parent.path)).update().version
      val operation              = RewriteLineage.sha256Utf8(s"${pair.token}:$operationNumber")
      operationNumber += 1
      val input = ReservedCreate.PairInput(
        operation,
        parentVersion,
        childVersion,
        cut.properties(CdfCreateSnapshots.Property),
        cut.sources.map(s => s.name -> s.schema.json).toMap,
        micros
      )
      ReservedCreate.recordInput(spark, pair, input)
      val staleOperation = RewriteLineage.sha256Utf8(operation + ":stale")
      if (concurrent) ReservedCreate.recordInput(spark, pair, input.copy(operation = staleOperation))
      afterCapture
      val target = HiddenMvTarget.Target(parent, child, pair, inputOperation = Some(operation))
      def execute(entered: () => Unit): Unit = HiddenMvTarget.withOwner(spark, target, micros) {
        entered()
        val consumed = HiddenMvTarget(spark, target) {
          if (childVersion < 0L)
            CreateMaterializedViewCommand(
              child,
              spark.sessionState.sqlParser.parseQuery(coreSql),
              target.properties,
              ifNotExists = true,
              Some("delta"),
              coreSql,
              refreshPolicy = RefreshPolicy.IncrementalStrict,
              inputDefaults = false
            ).run(spark)
          else RefreshMaterializedViewCommand(child).run(spark)
          HiddenMvTarget.consumption(spark, child, micros)
        }
        if (parentVersion < 0L)
          HiddenMvParent.publishCreate(spark, parent, body, split, consumed) {
            CreateMaterializedViewCommand(
              parent,
              spark.sessionState.sqlParser.parseQuery(body),
              Map.empty,
              ifNotExists = true,
              Some("delta"),
              body,
              refreshPolicy = RefreshPolicy.IncrementalStrict,
              inputDefaults = false
            ).run(spark)
          }
        else
          HiddenMvParent.publishRefresh(spark, parent, body, split, consumed) {
            RefreshMaterializedViewCommand(parent).run(spark)
          }
        val meta        = MvCatalog.lookupStored(spark, parent).get
        val core        = MvCatalog.lookupStored(spark, child).get
        val expectedCut = cut.versions.map { case (source, version) => source -> ChangeWatermark.DeltaVersion(version) }
        assert(meta.changeWatermarks == expectedCut)
        assert(core.changeWatermarks == expectedCut)
        assert(meta.refreshPolicy == RefreshPolicy.IncrementalStrict)
        assert(meta.refreshType != RefreshTypeCode.FullRefresh)
        assert(core.refreshType != RefreshTypeCode.FullRefresh)
        assert(meta.properties(ReservedCreate.ConsumedKey) == consumed)
        val head = DeltaLog.forTable(spark, new Path(pair.parent.path)).update()
        assert(head.metadata.configuration(ReservedCreate.ConsumedKey) == consumed)
        assert(head.version == meta.lastVersion)
        assert(head.version == parentVersion + 1L)
        val actual   = spark.table(parent.unquotedString)
        val expected = cut.initialRows(spark, ClockWindow.freeze(spark, plan, micros).get)
        assert(actual.exceptAll(expected).count() == 0L)
        assert(expected.exceptAll(actual).count() == 0L)
      }
      if (!concurrent) execute(() => ())
      else {
        val firstEntered  = new CountDownLatch(1)
        val releaseFirst  = new CountDownLatch(1)
        val secondEntered = new CountDownLatch(1)
        val first = new FutureTask[Unit](new Callable[Unit] {
          def call(): Unit = execute(() => {
            firstEntered.countDown()
            require(releaseFirst.await(30, TimeUnit.SECONDS), "First owner was not released")
          })
        })
        val second = new FutureTask[Unit](new Callable[Unit] {
          def call(): Unit = execute(() => secondEntered.countDown())
        })
        val firstThread  = new Thread(first, "hidden-pair-first")
        val secondThread = new Thread(second, "hidden-pair-second")
        try {
          firstThread.start()
          assert(firstEntered.await(30, TimeUnit.SECONDS))
          secondThread.start()
          val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10)
          while (
            !RefreshMutex.hasQueuedThread(MvCommandHelper.metaName(parent), secondThread) &&
            secondEntered.getCount != 0L && System.nanoTime() < deadline
          ) Thread.sleep(10L)
          assert(RefreshMutex.hasQueuedThread(MvCommandHelper.metaName(parent), secondThread))
          assert(secondEntered.getCount == 1L)
          releaseFirst.countDown()
          first.get(180, TimeUnit.SECONDS)
          second.get(180, TimeUnit.SECONDS)
        } finally {
          releaseFirst.countDown()
          first.cancel(true)
          second.cancel(true)
          firstThread.join(30000L)
          secondThread.join(30000L)
        }
        intercept[IllegalArgumentException] {
          HiddenMvTarget.withOwner(spark, target.copy(inputOperation = Some(staleOperation)), micros) {
            fail("Stale pair operation reached its child")
          }
        }
      }
    }

    publish(1700000000000000L) {
      sql("INSERT INTO hmpr_source VALUES (1, 7), (3, 99)")
    }
    val created = sql("VERIFY MATERIALIZED VIEW hmpr_parent").head()
    assert(created.getAs[String]("status") == "PASS", created.toString)
    sql("UPDATE hmpr_source SET amount = 50 WHERE id = 2")
    publish(1700086400000000L) {
      sql("DELETE FROM hmpr_source WHERE id = 1")
    }
    val latest = sql("VERIFY MATERIALIZED VIEW hmpr_parent").head()
    assert(latest.getAs[String]("status") == "PASS", latest.toString)
    assert(latest.getAs[Long]("target_version") > created.getAs[Long]("target_version"))
    val firstId    = created.getAs[String]("refresh_id")
    val historical = sql(s"VERIFY MATERIALIZED VIEW hmpr_parent AT REFRESH '$firstId'").head()
    assert(historical == created, historical.toString)
    intercept[IllegalArgumentException](HiddenMvTarget.requireAccess(spark, child))
    publish(1700172800000000L)(())
    Seq("hmpr_source", s"delta.`${pair.child.path}`", s"delta.`${pair.parent.path}`").foreach { table =>
      sql(s"OPTIMIZE $table")
      Console.withOut(new PrintStream(OutputStream.nullOutputStream())) {
        sql(s"VACUUM $table RETAIN 168 HOURS")
      }
    }
    publish(1700259200000000L)(())
    publish(1700345600000000L, concurrent = true)(())
    assert(!spark.catalog.tableExists(child.unquotedString))
    intercept[IllegalArgumentException](RefreshMaterializedViewCommand(parent).run(spark))
  }
}
