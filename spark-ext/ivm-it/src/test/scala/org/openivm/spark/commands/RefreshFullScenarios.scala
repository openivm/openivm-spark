package org.openivm.spark.commands

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.types.StructType
import org.openivm.spark.common.{ChangeFeedMode, FeatureGate, MvCatalog, MvMetadata, RefreshPolicy}
import org.openivm.spark.parity.base.{IvmParityMode, IvmParitySpecBase}
import org.openivm.spark.testkit.TestPools

import java.util.concurrent.atomic.{AtomicInteger, AtomicReference}
import java.util.concurrent.{CountDownLatch, TimeUnit}
import scala.collection.mutable.ArrayBuffer
import scala.concurrent.duration._
import scala.concurrent.{Await, ExecutionContext, Future}

/** REFRESH MATERIALIZED VIEW ... FULL recomputes a view once under the policy it registers (#451). No step of it
  * registers FULL or drops the incremental columns of the view's table, one that fails or is interrupted leaves the
  * view as it was, and another session's ALTER of the view waits until it ends.
  */
abstract class RefreshFullScenarios extends IvmParitySpecBase("refresh-full") {
  self: IvmParityMode =>

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    FeatureGate.StatePathKey             -> s"$warehouseDir/state"
  )

  private val hash   = "0123456789abcdef0123456789abcdef"
  private val budget = 120.seconds

  private def ident(view: String)   = spark.sessionState.sqlParser.parseTableIdentifier(view)
  private def meta(view: String)    = MvCatalog.lookup(spark, ident(view)).get
  private def backing(view: String) = DeltaLog.forTable(spark, new Path(meta(view).location)).update()
  private def rows(view: String)    = spark.table(view).collect().map(_.toString).sorted.toList

  private def ddl(view: String, policy: String, query: String): Unit =
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
        s"REFRESH POLICY $policy AS $query"
    )

  private def refresh(view: String): String =
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head().getAs[String]("outcome")

  /** Runs `body` with a hook where each recompute captures its sources. The hook records the policy `view`
    * registers there and the schema of its table, then runs `inject` with the recompute's number.
    */
  private def recomputes[A](view: String)(inject: Int => Unit)(
      body: => A
  ): (List[(RefreshPolicy, StructType)], Either[Exception, A]) = {
    val seen  = ArrayBuffer.empty[(RefreshPolicy, StructType)]
    val calls = new AtomicInteger
    val result =
      try
        Right(CommandConcurrencyInjection.withBeforeRefreshCapture {
          seen.synchronized(seen += meta(view).refreshPolicy -> backing(view).schema)
          inject(calls.incrementAndGet())
        }(body))
      catch { case error: Exception => Left(error) }
      // An interrupt the hook injects is this test's own.
      finally { Thread.interrupted(); () }
    seen.synchronized(seen.toList) -> result
  }

  /** Starts `body` and returns once it waits for `view`'s lock. */
  private def queued[A](view: String)(body: => A)(implicit ec: ExecutionContext): Future[A] = {
    val worker   = new AtomicReference[Thread]()
    val finished = new CountDownLatch(1)
    val task = Future {
      worker.set(Thread.currentThread())
      try body
      finally finished.countDown()
    }
    def waiting  = Option(worker.get()).exists(RefreshMutex.hasQueuedThread(s"default.$view", _))
    val deadline = budget.fromNow
    while (!waiting && !finished.await(10, TimeUnit.MILLISECONDS) && deadline.hasTimeLeft()) ()
    withClue(s"not queued on $view: ${task.value}") { waiting shouldBe true }
    task
  }

  it("recomputes a STRICT view once and keeps STRICT, also one an earlier build admitted that ALTER now refuses") {
    sql("CREATE TABLE rfa_snaps (id STRING, dt DATE, t TIMESTAMP, a STRING) USING DELTA")
    sql(
      """INSERT INTO rfa_snaps VALUES
        | ('i1', DATE'2026-12-20', TIMESTAMP'2026-12-20 01:00:00', 'x1'),
        | ('i1', DATE'2026-12-20', TIMESTAMP'2026-12-20 03:00:00', 'x2'),
        | ('i2', DATE'2026-12-20', TIMESTAMP'2026-12-20 02:00:00', 'y1'),
        | ('i1', DATE'2026-12-19', TIMESTAMP'2026-12-19 05:00:00', 'z1')""".stripMargin
    )
    val query =
      """WITH r AS (SELECT id, dt, t, a, MAX(t) OVER (PARTITION BY id) AS mt FROM rfa_snaps
        |WHERE dt = (SELECT MAX(dt) FROM rfa_snaps))
        |SELECT id, dt, t, a FROM r WHERE t = mt""".stripMargin
    ddl("rfa_latest", "AUTO", query)
    val strict = "ALTER MATERIALIZED VIEW rfa_latest SET REFRESH POLICY INCREMENTAL STRICT"
    if (changeFeedMode == ChangeFeedMode.Cdf) {
      // CDF refuses INCREMENTAL STRICT on this shape at CREATE and ALTER (#458), and an earlier build admitted it.
      intercept[AnalysisException](sql(strict))
      val admitted = meta("rfa_latest")
      MvCatalog.upsert(
        spark,
        admitted.copy(properties =
          admitted.properties ++ MvMetadata.refreshPolicyProperties(RefreshPolicy.IncrementalStrict)
        )
      )
    } else sql(strict)
    val layout = backing("rfa_latest").schema
    sql("INSERT INTO rfa_snaps VALUES ('i2', DATE'2026-12-20', TIMESTAMP'2026-12-20 04:00:00', 'y2')")

    val (seen, result) = recomputes("rfa_latest")(_ => ())(sql("REFRESH MATERIALIZED VIEW rfa_latest FULL"))
    result match {
      case Left(error) => throw error
      case Right(_)    =>
    }
    seen shouldBe List(RefreshPolicy.IncrementalStrict -> layout)
    meta("rfa_latest").refreshPolicy shouldBe RefreshPolicy.IncrementalStrict
    backing("rfa_latest").schema shouldBe layout
    assertMvCorrect("rfa_latest", query)
  }

  it("leaves the view as it was when any step of a REFRESH ... FULL fails or is interrupted") {
    sql("CREATE TABLE rfa_src (id INT, g STRING, v DECIMAL(18,2)) USING DELTA")
    sql("INSERT INTO rfa_src VALUES (1, 'a', 1.50), (2, 'a', 2.25), (3, 'b', 4.00)")
    val query = "SELECT g, COUNT(*) AS n, SUM(v) AS s FROM rfa_src GROUP BY g"
    ddl("rfa_sum", "INCREMENTAL STRICT", query)
    val layout = backing("rfa_sum").schema
    val faults = Seq[(Int, () => Exception)](
      1 -> (() => new IllegalStateException("injected failure")),
      1 -> (() => new InterruptedException("injected interrupt")),
      2 -> (() => new IllegalStateException("injected failure"))
    )
    faults.zipWithIndex.foreach { case ((step, fault), i) =>
      sql(s"INSERT INTO rfa_src VALUES (${10 + i}, 'a', ${i + 1}.25)")
      val before = (meta("rfa_sum").lastVersion, backing("rfa_sum").version, rows("rfa_sum"))
      val (seen, result) =
        recomputes("rfa_sum")(n => if (n == step) throw fault())(sql("REFRESH MATERIALIZED VIEW rfa_sum FULL"))
      withClue(s"fault ${i + 1} at recompute $step, $result: ") {
        seen.foreach(_ shouldBe (RefreshPolicy.IncrementalStrict -> layout))
        meta("rfa_sum").refreshPolicy shouldBe RefreshPolicy.IncrementalStrict
        backing("rfa_sum").schema shouldBe layout
        result match {
          case Left(_) =>
            (meta("rfa_sum").lastVersion, backing("rfa_sum").version, rows("rfa_sum")) shouldBe before
            refresh("rfa_sum") shouldBe "incremental_executed"
          case Right(_) => seen.size should be < step
        }
        assertMvCorrect("rfa_sum", query)
      }
    }
  }

  it("makes another session's ALTER wait until a REFRESH ... FULL ends, and never shows it FULL") {
    sql("CREATE TABLE rfa_cnt_src (id INT, g STRING) USING DELTA")
    sql("INSERT INTO rfa_cnt_src VALUES (1, 'a'), (2, 'a'), (3, 'b')")
    val query = "SELECT g, COUNT(*) AS n FROM rfa_cnt_src GROUP BY g"
    ddl("rfa_cnt", "INCREMENTAL STRICT", query)
    val layout = backing("rfa_cnt").schema
    sql("INSERT INTO rfa_cnt_src VALUES (4, 'b')")
    val session = spark.newSession()
    val alter   = new AtomicReference[Future[Unit]]()
    val (seen, result) = TestPools.withPool(1) { implicit ec =>
      val ran = recomputes("rfa_cnt") { _ =>
        if (alter.get() == null)
          alter.set(queued("rfa_cnt") {
            session.sql("ALTER MATERIALIZED VIEW rfa_cnt SET REFRESH POLICY AUTO").collect()
            ()
          })
      }(sql("REFRESH MATERIALIZED VIEW rfa_cnt FULL"))
      Await.result(alter.get(), budget)
      ran
    }
    result match {
      case Left(error) => throw error
      case Right(_)    =>
    }
    seen shouldBe List(RefreshPolicy.IncrementalStrict -> layout)
    meta("rfa_cnt").refreshPolicy shouldBe RefreshPolicy.Auto
    backing("rfa_cnt").schema shouldBe layout
    assertMvCorrect("rfa_cnt", query)
  }

  it("recomputes once with nothing pending under every policy, after which an ordinary refresh skips again") {
    sql("CREATE TABLE rfa_idle_src (k INT, v INT) USING DELTA")
    sql("INSERT INTO rfa_idle_src VALUES (1, 4), (1, 7), (2, 9)")
    val query = "SELECT k, SUM(v) AS total FROM rfa_idle_src GROUP BY k"
    Seq(RefreshPolicy.Auto, RefreshPolicy.Incremental, RefreshPolicy.IncrementalStrict, RefreshPolicy.Full).foreach {
      policy =>
        val view = s"rfa_idle_${policy.sql.toLowerCase(java.util.Locale.ROOT).replace(' ', '_')}"
        withClue(s"$view: ") {
          ddl(view, policy.sql, query)
          refresh(view) shouldBe "no_pending_deltas"
          val (version, layout) = (backing(view).version, backing(view).schema)
          val (seen, result)    = recomputes(view)(_ => ())(sql(s"REFRESH MATERIALIZED VIEW $view FULL"))
          result match {
            case Left(error) => throw error
            case Right(_)    =>
          }
          seen shouldBe List(policy -> layout)
          // Under CDF a recompute commits only rows that differ, and here none does.
          backing(view).version shouldBe version + (if (changeFeedMode == ChangeFeedMode.Cdf) 0 else 1)
          meta(view).refreshPolicy shouldBe policy
          assertMvCorrect(view, query)
          val after = (meta(view), backing(view).version)
          refresh(view) shouldBe "no_pending_deltas"
          (meta(view), backing(view).version) shouldBe after
        }
    }
  }
}
