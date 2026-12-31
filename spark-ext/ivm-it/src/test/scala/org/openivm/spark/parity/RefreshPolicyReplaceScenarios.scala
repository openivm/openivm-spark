package org.openivm.spark.parity

import java.util.concurrent.{CountDownLatch, TimeUnit}

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.commands.{
  CommandConcurrencyInjection,
  MaterializedViewReplacement,
  RefreshMutex,
  SimulatedReplaceCrash
}
import org.openivm.spark.common.{ChangeFeedMode, FeatureGate, MvCatalog, MvMetadata, RefreshPolicy, RefreshTypeCode}
import org.openivm.spark.parity.base.{IvmParityMode, IvmParitySpecBase}

import scala.concurrent.{Await, Promise}
import scala.concurrent.duration.DurationInt
import scala.util.Try

abstract class RefreshPolicyReplaceScenarios extends IvmParitySpecBase("refresh-policy-replace") {
  self: IvmParityMode =>
  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")

  private val journal          = MaterializedViewReplacement.JournalKey
  private def id(name: String) = spark.sessionState.sqlParser.parseTableIdentifier(name)
  private def metadata(name: String): MvMetadata =
    MvCatalog.lookup(spark, id(name)).getOrElse(fail(s"Missing MV $name"))

  private def table(name: String, rows: String): Unit = {
    sql(s"CREATE TABLE $name (k INT, v INT, tag STRING) USING DELTA")
    sql(s"INSERT INTO $name VALUES $rows")
  }

  private def replace(name: String, clauses: String, body: String): Unit =
    sql(s"CREATE OR REPLACE MATERIALIZED VIEW $name $clauses AS $body").collect()

  private def identity(name: String): (String, String) = {
    val meta = metadata(name)
    meta.location -> meta.properties(MvMetadata.TargetDeltaTableIdKey)
  }

  private def causes(failure: Throwable): List[Throwable] =
    Iterator.iterate(failure)(_.getCause).takeWhile(_ != null).toList

  private def exists(location: String): Boolean = {
    val path = new Path(location)
    path.getFileSystem(spark.sessionState.newHadoopConf()).exists(path)
  }

  /** Replacement data left next to the live view's data. */
  private def orphans(name: String): Seq[String] = {
    val live = new Path(metadata(name).location)
    live
      .getFileSystem(spark.sessionState.newHadoopConf())
      .listStatus(live.getParent)
      .map(_.getPath.getName)
      .filter(file => file.startsWith(id(name).table + "__") && file.contains("__ivm_r") && file != live.getName)
      .toSeq
  }

  private def start(result: Promise[Unit])(body: => Unit): Thread = {
    val thread = new Thread(() => { result.complete(Try(body)); () })
    thread.setDaemon(true)
    thread.start()
    thread
  }

  /** Whether `thread` waits for a command lock. */
  private def parked(thread: Thread): Boolean =
    thread.getState == Thread.State.WAITING &&
      thread.getStackTrace
        .find(_.getClassName.startsWith("org.openivm"))
        .exists(_.getClassName.contains("RefreshMutex"))

  private def awaitParked(thread: Thread): Unit = {
    val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(120)
    while (!parked(thread) && System.nanoTime() < deadline) Thread.sleep(50)
    parked(thread) shouldBe true
  }

  it("creates an absent view exactly like CREATE") {
    val source = s"rpr_${modeLabel}_absent_src"
    val view   = s"rpr_${modeLabel}_absent"
    val twin   = s"rpr_${modeLabel}_absent_twin"
    val body   = s"SELECT k, SUM(v) AS total FROM $source GROUP BY k"
    table(source, "(1, 4, 'a'), (1, 7, 'b'), (2, 9, 'a')")
    replace(view, "REFRESH POLICY INCREMENTAL", body)
    sql(s"CREATE MATERIALIZED VIEW $twin REFRESH POLICY INCREMENTAL AS $body").collect()
    val (created, plain) = (metadata(view), metadata(twin))
    created.refreshPolicy shouldBe RefreshPolicy.Incremental
    created.refreshType shouldBe RefreshTypeCode.AggregateGroup
    created.location shouldBe plain.location.replace(twin, view)
    created.properties.keySet shouldBe plain.properties.keySet
    sql(s"INSERT INTO $source VALUES (3, 5, 'c')")
    sql(s"UPDATE $source SET v = v + 1 WHERE k = 1")
    refreshMv(view)
    assertMvCorrect(view, body)
  }

  it("moves FULL, INCREMENTAL, FULL, then an omitted policy to AUTO in place on the same Delta table") {
    val source = s"rpr_${modeLabel}_policy_src"
    val view   = s"rpr_${modeLabel}_policy"
    val body   = s"SELECT k, SUM(v) AS total FROM $source GROUP BY k"
    table(source, "(1, 4, 'a'), (1, 7, 'b'), (2, 9, 'a')")
    sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY FULL AS $body").collect()
    val original = identity(view)
    val steps = Seq(
      "REFRESH POLICY INCREMENTAL" -> RefreshPolicy.Incremental,
      "REFRESH POLICY FULL"        -> RefreshPolicy.Full,
      ""                           -> RefreshPolicy.Auto
    )
    for (((clause, policy), step) <- steps.zipWithIndex) {
      sql(s"INSERT INTO $source VALUES (${step + 3}, 5, 'c')")
      replace(view, clause, body)
      identity(view) shouldBe original
      metadata(view).refreshPolicy shouldBe policy
      metadata(view).refreshType shouldBe
        (if (policy == RefreshPolicy.Full) RefreshTypeCode.FullRefresh else RefreshTypeCode.AggregateGroup)
      sql(s"UPDATE $source SET v = v + 1 WHERE k = 1")
      refreshMv(view)
      assertMvCorrect(view, body)
    }
  }

  it("treats a restated definition with the same policy as a no-op") {
    val source = s"rpr_${modeLabel}_noop_src"
    val view   = s"rpr_${modeLabel}_noop"
    val body   = s"SELECT k, SUM(v) AS total FROM $source GROUP BY k"
    table(source, "(1, 4, 'a'), (2, 9, 'a')")
    sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY FULL AS $body").collect()
    def unchanged(clauses: String*): Unit = {
      val before  = metadata(view)
      val version = mvDataVersion(view)
      for (clause <- clauses) {
        replace(view, clause, body)
        metadata(view) shouldBe before
        mvDataVersion(view) shouldBe version
      }
    }
    unchanged("REFRESH POLICY FULL")
    replace(view, "", body)
    unchanged("", "REFRESH POLICY AUTO")
    sql(s"INSERT INTO $source VALUES (3, 5, 'c')")
    refreshMv(view)
    assertMvCorrect(view, body)
  }

  it("keeps whitespace and comments between tokens in place but redefines on changed tokens") {
    val source = s"rpr_${modeLabel}_tokens_src"
    val view   = s"rpr_${modeLabel}_tokens"
    table(source, "(1, 4, 'a b'), (1, 7, 'a  b'), (2, 9, 'a b'), (3, 2, 'a  b')")
    def body(filter: String) = s"SELECT k, SUM(v) AS total FROM $source WHERE $filter GROUP BY k"
    sql(s"CREATE MATERIALIZED VIEW $view AS ${body("tag = 'a b' -- keep\n AND k > 1")}").collect()
    val original = metadata(view)
    replace(
      view,
      "",
      s"SELECT  k ,\n SUM( v ) AS total /* same */ FROM $source\n WHERE tag = 'a b'\n -- x\n AND k > 1 GROUP BY k"
    )
    metadata(view) shouldBe original
    // A comment that swallows code, then whitespace inside a string literal.
    for (changed <- Seq(body("tag = 'a b' -- keep AND k > 1\n"), body("tag = 'a  b' -- keep AND k > 1\n"))) {
      val location = metadata(view).location
      replace(view, "", changed)
      metadata(view).location should not be location
      assertMvCorrect(view, changed)
    }
  }

  it("redefines a changed query at fresh paths and retires the old data") {
    val source = s"rpr_${modeLabel}_redefine_src"
    val view   = s"rpr_${modeLabel}_redefine"
    val having = s"SELECT k, SUM(v) AS total FROM $source GROUP BY k HAVING SUM(v) > 5"
    val counts = s"SELECT k, COUNT(*) AS n, SUM(v) AS total FROM $source GROUP BY k"
    table(source, "(1, 4, 'a'), (1, 7, 'b'), (2, 3, 'a')")
    sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL AS $having").collect()
    for (next <- Seq(counts, having)) {
      val old = metadata(view)
      sql(s"INSERT INTO $source VALUES (3, 8, 'c')")
      replace(view, "REFRESH POLICY INCREMENTAL", next)
      val meta = metadata(view)
      meta.location should not be old.location
      meta.properties.keySet should not contain journal
      exists(old.location) shouldBe false
      orphans(view) shouldBe empty
      assertMvCorrect(view, next)
      refreshMv(view)
      assertMvCorrect(view, next)
      sql(s"UPDATE $source SET v = v + 1 WHERE k = 1")
      sql(s"DELETE FROM $source WHERE k = 2")
      refreshMv(view)
      assertMvCorrect(view, next)
    }
  }

  it("redefines a view whose properties or partitioning change") {
    val source = s"rpr_${modeLabel}_layout_src"
    val view   = s"rpr_${modeLabel}_layout"
    val body   = s"SELECT k, v FROM $source WHERE v > 0"
    table(source, "(1, 4, 'a'), (2, 9, 'b')")
    sql(s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('team' = 'a') AS $body").collect()
    val changes = Seq(
      "TBLPROPERTIES ('team' = 'b')"                    -> Seq.empty[String],
      "TBLPROPERTIES ('team' = 'b') PARTITIONED BY (k)" -> Seq("k")
    )
    for (((clauses, partitions), step) <- changes.zipWithIndex) {
      val old = metadata(view).location
      replace(view, clauses, body)
      val meta = metadata(view)
      meta.location should not be old
      meta.properties.get("team") shouldBe Some("b")
      DeltaLog.forTable(spark, new Path(meta.location)).update().metadata.partitionColumns shouldBe partitions
      sql(s"INSERT INTO $source VALUES (${step + 3}, ${step + 5}, 'c')")
      refreshMv(view)
      assertMvCorrect(view, body)
    }
    val same = metadata(view)
    replace(view, changes.last._1, body)
    metadata(view) shouldBe same
  }

  it("changes policy in place and redefines a direct publisher only for verified CDF readers") {
    val source   = s"rpr_${modeLabel}_chain_src"
    val up       = s"rpr_${modeLabel}_chain_up"
    val down     = s"rpr_${modeLabel}_chain_down"
    val alias    = s"rpr_${modeLabel}_chain_alias"
    val aliased  = s"rpr_${modeLabel}_chain_aliased"
    val upBody   = s"SELECT k, v FROM $source WHERE v > 0"
    val downBody = s"SELECT k, SUM(v) AS total FROM $up GROUP BY k"
    val redefine = s"$upBody AND k > 1"
    val isCdf    = changeFeedMode == ChangeFeedMode.Cdf
    table(source, "(1, 4, 'a'), (2, 9, 'b'), (2, 9, 'b')")
    sql(s"CREATE MATERIALIZED VIEW $up REFRESH POLICY FULL AS $upBody").collect()
    sql(s"CREATE MATERIALIZED VIEW $down AS $downBody").collect()
    val original = identity(up)
    sql(s"INSERT INTO $source VALUES (3, 5, 'c')")
    replace(up, "REFRESH POLICY INCREMENTAL", upBody)
    identity(up) shouldBe original
    metadata(up).refreshPolicy shouldBe RefreshPolicy.Incremental
    val (before, downstream) = (metadata(up), metadata(down))
    if (isCdf) {
      val log     = DeltaLog.forTable(spark, new Path(downstream.location))
      val version = log.update().version
      replace(up, "REFRESH POLICY INCREMENTAL", redefine)
      assertMvCorrect(up, redefine)
      val failure = intercept[Exception](refreshMv(down))
      causes(failure).map(_.getMessage).mkString("\n") should include(
        "Restate its own definition with CREATE OR REPLACE"
      )
      metadata(down) shouldBe downstream
      log.update().version shouldBe version
      replace(down, "", downBody)
      assertMvCorrect(down, s"SELECT k, SUM(v) AS total FROM ($redefine) u GROUP BY k")
    } else {
      val failure = intercept[Exception](replace(up, "REFRESH POLICY INCREMENTAL", redefine))
      causes(failure).map(_.getMessage).mkString("\n") should include(
        "intercept mode cannot transfer staged input cursors"
      )
      metadata(up) shouldBe before
      metadata(down) shouldBe downstream
    }
    val liveBody = if (isCdf) redefine else upBody
    val nextBody = s"$liveBody AND v > 5"
    sql(s"INSERT INTO $source VALUES (4, 6, 'd')")
    refreshMv(up)
    refreshMv(down)
    assertMvCorrect(up, liveBody)
    assertMvCorrect(down, s"SELECT k, SUM(v) AS total FROM ($liveBody) u GROUP BY k")
    // A view whose source is later repointed at this view's Delta table reads it too.
    sql(s"DROP MATERIALIZED VIEW $down")
    sql(s"CREATE TABLE $alias (k INT, v INT) USING DELTA")
    sql(s"INSERT INTO $alias VALUES (7, 1)")
    sql(s"CREATE MATERIALIZED VIEW $aliased REFRESH POLICY FULL AS SELECT k, v FROM $alias WHERE k > 1").collect()
    sql(s"DROP TABLE $alias")
    spark.sql(s"CREATE TABLE $alias USING DELTA LOCATION '${metadata(up).location}'")
    val held         = metadata(up)
    val aliasFailure = intercept[Exception](replace(up, "REFRESH POLICY INCREMENTAL", nextBody))
    val reason =
      if (isCdf) "has no verified source-generation binding"
      else "intercept mode cannot transfer staged input cursors"
    causes(aliasFailure).map(_.getMessage).mkString("\n") should include(reason)
    metadata(up) shouldBe held
    sql(s"INSERT INTO $source VALUES (5, 7, 'e')")
    refreshMv(up)
    refreshMv(aliased)
    assertMvCorrect(up, liveBody)
    assertMvCorrect(aliased, s"SELECT k, v FROM ($liveBody) u WHERE k > 1")
    // A CREATE over this view's Delta table waits for a redefinition admitted before it.
    sql(s"DROP MATERIALIZED VIEW $aliased")
    val late                = s"rpr_${modeLabel}_chain_late"
    val retired             = metadata(up).location
    val (paused, resume)    = (new CountDownLatch(1), new CountDownLatch(1))
    val (replaced, created) = (Promise[Unit](), Promise[Unit]())
    start(replaced) {
      CommandConcurrencyInjection.withBeforeReplacePublication {
        paused.countDown()
        resume.await(120, TimeUnit.SECONDS)
        ()
      }(replace(up, "REFRESH POLICY INCREMENTAL", nextBody))
    }
    try {
      paused.await(120, TimeUnit.SECONDS) shouldBe true
      val creator  = start(created)(spark.sql(s"CREATE MATERIALIZED VIEW $late AS SELECT k, v FROM $alias").collect())
      val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(120)
      while (!created.isCompleted && !parked(creator) && System.nanoTime() < deadline) Thread.sleep(50)
      created.isCompleted shouldBe false
    } finally resume.countDown()
    Await.result(replaced.future, 300.seconds)
    Try(Await.result(created.future, 300.seconds)).isFailure shouldBe true
    exists(retired) shouldBe false
    MvCatalog.lookup(spark, id(late)) shouldBe None
    assertMvCorrect(up, nextBody)
  }

  it("makes a CREATE over a view whose redefinition is in flight bind the generation that redefinition leaves") {
    val source = s"rpr_${modeLabel}_inflight_src"
    val first  = s"SELECT k, v FROM $source WHERE v > 0"
    val second = s"SELECT k, v FROM $source WHERE v > 5"
    table(source, "(1, 4, 'a'), (1, 7, 'b'), (2, 3, 'a'), (2, 9, 'c')")
    for ((outcome, step) <- Seq("rollback", "publish").zipWithIndex) {
      val up                  = s"rpr_${modeLabel}_inflight_$outcome"
      val down                = s"${up}_child"
      val published           = if (outcome == "publish") second else first
      val expected            = s"SELECT k, SUM(v) AS total FROM ($published) u GROUP BY k"
      val (paused, resume)    = (new CountDownLatch(1), new CountDownLatch(1))
      val (replaced, created) = (Promise[Unit](), Promise[Unit]())
      sql(s"CREATE MATERIALIZED VIEW $up REFRESH POLICY INCREMENTAL AS $first").collect()
      val before = metadata(up)
      start(replaced) {
        CommandConcurrencyInjection.withBeforeReplacePublication {
          paused.countDown()
          resume.await(120, TimeUnit.SECONDS)
          if (outcome == "rollback") throw new IllegalStateException("replace fails before publication")
        }(replace(up, "REFRESH POLICY INCREMENTAL", second))
      }
      try {
        paused.await(120, TimeUnit.SECONDS) shouldBe true
        val reader  = spark.newSession()
        val visible = MvCatalog.lookup(reader, id(up)).get
        visible.copy(properties = visible.properties - journal) shouldBe before
        assertMvCorrect(up, first)
        reader.sql(s"CREATE TABLE ${up}_copy USING DELTA AS SELECT k, v FROM $up").collect()
        assertMvCorrect(s"${up}_copy", first)
        // Plain reads are safe, but a dependent definition must wait for a stable identity.
        val stream = intercept[Exception](
          spark.sql(s"CREATE STREAMING TABLE ${up}_stream AS SELECT k, v FROM STREAM $up").collect()
        )
        causes(stream).map(_.getMessage).mkString("\n") should include("has not published")
        val creator = start(created) {
          spark.sql(s"CREATE MATERIALIZED VIEW $down AS SELECT k, SUM(v) AS total FROM $up GROUP BY k").collect()
        }
        val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(120)
        while (!created.isCompleted && !parked(creator) && System.nanoTime() < deadline) Thread.sleep(50)
        created.isCompleted shouldBe false
      } finally resume.countDown()
      Try(Await.result(replaced.future, 300.seconds)).isSuccess shouldBe (outcome == "publish")
      Await.result(created.future, 300.seconds)
      assertMvCorrect(s"${up}_copy", first)
      if (outcome == "rollback") metadata(up) shouldBe before
      metadata(down).properties("_ivm_direct_mv_dependency_map") should include(up)
      assertMvCorrect(down, expected)
      sql(s"INSERT INTO $source VALUES (3, ${6 + step}, 'd')")
      refreshMv(up)
      refreshMv(down)
      assertMvCorrect(up, published)
      assertMvCorrect(down, expected)
    }
  }

  it("keeps an unchanged redefinition from waiting for a parent while it holds the view") {
    val source = s"default.rpr_${modeLabel}_order_src"
    val deps   = "_ivm_direct_mv_dependency_map"
    table(source, "(1, 4, 'a'), (2, 9, 'b')")
    for (shape <- Seq("unreadable", "stale")) {
      // Qualified names sort the parent's lock key before the view's, as dbt renders them.
      val (up, view) = (s"default.rpr_${modeLabel}_order_${shape}_a", s"default.rpr_${modeLabel}_order_${shape}_b")
      val body       = s"SELECT k, SUM(v) AS total FROM $up GROUP BY k"
      sql(s"CREATE MATERIALIZED VIEW $up AS SELECT k, v FROM $source").collect()
      sql(s"CREATE MATERIALIZED VIEW $view AS $body").collect()
      sql(s"INSERT INTO $source VALUES (3, 5, 'c')")
      val stored = metadata(view)
      val map    = stored.properties(deps)
      // The redefinition resolves the view's parents from a missing or empty map, then waits for the view.
      MvCatalog.upsert(
        spark,
        stored.copy(properties =
          if (shape == "unreadable") stored.properties - deps
          else stored.properties.updated(deps, map.replaceFirst("\"deps\":\\[.*\\]", "\"deps\":[]"))
        )
      )
      val (held, release)                   = (new CountDownLatch(1), new CountDownLatch(1))
      val (holder, replaced, child, parent) = (Promise[Unit](), Promise[Unit](), Promise[Unit](), Promise[Unit]())
      start(holder)(RefreshMutex.withLock(view) { held.countDown(); release.await(120, TimeUnit.SECONDS); () })
      held.await(120, TimeUnit.SECONDS) shouldBe true
      awaitParked(start(replaced)(replace(view, "", body)))
      MvCatalog.upsert(spark, stored)
      // REFRESH of the view holds the parent while it waits for the view; REFRESH of the parent queues behind it.
      awaitParked(start(child)(refreshMv(view)))
      awaitParked(start(parent)(refreshMv(up)))
      release.countDown()
      Seq(holder, child, parent).foreach(done => Await.result(done.future, 120.seconds))
      val outcome = Try(Await.result(replaced.future, 120.seconds))
      if (shape == "unreadable")
        causes(outcome.failed.get).map(_.getMessage).mkString("\n") should include(
          "no authoritative direct managed-MV dependency map"
        )
      else outcome.get
      metadata(view).properties(deps) shouldBe map
      sql(s"INSERT INTO $source VALUES (4, 6, 'd')")
      refreshMv(up)
      refreshMv(view)
      assertMvCorrect(up, s"SELECT k, v FROM $source")
      assertMvCorrect(view, body)
    }
  }

  it("leaves a failed in-place policy change retryable") {
    val source = s"rpr_${modeLabel}_retry_src"
    val view   = s"rpr_${modeLabel}_retry"
    val body   = s"SELECT k, SUM(v) AS total FROM $source GROUP BY k"
    table(source, "(1, 4, 'a'), (1, 7, 'b'), (2, 9, 'a')")
    sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY FULL AS $body").collect()
    val original = identity(view)
    val previous = mvDataVersion(view)
    sql(s"INSERT INTO $source VALUES (5, 13, 'c')")
    val failure =
      CommandConcurrencyInjection.withBeforeRefreshFinalize(throw new IllegalStateException("replace retry")) {
        intercept[Exception](replace(view, "REFRESH POLICY INCREMENTAL", body))
      }
    causes(failure).map(_.getMessage) should contain("replace retry")
    metadata(view).refreshPolicy shouldBe RefreshPolicy.Full
    identity(view) shouldBe original
    assertMvCorrect(view, s"SELECT k, total FROM delta.`${original._1}` VERSION AS OF $previous")
    replace(view, "REFRESH POLICY INCREMENTAL", body)
    identity(view) shouldBe original
    metadata(view).refreshPolicy shouldBe RefreshPolicy.Incremental
    sql(s"UPDATE $source SET v = v + 2 WHERE k = 1")
    refreshMv(view)
    assertMvCorrect(view, body)
  }

  it("keeps the old view readable and refreshable when a redefinition fails, then converges on retry") {
    val source = s"rpr_${modeLabel}_abort_src"
    val old    = s"SELECT k, SUM(v) AS total FROM $source GROUP BY k HAVING SUM(v) > 5"
    val next   = s"SELECT k, COUNT(*) AS n FROM $source GROUP BY k"
    table(source, "(1, 4, 'a'), (1, 7, 'b'), (2, 3, 'a')")
    def failingAt(point: String)(body: => Unit): Unit = {
      def fault(): Unit = throw new IllegalStateException(s"replace fails at $point")
      point match {
        case "load"        => CommandConcurrencyInjection.withBeforeCreateDataWrite(fault())(body)
        case "written"     => CommandConcurrencyInjection.withAfterCreateDataWrite(fault())(body)
        case "publication" => CommandConcurrencyInjection.withBeforeReplacePublication(fault())(body)
      }
    }
    for (point <- Seq("load", "written", "publication")) {
      val view = s"rpr_${modeLabel}_abort_$point"
      sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL AS $old").collect()
      val before  = metadata(view)
      val failure = intercept[Exception](failingAt(point)(replace(view, "REFRESH POLICY INCREMENTAL", next)))
      causes(failure).map(_.getMessage) should contain(s"replace fails at $point")
      metadata(view) shouldBe before
      orphans(view) shouldBe empty
      assertMvCorrect(view, old)
      sql(s"INSERT INTO $source VALUES (2, 8, 'c')")
      refreshMv(view)
      assertMvCorrect(view, old)
      replace(view, "REFRESH POLICY INCREMENTAL", next)
      metadata(view).location should not be before.location
      assertMvCorrect(view, next)
    }
  }

  it("refuses reads in the registration gap and recovers the generation on the committed side of the swap") {
    val source  = s"rpr_${modeLabel}_gap_src"
    val direct  = s"SELECT k, v FROM $source WHERE v > 0"
    val wrapped = s"SELECT k, SUM(v) AS total FROM $source GROUP BY k HAVING SUM(v) > 5"
    table(source, "(1, 4, 'a'), (1, 7, 'b'), (2, 3, 'a')")
    for (published <- Seq(false, true); targetWrapped <- Seq(false, true)) {
      val view            = s"rpr_${modeLabel}_Gap_${published}_$targetWrapped"
      val (first, second) = if (targetWrapped) (direct, wrapped) else (wrapped, direct)
      sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL AS $first").collect()
      val before = metadata(view)
      val failure = intercept[Exception] {
        CommandConcurrencyInjection.withReplaceSwapPoint { committed =>
          if (published == committed) throw new SimulatedReplaceCrash
        }(replace(view, "TBLPROPERTIES ('team' = 'new') REFRESH POLICY INCREMENTAL", second))
      }
      causes(failure).exists(_.isInstanceOf[SimulatedReplaceCrash]) shouldBe true
      val reader = spark.newSession()
      intercept[org.apache.spark.sql.AnalysisException](reader.sql(s"SELECT * FROM $view").collect())
      reader.catalog.tableExists(s"${view}__ivm_data") shouldBe false
      val pending = MvCatalog.lookupStored(reader, before.name).get
      pending.properties.keySet should contain(journal)
      (pending.location != before.location) shouldBe published
      refreshMv(view)
      metadata(view).location shouldBe pending.location
      metadata(view).properties.keySet should not contain journal
      exists(before.location) shouldBe !published
      orphans(view) shouldBe empty
      if (published) spark.sql(s"SHOW TBLPROPERTIES $view ('team')").head().getString(1) shouldBe "new"
      val expected = if (published) second else first
      assertMvCorrect(view, expected)
      sql(s"INSERT INTO $source VALUES (2, 8, 'c')")
      refreshMv(view)
      assertMvCorrect(view, expected)
    }
  }

  it("recovers a crash in the middle of the swap on the next command, then converges on retry") {
    val source = s"rpr_${modeLabel}_crash_src"
    val view   = s"rpr_${modeLabel}_crash"
    val old    = s"SELECT k, SUM(v) AS total FROM $source GROUP BY k HAVING SUM(v) > 5"
    val next   = s"SELECT k, COUNT(*) AS n FROM $source GROUP BY k"
    table(source, "(1, 4, 'a'), (1, 7, 'b'), (2, 3, 'a')")
    sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL AS $old").collect()
    val before = metadata(view)
    val failure = intercept[Exception] {
      CommandConcurrencyInjection.withBeforeReplacePublication(throw new SimulatedReplaceCrash) {
        replace(view, "REFRESH POLICY INCREMENTAL", next)
      }
    }
    causes(failure).exists(_.isInstanceOf[SimulatedReplaceCrash]) shouldBe true
    MvCatalog.list(spark).find(_.name.table == view).exists(_.properties.contains(journal)) shouldBe true
    metadata(view).location shouldBe before.location
    assertMvCorrect(view, old)
    val reader = spark.newSession()
    reader.sql(s"CREATE TABLE ${view}_copy USING DELTA AS SELECT * FROM $view").collect()
    intercept[org.apache.spark.sql.AnalysisException](reader.sql(s"SELECT k, n FROM $view").collect())
    // Neither common columns nor a column unique to the staged schema may bind a child.
    val child = s"${view}_child"
    for (cols <- Seq("k", "k, n")) {
      val refused = intercept[Exception](sql(s"CREATE MATERIALIZED VIEW $child AS SELECT $cols FROM $view").collect())
      causes(refused).map(_.getMessage).mkString("\n") should include("has not published")
      MvCatalog.lookup(spark, id(child)) shouldBe None
    }
    assertMvCorrect(s"${view}_copy", old)
    sql(s"INSERT INTO $source VALUES (2, 8, 'c')")
    refreshMv(view)
    metadata(view).location shouldBe before.location
    metadata(view).properties.keySet should not contain journal
    orphans(view) shouldBe empty
    assertMvCorrect(view, old)
    replace(view, "REFRESH POLICY INCREMENTAL", next)
    assertMvCorrect(view, next)
    sql(s"INSERT INTO $source VALUES (4, 1, 'd')")
    refreshMv(view)
    assertMvCorrect(view, next)
  }
}
