package org.openivm.spark.streaming

import org.apache.hadoop.fs.{LocalFileSystem, Path}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{InterceptMode, IvmParitySpecBase}

import java.io.File
import java.util.concurrent.atomic.{AtomicBoolean, AtomicReference}
import scala.util.Try

object CascadeAdmissionTestFs {
  @volatile private[streaming] var beforeRename: Path => Unit = (_: Path) => ()
}

class CascadeAdmissionTestFs extends LocalFileSystem {
  override def rename(from: Path, to: Path): Boolean = {
    CascadeAdmissionTestFs.beforeRename(from)
    super.rename(from, to)
  }
}

/** A FULL reader admitted while retirement holds its cascade locks must not outlive the retired source. */
class StreamingCascadeAdmissionSpec extends IvmParitySpecBase("stcadm") with InterceptMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StreamingCheckpointArchiveUriKey -> new File(warehouseDir, "archive").toURI.toString,
    "spark.hadoop.fs.file.impl"                  -> classOf[CascadeAdmissionTestFs].getName,
    "spark.hadoop.fs.file.impl.disable.cache"    -> "true"
  )

  private final class Late(statement: String) {
    private val outcome = new AtomicReference[Try[Unit]]()
    private val session = spark.newSession()
    private val thread  = new Thread(() => outcome.set(Try(session.sql(statement).collect()).map(_ => ())))
    thread.setDaemon(true)
    thread.start()

    private def lockWait: Boolean =
      Set(Thread.State.WAITING, Thread.State.TIMED_WAITING).contains(thread.getState) &&
        thread.getStackTrace
          .find(frame => !Seq("java.", "jdk.", "sun.").exists(frame.getClassName.startsWith))
          .exists(frame =>
            Seq("org.openivm.spark.common.LifecycleDeadline", "org.openivm.spark.commands.RefreshMutex")
              .exists(frame.getClassName.startsWith)
          )

    /** Returns once the reader finished or queued on a lifecycle lock; true when it queued. */
    def settle(): Boolean = {
      val deadline = System.nanoTime() + 120L * 1000L * 1000L * 1000L
      while (thread.isAlive && !lockWait) {
        if (System.nanoTime() > deadline)
          fail(s"Late reader neither finished nor queued:\n${thread.getStackTrace.mkString("\n")}")
        Thread.sleep(10L)
      }
      thread.isAlive
    }

    def result(): Try[Unit] = {
      thread.join(120000L)
      Option(outcome.get()).getOrElse(fail("Late reader did not finish"))
    }
  }

  private def target(name: String) =
    StreamingTableMetadata.resolveDeltaTarget(spark, Seq(name), requireTableIdMarker = true)

  private def start(name: String, source: String): Unit = {
    val id     = sql(s"CREATE STREAMING TABLE $name AS SELECT id FROM STREAM $source").head().getAs[String]("query_id")
    val writer = Option(spark.streams.get(id)).getOrElse(fail("No streaming writer"))
    try writer.processAllAvailable()
    finally writer.stop()
  }

  private def rebuild(name: String): Unit = {
    val id = sql(
      s"CREATE STREAMING TABLE $name OPTIONS ('onQueryChange'='rebuild') AS SELECT id + 1 AS id FROM STREAM ${name}_src"
    ).head().getAs[String]("query_id")
    val writer = Option(spark.streams.get(id)).getOrElse(fail("No rebuilt writer"))
    try writer.processAllAvailable()
    finally writer.stop()
  }

  private def registered(name: String): Boolean =
    spark.catalog.tableExists(name) || MvCatalog.lookup(spark, TableIdentifier(name)).nonEmpty

  /** R -> X (alias of R) -> FULL M -> streaming C, with the optional alias `ca` of C or `ma` of M. */
  private def chain(name: String, alias: String): Unit = {
    sql(s"CREATE TABLE ${name}_src USING DELTA AS SELECT 1 AS id").collect()
    start(name, s"${name}_src")
    spark.sql(s"CREATE TABLE ${name}_x USING DELTA LOCATION '${target(name).dataPath}'").collect()
    sql(s"CREATE MATERIALIZED VIEW ${name}_m REFRESH POLICY FULL AS SELECT id FROM ${name}_x").collect()
    start(s"${name}_c", s"${name}_m")
    val location = alias match {
      case "ca" => Some(target(s"${name}_c").dataPath)
      case "ma" => MvCatalog.lookup(spark, TableIdentifier(s"${name}_m")).map(_.location)
      case _    => None
    }
    location.foreach(path => spark.sql(s"CREATE TABLE ${name}_$alias USING DELTA LOCATION '$path'").collect())
  }

  private def interrupt(name: String): Unit = {
    StreamingTableManager.setBeforeCascadeDropHookForTesting(_ => throw new IllegalStateException("journal cut"))
    try intercept[IllegalStateException](rebuild(name)).getMessage should include("journal cut")
    finally StreamingTableManager.setBeforeCascadeDropHookForTesting(_ => ())
    StreamingTableMetadata.pendingResetIntent(spark, target(name)) should not be empty
  }

  /** Starts a FULL reader of `source` in another session once retirement reaches C, then finishes retirement. */
  private def race(name: String, source: String)(retire: => Unit): (Try[Unit], Try[Unit], Boolean) = {
    val c          = target(s"${name}_c")
    val checkpoint = new Path(c.checkpointLocation).toUri.getPath
    val armed      = new AtomicBoolean(true)
    val late       = new AtomicReference[Late]()
    val queued     = new AtomicBoolean(false)
    def pause(): Unit =
      if (armed.getAndSet(false)) {
        val reader = new Late(s"CREATE MATERIALIZED VIEW ${name}_n REFRESH POLICY FULL AS SELECT id FROM $source")
        late.set(reader)
        queued.set(reader.settle())
      }
    StreamingTableManager.setBeforeCascadeDropHookForTesting(t => if (t.identity == c.identity) pause())
    CascadeAdmissionTestFs.beforeRename = from => if (from.toUri.getPath == checkpoint) pause()
    val retired =
      try Try(retire)
      finally {
        StreamingTableManager.setBeforeCascadeDropHookForTesting(_ => ())
        CascadeAdmissionTestFs.beforeRename = _ => ()
      }
    val admitted = Option(late.get()).getOrElse(fail(s"Retirement never reached C: $retired")).result()
    (retired, admitted, queued.get())
  }

  private def refused(name: String, source: String)(retire: => Unit): Unit = {
    val (retired, admitted, queued) =
      try race(name, source)(retire)
      // Retirement leaves these Delta aliases dangling; a reader that wrongly survives would otherwise
      // break every later cascade discovery in this warehouse.
      finally Seq("ca", "ma").foreach(alias => spark.sql(s"DROP TABLE IF EXISTS ${name}_$alias").collect())
    withClue(s"retire=$retired reader=$admitted queued=$queued: ") {
      registered(s"${name}_n") shouldBe false
      retired.isSuccess shouldBe true
      admitted.isFailure shouldBe true
      queued shouldBe true
      registered(s"${name}_c") shouldBe false
    }
  }

  Seq("c", "ca", "ma").foreach { alias =>
    it(s"serializes a late FULL reader with an interrupted rebuild retry ($alias)") {
      val name = s"stcadm_replay_$alias"
      chain(name, alias)
      interrupt(name)
      refused(name, s"${name}_$alias")(rebuild(name))
      registered(s"${name}_m") shouldBe false
      StreamingTableMetadata.pendingResetIntent(spark, target(name)) shouldBe empty
      assertMvCorrect(name, "SELECT 2 AS id")
    }
  }

  Seq("c", "ma").foreach { alias =>
    it(s"serializes a late FULL reader with a fresh rebuild ($alias)") {
      val name = s"stcadm_fresh_$alias"
      chain(name, alias)
      refused(name, s"${name}_$alias")(rebuild(name))
      registered(s"${name}_m") shouldBe false
      assertMvCorrect(name, "SELECT 2 AS id")
    }
  }

  Seq("ca", "ma").foreach { alias =>
    it(s"serializes a late FULL reader with a streaming DROP cascade ($alias)") {
      val name = s"stcadm_sdrop_$alias"
      chain(name, alias)
      refused(name, s"${name}_$alias")(sql(s"DROP STREAMING TABLE $name").collect())
      registered(name) shouldBe false
      registered(s"${name}_m") shouldBe false
    }
  }

  Seq("c", "ma").foreach { alias =>
    it(s"serializes a late FULL reader with a materialized DROP cascade ($alias)") {
      val name = s"stcadm_mdrop_$alias"
      chain(name, alias)
      refused(name, s"${name}_$alias")(sql(s"DROP MATERIALIZED VIEW ${name}_m CASCADE").collect())
      registered(s"${name}_m") shouldBe false
      assertMvCorrect(name, "SELECT 1 AS id")
    }
  }

  it("admits an unrelated FULL reader while a cascade is paused") {
    val name = "stcadm_control"
    chain(name, "")
    sql(s"CREATE TABLE ${name}_other USING DELTA AS SELECT 5 AS id").collect()
    val (retired, admitted, queued) = race(name, s"${name}_other")(sql(s"DROP STREAMING TABLE $name").collect())
    withClue(s"retire=$retired reader=$admitted queued=$queued: ") {
      retired.isSuccess shouldBe true
      admitted.isSuccess shouldBe true
      queued shouldBe false
    }
    assertMvCorrect(s"${name}_n", "SELECT 5 AS id")
    registered(s"${name}_c") shouldBe false
  }
}
