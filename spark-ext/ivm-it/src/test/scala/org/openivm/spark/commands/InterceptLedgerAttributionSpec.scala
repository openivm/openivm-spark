package org.openivm.spark.commands

import io.delta.storage.LocalLogStore
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.streaming.Trigger
import org.openivm.spark.common.StagingCatalog
import org.openivm.spark.parity.base.{InterceptMode, IvmParitySpecBase}

import java.util.concurrent.{CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicReference}

/** `ledger_gate` blocks its first armed evaluation until released and matches no row. */
private[commands] object LedgerGate {
  private val armed                     = new AtomicBoolean(false)
  @volatile var entered: CountDownLatch = new CountDownLatch(1)
  @volatile var release: CountDownLatch = new CountDownLatch(1)

  def arm(): Unit = {
    entered = new CountDownLatch(1)
    release = new CountDownLatch(1)
    armed.set(true)
  }

  def disarm(): Unit = armed.set(false)

  def gate(id: Int): Boolean = {
    if (armed.compareAndSet(true, false)) {
      entered.countDown()
      release.await(120, TimeUnit.SECONDS)
    }
    id < 0
  }
}

/** Runs [[LedgerAttributionLogStore.beforeCommit]] before Delta writes each log file. */
class LedgerAttributionLogStore(conf: Configuration) extends LocalLogStore(conf) {
  override def write(
      path: Path,
      actions: java.util.Iterator[String],
      overwrite: java.lang.Boolean,
      hadoopConf: Configuration
  ): Unit = {
    LedgerAttributionLogStore.beforeCommit(path)
    super.write(path, actions, overwrite, hadoopConf)
  }
}

private[commands] object LedgerAttributionLogStore {
  @volatile var beforeCommit: Path => Unit = (_: Path) => ()
}

/** An intercepted write publishes its records for a version only when that version is its own
  * commit. A commit by a writer outside interception that lands while the write runs must reach
  * every dependent, also when the write itself commits nothing.
  */
class InterceptLedgerAttributionSpec extends IvmParitySpecBase("intercept-ledger-attribution") with InterceptMode {

  // The DML's gated task holds one core while the outside writer runs.
  override protected def sparkMaster: String = "local[4]"

  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.openivm.stateSync.async.enabled" -> "false",
    "spark.delta.logStore.file.impl"        -> classOf[LedgerAttributionLogStore].getName
  )

  private val Hash = "0123456789abcdef0123456789abcdef"

  override def beforeAll(): Unit = {
    super.beforeAll()
    spark.udf.register("ledger_gate", (id: Int) => LedgerGate.gate(id))
  }

  /** A source holding (1, 10) and (2, 20) and a view over it: (source, view, view body). */
  private def fixture(db: String, policy: String = ""): (String, String, String) = {
    sql(s"CREATE DATABASE IF NOT EXISTS $db")
    val source = s"$db.src"
    sql(s"CREATE TABLE $source (id INT, amt INT) USING DELTA")
    sql(s"INSERT INTO $source VALUES (1, 10), (2, 20)")
    val view = s"$db.mv"
    val body = s"SELECT id, amt FROM $source"
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES " +
        s"('dbt.fabricspark.materialized_view.query_hash'='$Hash') $policy AS $body"
    ).collect()
    (source, view, body)
  }

  private def refresh(view: String): String =
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$Hash' IF EXISTS").head().getAs[String]("outcome")

  private def location(table: String): String =
    sql(s"DESCRIBE DETAIL $table").select("location").head().getString(0)

  private def operations(table: String): Seq[String] =
    sql(s"DESCRIBE HISTORY $table").orderBy("version").collect().map(_.getAs[String]("operation")).toSeq

  private def ledgerVersion(table: String): Option[Long] = StagingCatalog.ledger(spark, table).map(_.version)

  private def latestVersion(table: String): Long =
    sql(s"DESCRIBE HISTORY $table").selectExpr("max(version)").head().getLong(0)

  /** Append rows through the table's path, which interception does not see. */
  private def pathAppend(path: String, rows: String): Unit =
    spark.sql(s"SELECT * FROM VALUES $rows AS t(id, amt)").write.format("delta").mode("append").save(path)

  private def streamAppend(feed: String, target: String): Unit = {
    val query = spark.readStream
      .format("delta")
      .table(feed)
      .writeStream
      .format("delta")
      .option("checkpointLocation", s"$warehouseDir/_checkpoints/$target")
      .trigger(Trigger.AvailableNow())
      .toTable(target)
    try withClue("the streaming append did not finish: ")(query.awaitTermination(120000) shouldBe true)
    finally query.stop()
  }

  /** Run `dml` on another thread and `outside` while its gate blocks, then let the DML finish. */
  private def race(dml: String)(outside: => Unit): Unit = {
    val failure = new AtomicReference[Throwable]()
    LedgerGate.arm()
    val writer = new Thread(() =>
      try { spark.sql(dml).collect(); () }
      catch { case error: Throwable => failure.set(error) }
    )
    writer.start()
    try {
      withClue("the DML never reached its gate: ")(LedgerGate.entered.await(120, TimeUnit.SECONDS) shouldBe true)
      outside
    } finally {
      LedgerGate.release.countDown()
      writer.join(300000)
      LedgerGate.disarm()
    }
    writer.isAlive shouldBe false
    Option(failure.get).foreach(error => throw error)
  }

  /** Race `dml`, which matches no row and commits nothing, against `outside`. */
  private def raceNoOp(db: String, operation: String, policy: String = "", holdsLedger: Boolean = true)(
      dml: String => String
  )(outside: String => Unit): Unit = {
    val (source, view, body) = fixture(db, policy)
    val before               = ledgerVersion(source)
    race(dml(source))(outside(source))
    withClue("the DML must commit nothing: ")(operations(source) should not contain operation)
    if (holdsLedger)
      withClue("a DML that committed nothing must not advance the ledger: ")(ledgerVersion(source) shouldBe before)
    refresh(view) shouldBe "incremental_executed"
    assertMvCorrect(view, body)
    refresh(view) shouldBe "no_pending_deltas"
    assertMvCorrect(view, body)
  }

  describe("an intercepted DML that commits nothing while another writer commits") {
    it("DELETE matching no row leaves a path append for reconciliation") {
      raceNoOp("ila_delete", "DELETE")(source => s"DELETE FROM $source WHERE ledger_gate(id)") { source =>
        pathAppend(location(source), "(3, 30)")
      }
    }

    it("UPDATE matching no row leaves a path append for reconciliation") {
      raceNoOp("ila_update", "UPDATE")(source => s"UPDATE $source SET amt = amt + 1 WHERE ledger_gate(id)") { source =>
        pathAppend(location(source), "(3, 30)")
      }
    }

    it("DELETE matching no row leaves a native streaming append for reconciliation") {
      sql("CREATE DATABASE IF NOT EXISTS ila_stream_feed")
      sql("CREATE TABLE ila_stream_feed.feed (id INT, amt INT) USING DELTA")
      raceNoOp("ila_stream", "DELETE")(source => s"DELETE FROM $source WHERE ledger_gate(id)") { source =>
        sql("INSERT INTO ila_stream_feed.feed VALUES (3, 30), (4, 40)")
        streamAppend("ila_stream_feed.feed", source)
      }
    }

    it("DELETE matching no row under an INCREMENTAL STRICT view stays incremental and complete") {
      raceNoOp("ila_strict", "DELETE", "REFRESH POLICY INCREMENTAL STRICT")(source =>
        s"DELETE FROM $source WHERE ledger_gate(id)"
      )(source => pathAppend(location(source), "(3, 30)"))
    }

    it("control: a path append during a MERGE matching no row reaches the view") {
      raceNoOp("ila_merge", "MERGE", holdsLedger = false)(source =>
        s"MERGE INTO $source t USING (SELECT 99 AS id, 0 AS amt) s ON t.id = s.id AND ledger_gate(t.id) " +
          "WHEN MATCHED THEN DELETE"
      )(source => pathAppend(location(source), "(3, 30)"))
    }
  }

  describe("an intercepted write that commits") {
    it("control: DELETE without a concurrent commit publishes its own records at its commit") {
      val (source, view, body) = fixture("ila_own")
      sql(s"DELETE FROM $source WHERE id = 1").collect()
      ledgerVersion(source) shouldBe Some(latestVersion(source))
      refresh(view) shouldBe "incremental_executed"
      assertMvCorrect(view, body)
    }

    it("control: DELETE committing after a path append captures both commits") {
      val (source, view, body) = fixture("ila_delete_commit")
      race(s"DELETE FROM $source WHERE ledger_gate(id) OR id = 1")(pathAppend(location(source), "(3, 30)"))
      operations(source).takeRight(2) shouldBe Seq("WRITE", "DELETE")
      ledgerVersion(source) shouldBe Some(latestVersion(source))
      refresh(view) shouldBe "incremental_executed"
      assertMvCorrect(view, body)
    }

    it("control: INSERT of zero rows committing after a path append captures both commits") {
      val (source, view, body) = fixture("ila_insert_empty")
      race(s"INSERT INTO $source SELECT id, amt FROM $source WHERE ledger_gate(id)")(
        pathAppend(location(source), "(3, 30)")
      )
      operations(source).takeRight(2) shouldBe Seq("WRITE", "WRITE")
      ledgerVersion(source) shouldBe Some(latestVersion(source))
      refresh(view) shouldBe "incremental_executed"
      assertMvCorrect(view, body)
    }

    it("a replacement leaves a path append committed while it stages its change for reconciliation") {
      val (source, view, body) = fixture("ila_replace")
      val path                 = location(source)
      val table                = new Path(path).toUri.getPath
      val replaced             = new AtomicBoolean(false)
      val appended             = new AtomicBoolean(false)
      val failure              = new AtomicReference[Throwable]()
      def commitOf(file: Path): Option[String] =
        if (file.getName.endsWith(".json") && file.getParent.getName == "_delta_log")
          Some(file.getParent.getParent.toUri.getPath)
        else None
      // The first commit after the replacement's own is a staging write, after its position was read.
      LedgerAttributionLogStore.beforeCommit = file =>
        commitOf(file).foreach { owner =>
          if (owner == table) replaced.set(true)
          else if (replaced.get && appended.compareAndSet(false, true)) {
            val writer = new Thread(() =>
              try pathAppend(path, "(3, 30)")
              catch { case error: Throwable => failure.set(error) }
            )
            writer.start()
            writer.join(120000)
            if (writer.isAlive) failure.set(new IllegalStateException("the outside append did not finish"))
          }
        }
      try
        sql(
          s"CREATE OR REPLACE TABLE $source USING DELTA AS SELECT * FROM VALUES (1, 11), (2, 20) AS t(id, amt)"
        ).collect()
      finally LedgerAttributionLogStore.beforeCommit = (_: Path) => ()
      Option(failure.get).foreach(error => throw error)
      appended.get shouldBe true
      operations(source).last shouldBe "WRITE"
      ledgerVersion(source) shouldBe Some(latestVersion(source) - 1L)
      refreshMv(view)
      assertMvCorrect(view, body)
    }
  }
}
