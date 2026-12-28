package org.openivm.spark.commands

import org.apache.spark.sql.catalyst.catalog.{
  AlterTableEvent,
  CreateTableEvent,
  ExternalCatalogEvent,
  ExternalCatalogEventListener,
  ExternalCatalogWithListener
}
import org.openivm.spark.common.StagingCatalog
import org.openivm.spark.parity.base.{InterceptMode, IvmParitySpecBase}

import java.io.File
import java.util.concurrent.{ConcurrentLinkedQueue, TimeUnit}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicReference}
import scala.jdk.CollectionConverters._

/** An intercepted write derives and publishes its change on the Delta table whose log proves it. When
  * ALTER TABLE SET LOCATION repoints a source while the write runs, dependents never receive a diff
  * of the other table's versions, and recompute from the table the name resolves to.
  */
class InterceptSourceRepointSpec extends IvmParitySpecBase("intercept-source-repoint") with InterceptMode {

  // The write's gated task holds one core while the source is repointed.
  override protected def sparkMaster: String = "local[4]"

  override protected def extraSparkConf: Map[String, String] = Map("spark.openivm.stateSync.async.enabled" -> "false")

  private val Hash = "0123456789abcdef0123456789abcdef"

  override def beforeAll(): Unit = {
    super.beforeAll()
    spark.udf.register("ledger_gate", (id: Int) => LedgerGate.gate(id))
  }

  /** `db.src` at `p1` holding (1, 10) and (2, 20) with a view over it, a Delta table at `p2` with the
    * same schema and other rows at versions 1 and 2, and `db.newdata`: (source, p2, view, view body).
    */
  private def fixture(db: String): (String, String, String, String) = {
    sql(s"CREATE DATABASE IF NOT EXISTS $db")
    val p1 = new File(warehouseDir, s"$db-p1").getAbsolutePath
    val p2 = new File(warehouseDir, s"$db-p2").getAbsolutePath
    sql(s"CREATE TABLE $db.other (id INT, amt INT) USING DELTA LOCATION '$p2'")
    sql(s"INSERT INTO $db.other VALUES (100, 1000), (200, 2000)")
    sql(s"INSERT INTO $db.other VALUES (300, 3000)")
    sql(s"DROP TABLE $db.other")
    val source = s"$db.src"
    sql(s"CREATE TABLE $source (id INT, amt INT) USING DELTA LOCATION '$p1'")
    sql(s"INSERT INTO $source VALUES (1, 10), (2, 20)")
    sql(s"CREATE TABLE $db.newdata (id INT, amt INT) USING DELTA")
    sql(s"INSERT INTO $db.newdata VALUES (1, 11), (2, 22), (3, 33)")
    val view = s"$db.mv"
    val body = s"SELECT id, amt FROM $source"
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES " +
        s"('dbt.fabricspark.materialized_view.query_hash'='$Hash') AS $body"
    ).collect()
    (source, p2, view, body)
  }

  private def refresh(view: String): String =
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$Hash' IF EXISTS").head().getAs[String]("outcome")

  private def location(table: String): String =
    sql(s"DESCRIBE DETAIL $table").select("location").head().getString(0)

  private def repoint(source: String, path: String): Unit =
    spark.newSession().sql(s"ALTER TABLE $source SET LOCATION '$path'").collect()

  private def externalCatalog: ExternalCatalogWithListener = {
    val shared = spark.getClass.getMethod("sharedState").invoke(spark)
    shared.getClass.getMethod("externalCatalog").invoke(shared).asInstanceOf[ExternalCatalogWithListener]
  }

  /** Run `body`, repointing `source` to `path` right after each catalog update `body` makes to it, so
    * the last repoint lands after a replacement's own catalog update and before OpenIVM publishes.
    * Returns the catalog events the repoints followed.
    */
  private def repointAfterCatalogUpdates(source: String, path: String)(body: => Unit): Seq[String] = {
    val Array(db, table) = source.split('.')
    val armed            = new AtomicBoolean(true)
    val repointing = new ThreadLocal[java.lang.Boolean] {
      override def initialValue(): java.lang.Boolean = false
    }
    val events  = new ConcurrentLinkedQueue[String]()
    val failure = new AtomicReference[Throwable]()
    def follow(event: String): Unit =
      if (armed.get && !repointing.get) {
        events.add(event)
        repointing.set(true)
        try repoint(source, path)
        catch { case error: Throwable => failure.compareAndSet(null, error) }
        finally repointing.set(false)
      }
    val listener = new ExternalCatalogEventListener {
      override def onEvent(event: ExternalCatalogEvent): Unit =
        event match {
          case e: AlterTableEvent if e.database == db && e.name == table  => follow(s"alter ${e.kind}")
          case e: CreateTableEvent if e.database == db && e.name == table => follow("create")
          case _                                                          => ()
        }
    }
    val catalog = externalCatalog
    catalog.addListener(listener)
    try body
    finally {
      armed.set(false)
      catalog.removeListener(listener)
    }
    Option(failure.get).foreach(error => throw error)
    events.asScala.toSeq
  }

  /** Run `write` on another thread and `outside` while its gate blocks, then let it finish. */
  private def race(write: String)(outside: => Unit): Unit = {
    val failure = new AtomicReference[Throwable]()
    LedgerGate.arm()
    val writer = new Thread(() =>
      try { spark.sql(write).collect(); () }
      catch { case error: Throwable => failure.set(error) }
    )
    writer.start()
    try {
      withClue("the write never reached its gate: ")(LedgerGate.entered.await(120, TimeUnit.SECONDS) shouldBe true)
      outside
    } finally {
      LedgerGate.release.countDown()
      writer.join(300000)
      LedgerGate.disarm()
    }
    writer.isAlive shouldBe false
    Option(failure.get).foreach(error => throw error)
  }

  /** The view matches its source now, and after a later insert that refreshes incrementally. */
  private def assertRecovered(source: String, view: String, body: String): Unit = {
    refreshMv(view)
    assertMvCorrect(view, body)
    sql(s"INSERT INTO $source VALUES (4, 44)")
    refresh(view) shouldBe "incremental_executed"
    assertMvCorrect(view, body)
  }

  describe("a table replacement whose source is repointed") {
    it("publishes nothing for another table when the name moves after its catalog update") {
      val (source, p2, view, body) = fixture("isr_replace_after")
      val before                   = StagingCatalog.ledger(spark, source)
      val events = repointAfterCatalogUpdates(source, p2) {
        sql(s"CREATE OR REPLACE TABLE $source USING DELTA AS SELECT id, amt FROM isr_replace_after.newdata").collect()
      }
      events should not be empty
      location(source) should endWith("isr_replace_after-p2")
      withClue("a replacement must not publish at a table its name no longer resolves to: ") {
        StagingCatalog.ledger(spark, source) shouldBe before
      }
      assertRecovered(source, view, body)
    }

    it("control: stays incremental when its own catalog update restores the name during its write") {
      val (source, p2, view, body) = fixture("isr_replace_during")
      race(
        s"CREATE OR REPLACE TABLE $source USING DELTA AS " +
          "SELECT id, amt FROM isr_replace_during.newdata WHERE NOT ledger_gate(id)"
      )(repoint(source, p2))
      location(source) should endWith("isr_replace_during-p1")
      refresh(view) shouldBe "incremental_executed"
      assertMvCorrect(view, body)
    }
  }

  describe("an intercepted DML whose source is repointed while it runs") {
    it("control: DELETE matching no row lets dependents recompute from the repointed table") {
      val (source, p2, view, body) = fixture("isr_delete")
      race(s"DELETE FROM $source WHERE ledger_gate(id)")(repoint(source, p2))
      location(source) should endWith("isr_delete-p2")
      assertRecovered(source, view, body)
    }

    it("control: MERGE fails closed and dependents recompute from the repointed table") {
      val (source, p2, view, body) = fixture("isr_merge")
      intercept[IllegalStateException] {
        race(
          s"MERGE INTO $source t USING (SELECT id, amt FROM isr_merge.newdata WHERE NOT ledger_gate(id)) s " +
            "ON t.id = s.id WHEN MATCHED THEN UPDATE SET t.amt = s.amt WHEN NOT MATCHED THEN INSERT *"
        )(repoint(source, p2))
      }
      location(source) should endWith("isr_merge-p2")
      assertRecovered(source, view, body)
    }
  }
}
