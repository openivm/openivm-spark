package org.openivm.spark.parity

import java.util.UUID

import scala.collection.mutable.ArrayBuffer

import org.apache.logging.log4j.core.appender.AbstractAppender
import org.apache.logging.log4j.core.config.{Configurator, Property}
import org.apache.logging.log4j.core.layout.PatternLayout
import org.apache.logging.log4j.core.{LogEvent, Logger}
import org.apache.logging.log4j.{Level, LogManager}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.catalog.CatalogTableType
import org.openivm.spark.common.MvCatalog
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** One metastore call a statement made: its command, its table, and the methods under watch that made it. */
private final case class RefreshMetastoreCall(command: String, table: String, within: Set[String])

/** Pins how often one REFRESH reads the metastore for its own row and for the sources it resolves by name.
  *
  * Every metastore read runs inside Spark's globally synchronized Hive client (`HiveExternalCatalog.withClient`),
  * so concurrent refreshes pay them one after another while the executors idle. A refresh verifies the relation of
  * its bare-name row once before it takes its locks and once under them. Where it resolves all of its sources by
  * name at one point (the streaming-source check under its locks, the check that the collected inputs are still
  * the tables their names resolve to, and the constraint facts of a compile) it reads their catalog entries in one
  * call, and resolves a source that is a view through the analyzer alone.
  *
  * The reads are counted against a real (Derby-backed) Hive metastore because only the Hive path emits the audit
  * records that make them observable.
  */
class RefreshCatalogBudgetSpec extends IvmParitySpecBase("refresh-catalog-budget") with CdfMode {

  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.sql.catalogImplementation" -> "hive",
    "spark.hadoop.javax.jdo.option.ConnectionURL" ->
      s"jdbc:derby:memory:refreshbudget${UUID.randomUUID().toString.take(8)};create=true"
  )

  /** Upstream views stored as tables, the one stored as a view over its backing table, and the plain table. */
  private val tables   = Seq("rcb_events", "rcb_tier", "rcb_src_region")
  private val viewed   = "rcb_customer"
  private val sources  = tables :+ viewed
  private val bareName = "legacyMatches"
  private val locked   = "requireReadableStreamingSources"
  private val bound    = "verifyCollected"
  private val facts    = "WorkloadFactsRegistry.discover"
  private val watched  = Seq(bareName, locked, bound, facts)

  // Sources are named with their database, as dbt names them.
  private val star =
    """SELECT e.event_id, e.amount, LOWER(COALESCE(c.Customer, 'none')) AS customer,
      |  UPPER(COALESCE(t.tier, 'unknown')) AS tier, r.region
      |FROM default.rcb_events AS e
      |LEFT JOIN default.rcb_customer AS c ON e.path = c.path
      |LEFT JOIN default.rcb_tier AS t ON e.path = t.path
      |LEFT JOIN default.rcb_src_region AS r ON e.path = r.path""".stripMargin

  private final class CallAppender(name: String)
      extends AbstractAppender(name, null, PatternLayout.createDefaultLayout(), false, Property.EMPTY_ARRAY) {
    private val calls = ArrayBuffer.empty[RefreshMetastoreCall]
    override def append(event: LogEvent): Unit = {
      val message = event.getMessage.getFormattedMessage
      val command = message.indexOf("cmd=")
      if (command >= 0) {
        val table = message.indexOf("tbl=")
        // The embedded metastore logs the call on the thread that made it.
        val frames = Thread.currentThread().getStackTrace.map(f => s"${f.getClassName}.${f.getMethodName}")
        val call = RefreshMetastoreCall(
          message.substring(command + 4).split("\\s+").head.stripSuffix(":"),
          if (table >= 0) message.substring(table + 4).split("\\s+").head else "",
          watched.filter(method => frames.exists(_.contains(method))).toSet
        )
        calls.synchronized(calls += call)
      }
    }
    def read: Vector[RefreshMetastoreCall] = calls.synchronized(calls.toVector)
  }

  private def metastoreCalls[A](body: => A): Vector[RefreshMetastoreCall] = {
    val appender = new CallAppender(s"refresh-catalog-${UUID.randomUUID()}")
    val root     = LogManager.getRootLogger.asInstanceOf[Logger]
    appender.start()
    root.addAppender(appender)
    try {
      body
      appender.read
    } finally {
      root.removeAppender(appender)
      appender.stop()
    }
  }

  private def tableReads(calls: Seq[RefreshMetastoreCall], table: String): Int =
    calls.count(call => call.command == "get_table" && call.table == table)

  private def readsWithin(calls: Seq[RefreshMetastoreCall], method: String): Map[String, Int] =
    sources.map(source => source -> tableReads(calls.filter(_.within(method)), source)).toMap

  override def beforeAll(): Unit = {
    Configurator.setLevel("org.apache.hadoop.hive.metastore.HiveMetaStore.audit", Level.INFO)
    super.beforeAll()
    sql("""CREATE TABLE rcb_src_events USING DELTA AS
          |SELECT id AS event_id, concat('path-', id % 20) AS path, CAST(id % 7 AS INT) AS amount
          |FROM range(200)""".stripMargin)
    sql("""CREATE TABLE rcb_src_capacity USING DELTA AS
          |SELECT concat('path-', id) AS path, concat('cust-', id % 5) AS customer FROM range(18)""".stripMargin)
    sql("""CREATE TABLE rcb_src_product USING DELTA AS
          |SELECT concat('path-', id) AS path, concat('tier', id % 3) AS tier FROM range(16)""".stripMargin)
    sql("""CREATE TABLE rcb_src_region USING DELTA AS
          |SELECT concat('path-', id) AS path, concat('region', id % 3) AS region FROM range(16)""".stripMargin)
    Seq(
      "rcb_events" -> "SELECT event_id, path, amount FROM default.rcb_src_events WHERE amount >= 0",
      // A column whose case the metastore does not keep is published through a view over the backing table.
      "rcb_customer" -> "SELECT path, customer AS Customer FROM default.rcb_src_capacity",
      "rcb_tier"     -> "SELECT path, tier FROM default.rcb_src_product",
      "rcb_star"     -> star
    ).foreach { case (view, query) =>
      sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $query")
    }
    sql("INSERT INTO rcb_src_events SELECT id AS event_id, concat('path-', id % 20), 3 FROM range(200, 220)")
    sql("INSERT INTO rcb_src_capacity VALUES ('path-18', 'cust-9'), ('path-19', 'cust-8')")
    sql("INSERT INTO rcb_src_product VALUES ('path-16', 'tier9')")
    sql("INSERT INTO rcb_src_region VALUES ('path-16', 'region9')")
    Seq("rcb_events", "rcb_customer", "rcb_tier").foreach(refreshMv)
  }

  /** What analyzing each of `relations` reads, on this Spark version. */
  private def analysisReads(relations: Seq[String]): Map[String, Int] =
    relations.map { relation =>
      relation -> tableReads(metastoreCalls(spark.table(s"default.$relation").queryExecution.analyzed), relation)
    }.toMap

  private lazy val refreshCalls = metastoreCalls(sql("REFRESH MATERIALIZED VIEW rcb_star"))

  describe("a REFRESH of a view stored under a bare name over upstream views and a table") {
    it("verifies its own relation once before its locks and once under them") {
      def registered(relation: String) =
        spark.sessionState.catalog.getTableMetadata(TableIdentifier(relation)).tableType
      withClue("the fixture publishes one upstream through a view: ") {
        registered(viewed) shouldBe CatalogTableType.VIEW
        all(tables.map(registered)) should not be CatalogTableType.VIEW
      }
      val perLookup = tableReads(
        metastoreCalls {
          MvCatalog.lookup(spark, TableIdentifier("rcb_star")).getOrElse(fail("rcb_star has no catalog row"))
        }.filter(_.within(bareName)),
        "rcb_star"
      )
      withClue("the view is stored under its bare name and verified by a lookup: ")(perLookup should be > 0)
      val commands = refreshCalls.groupBy(_.command).map { case (command, made) => command -> made.size }
      info(s"metastore calls of the REFRESH: ${refreshCalls.size} $commands")
      info(s"get_table by source: ${sources.map(source => source -> tableReads(refreshCalls, source)).toMap}")
      withClue("verifications of the view's own relation: ") {
        tableReads(refreshCalls.filter(_.within(bareName)), "rcb_star") shouldBe perLookup * 2
      }
      assertMvCorrect("rcb_star", star)
    }

    it("reads the catalog entries of its sources in one call where it resolves them all by name") {
      val analysis = analysisReads(Seq(viewed))(viewed)
      // A source registered as a table is answered by the one call; the view is resolved by the analyzer alone.
      val expected = tables.map(_ -> 0).toMap + (viewed -> analysis)
      Seq(locked, bound).foreach { method =>
        withClue(s"get_table reads in $method: ")(readsWithin(refreshCalls, method) shouldBe expected)
        withClue(s"catalog calls for all sources in $method: ") {
          refreshCalls.count(call => call.within(method) && call.command == "get_multi_table") shouldBe 1
        }
      }
    }

    it("reads the constraint facts of its sources in one call, and only to compile a program") {
      def calls(made: Seq[RefreshMetastoreCall]) =
        made.count(call => call.within(facts) && call.command == "get_multi_table")
      // The first refresh replaces the rows of the changed lookups' keys and compiles nothing.
      withClue(s"catalog calls in $facts of a lookup change: ")(calls(refreshCalls) shouldBe 0)

      sql("DELETE FROM rcb_src_events WHERE event_id < 5")
      refreshMv("rcb_events")
      val compiled = metastoreCalls(sql("REFRESH MATERIALIZED VIEW rcb_star"))
      withClue(s"catalog calls for all sources in $facts: ")(calls(compiled) shouldBe 1)
      // The facts read catalog properties, which the one call returns for a view as well.
      withClue(s"get_table reads in $facts: ")(readsWithin(compiled, facts) shouldBe sources.map(_ -> 0).toMap)
      assertMvCorrect("rcb_star", star)
    }
  }
}
