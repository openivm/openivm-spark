package org.openivm.spark.parity

import java.util.UUID

import scala.collection.mutable.ArrayBuffer

import org.apache.logging.log4j.core.appender.AbstractAppender
import org.apache.logging.log4j.core.config.{Configurator, Property}
import org.apache.logging.log4j.core.layout.PatternLayout
import org.apache.logging.log4j.core.{LogEvent, Logger}
import org.apache.logging.log4j.{Level, LogManager}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.MvCatalog
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** One metastore call a statement made: its command, its table, and the methods under watch that made it. */
private final case class MetastoreCall(command: String, table: String, within: Set[String]) {
  def verifying: Boolean = within("legacyMatches")
}

/** Pins how often one CREATE reads the metastore for the sources and upstream views it reads.
  *
  * A view created by its bare name, as dbt creates every model, is looked up through `MvCatalog.legacyMatches`.
  * Every metastore read runs inside Spark's globally synchronized Hive client (`HiveExternalCatalog.withClient`),
  * so concurrent CREATEs pay them one after another while the executors idle. A CREATE verifies the relation of
  * each upstream once to discover the locks it takes and once more under them. One verification analyzes the relation
  * once, or compares the live catalog entry with the one the statement's analysis was built from. It does not resolve by name again a source whose relation or Delta identity it already holds.
  *
  * The reads are counted against a real (Derby-backed) Hive metastore because only the Hive path emits the audit
  * records that make them observable.
  */
class CreateCatalogBudgetSpec extends IvmParitySpecBase("create-catalog-budget") with CdfMode {

  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.sql.catalogImplementation" -> "hive",
    "spark.hadoop.javax.jdo.option.ConnectionURL" ->
      s"jdbc:derby:memory:createbudget${UUID.randomUUID().toString.take(8)};create=true"
  )

  private val upstreams = Seq("ccb_events", "ccb_customer", "ccb_tier")
  private val sources   = upstreams :+ "ccb_src_region"

  /** The verification of a bare-name row, the input defaults of a CREATE and its direct dependency map. */
  private val watched =
    Set("legacyMatches", "requireNoChangeFeedOutputs", "implicitDeclarations", "resolveDirectMvDependencies")

  // Sources are named with their database, as dbt names them.
  private val star =
    """SELECT e.event_id, e.amount, LOWER(COALESCE(c.customer, 'none')) AS customer,
      |  UPPER(COALESCE(t.tier, 'unknown')) AS tier, r.region
      |FROM default.ccb_events AS e
      |LEFT JOIN default.ccb_customer AS c ON e.path = c.path
      |LEFT JOIN default.ccb_tier AS t ON e.path = t.path
      |LEFT JOIN default.ccb_src_region AS r ON e.path = r.path""".stripMargin

  private final class CallAppender(name: String)
      extends AbstractAppender(name, null, PatternLayout.createDefaultLayout(), false, Property.EMPTY_ARRAY) {
    private val calls = ArrayBuffer.empty[MetastoreCall]
    override def append(event: LogEvent): Unit = {
      val message = event.getMessage.getFormattedMessage
      val command = message.indexOf("cmd=")
      if (command >= 0) {
        val table = message.indexOf("tbl=")
        // The embedded metastore logs the call on the thread that made it.
        val methods = Thread.currentThread().getStackTrace.map(_.getMethodName)
        val call = MetastoreCall(
          message.substring(command + 4).split("\\s+").head.stripSuffix(":"),
          if (table >= 0) message.substring(table + 4).split("\\s+").head else "",
          watched.filter(method => methods.exists(_.contains(method)))
        )
        calls.synchronized(calls += call)
      }
    }
    def read: Vector[MetastoreCall] = calls.synchronized(calls.toVector)
  }

  private def metastoreCalls[A](body: => A): Vector[MetastoreCall] = {
    val appender = new CallAppender(s"create-catalog-${UUID.randomUUID()}")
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

  private def tableReads(calls: Seq[MetastoreCall], table: String): Int =
    calls.count(call => call.command == "get_table" && call.table == table)

  override def beforeAll(): Unit = {
    Configurator.setLevel("org.apache.hadoop.hive.metastore.HiveMetaStore.audit", Level.INFO)
    super.beforeAll()
    sql("""CREATE TABLE ccb_src_events USING DELTA AS
          |SELECT id AS event_id, concat('path-', id % 20) AS path, CAST(id % 7 AS INT) AS amount
          |FROM range(200)""".stripMargin)
    sql("""CREATE TABLE ccb_src_capacity USING DELTA AS
          |SELECT concat('path-', id) AS path, concat('cust-', id % 5) AS customer FROM range(18)""".stripMargin)
    sql("""CREATE TABLE ccb_src_product USING DELTA AS
          |SELECT concat('path-', id) AS path, concat('tier', id % 3) AS tier FROM range(16)""".stripMargin)
    sql("""CREATE TABLE ccb_src_region USING DELTA AS
          |SELECT concat('path-', id) AS path, concat('region', id % 3) AS region FROM range(16)""".stripMargin)
    Seq(
      "ccb_events"   -> "SELECT event_id, path, amount FROM default.ccb_src_events WHERE amount >= 0",
      "ccb_customer" -> "SELECT path, customer FROM default.ccb_src_capacity",
      "ccb_tier"     -> "SELECT path, tier FROM default.ccb_src_product"
    ).foreach { case (view, query) =>
      sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $query")
    }
  }

  /** What analyzing each of `tables` reads, on this Spark version. */
  private def analysisReads(tables: Seq[String]): Map[String, Int] =
    tables.map { table =>
      table -> tableReads(metastoreCalls(spark.table(s"default.$table").queryExecution.analyzed), table)
    }.toMap

  private lazy val createCalls =
    metastoreCalls(sql(s"CREATE MATERIALIZED VIEW ccb_star REFRESH POLICY INCREMENTAL STRICT AS $star"))

  describe("a CREATE over upstream views stored under bare names") {
    it("verifies the relation of each upstream once before its locks and once under them") {
      val perAnalysis = analysisReads(upstreams)
      val perLookup = upstreams.map { upstream =>
        val calls = metastoreCalls {
          MvCatalog.lookup(spark, TableIdentifier(upstream)).getOrElse(fail(s"$upstream has no catalog row"))
        }
        upstream -> tableReads(calls.filter(_.verifying), upstream)
      }.toMap
      withClue(s"each upstream is stored under its bare name and verified by a lookup: $perLookup: ") {
        all(perLookup.values) should be > 0
      }
      withClue("a lookup verifies the relation by analyzing it once: ")(perLookup shouldBe perAnalysis)

      val inCreate = upstreams.map(upstream => upstream -> tableReads(createCalls.filter(_.verifying), upstream)).toMap
      val commands = createCalls.groupBy(_.command).map { case (command, made) => command -> made.size }
      val tables   = sources.map(table => table -> tableReads(createCalls, table)).toMap
      info(s"metastore calls of the CREATE: ${createCalls.size} $commands; get_table by source: $tables")
      info(s"get_table reads to verify a relation: $perLookup; in the CREATE: $inCreate")
      withClue("verifications in the CREATE by an analysis: ")(inCreate shouldBe perLookup)
      withClue("verifications in the CREATE by the live entry of an earlier analysis: ") {
        createCalls.count(call => call.command == "get_multi_table" && call.verifying) shouldBe upstreams.size
      }
      assertMvCorrect("ccb_star", star)
    }

    it("resolves no source by name for its input defaults or its dependency map") {
      val perAnalysis = analysisReads(sources)
      def reads(method: String): Map[String, Int] =
        sources.map(source => source -> tableReads(createCalls.filter(_.within(method)), source)).toMap
      // The output check fills StatementSnapshots before the defaults read the analyzed relations.
      withClue("reads for the output check: ")(reads("requireNoChangeFeedOutputs") shouldBe perAnalysis)
      withClue("reads for the input defaults: ")(reads("implicitDeclarations") shouldBe sources.map(_ -> 0).toMap)
      // The dependency map matches the Delta identities the CREATE snapshots captured.
      withClue("reads for the dependency map: ") {
        reads("resolveDirectMvDependencies") shouldBe sources.map(_ -> 0).toMap
      }
    }
  }
}
