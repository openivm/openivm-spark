package org.openivm.spark.parity

import java.util.UUID

import scala.collection.mutable.ArrayBuffer

import org.apache.logging.log4j.core.appender.AbstractAppender
import org.apache.logging.log4j.core.config.{Configurator, Property}
import org.apache.logging.log4j.core.layout.PatternLayout
import org.apache.logging.log4j.core.{LogEvent, Logger}
import org.apache.logging.log4j.{Level, LogManager}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.{AnalysisException, DataFrame, SparkSession}
import org.openivm.spark.commands.{CommandConcurrencyInjection, SourceRebinding}
import org.openivm.spark.common.{StatementRelations, StatementSnapshots}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** One metastore call: its command, its table, and the OpenIVM methods that made it, innermost first. */
private final case class StatementCatalogCall(command: String, target: String, frames: Vector[String])

/** Pins how often one REFRESH of a view over many upstream views calls the metastore, and that the relations it keeps
  * from one step to the next (`StatementRelations`) never hide a change of what a name means.
  *
  * Every call runs inside Spark's globally synchronized Hive client (`HiveExternalCatalog.withClient`), so concurrent
  * refreshes pay them one after another. The calls are counted against a real (Derby-backed) Hive metastore because
  * only the Hive path emits the audit records that make them observable.
  */
class RefreshStatementCatalogBudgetSpec extends IvmParitySpecBase("refresh-statement-catalog") with CdfMode {

  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.sql.catalogImplementation" -> "hive",
    "spark.hadoop.javax.jdo.option.ConnectionURL" ->
      s"jdbc:derby:memory:refreshstmt${UUID.randomUUID().toString.take(8)};create=true"
  )

  private final class CallAppender(name: String)
      extends AbstractAppender(name, null, PatternLayout.createDefaultLayout(), false, Property.EMPTY_ARRAY) {
    private val calls = ArrayBuffer.empty[StatementCatalogCall]
    override def append(event: LogEvent): Unit = {
      val message = event.getMessage.getFormattedMessage
      val command = message.indexOf("cmd=")
      if (command >= 0) {
        val target = message.indexOf("tbl=")
        val frames = Thread
          .currentThread()
          .getStackTrace
          .toVector
          .filter(f => f.getClassName.startsWith("org.openivm") && !f.getClassName.contains("BudgetSpec"))
          .map(f =>
            f.getClassName.split('.').last.stripSuffix("$") + "." +
              f.getMethodName.replaceAll("^\\$anonfun\\$", "").replaceAll("\\$adapted$", "").replaceAll("\\$\\d+$", "")
          )
        val distinct =
          frames.foldLeft(Vector.empty[String])((kept, f) => if (kept.lastOption.contains(f)) kept else kept :+ f)
        val call = StatementCatalogCall(
          message.substring(command + 4).split("\\s+").head.stripSuffix(":"),
          if (target >= 0) message.substring(target + 4).split("\\s+").head else "",
          distinct
        )
        calls.synchronized(calls += call)
      }
    }
    def read: Vector[StatementCatalogCall] = calls.synchronized(calls.toVector)
  }

  private def metastoreCalls[A](body: => A): Vector[StatementCatalogCall] = {
    val appender = new CallAppender(s"refresh-statement-${UUID.randomUUID()}")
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

  private val CallBudget = 100

  private val lookups = (1 to 10).map(i => s"rsc_lookup_$i")

  // The shape of a transaction view: a fact and an attribute join, over lookups stored as tables and as views.
  private val wide =
    s"""WITH base AS (
       |  SELECT e.event_id, a.account_id, a.path,
       |    LOWER(COALESCE(c.Customer, 'none')) AS customer
       |  FROM default.rsc_events AS e
       |  INNER JOIN (SELECT path, account_id FROM default.rsc_registry WHERE rn = 1) AS a ON e.path = a.path
       |  LEFT JOIN default.rsc_customer AS c ON a.path = c.path)
       |SELECT b.event_id, b.path, b.customer,
       |  ${(1 to 10).map(i => s"COALESCE(l$i.k$i, 1) AS k$i").mkString(", ")},
       |  CAST(COALESCE(u.units, 0.0) AS DOUBLE) AS units
       |FROM base AS b
       |${(1 to 10).map(i => s"LEFT JOIN default.rsc_lookup_$i AS l$i ON b.path = l$i.path").mkString("\n")}
       |LEFT JOIN default.rsc_units AS u ON b.path = u.path""".stripMargin

  override def beforeAll(): Unit = {
    Configurator.setLevel("org.apache.hadoop.hive.metastore.HiveMetaStore.audit", Level.INFO)
    super.beforeAll()
    sql("""CREATE TABLE rsc_src_events USING DELTA AS
          |SELECT id AS event_id, concat('path-', id % 20) AS path FROM range(200)""".stripMargin)
    sql("""CREATE TABLE rsc_src_lookup USING DELTA AS
          |SELECT concat('path-', id) AS path, id + 10 AS k, id AS version,
          |  CAST(id AS DECIMAL(18, 6)) AS units FROM range(18)""".stripMargin)
    val upstreams = Seq(
      "rsc_events" -> "SELECT event_id, path FROM default.rsc_src_events WHERE event_id >= 0",
      "rsc_registry" ->
        """SELECT path, k AS account_id, ROW_NUMBER() OVER (PARTITION BY path ORDER BY version DESC, k) AS rn
          |FROM default.rsc_src_lookup""".stripMargin,
      "rsc_customer" -> "SELECT path, concat('cust-', k) AS Customer FROM default.rsc_src_lookup",
      "rsc_units"    -> "SELECT path, SUM(units) AS units FROM default.rsc_src_lookup GROUP BY path"
    ) ++ lookups.zipWithIndex.map { case (view, i) =>
      view -> s"SELECT path, k AS k${i + 1} FROM default.rsc_src_lookup"
    }
    (upstreams :+ ("rsc_wide" -> wide)).foreach { case (view, query) =>
      sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $query")
    }
    sql("INSERT INTO rsc_src_events SELECT id AS event_id, concat('path-', id % 20) FROM range(200, 220)")
    sql("INSERT INTO rsc_src_lookup VALUES ('path-18', 28, 18, 18.5)")
    upstreams.foreach { case (view, _) => refreshMv(view) }
  }

  describe("a REFRESH of a view over fourteen upstream views") {
    it("analyzes each of them once and then only reads their catalog entries again") {
      val calls = metastoreCalls(sql("REFRESH MATERIALIZED VIEW rsc_wide"))
      assertMvCorrect("rsc_wide", wide)
      def counted(by: StatementCatalogCall => String): Seq[(String, Int)] =
        calls.groupBy(by).toSeq.map { case (key, made) => key -> made.size }.sortBy(-_._2)
      info(s"metastore calls of the REFRESH: ${calls.size} ${counted(_.command)}")
      counted(_.frames.take(4).mkString(" < ")).foreach { case (caller, made) => info(s"$made $caller") }

      // It made 347 when each step looked the names up for itself.
      calls.size should be <= CallBudget
      val analyzed = lookups.map(view => view -> calls.count(c => c.command == "get_table" && c.target == view)).toMap
      withClue("get_table reads of an upstream stored as a table: ") {
        analyzed shouldBe lookups.map(_ -> analysisReads).toMap
      }
    }
  }

  // What one analysis of a table reads, on this Spark version.
  private lazy val analysisReads = metastoreCalls(spark.table("default.rsc_lookup_1")).count(_.command == "get_table")

  /** A STRICT view over a plain table, an upstream view stored as a table and one published through a view, each with a
    * change its next refresh applies.
    */
  private def star(prefix: String): String = {
    sql(s"CREATE TABLE ${prefix}_fact USING DELTA AS SELECT id, id % 5 AS k FROM range(20)")
    sql(s"CREATE TABLE ${prefix}_dim USING DELTA AS SELECT id AS k, id * 10 AS v FROM range(4)")
    val policy = "REFRESH POLICY INCREMENTAL STRICT"
    sql(s"CREATE MATERIALIZED VIEW ${prefix}_stored $policy AS SELECT k, v FROM default.${prefix}_dim")
    sql(s"CREATE MATERIALIZED VIEW ${prefix}_viewed $policy AS SELECT k, v AS Value FROM default.${prefix}_dim")
    val query =
      s"""SELECT f.id, f.k, s.v AS stored, v.Value AS viewed FROM default.${prefix}_fact AS f
         |LEFT JOIN default.${prefix}_stored AS s ON f.k = s.k
         |LEFT JOIN default.${prefix}_viewed AS v ON f.k = v.k""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW ${prefix}_star $policy AS $query")
    sql(s"INSERT INTO ${prefix}_fact VALUES (100, 1)")
    sql(s"INSERT INTO ${prefix}_dim VALUES (4, 40)")
    Seq("stored", "viewed").foreach(view => refreshMv(s"${prefix}_$view"))
    query
  }

  /** The refusal of a refresh of the star of `prefix`, which leaves its rows as they were. */
  private def refused(prefix: String)(refresh: => Unit): String = {
    val version = mvDataVersion(s"${prefix}_star")
    val message = intercept[Exception](refresh).getMessage
    mvDataVersion(s"${prefix}_star") shouldBe version
    message
  }

  private def refreshStar(prefix: String): Unit = refreshMv(s"${prefix}_star")

  private def duringRefresh(prefix: String)(change: => Unit): Unit =
    CommandConcurrencyInjection.withAfterRefreshCollect(change)(refreshStar(prefix))

  describe("a change of what a source name means") {
    it("is noticed between two refreshes") {
      star("bd")
      sql("DROP TABLE bd_stored")
      refused("bd")(refreshStar("bd")) should include("OPENIVM_ORPHANED_REGISTRATION")

      star("br")
      sql("DROP TABLE br_stored")
      sql("CREATE TABLE br_stored USING DELTA AS SELECT id AS k, id AS v FROM range(4)")
      refused("br")(refreshStar("br")) should include("'br_stored' no longer exists")

      star("bv")
      sql("CREATE OR REPLACE VIEW bv_viewed AS SELECT id AS k, id AS Value FROM range(4)")
      refused("bv")(refreshStar("bv")) should include("'bv_viewed' no longer exists")

      val query = star("ba")
      sql("ALTER TABLE ba_fact ADD COLUMNS (note STRING)")
      sql("INSERT INTO ba_fact VALUES (101, 2, 'later')")
      refreshStar("ba")
      assertMvCorrect("ba_star", query)
    }

    it("is noticed while a refresh runs") {
      star("dd")
      refused("dd")(duringRefresh("dd")(sql("DROP TABLE dd_fact"))) should include("no longer a Delta table")

      star("dr")
      refused("dr")(duringRefresh("dr") {
        sql("DROP TABLE dr_fact")
        sql("CREATE TABLE dr_fact USING DELTA AS SELECT id, id % 5 AS k FROM range(500, 520)")
      }) should include("changed physical identity after collection")

      star("du")
      refused("du")(duringRefresh("du") {
        sql("DROP TABLE du_stored")
        sql("CREATE TABLE du_stored USING DELTA AS SELECT id AS k, id AS v FROM range(4)")
      }) should include("changed physical identity after collection")

      star("dv")
      refused("dv")(duringRefresh("dv") {
        sql("CREATE OR REPLACE VIEW dv_viewed AS SELECT k, v AS Value FROM default.dv_stored")
      }) should include("changed physical identity after collection")
    }
  }

  describe("a name a statement reads again") {
    it("is analyzed again only after a change of what it names") {
      sql("CREATE TABLE rsn_a USING DELTA AS SELECT id, 'a' AS g FROM range(3)")
      sql("CREATE TABLE rsn_b USING DELTA AS SELECT id, 'b' AS g FROM range(4)")
      sql("CREATE VIEW rsn_view AS SELECT id, g FROM default.rsn_a")
      val names = Seq("default.rsn_a", "default.rsn_view")

      def read(name: String, session: SparkSession = spark): DataFrame = StatementRelations.table(session, name)
      def analyses(body: => Any): Int = metastoreCalls(body).count(_.command == "get_table")

      StatementSnapshots {
        def follows(change: String)(make: => Unit): Unit = {
          names.foreach(read(_))
          withClue(s"before $change: ")(names.map(name => analyses(read(name))) shouldBe Seq(0, 0))
          make
          names.foreach { name =>
            withClue(s"$name after $change: ") {
              val (now, live) = (read(name), spark.table(name))
              now.schema shouldBe live.schema
              now.collect().toSet shouldBe live.collect().toSet
            }
          }
        }
        follows("an append")(sql("INSERT INTO rsn_a VALUES (10, 'more')"))
        follows("a new column")(sql("ALTER TABLE rsn_a ADD COLUMNS (note STRING)"))
        follows("another location") {
          val other = spark.sessionState.catalog.getTableMetadata(TableIdentifier("rsn_b")).location
          SourceRebinding.repoint(spark, "rsn_a", other)
        }
        follows("a new view definition") {
          sql("CREATE OR REPLACE VIEW rsn_view AS SELECT id, upper(g) AS g FROM default.rsn_b")
        }
        follows("another table of the name") {
          sql("DROP TABLE rsn_b")
          sql("CREATE TABLE rsn_b USING DELTA AS SELECT id, 'new' AS g FROM range(2)")
        }

        withClue("a name without a database, before and after a temporary view shadows it: ") {
          analyses(read("rsn_a")) shouldBe 0
          sql("SELECT 'temporary' AS g").createOrReplaceTempView("rsn_a")
          read("rsn_a").collect().map(_.getString(0)) shouldBe Array("temporary")
          spark.catalog.dropTempView("rsn_a")
          read("rsn_a").schema shouldBe spark.table("default.rsn_a").schema
        }

        // What one session analyzed is not another's, nor another thread's.
        names.foreach(read(_))
        analyses(read(names.head, spark.newSession())) should be > 0
        var elsewhere = Map.empty[String, LogicalPlan]
        val thread    = new Thread(() => elsewhere = StatementRelations.registered(spark, names))
        thread.start()
        thread.join()
        elsewhere shouldBe empty
        StatementRelations.registered(spark, names).keySet shouldBe names.toSet

        sql("DROP VIEW rsn_view")
        StatementRelations.registered(spark, names).keySet shouldBe Set(names.head)
        intercept[AnalysisException](read(names.last))
      }
      withClue("a statement leaves nothing to the next: ")(analyses(read(names.head)) should be > 0)
    }
  }
}
