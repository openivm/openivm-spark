package org.openivm.spark.parity

import java.util.UUID

import scala.collection.mutable.ArrayBuffer

import org.apache.logging.log4j.core.appender.AbstractAppender
import org.apache.logging.log4j.core.config.{Configurator, Property}
import org.apache.logging.log4j.core.layout.PatternLayout
import org.apache.logging.log4j.core.{LogEvent, Logger}
import org.apache.logging.log4j.{Level, LogManager}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{MvCatalog, MvMetadata}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** Pins how often a refresh verifies the relation of an upstream view whose row is stored under a bare name.
  *
  * A view created by its bare name, as dbt creates every model, is looked up through `MvCatalog.legacyMatches`, which
  * reads the session catalog and analyzes the relation. Every one of those metastore reads runs inside Spark's
  * globally synchronized Hive client (`HiveExternalCatalog.withClient`), so concurrent refreshes pay them one after
  * another. A refresh holds the refresh lock of each upstream it looks up, and verifies those stored as tables together,
  * over one reading of their catalog entries.
  *
  * The reads are counted against a real (Derby-backed) Hive metastore because only the Hive path emits the audit
  * records that make them observable.
  */
class LegacyRegistrationBudgetSpec extends IvmParitySpecBase("legacy-registration-budget") with CdfMode {

  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.sql.catalogImplementation" -> "hive",
    "spark.hadoop.javax.jdo.option.ConnectionURL" ->
      s"jdbc:derby:memory:legacyreg${UUID.randomUUID().toString.take(8)};create=true"
  )

  private val upstreams = Seq("lrb_events", "lrb_customer", "lrb_tier")

  private val star =
    """SELECT e.event_id, e.amount, LOWER(COALESCE(c.customer, 'none')) AS customer,
      |  UPPER(COALESCE(t.tier, 'unknown')) AS tier
      |FROM lrb_events AS e
      |LEFT JOIN lrb_customer AS c ON e.path = c.path
      |LEFT JOIN lrb_tier AS t ON e.path = t.path""".stripMargin

  /** Records the table of every `get_table` a thread issues from inside `MvCatalog.legacyMatches`. */
  private final class VerificationAppender(name: String)
      extends AbstractAppender(name, null, PatternLayout.createDefaultLayout(), false, Property.EMPTY_ARRAY) {
    private val tables = ArrayBuffer.empty[String]
    override def append(event: LogEvent): Unit = {
      val message = event.getMessage.getFormattedMessage
      val table   = message.indexOf("tbl=")
      // The embedded metastore logs the read on the thread that asked for it.
      def verifying = Thread.currentThread().getStackTrace.exists { frame =>
        frame.getClassName.startsWith(MvCatalog.getClass.getName) && frame.getMethodName.contains("legacyMatches")
      }
      if (message.contains("cmd=get_table ") && table >= 0 && verifying)
        tables.synchronized(tables += message.substring(table + 4).split("\\s+").head)
    }
    def read: Vector[String] = tables.synchronized(tables.toVector)
  }

  private def verifications[A](body: => A): (A, Vector[String]) = {
    val appender = new VerificationAppender(s"legacy-registration-${UUID.randomUUID()}")
    val root     = LogManager.getRootLogger.asInstanceOf[Logger]
    appender.start()
    root.addAppender(appender)
    try {
      val result = body
      (result, appender.read)
    } finally {
      root.removeAppender(appender)
      appender.stop()
    }
  }

  private def row(view: String): MvMetadata =
    MvCatalog.lookup(spark, TableIdentifier(view)).getOrElse(fail(s"$view has no catalog row"))

  override def beforeAll(): Unit = {
    Configurator.setLevel("org.apache.hadoop.hive.metastore.HiveMetaStore.audit", Level.INFO)
    super.beforeAll()
    sql("CREATE DATABASE lrb_other")
    sql("""CREATE TABLE lrb_src_events USING DELTA AS
          |SELECT id AS event_id, concat('path-', id % 20) AS path, CAST(id % 7 AS INT) AS amount
          |FROM range(200)""".stripMargin)
    sql("""CREATE TABLE lrb_src_capacity USING DELTA AS
          |SELECT concat('path-', id) AS path, concat('cust-', id % 5) AS customer FROM range(18)""".stripMargin)
    sql("""CREATE TABLE lrb_src_product USING DELTA AS
          |SELECT concat('path-', id) AS path, concat('tier', id % 3) AS tier FROM range(16)""".stripMargin)
    Seq(
      "lrb_events"   -> "SELECT event_id, path, amount FROM lrb_src_events WHERE amount >= 0",
      "lrb_customer" -> "SELECT path, customer FROM lrb_src_capacity",
      "lrb_tier"     -> "SELECT path, tier FROM lrb_src_product",
      "lrb_star"     -> star
    ).foreach { case (view, query) =>
      sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $query")
    }
  }

  describe("a refresh over upstream views stored under bare names") {
    it("verifies the relations of its upstreams without looking each of them up") {
      sql("""INSERT INTO lrb_src_events
            |SELECT id, concat('path-', id % 20), CAST(id % 7 AS INT) FROM range(1000, 1012)""".stripMargin)
      sql("UPDATE lrb_src_capacity SET customer = 'cust-9' WHERE path IN ('path-3', 'path-4')")
      sql("UPDATE lrb_src_product SET tier = 'tier9' WHERE path = 'path-5'")
      upstreams.foreach(refreshMv)

      // What one lookup reads to verify the relation, on this Spark version.
      val perLookup = upstreams.map { upstream =>
        val (_, read) = verifications(row(upstream))
        upstream -> read.count(_.startsWith(upstream))
      }.toMap
      withClue(s"each upstream is stored under its bare name and verified by a lookup: $perLookup: ") {
        all(perLookup.values) should be > 0
      }

      val (_, read) = verifications(refreshMv("lrb_star"))
      val inRefresh = upstreams.map(upstream => upstream -> read.count(_.startsWith(upstream))).toMap
      info(s"get_table reads to verify a relation: $perLookup; in the refresh: $inRefresh")
      withClue(s"verifications in the refresh, ${read.mkString(", ")}: ")(
        inRefresh shouldBe upstreams.map(_ -> 0).toMap
      )
      assertMvCorrect("lrb_star", star)
    }

    it("verifies a relation again for another row, database, thread or refresh") {
      val customer = MvCatalog.qualifiedName(spark, TableIdentifier("lrb_customer"))
      val tier     = MvCatalog.qualifiedName(spark, TableIdentifier("lrb_tier"))
      val meta     = row("lrb_customer")
      val other    = row("lrb_tier")
      def verified(stored: MvMetadata, relation: TableIdentifier = customer): (Option[Boolean], Vector[String]) =
        verifications(MvCatalog.legacyMatchesHeld(spark, relation, stored))

      MvCatalog.verifyingLegacyRegistrationsOnce {
        val (first, firstRead) = verified(meta)
        first shouldBe Some(true)
        firstRead should not be empty
        val (again, againRead) = verified(meta)
        again shouldBe Some(true)
        againRead shouldBe empty

        // A different path is not this registration. Replaced storage still owns the name, but is verified anew.
        val (moved, movedRead) = verified(meta.copy(location = other.location))
        moved shouldBe Some(false)
        movedRead should not be empty
        val replaced = meta.copy(properties = meta.properties + (MvMetadata.TargetDeltaTableIdKey -> "another-table"))
        val (held, checked) = verified(replaced)
        held shouldBe Some(true)
        checked should not be empty
        verified(replaced)._2 shouldBe empty
        // Nor does the row belong to a database that has no relation of its name.
        verified(meta, TableIdentifier("lrb_customer", Some("lrb_other")))._1 shouldBe None

        // Another thread does not hold this refresh's locks.
        var elsewhere = Option.empty[(Option[Boolean], Vector[String])]
        val thread = new Thread(new Runnable {
          override def run(): Unit = elsewhere = Some(verified(meta))
        })
        thread.start()
        thread.join()
        elsewhere.map(_._1) shouldBe Some(Some(true))
        elsewhere.toSeq.flatMap(_._2) should not be empty

        // A nested refresh starts from nothing, and what it verified ends with its locks.
        MvCatalog.verifyingLegacyRegistrationsOnce {
          verified(meta)._2 should not be empty
          verified(other, tier)._2 should not be empty
          verified(other, tier)._2 shouldBe empty
        }
        verified(other, tier)._2 should not be empty
      }

      // Outside a refresh every lookup verifies the relation.
      val (after, afterRead) = verified(meta)
      after shouldBe Some(true)
      afterRead should not be empty
    }
  }
}
