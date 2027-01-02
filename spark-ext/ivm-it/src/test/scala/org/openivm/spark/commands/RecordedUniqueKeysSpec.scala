package org.openivm.spark.commands

import java.util.UUID

import scala.collection.mutable.ArrayBuffer
import scala.jdk.CollectionConverters._

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.apache.logging.log4j.core.appender.AbstractAppender
import org.apache.logging.log4j.core.config.{Configurator, Property}
import org.apache.logging.log4j.core.layout.PatternLayout
import org.apache.logging.log4j.core.{LogEvent, Logger}
import org.apache.logging.log4j.{Level, LogManager}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{MvCatalog, MvMetadata}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** Pins what a statement reads to learn the unique keys of the views its definition reads.
  *
  * `INCREMENTAL STRICT` accepts a window whose ordering is total by a key of its input, and an upstream view's keys
  * are among those. Proving them from the upstream's definition analyzes that definition, and the definitions of
  * the views it reads, level by level, for every CREATE and EXPLAIN over it: a statement deep in a DAG then reads
  * the metastore for every view above it, inside Spark's globally synchronized Hive client. CREATE records the keys
  * it proves, and a statement over the view reads that record while the view and the views it was proved from are
  * the ones that were created then.
  *
  * The reads are counted against a real (Derby-backed) Hive metastore because only the Hive path emits the audit
  * records that make them observable.
  */
class RecordedUniqueKeysSpec extends IvmParitySpecBase("recorded-unique-keys") with CdfMode {

  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.sql.catalogImplementation" -> "hive",
    "spark.hadoop.javax.jdo.option.ConnectionURL" ->
      s"jdbc:derby:memory:recordedkeys${UUID.randomUUID().toString.take(8)};create=true"
  )

  private val json = new ObjectMapper()

  // One row per k: the latest by t, ties broken by the whole row.
  private val latest =
    "WITH ranked AS (SELECT *, ROW_NUMBER() OVER (PARTITION BY k ORDER BY t DESC, struct(*)) AS rn FROM ruk_src) " +
      "SELECT k, t, v, w FROM ranked WHERE rn = 1"

  // Total only when k is unique in the upstream.
  private def byValue(upstream: String): String =
    "WITH byv AS (SELECT *, ROW_NUMBER() OVER (PARTITION BY v ORDER BY t DESC, k) AS rn " +
      s"FROM $upstream) SELECT k, t, v, w FROM byv WHERE rn = 1"

  /** Records the table of every `get_table` a thread issues while it proves unique keys. */
  private final class ProofAppender(name: String)
      extends AbstractAppender(name, null, PatternLayout.createDefaultLayout(), false, Property.EMPTY_ARRAY) {
    private val tables = ArrayBuffer.empty[String]
    override def append(event: LogEvent): Unit = {
      val message = event.getMessage.getFormattedMessage
      val table   = message.indexOf("tbl=")
      // The embedded metastore logs the read on the thread that asked for it.
      def proving = Thread.currentThread().getStackTrace.exists(_.getClassName.startsWith(classOf[UniqueKeys].getName))
      if (message.contains("cmd=get_table ") && table >= 0 && proving)
        tables.synchronized(tables += message.substring(table + 4).split("\\s+").head)
    }
    def read: Vector[String] = tables.synchronized(tables.toVector)
  }

  private def proofReads[A](body: => A): (A, Set[String]) = {
    val appender = new ProofAppender(s"recorded-keys-${UUID.randomUUID()}")
    val root     = LogManager.getRootLogger.asInstanceOf[Logger]
    appender.start()
    root.addAppender(appender)
    try {
      val result = body
      (result, appender.read.toSet)
    } finally {
      root.removeAppender(appender)
      appender.stop()
    }
  }

  private def create(view: String, query: String): Unit =
    sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $query")

  private def explain(view: String, query: String): JsonNode =
    json.readTree(
      sql(s"EXPLAIN CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $query")
        .head()
        .getAs[String]("explain")
    )

  private def writtenFindings(query: String): Seq[String] =
    TieOrder.findings(spark, sql(query).queryExecution.analyzed).map(_.code)

  private def row(view: String): MvMetadata =
    MvCatalog.lookupReadOnly(spark, TableIdentifier(view)).getOrElse(fail(s"$view has no catalog row"))

  private def record(view: String): JsonNode =
    json.readTree(row(view).properties.getOrElse(UniqueKeys.RecordedKey, fail(s"$view records no keys")))

  /** Runs `body` with the rows of `views` changed by `change`, and puts the rows back. */
  private def withRows[A](views: Seq[String])(change: MvMetadata => MvMetadata)(body: => A): A = {
    val rows = views.map(row)
    rows.foreach(meta => MvCatalog.upsert(spark, change(meta)))
    try body
    finally rows.foreach(MvCatalog.upsert(spark, _))
  }

  override def beforeAll(): Unit = {
    Configurator.setLevel("org.apache.hadoop.hive.metastore.HiveMetaStore.audit", Level.INFO)
    super.beforeAll()
    sql("CREATE TABLE ruk_src (k INT, t INT, v STRING, w DOUBLE) USING DELTA")
    sql("INSERT INTO ruk_src VALUES (1, 1, 'a', 1.0), (2, 1, 'a', 2.0), (2, 2, 'b', 3.0)")
    create("ruk_latest", latest)
    // dbt names a view it creates without its database; both forms of row are read.
    create("default.ruk_second", "SELECT k, t, v, w FROM default.ruk_latest")
    create("ruk_third", "SELECT k, t, v, w FROM default.ruk_second")
  }

  describe("the unique keys of an upstream view") {
    def emptyRecord(view: String): Unit = {
      val meta  = row(view)
      val proof = json.readTree(meta.properties(UniqueKeys.RecordedKey))
      proof.get("keys").elements().asScala.toSeq.map(_.elements().asScala.toSeq.map(_.asText())) should contain(
        Seq("k")
      )
      proof.get("keys").asInstanceOf[com.fasterxml.jackson.databind.node.ArrayNode].removeAll()
      MvCatalog.upsert(spark, meta.copy(properties = meta.properties.updated(UniqueKeys.RecordedKey, proof.toString)))
    }

    it("recovers a missing recorded key from both joined definitions without changing the upstream registration") {
      val changes = "ruk_changes"
      val left    = "ruk_changes_latest"
      val middle  = "ruk_joined"
      val reader  = "ruk_joined_reader"
      sql(s"CREATE TABLE $changes (k INT,t INT,v STRING,w DOUBLE) USING DELTA")
      sql(s"INSERT INTO $changes VALUES (1,1,'x',1D),(2,2,'x',2D)")
      create(left, latest.replace("ruk_src", changes))
      create(middle, s"SELECT a.k,a.t,a.v,b.w FROM $left a JOIN default.ruk_latest b ON a.k=b.k")
      emptyRecord(middle)
      val before = record(middle)
      val query  = byValue(middle)
      explain("ruk_joined_explain", query).get("eligible").asBoolean() shouldBe true
      create(reader, query)
      record(middle) shouldBe before
      assertMvCorrect(reader, query)
      sql(s"INSERT INTO $changes VALUES (1,5,'x',7D)")
      Seq(left, middle, reader).foreach(refreshMv)
      assertMvCorrect(reader, query)
      create("ruk_keyless", "SELECT * FROM ruk_src")
      val keyless = sql(byValue("ruk_keyless")).queryExecution.analyzed
      TieOrder.findings(spark, keyless).map(_.code) should contain(TieOrder.WindowCode)
    }

    it("rebuilds a missing recorded key by dropping and recreating the middle view and reader") {
      val middle     = "ruk_rebuild_middle"
      val reader     = "ruk_rebuild_reader"
      val definition = "SELECT k,t,v,w FROM default.ruk_latest"
      val query      = byValue(middle)
      create(middle, definition)
      create(reader, query)
      emptyRecord(middle)
      sql(s"DROP MATERIALIZED VIEW $middle CASCADE").collect()
      spark.catalog.tableExists(reader) shouldBe false
      create(middle, definition)
      create(reader, query)
      assertMvCorrect(reader, query)
    }

    it("does not refuse a complete authored order or publish a key record after an optional lookup fails") {
      val query    = latest.replace("ruk_src", "default.ruk_latest")
      val name     = "ruk_optional_lookup"
      var failures = 0
      UniqueKeys.beforeLookupForTesting.withValue(Some { id =>
        if (id.table == "ruk_latest" && failures == 0) {
          failures += 1
          throw new IllegalStateException("test lookup timeout")
        }
      }) { create(name, query) }
      failures shouldBe 1
      row(name).properties.contains(UniqueKeys.RecordedKey) shouldBe false
      assertMvCorrect(name, query)
      create("ruk_after_optional_lookup", query)
      val healthy = record("ruk_after_optional_lookup").get("keys")
      healthy.elements().asScala.map(_.elements().asScala.map(_.asText()).toList).toSet should contain(List("k"))
    }

    it("does not blame an unrelated lookup for a genuinely ambiguous sibling window") {
      val complete  = latest.replace("ruk_src", "default.ruk_latest")
      val ambiguous = byValue("default.ruk_src")
      val plan      = sql(s"SELECT * FROM ($complete) l UNION ALL SELECT * FROM ($ambiguous) r").queryExecution.analyzed
      var failures  = 0
      val findings = UniqueKeys.beforeLookupForTesting.withValue(Some { id =>
        if (id.table == "ruk_latest") {
          failures += 1
          throw new IllegalStateException("unrelated lookup unavailable")
        }
      }) { TieOrder.findings(spark, plan) }
      failures should be > 0
      findings.map(_.code) shouldBe Seq(TieOrder.WindowCode)
    }

    it("retries a failed lookup for a required window key before refusing CREATE") {
      val query    = byValue("default.ruk_latest")
      val name     = "ruk_required_lookup"
      var attempts = 0
      UniqueKeys.beforeLookupForTesting.withValue(Some { id =>
        if (id.table == "ruk_latest") {
          attempts += 1
          if (attempts == 1) throw new IllegalStateException("test lookup timeout")
        }
      }) { create(name, query) }
      attempts should be >= 2
      row(name).properties.contains(UniqueKeys.RecordedKey) shouldBe false
      assertMvCorrect(name, query)
    }

    it("distinguishes an absent registration from a failed upstream key read") {
      val reader  = spark.newSession()
      val catalog = java.nio.file.Paths.get(warehouseDir, "key-read-catalog")
      reader.conf.set("spark.openivm.catalog.backend", "delta")
      reader.conf.set("spark.openivm.catalog.path", catalog.toUri.toString)
      val absent = sql("SELECT * FROM default.ruk_latest").queryExecution.analyzed
      UniqueKeys.recordedProperties(reader, row("ruk_latest"), absent, new UniqueKeys.Memo) shouldBe empty
      val plan = sql(byValue("default.ruk_src")).queryExecution.analyzed
      TieOrder.findings(reader, plan).map(_.code) should contain(TieOrder.WindowCode)
      reader
        .sql("SELECT 'default.ruk_src' AS name FROM range(2)")
        .write
        .format("delta")
        .save(catalog.resolve("mv_metadata").toString)
      val failures = TieOrder.findings(reader, plan)
      failures.map(_.code) shouldBe Seq(TieOrder.UnreadKeyCode)
      failures.head.message should include("while proving unique keys")
      failures.head.message should include("Duplicate MV registration for default.ruk_src")
    }

    it("are recorded by its CREATE with the views they were proved from") {
      val recorded = record("ruk_third")
      recorded.get("keys").elements().asScala.toSeq.map(_.elements().asScala.toSeq.map(_.asText())) should contain(
        Seq("k")
      )
      recorded.get("from").elements().asScala.toSeq.map(_.get(1).asText()).toSet shouldBe Set(
        "ruk_latest",
        "ruk_second"
      )
      record("ruk_latest").get("from").size() shouldBe 0
    }

    it("are read from the record by an EXPLAIN and a CREATE over the view, which analyze no definition for them") {
      val (explained, explainReads) = proofReads(explain("ruk_down", byValue("default.ruk_third")))
      withClue(s"${explained.get("blockers")}: ")(explained.get("eligible").asBoolean() shouldBe true)
      explained.get("tie_dependent").asBoolean() shouldBe false
      sql("DROP TABLE IF EXISTS ruk_down")
      val (_, createReads) = proofReads(create("ruk_down", byValue("default.ruk_third")))
      info(s"tables read to prove unique keys: EXPLAIN $explainReads, CREATE $createReads")
      withClue("tables the EXPLAIN read to prove keys: ")(
        explainReads.filterNot(_.startsWith("ruk_third")) shouldBe empty
      )
      // Its locks hold the view it reads, which it verified when it admitted it.
      withClue("tables the CREATE read to prove keys: ")(createReads shouldBe empty)
      writtenFindings(byValue("default.ruk_third")) shouldBe empty
      assertMvCorrect("ruk_down", byValue("default.ruk_third"))
    }

    it("are proved from the definitions again once a view they were proved from has another definition") {
      // The first view no longer keeps one row per k, as after a DROP and a CREATE with this definition.
      withRows(Seq("ruk_latest"))(_.copy(querySql = "SELECT k, t, v, w FROM default.ruk_src")) {
        val (explained, reads) = proofReads(explain("ruk_other", byValue("default.ruk_third")))
        writtenFindings(byValue("default.ruk_third")) shouldBe Seq(TieOrder.WindowCode)
        explained.get("eligible").asBoolean() shouldBe true
        explained.get("tie_dependent").asBoolean() shouldBe false
        reads should contain allOf ("ruk_second", "ruk_latest")
      }
      sql("DROP TABLE IF EXISTS ruk_other")
      writtenFindings(byValue("default.ruk_third")) shouldBe empty
      explain("ruk_other", byValue("default.ruk_third")).get("eligible").asBoolean() shouldBe true
      sql("DROP TABLE IF EXISTS ruk_other")
    }

    it("are proved from the definitions again once a view they were proved from was created again") {
      withRows(Seq("ruk_second")) { meta =>
        meta.copy(properties = meta.properties + (MvMetadata.CreateRefreshIdKey -> UUID.randomUUID().toString))
      } {
        val (explained, reads) = proofReads(explain("ruk_again", byValue("default.ruk_third")))
        writtenFindings(byValue("default.ruk_third")) shouldBe empty
        explained.get("eligible").asBoolean() shouldBe true
        // The first view's record names no other view, so its definition is not analyzed.
        reads should contain("ruk_latest")
        reads should not contain "ruk_src"
      }
      sql("DROP TABLE IF EXISTS ruk_again")
    }

    it("rechecks a join's unique key when an ordinary Spark view stops being a singleton") {
      sql("CREATE TABLE ruk_weights (w DOUBLE) USING DELTA")
      sql("INSERT INTO ruk_weights VALUES (1.0), (1.0)")
      sql("CREATE VIEW ruk_singleton AS SELECT max(w) AS w FROM ruk_weights")
      val query = "SELECT a.k, a.t, a.v, b.w FROM ruk_latest a CROSS JOIN ruk_singleton b"
      sql(s"CREATE MATERIALIZED VIEW ruk_join REFRESH POLICY FULL AS $query")
      val consumer = byValue("ruk_join")
      writtenFindings(consumer) shouldBe empty
      create("ruk_before", consumer)
      assertMvCorrect("ruk_before", consumer)

      // Equal weights make both tied outputs identical, but k no longer uniquely identifies a joined row.
      sql("CREATE OR REPLACE VIEW ruk_singleton AS SELECT w FROM ruk_weights")
      sql("INSERT INTO ruk_weights VALUES (1.0)")
      sql("REFRESH MATERIALIZED VIEW ruk_join")
      assertMvCorrect("ruk_join", query)
      sql("REFRESH MATERIALIZED VIEW ruk_before")
      assertMvCorrect("ruk_before", consumer)

      val explained = explain("ruk_after", consumer)
      writtenFindings(consumer) shouldBe Seq(TieOrder.WindowCode)
      explained.get("eligible").asBoolean() shouldBe true
      explained.get("tie_dependent").asBoolean() shouldBe false
    }

    it("are proved from the definitions of views created before the record") {
      withRows(Seq("ruk_latest", "ruk_second", "ruk_third")) { meta =>
        meta.copy(properties = meta.properties - UniqueKeys.RecordedKey)
      } {
        val (explained, reads) = proofReads(explain("ruk_older", byValue("default.ruk_third")))
        writtenFindings(byValue("default.ruk_third")) shouldBe empty
        explained.get("eligible").asBoolean() shouldBe true
        reads should contain allOf ("ruk_second", "ruk_latest", "ruk_src")
      }
      sql("DROP TABLE IF EXISTS ruk_older")
    }

    it("avoid reanalyzing a deep chain while preserving the same proof without records") {
      create("ruk_fourth", "SELECT k, t, v, w FROM default.ruk_third")
      create("ruk_fifth", "SELECT k, t, v, w FROM default.ruk_fourth")
      val (recorded, cachedReads) = proofReads(explain("ruk_deep", byValue("default.ruk_fifth")))
      writtenFindings(byValue("default.ruk_fifth")) shouldBe empty
      cachedReads should not contain "ruk_src"
      sql("DROP TABLE IF EXISTS ruk_deep")
      withClue(s"${recorded.get("blockers")}: ")(recorded.get("eligible").asBoolean() shouldBe true)
      withRows(Seq("ruk_latest", "ruk_second", "ruk_third", "ruk_fourth", "ruk_fifth")) { meta =>
        meta.copy(properties = meta.properties - UniqueKeys.RecordedKey)
      } {
        val (derived, reads) = proofReads(explain("ruk_deep", byValue("default.ruk_fifth")))
        writtenFindings(byValue("default.ruk_fifth")) shouldBe empty
        derived.get("eligible").asBoolean() shouldBe true
        reads should contain allOf ("ruk_fourth", "ruk_second", "ruk_src")
      }
      sql("DROP TABLE IF EXISTS ruk_deep")
    }
  }
}
