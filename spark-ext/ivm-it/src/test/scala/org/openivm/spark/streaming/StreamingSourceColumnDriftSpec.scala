package org.openivm.spark.streaming

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.node.ObjectNode
import org.apache.spark.sql.streaming.{StreamingQuery, StreamingQueryException}
import org.openivm.spark.commands.CreateStreamingTableCommand
import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, InterceptMode, IvmParityMode, IvmParitySpecBase}

import java.io.File
import java.nio.charset.StandardCharsets
import java.util.concurrent.TimeUnit

/** A streaming table and its readers keep running across source edits of columns the stream does not read, and of
  * column comments (#297). A change to a column it reads still needs a rebuild.
  */
abstract class StreamingSourceColumnDriftCases extends IvmParitySpecBase("stream-column-drift") {
  self: IvmParityMode =>

  override protected def extraSparkConf: Map[String, String] =
    Map(FeatureGate.StreamingCheckpointArchiveUriKey -> new File(warehouseDir, "archive").toURI.toString)

  override def afterAll(): Unit =
    try if (spark != null) spark.streams.active.foreach(_.stop())
    finally super.afterAll()

  private val mapped  = "'delta.columnMapping.mode'='name', 'delta.minReaderVersion'='2', 'delta.minWriterVersion'='5'"
  private val differs = "has a different semantic definition"
  private val feeds   = Seq("log", "cdf")

  private def source(name: String): Unit = {
    spark
      .sql(
        s"CREATE TABLE $name (id INT, value STRING, note STRING) USING DELTA " +
          s"TBLPROPERTIES ('delta.enableChangeDataFeed'='true', $mapped)"
      )
      .collect()
    spark.sql(s"INSERT INTO $name VALUES (1, 'a', 'x'), (2, 'b', 'y')").collect()
  }

  private def declaration(target: String, source: String, feed: Option[String], options: String = ""): String =
    s"CREATE STREAMING TABLE $target OPTIONS ('trigger'='availableNow'$options) " +
      "TBLPROPERTIES ('delta.enableChangeDataFeed'='true') " +
      s"AS SELECT id, value FROM STREAM($source)${feed.fold("")(mode => s" WITH ('changeFeedMode'='$mode')")}"

  private def run(ddl: String): Unit = {
    spark.streams.resetTerminated()
    sql(ddl).collect()
    spark.streams.awaitAnyTermination(TimeUnit.MINUTES.toMillis(3)) shouldBe true
  }

  private def refused(ddl: String): Unit = intercept[Exception](run(ddl)).getMessage should include(differs)

  private def edit(source: String, statements: String*): Unit =
    statements.foreach(statement => spark.sql(statement.replace("$src", source)).collect())

  private def insert(source: String, id: Int): Unit =
    spark.sql(s"INSERT INTO $source (id, value) VALUES ($id, 'v$id')").collect()

  private def ids(table: String): Seq[Int] = spark.table(table).select("id").collect().map(_.getInt(0)).sorted.toSeq

  /** The next run after `statements` resumes, and an AUTO and a STRICT view over the stream refresh exactly. */
  private def resumes(slug: String, statements: String*): Unit = feeds.foreach { feed =>
    val prefix                   = s"strcd_${modeLabel}_${feed}_$slug"
    val (src, tgt, auto, strict) = (s"${prefix}_src", s"${prefix}_st", s"${prefix}_auto", s"${prefix}_strict")
    source(src)
    val ddl = declaration(tgt, src, Some(feed))
    run(ddl)
    sql(s"CREATE MATERIALIZED VIEW $auto AS SELECT value, COUNT(*) AS n FROM $tgt GROUP BY value").collect()
    sql(s"CREATE MATERIALIZED VIEW $strict REFRESH POLICY INCREMENTAL STRICT AS SELECT id, value FROM $tgt").collect()
    edit(src, statements: _*)
    insert(src, 3)
    run(ddl)
    ids(tgt) shouldBe Seq(1, 2, 3)
    Seq(auto, strict).foreach(view => sql(s"REFRESH MATERIALIZED VIEW $view").collect())
    assertMvCorrect(auto, s"SELECT value, COUNT(*) AS n FROM $tgt GROUP BY value")
    assertMvCorrect(strict, s"SELECT id, value FROM $tgt")
  }

  private def stripReadSignature(ddl: String): Unit = {
    val name = spark.sessionState.sqlParser.parsePlan(ddl) match {
      case command: CreateStreamingTableCommand => command.spec.name
      case other                                => fail(other.getClass.getName)
    }
    val owned  = StreamingTableMetadata.resolveDeltaTarget(spark, name, requireTableIdMarker = true)
    val path   = StreamingTableMetadata.definitionPath(owned)
    val fs     = path.getFileSystem(spark.sessionState.newHadoopConf())
    val mapper = new ObjectMapper()
    val in     = fs.open(path)
    val root =
      try mapper.readTree(new String(in.readAllBytes(), StandardCharsets.UTF_8))
      finally in.close()
    val definition = root.path("definition").asInstanceOf[ObjectNode]
    definition.remove("readSignature") should not be null
    definition.remove("inputReadScopeDigest")
    val out = fs.create(path, true)
    try out.write(mapper.writeValueAsString(root).getBytes(StandardCharsets.UTF_8))
    finally out.close()
    val legacy = StreamingTableMetadata.readManifest(spark, owned)
    (legacy.readSignature, legacy.inputReadScopeDigest) shouldBe ((None, None))
  }

  it("resumes a stream and its readers across comments on read and unread columns") {
    resumes(
      "doc",
      "ALTER TABLE $src CHANGE COLUMN value COMMENT 'documented by persist_docs'",
      "ALTER TABLE $src CHANGE COLUMN note COMMENT 'documented by persist_docs'"
    )
  }

  it("resumes a stream and its readers across a column it does not read being added") {
    resumes("add", "ALTER TABLE $src ADD COLUMNS (extra INT)")
  }

  it("resumes a stream and its readers across a column it does not read being renamed") {
    resumes("rename", "ALTER TABLE $src RENAME COLUMN note TO note_renamed")
  }

  it("resumes a stream and its readers across a column it does not read being dropped") {
    resumes("drop", "ALTER TABLE $src DROP COLUMN note")
  }

  it("refuses to resume across a read column dropped and added again, and rebuilds on request") {
    feeds.foreach { feed =>
      val (src, tgt) = (s"strcd_${modeLabel}_${feed}_readd_src", s"strcd_${modeLabel}_${feed}_readd_st")
      source(src)
      val ddl = declaration(tgt, src, Some(feed))
      run(ddl)
      edit(src, "ALTER TABLE $src DROP COLUMN value", "ALTER TABLE $src ADD COLUMNS (value STRING)")
      insert(src, 3)
      refused(ddl)
      ids(tgt) shouldBe Seq(1, 2)
      run(declaration(tgt, src, Some(feed), ", 'onQueryChange'='rebuild'"))
      ids(tgt) shouldBe Seq(1, 2, 3)
    }
  }

  it("resumes a stream Delta reads natively across comments and an added column, not a renamed or re-added one") {
    def native(slug: String): (String, String) = {
      val (src, tgt) = (s"strcd_${modeLabel}_native_${slug}_src", s"strcd_${modeLabel}_native_${slug}_st")
      source(src)
      run(declaration(tgt, src, None))
      src -> tgt
    }
    val (src, tgt) = native("doc")
    edit(
      src,
      "ALTER TABLE $src CHANGE COLUMN value COMMENT 'documented by persist_docs'",
      "ALTER TABLE $src ADD COLUMNS (extra INT)"
    )
    insert(src, 3)
    run(declaration(tgt, src, None))
    ids(tgt) shouldBe Seq(1, 2, 3)
    // Delta cannot stream across a renamed or re-added column, so the stream stays refusable by a rebuild.
    edit(src, "ALTER TABLE $src DROP COLUMN value", "ALTER TABLE $src ADD COLUMNS (value STRING)")
    insert(src, 4)
    refused(declaration(tgt, src, None))
    ids(tgt) shouldBe Seq(1, 2, 3)
    val (renamed, renamedTarget) = native("rename")
    edit(renamed, "ALTER TABLE $src RENAME COLUMN note TO note_renamed")
    insert(renamed, 3)
    refused(declaration(renamedTarget, renamed, None))
    ids(renamedTarget) shouldBe Seq(1, 2)
  }

  it("resumes a watermarked aggregation across a comment on its event-time column") {
    val (src, tgt) = (s"strcd_${modeLabel}_mark_src", s"strcd_${modeLabel}_mark_st")
    spark.sql(s"CREATE TABLE $src (id INT, ts TIMESTAMP, note STRING) USING DELTA TBLPROPERTIES ($mapped)").collect()
    spark
      .sql(
        s"INSERT INTO $src VALUES (1, TIMESTAMP '2024-01-01 00:01:00', 'x'), (2, TIMESTAMP '2024-01-01 01:00:00', 'y')"
      )
      .collect()
    val ddl = s"CREATE STREAMING TABLE $tgt OPTIONS ('trigger'='availableNow') AS " +
      "SELECT window(e.ts, '10 minutes').start AS bucket, COUNT(*) AS n " +
      s"FROM STREAM($src) WITH ('changeFeedMode'='log') " +
      "WATERMARK e.ts DELAY OF INTERVAL 1 MINUTE AS e GROUP BY window(e.ts, '10 minutes')"
    def buckets: Set[(String, Long)] =
      spark.sql(s"SELECT CAST(bucket AS STRING), n FROM $tgt").collect().map(r => r.getString(0) -> r.getLong(1)).toSet
    run(ddl)
    buckets shouldBe Set("2024-01-01 00:00:00" -> 1L)
    edit(
      src,
      "ALTER TABLE $src CHANGE COLUMN ts COMMENT 'documented by persist_docs'",
      "ALTER TABLE $src CHANGE COLUMN note COMMENT 'documented by persist_docs'"
    )
    spark.sql(s"INSERT INTO $src (id, ts) VALUES (3, TIMESTAMP '2024-01-01 02:00:00')").collect()
    run(ddl)
    buckets shouldBe Set("2024-01-01 00:00:00" -> 1L, "2024-01-01 01:00:00" -> 1L)
  }

  it("refuses drift of a stream whose retained lookup is bound to its exact scope, and rebuilds it on request") {
    val (src, labels, tgt) =
      (s"strcd_${modeLabel}_kept_src", s"strcd_${modeLabel}_kept_labels", s"strcd_${modeLabel}_kept_st")
    source(src)
    spark.sql(s"CREATE TABLE $labels (id INT, label STRING) USING DELTA").collect()
    spark.sql(s"INSERT INTO $labels VALUES (1, 'first'), (2, 'next'), (3, 'last')").collect()
    def ddl(options: String): String =
      s"CREATE STREAMING TABLE $tgt OPTIONS ('trigger'='availableNow'$options) AS " +
        s"SELECT e.id, d.label FROM STREAM($src) WITH ('changeFeedMode'='log') e " +
        s"JOIN (SELECT id, label FROM $labels WITH ('changeFeedMode'='log', 'skipChangeCommits'='true')) d " +
        "ON e.id = d.id"
    run(ddl(""))
    edit(src, "ALTER TABLE $src ADD COLUMNS (extra INT)")
    insert(src, 3)
    refused(ddl(""))
    ids(tgt) shouldBe Seq(1, 2)
    run(ddl(", 'onQueryChange'='rebuild'"))
    ids(tgt) shouldBe Seq(1, 2, 3)
  }

  it("resumes a running stream that stopped at a column it does not read being renamed") {
    feeds.foreach { feed =>
      val (src, tgt) = (s"strcd_${modeLabel}_${feed}_live_src", s"strcd_${modeLabel}_${feed}_live_st")
      source(src)
      val ddl = s"CREATE STREAMING TABLE $tgt TBLPROPERTIES ('delta.enableChangeDataFeed'='true') " +
        s"AS SELECT id, value FROM STREAM($src) WITH ('changeFeedMode'='$feed')"
      def start(): StreamingQuery = spark.streams.get(sql(ddl).head().getAs[String]("query_id"))
      val running                 = start()
      running.processAllAvailable()
      edit(src, "ALTER TABLE $src RENAME COLUMN note TO note_renamed")
      insert(src, 3)
      intercept[StreamingQueryException](running.processAllAvailable())
      val resumed = start()
      resumed.processAllAvailable()
      ids(tgt) shouldBe Seq(1, 2, 3)
      resumed.stop()
    }
  }

  it("resumes across drift once a manifest written before read signatures records one on its next run") {
    val (legacy, upgraded) = (s"strcd_${modeLabel}_legacy", s"strcd_${modeLabel}_upgraded")
    Seq(legacy, upgraded).foreach { prefix =>
      source(s"${prefix}_src")
      val ddl = declaration(s"${prefix}_st", s"${prefix}_src", Some("log"))
      run(ddl)
      stripReadSignature(ddl)
    }
    val upgradedDdl = declaration(s"${upgraded}_st", s"${upgraded}_src", Some("log"))
    run(upgradedDdl)
    Seq(legacy, upgraded).foreach(prefix => edit(s"${prefix}_src", "ALTER TABLE $src ADD COLUMNS (extra INT)"))
    Seq(legacy, upgraded).foreach(prefix => insert(s"${prefix}_src", 3))

    refused(declaration(s"${legacy}_st", s"${legacy}_src", Some("log")))
    ids(s"${legacy}_st") shouldBe Seq(1, 2)
    run(upgradedDdl)
    ids(s"${upgraded}_st") shouldBe Seq(1, 2, 3)
  }
}

class StreamingSourceColumnDriftSpec extends StreamingSourceColumnDriftCases with InterceptMode

class StreamingSourceColumnDriftCdfSpec extends StreamingSourceColumnDriftCases with CdfMode
