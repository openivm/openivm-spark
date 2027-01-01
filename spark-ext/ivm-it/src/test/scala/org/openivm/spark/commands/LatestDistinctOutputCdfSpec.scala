package org.openivm.spark.commands

import java.net.URI
import java.nio.file.{Files, Paths}

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{
  CdfWatermarkCatalog,
  ChangeWatermark,
  DeltaSourcePolicy,
  FeatureGate,
  MvCatalog,
  MvMetadata,
  RetainedDeltaRows,
  RewriteLineage
}
import org.openivm.spark.common.rocksdb.{OpenIvmRocksDBRegistry, RocksDBCodec}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}
import org.scalatest.matchers.should.Matchers

private[spark] object LatestDistinctOutputCdfSpec extends Matchers {
  def maintainLegacy(spark: SparkSession, view: String, command: String): MvMetadata = {
    MvCommandHelper.withSessionConf(spark, Map("spark.databricks.delta.vacuum.logging.enabled" -> "true")) {
      spark.sql(command).collect()
    }
    val legacy = legacyExact(spark, view)
    val properties = legacy.properties.filterNot { case (key, _) =>
      key.startsWith(SourceHistory.Prefix) || key == "_ivm_target_history"
    }
    MvCatalog.updateProperties(spark, legacy.name, properties)
    MvCatalog.lookup(spark, legacy.name).get
  }

  /** Records the exact cut an engine without the byte-exact marker committed at the source head. */
  def legacyExact(spark: SparkSession, view: String): MvMetadata = {
    val id      = TableIdentifier(view)
    val created = MvCatalog.lookup(spark, id).get
    val source  = created.sourceTables.head
    val query   = spark.sql(created.querySql).queryExecution.analyzed
    val schemas = MvCommandHelper.collectSourceSchemas(query)._2
    val end     = CdfCreateSnapshots.capture(spark, created.sourceTables, schemas, Nil, query)
    val program = DeltaInputs.program(spark, created.querySql, query, created.sourceTables, Some(created))
    val target  = DeltaLog.forTable(spark, new Path(created.location)).update()
    val cut     = DeltaInputs.collect(spark, created, query, end, None, program, target)
    val version = end.versions(source)
    val entry   = new ObjectMapper().readTree(cut.encoded).get("sources").get(0)
    entry.has("latest_distinct_cdf_decoder") shouldBe false
    entry.get("version").asLong() should be > entry.get("baseline_version").asLong()
    DeltaInputs.unmarkedExact(cut.encoded, Some(source)) shouldBe true
    val cursor = MvMetadata.changeWatermarkProperties(Map(source -> ChangeWatermark.DeltaVersion(version)))
    MvCatalog.updateProperties(spark, id, created.properties.updated(DeltaSourcePolicy.Property, cut.encoded) ++ cursor)
    CdfWatermarkCatalog.putAll(spark, view, Map(source -> version))
    MvCatalog.lookup(spark, id).get
  }
}

class LatestDistinctOutputCdfSpec extends IvmParitySpecBase("latest-distinct-output") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.CatalogBackendKey        -> "delta",
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    FeatureGate.DeltaAutoCompactKey      -> "false"
  )

  private def create(view: String, body: String): Unit =
    sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $body").collect()

  private def latest(input: String, value: String): String =
    s"""WITH p AS (SELECT max(part) AS part FROM $input),
       | s AS (SELECT a.part, max(a.stamp) AS stamp FROM $input a
       | JOIN p ON a.part=p.part GROUP BY a.part)
       | SELECT DISTINCT t.id,$value AS note FROM $input t JOIN s ON t.part=s.part AND t.stamp=s.stamp
       | WHERE t.id > 0""".stripMargin

  private def progress(view: String) = {
    val meta = MvCatalog.lookup(spark, TableIdentifier(view)).get
    // Opens the view's store with its column families before the read-only scan reuses it.
    val pending = RetainedDeltaRows.pending(spark, view)
    val db      = OpenIvmRocksDBRegistry.getOrOpen(spark, RetainedDeltaRows.statePath(spark, view), Seq.empty)
    val blocks = db.withSession {
      db.prefixScan("default", RocksDBCodec.utf8("accepted_input:v1:"))
        .map { case (key, bytes) =>
          RocksDBCodec.fromUtf8(key) -> bytes.toVector
        }
        .toMap
    }
    (
      meta,
      mvDataVersion(view),
      CdfWatermarkCatalog.getAll(spark, view, meta.sourceTables),
      pending,
      blocks
    )
  }

  private val json = new ObjectMapper()

  private def decoder(view: String): Option[String] = {
    val entry = json.readTree(MvCatalog.lookup(spark, TableIdentifier(view)).get.properties(DeltaSourcePolicy.Property))
    Option(entry.get("sources").get(0).get("latest_distinct_cdf_decoder")).map(_.asText())
  }

  private def legacyExact(view: String): MvMetadata = LatestDistinctOutputCdfSpec.legacyExact(spark, view)

  private def exact(src: String): String = s"default.$src WITH ('changeFeedMode'='cdf','skipChangeCommits'='false')"

  // A lenient scan of a new catalog version omits a child whose metadata file is missing.
  // Restoring the file without a catalog commit must not leave that listing for a strict refresh.
  private def staleListing(child: String): Unit = {
    val path  = FeatureGate.catalogPath(spark).stripSuffix("/") + "/mv_metadata"
    val files = spark.read.format("delta").load(path).where(s"substring_index(name, '.', -1) = '$child'").inputFiles
    files.length shouldBe 1
    val file   = Paths.get(new URI(files.head))
    val hidden = file.resolveSibling(s"${file.getFileName}.hidden")
    Files.move(file, hidden)
    try
      MvCommandHelper.withSessionConf(spark, Map("spark.sql.files.ignoreMissingFiles" -> "true")) {
        spark.sql(s"ALTER TABLE delta.`$path` SET TBLPROPERTIES ('openivm.test.listing'='$child')").collect()
        MvCatalog.list(spark).map(_.name.identifier) should not contain child
      }
    finally Files.move(hidden, file)
    MvCatalog.list(spark).map(_.name.identifier) should contain(child)
  }

  /** Stages the reset intent an engine without the byte-exact marker prepared, and optionally its write. */
  private def legacyPending(view: String, written: Option[String]): Unit = {
    val meta    = MvCatalog.lookup(spark, TableIdentifier(view)).get
    val query   = sql(meta.querySql).queryExecution.analyzed
    val schemas = MvCommandHelper.collectSourceSchemas(query)._2
    val end     = CdfCreateSnapshots.capture(spark, meta.sourceTables, schemas, Nil, query)
    val program = DeltaInputs.program(spark, meta.querySql, query, meta.sourceTables, Some(meta))
    val target  = DeltaLog.forTable(spark, new Path(meta.location)).update()
    val cut     = DeltaInputs.collect(spark, meta, query, end, None, program, target)
    cut.overwrite shouldBe true
    json.readTree(cut.encoded).get("sources").get(0).has("latest_distinct_cdf_decoder") shouldBe false
    val clock = meta.properties(ClockedCdf.Property)
    val intent = json.writeValueAsString(
      json
        .createObjectNode()
        .put("table", target.metadata.id)
        .put("before", RewriteLineage.sha256Utf8(meta.properties(DeltaSourcePolicy.Property) + "\n" + clock))
        .put("base", target.version)
        .put("cut", cut.encoded)
        .put("clock", clock)
        .put("reason", "whole_source_overwrite")
    )
    RetainedDeltaRows.prepare(spark, view, intent)
    written.foreach { rows =>
      val txn = Map(
        "spark.databricks.delta.write.txnAppId"   -> ("openivm.inputs." + RewriteLineage.sha256Utf8(intent)),
        "spark.databricks.delta.write.txnVersion" -> "0"
      )
      CommandLocalState.withDmlBypass {
        MvCommandHelper.withSessionConf(spark, txn) {
          spark.sql(rows).write.format("delta").mode("overwrite").save(meta.location)
        }
      }
      mvDataVersion(view) shouldBe target.version + 1L
    }
  }

  for (mode <- Seq("ordinary", "cdf", "log"); sign <- Seq("insert", "delete"))
    it(s"refuses an unreadable $mode winner $sign after a partial lenient listing, before any progress") {
      val src      = s"ldo_${mode}_$sign"
      val parent   = src + "_mv"
      val child    = src + "_child"
      val ordinary = mode == "ordinary"
      val field    = if (ordinary) "note STRING" else "payload BINARY"
      val input    = if (ordinary) src else s"default.$src WITH ('changeFeedMode'='$mode','skipChangeCommits'='true')"
      val value    = if (ordinary) "t.note" else "CAST(t.payload AS STRING)"
      def row(id: Int, bytes: String) = {
        val payload = if (ordinary) s"CAST(X'$bytes' AS STRING)" else s"X'$bytes'"
        s"(1,1,$id,$payload)"
      }
      val one  = row(1, "EFBFBD")
      val two  = row(2, "80")
      val both = s"$one,$two"
      sql(s"CREATE TABLE $src (part INT, stamp INT, id INT, $field) USING DELTA")
      sql(s"INSERT INTO $src VALUES ${if (sign == "delete") both else one}")
      create(parent, latest(input, value))
      val copy = s"SELECT hex(note) AS h FROM $parent WHERE hex(note)='EFBFBD' AND current_date() >= DATE '2000-01-01'"
      create(child, copy)
      assertMvCorrect(child, "SELECT 'EFBFBD' AS h")
      if (ordinary) {
        if (sign == "insert") sql(s"INSERT INTO $src VALUES $two")
        else sql(s"DELETE FROM $src WHERE id=2")
      } else {
        def live = spark.table(src).inputFiles.toSet
        val seed = live
        sql(s"INSERT INTO $src VALUES (1,1,3,X'61')")
        val append = live -- seed
        append.size shouldBe 1
        sql(s"INSERT OVERWRITE TABLE $src VALUES ${if (sign == "delete") one else both}")
        live.intersect(append) shouldBe empty
        Files.delete(Paths.get(new URI(append.head)))
        CdfWatermarkCatalog.removeForView(spark, parent)
      }
      staleListing(child)
      val before = progress(parent)
      intercept[IllegalArgumentException](refreshMv(parent)).getMessage should include("ordinary child")
      progress(parent) shouldBe before
      refreshMv(child)
      assertMvCorrect(child, "SELECT 'EFBFBD' AS h")
    }

  it("keeps log-mode text winners byte-exact without a retained input copy") {
    val src    = "ldo_log_text"
    val ledger = src + "_ledger"
    val view   = src + "_mv"
    val input  = s"default.$src WITH ('changeFeedMode'='log','skipChangeCommits'='true')"
    Seq(src, ledger).foreach { table =>
      sql(s"CREATE TABLE $table (part INT, stamp INT, id INT, note STRING) USING DELTA")
      sql(s"INSERT INTO $table VALUES (1,1,1,CAST(X'80' AS STRING))")
    }
    create(view, latest(input, "hex(t.note)"))
    def check(): Unit = {
      assertMvCorrect(view, latest(ledger, "hex(t.note)"))
      val state = progress(view)
      val entry = json.readTree(state._1.properties(DeltaSourcePolicy.Property)).get("sources").get(0)
      entry.path("accepted_source").asText() shouldBe "snapshot_feed"
      state._5 shouldBe empty
    }
    check()
    sql(s"UPDATE $src SET note=CAST(X'81' AS STRING) WHERE id=1")
    Seq(src, ledger).foreach(table => sql(s"INSERT INTO $table VALUES (1,1,2,CAST(X'FF' AS STRING))"))
    refreshMv(view)
    check()
  }

  it("publishes valid text derived from mixed bytes to a clocked child") {
    val src    = "ldo_mixed"
    val parent = "ldo_mixed_mv"
    val child  = "ldo_mixed_child"
    sql(s"CREATE TABLE $src (part INT, stamp INT, id INT, note STRING) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1,1,1,CAST(X'EFBFBD' AS STRING))")
    create(parent, latest(src, "hex(t.note)"))
    create(child, s"SELECT id,note FROM $parent WHERE current_date() >= DATE '2000-01-01'")
    sql(s"INSERT INTO $src VALUES (1,1,2,CAST(X'80' AS STRING))")
    refreshMv(parent)
    refreshMv(child)
    assertMvCorrect(parent, s"SELECT id,hex(note) AS note FROM $src")
    assertMvCorrect(child, s"SELECT id,hex(note) AS note FROM $src")
  }

  it("extends an older exact cut moved by source maintenance only after proving its stored result") {
    val src  = "ldo_exact"
    val view = "ldo_exact_mv"
    sql(s"CREATE TABLE $src (part INT, stamp INT, id INT, note STRING) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1,1,1,'a')")
    sql(s"INSERT INTO $src VALUES (1,1,2,'b')")
    create(view, latest(exact(src), "hex(t.note)"))
    spark.table(src).inputFiles.length should be > 1
    sql(s"OPTIMIZE $src").collect()
    val before = legacyExact(view)
    refreshMv(view)
    mvDataVersion(view) shouldBe before.lastVersion
    decoder(view) shouldBe None
    sql(s"INSERT INTO $src VALUES (1,1,3,CAST(X'80' AS STRING))")
    refreshMv(view)
    decoder(view) shouldBe Some("bytes_v1")
    assertMvCorrect(view, s"SELECT id,hex(note) AS note FROM $src")
  }

  it("refuses an older exact cut that its stored result does not match before any progress") {
    val src  = "ldo_stale"
    val view = "ldo_stale_mv"
    sql(s"CREATE TABLE $src (part INT, stamp INT, id INT, note STRING) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1,1,1,'a')")
    create(view, latest(exact(src), "hex(t.note)"))
    sql(s"INSERT INTO $src VALUES (1,1,2,CAST(X'80' AS STRING))")
    legacyExact(view)
    sql(s"INSERT INTO $src VALUES (1,1,3,'c')")
    val before  = progress(view)
    val refused = intercept[DeltaInputRefresh.UnprovenTarget](refreshMv(view))
    refused.reason shouldBe DeltaInputRefresh.StateLag
    refused.getMessage should include("historical CDF text cut does not hold")
    progress(view) shouldBe before
    assertMvCorrect(view, "SELECT 1 AS id,'61' AS note")
  }

  it("publishes an older engine's written exact reset only if it matches, and recollects an unwritten one") {
    def reset(src: String, view: String): Unit = {
      sql(s"CREATE TABLE $src (part INT, stamp INT, id INT, note STRING) USING DELTA")
      sql(s"INSERT INTO $src VALUES (1,1,1,'a')")
      create(view, latest(exact(src), "hex(t.note)"))
      sql(s"INSERT OVERWRITE TABLE $src VALUES (1,1,1,'a')")
      sql(s"INSERT INTO $src VALUES (1,1,2,'b')")
    }
    def extend(src: String, view: String): Unit = {
      RetainedDeltaRows.pending(spark, view) shouldBe None
      assertMvCorrect(view, s"SELECT id,hex(note) AS note FROM $src")
      sql(s"INSERT INTO $src VALUES (1,1,3,CAST(X'80' AS STRING))")
      refreshMv(view)
      decoder(view) shouldBe Some("bytes_v1")
      assertMvCorrect(view, s"SELECT id,hex(note) AS note FROM $src")
    }

    reset("ldo_written", "ldo_written_mv")
    legacyPending("ldo_written_mv", Some("SELECT id,hex(note) AS note FROM ldo_written"))
    val written = mvDataVersion("ldo_written_mv")
    refreshMv("ldo_written_mv")
    mvDataVersion("ldo_written_mv") shouldBe written
    decoder("ldo_written_mv") shouldBe None
    extend("ldo_written", "ldo_written_mv")

    reset("ldo_wrong", "ldo_wrong_mv")
    legacyPending("ldo_wrong_mv", Some("SELECT 1 AS id,'61' AS note"))
    val wrong = progress("ldo_wrong_mv")
    intercept[IllegalArgumentException](refreshMv("ldo_wrong_mv")).getMessage should include("incomplete")
    progress("ldo_wrong_mv") shouldBe wrong

    reset("ldo_unwritten", "ldo_unwritten_mv")
    legacyPending("ldo_unwritten_mv", None)
    val prepared = mvDataVersion("ldo_unwritten_mv")
    val location = MvCatalog.lookup(spark, TableIdentifier("ldo_unwritten_mv")).get.location
    spark.newSession().sql(s"OPTIMIZE delta.`$location` ZORDER BY (id)").collect()
    mvDataVersion("ldo_unwritten_mv") should be > prepared
    refreshMv("ldo_unwritten_mv")
    extend("ldo_unwritten", "ldo_unwritten_mv")
  }
}
