package org.openivm.spark.commands

import java.net.URI
import java.nio.file.{Files, Paths}

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{
  CdfWatermarkCatalog,
  ChangeWatermark,
  DeltaSourcePolicy,
  FeatureGate,
  MvCatalog,
  MvMetadata,
  RetainedDeltaRows
}
import org.openivm.spark.common.rocksdb.{OpenIvmRocksDBRegistry, RocksDBCodec}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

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

  /** Records the exact cut an engine without the byte-exact marker committed at the source head. */
  private def legacyExact(view: String): MvMetadata = {
    val id      = TableIdentifier(view)
    val created = MvCatalog.lookup(spark, id).get
    val source  = created.sourceTables.head
    val query   = sql(created.querySql).queryExecution.analyzed
    val schemas = MvCommandHelper.collectSourceSchemas(query)._2
    val end     = CdfCreateSnapshots.capture(spark, created.sourceTables, schemas, Nil, query)
    val cut     = DeltaInputs.collect(spark, created, query, end, None)
    val version = end.versions(source)
    val entry   = json.readTree(cut.encoded).get("sources").get(0)
    entry.has("latest_distinct_cdf_decoder") shouldBe false
    entry.get("version").asLong() should be > entry.get("baseline_version").asLong()
    val cursor = MvMetadata.changeWatermarkProperties(Map(source -> ChangeWatermark.DeltaVersion(version)))
    MvCatalog.updateProperties(spark, id, created.properties.updated(DeltaSourcePolicy.Property, cut.encoded) ++ cursor)
    CdfWatermarkCatalog.putAll(spark, view, Map(source -> version))
    MvCatalog.lookup(spark, id).get
  }

  private def exact(src: String): String = s"default.$src WITH ('changeFeedMode'='cdf','skipChangeCommits'='false')"

  for (mode <- Seq("ordinary", "cdf", "log"); sign <- Seq("insert", "delete"))
    it(s"refuses an unreadable $mode winner $sign before changing the child feed or repairing progress") {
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
      val before = progress(parent)
      intercept[IllegalArgumentException](refreshMv(parent)).getMessage should include("ordinary child")
      progress(parent) shouldBe before
      refreshMv(child)
      assertMvCorrect(child, "SELECT 'EFBFBD' AS h")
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
    val before = progress(view)
    intercept[IllegalArgumentException](refreshMv(view)).getMessage should include("incomplete")
    progress(view) shouldBe before
    assertMvCorrect(view, "SELECT 1 AS id,'61' AS note")
  }
}
