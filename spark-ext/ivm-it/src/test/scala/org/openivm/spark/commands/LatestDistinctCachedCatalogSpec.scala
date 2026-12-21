package org.openivm.spark.commands

import java.net.URI
import java.nio.file.{Files, Paths}

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{CdfWatermarkCatalog, FeatureGate, MvCatalog, RetainedDeltaRows}
import org.openivm.spark.common.rocksdb.{OpenIvmRocksDBRegistry, RocksDBCodec}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import scala.util.Try

/** Spark can answer a catalog scan with rows another query cached while a lenient read skipped a view's file.
  * Every catalog read must still see that view, so a latest-distinct parent refuses a change its child cannot read.
  */
class LatestDistinctCachedCatalogSpec extends IvmParitySpecBase("latest-distinct-cached-catalog") with CdfMode {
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
    (meta, mvDataVersion(view), CdfWatermarkCatalog.getAll(spark, view, meta.sourceTables), pending, blocks)
  }

  /** A latest-distinct parent whose next refresh changes an unreadable winner that its ordinary child would decode. */
  private def unreadableWinner(src: String, mode: String, sign: String): (String, String) = {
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
    (parent, child)
  }

  private def catalogPath: String = FeatureGate.catalogPath(spark).stripSuffix("/") + "/mv_metadata"

  /** Hides or corrupts the child's file at a new catalog version, and returns the action that restores it. */
  private def damage(child: String, corrupt: Boolean): () => Unit = {
    val path = catalogPath
    spark.sql(s"ALTER TABLE delta.`$path` SET TBLPROPERTIES ('openivm.test.cached'='$child')").collect()
    val files = spark.read.format("delta").load(path).where(s"substring_index(name, '.', -1) = '$child'").inputFiles
    files.length shouldBe 1
    val file  = Paths.get(new URI(files.head))
    val bytes = Files.readAllBytes(file)
    if (corrupt) Files.write(file, Array.fill[Byte](bytes.length)('*'.toByte)) else Files.delete(file)
    () => {
      Files.write(file, bytes)
      ()
    }
  }

  /** Caches the catalog scan that the matching lenient setting reads without the damaged child. */
  private def cacheLenient(child: String, corrupt: Boolean): DataFrame = {
    val setting = if (corrupt) "spark.sql.files.ignoreCorruptFiles" else "spark.sql.files.ignoreMissingFiles"
    MvCommandHelper.withSessionConf(spark, Map(setting -> "true")) {
      val scan  = spark.read.format("delta").load(catalogPath).cache()
      val names = Try(scan.collect().map(_.getAs[String]("name").split('.').last))
      if (names.toOption.forall(_.contains(child))) scan.unpersist(true)
      names.get should not contain child
      scan
    }
  }

  for (
    (mode, sign, corrupt) <- Seq(
      ("ordinary", "insert", false),
      ("ordinary", "delete", true),
      ("cdf", "insert", true),
      ("cdf", "delete", false),
      ("log", "insert", false),
      ("log", "delete", true)
    )
  ) {
    val file = if (corrupt) "corrupt" else "missing"
    it(s"lists a child a cached lenient scan omitted ($file file) and refuses an unreadable $mode winner $sign") {
      val (parent, child) = unreadableWinner(s"ldcc_${mode}_$sign", mode, sign)
      val upstream        = MvCatalog.lookup(spark, TableIdentifier(child)).get.sourceTables.head
      val before          = progress(parent)
      val restore         = damage(child, corrupt)
      val scan =
        try cacheLenient(child, corrupt)
        finally restore()
      // viewsForSource first ensures the catalog table with a no-op write, which re-caches the scan under strict
      // settings, so the other routes read before it.
      val listed =
        try
          Seq(
            MvCatalog.list(spark).exists(_.name.identifier == child),
            MvCatalog.lookupReadOnly(spark, TableIdentifier(child)).nonEmpty,
            MvCatalog.viewsForSource(spark, upstream).exists(_.name.identifier == child)
          )
        finally scan.unpersist(true)
      val relisted = MvCatalog.list(spark).exists(_.name.identifier == child)
      val outcome  = Try(refreshMv(parent))
      refreshMv(child)
      withClue(s"child listed=$listed, relisted=$relisted, parent refresh=$outcome: ") {
        assertMvCorrect(child, "SELECT 'EFBFBD' AS h")
      }
      listed :+ relisted shouldBe Seq(true, true, true, true)
      val refusal = outcome.failed.toOption.collect { case e: IllegalArgumentException => e.getMessage }
      refusal.getOrElse("") should include("ordinary child")
      progress(parent) shouldBe before
    }
  }

  for ((mode, sign, corrupt) <- Seq(("ordinary", "insert", false), ("cdf", "delete", true))) {
    val file = if (corrupt) "corrupt" else "missing"
    it(s"refuses an unreadable $mode winner $sign while a cached lenient scan omits a still $file child file") {
      val (parent, child) = unreadableWinner(s"ldcf_${mode}_$sign", mode, sign)
      val before          = progress(parent)
      val restore         = damage(child, corrupt)
      val outcome =
        try {
          val scan = cacheLenient(child, corrupt)
          try Try(refreshMv(parent))
          finally scan.unpersist(true)
        } finally restore()
      refreshMv(child)
      withClue(s"parent refresh=$outcome: ")(assertMvCorrect(child, "SELECT 'EFBFBD' AS h"))
      outcome.isFailure shouldBe true
      progress(parent) shouldBe before
      intercept[IllegalArgumentException](refreshMv(parent)).getMessage should include("ordinary child")
    }
  }
}
