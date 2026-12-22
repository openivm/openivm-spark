package org.openivm.spark.common.rocksdb

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{FeatureGate, MvCatalog, MvMetadata}
import org.openivm.spark.parity.base.{CdfMode, InterceptMode, IvmParityMode, IvmParitySpecBase}

import java.io.File
import java.nio.file.{Files, StandardCopyOption}

/** Issue 218: OpenIVM state restored from before a DROP and re-CREATE at the same storage path names a Delta
  * generation that is gone. Maintaining it would overwrite the re-created view, so REFRESH refuses before any write.
  */
abstract class ReplacedGenerationScenarios(p: String, managed: Boolean)
    extends IvmParitySpecBase(s"replaced-generation-$p") {
  self: IvmParityMode =>

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncUriKey                  -> new File(warehouseDir, "remote").toURI.toString,
    FeatureGate.StateSyncAsyncEnabledKey         -> "false",
    FeatureGate.CatalogBackendKey                -> "rocksdb",
    FeatureGate.GcEnabledKey                     -> "false",
    FeatureGate.StreamingCheckpointArchiveUriKey -> new File(warehouseDir, "archive").toURI.toString
  ) ++ (if (managed) Map("spark.openivm.managedTablesRoot" -> s"$warehouseDir/Tables") else Map.empty[String, String])

  private val sumA  = "SELECT k, SUM(v) AS s FROM SRC GROUP BY k"
  private val sumB  = "SELECT k, SUM(v) AS s FROM SRC WHERE v > 15 GROUP BY k"
  private val child = "SELECT k, s * 2 AS d FROM SRC"
  private val hashA = "a" * 32
  private val hashB = "b" * 32
  private val hashC = "c" * 32

  private val stale = "nothing was modified"

  private def remote: File = new File(warehouseDir, "remote")

  private def copyTree(from: File, to: File): Unit =
    if (from.isDirectory) {
      to.mkdirs()
      Option(from.listFiles()).getOrElse(Array.empty[File]).foreach(f => copyTree(f, new File(to, f.getName)))
    } else {
      Files.copy(from.toPath, to.toPath, StandardCopyOption.REPLACE_EXISTING)
      ()
    }

  /** Copy the published remote state; [[restore]] later starts from it, as a driver whose newer publications were
    * lost would.
    */
  private def checkpoint(name: String): File = {
    OpenIvmStateSync.backupNow(spark)
    val side = new File(warehouseDir, s"side-$name")
    copyTree(remote, side)
    side
  }

  private def restore(side: File): Unit = {
    OpenIvmRocksDBRegistry.closeAll()
    deleteDir(new File(warehouseDir, "_openivm"))
    deleteDir(remote)
    copyTree(side, remote)
    OpenIvmStateSync.resetForTesting()
  }

  private def create(mv: String, body: String, hash: String, src: String): Unit =
    sql(
      s"CREATE MATERIALIZED VIEW $mv TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash') " +
        s"AS ${body.replace("SRC", src)}"
    ).collect()

  private def stored(mv: String): Option[MvMetadata] =
    MvCatalog.lookupStored(spark, spark.sessionState.sqlParser.parseTableIdentifier(mv))

  private def generation(path: String): (String, Long) = {
    val snapshot = DeltaLog.forTable(spark, new Path(path)).update()
    (snapshot.metadata.id, snapshot.version)
  }

  private def refusal(statement: String): String = intercept[Exception](sql(statement).collect()).getMessage

  private def guarded(mv: String, hash: String): String =
    s"REFRESH MATERIALIZED VIEW $mv EXPECT QUERY HASH '$hash' IF EXISTS"

  private def source(name: String): String = {
    val src = s"${name}_src"
    sql(s"CREATE TABLE $src(id INT, k STRING, v INT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1,'a',10),(2,'a',20),(3,'b',30)")
    src
  }

  private case class Replaced(
      src: String,
      mv: String,
      c: String,
      path: String,
      cPath: Option[String],
      live: (String, Long),
      cLive: Option[(String, Long)],
      registeredVersion: Long
  )

  /** View A (and its child), a state checkpoint, then DROP and CREATE of view B at A's path with one refresh, then
    * the checkpoint is restored and the source changes again.
    */
  private def replaced(name: String, bodyB: String, hashOfB: String, withChild: Boolean): Replaced = {
    val src = source(name)
    val mv  = s"default.${name}_mv"
    val c   = s"default.${name}_c"
    create(mv, sumA, hashA, src)
    if (withChild) create(c, child, hashC, mv)
    val path = stored(mv).get.location
    val side = checkpoint(name)
    if (withChild) sql(s"DROP MATERIALIZED VIEW $c").collect()
    sql(s"DROP MATERIALIZED VIEW $mv").collect()
    create(mv, bodyB, hashOfB, src)
    if (withChild) create(c, child, hashC, mv)
    sql(s"INSERT INTO $src VALUES (4,'c',5)")
    refreshMv(mv)
    if (withChild) refreshMv(c)
    stored(mv).get.location shouldBe path
    val cPath = if (withChild) stored(c).map(_.location) else None
    val live  = generation(path)
    val cLive = cPath.map(generation)
    restore(side)
    sql(s"INSERT INTO $src VALUES (5,'a',1)")
    val registered = stored(mv).get
    registered.properties(MvMetadata.TargetDeltaTableIdKey) should not be live._1
    Replaced(src, mv, c, path, cPath, live, cLive, registered.lastVersion)
  }

  it("refuses REFRESH of a restored registration whose path holds a re-created view") {
    val f = replaced(s"${p}_s5", sumB, hashB, withChild = false)
    refusal(s"REFRESH MATERIALIZED VIEW ${f.mv}") should include(stale)
    refusal(guarded(f.mv, hashA)) should include("query hash mismatch")
    generation(f.path) shouldBe f.live
    stored(f.mv).get.lastVersion shouldBe f.registeredVersion
    assertMvCorrect(f.mv, sumB.replace("SRC", f.src))
  }

  it("refuses REFRESH when the re-created view has the same definition and query hash") {
    val f = replaced(s"${p}_tw", sumA, hashA, withChild = false)
    refusal(s"REFRESH MATERIALIZED VIEW ${f.mv}") should include(stale)
    refusal(guarded(f.mv, hashA)) should include("no matching persisted physical Delta table ID")
    generation(f.path) shouldBe f.live
    assertMvCorrect(f.mv, s"SELECT k, SUM(v) AS s FROM ${f.src} WHERE id <> 5 GROUP BY k")
  }

  it("refuses REFRESH of a restored parent and child over re-created generations") {
    val f = replaced(s"${p}_ch", sumB, hashB, withChild = true)
    refusal(s"REFRESH MATERIALIZED VIEW ${f.c}") should (include(stale) or include("recreated or repointed"))
    refusal(s"REFRESH MATERIALIZED VIEW ${f.mv}") should include(stale)
    generation(f.path) shouldBe f.live
    f.cPath.map(generation) shouldBe f.cLive
    assertMvCorrect(f.mv, sumB.replace("SRC", f.src))
    assertMvCorrect(f.c, s"SELECT k, s * 2 AS d FROM (${sumB.replace("SRC", f.src)})")
  }

  it("recomputes a restored registration of its own live generation") {
    val src = source(s"${p}_lag")
    val mv  = s"default.${p}_lag_mv"
    create(mv, sumA, hashA, src)
    val side = checkpoint(s"${p}_lag")
    sql(s"INSERT INTO $src VALUES (4,'c',5)")
    refreshMv(mv)
    restore(side)
    sql(s"INSERT INTO $src VALUES (5,'a',1)")
    stored(mv).get.lastVersion should be < generation(stored(mv).get.location)._2
    refreshMv(mv)
    assertMvCorrect(mv, sumA.replace("SRC", src))
    sql(s"INSERT INTO $src VALUES (6,'b',2)")
    sql(guarded(mv, hashA)).collect()
    assertMvCorrect(mv, sumA.replace("SRC", src))
  }
}

class ReplacedGenerationCdfSpec       extends ReplacedGenerationScenarios("rgc", managed = false) with CdfMode
class ReplacedGenerationInterceptSpec extends ReplacedGenerationScenarios("rgi", managed = false) with InterceptMode
class ReplacedGenerationManagedSpec   extends ReplacedGenerationScenarios("rgm", managed = true) with CdfMode
