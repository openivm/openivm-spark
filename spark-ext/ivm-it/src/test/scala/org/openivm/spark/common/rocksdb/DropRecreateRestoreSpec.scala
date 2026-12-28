package org.openivm.spark.common.rocksdb

import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{ChangeFeedMode, FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, InterceptMode, IvmParityMode, IvmParitySpecBase}

import java.io.File
import java.nio.file.{Files, StandardCopyOption}

/** #218: a lost CREATE, and a dbt-style DROP and re-CREATE under a new definition, each refreshed before the driver
  * is lost with the remote state still at the generation from before them. The restored row, if any, names the
  * dropped view, and the name holds a view that no restored row registers.
  */
abstract class DropRecreateRestoreScenarios(prefix: String) extends IvmParitySpecBase(s"drop-recreate-$prefix") {
  self: IvmParityMode =>

  private val remote = new File(warehouseDir, "state-sync-remote")

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncUriKey          -> remote.toURI.toString,
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    FeatureGate.CatalogBackendKey        -> "rocksdb",
    FeatureGate.GcEnabledKey             -> "false"
  )

  private def copyTree(from: File, to: File): Unit =
    if (from.isDirectory) {
      to.mkdirs()
      Option(from.listFiles()).getOrElse(Array.empty[File]).foreach(f => copyTree(f, new File(to, f.getName)))
    } else {
      Files.copy(from.toPath, to.toPath, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.COPY_ATTRIBUTES)
      ()
    }

  private def loseDriver(published: Option[File]): Unit = {
    OpenIvmRocksDBRegistry.closeAll()
    deleteDir(new File(warehouseDir, "_openivm"))
    published.foreach { generation =>
      deleteDir(remote)
      copyTree(generation, remote)
    }
    OpenIvmStateSync.resetForTesting()
  }

  private def stored(mv: String) =
    Seq(TableIdentifier(mv), TableIdentifier(mv, Some("default"))).flatMap(MvCatalog.lookupStored(spark, _))

  private def seals: Set[File] =
    Option(new File(warehouseDir, "_openivm-streaming-reset-index").listFiles())
      .getOrElse(Array.empty[File])
      .filter(_.getName.startsWith("mv-registration-v1-"))
      .toSet

  /** Creates `first` unless empty, publishes, then re-creates `mv` as `second` and refreshes it before the driver
    * is lost with the remote state still at that publication. Returns the location of the re-created rows and the
    * registration seals its CREATE recorded.
    */
  private def lostRecreate(src: String, mv: String, first: Option[String], second: String): (File, Set[File]) = {
    sql(s"CREATE TABLE $src (id INT, k STRING, v INT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1,'a',10),(2,'a',20),(3,'b',30)")
    first.foreach(query => sql(s"CREATE MATERIALIZED VIEW $mv AS $query").collect())
    OpenIvmStateSync.backupNow(spark)
    val published = new File(warehouseDir, s"published-$mv")
    copyTree(remote, published)
    if (first.isDefined) sql(s"DROP MATERIALIZED VIEW $mv").collect()
    val before = seals
    sql(s"CREATE MATERIALIZED VIEW $mv AS $second").collect()
    val recorded = seals -- before
    sql(s"INSERT INTO $src VALUES (4,'c',5)")
    refreshMv(mv)
    assertMvCorrect(mv, second)
    val location = new File(new java.net.URI(mvDataLocation(mv)))
    loseDriver(Some(published))
    sql(s"INSERT INTO $src VALUES (5,'a',1),(6,'b',2)")
    location -> recorded
  }

  private def refused(remedy: String)(command: => Any): Unit = {
    val error = intercept[IllegalStateException](command)
    error.getMessage should include(remedy)
    error.getMessage should include("Nothing was modified")
  }

  private def dropRemoves(mv: String): Unit = {
    sql(s"DROP MATERIALIZED VIEW IF EXISTS $mv").collect()
    Seq(mv, s"${mv}__ivm_data").foreach(spark.catalog.tableExists(_) shouldBe false)
    stored(mv) shouldBe empty
  }

  // The next driver restores the generation that the recovery published.
  private def recreated(src: String, mv: String, query: String): Unit = {
    sql(s"CREATE MATERIALIZED VIEW $mv AS $query").collect()
    assertMvCorrect(mv, query)
    sql(s"INSERT INTO $src VALUES (7,'c',9),(8,'d',3)")
    refreshMv(mv)
    assertMvCorrect(mv, query)
    loseDriver(None)
    stored(mv).map(_.querySql) shouldBe Seq(query)
    sql(s"INSERT INTO $src VALUES (9,'a',4)")
    refreshMv(mv)
    assertMvCorrect(mv, query)
  }

  it("refuses a view re-created as a table, then removes it with the retired row on DROP and recreates it") {
    val (src, mv)            = (s"${prefix}_dt_src", s"${prefix}_dt")
    val query                = s"SELECT k, COUNT(*) AS n, MAX(v) AS mx FROM $src GROUP BY k"
    val (location, recorded) = lostRecreate(src, mv, Some(s"SELECT k, SUM(v) AS s FROM $src GROUP BY k"), query)
    location.exists() shouldBe true
    refused(s"DROP MATERIALIZED VIEW `$mv`")(refreshMv(mv))
    refused(s"DROP MATERIALIZED VIEW `$mv`")(sql(s"CREATE MATERIALIZED VIEW $mv AS $query").collect())
    // Without its CREATE's seal, nothing proves that OpenIVM made the table.
    recorded.size shouldBe 1
    val held = new File(recorded.head.getParentFile, "held-registration-seal")
    recorded.head.renameTo(held) shouldBe true
    refused("ownership")(sql(s"DROP MATERIALIZED VIEW IF EXISTS $mv").collect())
    location.exists() shouldBe true
    held.renameTo(recorded.head) shouldBe true
    dropRemoves(mv)
    location.exists() shouldBe false
    recreated(src, mv, query)
  }

  it("releases a dropped view's row over its refreshed re-CREATE at the same location, then recreates it") {
    val (src, mv) = (s"${prefix}_sp_src", s"${prefix}_sp")
    val query     = s"SELECT k, SUM(v) AS s, SUM(id) AS t FROM $src GROUP BY k"
    lostRecreate(src, mv, Some(s"SELECT k, SUM(v) AS s FROM $src GROUP BY k"), query)
    refused(s"DROP MATERIALIZED VIEW `$mv`")(refreshMv(mv))
    sql(s"DROP MATERIALIZED VIEW IF EXISTS $mv").collect()
    stored(mv) shouldBe empty
    refused(s"Run CREATE for `$mv` again")(refreshMv(mv))
    recreated(src, mv, query)
  }

  it("removes a refreshed public view that a lost re-CREATE left over a retired table only when it is proven") {
    val (src, mv) = (s"${prefix}_vw_src", s"${prefix}_vw")
    val query     = s"SELECT k, SUM(v) AS s FROM $src GROUP BY k"
    lostRecreate(src, mv, Some(s"SELECT k, COUNT(*) AS n FROM $src GROUP BY k"), query)
    refused(s"DROP MATERIALIZED VIEW `$mv`")(refreshMv(mv))
    refused(s"DROP MATERIALIZED VIEW `$mv`")(sql(s"CREATE MATERIALIZED VIEW $mv AS $query").collect())
    if (changeFeedMode == ChangeFeedMode.Cdf) {
      dropRemoves(mv)
      recreated(src, mv, query)
    } else {
      // Only a CDF CREATE marks its public view for proof.
      intercept[IllegalStateException](sql(s"DROP MATERIALIZED VIEW IF EXISTS $mv").collect()).getMessage should
        include("ownership")
      spark.catalog.tableExists(mv) shouldBe true
    }
  }

  it("removes a refreshed table whose first CREATE publication was lost on DROP, then recreates it") {
    val (src, mv) = (s"${prefix}_fc_src", s"${prefix}_fc")
    val query     = s"SELECT k, COUNT(*) AS n, MAX(v) AS mx FROM $src GROUP BY k"
    lostRecreate(src, mv, None, query)
    refused(s"DROP MATERIALIZED VIEW `$mv`")(refreshMv(mv))
    sql(s"DROP MATERIALIZED VIEW $mv").collect()
    Seq(mv, s"${mv}__ivm_data").foreach(spark.catalog.tableExists(_) shouldBe false)
    stored(mv) shouldBe empty
    recreated(src, mv, query)
  }
}

class DropRecreateRestoreCdfSpec       extends DropRecreateRestoreScenarios("drr_c") with CdfMode
class DropRecreateRestoreInterceptSpec extends DropRecreateRestoreScenarios("drr_i") with InterceptMode
