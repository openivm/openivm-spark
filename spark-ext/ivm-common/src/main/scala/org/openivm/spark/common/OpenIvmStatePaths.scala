package org.openivm.spark.common

import org.apache.spark.sql.SparkSession
import org.openivm.spark.common.rocksdb.RocksDBCodec

import java.io.File
import java.nio.file.{Files, LinkOption, NoSuchFileException, Path, Paths}
import scala.jdk.CollectionConverters._

/** Deterministic local paths for sharded OpenIVM state. Every identity component
  * uses the same bounded, legacy-compatible codec across readers and writers.
  */
private[common] object OpenIvmStatePaths {
  val PerMvColumnFamilies: Seq[String]            = Seq("meta", "properties", "consumed", "cdf_watermarks")
  val BaseTableColumnFamilies: Seq[String]        = Seq("staging", "ledger", "gc")
  val SourceDependencyColumnFamilies: Seq[String] = Seq("dependent_mvs")

  private def canonicalLocalPath(path: String): String =
    new File(RocksDBCodec.requireLocalPath(path)).getCanonicalPath

  def warehouseRoot(spark: SparkSession): Path =
    Paths.get(canonicalLocalPath(FeatureGate.stateWarehouse(spark)))

  def openIvmRoot(spark: SparkSession): Path = warehouseRoot(spark).resolve("_openivm")

  def indexDbPath(spark: SparkSession): String =
    openIvmRoot(spark).resolve("index").resolve("rocksdb").toString

  def mvsRoot(spark: SparkSession): Path = openIvmRoot(spark).resolve("mvs")

  def tablesRoot(spark: SparkSession): Path = openIvmRoot(spark).resolve("tables")

  def sourcesRoot(spark: SparkSession): Path = openIvmRoot(spark).resolve("sources")

  def streamingDependencyDbPath(spark: SparkSession): String =
    openIvmRoot(spark).resolve("streaming").resolve("dependencies").resolve("rocksdb").toString

  def createPublicationDbPath(spark: SparkSession): String =
    openIvmRoot(spark).resolve("create_publications").resolve("rocksdb").toString

  def perMvDbPath(spark: SparkSession, serializedName: String): String =
    mvsRoot(spark).resolve(RocksDBCodec.safePathSegment(serializedName)).resolve("rocksdb").toString

  def baseTableDbPath(spark: SparkSession, baseTable: String): String =
    tablesRoot(spark).resolve(RocksDBCodec.safePathSegment(baseTable)).resolve("rocksdb").toString

  def sourceDependencyDbPath(spark: SparkSession, sourceTable: String): String =
    sourcesRoot(spark).resolve(RocksDBCodec.safePathSegment(sourceTable)).resolve("rocksdb").toString

  def existingMvDbPaths(spark: SparkSession): Seq[String] =
    existingShardDbPaths(mvsRoot(spark))

  def mvDbPathsForOwnershipProof(spark: SparkSession): Seq[String] =
    existingShardDbPaths(mvsRoot(spark), strict = true)

  def existingBaseTableDbPaths(spark: SparkSession): Seq[String] =
    existingShardDbPaths(tablesRoot(spark))

  def isExistingDb(path: String): Boolean = Files.exists(Paths.get(path).resolve("CURRENT"))

  private def existingShardDbPaths(root: Path, strict: Boolean = false): Seq[String] = {
    if (!strict && !Files.isDirectory(root)) return Seq.empty
    val children =
      try Files.list(root)
      catch { case _: NoSuchFileException if strict && Files.notExists(root, LinkOption.NOFOLLOW_LINKS) => return Nil }
    try {
      children
        .iterator()
        .asScala
        .map(_.resolve("rocksdb"))
        .filter(path =>
          if (strict) !Files.notExists(path, LinkOption.NOFOLLOW_LINKS) else Files.exists(path.resolve("CURRENT"))
        )
        .map(_.toString)
        .toVector
        .sorted
    } finally {
      children.close()
    }
  }
}
