package org.openivm.spark.commands

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Paths}

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{CdfWatermarkCatalog, MvCatalog, RewriteLineage}
import org.scalatest.funspec.AnyFunSpec

object HiddenMvRetirementDriver {
  def main(args: Array[String]): Unit = run(args, managedParent = false)

  def run(args: Array[String], managedParent: Boolean): Unit = {
    val root  = Paths.get(args(0))
    val phase = args(1)
    val stop  = args(2)
    if (phase == "crash")
      HiddenMvPairRecoveryDriver.run(
        Array(args(0), "crash", "seed"),
        publicParent = true,
        managedParent = managedParent
      )
    val spark         = HiddenMvPairRecoveryDriver.session(root, managedParent = managedParent)
    val parent        = TableIdentifier("hpr_parent", Some("default"))
    val child         = TableIdentifier("hpr_child", Some("default"))
    var originalToken = ""
    try {
      val sourcePath = root.resolve("source").toUri.toString
      spark.sql(s"CREATE TABLE hpr_source USING DELTA LOCATION '$sourcePath'")
      val parentPath = MvCommandHelper.mvLocation(spark, parent)
      val childPath  = root.resolve("child").toUri.toString
      val tokenFile  = root.resolve("retired-pair-token")
      if (phase == "crash") {
        val token = MvCatalog.lookupStored(spark, parent).get.properties(HiddenMvParent.PairKey)
        Files.write(tokenFile, token.getBytes(UTF_8))
      }
      originalToken = new String(Files.readAllBytes(tokenFile), UTF_8)
      val pair = ReservedCreate.recoverPair(
        spark,
        originalToken,
        HiddenMvPairRecoveryDriver.parentSql,
        parentPath,
        childPath
      )
      val sourceLog    = DeltaLog.forTable(spark, new Path(sourcePath))
      val sourceBefore = sourceLog.update()
      val expected     = spark.read.format("delta").option("versionAsOf", sourceBefore.version).load(sourcePath)
      if (phase == "recover") {
        if (!managedParent && stop == "parent")
          require(
            ReservedCreate.loadUnmanagedDiscovery(spark, parentPath).contains(pair),
            "Unmanaged retirement lost discovery after deleting the parent"
          )
        var retired = false
        try {
          HiddenMvTarget.withOwner(
            spark,
            HiddenMvTarget.Target(parent, child, pair, inputOperation = Some(RewriteLineage.sha256Utf8(pair.binding))),
            1700000000000000L
          ) {
            throw new IllegalStateException("A retired pair resumed publication")
          }
        } catch {
          case error: IllegalArgumentException if error.getMessage.contains("retired") => retired = true
        }
        require(retired, "Retirement did not fence publication")
      }
      if (phase == "crash") {
        var refused = false
        try DropMaterializedViewCommand(child, ifExists = true).run(spark)
        catch {
          case error: IllegalArgumentException if error.getMessage.contains("HIDDEN_MATERIALIZED_VIEW") =>
            refused = true
        }
        require(refused && MvCatalog.lookupStored(spark, child).nonEmpty, "A user dropped the hidden child")
      }
      HiddenMvRetirement.withBoundary { point =>
        if (phase == "crash" && (point == stop || stop == "cascade-child" && point == "child"))
          Runtime.getRuntime.halt(73)
      } {
        if (phase == "crash" && stop == "cascade-child") {
          val parentMeta = MvCatalog.lookupStored(spark, parent).get
          val childMeta  = MvCatalog.lookupStored(spark, child).get
          RefreshMutex.withLocks(
            MvCommandHelper.mvLockKeys(spark, parent, Some(parentMeta)) ++
              MvCommandHelper.mvLockKeys(spark, child, Some(childMeta))
          ) {
            MaterializedViewLifecycle.dropOne(spark, child, childMeta, "pair-cascade-retirement")
          }
        } else DropMaterializedViewCommand(parent, ifExists = true).run(spark)
      }
      require(phase == "recover", "Retirement did not reach its crash boundary")
      DropMaterializedViewCommand(parent, ifExists = true).run(spark)
      HiddenMvRetirement.requireRetired(spark, pair)
      if (!managedParent)
        require(
          ReservedCreate.loadUnmanagedDiscovery(spark, parentPath).isEmpty,
          "Pair retirement retained its unmanaged discovery generation"
        )
      ReservedCreate.managedStagingRoot(spark, parent.database, parentPath).foreach { staging =>
        require(
          ReservedCreate.loadManagedDiscovery(spark, parentPath, staging).isEmpty,
          "Pair retirement retained its managed discovery generation"
        )
      }
      require(
        MvCatalog.lookupStored(spark, parent).isEmpty && MvCatalog.lookupStored(spark, child).isEmpty &&
          !spark.catalog.tableExists(parent.unquotedString) && !spark.catalog.tableExists(child.unquotedString),
        "Pair retirement left a catalog registration"
      )
      Seq(parent, child).foreach { name =>
        require(
          CdfWatermarkCatalog
            .getAll(spark, MvCommandHelper.metaName(name), Seq("default.hpr_source"))
            .values
            .forall(_ < 0L),
          "Pair retirement retained source progress"
        )
      }
      val sourceAfter = sourceLog.update()
      require(
        sourceAfter.version == sourceBefore.version && sourceAfter.metadata.id == sourceBefore.metadata.id,
        "Pair retirement changed its source generation"
      )
      val actual = spark.read.format("delta").load(sourcePath)
      require(
        actual.exceptAll(expected).count() == 0L && expected.exceptAll(actual).count() == 0L,
        "Pair retirement changed source rows"
      )
    } finally spark.stop()
    HiddenMvPairRecoveryDriver.run(
      Array(args(0), "recover", "seed"),
      publicParent = true,
      managedParent = managedParent
    )
    val recreated = HiddenMvPairRecoveryDriver.session(root, managedParent = managedParent)
    try {
      require(
        MvCatalog.lookupStored(recreated, parent).get.properties(HiddenMvParent.PairKey) != originalToken,
        "Recreation reused the retired pair"
      )
    } finally recreated.stop()
  }
}

object HiddenMvManagedRetirementDriver {
  def main(args: Array[String]): Unit = HiddenMvRetirementDriver.run(args, managedParent = true)
}

class HiddenMvManagedRetirementSpec extends AnyFunSpec {
  Seq("journal", "child", "parent", "discovery").foreach { point =>
    it(s"retires the managed pair discovery after $point in a fresh JVM before recreation") {
      PairRecoveryJvm.run("org.openivm.spark.commands.HiddenMvManagedRetirementDriver", point)
    }
  }
}

class HiddenMvRetirementSpec extends AnyFunSpec {
  Seq("journal", "child", "parent", "cascade-child", "discovery").foreach { point =>
    it(s"finishes paired DROP after $point in a fresh JVM and recreates a new pair") {
      PairRecoveryJvm.run("org.openivm.spark.commands.HiddenMvRetirementDriver", point)
    }
  }
}
