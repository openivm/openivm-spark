package org.openivm.spark.commands

import java.nio.file.Paths
import java.util.concurrent.TimeUnit

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{MvCatalog, RewriteLineage}
import org.scalatest.funspec.AnyFunSpec

object HiddenMvPreparationDriver {
  def main(args: Array[String]): Unit = run(args, managedParent = false)

  def run(args: Array[String], managedParent: Boolean): Unit = {
    val root   = Paths.get(args(0))
    val parent = TableIdentifier("hpr_parent", Some("default"))
    def pair(spark: SparkSession): ReservedCreate.Pair = {
      val path = MvCommandHelper.mvLocation(spark, parent)
      ReservedCreate
        .managedStagingRoot(spark, parent.database, path)
        .fold(
          ReservedCreate.loadUnmanagedDiscovery(spark, path)
        )(staging => ReservedCreate.loadManagedDiscovery(spark, path, staging))
        .get
    }
    if (args(1) == "crash") {
      HiddenMvPairRecoveryDriver.run(
        args,
        publicParent = true,
        managedParent = managedParent,
        beforeCrash = spark => {
          val reserved               = pair(spark)
          val prepared               = HiddenMvPreparation.read(spark, reserved, reserved.child).get
          val deadline               = System.nanoTime() + TimeUnit.SECONDS.toNanos(30)
          def protectedLoad: Boolean = MvCatalog.protectsLoad(spark, prepared.name, prepared.sources, prepared.proof)
          while (!protectedLoad && System.nanoTime() < deadline) Thread.sleep(25L)
          require(protectedLoad, "CREATE did not use its durable preparation proof")
        }
      )
    }
    val spark = HiddenMvPairRecoveryDriver.session(root, managedParent = managedParent)
    try {
      spark.sql(s"CREATE TABLE hpr_source USING DELTA LOCATION '${root.resolve("source").toUri}'")
      val reserved = pair(spark)
      val target = HiddenMvNames
        .read(spark, reserved)
        .get
        .copy(
          inputOperation = Some(RewriteLineage.sha256Utf8(reserved.binding))
        )
      val input    = ReservedCreate.recoverInput(spark, reserved, target.inputOperation.get).get
      val prepared = HiddenMvPreparation.read(spark, reserved, reserved.child).get
      require(MvCatalog.lookupStored(spark, prepared.name).isEmpty, "The fixture published its child")
      val beforeDrop   = DeltaLog.forTable(spark, new Path(reserved.child.path)).update()
      val expectedRows = spark.read.format("delta").option("versionAsOf", beforeDrop.version).load(reserved.child.path)
      var refused      = false
      try DropMaterializedViewCommand(parent, ifExists = true).run(spark)
      catch {
        case error: IllegalArgumentException if error.getMessage.contains("HIDDEN_MATERIALIZED_VIEW_PENDING_CREATE") =>
          refused = true
      }
      require(refused, "DROP admitted an unpublished pair")
      HiddenMvRetirement.requireLive(spark, reserved)
      require(pair(spark) == reserved, "DROP changed the pending pair discovery")
      require(
        HiddenMvPreparation.read(spark, reserved, reserved.child).contains(prepared) &&
          ReservedCreate.recoverInput(spark, reserved, target.inputOperation.get).contains(input),
        "DROP changed the pending pair journals"
      )
      val afterDrop = DeltaLog.forTable(spark, new Path(reserved.child.path)).update()
      require(
        afterDrop.version == beforeDrop.version && afterDrop.metadata.id == beforeDrop.metadata.id,
        "DROP changed the unpublished child generation"
      )
      val actualRows = spark.read.format("delta").load(reserved.child.path)
      require(
        actualRows.exceptAll(expectedRows).count() == 0L && expectedRows.exceptAll(actualRows).count() == 0L,
        "DROP changed unpublished child rows"
      )
      require(
        MvCatalog.protectsLoad(spark, prepared.name, prepared.sources, prepared.proof),
        "The fresh driver lost the unpublished member's reverse edges"
      )
      HiddenMvTarget.withOwner(spark, target, input.clockMicros) {
        RefreshMutex.withLocks(MvCommandHelper.mvLockKeys(spark, prepared.name, None)) {
          MvCatalog.withLifecycle(spark, prepared.name) {
            val snapshot = DeltaLog.forTable(spark, new Path(reserved.child.path)).update()
            require(
              snapshot.metadata.id == reserved.child.tableId &&
                snapshot.metadata.configuration.get(ReservedCreate.PairKey).contains(reserved.token),
              "Unpublished member changed generation"
            )
            ReservedCreate.remove(
              spark,
              reserved.child.path,
              snapshot,
              snapshot.metadata.configuration(ReservedCreate.Key)
            )
            MvCatalog.discardPreparation(spark, prepared.name, prepared.sources, prepared.proof)
            require(
              !MvCatalog.protectsLoad(spark, prepared.name, prepared.sources, prepared.proof),
              "The stopped CREATE still protects discarded rows"
            )
          }
        }
      }
    } finally spark.stop()
    HiddenMvPairRecoveryDriver.run(
      Array(args(0), "recover", "seed"),
      publicParent = true,
      managedParent = managedParent
    )
  }
}

object HiddenMvManagedPreparationDriver {
  def main(args: Array[String]): Unit = HiddenMvPreparationDriver.run(args, managedParent = true)
}

class HiddenMvPreparationSpec extends AnyFunSpec {
  Seq("HiddenMvPreparationDriver", "HiddenMvManagedPreparationDriver").foreach { driver =>
    it(s"refuses unpublished DROP then retires exact reverse edges and rebuilds the pinned pair with $driver") {
      PairRecoveryJvm.run(s"org.openivm.spark.commands.$driver", "child-write")
    }
  }
}
