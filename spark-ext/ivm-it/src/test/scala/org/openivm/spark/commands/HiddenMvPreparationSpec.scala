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
  def main(args: Array[String]): Unit = {
    val root   = Paths.get(args(0))
    val parent = TableIdentifier("hpr_parent", Some("default"))
    def pair(spark: SparkSession): ReservedCreate.Pair =
      ReservedCreate.loadUnmanagedDiscovery(spark, MvCommandHelper.mvLocation(spark, parent)).get
    if (args(1) == "crash") {
      HiddenMvPairRecoveryDriver.run(
        args,
        publicParent = true,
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
    val spark = HiddenMvPairRecoveryDriver.session(root)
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
    HiddenMvPublicRecoveryDriver.main(Array(args(0), "recover", "seed"))
  }
}

class HiddenMvPreparationSpec extends AnyFunSpec {
  it("retires exact unpublished child reverse edges after a crash and rebuilds the same pinned pair") {
    PairRecoveryJvm.run("org.openivm.spark.commands.HiddenMvPreparationDriver", "child-write")
  }
}
