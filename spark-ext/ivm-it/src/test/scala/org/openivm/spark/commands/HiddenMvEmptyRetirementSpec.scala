package org.openivm.spark.commands

import java.nio.file.Paths

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.MvCatalog
import org.scalatest.funspec.AnyFunSpec

object HiddenMvEmptyRetirementDriver {
  def main(args: Array[String]): Unit = {
    if (args(1) == "crash") HiddenMvManagedRecoveryDriver.main(args)
    val root          = Paths.get(args(0))
    val spark         = HiddenMvPairRecoveryDriver.session(root, managedParent = true)
    val parent        = TableIdentifier("hpr_parent", Some("default"))
    var originalToken = ""
    try {
      val sourcePath = root.resolve("source").toUri.toString
      spark.sql(s"CREATE TABLE hpr_source USING DELTA LOCATION '$sourcePath'")
      val parentPath = MvCommandHelper.mvLocation(spark, parent)
      val staging    = ReservedCreate.managedStagingRoot(spark, parent.database, parentPath).get
      val pair       = ReservedCreate.loadManagedDiscovery(spark, parentPath, staging).get
      originalToken = pair.token
      require(HiddenMvNames.read(spark, pair).isEmpty, "A member executed before the reservation boundary")
      val source   = DeltaLog.forTable(spark, new Path(sourcePath))
      val before   = source.update()
      val expected = spark.read.format("delta").option("versionAsOf", before.version).load(sourcePath)
      if (args(2) == "inputs") {
        val foreign = new Path(pair.child.path, "unowned")
        val fs      = foreign.getFileSystem(spark.sessionState.newHadoopConf())
        val out     = fs.create(foreign, false)
        try out.writeUTF("Not part of the reserved CREATE")
        finally out.close()
        val refused =
          try {
            DropMaterializedViewCommand(parent, ifExists = true).run(spark)
            false
          } catch {
            case error: IllegalArgumentException => error.getMessage.contains("started member execution")
          }
        require(
          refused && fs.exists(foreign) &&
            ReservedCreate.loadManagedDiscovery(spark, parentPath, staging).contains(pair),
          "DROP removed or abandoned unproven member storage"
        )
        HiddenMvRetirement.requireLive(spark, pair)
        require(fs.delete(foreign, false), "Could not remove the fixture's foreign file")
      }
      DropMaterializedViewCommand(parent, ifExists = true).run(spark)
      HiddenMvRetirement.requireRetired(spark, pair)
      require(
        ReservedCreate.loadManagedDiscovery(spark, parentPath, staging).isEmpty &&
          MvCatalog.lookupStored(spark, parent).isEmpty &&
          MvCatalog.lookupStored(spark, TableIdentifier("hpr_child", Some("default"))).isEmpty,
        "Empty pair retirement retained discovery or member state"
      )
      DropMaterializedViewCommand(parent, ifExists = true).run(spark)
      val after = source.update()
      require(
        after.version == before.version && after.metadata.id == before.metadata.id,
        "DROP changed source progress"
      )
      val actual = spark.read.format("delta").load(sourcePath)
      require(
        actual.exceptAll(expected).count() == 0L && expected.exceptAll(actual).count() == 0L,
        "DROP changed source rows"
      )
    } finally spark.stop()
    HiddenMvManagedRecoveryDriver.main(Array(args(0), "recover", "seed"))
    val recreated = HiddenMvPairRecoveryDriver.session(root, managedParent = true)
    try {
      require(
        MvCatalog.lookupStored(recreated, parent).get.properties(HiddenMvParent.PairKey) != originalToken,
        "CREATE reused the retired reservation"
      )
    } finally recreated.stop()
  }
}

class HiddenMvEmptyRetirementSpec extends AnyFunSpec {
  Seq("reserved", "inputs").foreach { point =>
    it(s"drops an unexecuted managed pair after $point in a fresh JVM and reserves a new generation") {
      PairRecoveryJvm.run("org.openivm.spark.commands.HiddenMvEmptyRetirementDriver", point)
    }
  }
}
