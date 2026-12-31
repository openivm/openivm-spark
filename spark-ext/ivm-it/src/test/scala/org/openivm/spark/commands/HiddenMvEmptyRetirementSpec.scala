package org.openivm.spark.commands

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Paths}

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

object HiddenMvUnmanagedEmptyRetirementDriver {
  def main(args: Array[String]): Unit = {
    val root   = Paths.get(args(0))
    val phase  = args(1)
    val stop   = args(2)
    val spark  = HiddenMvPairRecoveryDriver.session(root)
    val parent = TableIdentifier("huer_parent", Some("default"))
    try {
      val sourcePath = root.resolve("source").toUri.toString
      spark.sql(s"CREATE TABLE huer_source (id INT) USING DELTA LOCATION '$sourcePath'")
      if (phase == "crash") spark.sql("INSERT INTO huer_source VALUES (1), (1), (2)")
      val source     = DeltaLog.forTable(spark, new Path(sourcePath))
      val before     = source.update()
      val parentPath = MvCommandHelper.mvLocation(spark, parent)
      val childPath  = root.resolve("child").toUri.toString
      val receipt    = root.resolve("empty-retirement")
      val binding    = "unmanaged-empty-retirement"
      val pair =
        if (phase == "crash") {
          val reserved = ReservedCreate.reserveDiscoverablePair(spark, binding, parentPath, childPath)
          Files.write(
            receipt,
            s"${reserved.token}\n${before.metadata.id}\n${before.version}".getBytes(UTF_8)
          )
          reserved
        } else {
          val token = new String(Files.readAllBytes(receipt), UTF_8).split("\n").head
          ReservedCreate.recoverPair(spark, token, binding, parentPath, childPath)
        }
      val original = new String(Files.readAllBytes(receipt), UTF_8).split("\n")
      require(before.metadata.id == original(1) && before.version == original(2).toLong)
      val expected = spark.read.format("delta").option("versionAsOf", original(2)).load(sourcePath)
      if (phase == "crash" && stop == "foreign") {
        Seq(pair.parent, pair.child).foreach { member =>
          val foreign = new Path(member.path, "unowned")
          val fs      = foreign.getFileSystem(spark.sessionState.newHadoopConf())
          val out     = fs.create(foreign, false)
          try out.writeUTF("Foreign data")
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
              ReservedCreate.loadUnmanagedDiscovery(spark, parentPath).contains(pair),
            "Unmanaged empty DROP removed or abandoned foreign data"
          )
          HiddenMvRetirement.requireLive(spark, pair)
          require(fs.delete(foreign, false), "Cannot remove the fixture's foreign file")
        }
      }
      if (phase == "recover" && Set("parent-discovery", "parent")(stop))
        require(
          ReservedCreate.loadUnmanagedDiscovery(spark, parentPath).contains(pair),
          "Unmanaged empty retirement lost discovery after releasing its parent marker"
        )
      HiddenMvRetirement.withBoundary { boundary =>
        if (phase == "crash" && boundary == (if (stop == "foreign") "journal" else stop))
          Runtime.getRuntime.halt(73)
      } {
        DropMaterializedViewCommand(parent, ifExists = true).run(spark)
      }
      require(phase == "recover", "DROP did not reach its crash boundary")
      DropMaterializedViewCommand(parent, ifExists = true).run(spark)
      HiddenMvRetirement.requireRetired(spark, pair)
      require(
        ReservedCreate.loadUnmanagedDiscovery(spark, parentPath).isEmpty &&
          MvCatalog.lookupStored(spark, parent).isEmpty &&
          !spark.catalog.tableExists(parent.unquotedString),
        "Unmanaged empty retirement retained its generation"
      )
      val after = source.update()
      require(after.metadata.id == original(1) && after.version == original(2).toLong)
      val actual = spark.read.format("delta").load(sourcePath)
      require(
        actual.exceptAll(expected).count() == 0L && expected.exceptAll(actual).count() == 0L,
        "Unmanaged empty retirement changed source rows"
      )
      val replacement = ReservedCreate.reserveDiscoverablePair(spark, binding, parentPath, childPath)
      require(replacement.token != pair.token, "Recreation reused the retired reservation")
      DropMaterializedViewCommand(parent, ifExists = true).run(spark)
      HiddenMvRetirement.requireRetired(spark, replacement)
    } finally spark.stop()
  }
}

class HiddenMvUnmanagedEmptyRetirementSpec extends AnyFunSpec {
  Seq("discovery-retained", "journal", "child", "parent-discovery", "parent", "discovery", "foreign").foreach { point =>
    it(s"recovers unmanaged empty retirement after $point without dropping foreign data or reusing its generation") {
      PairRecoveryJvm.run("org.openivm.spark.commands.HiddenMvUnmanagedEmptyRetirementDriver", point)
    }
  }
}
