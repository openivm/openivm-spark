package org.openivm.spark.commands

import java.nio.file.Paths

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{ChangeWatermark, MvCatalog, RewriteLineage}
import org.scalatest.funspec.AnyFunSpec

object HiddenMvPairRefreshRecoveryDriver {
  def main(args: Array[String]): Unit = run(args)

  def run(args: Array[String], profile: Boolean = false): Unit = {
    val root  = Paths.get(args(0))
    val phase = args(1)
    val stop  = args(2)
    if (phase == "crash")
      HiddenMvPairRecoveryDriver.run(Array(args(0), "crash", "seed"), publicParent = true, profile = profile)
    val spark = HiddenMvPairRecoveryDriver.session(root, profile)
    try {
      val sourcePath = root.resolve("source").toUri.toString
      spark.sql(s"CREATE TABLE hpr_source USING DELTA LOCATION '$sourcePath'")
      val coreSql   = HiddenMvPairRecoveryDriver.coreSql
      val parentSql = HiddenMvPairRecoveryDriver.parentSql
      val parent    = TableIdentifier("hpr_parent", Some("default"))
      val child     = TableIdentifier("hpr_child", Some("default"))
      val pair = ReservedCreate
        .discoverPair(
          spark,
          parentSql,
          MvCommandHelper.mvLocation(spark, parent),
          root.resolve("child").toUri.toString
        )
        .get
      val operation = RewriteLineage.sha256Utf8("refresh:" + pair.binding)
      def halt(point: String): Unit =
        if (phase == "crash" && (stop == point || stop == "unmarked" && point == "parent-written"))
          Runtime.getRuntime.halt(73)
      if (phase == "crash") {
        spark.sql("UPDATE hpr_source SET amount = 50 WHERE id = 2")
        val plan                   = spark.sql(coreSql).queryExecution.analyzed
        val (names, schemas, _, _) = MvCommandHelper.collectSourceSchemas(plan)
        val cut                    = CdfCreateSnapshots.capture(spark, names, schemas, Nil, plan)
        ReservedCreate.recordInput(
          spark,
          pair,
          ReservedCreate.PairInput(
            operation,
            DeltaLog.forTable(spark, new Path(pair.parent.path)).update().version,
            MvCatalog.lookupStored(spark, child).get.lastVersion,
            cut.properties(CdfCreateSnapshots.Property),
            cut.sources.map(s => s.name -> s.schema.json).toMap,
            1700086400000000L
          )
        )
        spark.sql("DELETE FROM hpr_source WHERE id = 1")
      }
      halt("inputs")
      val input  = ReservedCreate.recoverInput(spark, pair, operation).get
      val cut    = CdfCreateSnapshots.fromJournal(input.sourceCut, input.schemas)
      val target = HiddenMvTarget.Target(parent, child, pair, inputOperation = Some(operation))
      HiddenMvTarget.withOwner(spark, target, input.clockMicros) {
        val token = HiddenMvTarget(spark, target) {
          CommandConcurrencyInjection.withBeforeRefreshFinalize(halt("child-write")) {
            RefreshMaterializedViewCommand(child).run(spark)
          }
          halt("child-published")
          val meta = MvCatalog.lookupStored(spark, child).get
          require(
            meta.changeWatermarks == cut.versions.map { case (source, version) =>
              source -> ChangeWatermark.DeltaVersion(version)
            },
            "Recovered child cursor differs from the pair input cut"
          )
          val childRows     = HiddenMvTarget.rows(spark, child, meta.lastVersion)
          val expectedChild = cut.initialRows(spark, spark.sql(coreSql).queryExecution.analyzed)
          require(
            childRows.exceptAll(expectedChild).count() == 0L &&
              expectedChild.exceptAll(childRows).count() == 0L,
            "Recovered child applied changes twice or skipped them"
          )
          val parentLog = DeltaLog.forTable(spark, new Path(pair.parent.path))
          val before    = parentLog.update()
          val token =
            if (before.version == input.parentVersion)
              HiddenMvTarget.consumption(spark, child, input.clockMicros)
            else before.metadata.configuration(ReservedCreate.ConsumedKey)
          require(
            ReservedCreate.recoverConsumption(spark, pair, token).input == operation,
            "Recovered parent consumed another pair operation"
          )
          halt("consumed")
          token
        }
        val plan   = spark.sql(parentSql).queryExecution.analyzed
        val split  = ClockFreeCore.split(spark, parentSql, plan).get
        val prior  = MvCatalog.lookupStored(spark, parent).get
        val before = DeltaLog.forTable(spark, new Path(pair.parent.path)).update()
        if (stop == "unmarked" && phase == "crash") spark.conf.set(RefreshCommitEvidence.UnmarkedKey, "true")
        var refused = false
        try {
          HiddenMvParent.publishRefresh(spark, parent, parentSql, split, token) {
            CommandConcurrencyInjection.withBeforeRefreshFinalize(halt("parent-written")) {
              RefreshMaterializedViewCommand(parent).run(spark)
            }
          }
        } catch {
          case e: DeltaInputRefresh.UnprovenTarget if stop == "unmarked" && phase == "recover" =>
            require(e.getMessage.contains("hidden_core_publication_unproven"), "Unexpected refusal")
            refused = true
        }
        halt("parent-published")
        val head = DeltaLog.forTable(spark, new Path(pair.parent.path)).update()
        val meta = MvCatalog.lookupStored(spark, parent).get
        if (stop == "unmarked")
          require(
            refused && head.version == before.version && head.metadata == before.metadata && meta == prior,
            "Unproven parent publication was restored or acknowledged"
          )
        else
          require(
            head.version == input.parentVersion + 1L && meta.lastVersion == head.version &&
              meta.properties(ReservedCreate.ConsumedKey) == token &&
              head.metadata.configuration(ReservedCreate.ConsumedKey) == token &&
              meta.changeWatermarks == cut.versions.map { case (source, version) =>
                source -> ChangeWatermark.DeltaVersion(version)
              },
            "Parent refresh duplicated its generation or published mismatched state"
          )
        val actual   = spark.table(parent.unquotedString)
        val expected = cut.initialRows(spark, ClockWindow.freeze(spark, plan, EvaluationClock.now()).get)
        require(
          actual.exceptAll(expected).count() == 0L && expected.exceptAll(actual).count() == 0L,
          "Recovered parent mixed child versions or clock instants"
        )
      }
    } finally spark.stop()
  }
}

class HiddenMvPairRefreshRecoverySpec extends AnyFunSpec {
  Seq("inputs", "child-write", "child-published", "consumed", "parent-written", "parent-published").foreach { point =>
    it(s"recovers an exact paired REFRESH in a fresh JVM after $point") {
      PairRecoveryJvm.run("org.openivm.spark.commands.HiddenMvPairRefreshRecoveryDriver", point)
    }
  }
  it("refuses an unmarked paired parent write without restoring or acknowledging it") {
    PairRecoveryJvm.run("org.openivm.spark.commands.HiddenMvPairRefreshRecoveryDriver", "unmarked")
  }
}
