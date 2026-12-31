package org.openivm.spark.commands

import java.io.File

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{ChangeWatermark, MvCatalog, MvMetadata, RefreshPolicy, RewriteLineage}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class HiddenMvParentSpec extends IvmParitySpecBase("hidden-mv-parent") with CdfMode {
  Seq(false, true).foreach { interrupted =>
    it(s"publishes a real parent from its consumed core with interrupted load=$interrupted") {
      val prefix = if (interrupted) "hmp_retry" else "hmp_create"
      val source = prefix + "_source"
      sql(
        s"CREATE TABLE $source (id INT, amount BIGINT) USING DELTA " +
          "TBLPROPERTIES ('delta.enableChangeDataFeed'='true')"
      )
      sql(s"INSERT INTO $source VALUES (1, 10), (1, 20), (2, 5)")
      val coreSql = s"SELECT id, SUM(amount) AS total FROM $source GROUP BY id"
      val body = s"WITH core AS ($coreSql) SELECT id, total, current_timestamp() AS tick FROM core " +
        "WHERE total > dayofmonth(current_date())"
      val parent                 = TableIdentifier(prefix + "_parent", Some("default"))
      val child                  = TableIdentifier(prefix + "_child", Some("default"))
      val plan                   = spark.sql(body).queryExecution.analyzed
      val split                  = HiddenMvDefinition.admit(spark, child, body, plan, Nil).get
      val (names, schemas, _, _) = MvCommandHelper.collectSourceSchemas(plan)
      val cut                    = CdfCreateSnapshots.capture(spark, names, schemas, Nil, plan)
      val pair = ReservedCreate.reserveDiscoverablePair(
        spark,
        body,
        MvCommandHelper.mvLocation(spark, parent),
        new File(warehouseDir, prefix + "-private").toURI.toString
      )
      val operation = RewriteLineage.sha256Utf8(pair.token)
      val micros    = 1700000000000000L
      ReservedCreate.recordInput(
        spark,
        pair,
        ReservedCreate.PairInput(
          operation,
          -1L,
          -1L,
          cut.properties(CdfCreateSnapshots.Property),
          cut.sources.map(s => s.name -> s.schema.json).toMap,
          micros
        )
      )
      val target = HiddenMvTarget.Target(parent, child, pair, inputOperation = Some(operation))
      FabricLakehouseCatalog.reportDeltaPathsAsTables(spark)
      assert(MvCatalog.relationExists(spark, s"`delta`.`${pair.child.path}`"))
      HiddenMvTarget.withOwner(spark, target, micros) {
        val consumed = HiddenMvTarget(spark, target) {
          CreateMaterializedViewCommand(
            child,
            spark.sessionState.sqlParser.parseQuery(coreSql),
            target.properties,
            ifNotExists = true,
            Some("delta"),
            coreSql,
            refreshPolicy = RefreshPolicy.IncrementalStrict,
            inputDefaults = false
          ).run(spark)
          assert(MvCatalog.lookupStored(spark, child).get.usesBackingDataTable)
          HiddenMvTarget.consumption(spark, child, micros)
        }
        sql(s"INSERT INTO $source VALUES (1, 7), (3, 99)")
        def publish(): Unit = HiddenMvParent.publishCreate(spark, parent, body, split, consumed) {
          CreateMaterializedViewCommand(
            parent,
            spark.sessionState.sqlParser.parseQuery(body),
            Map.empty,
            ifNotExists = true,
            Some("delta"),
            body,
            refreshPolicy = RefreshPolicy.IncrementalStrict,
            inputDefaults = false
          ).run(spark)
          ()
        }
        if (interrupted) {
          val failure = intercept[IllegalStateException] {
            CommandConcurrencyInjection.withAfterCreateDataWrite(
              throw new IllegalStateException("interrupted paired parent load")
            )(publish())
          }
          assert(failure.getMessage == "interrupted paired parent load")
        }
        publish()
        val meta = MvCatalog.lookupStored(spark, parent).get
        assert(meta.properties(MvMetadata.TargetDeltaTableIdKey) == pair.parent.tableId)
        assert(meta.properties(HiddenMvParent.PairKey) == pair.token)
        assert(meta.properties(ReservedCreate.ConsumedKey) == consumed)
        assert(meta.changeWatermarks == cut.versions.map { case (name, version) =>
          name -> ChangeWatermark.DeltaVersion(version)
        })
        val snapshot = DeltaLog.forTable(spark, new Path(pair.parent.path)).update()
        assert(snapshot.metadata.id == pair.parent.tableId)
        assert(snapshot.metadata.configuration(ReservedCreate.ConsumedKey) == consumed)
        assert(ReservedCreate.discoverPair(spark, body, pair.parent.path, pair.child.path).contains(pair))
        val actual   = spark.table(parent.unquotedString)
        val expected = cut.initialRows(spark, ClockWindow.freeze(spark, plan, micros).get)
        assert(actual.exceptAll(expected).count() == 0L)
        assert(expected.exceptAll(actual).count() == 0L)
        assert(!spark.catalog.tableExists(child.unquotedString))
        intercept[IllegalArgumentException](RefreshMaterializedViewCommand(child).run(spark))
        intercept[IllegalArgumentException](RefreshMaterializedViewCommand(parent).run(spark))
        intercept[IllegalArgumentException](DropMaterializedViewCommand(parent, ifExists = false).run(spark))
        HiddenMvRetirement.requireLive(spark, pair)
        val before = MvCatalog.lookupStored(spark, parent)
        publish()
        assert(MvCatalog.lookupStored(spark, parent) == before)
        if (!interrupted) {
          sql(s"DROP TABLE ${parent.unquotedString}")
          val foreign = new File(warehouseDir, prefix + "-foreign").toURI.toString
          sql(s"CREATE TABLE ${parent.unquotedString} USING DELTA LOCATION '$foreign' AS SELECT 7 AS foreign_id")
          intercept[AnalysisException](publish())
          val held        = spark.table(parent.unquotedString)
          val foreignRows = spark.sql("SELECT 7 AS foreign_id")
          assert(held.exceptAll(foreignRows).count() == 0L)
          assert(foreignRows.exceptAll(held).count() == 0L)
          assert(MvCatalog.lookupStored(spark, parent) == before)
          sql(s"DROP TABLE ${parent.unquotedString}")
          publish()
          val restored = spark.table(parent.unquotedString)
          assert(restored.exceptAll(expected).count() == 0L)
          assert(expected.exceptAll(restored).count() == 0L)
        }
      }
      val parentBefore = MvCatalog.lookupStored(spark, parent)
      val childBefore  = MvCatalog.lookupStored(spark, child)
      val versionsBefore =
        Seq(pair.parent, pair.child).map(member => DeltaLog.forTable(spark, new Path(member.path)).update().version)
      val publicReplacement = intercept[IllegalArgumentException] {
        sql(s"CREATE OR REPLACE MATERIALIZED VIEW ${parent.unquotedString} AS SELECT id, amount FROM $source")
      }
      assert(publicReplacement.getMessage.contains("HIDDEN_MATERIALIZED_VIEW_PAIR"))
      val replacement = intercept[AnalysisException] {
        RefreshMutex.withLocks(MvCommandHelper.mvLockKeys(spark, parent, parentBefore)) {
          MaterializedViewReplacement.admit(
            spark,
            parent,
            parentBefore.get,
            Some(pair.parent.path),
            parentBefore.get.querySql,
            readerRebuild = false
          )
        }
      }
      assert(replacement.getMessage.contains("hidden materialized-view pair"))
      assert(MvCatalog.lookupStored(spark, parent) == parentBefore)
      assert(MvCatalog.lookupStored(spark, child) == childBefore)
      assert(
        Seq(pair.parent, pair.child).map(member =>
          DeltaLog.forTable(spark, new Path(member.path)).update().version
        ) == versionsBefore
      )
      val actual   = spark.table(parent.unquotedString)
      val expected = cut.initialRows(spark, ClockWindow.freeze(spark, plan, micros).get)
      assert(actual.exceptAll(expected).count() == 0L)
      assert(expected.exceptAll(actual).count() == 0L)
    }
  }
}
