package org.openivm.spark.streaming

import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.commands.CommandConcurrencyInjection
import org.openivm.spark.common.MvCatalog
import org.scalatest.funspec.AnyFunSpec

class StreamingRebuildLateChildSpec extends AnyFunSpec with StreamingSqlTestSupport {

  private def rebuild(table: String): String =
    s"CREATE STREAMING TABLE $table OPTIONS ('onQueryChange'='rebuild') AS SELECT id + 10 AS id FROM STREAM ${table}_src"

  private def interruptedRebuild(table: String): Unit = {
    createDeltaSource(s"${table}_src", "id INT")
    insertRows(s"${table}_src", "(1)")
    process(createStreamingSql(s"CREATE STREAMING TABLE $table AS SELECT id FROM STREAM ${table}_src"))
    spark.sql(s"CREATE MATERIALIZED VIEW ${table}_mv AS SELECT id FROM $table").collect()
    StreamingTableManager.setBeforeCascadeDropHookForTesting { target =>
      if (target.name.last == s"${table}_mv")
        throw new IllegalStateException("Injected interruption at materialized-view cleanup")
    }
    try
      intercept[IllegalStateException](createStreamingSql(rebuild(table))).getMessage should include(
        "Injected interruption"
      )
    finally StreamingTableManager.setBeforeCascadeDropHookForTesting((_: StreamingTableCascadeTarget) => ())
  }

  describe("children of a streaming table with a pending rebuild") {
    it("refuses replacement inputs in the deletion plan before stopping any writer") {
      import StreamingTableMetadata._
      val root  = "srlc_cycle"
      val child = s"${root}_child"
      val leaf  = s"${root}_leaf"
      createDeltaSource(s"${root}_src", "id INT")
      insertRows(s"${root}_src", "(1)")
      val writers = Seq(root -> s"${root}_src", child -> root, leaf -> child).map { case (table, source) =>
        process(createStreamingSql(s"CREATE STREAMING TABLE $table AS SELECT id FROM STREAM $source"))
      }
      val targets = Seq(root, child, leaf).map(n => resolveDeltaTarget(spark, Seq(n), requireTableIdMarker = true))
      spark.sql(s"CREATE TABLE ${root}_alias USING DELTA LOCATION '${targets.last.dataPath}'").collect()
      Seq(
        s"SELECT id FROM STREAM $child",
        s"SELECT id FROM STREAM $leaf",
        s"SELECT e.id FROM STREAM ${root}_src e JOIN ${root}_alias d ON e.id = d.id"
      ).foreach { body =>
        val sql = s"CREATE STREAMING TABLE $root OPTIONS ('onQueryChange'='rebuild') AS $body"
        intercept[AnalysisException](createStreamingSql(sql)).getMessage should include("overlaps target")
        writers.foreach(_.isActive shouldBe true)
        pendingResetIntent(spark, targets.head) shouldBe None
        targets.foreach { target =>
          resolveDeltaTarget(spark, target.name, requireTableIdMarker = true) shouldBe target
          archivedCheckpoints(target) shouldBe empty
          assertBagEqual(target.sqlIdentifier, "SELECT 1 AS id")
        }
      }
    }

    it("checks each rebuild archive against the whole plan before stopping writers on admission and retry") {
      import StreamingTableMetadata._
      import java.nio.file.{Files, Paths}
      val root  = "srlc_archive"
      val child = s"${root}_child"
      createSource(s"${root}_src")
      appendRows(s"${root}_src", "(1, 'one', 'p')")
      val a       = process(createStreaming(root, readStream(s"${root}_src"), s"SELECT * FROM STREAM ${root}_src"))
      val b       = process(createStreaming(child, readStream(root), s"SELECT * FROM STREAM $root"))
      val parent  = resolveDeltaTarget(spark, Seq(root), requireTableIdMarker = true)
      val dep     = resolveDeltaTarget(spark, Seq(child), requireTableIdMarker = true)
      val archive = spark.conf.get(org.openivm.spark.common.FeatureGate.StreamingCheckpointArchiveUriKey)
      val dir     = Paths.get(archivePath(spark, dep, archive).toUri.getPath)
      Files.createDirectories(dir.getParent)
      Files.createSymbolicLink(dir, Paths.get(new org.apache.hadoop.fs.Path(parent.dataPath).toUri.getPath))
      try {
        val input   = readStream(s"${root}_src").where("id > 0")
        val options = Map("onQueryChange" -> "rebuild")
        val sql     = s"SELECT * FROM STREAM ${root}_src WHERE id > 0"
        def check(expected: Option[StreamingTableResetIntent]): Unit = {
          intercept[AnalysisException](createStreaming(root, input, sql, options = options)).getMessage should include(
            "archive destination"
          )
          pendingResetIntent(spark, parent) shouldBe expected
          Seq(a, b).foreach(_.isActive shouldBe true)
          Seq(parent, dep).foreach { target =>
            resolveDeltaTarget(spark, target.name, requireTableIdMarker = true) shouldBe target
            assertBagEqual(target.sqlIdentifier, s"SELECT * FROM ${root}_src")
          }
        }
        check(None)
        val old = readManifest(spark, parent)
        val requested = StreamingTableDefinition.build(
          spark,
          StreamingTableSpec(Seq(root), sql, input.queryExecution.logical, options = options),
          input.queryExecution.analyzed,
          parent.identity,
          StreamingRuntimeOptions.parse(options)
        )
        check(
          Some(
            writeOrVerifyResetIntent(
              spark,
              parent,
              requested.fingerprint,
              old.sourcePaths,
              StreamingTableDefinition
                .rebuildDecision(old.definitionHash, old.semanticJson, old.diagnosticJson, requested),
              Seq(
                StreamingTableCascadeTarget(
                  "streaming",
                  dep.name,
                  dep.identity,
                  dep.dataPath,
                  dep.deltaTableId,
                  dep.tableId,
                  readManifest(spark, dep).sourcePaths,
                  Some(parent.identity)
                )
              )
            )
          )
        )
      } finally Files.delete(dir)
    }

    it("refuses a journaled replacement that reads a still-live descendant") {
      import StreamingTableMetadata._
      val root  = "srlc_cycle_retry"
      val child = s"${root}_child"
      createSource(s"${root}_src")
      appendRows(s"${root}_src", "(1, 'one', 'p')")
      val a        = process(createStreaming(root, readStream(s"${root}_src"), s"SELECT * FROM STREAM ${root}_src"))
      val b        = process(createStreaming(child, readStream(root), s"SELECT * FROM STREAM $root"))
      val original = resolveDeltaTarget(spark, Seq(root), requireTableIdMarker = true)
      val old      = readManifest(spark, original)
      val dep      = resolveDeltaTarget(spark, Seq(child), requireTableIdMarker = true)
      val input    = readStream(child)
      val options  = Map("onQueryChange" -> "rebuild")
      val sql      = s"SELECT * FROM STREAM $child"
      val requested = StreamingTableDefinition.build(
        spark,
        StreamingTableSpec(Seq(root), sql, input.queryExecution.logical, options = options),
        input.queryExecution.analyzed,
        original.identity,
        StreamingRuntimeOptions.parse(options)
      )
      val intent = writeOrVerifyResetIntent(
        spark,
        original,
        requested.fingerprint,
        old.sourcePaths,
        StreamingTableDefinition.rebuildDecision(old.definitionHash, old.semanticJson, old.diagnosticJson, requested),
        Seq(
          StreamingTableCascadeTarget(
            "streaming",
            dep.name,
            dep.identity,
            dep.dataPath,
            dep.deltaTableId,
            dep.tableId,
            readManifest(spark, dep).sourcePaths,
            Some(original.identity)
          )
        )
      )
      intercept[AnalysisException](createStreaming(root, input, sql, options = options)).getMessage should include(
        "overlaps target"
      )
      pendingResetIntent(spark, original) shouldBe Some(intent)
      Seq(a, b).foreach(_.isActive shouldBe true)
      Seq(original, dep).foreach { target =>
        resolveDeltaTarget(spark, target.name, requireTableIdMarker = true) shouldBe target
        archivedCheckpoints(target) shouldBe empty
        assertBagEqual(target.sqlIdentifier, s"SELECT * FROM ${root}_src")
      }
    }

    it("refuses a new materialized view until the rebuild completes") {
      interruptedRebuild("srlc_a")
      val late = "CREATE MATERIALIZED VIEW srlc_a_late AS SELECT id FROM srlc_a"
      intercept[Exception](spark.sql(late).collect()).getMessage should include("has a pending rebuild")
      MvCatalog.lookup(spark, TableIdentifier("srlc_a_late")) shouldBe None

      process(createStreamingSql(rebuild("srlc_a")))
      spark.sql(late).collect()
      assertBagEqual("srlc_a_late", "SELECT id FROM srlc_a")
    }

    it("checks a path-only FULL reader and a static lookup under a different catalog name") {
      interruptedRebuild("srlc_path")
      val parent = StreamingTableMetadata.resolveDeltaTarget(spark, Seq("srlc_path"), requireTableIdMarker = true)
      val path   = parent.dataPath
      val full   = s"CREATE MATERIALIZED VIEW srlc_path_late REFRESH POLICY FULL AS SELECT id FROM delta.`$path`"
      val journals = Seq(
        StreamingTableMetadata.resetIntentPath(spark, parent),
        StreamingTableMetadata.resetIndexPath(spark, parent.identity)
      )
      val fs = journals.head.getFileSystem(spark.sessionState.newHadoopConf())
      // Make the interruption visible only after discovery, at the locked CREATE admission boundary.
      journals.foreach(file => fs.rename(file, file.suffix(".held")) shouldBe true)
      CommandConcurrencyInjection.withBeforeCreateBody {
        journals.foreach(file => fs.rename(file.suffix(".held"), file) shouldBe true)
      } {
        intercept[AnalysisException](spark.sql(full).collect()).getMessage should include("has a pending rebuild")
      }
      spark.sql(s"CREATE TABLE srlc_path_alias USING DELTA LOCATION '$path'").collect()
      val lookup = "CREATE STREAMING TABLE srlc_lookup AS SELECT a.id FROM STREAM srlc_path_src a " +
        "JOIN srlc_path_alias b ON a.id = b.id"
      intercept[AnalysisException](createStreamingSql(lookup)).getMessage should include("has a pending rebuild")
      spark.catalog.tableExists("srlc_path_late") shouldBe false
      spark.catalog.tableExists("srlc_lookup") shouldBe false
      assertBagEqual("srlc_path", "SELECT 1 AS id")
    }

    it("refuses a live child outside a journaled closure even without state sync") {
      interruptedRebuild("srlc_plan")
      spark.sql("CREATE MATERIALIZED VIEW srlc_plan_leaf AS SELECT id FROM srlc_plan_mv").collect()
      intercept[AnalysisException](createStreamingSql(rebuild("srlc_plan"))).getMessage should include("reset plan")
      assertBagEqual("srlc_plan_leaf", "SELECT 1 AS id")
      assertBagEqual("srlc_plan", "SELECT 1 AS id")
      spark.sql("DROP MATERIALIZED VIEW srlc_plan_leaf").collect()
      process(createStreamingSql(rebuild("srlc_plan")))
      assertBagEqual("srlc_plan", "SELECT 11 AS id")
    }

    it("refuses a new streaming table until the rebuild completes") {
      interruptedRebuild("srlc_b")
      val late = "CREATE STREAMING TABLE srlc_b_late AS SELECT id FROM STREAM srlc_b"
      intercept[Exception](createStreamingSql(late)).getMessage should include("has a pending rebuild")
      spark.catalog.tableExists("srlc_b_late") shouldBe false

      process(createStreamingSql(rebuild("srlc_b")))
      process(createStreamingSql(late))
      assertBagEqual("srlc_b_late", "SELECT id FROM srlc_b")
    }
  }
}
