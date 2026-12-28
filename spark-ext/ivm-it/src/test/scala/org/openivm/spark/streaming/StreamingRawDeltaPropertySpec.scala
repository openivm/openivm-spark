package org.openivm.spark.streaming

import org.apache.spark.sql.delta.{DeltaLog, DeltaOperations}
import org.apache.spark.sql.delta.actions.AddFile
import org.openivm.spark.common.DeltaTableVersion
import org.scalatest.funspec.AnyFunSpec

class StreamingRawDeltaPropertySpec extends AnyFunSpec with StreamingSqlTestSupport {
  private def raw(name: String): Unit =
    spark
      .sql(
        s"""CREATE TABLE $name (id INT, value STRING) USING DELTA
           |TBLPROPERTIES ('delta.enableChangeDataFeed'='true', 'delta.enableDeletionVectors'='false')""".stripMargin
      )
      .collect()

  private def log(table: String): DeltaLog = DeltaTableVersion.deltaLogOption(spark, table).get

  /** Property-only commits: SQL for keys OSS Delta knows, a plain metadata commit for Fabric's own keys. */
  private def configure(table: String): Unit = {
    spark
      .sql(
        s"""ALTER TABLE $table SET TBLPROPERTIES ('delta.deletedFileRetentionDuration'='interval 30 days',
           |'delta.autoOptimize.optimizeWrite'='true')""".stripMargin
      )
      .collect()
    val properties = Map("delta.targetFileSize" -> "128m", "delta.parquet.vorder.enabled" -> "true")
    val txn        = log(table).startTransaction(None, None)
    txn.updateMetadata(txn.metadata.copy(configuration = txn.metadata.configuration ++ properties))
    txn.commit(Nil, DeltaOperations.SetTableProperties(properties))
    ()
  }

  /** Fabric's adaptive OPTIMIZE: one commit rewrites every file with dataChange=false and records the size. */
  private def adaptiveOptimize(table: String): Unit = {
    val source = log(table)
    val before = source.update()
    val txn    = source.startTransaction(None, None)
    txn.updateMetadata(
      before.metadata.copy(configuration =
        before.metadata.configuration.updated("delta.targetFileSize.adaptive", "256m")
      )
    )
    val rows    = spark.read.format("delta").option("versionAsOf", before.version).load(source.dataPath.toString)
    val removed = before.allFiles.collect().toList.map(_.removeWithTimestamp(dataChange = false))
    val added   = txn.writeFiles(rows.coalesce(1)).collect { case f: AddFile => f.copy(dataChange = false) }
    txn.commit(removed ++ added, DeltaOperations.Optimize(Nil, auto = false))
    ()
  }

  describe("read-neutral commits on streaming inputs") {
    Seq("log", "cdf").foreach { mode =>
      it(s"keeps a raw $mode stream exactly once across property commits and an adaptive OPTIMIZE") {
        val source = s"strprop_${mode}_src"
        val target = s"strprop_${mode}_out"
        raw(source)
        insertRows(source, "(1, 'a'), (1, 'a')")
        val ddl =
          s"""CREATE STREAMING TABLE $target OPTIONS ('trigger'='availableNow')
             |AS SELECT * FROM STREAM($source) WITH ('changeFeedMode'='$mode')""".stripMargin
        val first = createStreamingSqlToCompletion(ddl)
        configure(source)
        createStreamingSqlToCompletion(ddl).inputRows shouldBe 0L
        insertRows(source, "(2, 'b')")
        createStreamingSqlToCompletion(ddl).inputRows shouldBe 1L
        adaptiveOptimize(source)
        createStreamingSqlToCompletion(ddl).inputRows shouldBe 0L
        insertRows(source, "(3, 'c')")
        val last = createStreamingSqlToCompletion(ddl)
        last.status.queryId shouldBe first.status.queryId
        last.inputRows shouldBe 1L
        assertBagEqual(target, "SELECT * FROM VALUES (1, 'a'), (1, 'a'), (2, 'b'), (3, 'c')")
      }
    }

    it("keeps a stream that reads another stream's target exactly once across its adaptive OPTIMIZE") {
      val source     = "strprop_chain_src"
      val upstream   = "strprop_chain_up"
      val downstream = "strprop_chain_down"
      raw(source)
      insertRows(source, "(1, 'a'), (1, 'a')")
      val up =
        s"CREATE STREAMING TABLE $upstream OPTIONS ('trigger'='availableNow') AS SELECT * FROM STREAM($source)"
      val down =
        s"""CREATE STREAMING TABLE $downstream OPTIONS ('trigger'='availableNow')
           |AS SELECT id, upper(value) AS value FROM STREAM($upstream)""".stripMargin
      createStreamingSqlToCompletion(up)
      createStreamingSqlToCompletion(down)
      Seq("(2, 'b')", "(3, 'c')").foreach { rows =>
        adaptiveOptimize(upstream)
        createStreamingSqlToCompletion(down).inputRows shouldBe 0L
        insertRows(source, rows)
        createStreamingSqlToCompletion(up).inputRows shouldBe 1L
        createStreamingSqlToCompletion(down).inputRows shouldBe 1L
      }
      assertBagEqual(upstream, "SELECT * FROM VALUES (1, 'a'), (1, 'a'), (2, 'b'), (3, 'c')")
      assertBagEqual(downstream, "SELECT * FROM VALUES (1, 'A'), (1, 'A'), (2, 'B'), (3, 'C')")
    }
  }
}
