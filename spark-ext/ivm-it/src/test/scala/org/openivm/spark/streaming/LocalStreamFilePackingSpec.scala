package org.openivm.spark.streaming

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths}

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.delta.DeltaLog
import org.scalatest.funspec.AnyFunSpec

class LocalStreamFilePackingSpec extends AnyFunSpec with StreamingCheckpointParityTestSupport {
  override protected def extraSparkConf: Map[String, String] = Map("spark.default.parallelism" -> "4")

  it("packs a local batch of tiny text files, preserves duplicates and does not replay archived input") {
    val inbox   = Files.createDirectories(Paths.get(scratchPath("packed-text-inbox")))
    val archive = scratchPath("packed-text-archive")
    val output  = "packed_text"
    val ddl = s"""CREATE STREAMING TABLE $output
                 |TBLPROPERTIES ('trigger' = 'availableNow', 'outputMode' = 'append', 'onQueryChange' = 'fail')
                 |AS SELECT trim(value) AS word FROM STREAM(text.`$inbox`)
                 |WITH ('pathGlobFilter' = '*.txt', 'cleanSource' = 'archive', 'sourceArchiveDir' = '$archive')""".stripMargin
    def add(i: Int, s: String): Unit = {
      Files.write(inbox.resolve(i.toString + ".txt"), (s + "\n").getBytes(StandardCharsets.UTF_8))
    }
    def countFiles(): Long = DeltaLog.forTable(spark, new Path(deltaTableLocation(output))).update().allFiles.count()
    add(1, " a")
    add(2, "a ")
    add(3, "b")
    val first = createStreamingSqlToCompletion(ddl).status
    countFiles() shouldBe 1L
    assertBagEqual(output, "SELECT * FROM VALUES ('a'), ('a'), ('b')")
    add(4, "a")
    add(5, "c")
    createStreamingSqlToCompletion(ddl).status.queryId shouldBe first.queryId
    countFiles() shouldBe 2L
    assertBagEqual(output, "SELECT * FROM VALUES ('a'), ('a'), ('a'), ('b'), ('c')")
    createStreamingSqlToCompletion(ddl).inputRows shouldBe 0L
    countFiles() shouldBe 2L
    assert(!StreamingTableRegistry.ownsCurrentBatch(spark.sparkContext))
  }

  it("packs a tiny local UNION ALL after expansion and preserves the offsets of both branches") {
    val input  = "packed_union_source"
    val output = "packed_union"
    spark.sql(s"CREATE TABLE $input (id INT) USING DELTA").collect()
    val branch = s"SELECT pos, v FROM STREAM($input) LATERAL VIEW POSEXPLODE(array(id, 2)) AS pos, v"
    val ddl    = s"CREATE STREAMING TABLE $output OPTIONS ('trigger'='availableNow') AS $branch UNION ALL $branch"
    def files  = DeltaLog.forTable(spark, new Path(deltaTableLocation(output))).update().allFiles.count()
    def check(): Unit = {
      createStreamingSqlToCompletion(ddl)
      val batch = branch.replace(s"STREAM($input)", input)
      assertBagEqual(output, s"$batch UNION ALL $batch")
    }
    spark.sql(s"INSERT INTO $input VALUES (1), (NULL), (1)").collect()
    check()
    files shouldBe 1L
    spark.sql(s"INSERT INTO $input VALUES (1), (5)").collect()
    check()
    files shouldBe 2L
    createStreamingSqlToCompletion(ddl).inputRows shouldBe 0L
    files shouldBe 2L
  }
}
