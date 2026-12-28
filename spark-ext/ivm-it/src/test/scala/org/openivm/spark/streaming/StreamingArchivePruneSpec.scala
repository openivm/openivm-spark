package org.openivm.spark.streaming

import java.io.File
import java.net.URI
import java.nio.charset.StandardCharsets
import java.util.UUID

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.node.ObjectNode
import org.apache.hadoop.fs.{FileUtil, Path}
import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{InterceptMode, IvmParitySpecBase}

import scala.jdk.CollectionConverters._

/** A rebuild or DROP of a streaming table archives its checkpoint. The archive keeps only OpenIVM's records, which
  * later operations read, and records the Spark checkpoint data it deleted, the state store included (#513).
  */
class StreamingArchivePruneSpec extends IvmParitySpecBase("streaming-archive-prune") with InterceptMode {
  private val archive = FeatureGate.StreamingCheckpointArchiveUriKey

  override protected def extraSparkConf: Map[String, String] =
    Map(
      archive                                   -> new File(warehouseDir, "archive").toURI.toString,
      "spark.hadoop.fs.file.impl"               -> classOf[StreamingDropTestFs].getName,
      "spark.hadoop.fs.file.impl.disable.cache" -> "true"
    )

  private val Records = Set(
    StreamingTableMetadata.ArchiveEventFile,
    "_openivm",
    StreamingTableMetadata.ArchivePrunedFile
  )

  private def target(name: String) =
    StreamingTableMetadata.resolveDeltaTarget(spark, Seq(name), requireTableIdMarker = true)

  private def declaration(name: String, filter: String) =
    s"CREATE STREAMING TABLE $name OPTIONS ('outputMode' = 'complete', 'onQueryChange' = 'rebuild') AS " +
      s"SELECT part, COUNT(*) AS n FROM STREAM ${name}_src WHERE $filter GROUP BY part"

  private def run(statement: String): Unit = {
    val id     = sql(statement).head().getAs[String]("query_id")
    val writer = Option(spark.streams.get(id)).getOrElse(fail("No streaming writer"))
    writer.processAllAvailable()
    writer.stop()
  }

  private def fs(path: Path) = path.getFileSystem(spark.sessionState.newHadoopConf())

  private def readBytes(path: Path): Array[Byte] = {
    val in = fs(path).open(path)
    try in.readAllBytes()
    finally in.close()
  }

  private def writeBytes(path: Path, bytes: Array[Byte]): Unit = {
    val out = fs(path).create(path, true)
    try out.write(bytes)
    finally out.close()
  }

  // Each archived checkpoint of `t`, with the names it holds apart from checksum files and a DROP's retirement proof.
  private def archived(t: StreamingTableTarget): Map[Path, Set[String]] = {
    val dir = StreamingTableMetadata.archivePath(spark, t, spark.conf.get(archive))
    if (!fs(dir).exists(dir)) Map.empty
    else
      fs(dir)
        .listStatus(dir)
        .iterator
        .filter(_.getPath.getName.startsWith(s"${StreamingTableMetadata.CheckpointDirectory}-"))
        .map(s =>
          s.getPath -> fs(s.getPath)
            .listStatus(s.getPath)
            .map(_.getPath.getName)
            .filterNot(name => name.startsWith(".") || name.startsWith("_openivm-drop-retirement"))
            .toSet
        )
        .toMap
  }

  // The entries each pass of an archive's record deleted, apart from checksum files, with their bytes.
  private def passes(dir: Path): Seq[Map[String, Long]] = {
    val record = new File(new URI(new Path(dir, StreamingTableMetadata.ArchivePrunedFile).toUri.toString))
    new ObjectMapper().readTree(record).get("passes").elements().asScala.toSeq.map { pass =>
      pass
        .get("removed")
        .elements()
        .asScala
        .map(entry => entry.get("name").asText() -> entry.get("bytes").asLong())
        .filterNot(_._1.startsWith("."))
        .toMap
    }
  }

  private def setUp(name: String): StreamingTableTarget = {
    sql(s"CREATE TABLE ${name}_src (id INT, part STRING) USING DELTA")
    sql(s"INSERT INTO ${name}_src VALUES (1, 'a'), (2, 'b'), (3, 'a')")
    run(declaration(name, "id > 0"))
    val live  = target(name)
    val state = new Path(live.checkpointLocation, "state")
    fs(state).exists(state) shouldBe true
    live
  }

  it("keeps only OpenIVM's records in the archive of a rebuilt stateful stream, and records the state it deleted") {
    val old = setUp("sap_rb")
    sql("INSERT INTO sap_rb_src VALUES (4, 'b')")
    run(declaration("sap_rb", "id > 1"))
    val archives = archived(old)
    archives should have size 1
    archives.values.head shouldBe Records
    val pass = passes(archives.keys.head)
    pass should have size 1
    pass.head.keySet should contain allOf ("state", "offsets", "commits", "metadata")
    pass.head("state") should be > 0L
    val live = target("sap_rb")
    fs(new Path(live.checkpointLocation, "state")).exists(new Path(live.checkpointLocation, "state")) shouldBe true
    assertMvCorrect("sap_rb", "SELECT part, COUNT(*) AS n FROM sap_rb_src WHERE id > 1 GROUP BY part")
  }

  it("retries pruning an already archived DROP after a partial payload deletion") {
    val name = "sap_retry"
    val old  = setUp(name)
    assertMvCorrect(name, s"SELECT part, COUNT(*) AS n FROM ${name}_src GROUP BY part")
    val drop = StreamingDropRecovery.resolve(spark, Seq(name)).get
    StreamingDropTestFs.cut = Some(
      (
          (path: Path) =>
            path.getName == "commits" &&
              path.getParent.getName.startsWith(s"${StreamingTableMetadata.CheckpointDirectory}-")
      ) -> true
    )
    val moved =
      try
        new Path(
          StreamingTableMetadata
            .archiveCheckpoint(
              spark,
              old,
              StreamingArchiveContext("drop", "partial prune", old.identity),
              Some(drop.binding)
            )
            .get
        )
      finally StreamingDropTestFs.cut = None
    val partial = archived(old)
    partial should have size 1
    partial(moved) should contain allOf ("state", "offsets")
    partial(moved) should not contain "commits"
    partial(moved) should not contain StreamingTableMetadata.ArchivePrunedFile
    StreamingDropRecovery.resolve(spark, Seq(name)).get.archived shouldBe Some(moved)

    sql(s"DROP STREAMING TABLE IF EXISTS $name").head().getAs[String]("status") shouldBe "dropped"
    spark.catalog.tableExists(name) shouldBe false
    archived(old) shouldBe Map(moved -> Records)
    passes(moved).head.keySet should contain allOf ("state", "offsets")
    StreamingDropRecovery.pendingDrop(spark, old.identity) shouldBe false
    sql(s"DROP STREAMING TABLE IF EXISTS $name").head().getAs[String]("status") shouldBe "not_found"
  }

  it("prunes a dropped stream's archive and archives kept whole before, and the DROP still finishes") {
    val old = setUp("sap_dr")
    run(declaration("sap_dr", "id > 1"))
    val earlier = archived(old).keys.head
    // An archive an earlier build kept whole still holds the stream's state store.
    val live = target("sap_dr")
    FileUtil.copy(
      fs(earlier),
      new Path(live.checkpointLocation, "state"),
      fs(earlier),
      new Path(earlier, "state"),
      false,
      spark.sessionState.newHadoopConf()
    ) shouldBe true
    sql("DROP STREAMING TABLE sap_dr").head().getAs[String]("status") shouldBe "dropped"
    spark.catalog.tableExists("sap_dr") shouldBe false
    val archives = archived(live)
    archives should have size 2
    archives.values.foreach(_ shouldBe Records)
    passes(earlier).map(_.keySet) should have size 2
    passes(earlier)(1).keySet shouldBe Set("state")
    passes(earlier)(1)("state") should be > 0L
    sql("DROP STREAMING TABLE IF EXISTS sap_dr").head().getAs[String]("status") shouldBe "not_found"
  }

  for (corruption <- Seq("unparseable", "mismatch", "definition_tail", "definition_root", "event_tail", "event_root"))
    it(s"does not prune an older archive with unproven ownership ($corruption)") {
      val name = s"sap_bad_$corruption"
      val old  = setUp(name)
      run(declaration(name, "id > 1"))
      val earlier = archived(old).keys.head
      val live    = target(name)
      for (entry <- Seq("state", "offsets"))
        FileUtil.copy(
          fs(earlier),
          new Path(live.checkpointLocation, entry),
          fs(earlier),
          new Path(earlier, entry),
          false,
          spark.sessionState.newHadoopConf()
        ) shouldBe true
      val file = new Path(
        earlier,
        if (corruption.startsWith("event")) StreamingTableMetadata.ArchiveEventFile
        else s"${StreamingTableMetadata.OpenIvmDirectory}/${StreamingTableMetadata.DefinitionFile}"
      )
      val invalid = corruption match {
        case "unparseable" => "{".getBytes(StandardCharsets.UTF_8)
        case "mismatch" =>
          val mapper   = new ObjectMapper()
          val manifest = mapper.readTree(readBytes(file))
          manifest.get("target").asInstanceOf[ObjectNode].put("tableId", UUID.randomUUID().toString)
          mapper.writeValueAsBytes(manifest)
        case value =>
          val suffix = if (value.endsWith("_tail")) "\n{trailing-invalid-json" else "\n{}"
          readBytes(file) ++ suffix.getBytes(StandardCharsets.UTF_8)
      }
      writeBytes(file, invalid)
      val receipt = new Path(earlier, StreamingTableMetadata.ArchivePrunedFile)
      if (corruption.contains("_")) fs(receipt).delete(receipt, false) shouldBe true
      def inventory(): Map[String, Seq[Byte]] = {
        val files  = fs(earlier).listFiles(earlier, true)
        val result = Map.newBuilder[String, Seq[Byte]]
        while (files.hasNext) {
          val path = files.next().getPath
          result += path.toString -> readBytes(path).toSeq
        }
        result.result()
      }
      val before = inventory()
      sql(s"DROP STREAMING TABLE $name").head().getAs[String]("status") shouldBe "dropped"
      inventory() shouldBe before
      val fresh = archived(live) - earlier
      fresh should have size 1
      fresh.values.head shouldBe Records
    }
}
