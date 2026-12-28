package org.openivm.spark.streaming

import org.apache.hadoop.fs.{FileUtil, Path}
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.openivm.spark.commands.CreateStreamingTableCommand
import org.openivm.spark.common.{FeatureGate, StreamingDependencyCatalog}
import org.openivm.spark.parity.base.{InterceptMode, IvmParitySpecBase}

import java.io.File
import java.nio.charset.StandardCharsets
import java.util.concurrent.atomic.AtomicBoolean

class StreamingMetadataIsolationSpec extends IvmParitySpecBase("streaming-metadata-isolation") with InterceptMode {
  import StreamingTableMetadata._

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StreamingCheckpointArchiveUriKey -> new File(warehouseDir, "archive").toURI.toString,
    ManifestReadRetryTimeoutMsKey                -> "100",
    "spark.hadoop.fs.file.impl"                  -> classOf[StreamingDropTestFs].getName,
    "spark.hadoop.fs.file.impl.disable.cache"    -> "true"
  )

  private def write(path: Path, text: String): Unit = {
    val out = path.getFileSystem(spark.sessionState.newHadoopConf()).create(path, true)
    try out.write(text.getBytes(StandardCharsets.UTF_8))
    finally out.close()
  }

  private def start(statement: String): Unit = {
    val id     = sql(statement).head().getAs[String]("query_id")
    val writer = spark.streams.get(id)
    try writer.processAllAvailable()
    finally writer.stop()
  }

  it("isolates a malformed older archive but refuses corrupt or ambiguous required archives") {
    val name = "smi_archive"
    sql(s"CREATE TABLE ${name}_src USING DELTA AS SELECT 1 AS id")
    val statement = s"CREATE STREAMING TABLE $name AS SELECT id FROM STREAM ${name}_src"
    start(statement)
    val old = resolveDeltaTarget(spark, Seq(name), requireTableIdMarker = true)
    sql(s"DROP STREAMING TABLE $name")
    val dir        = archivePath(spark, old, spark.conf.get(FeatureGate.StreamingCheckpointArchiveUriKey))
    val fs         = dir.getFileSystem(spark.sessionState.newHadoopConf())
    val older      = fs.listStatus(dir).find(_.isDirectory).get.getPath
    val olderEvent = new Path(older, ArchiveEventFile)
    val olderText  = readText(fs, olderEvent)
    start(statement)
    val current = resolveDeltaTarget(spark, Seq(name), requireTableIdMarker = true)
    current.deltaTableId should not be old.deltaTableId
    val armed = new AtomicBoolean(true)
    StreamingDropTestFs.cut = Some(
      (
          (path: Path) => path.toUri.getPath == new Path(current.dataPath).toUri.getPath && armed.getAndSet(false)
      ) -> false
    )
    try {
      intercept[Exception](sql(s"DROP STREAMING TABLE $name"))
      armed.get() shouldBe false
    } finally StreamingDropTestFs.cut = None
    val required = fs.listStatus(dir).find(s => s.isDirectory && s.getPath != older).get.getPath
    val event    = new Path(required, ArchiveEventFile)
    val original = readText(fs, event)
    val cold     = spark.newSession()
    def resolve(): Option[StreamingDropRecovery.Drop] = StreamingDropRecovery.resolve(cold, Seq(name))
    write(event, "{")
    intercept[AnalysisException](resolve()).getMessage should include("Cannot read DROP metadata")
    readText(fs, event) shouldBe "{"
    StreamingDropRecovery.pendingDrop(cold, current.identity) shouldBe true
    write(event, original)
    val duplicate = new Path(dir, s"$CheckpointDirectory-1")
    FileUtil.copy(fs, required, fs, duplicate, false, spark.sessionState.newHadoopConf()) shouldBe true
    try intercept[AnalysisException](resolve()).getMessage should include("Ambiguous DROP archive")
    finally fs.delete(duplicate, true)
    write(olderEvent, "{")
    val payload = new Path(older, "offsets/retained")
    write(payload, "historical payload")
    val definition      = new Path(older, s"$OpenIvmDirectory/$DefinitionFile")
    val priorDefinition = readText(fs, definition)
    write(definition, "null")
    intercept[AnalysisException](resolve())
    readText(fs, olderEvent) shouldBe "{"
    write(definition, priorDefinition)
    resolve().get.archived shouldBe Some(required)
    cold.sql(s"DROP STREAMING TABLE IF EXISTS $name").head().getAs[String]("status") shouldBe "dropped"
    readText(fs, olderEvent) shouldBe "{"
    readText(fs, definition) shouldBe priorDefinition
    readText(fs, payload) shouldBe "historical payload"
    fs.exists(new Path(current.dataPath)) shouldBe false
    StreamingDropRecovery.pendingDrop(cold, current.identity) shouldBe false
    StreamingDependencyCatalog.lookup(cold, current.identity) shouldBe empty
    write(olderEvent, olderText)
  }

  it("propagates malformed live manifests during raw input scope preparation while allowing absence") {
    val name = "smi_manifest"
    sql(s"CREATE TABLE ${name}_src USING DELTA AS SELECT 1 AS id")
    val statement =
      s"CREATE STREAMING TABLE $name AS SELECT id FROM STREAM(${name}_src) WITH ('changeFeedMode'='log')"
    start(statement)
    val owned    = resolveDeltaTarget(spark, Seq(name), requireTableIdMarker = true)
    val spec     = spark.sessionState.sqlParser.parsePlan(statement).asInstanceOf[CreateStreamingTableCommand].spec
    val frame    = StreamingDatasetAccess.ofRows(spark, StreamingViewResolver.expand(spark, spec.query))
    val analyzed = frame.queryExecution.analyzed
    val definition =
      StreamingTableDefinition.build(spark, spec, analyzed, owned.identity, StreamingRuntimeOptions.parse(spec.options))
    val path     = definitionPath(owned)
    val fs       = path.getFileSystem(spark.sessionState.newHadoopConf())
    val original = readText(fs, path)
    def prepare(): Option[StreamingInputScope] =
      StreamingInputScope.prepare(spark, spec, analyzed, owned.identity, Some(owned.dataPath), definition)
    try {
      Seq("{", "null").foreach { malformed =>
        write(path, malformed)
        intercept[AnalysisException](prepare())
        readText(fs, path) shouldBe malformed
        spark.catalog.tableExists(name) shouldBe true
      }
      fs.delete(path, false) shouldBe true
      prepare() should not be empty
    } finally write(path, original)
    prepare() should not be empty
    assertMvCorrect(name, s"SELECT id FROM ${name}_src")
  }
}
