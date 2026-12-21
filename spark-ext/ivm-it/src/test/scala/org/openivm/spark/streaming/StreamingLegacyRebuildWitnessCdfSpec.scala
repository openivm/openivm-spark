package org.openivm.spark.streaming

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.node.ObjectNode
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{FeatureGate, StreamingDependencyCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.io.File
import java.nio.charset.StandardCharsets

class StreamingLegacyRebuildWitnessCdfSpec extends IvmParitySpecBase("stream-legacy-rebuild-witness") with CdfMode {
  import StreamingTableMetadata._

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StatePathKey                     -> new File(warehouseDir, "local").getAbsolutePath,
    FeatureGate.StateSyncUriKey                  -> new File(warehouseDir, "remote").toURI.toString,
    FeatureGate.StateSyncAsyncEnabledKey         -> "false",
    FeatureGate.StreamingCheckpointArchiveUriKey -> new File(warehouseDir, "archive").toURI.toString
  )

  private def declaration(name: String, projection: String, options: String = ""): String =
    s"CREATE STREAMING TABLE $name$options TBLPROPERTIES ('delta.enableChangeDataFeed'='true') " +
      s"AS SELECT $projection AS id FROM STREAM(${name}_source) WITH ('changeFeedMode'='cdf')"

  private def rebuild(name: String): String =
    declaration(name, "id + 10", " OPTIONS ('onQueryChange'='rebuild')")

  private def drain(name: String, statement: String): Unit = {
    val id     = sql(statement).head().getAs[String]("query_id")
    val writer = Option(spark.streams.get(id)).getOrElse(fail("Expected an active writer"))
    try writer.processAllAvailable()
    finally sql(s"ALTER STREAMING TABLE $name STOP").collect()
  }

  private def interrupt(name: String, bound: Boolean): StreamingTableTarget = {
    val hook: Seq[String] => Unit = _ => throw new IllegalStateException("base interruption")
    if (bound) setAfterTargetBoundHookForTesting(hook) else setAfterTargetCreatedHookForTesting(hook)
    try intercept[Exception](sql(rebuild(name)).collect()).getMessage should include("base interruption")
    finally {
      setAfterTargetCreatedHookForTesting(_ => ())
      setAfterTargetBoundHookForTesting(_ => ())
    }
    interruptedCreation(spark, Seq(name)).get
  }

  private def markers(target: StreamingTableTarget): Set[String] = {
    val dir = new Path(target.dataPath, "_openivm-streaming-children-v1")
    val fs  = dir.getFileSystem(spark.sessionState.newHadoopConf())
    if (fs.exists(dir)) fs.listStatus(dir).iterator.map(_.getPath.getName).toSet else Set.empty
  }

  // A pre-upgrade retry staged its random-ID replacement exactly like a first CREATE.
  private def asBaseRetry(original: StreamingTableTarget, next: StreamingTableTarget): Path = {
    val intent = pendingResetIntent(spark, next).get
    val staged = new Path(next.dataPath, s"_openivm-pending-rebuild-${resetBinding(intent)}.json")
    val base   = new Path(next.dataPath, "_openivm-pending-definition-v1.json")
    val fs     = staged.getFileSystem(spark.sessionState.newHadoopConf())
    fs.rename(staged, base) shouldBe true
    val mapper = new ObjectMapper()
    Seq(resetIntentPath(spark, original), resetIndexPath(spark, original.identity)).filter(fs.exists).foreach { path =>
      val v1 = mapper.readValue(readText(fs, path), classOf[ObjectNode])
      v1.remove("oldTableId")
      v1.remove("replacementTableId")
      writeReplacingAtomically(spark, path, v1.toString.getBytes(StandardCharsets.UTF_8))
    }
    pendingResetIntent(spark, next).get.reservedReplacementId should not be next.tableId
    base
  }

  Seq(false, true).foreach { bound =>
    it(s"keeps a base replacement staged as a first CREATE ${if (bound) "after" else "before"} binding") {
      val name = if (bound) "slrw_bound" else "slrw_new"
      sql(s"CREATE TABLE ${name}_source USING DELTA AS SELECT 1 AS id").collect()
      drain(name, declaration(name, "id"))
      val original = resolveDeltaTarget(spark, Seq(name), requireTableIdMarker = true)
      val next     = interrupt(name, bound)
      val base     = asBaseRetry(original, next)
      val intent   = pendingResetIntent(spark, next).get
      val fs       = base.getFileSystem(spark.sessionState.newHadoopConf())
      val log      = DeltaLog.forTable(spark, new Path(next.dataPath))
      val version  = log.update().version
      val before   = markers(next)
      val held     = base.suffix(".held")
      fs.rename(base, held) shouldBe true
      intercept[AnalysisException](sql(rebuild(name)).collect()).getMessage should include(
        "missing or mismatched pending definition"
      )
      fs.rename(held, base) shouldBe true
      log.update().version shouldBe version
      markers(next) shouldBe before
      interruptedCreation(spark, Seq(name)) shouldBe Some(next)
      pendingResetIntent(spark, next) shouldBe Some(intent)
      sql(s"INSERT INTO ${name}_source VALUES (2)").collect()
      drain(name, rebuild(name))
      resolveDeltaTarget(spark, Seq(name), requireTableIdMarker = true) shouldBe next
      pendingResetIntent(spark, next) shouldBe None
      fs.exists(base) shouldBe false
      StreamingDependencyCatalog.lookup(spark, next.identity).map(_.tableId) shouldBe Some(next.tableId)
      assertMvCorrect(name, s"SELECT id + 10 AS id FROM ${name}_source")
    }
  }
}
