package org.openivm.spark.streaming

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{InterceptMode, IvmParitySpecBase}

import java.io.File
import java.nio.file.Files
import scala.util.Try

/** #326: a streaming rebuild or a DROP whose delete of a materialized view's owned storage stopped partway, leaving
  * no Delta table there, finishes that delete on retry. Storage whose Delta log was removed outside OpenIVM is kept.
  */
abstract class StreamingPartialMvDeleteBase(slug: String, prefix: String, stateSync: Boolean)
    extends IvmParitySpecBase(slug)
    with InterceptMode {

  override protected def extraSparkConf: Map[String, String] =
    Map(FeatureGate.StreamingCheckpointArchiveUriKey -> new File(warehouseDir, "archive").toURI.toString) ++
      (if (!stateSync) Map.empty
       else
         Map(
           FeatureGate.StateSyncUriKey          -> new File(warehouseDir, "remote").toURI.toString,
           FeatureGate.StateSyncAsyncEnabledKey -> "false"
         ))

  private def runStream(statement: String): Unit = {
    val id    = sql(statement).head().getAs[String]("query_id")
    val query = Option(spark.streams.get(id)).getOrElse(fail("Stream did not start"))
    try query.processAllAvailable()
    finally query.stop()
  }

  private def rebuild(p: String): String =
    s"CREATE STREAMING TABLE $p OPTIONS ('onQueryChange'='rebuild') AS SELECT id + 10 AS id FROM STREAM ${p}_src"

  private def setup(p: String): File = {
    sql(s"CREATE TABLE ${p}_src USING DELTA AS SELECT 1 AS id")
    runStream(s"CREATE STREAMING TABLE $p AS SELECT id FROM STREAM ${p}_src")
    sql(s"CREATE MATERIALIZED VIEW ${p}_mv AS SELECT id FROM $p").collect()
    assertMvCorrect(s"${p}_mv", s"SELECT id FROM $p")
    val meta = MvCatalog.lookup(spark, TableIdentifier(s"${p}_mv")).getOrElse(fail(s"Missing MV ${p}_mv"))
    val uri  = new Path(meta.location).toUri
    if (uri.getScheme == null) new File(uri.getPath) else new File(uri)
  }

  private def messages(error: Throwable): String =
    Iterator.iterate(error)(_.getCause).takeWhile(_ != null).map(e => String.valueOf(e.getMessage)).mkString("\n")

  private def noDeltaTable(location: File): Boolean =
    location.exists() && Option(new File(location, "_delta_log").listFiles()).forall(_.isEmpty)

  /** Runs `statement` while `locked` is read-only, so its recursive delete of `location` stops partway. */
  private def stopsPartway(location: File, locked: File, logKept: Boolean)(statement: => Unit): Unit = {
    locked.setWritable(false, false) shouldBe true
    try messages(intercept[Exception](statement)) should include("registration retained for retry")
    finally locked.setWritable(true, false)
    noDeltaTable(location) shouldBe !logKept
  }

  private def foreignDirectory(location: File): File = {
    val dir = new File(location, "zz_locked")
    dir.mkdirs() shouldBe true
    Files.write(new File(dir, "blocker").toPath, Array[Byte](1))
    dir
  }

  private def gone(p: String, location: File): Unit = {
    location.exists() shouldBe false
    MvCatalog.lookup(spark, TableIdentifier(s"${p}_mv")) shouldBe empty
    spark.sessionState.catalog.tableExists(TableIdentifier(s"${p}_mv")) shouldBe false
  }

  /** Recreates the child and checks it, then again after a new parent row that `definition` resumes onto. */
  private def recreatedExact(p: String, definition: String): Unit = {
    sql(s"CREATE MATERIALIZED VIEW ${p}_mv AS SELECT id FROM $p").collect()
    assertMvCorrect(s"${p}_mv", s"SELECT id FROM $p")
    sql(s"INSERT INTO ${p}_src VALUES (2)").collect()
    runStream(definition)
    refreshMv(s"${p}_mv")
    assertMvCorrect(s"${p}_mv", s"SELECT id FROM $p")
  }

  private def retriedRebuild(p: String, locked: File => File, logKept: Boolean = false): Unit = {
    val location = setup(p)
    stopsPartway(location, locked(location), logKept)(runStream(rebuild(p)))
    runStream(rebuild(p))
    gone(p, location)
    assertMvCorrect(p, s"SELECT id + 10 AS id FROM ${p}_src")
    recreatedExact(p, rebuild(p))
  }

  it("a rebuild retried after its child's storage delete left an empty Delta log finishes the cascade") {
    retriedRebuild(s"${prefix}_e", identity)
  }

  it("a rebuild retried after its child's storage delete left files without a Delta log finishes the cascade") {
    retriedRebuild(s"${prefix}_f", foreignDirectory)
  }

  it("a rebuild retried after its child's storage delete kept the Delta log finishes the cascade") {
    retriedRebuild(s"${prefix}_k", new File(_, "_delta_log"), logKept = true)
  }

  it("DROP MATERIALIZED VIEW retried after its storage delete stopped partway removes the view") {
    val p        = s"${prefix}_d"
    val location = setup(p)
    stopsPartway(location, location, logKept = false)(sql(s"DROP MATERIALIZED VIEW ${p}_mv").collect())
    sql(s"DROP MATERIALIZED VIEW ${p}_mv").collect()
    gone(p, location)
    sql(s"DROP MATERIALIZED VIEW IF EXISTS ${p}_mv").collect()
    recreatedExact(p, s"CREATE STREAMING TABLE $p AS SELECT id FROM STREAM ${p}_src")
  }

  it("keeps the files of a view whose Delta log was removed outside OpenIVM") {
    val p        = s"${prefix}_x"
    val location = setup(p)
    deleteDir(new File(location, "_delta_log"))
    val files = location.listFiles().filter(_.isFile).map(_.getName).toSet
    files should not be empty
    Try(runStream(rebuild(p)))
    Try(sql(s"DROP MATERIALIZED VIEW IF EXISTS ${p}_mv").collect())
    location.listFiles().filter(_.isFile).map(_.getName).toSet shouldBe files
  }
}

class StreamingPartialMvDeleteLocalSpec
    extends StreamingPartialMvDeleteBase("streaming-partial-mv-delete", "spmd", false)

class StreamingPartialMvDeleteWitnessSpec
    extends StreamingPartialMvDeleteBase("streaming-partial-mv-delete-witness", "spmw", true)
