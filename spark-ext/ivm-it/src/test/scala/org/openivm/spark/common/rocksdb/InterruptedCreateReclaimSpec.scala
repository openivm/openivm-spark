package org.openivm.spark.common.rocksdb

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.commands.CommandConcurrencyInjection
import org.openivm.spark.common.{
  DeltaTableVersion,
  FeatureGate,
  LakehouseRoots,
  MvCatalog,
  OpenIvmCreateNotAdoptedException
}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}
import org.openivm.spark.streaming.{
  MaterializedCreateWriter,
  StreamingDependencyWitness,
  StreamingTableDefinition,
  StreamingTableMetadata
}

import java.io.{File, IOException}

class InterruptedCreateReclaimSpec extends IvmParitySpecBase("interrupted-create-reclaim") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncUriKey          -> new File(warehouseDir, "remote").toURI.toString,
    FeatureGate.StateSyncAsyncEnabledKey -> "false"
  )

  private def original(source: String) = s"SELECT k, COUNT(*) AS n, SUM(v) AS s FROM $source GROUP BY k"
  private def changed(source: String)  = s"SELECT k, COUNT(*) AS n, SUM(v) AS s FROM $source WHERE v > 15 GROUP BY k"

  private def create(
      view: String,
      query: String,
      replace: Boolean = false,
      ifNotExists: Boolean = false
  ): String =
    s"CREATE ${if (replace) "OR REPLACE " else ""}MATERIALIZED VIEW ${if (ifNotExists) "IF NOT EXISTS " else ""}$view AS $query"

  private def causes(error: Throwable): List[Throwable] =
    Iterator.iterate(error)(_.getCause).takeWhile(_ != null).toList

  private def source(name: String): String = {
    sql(s"CREATE TABLE $name (k INT, v INT) USING DELTA")
    sql(s"INSERT INTO $name VALUES (1, 10), (1, 20), (2, 30), (3, 5)")
    name
  }

  private def deltaId(data: Path): String = DeltaLog.forTable(spark, data).update().metadata.id

  private def assertLoadCorrect(data: Path, query: String): Unit = {
    val expected = spark.sql(query)
    val actual   = spark.read.format("delta").load(data.toString).selectExpr(expected.columns.toIndexedSeq: _*)
    actual.exceptAll(expected).count() shouldBe 0L
    expected.exceptAll(actual).count() shouldBe 0L
  }

  private def removeStagedProof(data: Path): Unit = {
    val snapshot = DeltaLog.forTable(spark, data).update()
    val token    = snapshot.metadata.configuration("openivm.create.writeToken")
    val staged =
      new Path(LakehouseRoots.workRoot(spark), f"_ivm/create-proofs/*/$token/${snapshot.version}%020d")
    val fs      = staged.getFileSystem(spark.sessionState.newHadoopConf())
    val markers = fs.globStatus(staged)
    markers should have size 1
    fs.delete(markers.head.getPath, false) shouldBe true
  }

  /** Leaves the load and receipt of a driver lost right after the CTAS data write or, with `sealing`, after
    * certification while sealing the CREATE receipt. Either way the published state predates the registration and
    * the final CREATE proof, and the next driver restores it into an empty local root. The precommit proof survives.
    */
  private def interruptCreate(view: String, query: String, sealing: Boolean = false): Path = {
    val warehouse = new Path(spark.conf.get("spark.sql.warehouse.dir"))
    val fs        = warehouse.getFileSystem(spark.sessionState.newHadoopConf())
    val saved     = new Path(warehouse, s"$view-saved")
    val lost = new IOException(
      if (sealing) "driver lost while sealing the CREATE receipt" else "driver lost after the CTAS data write"
    )
    var data = Option.empty[Path]
    def crash(): Unit = {
      OpenIvmStateSync.backupNow(spark)
      data = Seq(s"${view}__ivm_data", view).map(name => new Path(warehouse, s"_ivm/views/$name")).find(fs.exists)
      fs.rename(data.get, saved) shouldBe true
      throw lost
    }
    def run() = causes(intercept[Exception](sql(create(view, query)).collect())) should contain(lost)
    if (sealing) {
      StreamingTableMetadata.setBeforeReplaceHookForTesting { path =>
        if (data.isEmpty && path.getName.startsWith("create-")) crash()
      }
      try run()
      finally StreamingTableMetadata.setBeforeReplaceHookForTesting(_ => ())
    } else CommandConcurrencyInjection.withAfterCreateDataWrite(crash())(run())
    fs.rename(saved, data.get) shouldBe true
    OpenIvmRocksDBRegistry.closeAll()
    deleteDir(new File(warehouseDir, "_openivm"))
    OpenIvmStateSync.resetForTesting()
    data.get
  }

  Seq(false, true).foreach { replace =>
    val statement = if (replace) "CREATE OR REPLACE" else "CREATE"
    it(s"builds a changed $statement fresh over an interrupted CREATE's load") {
      val src  = source(s"icr_changed_${replace}_src")
      val view = s"icr_changed_${replace}_mv"
      val data = interruptCreate(view, original(src))
      val load = deltaId(data)
      intercept[OpenIvmCreateNotAdoptedException] {
        sql(create(view, changed(src), ifNotExists = true)).collect()
      }.mismatch shouldBe "staged_proof"
      deltaId(data) shouldBe load
      assertLoadCorrect(data, original(src))
      sql(create(view, changed(src), replace)).collect()
      deltaId(data) should not be load
      assertMvCorrect(view, changed(src))
      sql(s"INSERT INTO $src VALUES (2, 40), (4, 50)")
      refreshMv(view)
      assertMvCorrect(view, changed(src))
    }
  }

  it("lets DROP IF EXISTS remove an interrupted CREATE's load") {
    val src  = source("icr_drop_src")
    val view = "icr_drop_mv"
    val data = interruptCreate(view, original(src))
    sql(s"DROP MATERIALIZED VIEW IF EXISTS $view").collect()
    data.getFileSystem(spark.sessionState.newHadoopConf()).exists(data) shouldBe false
    sql(create(view, changed(src))).collect()
    assertMvCorrect(view, changed(src))
  }

  it("refuses an unproven interrupted load to the same declaration until DROP IF EXISTS reclaims it") {
    val src  = source("icr_same_src")
    val view = "icr_same_mv"
    val data = interruptCreate(view, original(src))
    val load = deltaId(data)
    removeStagedProof(data)
    Seq(false, true).foreach { ifNotExists =>
      intercept[OpenIvmCreateNotAdoptedException] {
        sql(create(view, original(src), ifNotExists = ifNotExists)).collect()
      }.mismatch shouldBe "staged_proof"
    }
    deltaId(data) shouldBe load
    assertLoadCorrect(data, original(src))
    sql(s"DROP MATERIALIZED VIEW IF EXISTS $view").collect()
    sql(create(view, original(src))).collect()
    deltaId(data) should not be load
    assertMvCorrect(view, original(src))
  }

  it("adopts a proven interrupted load with its original source cut instead of rebuilding it") {
    val src  = source("icr_proven_src")
    val view = "icr_proven_mv"
    val cut  = DeltaTableVersion.requireLatest(spark, src)
    def runAs[A](id: String)(f: => A): A = {
      val sc       = spark.sparkContext
      val previous = sc.getLocalProperty("openivm.run_id")
      sc.setLocalProperty("openivm.run_id", id)
      try f
      finally sc.setLocalProperty("openivm.run_id", previous)
    }
    val data       = runAs("original")(interruptCreate(view, original(src)))
    val normalized = StreamingTableMetadata.normalizePath(spark, data)
    val index      = StreamingTableMetadata.resetIndexPath(spark, normalized)
    val receipt    = new Path(index.getParent, s"create-${index.getName}")
    val file       = MaterializedCreateWriter.companion(receipt)
    val fs         = file.getFileSystem(spark.sessionState.newHadoopConf())
    def read(file: Path): String = {
      val stream = fs.open(file)
      try org.apache.commons.io.IOUtils.toString(stream, java.nio.charset.StandardCharsets.UTF_8)
      finally stream.close()
    }
    val initial = read(receipt)
    val json    = new ObjectMapper()
    val pending = json.readTree(read(file))
    pending.path("publisher").path("runId").asText() shouldBe "original"
    pending.has("deltaTableId") shouldBe false
    val before = DeltaLog.forTable(spark, data).update()
    sql(s"INSERT INTO $src VALUES (2, 40), (4, 50)")
    runAs("recovery")(sql(create(view, original(src), ifNotExists = true)).collect())
    val adopted = DeltaLog.forTable(spark, data).update()
    adopted.metadata.id shouldBe before.metadata.id
    adopted.version shouldBe before.version
    val meta = MvCatalog.lookup(spark, TableIdentifier(view)).get
    val binding =
      Seq(view, original(src), MvCatalog.mvIdentity(meta), meta.properties(StreamingDependencyWitness.SourcesKey))
        .map(v => s"${v.length}:$v")
        .mkString
    val nonce = adopted.metadata.configuration(StreamingDependencyWitness.CreateKey)
    initial shouldBe StreamingTableDefinition.sha256(s"$binding\n$nonce")
    read(receipt) shouldBe StreamingTableDefinition.sha256(s"$initial\n${adopted.metadata.id}")
    json.readTree(read(file)).path("creator").path("runId").asText() shouldBe "original"
    def published(run: String, id: String, version: Long) = MaterializedCreateWriter.publishedBy(
      spark,
      normalized,
      binding,
      id,
      version,
      spark.sparkContext.applicationId,
      "openivm.run_id",
      run
    )
    published("recovery", adopted.metadata.id, adopted.version) shouldBe true
    published("original", adopted.metadata.id, adopted.version) shouldBe false
    published("recovery", before.metadata.id, adopted.version + 1L) shouldBe false
    published("recovery", "different", adopted.version) shouldBe false
    assertMvCorrect(view, original(s"$src VERSION AS OF $cut"))
    refreshMv(view)
    assertMvCorrect(view, original(src))
  }

  it("keeps an interrupted load that another relation claims") {
    val src  = source("icr_claimed_src")
    val view = "icr_claimed_mv"
    val data = interruptCreate(view, original(src))
    val load = deltaId(data)
    spark.sql(s"CREATE TABLE icr_claimed_alias USING DELTA LOCATION '$data'")
    intercept[OpenIvmCreateNotAdoptedException] {
      sql(create(view, changed(src))).collect()
    }.mismatch shouldBe "staged_proof"
    sql(s"DROP MATERIALIZED VIEW IF EXISTS $view").collect()
    deltaId(data) shouldBe load
    assertMvCorrect("icr_claimed_alias", original(src))
  }

  it("keeps an interrupted load that already reached certification") {
    val src  = source("icr_certified_src")
    val view = "icr_certified_mv"
    val data = interruptCreate(view, original(src), sealing = true)
    val load = deltaId(data)
    val fs   = data.getFileSystem(spark.sessionState.newHadoopConf())
    fs.listStatus(new Path(data, "_openivm-streaming-children-v1")) should not be empty
    intercept[OpenIvmCreateNotAdoptedException] {
      sql(create(view, changed(src))).collect()
    }.mismatch shouldBe "staged_proof"
    sql(s"DROP MATERIALIZED VIEW IF EXISTS $view").collect()
    deltaId(data) shouldBe load
    assertLoadCorrect(data, original(src))
  }
}
