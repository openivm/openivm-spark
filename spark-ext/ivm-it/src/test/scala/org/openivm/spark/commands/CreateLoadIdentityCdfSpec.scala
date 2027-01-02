package org.openivm.spark.commands

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{
  CreatePublicationLedger,
  DeltaCommitClassifier,
  DeltaTableVersion,
  MvCatalog,
  MvMetadata,
  RetainedDeltaRows
}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class CreateLoadIdentityCdfSpec extends IvmParitySpecBase("create-load-identity") with CdfMode {
  it("drops a pending first CREATE without a target, with or without staged input") {
    Seq(false, true).foreach { staged =>
      val name     = TableIdentifier(s"cli_pending_$staged")
      val location = MvCommandHelper.mvLocation(spark, name)
      val id       = java.util.UUID.randomUUID().toString
      val path     = java.nio.file.Paths.get(RetainedDeltaRows.statePath(spark, name.table))
      if (staged) RetainedDeltaRows.append(spark.sql("SELECT 1 AS k"), name.table, "unpublished", 0L, None)
      CreatePublicationLedger.record(spark, location, id, Some(name -> "v0"))
      CreatePublicationLedger.pending(spark, name, location, id, "v0") shouldBe true
      sql(s"DROP MATERIALIZED VIEW IF EXISTS ${name.table}")
      java.nio.file.Files.notExists(path) shouldBe true
      CreatePublicationLedger.published(spark, location, id) shouldBe true
    }
  }

  it("only adopts a hashless backing load for its original declaration") {
    sql("CREATE TABLE cli_source (k INT, v INT) USING DELTA")
    sql("INSERT INTO cli_source VALUES (1, 7), (1, 8)")
    val name                        = TableIdentifier("cli_view")
    val body                        = "SELECT k, SUM(v) AS s, COUNT(*) AS n FROM cli_source GROUP BY k"
    def create(query: String): Unit = sql(s"CREATE MATERIALIZED VIEW cli_view AS $query")
    create(body)
    val meta = MvCatalog.lookup(spark, name).get
    val id   = meta.properties(MvMetadata.TargetDeltaTableIdKey)
    sql("DROP VIEW cli_view")
    sql("DROP TABLE cli_view__ivm_data")
    MvCatalog.remove(spark, name)
    CreatePublicationLedger.forgetUnpublished(spark, name, meta.location, id)
    val error = intercept[IllegalStateException](create(body.replace("SUM(v)", "SUM(v + 1)")))
    error.getMessage should include("OPENIVM_CREATE_NOT_ADOPTED")
    MvCatalog.lookup(spark, name) shouldBe None
    create(body)
    val recovered = MvCatalog.lookup(spark, name).get
    recovered.properties(MvMetadata.TargetDeltaTableIdKey) shouldBe id
    recovered.lastVersion shouldBe meta.lastVersion
    assertMvCorrect("cli_view", body)
  }

  it("refuses a legacy hashless load without a CREATE proof before reusing any rows") {
    sql("CREATE TABLE cli_old_source (k INT) USING DELTA")
    sql("INSERT INTO cli_old_source VALUES (1), (2)")
    val name = TableIdentifier("cli_old")
    val body = "SELECT k FROM cli_old_source WHERE k > 0"
    sql(s"CREATE MATERIALIZED VIEW cli_old AS $body")
    val meta = MvCatalog.lookup(spark, name).get
    val id   = meta.properties(MvMetadata.TargetDeltaTableIdKey)
    sql("DROP TABLE cli_old")
    MvCatalog.remove(spark, name)
    CreatePublicationLedger.forgetUnpublished(spark, name, meta.location, id)
    val path = new Path(meta.location, "_openivm-direct-create-v1")
    path.getFileSystem(spark.sessionState.newHadoopConf()).delete(path, false) shouldBe true
    sql(s"ALTER TABLE delta.`${meta.location}` UNSET TBLPROPERTIES ('${CreateRecoveryProof.RequiredProperty}')")
    val before = DeltaTableVersion.requireSnapshot(spark, meta.location)
    val error  = intercept[IllegalStateException](sql(s"CREATE MATERIALIZED VIEW cli_old AS $body AND k > 1"))
    error.getMessage should include("OPENIVM_CREATE_NOT_ADOPTED")
    MvCatalog.lookup(spark, name) shouldBe None
    DeltaTableVersion.requireSnapshot(spark, meta.location).version shouldBe before.version
  }

  it("keeps a final mark through adaptive compaction but not through a changed binding") {
    sql("CREATE TABLE cli_target (k INT) USING DELTA")
    val base = DeltaTableVersion.requireSnapshot(spark, "cli_target")
    val log  = base.deltaLog
    def publish(version: Long, operation: String, action: String, tag: String = ""): Unit = {
      val info =
        s"""{"commitInfo":{"operation":"$operation","operationParameters":{},"txnId":"cli","userMetadata":"$tag"}}"""
      val path = new Path(log.logPath, f"$version%020d.json")
      log.store.write(path, Iterator(info, action), false, log.newDeltaHadoopConf())
      log.update().version shouldBe version
    }
    val first   = base.version + 1
    val written = base.metadata.copy(configuration = base.metadata.configuration.updated("_ivm_binding", "a"))
    publish(first, "SET TBLPROPERTIES", written.json, "openivm.refresh.v2;f=1")
    val adaptive = written.copy(configuration = written.configuration.updated("delta.targetFileSize.adaptive", "128m"))
    publish(first + 1, "OPTIMIZE_VORDER_FAST_REWRITE", adaptive.json)
    def evidence = DeltaCommitClassifier.ownWrites(log, base.version, Set("cli")).get
    evidence shouldBe DeltaCommitClassifier.OwnWrites(1, marked = true, premature = false)
    publish(
      first + 2,
      "OPTIMIZE",
      adaptive.copy(configuration = adaptive.configuration.updated("_ivm_binding", "b")).json
    )
    evidence shouldBe DeltaCommitClassifier.OwnWrites(2, marked = false, premature = true)
  }
}
