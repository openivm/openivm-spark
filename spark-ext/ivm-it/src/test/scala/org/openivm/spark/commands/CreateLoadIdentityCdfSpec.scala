package org.openivm.spark.commands

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{CreatePublicationLedger, DeltaCommitClassifier, DeltaTableVersion, MvCatalog, MvMetadata}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class CreateLoadIdentityCdfSpec extends IvmParitySpecBase("create-load-identity") with CdfMode {
  it("only adopts a hashless backing load for its original declaration") {
    sql("CREATE TABLE cli_source (k INT, v INT) USING DELTA")
    sql("INSERT INTO cli_source VALUES (1, 7), (1, 8)")
    val name = TableIdentifier("cli_view")
    val body = "SELECT k, SUM(v) AS s, COUNT(*) AS n FROM cli_source GROUP BY k"
    def create(query: String): Unit = sql(s"CREATE MATERIALIZED VIEW cli_view AS $query")
    create(body)
    val meta = MvCatalog.lookup(spark, name).get
    val id = meta.properties(MvMetadata.TargetDeltaTableIdKey)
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

  it("keeps a final mark through adaptive compaction but not through a changed binding") {
    sql("CREATE TABLE cli_target (k INT) USING DELTA")
    val base = DeltaTableVersion.requireSnapshot(spark, "cli_target")
    val log = base.deltaLog
    def publish(version: Long, operation: String, action: String, tag: String = ""): Unit = {
      val info = s"""{"commitInfo":{"operation":"$operation","txnId":"cli","userMetadata":"$tag"}}"""
      val path = new Path(log.logPath, f"$version%020d.json")
      log.store.write(path, Iterator(info, action), false, log.newDeltaHadoopConf())
      log.update().version shouldBe version
    }
    val first = base.version + 1
    val written = base.metadata.copy(configuration = base.metadata.configuration.updated("_ivm_binding", "a"))
    publish(first, "SET TBLPROPERTIES", written.json, "openivm.refresh.v2;f=1")
    val adaptive = written.copy(configuration = written.configuration.updated("delta.targetFileSize.adaptive", "128m"))
    publish(first + 1, "OPTIMIZE_VORDER_FAST_REWRITE", adaptive.json)
    def evidence = DeltaCommitClassifier.ownWrites(log, base.version, Set("cli")).get
    evidence shouldBe DeltaCommitClassifier.OwnWrites(1, marked = true, premature = false)
    publish(first + 2, "OPTIMIZE", adaptive.copy(configuration = adaptive.configuration.updated("_ivm_binding", "b")).json)
    evidence shouldBe DeltaCommitClassifier.OwnWrites(2, marked = false, premature = true)
  }
}
