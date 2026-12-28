package org.openivm.spark.streaming

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.delta.DeltaLog
import org.scalatest.funspec.AnyFunSpec

class StreamingResetPathOwnershipSpec extends AnyFunSpec with StreamingSqlTestSupport {

  override protected def beforeAll(): Unit = {
    super.beforeAll()
    StreamingPathFault.install(spark)
  }

  override protected def afterEach(): Unit =
    try StreamingPathFault.disarm()
    finally super.afterEach()

  private def interrupt(table: String): (StreamingTableTarget, String) = {
    val location = new Path(spark.conf.get("spark.sql.warehouse.dir"), s"$table-data").toUri.getPath
    val rebuild = s"CREATE STREAMING TABLE $table OPTIONS ('onQueryChange'='rebuild') LOCATION '$location' " +
      s"AS SELECT id + 10 AS id FROM STREAM ${table}_src"
    createDeltaSource(s"${table}_src", "id INT")
    insertRows(s"${table}_src", "(1)")
    process(
      createStreamingSql(s"CREATE STREAMING TABLE $table LOCATION '$location' AS SELECT id FROM STREAM ${table}_src")
    )
    val old = StreamingTableMetadata.resolveDeltaTarget(spark, Seq(table), requireTableIdMarker = true)
    StreamingPathFault.failNextDelete(_ == location)
    intercept[Exception](createStreamingSql(rebuild)).getMessage should include("Injected failure")
    spark.catalog.tableExists(table) shouldBe false
    StreamingTableMetadata.pendingResetIntent(spark, old).map(_.oldDeltaTableId) shouldBe Some(old.deltaTableId)
    old -> rebuild
  }

  describe("streaming rebuild reset recovery") {
    it("refuses to delete or reuse another Delta table at the journaled path") {
      val (old, rebuild) = interrupt("srpo")
      val location       = old.dataPath
      val path           = new Path(location)
      path.getFileSystem(spark.sessionState.newHadoopConf()).rename(path, path.suffix("-original")) shouldBe true
      spark.sql(s"CREATE TABLE srpo_other USING DELTA LOCATION '$location' AS SELECT 500 AS v").collect()
      val otherId = DeltaLog.forTable(spark, path).update().metadata.id

      intercept[Exception](createStreamingSql(rebuild)).getMessage should include("refusing to delete or reuse it")
      DeltaLog.forTable(spark, path).update().metadata.id shouldBe otherId
      assertBagEqual("srpo_other", "SELECT 500 AS v")

      import StreamingTableMetadata._
      spark
        .sql(
          s"ALTER TABLE srpo_other SET TBLPROPERTIES ('$OwnerMarkerKey'='$OwnerMarkerValue', " +
            s"'$TargetIdentityMarkerKey'='${old.identity}')"
        )
        .collect()
      intercept[AnalysisException](createStreamingSql(rebuild))
      spark
        .sql(
          s"ALTER TABLE srpo_other SET TBLPROPERTIES ('$TargetPathMarkerKey'='$location', " +
            s"'$DeltaIdMarkerKey'='$otherId', '$TableIdMarkerKey'='unrelated')"
        )
        .collect()
      intercept[AnalysisException](createStreamingSql(rebuild))
      DeltaLog.forTable(spark, path).update().metadata.id shouldBe otherId
      assertBagEqual("srpo_other", "SELECT 500 AS v")
    }

    it("does not delete a generation that lost a required marker even if its Delta id matches") {
      import StreamingTableMetadata._
      val (old, rebuild) = interrupt("srpo_marker")
      spark.sql(s"CREATE TABLE srpo_marker_alias USING DELTA LOCATION '${old.dataPath}'").collect()
      val log = DeltaLog.forTable(spark, new Path(old.dataPath))
      Seq(TableIdMarkerKey, TargetPathMarkerKey, DeltaIdMarkerKey).foreach { key =>
        val marker = log.update().metadata.configuration(key)
        spark.sql(s"ALTER TABLE srpo_marker_alias UNSET TBLPROPERTIES ('$key')").collect()
        intercept[AnalysisException](createStreamingSql(rebuild))
        log.update().metadata.id shouldBe old.deltaTableId
        assertBagEqual("srpo_marker_alias", "SELECT 1 AS id")
        spark.sql(s"ALTER TABLE srpo_marker_alias SET TBLPROPERTIES ('$key'='$marker')").collect()
      }
    }

    it("preserves unknown directories and an uncommitted log, then accepts the exact old generation") {
      val (old, rebuild) = interrupt("srpo_residue")
      val path           = new Path(old.dataPath)
      val fs             = path.getFileSystem(spark.sessionState.newHadoopConf())
      val original       = path.suffix("-original")
      fs.rename(path, original) shouldBe true
      val archive = archivedCheckpoints(old)
      archive should have size 1
      Seq("_openivm-other", "_openivm-checkpoint", "_delta_log").foreach { dir =>
        val file = new Path(path, s"$dir/keep")
        fs.create(file, false).close()
        intercept[AnalysisException](createStreamingSql(rebuild))
        fs.exists(file) shouldBe true
        archivedCheckpoints(old) shouldBe archive
        fs.rename(path, path.suffix(s"-$dir")) shouldBe true
      }
      fs.rename(original, path) shouldBe true
      process(createStreamingSql(rebuild))
      assertBagEqual("srpo_residue", "SELECT 11 AS id")
      archivedCheckpoints(old) shouldBe archive
    }
  }
}
