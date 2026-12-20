package org.openivm.spark.streaming

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.AnalysisException
import org.scalatest.funspec.AnyFunSpec

class StreamingRelocatingRebuildRecoverySpec extends AnyFunSpec with StreamingSqlTestSupport {

  override protected def beforeAll(): Unit = {
    super.beforeAll()
    StreamingPathFault.install(spark)
  }

  override protected def afterEach(): Unit =
    try StreamingPathFault.disarm()
    finally super.afterEach()

  private def declare(table: String, location: String, rebuild: Boolean, plus: Int): String = {
    val options = if (rebuild) " OPTIONS ('onQueryChange'='rebuild')" else ""
    s"CREATE STREAMING TABLE $table$options LOCATION '$location' AS SELECT id + $plus AS id FROM STREAM ${table}_src"
  }

  /** Interrupts a rebuild that moves `table` to a new LOCATION, then reissues the exact replacement. */
  private def recoverRelocation(table: String, reuseOld: Boolean = false)(arm: (String, String) => Unit): Unit = {
    val root        = new Path(spark.conf.get("spark.sql.warehouse.dir"), s"$table-data").toUri.getPath
    val oldLocation = s"$root/old"
    val newLocation = s"$root/new"
    createDeltaSource(s"${table}_src", "id INT")
    insertRows(s"${table}_src", "(1)")
    process(createStreamingSql(declare(table, oldLocation, rebuild = false, plus = 0)))
    arm(oldLocation, newLocation)
    val replacement = declare(table, newLocation, rebuild = true, plus = 10)
    intercept[Exception](createStreamingSql(replacement)).getMessage should include("Injected failure")
    StreamingPathFault.disarm()
    val identity = StreamingTableMetadata.canonicalIdentity(spark, Seq(table))
    val intent   = StreamingTableMetadata.pendingResetIntent(spark, identity).get
    intent.targetPath shouldBe StreamingTableMetadata.normalizePath(spark, oldLocation)
    intent.destination shouldBe StreamingTableMetadata.normalizePath(spark, newLocation)
    Seq(oldLocation, s"$root/third").foreach { wrong =>
      intercept[AnalysisException](createStreamingSql(declare(table, wrong, rebuild = true, plus = 10)))
      StreamingTableMetadata.pendingResetIntent(spark, identity) shouldBe Some(intent)
    }
    if (!intent.upstreamDropped) {
      val index = StreamingTableMetadata.resetIndexPath(spark, identity)
      index.getFileSystem(spark.sessionState.newHadoopConf()).delete(index, false) shouldBe true
      intercept[AnalysisException](createStreamingSql(declare(table, s"$root/third", rebuild = true, plus = 10)))
      spark.catalog.tableExists(table) shouldBe false
      pathExists(oldLocation) shouldBe true
      pathExists(index.toString) shouldBe false
    }
    if (reuseOld) {
      intent.upstreamDropped shouldBe true
      val key      = StreamingTableMetadata.TableIdMarkerKey
      val reserved = intent.replacementTableId.get
      spark.sql(s"ALTER TABLE $table SET TBLPROPERTIES ('$key'='unrelated')").collect()
      intercept[AnalysisException](createStreamingSql(replacement)).getMessage should include("journaled replacement")
      StreamingTableMetadata.interruptedCreation(spark, Seq(table)).map(_.tableId) shouldBe Some("unrelated")
      spark.sql(s"ALTER TABLE $table SET TBLPROPERTIES ('$key'='$reserved')").collect()
      spark.sql(s"CREATE TABLE ${table}_other USING DELTA LOCATION '$oldLocation' AS SELECT 57 AS v").collect()
    }

    insertRows(s"${table}_src", "(2)")
    process(createStreamingSql(declare(table, newLocation, rebuild = true, plus = 10)))
    assertBagEqual(table, s"SELECT id + 10 AS id FROM ${table}_src")
    targetPath(table) shouldBe StreamingTableMetadata.normalizePath(spark, newLocation)
    if (reuseOld) assertBagEqual(s"${table}_other", "SELECT 57 AS v")
    else pathExists(oldLocation) shouldBe false
    StreamingTableMetadata.pendingResetIntent(
      spark,
      StreamingTableMetadata.canonicalIdentity(spark, Seq(table))
    ) shouldBe None
  }

  describe("a rebuild that changes LOCATION") {
    it("refuses an occupied destination before stopping the old writer or publishing a reset") {
      val table = "srrr_busy"
      val root  = new Path(spark.conf.get("spark.sql.warehouse.dir"), s"$table-data").toUri.getPath
      createDeltaSource(s"${table}_src", "id INT")
      insertRows(s"${table}_src", "(1)")
      val writer = process(createStreamingSql(declare(table, s"$root/old", rebuild = false, plus = 0)))
      val old    = StreamingTableMetadata.resolveDeltaTarget(spark, Seq(table), requireTableIdMarker = true)
      spark.sql(s"CREATE TABLE srrr_taken USING DELTA LOCATION '$root/new' AS SELECT 91 AS id").collect()
      intercept[AnalysisException](
        createStreamingSql(declare(table, s"$root/new", rebuild = true, plus = 10))
      ).getMessage should include("already exists")
      writer.isActive shouldBe true
      StreamingTableMetadata.pendingResetIntent(spark, old) shouldBe None
      archivedCheckpoints(old) shouldBe empty
      assertBagEqual(table, "SELECT 1 AS id")
      assertBagEqual("srrr_taken", "SELECT 91 AS id")
    }

    it("recovers after an interruption before the replacement exists") {
      recoverRelocation("srrr_before")((oldLocation, _) => StreamingPathFault.failNextDelete(_ == oldLocation))
    }

    it("finishes a reserved pristine replacement without touching a reclaimed old location") {
      try
        recoverRelocation("srrr_reuse", reuseOld = true) { (_, _) =>
          StreamingTableMetadata.setAfterTargetCreatedHookForTesting(_ =>
            throw new IllegalStateException("Injected failure")
          )
        }
      finally StreamingTableMetadata.setAfterTargetCreatedHookForTesting(_ => ())
    }

    it("reconciles the old journal with a published relocated generation after a failed index clear") {
      recoverRelocation("srrr_index") { (_, _) =>
        StreamingPathFault.failNextDelete(_.contains(s"/${StreamingTableMetadata.ResetIndexDirectory}/"))
      }
    }

    it("recovers after an interruption once the replacement exists") {
      recoverRelocation("srrr_after") { (_, newLocation) =>
        val manifest = s"$newLocation/${StreamingTableMetadata.CheckpointDirectory}/" +
          s"${StreamingTableMetadata.OpenIvmDirectory}/${StreamingTableMetadata.DefinitionFile}"
        StreamingPathFault.failNextRename(_ == manifest)
      }
    }
  }
}
