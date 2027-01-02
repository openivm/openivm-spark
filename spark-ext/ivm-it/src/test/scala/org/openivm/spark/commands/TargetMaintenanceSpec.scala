package org.openivm.spark.commands

import java.io.File

import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.actions.{AddFile, CommitInfo, DomainMetadata, Protocol, RemoveFile, SetTransaction}
import org.openivm.spark.common.{DeltaCommitClassifier, DeltaSourceChanges, FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, InterceptMode, IvmParityMode, IvmParitySpecBase}

abstract class TargetMaintenanceScenarios extends IvmParitySpecBase("target-maintenance") {
  self: IvmParityMode =>

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncUriKey          -> new File(warehouseDir, "remote").toURI.toString,
    FeatureGate.StateSyncAsyncEnabledKey -> "false"
  )

  private val hash    = "0123456789abcdef0123456789abcdef"
  protected val props = s"TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash')"

  protected def guarded(mv: String): String =
    sql(s"REFRESH MATERIALIZED VIEW $mv EXPECT QUERY HASH '$hash' IF EXISTS").head().getAs[String]("outcome")

  Seq("aggregate", "strict", "window", "chain").foreach { kind =>
    it(s"preserves the $kind cut across properties, comments, writer defaults and REORG PURGE") {
      val src    = s"tm_${modeLabel}_${kind}_src"
      val mv     = s"tm_${modeLabel}_${kind}_mv"
      val child  = s"${mv}_child"
      val policy = if (kind == "strict") "REFRESH POLICY INCREMENTAL STRICT" else ""
      val query =
        if (kind == "window") s"SELECT id,k,v,SUM(v) OVER (PARTITION BY k) AS ks FROM $src"
        else s"SELECT k,SUM(v) AS s,COUNT(*) AS c FROM $src GROUP BY k"
      def check(): Unit = {
        assertMvCorrect(mv, query)
        if (kind == "chain") {
          refreshMv(child)
          assertMvCorrect(child, s"SELECT k,s FROM ($query) p WHERE c>1")
        }
      }
      sql(s"CREATE TABLE $src (id INT,k STRING,v INT) USING DELTA")
      sql(s"INSERT INTO $src VALUES (1,'a',10),(2,'a',20),(3,'b',30),(4,'c',5),(5,'b',7),(6,'d',1)")
      sql(s"CREATE MATERIALIZED VIEW $mv $props $policy AS $query")
      if (kind == "chain") sql(s"CREATE MATERIALIZED VIEW $child AS SELECT k,s FROM $mv WHERE c>1")
      sql(s"INSERT INTO $src VALUES (7,'c',3)")
      sql(s"UPDATE $src SET v=v+100 WHERE id=1")
      sql(s"DELETE FROM $src WHERE k='d'")
      refreshMv(mv)
      check()

      def meta   = MvCatalog.lookupStored(spark, TableIdentifier(mv)).get
      val target = s"delta.`${meta.location}`"
      Seq(
        s"ALTER TABLE $target SET TBLPROPERTIES ('delta.deletedFileRetentionDuration'='interval 14 days')",
        s"ALTER TABLE $target SET TBLPROPERTIES ('delta.feature.allowColumnDefaults'='supported')",
        s"ALTER TABLE $target CHANGE COLUMN k COMMENT 'documented by persist_docs'",
        s"ALTER TABLE $target SET TBLPROPERTIES ('comment'='documented by persist_docs')",
        s"REORG TABLE $target APPLY (PURGE)"
      ).foreach { statement =>
        val before = meta
        val purge  = statement.startsWith("REORG")
        // A compiled MERGE into a target this small runs copy-on-write, so only the window variant, whose
        // replaceWhere deletes rows, holds deletion vectors here. REORG PURGE rewrites them in a commit of its own
        // and commits nothing where there are none.
        val vectors =
          !DeltaLog.forTable(spark, before.location).update().allFiles.where("deletionVector IS NOT NULL").isEmpty
        if (purge) withClue("deletion vectors before REORG PURGE: ")(vectors shouldBe (kind == "window"))
        if (!purge || vectors) spark.sql(statement).collect()
        val end = mvDataVersion(mv)
        if (!purge || vectors) withClue(statement) {
          end should be > before.lastVersion
          guarded(mv) shouldBe "no_pending_deltas"
          refreshMv(mv)
          meta shouldBe before.copy(
            lastVersion = end,
            properties = before.properties ++
              (if (modeLabel == "cdf") SourceHistory.recordTarget(spark, before, end) else Map.empty[String, String])
          )
          mvDataVersion(mv) shouldBe end
          check()
        }
      }

      sql(s"INSERT INTO $src VALUES (8,'a',2),(9,'e',4)")
      sql(s"DELETE FROM $src WHERE id=3")
      guarded(mv) shouldBe "incremental_executed"
      check()
    }
  }

  it("refuses a changed target schema before applying pending aggregate changes") {
    val src = s"tm_${modeLabel}_schema_src"
    val mv  = s"tm_${modeLabel}_schema_mv"
    sql(s"CREATE TABLE $src (k INT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1)")
    sql(s"CREATE MATERIALIZED VIEW $mv AS SELECT k,COUNT(*) AS n FROM $src GROUP BY k")
    def meta   = MvCatalog.lookupStored(spark, TableIdentifier(mv)).get
    val before = meta
    spark.sql(s"ALTER TABLE delta.`${before.location}` ADD COLUMNS (extra INT)").collect()
    val end = mvDataVersion(mv)
    sql(s"INSERT INTO $src VALUES (1)")
    val refused = intercept[DeltaInputRefresh.UnprovenTarget](refreshMv(mv))
    refused.reason shouldBe "target_contract_changed"
    refused.getMessage should include("added `extra`")
    meta shouldBe before
    mvDataVersion(mv) shouldBe end
    assertMvCorrect(mv, s"SELECT k,COUNT(*) AS n FROM $src VERSION AS OF 1 GROUP BY k")
  }

  it("requires the recorded RESTORE version and a row-preserving suffix on a quiet refresh") {
    val src = s"tm_${modeLabel}_restore_src"
    val mv  = s"tm_${modeLabel}_restore_mv"
    sql(s"CREATE TABLE $src (k INT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1),(1)")
    val query = s"SELECT k FROM $src"
    sql(s"CREATE MATERIALIZED VIEW $mv $props REFRESH POLICY INCREMENTAL STRICT AS $query")
    def meta = MvCatalog.lookupStored(spark, TableIdentifier(mv)).get
    val old  = meta.lastVersion
    sql(s"INSERT INTO $src VALUES (2)")
    guarded(mv) shouldBe "incremental_executed"
    val before = meta
    val target = s"delta.`${before.location}`"
    def refuse(): Unit = {
      val end = mvDataVersion(mv)
      intercept[IllegalStateException](guarded(mv)).getMessage should include("state_lag")
      meta shouldBe before
      mvDataVersion(mv) shouldBe end
    }
    spark.sql(s"RESTORE TABLE $target TO VERSION AS OF $old").collect()
    refuse()
    spark.sql(s"RESTORE TABLE $target TO VERSION AS OF ${before.lastVersion}").collect()
    spark.sql(s"ALTER TABLE $target SET TBLPROPERTIES ('test.note'='restored')").collect()
    val restored = mvDataVersion(mv)
    guarded(mv) shouldBe "no_pending_deltas"
    meta shouldBe before
    mvDataVersion(mv) shouldBe restored
    assertMvCorrect(mv, query)
    spark.sql(s"INSERT INTO $target VALUES (3)").collect()
    refuse()
    assertMvCorrect(mv, s"$query UNION ALL SELECT 3 AS k")
  }
}

class TargetMaintenanceSpec extends TargetMaintenanceScenarios with InterceptMode

class ClusteringMaintenanceCdfSpec extends IvmParitySpecBase("clustering-maintenance") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")

  for (onSource <- Seq(true, false); skip <- Seq(true, false)) {
    it(s"refreshes across a clustering-key change with onSource=$onSource and skip=$skip") {
      val src       = s"cluster_maintenance_${onSource}_${skip}_src"
      val mv        = s"cluster_maintenance_${onSource}_${skip}_mv"
      val srcLayout = if (onSource) "CLUSTER BY (v)" else ""
      spark
        .sql(
          s"CREATE TABLE $src (k INT, v INT) USING DELTA $srcLayout " +
            "TBLPROPERTIES ('delta.enableChangeDataFeed'='false')"
        )
        .collect()
      sql(s"INSERT INTO $src VALUES (1,10),(1,10),(2,30)")
      val sourceLocation = sql(s"DESCRIBE DETAIL $src").head().getAs[String]("location")
      val input =
        if (skip) s"$src WITH ('changeFeedMode'='log','skipChangeCommits'='true')" else s"delta.`$sourceLocation`"
      val targetLayout = if (onSource) "" else "CLUSTER BY (v)"
      val hash         = "0123456789abcdef0123456789abcdef"
      val props        = s"TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash')"
      sql(
        s"CREATE MATERIALIZED VIEW $mv $props $targetLayout REFRESH POLICY INCREMENTAL STRICT AS SELECT k,v FROM $input"
      )
      val location = if (onSource) sourceLocation else mvDataLocation(mv)
      val relation = if (onSource) src else s"delta.`$location`"
      val log      = DeltaLog.forTable(spark, location)
      Seq("(k)", "NONE").zipWithIndex.foreach { case (keys, i) =>
        val before = log.update()
        spark.sql(s"ALTER TABLE $relation CLUSTER BY $keys").collect()
        val (version, actions) = log.getChanges(before.version + 1L, failOnDataLoss = true).next()
        version shouldBe before.version + 1L
        sql(s"INSERT INTO $src VALUES (${3 + i},40)")
        val outcome = sql(s"REFRESH MATERIALIZED VIEW $mv EXPECT QUERY HASH '$hash' IF EXISTS").head()
        outcome.getAs[String]("outcome") shouldBe "incremental_executed"
        assertMvCorrect(mv, s"SELECT k,v FROM $src")
        DeltaSourceChanges.preservesSnapshot(before.metadata, actions) shouldBe true
        Seq(before.metadata, before.protocol, DomainMetadata("unrecognized.test.domain", "{}", removed = false))
          .foreach(extra => DeltaSourceChanges.preservesSnapshot(before.metadata, actions :+ extra) shouldBe false)
      }
    }
  }

  it("refreshes skip-listed and path inputs after enabling source clustering for the first time") {
    if (spark.version.startsWith("3.5"))
      cancel("Pinned Delta 3.2 does not allow ALTER CLUSTER BY on an unclustered table")
    MvCommandHelper.withSessionConf(spark, Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")) {
      val src = "cluster_first_enable_src"
      spark
        .sql(
          s"CREATE TABLE $src (k INT, v INT) USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='false')"
        )
        .collect()
      sql(s"INSERT INTO $src VALUES (1,10),(1,10),(2,30)")
      val location = sql(s"DESCRIBE DETAIL $src").head().getAs[String]("location")
      val inputs = Seq(
        "cluster_first_enable_skip" -> s"$src WITH ('changeFeedMode'='log','skipChangeCommits'='true')",
        "cluster_first_enable_path" -> s"delta.`$location`"
      )
      val hash = "0123456789abcdef0123456789abcdef"
      inputs.foreach { case (view, input) =>
        sql(
          s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
            s"REFRESH POLICY INCREMENTAL STRICT AS SELECT k,v FROM $input"
        )
      }
      val log    = DeltaLog.forTable(spark, location)
      val before = log.update()
      spark.sql(s"ALTER TABLE $src CLUSTER BY (k)").collect()
      val (version, actions) = log.getChanges(before.version + 1L, failOnDataLoss = true).next()
      version shouldBe before.version + 1L
      actions.exists(_.isInstanceOf[Protocol]) shouldBe true
      DeltaSourceChanges.clusteringOnly(actions) shouldBe false
      sql(s"INSERT INTO $src VALUES (3,40)")
      inputs.foreach { case (view, _) =>
        val outcome = sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()
        outcome.getAs[String]("outcome") shouldBe "incremental_executed"
        assertMvCorrect(view, s"SELECT k,v FROM $src")
      }
    }
  }
}

class TargetMaintenanceCdfSpec extends TargetMaintenanceScenarios with CdfMode {
  it("refreshes a STRICT window across a real REORG PURGE with pending input changes") {
    val src = "tm_real_purge_src"
    val mv  = "tm_real_purge_mv"
    val query =
      s"SELECT id,k,v,SUM(v) OVER (PARTITION BY k) AS ks FROM $src"
    sql(s"CREATE TABLE $src (id INT,k STRING,v INT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1,'a',10),(2,'a',20),(3,'b',30),(4,'c',5),(5,'b',7),(6,'d',1)")
    sql(s"CREATE MATERIALIZED VIEW $mv $props REFRESH POLICY INCREMENTAL STRICT AS $query")
    sql(s"INSERT INTO $src VALUES (7,'c',3)")
    sql(s"UPDATE $src SET v=v+100 WHERE id=1")
    sql(s"DELETE FROM $src WHERE k='d'")
    guarded(mv) shouldBe "incremental_executed"

    val location = mvDataLocation(mv)
    val log      = DeltaLog.forTable(spark, location)
    val before   = log.update()
    before.allFiles.where("deletionVector IS NOT NULL").isEmpty shouldBe false
    spark.sql(s"REORG TABLE delta.`$location` APPLY (PURGE)").collect()
    val (version, actions) = log.getChanges(before.version + 1L, failOnDataLoss = true).next()
    version shouldBe before.version + 1L
    DeltaCommitClassifier.isPurge(actions) shouldBe true
    DeltaSourceChanges.preservesSnapshot(before.metadata, actions) shouldBe true

    sql(s"INSERT INTO $src VALUES (8,'b',2)")
    guarded(mv) shouldBe "incremental_executed"
    assertMvCorrect(mv, query)
  }

  Seq(false, true).foreach { joined =>
    it(s"applies pending retractions and later appends across projection maintenance (joined: $joined)") {
      val src = s"tm_pending_${joined}_src"
      val mv  = s"tm_pending_${joined}_mv"
      sql(s"CREATE TABLE $src (id INT, k INT) USING DELTA")
      sql(s"INSERT INTO $src VALUES (1,10),(2,10),(3,20)")
      val query = if (joined) {
        sql("CREATE TABLE tm_pending_dim (k INT, tag STRING) USING DELTA")
        sql("INSERT INTO tm_pending_dim VALUES (10,'a'),(20,'b')")
        s"SELECT f.k, d.tag FROM $src f JOIN tm_pending_dim d ON f.k=d.k"
      } else s"SELECT k FROM $src"
      val policy = if (joined) "" else "REFRESH POLICY INCREMENTAL STRICT"
      sql(s"CREATE MATERIALIZED VIEW $mv $props $policy AS $query")
      val target = s"delta.`${mvDataLocation(mv)}`"
      def applyChange(dml: String): Unit = {
        sql(dml)
        guarded(mv) shouldBe "incremental_executed"
        assertMvCorrect(mv, query)
      }
      spark.sql(s"ALTER TABLE $target SET TBLPROPERTIES ('test.note'='x')").collect()
      applyChange(s"DELETE FROM $src WHERE id=1")
      applyChange(s"INSERT INTO $src VALUES (4,20)")
      spark.sql(s"ALTER TABLE $target UNSET TBLPROPERTIES ('test.note')").collect()
      spark.sql(s"ALTER TABLE $target SET TBLPROPERTIES ('delta.feature.allowColumnDefaults'='supported')").collect()
      applyChange(s"UPDATE $src SET k=20 WHERE id=2")
      applyChange(s"INSERT INTO $src VALUES (5,10)")
    }
  }
}

class AutoCompactTargetCdfSpec extends IvmParitySpecBase("auto-compact-target") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.DeltaAutoCompactKey                  -> "true",
    "spark.databricks.delta.autoCompact.minNumFiles" -> "1",
    "spark.sql.shuffle.partitions"                   -> "4",
    "spark.sql.files.openCostInBytes"                -> "1024",
    "spark.sql.files.maxPartitionBytes"              -> "1024"
  )

  override def beforeAll(): Unit = {
    super.beforeAll()
    spark.conf.unset("spark.databricks.delta.autoCompact.enabled")
  }

  private def source(src: String): Unit = {
    sql(s"CREATE TABLE $src (id INT, v INT) USING DELTA")
    sql(s"INSERT INTO $src SELECT CAST(id AS INT), 1 FROM range(0, 32, 1, 4)")
  }

  // A view naming optimized write keeps its load's file per partition (WriteSizing.loadConf), so the automatic
  // OPTIMIZE has files to compact.
  private val manyFiles = "TBLPROPERTIES ('delta.autoOptimize.optimizeWrite'='false')"

  // Request the automatic maintenance commit explicitly. Table-only compaction
  // defers the initial load and is covered by CreateLoadCompactionSpec.
  private def createWithAutoCompact(statement: String): Unit =
    MvCommandHelper.withSessionConf(spark, Map("spark.databricks.delta.autoCompact.enabled" -> "true")) {
      sql(statement).collect()
      ()
    }

  private def checkAuto(log: DeltaLog, version: Long): Unit = {
    val (commit, entries) = log.getChanges(version, failOnDataLoss = true).next()
    commit shouldBe version
    val actions = entries.toVector
    actions.collect { case i: CommitInfo => i.operation -> i.operationParameters.get("auto") } shouldBe
      Vector("OPTIMIZE" -> Some("true"))
    actions.exists(_.isInstanceOf[AddFile]) shouldBe true
    actions.exists(_.isInstanceOf[RemoveFile]) shouldBe true
    actions.forall {
      case _: CommitInfo    => true
      case add: AddFile     => !add.dataChange
      case drop: RemoveFile => !drop.dataChange
      case _                => false
    } shouldBe true
    def snapshot(v: Long) = spark.read.format("delta").option("versionAsOf", v).load(log.dataPath.toString)
    val before            = snapshot(version - 1)
    val after             = snapshot(version)
    before.exceptAll(after).count() shouldBe 0L
    after.exceptAll(before).count() shouldBe 0L
  }

  Seq(false, true).foreach { backing =>
    it(s"accepts the automatic OPTIMIZE after CREATE (backing: $backing)") {
      val mv  = s"tac_${backing}_mv"
      val src = s"tac_${backing}_src"
      source(src)
      val query =
        if (backing) s"SELECT id, SUM(v) AS s, COUNT(*) AS c FROM $src GROUP BY id"
        else s"SELECT id, v FROM $src"
      createWithAutoCompact(s"CREATE MATERIALIZED VIEW $mv $manyFiles REFRESH POLICY INCREMENTAL STRICT AS $query")
      val id   = TableIdentifier(mv)
      val meta = MvCatalog.lookupStored(spark, id).get
      val log  = DeltaLog.forTable(spark, meta.location)
      meta.usesBackingDataTable shouldBe backing
      log.update().metadata.configuration("delta.autoOptimize.autoCompact") shouldBe "true"
      checkAuto(log, 1L)
      meta.lastVersion shouldBe 1L
      val write = meta.copy(lastVersion = 0L)
      MvStateLag.maintenanceVersion(spark, id, write) shouldBe Some(meta.lastVersion)
      new MvStateLag.ProjectionTarget(spark, id, write).readVersion shouldBe meta.lastVersion
      refreshMv(mv)
      mvDataVersion(mv) shouldBe meta.lastVersion
      assertMvCorrect(mv, query)
    }
  }

  it("proves automatic compaction before and after a pinned MERGE but rejects a foreign write") {
    source("tac_race_src")
    val mv = "tac_race_mv"
    createWithAutoCompact(s"CREATE MATERIALIZED VIEW $mv $manyFiles AS SELECT id, v FROM tac_race_src")
    val id     = TableIdentifier(mv)
    val meta   = MvCatalog.lookupStored(spark, id).get
    val log    = DeltaLog.forTable(spark, meta.location)
    val table  = s"delta.`${meta.location}`"
    val pin    = log.getSnapshotAt(0L)
    val target = new MvStateLag.ProjectionTarget(spark, id, meta.copy(lastVersion = pin.version))
    target.readVersion shouldBe meta.lastVersion
    checkAuto(log, target.readVersion)
    target.write {
      spark
        .sql(s"""MERGE INTO $table t USING (SELECT CAST(id AS INT) id, 2 AS v FROM range(16,48,1,4)) s
                   |ON t.id=s.id WHEN MATCHED THEN UPDATE SET v=s.v WHEN NOT MATCHED THEN INSERT *""".stripMargin)
        .collect()
      ()
    }
    val end     = target.publication().version
    val commits = log.getChanges(pin.version + 1, failOnDataLoss = true).map(_._2.toVector).toVector
    commits.flatten.collect { case i: CommitInfo => i.operation } shouldBe Vector("OPTIMIZE", "MERGE", "OPTIMIZE")
    val markers = commits.flatten.collect { case txn: SetTransaction =>
      DeltaInputRefresh.TxnMarker(txn.appId, txn.version)
    }
    markers should have size 1
    markers.head.appId shouldBe s"openivm.projection.${pin.metadata.id}"
    checkAuto(log, end)
    // Verify the writer interval from the data commit, before either post-commit hook.
    def proved(): Boolean =
      DeltaInputRefresh.provesTargetInterval(log, pin.version, log.update().version, Some(markers.head), Some(pin))
    proved() shouldBe true
    assertMvCorrect(mv, "SELECT CAST(id AS INT) id, IF(id<16,1,2) AS v FROM range(48)")
    spark.newSession().sql(s"INSERT INTO $table VALUES (99,3)").collect()
    proved() shouldBe false
    val refused = intercept[DeltaInputRefresh.UnprovenTarget](target.publication())
    refused.getMessage should include("Unproven projection output")
    MvCatalog.lookupStored(spark, id) shouldBe Some(meta)
  }
}
