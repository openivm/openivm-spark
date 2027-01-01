package org.openivm.spark.commands

import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.{DeltaLog, DeltaOperations}
import org.apache.spark.sql.delta.actions.{AddFile, CommitInfo, Metadata, RemoveFile}
import org.openivm.spark.common.{CdfWatermarkCatalog, DeltaTableVersion, FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class AdaptiveFileSizeCdfSpec extends IvmParitySpecBase("adaptive-file-size") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.DeltaAutoCompactKey      -> "true",
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    FeatureGate.StrictRepairEnabledKey   -> "false"
  )

  private val adaptive = "delta.targetFileSize.adaptive"
  private val hash     = "0123456789abcdef0123456789abcdef"

  private def size(auto: Boolean) = if (auto) "128m" else "256m"

  private def create(mv: String, query: String, declared: Boolean = false): Unit = {
    val contract = if (declared) """, 'openivm.contract.notNullColumns'='["id"]'""" else ""
    sql(
      s"CREATE MATERIALIZED VIEW $mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash'$contract) " +
        s"REFRESH POLICY INCREMENTAL STRICT AS $query"
    )
  }

  private def meta(mv: String)   = MvCatalog.lookupStored(spark, TableIdentifier(mv)).get
  private def target(mv: String) = DeltaLog.forTable(spark, meta(mv).location)
  private def guarded(mv: String) =
    sql(s"REFRESH MATERIALIZED VIEW $mv EXPECT QUERY HASH '$hash' IF EXISTS").head().getAs[String]("outcome")

  // OSS Delta does not choose an adaptive size. Emit the metadata and file rewrite in one real OPTIMIZE.
  // A repeat writes the same adaptive size again, as a fresh Metadata action.
  private def compact(
      log: DeltaLog,
      auto: Boolean,
      extra: Map[String, String] = Map.empty,
      repeat: Boolean = false
  ): Long = {
    val before = log.update()
    before.metadata.configuration.get(adaptive) shouldBe (if (repeat) Some(size(auto)) else None)
    val conf = before.metadata.configuration.updated(adaptive, size(auto)) ++ extra
    val next = before.metadata.copy(configuration = conf)
    if (repeat && extra.isEmpty) next shouldBe before.metadata
    val txn = log.startTransaction(None, None)
    txn.updateMetadata(next)
    def rows(v: Long) = spark.read.format("delta").option("versionAsOf", v).load(log.dataPath.toString)
    val removed       = before.allFiles.collect().toList.map(_.removeWithTimestamp(dataChange = false))
    val added = txn.writeFiles(rows(before.version).coalesce(1)).collect { case f: AddFile =>
      f.copy(dataChange = false)
    }
    val version = txn.commit(removed ++ added, DeltaOperations.Optimize(Nil, auto = auto))
    val actions = log.getChanges(version, failOnDataLoss = true).next()._2.toVector
    actions.collect { case m: Metadata => m } shouldBe Vector(next)
    actions.collect { case i: CommitInfo => i.operation -> i.operationParameters("auto") } shouldBe
      Vector("OPTIMIZE" -> auto.toString)
    actions.forall {
      case _: Metadata | _: CommitInfo => true
      case f: AddFile                  => !f.dataChange
      case f: RemoveFile               => !f.dataChange
      case _                           => false
    } shouldBe true
    added should not be empty
    removed should not be empty
    rows(before.version).exceptAll(rows(version)).count() shouldBe 0L
    rows(version).exceptAll(rows(before.version)).count() shouldBe 0L
    version
  }

  for (backing <- Seq(true, false); auto <- Seq(true, false)) {
    it(s"accepts new and repeated adaptive OPTIMIZE between target refreshes (backing: $backing, auto: $auto)") {
      val mv  = s"afs_${backing}_$auto"
      val src = s"${mv}_src"
      sql(s"CREATE TABLE $src (id INT, v INT) USING DELTA")
      sql(s"INSERT INTO $src VALUES (1,10),(1,10),(2,20)")
      val query =
        if (backing) s"SELECT id, SUM(v) AS s, COUNT(*) AS n FROM $src GROUP BY id" else s"SELECT id,v FROM $src"
      create(mv, query, declared = backing)
      val before = meta(mv)
      before.usesBackingDataTable shouldBe backing
      val log = target(mv)
      log.update().metadata.configuration("delta.autoOptimize.autoCompact") shouldBe "true"
      if (backing)
        log
          .getChanges(0L, failOnDataLoss = true)
          .flatMap(_._2.collect { case i: CommitInfo => i.operation })
          .toList shouldBe
          List("CREATE TABLE", "WRITE", "SET TBLPROPERTIES")
      val end = compact(log, auto)
      guarded(mv) shouldBe "no_pending_deltas"
      meta(mv) shouldBe before.copy(
        lastVersion = end,
        properties = before.properties ++ SourceHistory.recordTarget(spark, before, end)
      )
      mvDataVersion(mv) shouldBe end
      assertMvCorrect(mv, query)
      sql(s"INSERT INTO $src VALUES (1,5),(3,30)")
      guarded(mv) shouldBe "incremental_executed"
      assertMvCorrect(mv, query)
      val again = compact(log, auto, repeat = true)
      guarded(mv) shouldBe "no_pending_deltas"
      meta(mv).lastVersion shouldBe again
      mvDataVersion(mv) shouldBe again
      sql(s"INSERT INTO $src VALUES (2,7),(4,40)")
      guarded(mv) shouldBe "incremental_executed"
      assertMvCorrect(mv, query)
    }
  }

  for ((subscription, auto) <- Seq(false -> true, true -> false, true -> true)) {
    it(s"keeps a STRICT source incremental across new and repeated adaptive OPTIMIZE ($subscription, $auto)") {
      val mv  = s"afs_source_${subscription}_$auto"
      val src = s"${mv}_src"
      sql(s"CREATE TABLE $src (id INT, v INT) USING DELTA")
      sql(s"INSERT INTO $src VALUES (1,10),(2,20)")
      val query =
        if (subscription) s"SELECT id,v FROM $src" else s"SELECT id,v,SUM(v) OVER (PARTITION BY id) AS s FROM $src"
      val options = if (subscription) " WITH ('changeFeedMode'='cdf','skipChangeCommits'='false')" else ""
      create(mv, query + options)
      val source = DeltaTableVersion.deltaLogOption(spark, src).get
      Seq((false, "(1,5),(3,30)"), (true, "(2,7),(4,40)")).foreach { case (repeat, rows) =>
        val before  = source.update()
        val rewrite = compact(source, auto, repeat = repeat)
        sql(s"INSERT INTO $src VALUES $rows")
        guarded(mv) shouldBe "incremental_executed"
        CdfCreateSnapshots.verifyChanges(
          source,
          before.metadata.id,
          before.version,
          source.update().version,
          allowMaintenance = true
        ) shouldBe rewrite
        CdfWatermarkCatalog.get(spark, mv, meta(mv).sourceTables.head) shouldBe Some(source.update().version)
        assertMvCorrect(mv, query)
      }
    }
  }

  it("accepts adaptive OPTIMIZE after a projection write but refuses an additional foreign write") {
    val mv    = "afs_guard"
    val query = "SELECT id FROM afs_guard_src"
    sql("CREATE TABLE afs_guard_src (id INT) USING DELTA")
    sql("INSERT INTO afs_guard_src VALUES (1),(1),(2)")
    create(mv, query)
    val log = target(mv)
    sql("DELETE FROM afs_guard_src WHERE id=2")
    CommandConcurrencyInjection.withBeforeRefreshFinalize {
      compact(log, auto = true)
    }(guarded(mv)) shouldBe "incremental_executed"
    meta(mv).lastVersion shouldBe log.update().version
    assertMvCorrect(mv, query)
    val before = meta(mv)
    sql("UPDATE afs_guard_src SET id=3 WHERE id=1")
    val err = intercept[DeltaInputRefresh.UnprovenTarget] {
      CommandConcurrencyInjection.withBeforeRefreshFinalize {
        spark.newSession().sql(s"INSERT INTO delta.`${before.location}` VALUES (99)").collect()
      }(guarded(mv))
    }
    err.getMessage should include("Unproven projection output")
    meta(mv) shouldBe before
  }

  it("refuses a foreign target write in the same interval as an adaptive OPTIMIZE") {
    val mv = "afs_foreign"
    sql("CREATE TABLE afs_foreign_src (id INT) USING DELTA")
    sql("INSERT INTO afs_foreign_src VALUES (1),(2)")
    create(mv, "SELECT id FROM afs_foreign_src")
    val before = meta(mv)
    val log    = target(mv)
    val failure = intercept[DeltaInputRefresh.UnprovenTarget] {
      CommandConcurrencyInjection.withAfterRefreshCollect {
        compact(log, auto = true)
        spark.newSession().sql(s"INSERT INTO delta.`${before.location}` VALUES (9)").collect()
      }(guarded(mv))
    }
    failure.getMessage should include("Unproven target maintenance")
    meta(mv) shouldBe before
    CdfWatermarkCatalog.get(spark, mv, before.sourceTables.head) shouldBe None
    assertMvCorrect(mv, "SELECT id FROM afs_foreign_src UNION ALL SELECT 9")
  }

  it("rejects a new or repeated adaptive OPTIMIZE that also changes a non-adaptive property") {
    Seq(false, true).foreach { repeat =>
      val mv = s"afs_extra_$repeat"
      sql(s"CREATE TABLE ${mv}_src (id INT) USING DELTA")
      sql(s"INSERT INTO ${mv}_src VALUES (1)")
      create(mv, s"SELECT id FROM ${mv}_src")
      if (repeat) {
        compact(target(mv), auto = true)
        guarded(mv) shouldBe "no_pending_deltas"
      }
      val before = meta(mv)
      val end    = compact(target(mv), auto = true, Map("test.other" -> "changed"), repeat)
      intercept[DeltaInputRefresh.UnprovenTarget](guarded(mv)).getMessage should include("Unproven target maintenance")
      val log = target(mv)
      intercept[IllegalArgumentException] {
        CdfCreateSnapshots.verifyChanges(
          log,
          log.update().metadata.id,
          before.lastVersion,
          end,
          allowMaintenance = true
        )
      }.getMessage should include("Unverified Delta metadata")
      meta(mv) shouldBe before
      mvDataVersion(mv) shouldBe end
    }
  }
}
