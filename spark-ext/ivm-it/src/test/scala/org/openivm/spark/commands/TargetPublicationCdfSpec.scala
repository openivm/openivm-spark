package org.openivm.spark.commands

import org.apache.spark.sql.SaveMode
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.{DeltaLog, DeltaOperations}
import org.apache.spark.sql.delta.actions.AddFile
import org.openivm.spark.common.{CdfWatermarkCatalog, FeatureGate, MvCatalog, MvMetadata}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** Another writer commits to an ordinary view's target while it refreshes or between refreshes. Only row-preserving
  * maintenance that keeps the table's contract may be published with the refresh.
  */
class TargetPublicationCdfSpec extends IvmParitySpecBase("target-publication") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.DeltaAutoCompactKey      -> "true",
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    FeatureGate.StrictRepairEnabledKey   -> "false"
  )

  private val hash     = "0123456789abcdef0123456789abcdef"
  private val adaptive = "delta.targetFileSize.adaptive"
  private val kinds = Map(
    "aggregate" -> ("SELECT id, SUM(v) AS s, COUNT(*) AS n FROM {S} GROUP BY id", """, 'openivm.contract.notNullColumns'='["id"]'"""),
    "having"     -> ("SELECT id, SUM(v) AS s FROM {S} GROUP BY id HAVING SUM(v) > 0", ""),
    "projection" -> ("SELECT id, v FROM {S}", "")
  )

  private final class View(val name: String, kind: String, policy: String = "INCREMENTAL STRICT") {
    val src                      = s"${name}_src"
    private val (body, contract) = kinds(kind)
    val query                    = body.replace("{S}", src)
    sql(s"CREATE TABLE $src (id INT, v INT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1,10),(1,10),(2,20)")
    sql(
      s"CREATE MATERIALIZED VIEW $name TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash'$contract) " +
        s"REFRESH POLICY $policy AS $query"
    )
    def meta: MvMetadata     = MvCatalog.lookupStored(spark, TableIdentifier(name)).get
    def log: DeltaLog        = DeltaLog.forTable(spark, meta.location)
    def cursor: Option[Long] = CdfWatermarkCatalog.get(spark, name, meta.sourceTables.head)
    def refresh(): String =
      sql(s"REFRESH MATERIALIZED VIEW $name EXPECT QUERY HASH '$hash' IF EXISTS").head().getAs[String]("outcome")
    def refreshWith(write: DeltaLog => Unit): String = {
      var fired = false
      CommandConcurrencyInjection.withBeforeRefreshFinalize {
        if (!fired) { fired = true; write(log) }
      }(refresh())
    }
  }

  private def messages(failure: Throwable): String =
    Iterator.iterate(failure)(_.getCause).takeWhile(_ != null).map(_.getMessage).mkString(" <- ")

  // Rewrites every file with dataChange=false in one OPTIMIZE, optionally changing the table configuration too.
  private def optimize(log: DeltaLog, conf: Map[String, String] = Map.empty, force: Boolean = false): Unit = {
    val before = log.update()
    val next   = before.metadata.configuration ++ conf
    val txn    = log.startTransaction(None, None)
    if (force || next != before.metadata.configuration) txn.updateMetadata(before.metadata.copy(configuration = next))
    val rows    = spark.read.format("delta").option("versionAsOf", before.version).load(log.dataPath.toString)
    val removed = before.allFiles.collect().toList.map(_.removeWithTimestamp(dataChange = false))
    val added   = txn.writeFiles(rows.coalesce(1)).collect { case f: AddFile => f.copy(dataChange = false) }
    txn.commit(removed ++ added, DeltaOperations.Optimize(Nil, auto = true))
  }

  private def append(log: DeltaLog): Unit = {
    val before = log.update()
    val row    = spark.read.format("delta").option("versionAsOf", before.version).load(log.dataPath.toString).limit(1)
    val txn    = log.startTransaction(None, None)
    txn.commit(txn.writeFiles(row.coalesce(1)).collect { case f: AddFile => f }, DeltaOperations.Write(SaveMode.Append))
  }

  private def alter(log: DeltaLog, property: String): Unit =
    spark.sql(s"ALTER TABLE delta.`${log.dataPath}` SET TBLPROPERTIES ($property)").collect()

  private val unproven: Seq[(String, DeltaLog => Unit)] = Seq(
    "a foreign append"                          -> append,
    "an OPTIMIZE that disables the change feed" -> (optimize(_, Map("delta.enableChangeDataFeed" -> "false"))),
    "an OPTIMIZE that upgrades the protocol" -> (optimize(_, Map("delta.feature.allowColumnDefaults" -> "supported"))),
    "an OPTIMIZE that sets an unvetted property" -> (optimize(_, Map("delta.randomizeFilePrefixes" -> "true"))),
    "an ALTER that disables the change feed"     -> (alter(_, "'delta.enableChangeDataFeed'='false'"))
  )

  private val maintenance: Seq[(String, DeltaLog => Unit)] = Seq(
    "a plain OPTIMIZE"     -> (optimize(_)),
    "an adaptive OPTIMIZE" -> (optimize(_, Map(adaptive -> "128m"))),
    "repeated adaptive OPTIMIZEs" -> { log =>
      optimize(log, Map(adaptive -> "128m"))
      optimize(log, Map(adaptive -> "128m"), force = true)
      optimize(log, Map(adaptive -> "256m"))
    },
    "a log retention change"              -> (alter(_, "'delta.logRetentionDuration'='interval 60 days'")),
    "an OPTIMIZE that sets log retention" -> (optimize(_, Map("delta.logRetentionDuration" -> "interval 60 days")))
  )

  Seq("aggregate" -> "tpa", "having" -> "tph", "projection" -> "tpp").foreach { case (kind, prefix) =>
    it(s"refuses to publish another writer's row or table change during a STRICT $kind refresh") {
      unproven.zipWithIndex.foreach { case ((label, write), i) =>
        withClue(s"$label: ") {
          val v      = new View(s"${prefix}_u$i", kind)
          val before = v.meta
          val cursor = v.cursor
          sql(s"INSERT INTO ${v.src} VALUES (2,7)")
          // A projection proves the interval after its own marked write before the general publication check.
          val refusal =
            if (kind == "projection") s"Unproven projection output for ${TableIdentifier(v.name)} from "
            else "committed by another writer"
          messages(intercept[Exception](v.refreshWith(write))) should include(refusal)
          v.meta shouldBe before
          v.cursor shouldBe cursor
          messages(intercept[Exception](v.refresh())) should include("INCREMENTAL STRICT refuses")
          v.meta shouldBe before
          v.cursor shouldBe cursor
        }
      }
    }

    it(s"publishes row-preserving maintenance during a STRICT $kind refresh") {
      maintenance.zipWithIndex.foreach { case ((label, write), i) =>
        withClue(s"$label: ") {
          val v = new View(s"${prefix}_m$i", kind)
          sql(s"INSERT INTO ${v.src} VALUES (2,7)")
          v.refreshWith(write) shouldBe "incremental_executed"
          v.meta.lastVersion shouldBe v.log.update().version
          assertMvCorrect(v.name, v.query)
          sql(s"INSERT INTO ${v.src} VALUES (1,5),(3,30)")
          v.refresh() shouldBe "incremental_executed"
          assertMvCorrect(v.name, v.query)
        }
      }
    }
  }

  it("recomputes an AUTO view after refusing another writer's append during its refresh") {
    val v = new View("tpauto", "aggregate", "AUTO")
    sql(s"INSERT INTO ${v.src} VALUES (2,7)")
    val before = v.meta
    messages(intercept[Exception](v.refreshWith(append))) should include("committed by another writer")
    v.meta shouldBe before
    v.refresh()
    v.meta.lastVersion shouldBe v.log.update().version
    assertMvCorrect(v.name, v.query)
    sql(s"INSERT INTO ${v.src} VALUES (1,5),(3,30)")
    v.refresh() shouldBe "incremental_executed"
    assertMvCorrect(v.name, v.query)
  }

  it("refuses pending input after an OPTIMIZE changed the table's contract between refreshes") {
    for (
      (kind, k) <- Seq("aggregate" -> "a", "having" -> "h", "projection" -> "p");
      (conf, c) <- Seq(
        Map("delta.enableChangeDataFeed" -> "false")            -> "c",
        Map("delta.feature.allowColumnDefaults" -> "supported") -> "p"
      )
    )
      withClue(s"$kind ${conf.keys.head}: ") {
        val v      = new View(s"tpb_$k$c", kind)
        val before = v.meta
        val cursor = v.cursor
        optimize(v.log, conf)
        sql(s"INSERT INTO ${v.src} VALUES (2,7)")
        messages(intercept[Exception](v.refresh())) should include("Unproven target maintenance")
        v.meta shouldBe before
        v.cursor shouldBe cursor
      }
  }
}
