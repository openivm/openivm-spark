package org.openivm.spark.commands

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.node.ObjectNode
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.{DeltaLog, DeltaOperations}
import org.apache.spark.sql.delta.actions.SetTransaction
import org.openivm.spark.common.{CdfWatermarkCatalog, FeatureGate, MvCatalog, RetainedDeltaRows}
import org.openivm.spark.common.rocksdb.OpenIvmRocksDBRegistry
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class BoundedTxnMarkerSpec extends IvmParitySpecBase("bounded-txn-marker") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")

  private val hash   = "7d5c0e3a9b1f42c68e0d1a2b3c4d5e6f"
  private val inputs = " WITH ('changeFeedMode'='cdf','skipChangeCommits'='false')"
  private val json   = new ObjectMapper()

  private def create(view: String, query: String): Unit =
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
        s"REFRESH POLICY INCREMENTAL STRICT AS $query"
    ).collect()

  private def guarded(view: String): String =
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head().getAs[String]("outcome")

  private def log(view: String)                 = DeltaLog.forTable(spark, mvDataLocation(view))
  private def app(view: String, family: String) = s"openivm.$family.${log(view).update().metadata.id}"

  private def written(view: String, from: Long): Vector[SetTransaction] =
    log(view)
      .getChanges(from + 1L, failOnDataLoss = true)
      .flatMap(_._2.collect { case txn: SetTransaction => txn })
      .toVector

  private def progress(view: String) = {
    val meta = MvCatalog.lookup(spark, TableIdentifier(view)).get
    (mvDataVersion(view), meta, CdfWatermarkCatalog.getAll(spark, view, meta.sourceTables))
  }

  // Every refresh writes only increasing markers on one app ID and leaves just the latest.
  private def churn(view: String, family: String, query: String, cycles: Int)(change: Int => Unit): Unit = {
    val id   = app(view, family)
    var last = -1L
    (1 to cycles).foreach { i =>
      val from = mvDataVersion(view)
      change(i)
      guarded(view) shouldBe "incremental_executed"
      val markers = written(view, from)
      markers should not be empty
      markers.map(_.appId).distinct shouldBe Vector(id)
      markers.map(_.version) shouldBe markers.map(_.version).sorted.distinct
      markers.head.version should be > last
      last = markers.last.version
      log(view).update().transactions shouldBe Map(id -> last)
      assertMvCorrect(view, query)
    }
  }

  it("keeps one projection marker per view across refreshes with duplicates and nulls") {
    val src   = "btm_proj_src"
    val view  = "btm_proj_mv"
    val query = s"SELECT id, tag FROM $src"
    sql(s"CREATE TABLE $src (id INT, tag STRING) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1,'a'),(1,'a'),(2,NULL),(NULL,'n')")
    create(view, query)
    churn(view, "projection", query, 6) { i =>
      sql(s"UPDATE $src SET tag = concat(coalesce(tag, ''), '$i') WHERE id = ${i % 2 + 1}")
      sql(s"INSERT INTO $src VALUES ($i,'a'),($i,'a'),(NULL,NULL)")
    }
  }

  it("gives each statement of a split projection program a larger marker on the same app ID") {
    val src  = "btm_split_src"
    val view = "btm_split_mv"
    sql(s"CREATE TABLE $src (id INT, tag STRING) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1,'a'),(1,'a'),(2,NULL)")
    create(view, s"SELECT id, tag FROM $src")
    val name   = TableIdentifier(view)
    val table  = s"delta.`${mvDataLocation(view)}`"
    val output = new MvStateLag.ProjectionTarget(spark, name, MvCatalog.lookupStored(spark, name).get)
    val from   = mvDataVersion(view)
    sql(s"UPDATE $src SET tag = 'b' WHERE id = 1")
    output.write { spark.sql(s"DELETE FROM $table WHERE id = 1").collect(); () }
    output.write { spark.sql(s"INSERT INTO $table VALUES (1,'b'),(1,'b')").collect(); () }
    output.publication().version shouldBe from + 2L
    val markers = written(view, from)
    markers.map(_.appId) shouldBe Vector.fill(2)(app(view, "projection"))
    markers(1).version should be > markers(0).version
    log(view).update().transactions shouldBe Map(markers(1).appId -> markers(1).version)
    assertMvCorrect(view, s"SELECT id, tag FROM $src")
  }

  it("keeps one Delta input marker per view across refreshes") {
    val src   = "btm_in_src"
    val view  = "btm_in_mv"
    val query = s"SELECT id, k, v FROM $src"
    sql(s"CREATE TABLE $src (id INT, k STRING, v INT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1,'a',1),(1,'a',1),(2,NULL,2),(NULL,'n',NULL)")
    create(view, query + inputs)
    churn(view, "inputs", query, 6) { i =>
      sql(s"UPDATE $src SET v = coalesce(v, 0) + $i WHERE id = ${i % 2 + 1}")
      sql(s"INSERT INTO $src VALUES ($i,'k',$i),($i,'k',$i),(NULL,NULL,NULL)")
    }
  }

  it("finishes an interrupted Delta input write only from its recorded marker, then keeps advancing") {
    val src   = "btm_crash_src"
    val view  = "btm_crash_mv"
    val query = s"SELECT id, k, v FROM $src"
    sql(s"CREATE TABLE $src (id INT, k STRING, v INT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1,'a',1),(1,'a',1)")
    create(view, query + inputs)
    val id = app(view, "inputs")
    sql(s"UPDATE $src SET v = 5 WHERE id = 1")
    sql(s"INSERT INTO $src VALUES (2,NULL,NULL)")
    val before = progress(view)
    var intent = Option.empty[String]
    val failure = intercept[IllegalStateException] {
      CommandConcurrencyInjection.withBeforeRefreshFinalize {
        intent = RetainedDeltaRows.pending(spark, view)
        throw new IllegalStateException("interrupted before finalize")
      }(guarded(view))
    }
    failure.getMessage should include("interrupted before finalize")
    val end    = mvDataVersion(view)
    val marker = json.readTree(intent.get).get("txn").asLong()
    end should be > before._1
    progress(view) shouldBe before.copy(_1 = end)
    log(view).update().transactions shouldBe Map(id -> marker)
    (marker >>> 32) shouldBe before._1 + 1L
    OpenIvmRocksDBRegistry.closeAll()

    def refuse(changed: String): Unit = withClue(changed) {
      RetainedDeltaRows.prepare(spark, view, changed)
      intercept[IllegalArgumentException](guarded(view)).getMessage should include("Unproven Delta input publication")
      progress(view) shouldBe before.copy(_1 = end)
      RetainedDeltaRows.pending(spark, view) shouldBe Some(changed)
    }
    val other = json.readTree(intent.get).asInstanceOf[ObjectNode]
    refuse(json.writeValueAsString(other.deepCopy().put("txn", marker + 1L)))
    refuse(json.writeValueAsString(other.deepCopy().put("txn", marker ^ (1L << 32))))
    val legacy = other.deepCopy()
    legacy.remove("txn")
    refuse(json.writeValueAsString(legacy))

    RetainedDeltaRows.prepare(spark, view, intent.get)
    guarded(view) shouldBe "incremental_executed"
    mvDataVersion(view) shouldBe end
    RetainedDeltaRows.pending(spark, view) shouldBe None
    assertMvCorrect(view, query)
    guarded(view) shouldBe "no_pending_deltas"
    sql(s"DELETE FROM $src WHERE id = 2")
    guarded(view) shouldBe "incremental_executed"
    val next = log(view).update().transactions
    next.keySet shouldBe Set(id)
    next(id) should be > marker
    assertMvCorrect(view, query)
  }

  Seq("projection" -> "", "inputs" -> inputs).foreach { case (family, options) =>
    it(s"refuses a write when the $family app ID already holds a larger marker, before any progress") {
      val src  = s"btm_ahead_${family}_src"
      val view = s"btm_ahead_${family}_mv"
      sql(s"CREATE TABLE $src (id INT, tag STRING) USING DELTA")
      sql(s"INSERT INTO $src VALUES (1,'a'),(2,'b')")
      create(view, s"SELECT id, tag FROM $src$options")
      val target = log(view)
      val id     = app(view, family)
      target
        .startTransaction(None, None)
        .commit(Seq(SetTransaction(id, Long.MaxValue, Some(System.currentTimeMillis()))), DeltaOperations.ManualUpdate)
      val meta = MvCatalog.lookup(spark, TableIdentifier(view)).get
      MvCatalog.upsert(spark, meta.copy(lastVersion = target.update().version))
      sql(s"UPDATE $src SET tag = 'c' WHERE id = 1")
      sql(s"INSERT INTO $src VALUES (3,'d')")
      val before = progress(view)
      intercept[RuntimeException](guarded(view)).getMessage should include("is ahead of target version")
      progress(view) shouldBe before
      RetainedDeltaRows.pending(spark, view) shouldBe None
      target.update().transactions shouldBe Map(id -> Long.MaxValue)
    }
  }
}
