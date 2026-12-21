package org.openivm.spark.commands

import java.io.File

import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, InterceptMode, IvmParityMode, IvmParitySpecBase}

abstract class TargetMaintenanceScenarios extends IvmParitySpecBase("target-maintenance") {
  self: IvmParityMode =>

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncUriKey          -> new File(warehouseDir, "remote").toURI.toString,
    FeatureGate.StateSyncAsyncEnabledKey -> "false"
  )

  private val hash  = "0123456789abcdef0123456789abcdef"
  protected val props = s"TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash')"

  protected def guarded(mv: String): String =
    sql(s"REFRESH MATERIALIZED VIEW $mv EXPECT QUERY HASH '$hash' IF EXISTS").head().getAs[String]("outcome")

  Seq("aggregate", "strict", "window", "chain").foreach { kind =>
    it(s"preserves the $kind cut across properties, writer defaults and REORG PURGE") {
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
        s"REORG TABLE $target APPLY (PURGE)"
      ).foreach { statement =>
        val before = meta
        spark.sql(statement).collect()
        val end = mvDataVersion(mv)
        withClue(statement) {
          end should be > before.lastVersion
          guarded(mv) shouldBe "no_pending_deltas"
          refreshMv(mv)
          meta shouldBe before.copy(lastVersion = end)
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
    intercept[IllegalArgumentException](refreshMv(mv)).getMessage should include("Unproven target maintenance")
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

class TargetMaintenanceCdfSpec extends TargetMaintenanceScenarios with CdfMode {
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
