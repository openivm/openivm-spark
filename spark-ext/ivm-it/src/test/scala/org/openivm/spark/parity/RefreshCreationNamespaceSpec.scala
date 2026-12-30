package org.openivm.spark.parity

import org.openivm.spark.common.{MvCatalog, MvMetadata}
import org.openivm.spark.parity.base.{InterceptMode, IvmParitySpecBase}

import java.io.File

class RefreshCreationNamespaceSpec extends IvmParitySpecBase("refresh-creation-namespace") with InterceptMode {
  describe("stored materialized-view creation namespace") {
    it("refreshes an aggregate against its original source after USE changes, despite a same-named table") {
      val target = "ns678_out.mv_678_1"
      sql("CREATE DATABASE IF NOT EXISTS ns678_in")
      sql("CREATE DATABASE IF NOT EXISTS ns678_other")
      sql("CREATE DATABASE IF NOT EXISTS ns678_out")
      sql("USE ns678_in")
      sql("CREATE TABLE ns678_source_1(k INT, v INT) USING DELTA")
      sql("INSERT INTO ns678_source_1 VALUES (1, 2), (1, 2)")
      sql(
        s"CREATE MATERIALIZED VIEW $target AS " +
          "SELECT k, SUM(v) AS total, COUNT(*) AS n FROM ns678_source_1 GROUP BY k"
      )

      val meta = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(target)).get
      meta.properties(MvMetadata.CreationNamespaceKey) shouldBe "ns678_in"
      meta.properties(MvMetadata.CreationCatalogKey) shouldBe spark.catalog.currentCatalog()

      sql("USE ns678_other")
      sql("CREATE TABLE ns678_source_1(k INT, v INT) USING DELTA")
      sql("INSERT INTO ns678_source_1 VALUES (1, 900), (2, 900)")
      sql("INSERT INTO ns678_in.ns678_source_1 VALUES (1, 7), (2, 11)")
      refreshMv(target)

      assertMvCorrect(
        target,
        "SELECT k, SUM(v) AS total, COUNT(*) AS n FROM ns678_in.ns678_source_1 GROUP BY k"
      )
    }

    it("refreshes a mixed qualified and unqualified join with identity-based snapshot aliases") {
      val target = "ns678_join_a.mv_678_2"
      sql("CREATE DATABASE IF NOT EXISTS ns678_join_a")
      sql("CREATE DATABASE IF NOT EXISTS ns678_join_b")
      sql("CREATE TABLE ns678_join_a.ns678_source_2(k INT, v INT) USING DELTA")
      sql("CREATE TABLE ns678_join_b.ns678_source_2(k INT, v INT) USING DELTA")
      sql("CREATE TABLE ns678_join_a.ns678_lookup_2(k INT, label INT) USING DELTA")
      sql("INSERT INTO ns678_join_a.ns678_source_2 VALUES (1, 10), (2, 20)")
      sql("INSERT INTO ns678_join_b.ns678_source_2 VALUES (1, 100), (2, 200)")
      sql("INSERT INTO ns678_join_a.ns678_lookup_2 VALUES (1, 1000), (2, 2000), (4, 4000)")
      sql("USE ns678_join_a")
      sql(
        s"CREATE MATERIALIZED VIEW $target AS " +
          "SELECT a.k, a.v, b.label FROM ns678_source_2 a " +
          "JOIN ns678_join_a.ns678_lookup_2 b ON a.k = b.k"
      )

      sql("USE ns678_join_b")
      sql("INSERT INTO ns678_join_a.ns678_source_2 VALUES (4, 40)")
      refreshMv(target)
      assertMvCorrect(
        target,
        "SELECT a.k, a.v, b.label FROM ns678_join_a.ns678_source_2 a " +
          "JOIN ns678_join_a.ns678_lookup_2 b ON a.k = b.k"
      )
    }

    it("retains creation namespace binding across a cold Spark session restart") {
      val target = "ns678_restart_out.mv_678_3"
      sql("CREATE DATABASE IF NOT EXISTS ns678_restart_in")
      sql("CREATE DATABASE IF NOT EXISTS ns678_restart_out")
      sql("USE ns678_restart_in")
      sql("CREATE TABLE ns678_restart_source(k INT, v INT) USING DELTA")
      sql("INSERT INTO ns678_restart_source VALUES (1, 3)")
      sql(
        s"CREATE MATERIALIZED VIEW $target AS " +
          "SELECT k, SUM(v) AS total FROM ns678_restart_source GROUP BY k"
      )
      restartSpark()
      sql("CREATE DATABASE IF NOT EXISTS ns678_restart_in")
      sql("CREATE DATABASE IF NOT EXISTS ns678_restart_out")
      val sourceLocation = new File(warehouseDir, "ns678_restart_in.db/ns678_restart_source").toURI.toString
      sql(
        s"CREATE TABLE IF NOT EXISTS ns678_restart_in.ns678_restart_source(k INT, v INT) " +
          s"USING DELTA LOCATION '$sourceLocation'"
      )
      val targetId       = spark.sessionState.sqlParser.parseTableIdentifier(target)
      val targetLocation = MvCatalog.lookup(spark, targetId).get.location
      sql(s"CREATE TABLE IF NOT EXISTS $target USING DELTA LOCATION '$targetLocation'")
      sql("USE default")
      sql("INSERT INTO ns678_restart_in.ns678_restart_source VALUES (1, 5), (2, 7)")

      refreshMv(target)
      assertMvCorrect(
        target,
        "SELECT k, SUM(v) AS total FROM ns678_restart_in.ns678_restart_source GROUP BY k"
      )
    }

    it("refuses an ambiguous legacy definition before changing the materialized view") {
      val target = "ns678_legacy_out.mv_678_4"
      sql("CREATE DATABASE IF NOT EXISTS ns678_legacy_in")
      sql("CREATE DATABASE IF NOT EXISTS ns678_legacy_other")
      sql("CREATE DATABASE IF NOT EXISTS ns678_legacy_out")
      sql("USE ns678_legacy_in")
      sql("CREATE TABLE ns678_legacy_source(k INT, v INT) USING DELTA")
      sql("INSERT INTO ns678_legacy_source VALUES (1, 2)")
      sql(
        s"CREATE MATERIALIZED VIEW $target AS " +
          "SELECT k, SUM(v) AS total FROM ns678_legacy_source GROUP BY k"
      )
      val id   = spark.sessionState.sqlParser.parseTableIdentifier(target)
      val meta = MvCatalog.lookup(spark, id).get
      MvCatalog.upsert(
        spark,
        meta.copy(properties = meta.properties -- Seq(MvMetadata.CreationCatalogKey, MvMetadata.CreationNamespaceKey))
      )
      val version = mvDataVersion(target)
      sql("INSERT INTO ns678_legacy_in.ns678_legacy_source VALUES (1, 5)")
      sql("USE ns678_legacy_other")

      val error = intercept[IllegalStateException](refreshMv(target))
      error.getMessage should include("legacy registration has no stored creation catalog/namespace")
      mvDataVersion(target) shouldBe version
    }

    it("continues refreshing legacy definitions whose sources are fully qualified") {
      val source = "ns678_qualified_in.ns678_qualified_source"
      val target = "ns678_qualified_out.mv_678_5"
      sql("CREATE DATABASE IF NOT EXISTS ns678_qualified_in")
      sql("CREATE DATABASE IF NOT EXISTS ns678_qualified_out")
      sql(s"CREATE TABLE $source(k INT, v INT) USING DELTA")
      sql(s"INSERT INTO $source VALUES (1, 2)")
      sql(
        s"CREATE MATERIALIZED VIEW $target AS SELECT k, SUM(v) AS total FROM $source GROUP BY k"
      )
      val id   = spark.sessionState.sqlParser.parseTableIdentifier(target)
      val meta = MvCatalog.lookup(spark, id).get
      MvCatalog.upsert(
        spark,
        meta.copy(properties = meta.properties -- Seq(MvMetadata.CreationCatalogKey, MvMetadata.CreationNamespaceKey))
      )
      sql(s"INSERT INTO $source VALUES (1, 5)")
      sql("USE default")

      refreshMv(target)
      assertMvCorrect(target, s"SELECT k, SUM(v) AS total FROM $source GROUP BY k")
    }
  }
}
