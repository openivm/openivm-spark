package org.openivm.spark.commands

import java.nio.file.Paths

import org.openivm.spark.common.{DeltaTableVersion, MvCatalog, RefreshPolicy}
import org.openivm.spark.common.rocksdb.{OpenIvmStateSync, StateSyncWriterLeaseSpec}

private[commands] object StrictWindowLoadStop {
  val body = "WITH ranked AS (SELECT *, ROW_NUMBER() OVER (PARTITION BY k ORDER BY t) AS rn FROM default.swr_up) " +
    "SELECT k, t, v FROM ranked WHERE rn = 1"
  val upstream = "SELECT k, t, v FROM default.swr_source"
  val prefix   = "CREATE MATERIALIZED VIEW IF NOT EXISTS default.swr_result REFRESH POLICY INCREMENTAL STRICT AS "

  def main(args: Array[String]): Unit = {
    val spark = ColdCreateProof.start(Paths.get(args(0)), 0)
    spark.sql(
      "CREATE TABLE default.swr_source (k INT, t INT, v STRING) USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true')"
    )
    spark.sql("INSERT INTO default.swr_source VALUES (1, 1, 'a'), (2, 1, 'b')")
    spark.sql(s"CREATE MATERIALIZED VIEW default.swr_up REFRESH POLICY INCREMENTAL STRICT AS $upstream")
    OpenIvmStateSync.backupNow(spark)
    CreateRecoveryProof.withPublicationHook { (path, promoted) =>
      if (!promoted && path.getName == "_openivm-direct-create-v1") Runtime.getRuntime.halt(73)
    }(spark.sql(prefix + body).collect())
  }
}

private[commands] object StrictGroupedLoadStop {
  val body = "SELECT k, MAX_BY(a,t) a, MAX_BY(b,t) b FROM default.sgr_source GROUP BY k"
  val ddl  = "CREATE MATERIALIZED VIEW IF NOT EXISTS default.sgr_result REFRESH POLICY INCREMENTAL STRICT AS " + body

  def main(args: Array[String]): Unit = {
    val spark = ColdCreateProof.start(Paths.get(args(0)), 0)
    spark.sql(
      "CREATE TABLE default.sgr_source (k INT,t INT,a INT,b INT) USING DELTA " +
        "TBLPROPERTIES ('delta.enableChangeDataFeed'='true')"
    )
    spark.sql("INSERT INTO default.sgr_source VALUES (1,1,1,9),(1,1,9,1),(2,NULL,2,7)")
    OpenIvmStateSync.backupNow(spark)
    CreateRecoveryProof.withPublicationHook { (path, promoted) =>
      if (!promoted && Set("_openivm-backed-create-v1", "_openivm-direct-create-v1")(path.getName))
        Runtime.getRuntime.halt(73)
    }(spark.sql(ddl).collect())
  }
}

class StrictWindowRecoverySpec extends ColdCreateProofFixture {
  it("recovers grouped sibling winners from the same interrupted first Delta load") {
    import StrictGroupedLoadStop._
    val directory = root("strict-grouped-binding")
    stopDriver(directory, "org.openivm.spark.commands.StrictGroupedLoadStop")
    StateSyncWriterLeaseSpec.awaitExpiry(directory.resolve("sync"))
    session(directory, 1) { spark =>
      val name = spark.sessionState.sqlParser.parseTableIdentifier("default.sgr_result")
      MvCatalog.lookupStored(spark, name) shouldBe None
      val loaded =
        Seq(name, MvCommandHelper.dataTableId(name)).map(MvCommandHelper.mvLocation(spark, _)).filter { path =>
          MvCommandHelper.deltaIdentityAt(spark, path).nonEmpty
        }
      loaded should have size 1
      val first = DeltaTableVersion.requireSnapshot(spark, loaded.head)
      spark.sql(ddl).collect()
      val recovered = MvCatalog.lookupStored(spark, name).get
      recovered.properties(MaterializedViewReplacement.AuthoredQueryKey) shouldBe body
      val after = DeltaTableVersion.requireSnapshot(spark, loaded.head)
      (after.metadata.id, after.version) shouldBe ((first.metadata.id, first.version))
      sameBag(
        spark.table("default.sgr_result").select("k", "a", "b"),
        spark.sql("SELECT * FROM VALUES (1,9,1),(2,NULL,NULL) v(k,a,b)")
      )
    }
  }

  it("recovers the first Delta load with its original window choices after a driver stop and key declaration") {
    import StrictWindowLoadStop._
    val directory = root("strict-window-binding")
    stopDriver(directory, "org.openivm.spark.commands.StrictWindowLoadStop")
    StateSyncWriterLeaseSpec.awaitExpiry(directory.resolve("sync"))
    session(directory, 1) { spark =>
      val name  = spark.sessionState.sqlParser.parseTableIdentifier("default.swr_result")
      val path  = MvCommandHelper.mvLocation(spark, name)
      val first = DeltaTableVersion.requireSnapshot(spark, path)
      MvCatalog.lookupStored(spark, name) shouldBe None
      val completed = StrictWindowOrder.complete(spark, body, RefreshPolicy.IncrementalStrict)
      completed should not be body
      val key = s"""TBLPROPERTIES ('${MvColumnContract.UniqueKeyProperty}'='["k"]')"""
      spark.sql(
        s"CREATE MATERIALIZED VIEW IF NOT EXISTS default.swr_up $key REFRESH POLICY INCREMENTAL STRICT AS $upstream"
      )
      StrictWindowOrder.complete(spark, body, RefreshPolicy.IncrementalStrict) shouldBe body
      intercept[IllegalArgumentException](spark.sql(prefix + completed).collect())
      MvCatalog.lookupStored(spark, name) shouldBe None
      spark.sql(prefix + body.replace("ROW_NUMBER", "/* retry */ ROW_NUMBER")).collect()
      val meta = MvCatalog.lookupStored(spark, name).get
      meta.properties(MaterializedViewReplacement.AuthoredQueryKey) shouldBe body
      meta.querySql shouldBe completed
      val after = DeltaTableVersion.requireSnapshot(spark, path)
      (after.metadata.id, after.version) shouldBe ((first.metadata.id, first.version))
      sameBag(spark.table("default.swr_result").select("k", "t", "v"), spark.sql(completed))
    }
  }
}
