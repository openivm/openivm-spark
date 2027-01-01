package org.openivm.spark.commands

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Paths}

import org.openivm.spark.common.{DeltaTableVersion, MvCatalog}
import org.openivm.spark.common.rocksdb.{OpenIvmStateSync, StateSyncWriterLeaseSpec}

private[commands] object RewrittenCreateStop {
  val body = "SELECT a.k, a.v FROM default.rc807_a a WHERE EXISTS (SELECT 1 FROM default.rc807_b b WHERE a.k = b.k)"
  val view = "default.rc807_mv"
  val ddl = s"CREATE MATERIALIZED VIEW IF NOT EXISTS $view TBLPROPERTIES ('openivm.publish.table'='rc807_copy', " +
    s"'openivm.publish.replace'='true') REFRESH POLICY INCREMENTAL STRICT AS $body"

  def main(args: Array[String]): Unit = {
    val spark = ColdCreateProof.start(Paths.get(args(0)), 0)
    spark.sql(
      "CREATE TABLE default.rc807_a (k INT, v INT) USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true')"
    )
    spark.sql("CREATE TABLE default.rc807_b (k INT) USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true')")
    spark.sql("INSERT INTO default.rc807_a VALUES (1,7),(1,7),(2,9)")
    spark.sql("INSERT INTO default.rc807_b VALUES (1),(1)")
    OpenIvmStateSync.backupNow(spark)
    CreateRecoveryProof.withPublicationHook { (marker, promoted) =>
      if (!promoted && Set("_openivm-backed-create-v1", "_openivm-direct-create-v1")(marker.getName)) {
        val target = DeltaTableVersion.requireSnapshot(spark, marker.getParent.toString)
        Files.write(Paths.get(args(0)).resolve("committed-load"), target.deltaLog.dataPath.toString.getBytes(UTF_8))
        Runtime.getRuntime.halt(73)
      }
    }(spark.sql(ddl).collect())
  }
}

class RewrittenCreateRecoverySpec extends ColdCreateProofFixture {
  it("publishes a rewritten CREATE from its original committed load after driver loss before registration") {
    import RewrittenCreateStop._
    val directory = root("rewritten-publication")
    stopDriver(directory, "org.openivm.spark.commands.RewrittenCreateStop")
    StateSyncWriterLeaseSpec.awaitExpiry(directory.resolve("sync"))
    session(directory, 1) { spark =>
      val name   = spark.sessionState.sqlParser.parseTableIdentifier(view)
      val path   = new String(Files.readAllBytes(directory.resolve("committed-load")), UTF_8)
      val before = DeltaTableVersion.requireSnapshot(spark, path)
      MvCatalog.lookupStored(spark, name) shouldBe None
      spark.sql(ddl).collect()
      val registered = MvCatalog.lookupStored(spark, name).get
      registered.properties(MaterializedViewReplacement.AuthoredQueryKey) shouldBe body
      registered.querySql should not be body
      val after = DeltaTableVersion.requireSnapshot(spark, path)
      (after.metadata.id, after.version) shouldBe ((before.metadata.id, before.version))
      sameBag(spark.table("default.rc807_copy").select("k", "v"), spark.sql(body))
    }
  }
}
