package org.openivm.spark.commands

import java.nio.file.{Path, Paths}

import org.openivm.spark.common.DeltaTableVersion
import org.openivm.spark.common.rocksdb.StateSyncWriterLeaseSpec

private[commands] object PendingCreateReceiptStop {
  val view                     = "default.pcr_required"
  def body(root: Path): String = s"SELECT id FROM ${ColdCreateProof.source(root)}"
  def ddl(root: Path): String =
    s"CREATE MATERIALIZED VIEW IF NOT EXISTS $view " +
      s"""TBLPROPERTIES ('${MvColumnContract.Property}'='["id"]') REFRESH POLICY INCREMENTAL STRICT AS ${body(root)}"""

  def main(args: Array[String]): Unit = {
    val root   = Paths.get(args(0))
    val spark  = ColdCreateProof.start(root, 0)
    val source = ColdCreateProof.source(root)
    spark.sql(s"CREATE TABLE $source (id INT) USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true')")
    spark.sql(s"INSERT INTO $source VALUES (7),(7)")
    CreateRecoveryProof.withPublicationHook { (path, promoted) =>
      if (promoted && path.getName == "00000000000000000001") Runtime.getRuntime.halt(73)
    }(spark.sql(ddl(root)).collect())
    throw new IllegalStateException("Expected driver loss before the constrained data commit")
  }
}

class PendingCreateReceiptSpec extends ColdCreateProofFixture {
  it("retries a required-column CREATE from a cold pending generation using the new write receipt") {
    import PendingCreateReceiptStop._
    val directory = root("pending-receipt")
    stopDriver(directory, "org.openivm.spark.commands.PendingCreateReceiptStop")
    StateSyncWriterLeaseSpec.awaitExpiry(directory.resolve("sync"))
    session(directory, 1) { spark =>
      val name = spark.sessionState.sqlParser.parseTableIdentifier(view)
      val path = MvCommandHelper.mvLocation(spark, name)
      val old  = DeltaTableVersion.requireSnapshot(spark, path)
      old.version shouldBe 0L
      old.metadata.configuration(MvCommandHelper.CreateRecoveryWatermarksMarker) shouldBe "pending"
      old.allFiles.isEmpty shouldBe true
      spark.sql(ddl(directory)).collect()
      DeltaTableVersion.requireSnapshot(spark, path).metadata.id should not be old.metadata.id
      sameBag(spark.table(view), spark.sql(body(directory)))
      spark.sql(s"INSERT INTO ${ColdCreateProof.source(directory)} VALUES (8)")
      spark.sql(s"REFRESH MATERIALIZED VIEW $view").collect()
      sameBag(spark.table(view), spark.sql(body(directory)))
    }
  }
}
