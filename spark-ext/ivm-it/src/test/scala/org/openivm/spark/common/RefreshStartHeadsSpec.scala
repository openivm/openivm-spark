package org.openivm.spark.common

import java.io.File
import java.net.URI

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.actions.RemoveFile
import org.openivm.spark.parity.base.{InterceptMode, IvmParitySpecBase}

class RefreshStartHeadsSpec extends IvmParitySpecBase("refresh-start-heads") with InterceptMode {

  private def table(name: String): String = {
    spark.sql(s"CREATE TABLE $name (id INT, v INT) USING DELTA")
    spark.sql(s"INSERT INTO $name VALUES (1, 10), (2, 20)")
    DeltaTableVersion.requireSnapshot(spark, name).deltaLog.dataPath.toString
  }

  it("binds only a version it recorded as the latest") {
    val location = table("rsh_bound")
    val heads    = new RefreshStartHeads(spark, "rsh_bound")
    val head     = heads.latest(location)
    spark.sql("INSERT INTO rsh_bound VALUES (3, 30)")
    val older = s"SELECT id FROM delta.`$location` VERSION AS OF ${head - 1}"
    val bound = heads.bind(s"SELECT id FROM delta.`$location` VERSION AS OF $head")
    try {
      bound should not include "VERSION AS OF"
      heads.bind(older) shouldBe older
      spark.sql(bound).collect().map(_.getInt(0)).sorted shouldBe Array(1, 2)
    } finally heads.release()
  }

  it("refuses a recorded version whose retired files are gone") {
    val location = table("rsh_vacuumed")
    val heads    = new RefreshStartHeads(spark, "rsh_vacuumed")
    val head     = heads.latest(location)
    spark.sql("INSERT OVERWRITE rsh_vacuumed VALUES (5, 50)")
    val retired = DeltaLog
      .forTable(spark, new Path(location))
      .getChanges(head + 1L, failOnDataLoss = true)
      .flatMap(_._2)
      .collect { case remove: RemoveFile => remove.path }
      .toSeq
    retired should not be empty
    retired.foreach(path => new File(new URI(s"$location/$path")).delete() shouldBe true)
    val refused = intercept[RefreshStartUnavailableException] {
      heads.bind(s"SELECT id FROM delta.`$location` VERSION AS OF $head")
    }
    refused.getMessage should include("REFRESH POLICY AUTO")
    intercept[RefreshStartUnavailableException](heads.rows(location, head))
  }
}
