package org.openivm.spark.parity

import java.nio.file.{Files, Paths}
import java.nio.file.attribute.PosixFilePermissions

import com.fasterxml.jackson.databind.ObjectMapper
import org.openivm.spark.parity.base.{InterceptMode, IvmParitySpecBase}

class PrivateStatementCaptureSpec extends IvmParitySpecBase("private-statement-capture") with InterceptMode {
  private val directory = Files.createDirectory(
    Paths.get(warehouseDir, "private-statements"),
    PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rwx------"))
  )
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.openivm.telemetry.privateStatementDir" -> directory.toString,
    "spark.openivm.stateSync.async.enabled"       -> "false",
    "spark.openivm.queryLog.enabled"              -> "false"
  )

  it("captures completed guarded SQL in private order without inventing execution IDs") {
    val request = "dbt-bench-0123456789abcdef0123456789abcdef"
    val hash    = "0123456789abcdef0123456789abcdef"
    val mapper  = new ObjectMapper()
    def records = {
      val paths = Files.list(directory)
      val it    = paths.iterator()
      try
        Iterator.continually(it).takeWhile(_.hasNext).map(_.next()).toVector.map { path =>
          path.getFileName.toString should fullyMatch regex "[0-9a-f-]{36}\\.json"
          Files.getPosixFilePermissions(path) shouldBe PosixFilePermissions.fromString("rw-------")
          mapper.readTree(path.toFile)
        }
      finally paths.close()
    }

    sql("CREATE TABLE psc_src(k INT, api_token STRING) USING DELTA")
    sql("INSERT INTO psc_src VALUES (1, 'synthetic-sentinel')")
    val body = "SELECT k FROM psc_src"
    sql(
      s"CREATE MATERIALIZED VIEW psc_mv TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash') AS $body"
    )
    records shouldBe empty

    spark.conf.set("spark.openivm.request_id", request)
    sql("INSERT INTO psc_src VALUES (2, 'synthetic-sentinel')")
    val receipt = sql(s"REFRESH MATERIALIZED VIEW psc_mv EXPECT QUERY HASH '$hash' IF EXISTS").head()
    receipt.getAs[String]("outcome") shouldBe "incremental_executed"
    val refreshId = receipt.getAs[String]("refresh_id")
    val captured  = records.sortBy(_.path("sequence").asInt())
    captured.size should be > 1
    captured.map(_.path("sequence").asInt()) shouldBe captured.indices.toVector
    all(captured.map(_.path("request_id").asText())) shouldBe request
    all(captured.map(_.path("refresh_id").asText())) shouldBe refreshId
    all(captured.map(_.has("execution_id"))) shouldBe false
    captured.exists(row => row.path("sql").asText().contains("INSERT INTO")) shouldBe true
    assertMvCorrect("psc_mv", body)

    sql("CREATE MATERIALIZED VIEW psc_sensitive_mv AS SELECT k FROM psc_src WHERE api_token = 'synthetic-sentinel'")
    val unavailable = records.filter(_.path("text_status").asText() == "unavailable")
    unavailable should not be empty
    all(unavailable.map(_.path("sql").isNull)) shouldBe true
    records.exists(_.path("sql").asText().contains("synthetic-sentinel")) shouldBe false
    sql("SHOW OPENIVM QUERY LOG").count() shouldBe 0L
  }
}
