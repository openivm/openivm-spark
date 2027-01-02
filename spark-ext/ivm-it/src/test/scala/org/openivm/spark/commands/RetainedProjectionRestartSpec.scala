package org.openivm.spark.commands

import java.io.{OutputStream, PrintStream}
import java.time.Instant

import org.apache.spark.sql.SparkSession
import org.openivm.spark.common.{DeltaTableVersion, MvCatalog, MvMetadata}
import org.openivm.spark.common.rocksdb.OpenIvmStateSync

private[commands] object RetainedProjectionRestartDriver {
  def run(spark: SparkSession, prefix: String, phase: String): Unit = {
    spark.conf.set("spark.databricks.delta.snapshotPartitions", "2")
    val source  = s"${prefix}_source"
    val ledger  = s"${prefix}_ledger"
    val parent  = s"${prefix}_parent"
    val child   = s"${prefix}_child"
    val hash    = "0123456789abcdef0123456789abcdef"
    val options = "WITH ('changeFeedMode'='log','skipChangeCommits'='true')"
    def query(from: String) =
      s"SELECT id,payload,ymd FROM $from WHERE ymd >= date_format(date_sub(current_date(),179),'yyyyMMdd') " +
        "AND ymd <= date_format(current_date(),'yyyyMMdd')"
    def at[A](date: String)(body: => A): A =
      EvaluationClock.withFixedClock(Instant.parse(s"${date}T12:00:00Z"))(body)
    def sql(text: String): Unit = { spark.sql(text).collect(); () }
    def meta(name: String): MvMetadata =
      MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(name)).get
    def head(name: String): Long = DeltaTableVersion.requireLatest(spark, meta(name).location)
    def create(name: String, body: String): Unit =
      sql(
        s"CREATE MATERIALIZED VIEW $name TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
          s"REFRESH POLICY INCREMENTAL STRICT AS $body"
      )
    def refresh(name: String, date: String): String =
      at(date) {
        spark.conf.set("spark.openivm.lookupCache.enabled", "true")
        spark.conf.set("spark.openivm.changeFeed.mode", "cdf")
        spark.conf.set("spark.openivm.stateSync.async.enabled", "false")
        spark.conf.set("spark.openivm.stateSync.incremental.enabled", "false")
        spark
          .sql(s"REFRESH MATERIALIZED VIEW $name EXPECT QUERY HASH '$hash' IF EXISTS")
          .head()
          .getAs[String]("outcome")
      }
    def exact(name: String, date: String): Unit = {
      val stored   = spark.sql(s"SELECT id,payload,ymd FROM $name")
      val expected = spark.sql(query(ledger).replace("current_date()", s"DATE '$date'"))
      require(
        stored.exceptAll(expected).count() == 0L && expected.exceptAll(stored).count() == 0L,
        s"$name has a different bag after recovery"
      )
    }
    if (phase == "crash") {
      spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")
      sql(
        s"CREATE TABLE $source (id INT,payload STRING,ymd STRING) USING DELTA PARTITIONED BY (ymd) " +
          "TBLPROPERTIES ('delta.enableChangeDataFeed'='false')"
      )
      sql(s"INSERT INTO $source VALUES (1,NULL,'20260101'),(1,NULL,'20260101'),(2,'kept','20260108')")
      sql(s"CREATE TABLE $ledger USING DELTA AS SELECT * FROM $source")
      at("2026-01-10") {
        create(parent, query(s"$source $options"))
        create(child, s"SELECT id,payload,ymd FROM $parent")
      }
      sql(s"DELETE FROM $source WHERE ymd='20260101'")
      Console.withOut(new PrintStream(OutputStream.nullOutputStream())) {
        sql(s"VACUUM $source RETAIN 0 HOURS")
      }
      Seq(source, ledger).foreach(name => sql(s"INSERT INTO $name VALUES (3,'new','20260111')"))
      OpenIvmStateSync.backupNow(spark)
      CommandConcurrencyInjection.withBeforeRefreshFinalize(Runtime.getRuntime.halt(73)) {
        refresh(parent, "2026-01-11")
      }
      sys.error("The refresh did not reach its post-commit crash cut")
    } else {
      val before   = head(parent)
      val parentId = meta(parent).properties(MvMetadata.TargetDeltaTableIdKey)
      val childId  = meta(child).properties(MvMetadata.TargetDeltaTableIdKey)
      require(before > meta(parent).lastVersion, "No unpublished parent commit survived")
      val adopted = refresh(parent, "2026-01-11")
      require(
        Set("incremental_executed", "no_pending_deltas")(adopted),
        s"The parent did not adopt its update: $adopted"
      )
      require(head(parent) == before && meta(parent).lastVersion == before, "Recovery wrote another parent commit")
      exact(parent, "2026-01-11")
      require(refresh(parent, "2026-01-11") == "no_pending_deltas", "The adopted cut was replayed twice")
      require(head(parent) == before, "The quiet refresh wrote another parent commit")
      require(refresh(child, "2026-01-11") == "incremental_executed", "The child did not consume the exact change")
      exact(child, "2026-01-11")
      Seq(source, ledger).foreach(name => sql(s"INSERT INTO $name VALUES (4,NULL,'20260701')"))
      require(refresh(parent, "2026-07-01") == "incremental_executed", "The next parent refresh was not incremental")
      require(refresh(child, "2026-07-01") == "incremental_executed", "The next child refresh was not incremental")
      exact(parent, "2026-07-01")
      exact(child, "2026-07-01")
      require(meta(parent).properties(MvMetadata.TargetDeltaTableIdKey) == parentId, "The parent identity changed")
      require(meta(child).properties(MvMetadata.TargetDeltaTableIdKey) == childId, "The child identity changed")
    }
  }
}

class RetainedProjectionRestartSpec extends UnpublishedRefreshCrashBase {
  protected val prefix = "rphr"

  it("adopts a retained calendar commit after a killed driver loses its local state") {
    crashAndRecover("cdf", "k1", "strict", sync = true, "retained-projection")
  }
}
