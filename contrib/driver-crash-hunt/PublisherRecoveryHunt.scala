package org.openivm.spark.commands

import java.io.IOException
import java.nio.file.Path
import org.apache.spark.sql.SparkSession
import org.openivm.spark.common.RetainedDeltaRows
import org.openivm.spark.common.rocksdb.OpenIvmStateSync
import scala.util.control.NonFatal

object PublisherRecoveryHunt {
  import DriverHunt.{event, sql}

  def run(s: SparkSession, root: Path, mode: String, policy: String): Unit = {
    require(Set("STRICT", "AUTO").contains(policy), policy)
    val policySql = if (policy == "STRICT") "INCREMENTAL STRICT" else "AUTO"
    val source = "hunt_inputs.source"
    val parent = "default.publisher"
    val output = "default.served"
    val sibling = "default.sibling"
    val child = "default.publisher_child"
    val query = s"SELECT id,s FROM $source"
    val ddl = s"CREATE MATERIALIZED VIEW IF NOT EXISTS $parent " +
      s"TBLPROPERTIES ('openivm.publish.table'='served') REFRESH POLICY $policySql AS $query"
    def pending(): Unit = event("pending_intent", RetainedDeltaRows.pending(s, parent).toString)
    def exact(name: String): Boolean = {
      val expected = s.sql(s"SELECT id,hex(s) AS s FROM $source")
      val actual = s.sql(s"SELECT id,hex(s) AS s FROM $name")
      val extra = actual.exceptAll(expected).collect().toSeq
      val missing = expected.exceptAll(actual).collect().toSeq
      event("compare", s"$name extra=$extra missing=$missing")
      event("rows", s"$name ${actual.collect().toSeq.sortBy(_.toString)}")
      extra.isEmpty && missing.isEmpty
    }
    if (mode == "publisher-seed") {
      sql(s, s"CREATE DATABASE hunt_inputs LOCATION '${root.resolve("inputs")}'")
      sql(s, s"CREATE TABLE $source(id INT,s STRING) USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true')")
      sql(s, s"INSERT INTO $source VALUES (1,'a'),(1,'a'),(2,cast(unhex('c3a9') AS STRING)),(3,NULL)")
      sql(s, ddl)
      sql(s, s"CREATE MATERIALIZED VIEW $sibling REFRESH POLICY $policySql AS $query")
      sql(s, s"CREATE MATERIALIZED VIEW $child REFRESH POLICY $policySql AS SELECT * FROM $parent")
      require(exact(parent) && exact(output) && exact(child), "Baseline mismatch")
      OpenIvmStateSync.backupNow(s)
    } else if (mode == "publisher-partial") {
      sql(s, s"INSERT INTO $source VALUES (4,'A'),(4,'A')")
      var injected = false
      try {
        CommandConcurrencyInjection.withBeforeRefreshFinalize {
          injected = true
          throw new IOException("Injected ordinary publisher refresh failure")
        } { sql(s, s"REFRESH MATERIALIZED VIEW $parent") }
        throw new IllegalStateException("Publisher refresh did not fail")
      } catch {
        case e: IOException if injected && e.getMessage == "Injected ordinary publisher refresh failure" =>
          event("ordinary_fault", e.toString)
      }
      pending()
      sql(s, s"INSERT INTO $source VALUES (5,'B'),(5,'B')")
      sql(s, s"REFRESH MATERIALIZED VIEW $sibling")
      event("sibling_published_after_failure", sibling)
    } else {
      require(mode == "publisher-recover", mode)
      pending()
      var refused = false
      try sql(s, ddl)
      catch {
        case NonFatal(e) if e.toString.contains("Publication requires an acknowledged backing cut") =>
          refused = true
          event("cine_refused", e.toString)
      }
      event("cine_result", s"refused=$refused")
      pending()
      sql(s, s"REFRESH MATERIALIZED VIEW $parent")
      pending()
      val firstParent = exact(parent)
      val firstOutput = exact(output)
      event("direct_refresh_exact", s"parent=$firstParent output=$firstOutput")
      if (!firstParent || !firstOutput) {
        sql(s, s"REFRESH MATERIALIZED VIEW $parent")
        require(exact(parent) && exact(output), "Repeated direct REFRESH did not recover")
      }
      sql(s, ddl)
      sql(s, s"REFRESH MATERIALIZED VIEW $child")
      require(exact(child), "Child did not recover")
      event("workaround_exact", "REFRESH before CREATE IF NOT EXISTS")
    }
    event("success", mode)
  }
}
