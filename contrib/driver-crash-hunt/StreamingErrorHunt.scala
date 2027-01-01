package org.openivm.spark.commands

import java.nio.file.{Files, Path}
import java.util.concurrent.{ConcurrentHashMap, TimeUnit}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.streaming.StreamingQueryListener
import org.openivm.spark.common.DeltaTableVersion
import org.openivm.spark.common.rocksdb.OpenIvmStateSync

object StreamingErrorHunt {
  import DriverHunt.{compare, ensureDeclaration, event, hashProperty, probe, productionProbe, queryHash, sql}

  private def stream(s: SparkSession, ddl: String, expectedFailure: Boolean): Unit = {
    val completed = new ConcurrentHashMap[String, Option[String]]()
    val listener = new StreamingQueryListener {
      override def onQueryStarted(e: StreamingQueryListener.QueryStartedEvent): Unit =
        event("stream_started", s"${e.id} ${e.runId}")
      override def onQueryProgress(e: StreamingQueryListener.QueryProgressEvent): Unit =
        event("stream_progress", e.progress.json)
      override def onQueryTerminated(e: StreamingQueryListener.QueryTerminatedEvent): Unit = {
        event("stream_terminated", s"${e.id} ${e.runId} ${e.exception}")
        completed.put(e.runId.toString, e.exception)
      }
    }
    s.streams.addListener(listener)
    try {
      event("sql_begin", ddl)
      val status = s.sql(ddl).collect().head
      event("sql_end", ddl)
      val run = status.getAs[String]("run_id")
      val deadline = System.nanoTime() + TimeUnit.MINUTES.toNanos(3)
      while (!completed.containsKey(run) && System.nanoTime() < deadline) Thread.sleep(100)
      require(completed.containsKey(run), s"Streaming run did not terminate: $run")
      val failure = completed.get(run)
      if (expectedFailure) {
        require(failure.exists(_.contains("Injected ordinary streaming failure")), s"Unexpected termination: $failure")
        event("ordinary_fault", failure.get)
      } else require(failure.isEmpty, s"Stream failed: $failure")
    } finally s.streams.removeListener(listener)
  }

  def run(s: SparkSession, root: Path, mode: String, seed: Long, point: String): Unit = {
    val source = "hunt_inputs.source"
    val target = "default.hunt_stream"
    val streamRoot = root.resolve("stream-target")
    System.setProperty("hunt.streamRoot", streamRoot.toString)
    System.setProperty("hunt.streamFault", "none")
    val ddl = s"CREATE STREAMING TABLE $target USING DELTA LOCATION '$streamRoot' " +
      s"OPTIONS ('trigger'='availableNow','outputMode'='append') AS SELECT id,k,v,s FROM STREAM $source"
    val parent = "default.stream_parent"
    val child = "default.stream_child"
    val sibling = "default.stream_sibling"
    val parentQuery = s"SELECT k,COUNT(*) AS n,SUM(v) AS total FROM $target GROUP BY k"
    val definitions = Seq(
      (parent, parentQuery), (child, s"SELECT * FROM $parent"), (sibling, s"SELECT * FROM $source"))
    def build(refresh: Boolean): Unit = {
      definitions.foreach { case (name, query) =>
        val declaration = s"CREATE MATERIALIZED VIEW IF NOT EXISTS $name " +
          s"TBLPROPERTIES ('$hashProperty'='${queryHash(query)}') REFRESH POLICY INCREMENTAL STRICT AS $query"
        ensureDeclaration(s, name, query, declaration, "stream_materialization")
        if (refresh) sql(s, s"REFRESH MATERIALIZED VIEW $name")
      }
    }
    if (mode == "stream-seed") {
      sql(s, s"CREATE DATABASE hunt_inputs LOCATION '${root.resolve("inputs")}'")
      sql(s, s"CREATE TABLE $source (id INT,k INT,v INT,s STRING) USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true')")
      sql(s, s"INSERT INTO $source VALUES (1,1,10,'a'),(1,1,10,'a'),(2,2,20,cast(unhex('c3a9') AS STRING)),(3,0,30,''),(4,2,40,NULL)")
      stream(s, ddl, expectedFailure = false)
      sql(s, s"ALTER TABLE $target SET TBLPROPERTIES ('delta.enableChangeDataFeed'='true')")
      build(refresh = false)
    } else if (mode == "stream-partial") {
      val id = 500000 + Math.floorMod(seed, 100000L).toInt
      sql(s, s"INSERT INTO $source VALUES ($id,1,91,'before-error'),($id,1,91,'before-error')")
      System.setProperty("hunt.streamFault", point)
      stream(s, ddl, expectedFailure = true)
      System.setProperty("hunt.streamFault", "none")
      require(Files.exists(java.nio.file.Paths.get(System.getProperty("hunt.faultReceipt"))), "Missing filesystem fault receipt")
      sql(s, s"INSERT INTO $source VALUES (${id + 1},2,93,'after-error'),(${id + 1},2,93,'after-error')")
      sql(s, s"REFRESH MATERIALIZED VIEW $sibling")
      event("sibling_published_after_failure", sibling)
      return
    } else {
      require(mode == "stream-recover", mode)
      if (productionProbe)
        definitions.foreach { case (name, query) => probe(s, name, query, "cold_initial_before_stream_resume") }
      val floor = DeltaTableVersion.registeredDeltaLogOption(s, source).get.update().version
      event("input_floor", s"$source@$floor")
      stream(s, ddl, expectedFailure = false)
      build(refresh = true)
      require(DeltaTableVersion.registeredDeltaLogOption(s, source).get.update().version == floor,
        "Source changed during recovery")
      compare(s, target, s"SELECT * FROM $source VERSION AS OF $floor")
      val aggregate = s"SELECT k,COUNT(*) AS n,SUM(v) AS total FROM $source VERSION AS OF $floor GROUP BY k"
      compare(s, parent, aggregate)
      compare(s, child, aggregate)
      compare(s, sibling, s"SELECT * FROM $source VERSION AS OF $floor")
    }
    OpenIvmStateSync.backupNow(s)
    event("success", mode)
  }
}
