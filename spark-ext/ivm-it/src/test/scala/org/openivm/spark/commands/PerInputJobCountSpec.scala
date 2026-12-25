package org.openivm.spark.commands

import org.apache.spark.scheduler.{
  SparkListener,
  SparkListenerEvent,
  SparkListenerJobStart,
  SparkListenerStageSubmitted
}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionStart
import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.io.{File, FileWriter, PrintWriter}
import scala.collection.mutable

/** The Spark jobs a statement runs per input it reads stay flat as the number of inputs grows (#437): on object
  * storage every job reads Delta logs again, so per-input overhead turns refreshes of wide views into timeouts. Each
  * case builds a clock-window view over K one-row inputs and counts the jobs of its EXPLAIN, its CREATE, a REFRESH
  * after a row lands in one input and one after two commits land in each. It writes them, with each job's engine call
  * site, to `target/per-input-jobs.tsv`. Sizing the inputs a view reads whole runs one job that reads each input's
  * state in a stage of its own, except in a CREATE, whose scans' statistics ask Delta for those sizes anyway.
  */
class PerInputJobCountSpec extends IvmParitySpecBase("per-input-jobs") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    "spark.sql.session.timeZone"         -> "UTC",
    // Like Fabric's runtime, no commit writes a checksum, so every snapshot's state is computed by Spark jobs.
    "spark.databricks.delta.writeChecksumFile.enabled" -> "false"
  )

  private val Ks = Seq(1, 4, 16)

  // Jobs per added input a CREATE may run: those that read the input, to capture its rows and to compute the view.
  private val CreateCeiling = 4

  // Jobs per added input a REFRESH may run: those that read the input. None rebuilds a version it does not read (#437).
  private val RefreshCeiling = 3

  // EXPLAIN plans without reading rows. It sizes the inputs it reads whole with at most this many jobs, however many.
  private val ExplainCeiling = 2

  private val jobSites   = mutable.ArrayBuffer.empty[String]
  private val sqlRuns    = mutable.ArrayBuffer.empty[String]
  private val executions = mutable.Map.empty[String, String]
  private val openivm    = "org\\.openivm\\.[\\w.$]+\\([\\w.]+:\\d+\\)".r

  private lazy val listener: SparkListener = {
    // Deep enough for a job's details to reach the engine frame that submitted it.
    System.setProperty("spark.callstack.depth", "5000")
    val l = new SparkListener {
      override def onJobStart(e: SparkListenerJobStart): Unit = {
        // The result stage carries the job's call site: its name the short form, its details the stack.
        val result = e.stageInfos.sortBy(_.stageId).lastOption
        def frames(details: String): Option[String] =
          Some(openivm.findAllIn(details).map(_.replaceAll("\\$anonfun|\\$adapted|\\$\\d+|\\$", "")).toSeq)
            .map(_.distinct.take(3).mkString(" < "))
            .filter(_.nonEmpty)
        // A job another thread submits for an execution carries that execution's call site instead.
        val execution = Option(e.properties).flatMap(p => Option(p.getProperty("spark.sql.execution.id")))
        val frame = result
          .flatMap(s => frames(s.details))
          .orElse(execution.flatMap(id => executions.synchronized(executions.get(id))).flatMap(frames).map("exec " + _))
          .getOrElse("-")
        val description = Option(e.properties)
          .flatMap(p => Option(p.getProperty("spark.job.description")))
          .map(_.replaceAll("\\d+", "#").replace('\n', ' ').take(60))
          .getOrElse("")
        jobSites.synchronized(jobSites += s"${result.fold("?")(_.name)} | $frame | $description")
      }
      override def onOtherEvent(e: SparkListenerEvent): Unit = e match {
        case s: SparkListenerSQLExecutionStart =>
          executions.synchronized(executions(s.executionId.toString) = s.details)
          sqlRuns.synchronized(sqlRuns += s.description.take(80))
        case _ => ()
      }
    }
    spark.sparkContext.addSparkListener(l)
    l
  }

  private def measured(body: => Unit): PerInputJobCountSpec.Cost = {
    listener
    org.apache.spark.OpenIvmCostCountBus.drain(spark.sparkContext)
    jobSites.synchronized(jobSites.clear())
    sqlRuns.synchronized(sqlRuns.clear())
    val started = System.nanoTime()
    body
    val seconds = (System.nanoTime() - started) / 1e9
    org.apache.spark.OpenIvmCostCountBus.drain(spark.sparkContext)
    val sites = jobSites.synchronized(jobSites.toVector)
    PerInputJobCountSpec.Cost(
      seconds,
      sites.size,
      sqlRuns.synchronized(sqlRuns.size),
      sites.groupBy(identity).map { case (s, v) => s -> v.size }.toSeq.sortBy(-_._2)
    )
  }

  private lazy val report: PrintWriter = {
    val file = new File("target/per-input-jobs.tsv")
    file.getParentFile.mkdirs()
    new PrintWriter(new FileWriter(file, true), true)
  }

  private def record(shape: String, k: Int, statement: String, cost: PerInputJobCountSpec.Cost): Unit = {
    report.println(
      Seq(
        org.apache.spark.SPARK_VERSION,
        shape,
        k,
        statement,
        f"${cost.seconds}%.1f",
        cost.jobs,
        cost.sqls,
        cost.sites.map { case (s, n) => s"$n x $s" }.mkString(" ;; ")
      ).mkString("\t")
    )
  }

  // A UNION ALL that three clock-dependent aggregates reuse, joined back together (#437).
  private def reused(prefix: String, k: Int): String = {
    val u = (0 until k)
      .map { i =>
        s"SELECT 'src$i' AS source, id, event_time, v FROM ${prefix}_t$i " +
          "WHERE event_time <> TIMESTAMP '1900-01-01 00:00:00'"
      }
      .mkString("\nUNION ALL\n")
    s"""WITH u AS (
       |$u
       |),
       |params AS (SELECT CAST(FLOOR(UNIX_SECONDS(CURRENT_TIMESTAMP()) / 86400) AS BIGINT) AS today),
       |a AS (SELECT source, COUNT(*) AS n FROM u GROUP BY source),
       |b AS (SELECT source, MAX(event_time) AS latest FROM u WHERE event_time < CURRENT_TIMESTAMP() GROUP BY source),
       |c AS (SELECT source, SUM(v) AS total FROM u CROSS JOIN params
       |      WHERE CAST(FLOOR(UNIX_SECONDS(event_time) / 86400) AS BIGINT) <= today GROUP BY source)
       |SELECT a.source, a.n, b.latest, c.total
       |FROM a LEFT JOIN b ON a.source = b.source LEFT JOIN c ON a.source = c.source""".stripMargin
  }

  // A UNION ALL of clock-filtered reads.
  private def union(prefix: String, k: Int): String =
    (0 until k)
      .map { i =>
        s"SELECT id, event_time, v, 'src$i' AS source FROM ${prefix}_t$i " +
          "WHERE event_time >= CURRENT_TIMESTAMP() - INTERVAL 72 HOURS"
      }
      .mkString("\nUNION ALL\n")

  // A UNION ALL of inputs read without their change commits, whose rows the view retains.
  private def retained(options: String)(prefix: String, k: Int): String =
    (0 until k)
      .map(i => s"SELECT id, event_time, v, 'src$i' AS source FROM ${prefix}_t$i $options")
      .mkString("\nUNION ALL\n")

  /** EXPLAIN, CREATE, a REFRESH after a row lands in one input and one after two commits land in each, over each K. */
  private def costs(
      shape: String,
      definition: (String, Int) => String,
      expected: Option[(String, Int) => String] = None
  ): Map[(Int, String), PerInputJobCountSpec.Cost] =
    Ks.flatMap { k =>
      val prefix = s"pij_${shape}_k$k"
      val tables = (0 until k).map(i => s"${prefix}_t$i")
      tables.zipWithIndex.foreach { case (table, i) =>
        sql(s"CREATE TABLE $table (id BIGINT, event_time TIMESTAMP, v INT) USING DELTA")
        spark.sql(s"INSERT INTO $table VALUES ($i, CURRENT_TIMESTAMP() - INTERVAL 1 HOUR, 1)")
      }
      val view  = s"${prefix}_v"
      val query = definition(prefix, k)
      val ddl   = s"MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $query"
      def step(statement: String)(body: => Unit): ((Int, String), PerInputJobCountSpec.Cost) = {
        val cost = measured(body)
        record(shape, k, statement, cost)
        (k, statement) -> cost
      }
      def refresh(statement: String, changed: Seq[String], commits: Int): ((Int, String), PerInputJobCountSpec.Cost) = {
        for (_ <- 1 to commits; t <- changed)
          spark.sql(s"INSERT INTO $t VALUES (1000, CURRENT_TIMESTAMP() - INTERVAL 1 HOUR, 7)")
        val measuredStep = step(statement)(spark.sql(s"REFRESH MATERIALIZED VIEW $view").collect())
        assertMvCorrect(view, expected.fold(query)(_(prefix, k)))
        measuredStep
      }
      Seq(
        step("explain")(spark.sql(s"EXPLAIN CREATE $ddl").collect()),
        step("create")(spark.sql(s"CREATE $ddl").collect()),
        refresh("refresh_one", tables.take(1), commits = 1),
        refresh("refresh_all", tables, commits = 2)
      )
    }.toMap

  private def flat(costs: Map[(Int, String), PerInputJobCountSpec.Cost]): Unit = {
    withClue(s"explain at K ${Ks.last}: ")(costs((Ks.last, "explain")).jobs should be <= ExplainCeiling)
    Seq("create" -> CreateCeiling, "refresh_one" -> RefreshCeiling, "refresh_all" -> RefreshCeiling).foreach {
      case (statement, ceiling) =>
        Ks.sliding(2).foreach { case Seq(fewer, more) =>
          val added = costs((more, statement)).jobs - costs((fewer, statement)).jobs
          withClue(s"$statement, K $fewer -> $more: ") {
            added should be <= ceiling * (more - fewer)
          }
        }
    }
  }

  it("runs a flat number of jobs per input for a union that clock-dependent aggregates reuse") {
    flat(costs("reused", reused))
  }

  it("runs a flat number of jobs per input for a union of clock-filtered reads") {
    flat(costs("union", union))
  }

  it("runs a flat number of jobs per input for a union of inputs whose rows it retains") {
    flat(costs("retained", retained("WITH ('changeFeedMode'='log','skipChangeCommits'='true')"), Some(retained(""))))
  }

  it("sizes the inputs a view reads whole as Delta does, reading each input's state in a stage of its own") {
    // Several partitions of each input's state, over files with deletion vectors.
    MvCommandHelper.withSessionConf(
      spark,
      Map(
        "spark.databricks.delta.snapshotPartitions"                        -> "4",
        "spark.databricks.delta.properties.defaults.enableDeletionVectors" -> "true"
      )
    ) {
      val tables = (0 until 4).map { i =>
        val table = s"pij_size_t$i"
        sql(s"CREATE TABLE $table (id BIGINT, event_time TIMESTAMP, v INT) USING DELTA")
        (0 until 3).foreach { n =>
          spark.sql(s"INSERT INTO $table VALUES ($n, CURRENT_TIMESTAMP(), $i), (${n + 10}, NULL, $i)")
        }
        spark.sql(s"DELETE FROM $table WHERE id = 10")
        table
      }
      // Each input's state is one persisted RDD. A stage reading several carries all their plans to each of its tasks.
      val stateReads = mutable.ArrayBuffer.empty[Int]
      val stages = new SparkListener {
        override def onStageSubmitted(e: SparkListenerStageSubmitted): Unit =
          stateReads.synchronized(stateReads += e.stageInfo.rddInfos.count(_.storageLevel.isValid))
      }
      DeltaLog.clearCache()
      spark.sparkContext.addSparkListener(stages)
      val sized =
        try ClockWindow.bytes(spark, tables)
        finally {
          org.apache.spark.OpenIvmCostCountBus.drain(spark.sparkContext)
          spark.sparkContext.removeSparkListener(stages)
        }
      sized shouldBe tables.map(t => t -> Some(DeltaLog.forTable(spark, TableIdentifier(t)).update().sizeInBytes)).toMap
      stateReads.max shouldBe 1
    }
  }

  it("reads each input's Delta state in at most two stages of a CREATE: one for its size and one for its files") {
    // Key joins make every input after the first a probe the CREATE sizes. Spark's statistics of the CREATE's scans ask
    // Delta for the same sizes, which it aggregates from each input's state, so sizing the inputs apart reads it again.
    val n = 4
    sql("CREATE TABLE pij_create_t0 (k BIGINT, d DATE, v BIGINT) USING DELTA")
    spark.sql("INSERT INTO pij_create_t0 VALUES (1, current_date(), 10), (2, date_sub(current_date(), 40), 20)")
    (1 to n).foreach { i =>
      sql(s"CREATE TABLE pij_create_t$i (k BIGINT, v BIGINT) USING DELTA")
      spark.sql(s"INSERT INTO pij_create_t$i VALUES (1, $i), (2, $i)")
    }
    val query =
      "WITH parameters AS (SELECT date_sub(current_date(), 28) AS start_date, current_date() AS end_date) " +
        s"SELECT t0.k, t0.d, ${(1 to n).map(i => s"COALESCE(t$i.v, 0)").mkString(" + ")} AS total " +
        "FROM pij_create_t0 t0 CROSS JOIN parameters p " +
        (1 to n).map(i => s"JOIN pij_create_t$i t$i ON t$i.k = t${i - 1}.k ").mkString +
        "WHERE t0.d BETWEEN p.start_date AND p.end_date"
    // Delta persists each snapshot's state as one RDD named after it. Count the stages that read each.
    val reads = mutable.Map.empty[Int, Int].withDefaultValue(0)
    val stages = new SparkListener {
      override def onStageSubmitted(e: SparkListenerStageSubmitted): Unit = reads.synchronized {
        e.stageInfo.rddInfos
          .filter(r => r.storageLevel.isValid && r.name.startsWith("Delta Table State #"))
          .foreach(r => reads(r.id) += 1)
      }
    }
    // Logs loaded again, as a new session loads them: no snapshot holds its size in memory.
    DeltaLog.clearCache()
    spark.sparkContext.addSparkListener(stages)
    try spark.sql(s"CREATE MATERIALIZED VIEW pij_create_v REFRESH POLICY INCREMENTAL STRICT AS $query").collect()
    finally {
      org.apache.spark.OpenIvmCostCountBus.drain(spark.sparkContext)
      spark.sparkContext.removeSparkListener(stages)
    }
    assertMvCorrect("pij_create_v", query)
    reads.size should be > n
    reads.values.max should be <= 2
  }
}
object PerInputJobCountSpec {
  private final case class Cost(seconds: Double, jobs: Int, sqls: Int, sites: Seq[(String, Int)])
}
