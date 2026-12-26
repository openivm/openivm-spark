package org.openivm.spark.longhorizon

import java.sql.Timestamp
import java.time.{Instant, LocalDate, ZoneOffset}

import org.apache.hadoop.fs.{Path => HPath}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.TableIdentifier

import scala.util.Random
import scala.util.control.NonFatal

/** Production's streaming-table shapes across a JAR upgrade, in one lakehouse's state tree. Each phase is one
  * application with the classpath of the build under test; every OpenIVM application restores its state from state
  * sync into an empty local root, as each product run does.
  *
  * Layout: lakehouse `lh_raw` holds the sources (`bronze`, at `Tables/bronze`) and the streams and views (`raw`, at
  * `Tables/dbo`), as production's insights_raw does. `keys=explicit` sets the four roots and the warehouse to that
  * lakehouse, as production does today; `keys=derived` unsets the four roots, as go-live does, so OpenIVM derives
  * them from the lakehouse. Settings follow production: RocksDB state store, `compactOnCommit`,
  * `minDeltasForSnapshot=2`, `minBatchesToRetain=25`, CDF mode, Delta defaults.
  *
  * Shapes (production's inventory): A one source with ignoreChanges+ignoreDeletes, 3 partition columns; B one source
  * with ignoreDeletes (three of them); C UNION ALL of three sources; D UNION ALL of two watermarked sources,
  * 1-day windows and MAX_BY over structs (stateful); E a LEFT JOIN to an aggregated static lookup; F UNION ALL over
  * the three managed B streams; and `st_feed`, rebuilt at cycles 5 and 15 and dropped and declared again at cycle 8.
  *
  * `root=<dir> phase=seed|ingest|run|tamper|bump|expire [cycle=<n>] [async=true|false] [keys=explicit|derived]
  * [views=on|off] [partitions=<n>]`. `run` prints `LH_STREAM <table> cycle=<n> PASS|FAIL|ERROR`. A stream whose replay
  * start left its source's log: `seed f1=<source>` checkpoints that source at every version with a 7-day log
  * retention, `bump=<source>` commits a metadata-only change to it, and `expire=<source> [stream=<table>]` ages its log
  * below the newest version and commits once, so Delta cleans the log up to that version (`past=true` commits first,
  * so the version a stream last read goes too). `app=dataops variant=f5` adds `dops.st_u`, a UNION ALL of two text
  * inboxes whose second is never written.
  */
object LhProdStreamProbe {
  private val T0          = Instant.parse("2027-01-10T02:00:00Z")
  private val RebuildAt   = Seq(5, 15)
  private val RedeclareAt = 8
  private val OptionsA    = "WITH ('ignoreChanges' = 'true', 'ignoreDeletes' = 'true', 'maxFilesPerTrigger' = '10000')"
  private val OptionsB    = "WITH ('ignoreDeletes' = 'true')"

  private final case class Stream(name: String, declaration: Int => String, check: (SparkSession, Int) => Int)
  private final case class View(name: String, query: String)

  private def day(cycle: Int): Instant  = T0.plusSeconds(cycle * 86400L)
  private def date(cycle: Int): LocalDate = day(cycle).atZone(ZoneOffset.UTC).toLocalDate
  private def ts(at: Instant, offset: Int): String = s"TIMESTAMP'${Timestamp.from(at.plusSeconds(offset * 61L))}'"

  private def create(name: String, partitions: String, extra: String = ""): String =
    s"CREATE STREAMING TABLE IF NOT EXISTS $name PARTITIONED BY ($partitions) " +
      s"OPTIONS ('trigger' = 'availableNow'$extra) AS "

  private def bag(oracle: String)(spark: SparkSession, cycle: Int, name: String): Int =
    LhStreamProbe.compare(spark, name, oracle, name, cycle)

  private def feed(c: Int): String = RebuildAt.count(_ <= c) match {
    case 0 => "id, v, event_date"
    case 1 => "id, v, v * 2 AS v2, event_date"
    case _ => "id, v, v * 2 AS v2, v + 1 AS v3, event_date"
  }

  private val DQuery =
    s"""SELECT key, is_delete, region, w.`start` AS window_start, w.`end` AS window_end,
       |  latest.value AS value, latest.status AS status,
       |  date_format(w.`start`, 'yyyyMM') AS event_year_month, to_date(w.`start`) AS event_date
       |FROM (
       |  SELECT key, is_delete, region, window(eventtime, '1 day') AS w,
       |    max_by(struct(value, status), struct(updated_ts, seq)) AS latest
       |  FROM (
       |    SELECT key, false AS is_delete, region, eventtime, value, status, updated_ts, seq
       |    FROM STREAM bronze.d_changes $OptionsA WATERMARK eventtime DELAY OF INTERVAL 1 DAY AS c
       |    UNION ALL
       |    SELECT key, true AS is_delete, region, eventtime, value, status, updated_ts, seq
       |    FROM STREAM bronze.d_deletes $OptionsA WATERMARK eventtime DELAY OF INTERVAL 1 DAY AS d
       |  ) u
       |  GROUP BY key, is_delete, region, window(eventtime, '1 day')
       |) g""".stripMargin

  private val DOracle =
    """SELECT key, is_delete, region, w.`start` AS window_start, w.`end` AS window_end,
      |  latest.value AS value, latest.status AS status
      |FROM (
      |  SELECT key, is_delete, region, window(eventtime, '1 day') AS w,
      |    max_by(struct(value, status), struct(updated_ts, seq)) AS latest
      |  FROM ledger.d GROUP BY key, is_delete, region, window(eventtime, '1 day')
      |) g""".stripMargin

  /** An append-mode window is final once the watermark passes its end: every window ending by the start of cycle
    * `c - 2`'s day must be there, none starting on or after cycle `c - 1`'s day may be, and each row must be right.
    */
  private def windows(spark: SparkSession, cycle: Int, name: String): Int =
    try {
      val columns = "key, is_delete, region, window_start, window_end, value, status"
      val actual  = spark.sql(s"SELECT $columns FROM $name")
      val full    = spark.sql(DOracle)
      val due     = full.where(s"window_end <= TIMESTAMP'${date(cycle - 2)} 00:00:00'")
      val extra   = actual.exceptAll(full).count()
      val missing = due.exceptAll(actual).count()
      val early   = actual.where(s"window_start >= TIMESTAMP'${date(cycle - 1)} 00:00:00'").count()
      val verdict = if (extra == 0L && missing == 0L && early == 0L) "PASS" else "FAIL"
      println(s"LH_STREAM $name cycle=$cycle $verdict missing=$missing extra=$extra early=$early rows=${actual.count()}")
      if (verdict == "PASS") 0 else 3
    } catch {
      case NonFatal(error) =>
        println(s"LH_STREAM $name cycle=$cycle ERROR oracle ${LhSession.describe(error).take(500)}")
        1
    }

  private val Streams: Seq[Stream] = Seq(
    Stream(
      "raw.st_a",
      _ =>
        create("raw.st_a", "event_year_month, event_date, region") +
          s"SELECT id, eventtime, region, value, event_year_month, event_date FROM STREAM bronze.a_src $OptionsA AS s",
      (s, c) => bag("SELECT id, eventtime, region, value, event_year_month, event_date FROM ledger.a")(s, c, "raw.st_a")
    )
  ) ++ (1 to 3).map { i =>
    Stream(
      s"raw.st_b$i",
      _ =>
        create(s"raw.st_b$i", "event_date") +
          s"SELECT id, machine, observed_at, event_date FROM STREAM bronze.b${i}_src $OptionsB AS s",
      (s, c) => bag(s"SELECT id, machine, observed_at, event_date FROM ledger.b$i")(s, c, s"raw.st_b$i")
    )
  } ++ Seq(
    Stream(
      "raw.st_c",
      _ =>
        create("raw.st_c", "event_date") + (1 to 3)
          .map(i => s"SELECT 'c$i' AS src, id, metric, val, ts, event_date FROM STREAM bronze.c$i $OptionsA AS s$i")
          .mkString(" UNION ALL "),
      (s, c) => bag("SELECT src, id, metric, val, ts, event_date FROM ledger.c")(s, c, "raw.st_c")
    ),
    Stream("raw.st_d", _ => create("raw.st_d", "event_year_month, event_date, region") + DQuery, windows(_, _, "raw.st_d")),
    Stream(
      "raw.st_e",
      _ =>
        create("raw.st_e", "event_date") +
          s"SELECT s.id, s.k, s.ts, s.event_date, l.n, l.v FROM STREAM bronze.e_src $OptionsA AS s " +
          "LEFT JOIN (SELECT k, COUNT(*) AS n, MAX(v) AS v FROM bronze.e_lookup GROUP BY k) AS l ON s.k = l.k",
      (s, c) => bag("SELECT id, k, ts, event_date, n, v FROM ledger.e")(s, c, "raw.st_e")
    ),
    Stream(
      "raw.st_f",
      _ =>
        create("raw.st_f", "event_date") + (1 to 3)
          .map(i => s"SELECT 'b$i' AS src, id, machine, observed_at, event_date FROM STREAM raw.st_b$i $OptionsB AS x$i")
          .mkString(" UNION ALL "),
      (s, c) =>
        bag(
          (1 to 3).map(i => s"SELECT 'b$i' AS src, id, machine, observed_at, event_date FROM ledger.b$i").mkString(" UNION ALL ")
        )(s, c, "raw.st_f")
    ),
    Stream(
      "raw.st_feed",
      c => create("raw.st_feed", "event_date", ", 'onQueryChange' = 'rebuild'") + s"SELECT ${feed(c)} FROM STREAM bronze.feed $OptionsA AS s",
      (s, c) => bag(s"SELECT ${feed(c)} FROM ledger.feed")(s, c, "raw.st_feed")
    )
  )

  private val Views = Seq(
    View("raw.mv_a", "SELECT event_date, region, COUNT(*) AS n, SUM(value) AS total FROM raw.st_a GROUP BY event_date, region"),
    View("raw.mv_d", "SELECT key, region, COUNT(*) AS windows, MAX(window_end) AS last_window FROM raw.st_d GROUP BY key, region"),
    View("raw.mv_e", "SELECT k, COUNT(*) AS n, MAX(v) AS v FROM raw.st_e GROUP BY k"),
    View("raw.mv_f", "SELECT src, event_date, COUNT(*) AS n FROM raw.st_f GROUP BY src, event_date")
  )

  // Production's dataops chain (shapes G and H) in lakehouse lh_dataops: a text inbox archived after each batch, the
  // events parsed from it, their datasets exploded from two reads of the events, and the datasets' columns.
  private def eventColumns(variant: String): String = {
    val base =
      "get_json_object(body, '$.id') AS event_id, to_timestamp(get_json_object(body, '$.eventTime')) AS event_time, " +
        "from_json(get_json_object(body, '$.inputs'), 'array<string>') AS inputs, " +
        "from_json(get_json_object(body, '$.outputs'), 'array<string>') AS outputs, event_year_month"
    if (variant == "semantic" || variant == "rebuild") s"$base, size(from_json(get_json_object(body, '$$.inputs'), 'array<string>')) AS n_inputs"
    else base
  }

  private def dataopsStreams(root: String, variant: String): Seq[Stream] = {
    val inbox   = s"file:$root/lh_dataops/Files/inbox"
    val archive = s"file:$root/lh_dataops/Files/inbox_archive"
    val event   = eventColumns(variant)
    val change  = if (variant == "rebuild") ", 'onQueryChange' = 'rebuild'" else if (variant == "semantic") ", 'onQueryChange' = 'fail'" else ""
    val eventSql =
      if (variant == "whitespace")
        create("dops.st_event", "event_year_month") + "\n  /* parsed events */\n  SELECT  " + event.replace(", ", ",\n    ") +
          "\n  FROM   STREAM dops.st_g AS g"
      else create("dops.st_event", "event_year_month", change) + s"SELECT $event FROM STREAM dops.st_g AS g"
    val lines = "SELECT line AS body, date_format(to_timestamp(get_json_object(line, '$.eventTime')), 'yyyyMM') AS event_year_month FROM ledger.g"
    val events = s"SELECT ${eventColumns(variant)} FROM ($lines)"
    // `variant=f5`: a UNION ALL of two text inboxes, the second never written, so its offset slot stays absent.
    val union = Seq("inbox_u1", "inbox_u2").map { d =>
      "SELECT value AS body, date_format(to_timestamp(get_json_object(value, '$.eventTime')), 'yyyyMM') " +
        s"AS event_year_month FROM STREAM(text.`file:$root/lh_dataops/Files/$d`) WITH ('pathGlobFilter' = '*.json')"
    }
    val unionLines =
      "SELECT line AS body, date_format(to_timestamp(get_json_object(line, '$.eventTime')), 'yyyyMM') " +
        "AS event_year_month FROM ledger.u"
    val f5 =
      if (variant != "f5") Nil
      else
        Seq(
          Stream(
            "dops.st_u",
            _ => create("dops.st_u", "event_year_month") + union.mkString(" UNION ALL "),
            (s, c) => bag(unionLines)(s, c, "dops.st_u")
          )
        )
    f5 ++ Seq(
      Stream(
        "dops.st_g",
        _ =>
          create("dops.st_g", "event_year_month") +
            "SELECT value AS body, date_format(to_timestamp(get_json_object(value, '$.eventTime')), 'yyyyMM') AS event_year_month " +
            s"FROM STREAM(text.`$inbox`) WITH ('pathGlobFilter' = '*.json', 'cleanSource' = 'archive', 'sourceArchiveDir' = '$archive')",
        (s, c) => bag(lines)(s, c, "dops.st_g")
      ),
      Stream("dops.st_event", _ => eventSql, (s, c) => bag(events)(s, c, "dops.st_event")),
      Stream(
        "dops.st_dataset",
        _ =>
          create("dops.st_dataset", "event_year_month") +
            "SELECT event_id, explode(inputs) AS dataset, 'input' AS role, event_year_month FROM STREAM dops.st_event AS a " +
            "UNION ALL SELECT event_id, explode(outputs) AS dataset, 'output' AS role, event_year_month FROM STREAM dops.st_event AS b",
        (s, c) =>
          bag(
            s"SELECT event_id, explode(inputs) AS dataset, 'input' AS role, event_year_month FROM ($events) " +
              s"UNION ALL SELECT event_id, explode(outputs) AS dataset, 'output' AS role, event_year_month FROM ($events)"
          )(s, c, "dops.st_dataset")
      ),
      Stream(
        "dops.st_dataset_column",
        _ =>
          create("dops.st_dataset_column", "event_year_month") +
            "SELECT event_id, dataset, concat(dataset, '.', role) AS column_name, event_year_month FROM STREAM dops.st_dataset AS d",
        (s, c) =>
          bag(
            s"SELECT event_id, dataset, concat(dataset, '.', role) AS column_name, event_year_month FROM (" +
              s"SELECT event_id, explode(inputs) AS dataset, 'input' AS role, event_year_month FROM ($events) " +
              s"UNION ALL SELECT event_id, explode(outputs) AS dataset, 'output' AS role, event_year_month FROM ($events))"
          )(s, c, "dops.st_dataset_column")
      )
    )
  }

  private val DataopsViews = Seq(
    View("dops.mv_dataset", "SELECT dataset, role, COUNT(*) AS n FROM dops.st_dataset GROUP BY dataset, role")
  )

  def main(args: Array[String]): Unit = {
    val a       = LhArgs.parse(args)
    val phase   = a("phase")
    val cycle   = a.get("cycle").map(_.toInt).getOrElse(0)
    val openivm = phase == "run"
    val lake    = a.root.resolve("lh_raw").toAbsolutePath.toString
    val local   = a.root.resolve("local-state")
    if (openivm) LhSession.wipe(local.toFile)
    // Production's Delta defaults hold for every phase; its streaming and shuffle settings only for the runs, as the
    // product's maintenance is a separate job.
    val delta = Map(
      "spark.databricks.delta.schema.autoMerge.enabled"                        -> "true",
      "spark.databricks.delta.properties.defaults.enableDeletionVectors"       -> "false",
      "spark.databricks.delta.properties.defaults.logRetentionDuration"        -> "interval 30 days",
      "spark.databricks.delta.properties.defaults.deletedFileRetentionDuration" -> "interval 7 days"
    )
    val production = if (!openivm) Map.empty[String, String] else Map(
      "spark.sql.streaming.stateStore.providerClass" ->
        "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider",
      "spark.sql.streaming.stateStore.rocksdb.compactOnCommit"                 -> "true",
      "spark.sql.streaming.stateStore.minDeltasForSnapshot"                    -> "2",
      "spark.sql.streaming.stateStore.maintenanceInterval"                     -> "30s",
      "spark.sql.streaming.minBatchesToRetain"                                 -> a.get("retain").getOrElse("25"),
      "spark.sql.streaming.maxBatchesToRetainInMemory"                         -> "0",
      "spark.sql.shuffle.partitions"                                           -> a.get("partitions").getOrElse("500")
    )
    val app  = a.get("app").getOrElse("raw")
    val keys = a.get("keys").getOrElse("explicit")
    val engine =
      if (!openivm) Map.empty[String, String]
      else
        Map(
          "spark.openivm.enabled"                            -> "true",
          "spark.openivm.changeFeed.mode"                    -> "cdf",
          "spark.openivm.statePath"                          -> local.toString,
          "spark.openivm.stateSync.async.enabled"            -> a.get("async").getOrElse("false"),
          "spark.openivm.streaming.firstProgressTimeout"     -> "6h",
          "spark.openivm.streaming.lifecycleAdmissionTimeout" -> "5m"
        ) ++ (if (app == "raw" || keys != "derived") Map("spark.sql.warehouse.dir" -> s"file:$lake/Files/_ivm-warehouse")
              else Map.empty[String, String]) ++ (keys match {
          case "derived" => Map.empty[String, String]
          case "stale"   => Map("spark.openivm.stateSync.uri" -> s"file:$lake/Files/_openivm-state-sync")
          case _ =>
            Map(
              "spark.openivm.stateSync.uri"                   -> s"file:$lake/Files/_openivm-state-sync",
              "spark.openivm.streaming.checkpointArchive.uri" -> s"file:$lake/Files/_openivm-archive",
              "spark.openivm.managedTablesRoot"               -> s"file:$lake/Tables",
              "spark.openivm.telemetry.oneLakeDir"            -> s"file:$lake/Files/_openivm-telemetry"
            )
        }) ++ a.values.collect { case (k, v) if k.startsWith("conf.") => k.stripPrefix("conf.") -> v }
    val root  = a.root.toAbsolutePath.toString
    val spark = LhSession.build(a.root, s"lh-prodstream-$phase", openivm, delta ++ production ++ engine)
    var exit  = 0
    try phase match {
      case "seed" =>
        seed(spark, lake, a.root.resolve("oracle").toAbsolutePath.toString, root)
        tables(a.get("f1")).foreach(shortLog(spark, _))
      case "ingest" => if (cycle > 1) maintain(spark); ingest(spark, cycle, root)
      case "run" =>
        val only = a.get("only").map(_.split('+').toSet)
        val (streams, views) =
          if (app == "dataops") (dataopsStreams(root, a.get("variant").getOrElse("")), DataopsViews) else (Streams, Views)
        exit = run(
          spark,
          s"$root/${if (app == "dataops") "lh_dataops" else "lh_raw"}",
          cycle,
          streams.filter(s => only.forall(_.contains(s.name))),
          if (a.get("views").contains("off")) Nil else views,
          pairs(a.get("fault"))
        )
      case "tamper" => pairs(a.get("tamper")).foreach { case (table, kind) => tamper(spark, table, kind) }
      case "bump"   => tables(a.get("bump")).foreach(bump(spark, _, cycle))
      case "expire" =>
        tables(a.get("expire")).foreach(expire(spark, _, cycle, a.get("stream"), a.get("past").contains("true")))
      case other    => throw new IllegalArgumentException(s"unknown phase $other")
    } catch {
      case error: Throwable =>
        println(s"LH_STREAM all $phase cycle=$cycle ERROR ${LhSession.describe(error).take(700)}")
        exit = 1
    } finally spark.stop()
    sys.exit(exit)
  }

  /** `kind@table` pairs joined by `+`, as table -> kind. */
  private def pairs(spec: Option[String]): Map[String, String] =
    spec.toSeq.flatMap(_.split('+')).filter(_.contains('@')).map(s => s.substring(s.indexOf('@') + 1) -> s.take(s.indexOf('@'))).toMap

  /** The stream's live manifest: whether it records a read signature (JAR-29 adds one on its first start), and the
    * definition fingerprint, which an upgrade must keep.
    */
  private def manifest(spark: SparkSession, table: String): String =
    try {
      val file = new java.io.File(location(spark, table), "_openivm-checkpoint/_openivm/definition-v1.json")
      if (!file.exists()) "manifest=none"
      else {
        val node      = new com.fasterxml.jackson.databind.ObjectMapper().readTree(file)
        val signature = !node.path("readSignature").isMissingNode || !node.path("definition").path("readSignature").isMissingNode
        s"manifest=readSignature:$signature fp=${node.path("definition").path("fingerprint").asText("?").take(12)}"
      }
    } catch { case NonFatal(error) => s"manifest=error:${error.getClass.getSimpleName}" }

  /** A stateful stream's Spark state store: partitions, versions kept per partition, newest version and bytes. */
  private def stateInventory(spark: SparkSession, table: String): Option[String] = {
    def files(d: java.io.File): Seq[java.io.File] =
      Option(d.listFiles()).toSeq.flatten.flatMap(f => if (f.isDirectory) files(f) else Seq(f))
    val parts = Option(new java.io.File(location(spark, table), "_openivm-checkpoint/state/0").listFiles()).toSeq.flatten
      .filter(_.isDirectory)
    if (parts.isEmpty) None
    else {
      val Zip      = "^(\\d+)(_.*)?\\.zip$".r
      val versions = parts.map(p => Option(p.listFiles()).toSeq.flatten.map(_.getName).collect { case Zip(v, _) => v.toLong })
      val counts   = versions.map(_.size)
      val bytes    = parts.flatMap(files).map(_.length).sum
      Some(
        s"state partitions=${parts.size} versions=${counts.min}-${counts.max} " +
          s"newest=${versions.flatten.foldLeft(0L)(math.max)} bytes=$bytes"
      )
    }
  }

  private def location(spark: SparkSession, table: String): java.io.File = {
    val parts = table.split('.')
    val meta  = spark.sessionState.catalog.getTableMetadata(TableIdentifier(parts(1), Some(parts(0))))
    new java.io.File(meta.location)
  }

  /** Where a fault stops a batch: `commits` after the sink commit and before the checkpoint records it; `sink` after
    * the offsets and before the sink commit.
    */
  private def faulted(spark: SparkSession, table: String, kind: String): java.io.File = kind match {
    case "commits" => new java.io.File(location(spark, table), "_openivm-checkpoint/commits")
    case "sink"    => new java.io.File(location(spark, table), "_delta_log")
    case other     => throw new IllegalArgumentException(s"unknown fault $other")
  }

  private def tables(spec: Option[String]): Seq[String] = spec.toSeq.flatMap(_.split('+')).filter(_.nonEmpty)

  /** A source whose log can expire: a checkpoint at every version and a 7-day log retention (Delta's floor here is
    * the 7-day deleted-file retention).
    */
  private def shortLog(spark: SparkSession, table: String): Unit = {
    spark
      .sql(
        s"ALTER TABLE $table SET TBLPROPERTIES ('delta.checkpointInterval' = '1', " +
          "'delta.logRetentionDuration' = 'interval 7 days')"
      )
      .collect()
    println(s"LH_STREAM $table SHORTLOG version=${logVersions(spark, table).lastOption.getOrElse(-1L)}")
  }

  /** A metadata-only commit, so a stream's next batch spans more than one version of `table`. */
  private def bump(spark: SparkSession, table: String, cycle: Int): Unit = {
    spark.sql(s"ALTER TABLE $table SET TBLPROPERTIES ('openivm.lh.bump' = '$cycle')").collect()
    println(s"LH_STREAM $table BUMP version=${logVersions(spark, table).lastOption.getOrElse(-1L)}")
  }

  /** Ages every log file of `table` below its newest version past the log retention, then commits once: Delta
    * checkpoints and cleans its log, so the earliest retained version becomes that newest one. With `stream`, prints
    * that stream's last committed batch's source offsets to compare its replay start with the earliest version.
    */
  private def expire(spark: SparkSession, table: String, cycle: Int, stream: Option[String], past: Boolean): Unit = {
    val log = new java.io.File(location(spark, table), "_delta_log")
    // `past=true` also ages the version a stream last read, as for a stream still at its snapshot batch.
    if (past) spark.sql(s"ALTER TABLE $table SET TBLPROPERTIES ('openivm.lh.past' = '$cycle')").collect()
    val newest   = logVersions(spark, table).last
    val aged     = System.currentTimeMillis() - 10L * 24L * 3600L * 1000L
    val Numbered = "^(\\d{20})\\..*".r
    val touched = Option(log.listFiles()).toSeq.flatten.count { file =>
      file.getName match {
        case Numbered(version) if version.toLong < newest => file.setLastModified(aged)
        case _                                            => false
      }
    }
    spark.sql(s"ALTER TABLE $table SET TBLPROPERTIES ('openivm.lh.expire' = '$cycle')").collect()
    val left = logVersions(spark, table)
    println(
      s"LH_STREAM $table EXPIRE aged=$touched newest=$newest earliest=${left.headOption.getOrElse(-1L)} " +
        s"latest=${left.lastOption.getOrElse(-1L)}"
    )
    stream.foreach(s => println(s"LH_STREAM $s REPLAY ${replayRange(spark, s)}"))
  }

  private def logVersions(spark: SparkSession, table: String): Seq[Long] =
    Option(new java.io.File(location(spark, table), "_delta_log").listFiles()).toSeq.flatten
      .map(_.getName)
      .filter(_.matches("\\d{20}\\.json"))
      .map(_.take(20).toLong)
      .sorted

  /** A stream's last committed batch: the source offsets it started from (the previous batch's) and ended at. */
  private def replayRange(spark: SparkSession, stream: String): String = {
    val checkpoint = new java.io.File(location(spark, stream), "_openivm-checkpoint")
    val commits = Option(new java.io.File(checkpoint, "commits").listFiles()).toSeq.flatten
      .map(_.getName)
      .filter(_.matches("\\d+"))
      .map(_.toLong)
      .sorted
    def sources(batch: Long): String = {
      val file = scala.io.Source.fromFile(new java.io.File(checkpoint, s"offsets/$batch"), "UTF-8")
      try file.getLines().drop(2).mkString(" ")
      finally file.close()
    }
    commits.lastOption.fold("no committed batch") { n =>
      s"batch=$n start=${if (n > 0) sources(n - 1) else "snapshot"} end=${sources(n)}"
    }
  }

  /** Disagreements a legacy proof must refuse: the target's newest commit removed (`txnlow`), the checkpoint's query
    * ID replaced (`appid`), or the checkpoint's commit before its newest removed (`nocommit`).
    */
  private def tamper(spark: SparkSession, table: String, kind: String): Unit = {
    val dir        = location(spark, table)
    val checkpoint = new java.io.File(dir, "_openivm-checkpoint")
    def numbered(d: java.io.File): Seq[Long] =
      Option(d.listFiles()).toSeq.flatten.map(_.getName).filter(_.matches("\\d+")).map(_.toLong).sorted
    val done = kind match {
      case "txnlow" =>
        val log    = new java.io.File(dir, "_delta_log")
        val newest = Option(log.listFiles()).toSeq.flatten.map(_.getName).filter(_.matches("\\d{20}\\.json")).max
        val v      = newest.take(20).toLong
        if (v % 10 == 0) s"skipped: version $v has a Delta checkpoint"
        else {
          Seq(newest, f"$v%020d.crc").foreach(n => new java.io.File(log, n).delete())
          s"removed Delta version $v"
        }
      case "appid" =>
        val meta = new java.io.File(checkpoint, "metadata")
        java.nio.file.Files.write(meta.toPath, s"""{"id":"${java.util.UUID.randomUUID()}"}""".getBytes("UTF-8"))
        "replaced the checkpoint's query id"
      case "nocommit" =>
        val commits = numbered(new java.io.File(checkpoint, "commits"))
        if (commits.size < 2) "skipped: fewer than two commits"
        else {
          new java.io.File(checkpoint, s"commits/${commits.init.last}").delete()
          s"removed commit ${commits.init.last} of ${commits.last}"
        }
      case other => throw new IllegalArgumentException(s"unknown tamper $other")
    }
    println(s"LH_STREAM $table TAMPER $kind $done")
  }

  private def run(
      spark: SparkSession,
      lake: String,
      cycle: Int,
      streams: Seq[Stream],
      views: Seq[View],
      faults: Map[String, String]
  ): Int = {
    var exit     = 0
    val listener = new LhStreamProbe.Terminations
    spark.streams.addListener(listener)
    try streams.foreach { stream =>
      val started = System.nanoTime()
      val fault   = faults.get(stream.name).map(kind => kind -> faulted(spark, stream.name, kind))
      var ids     = Option.empty[(String, String)]
      fault.foreach { case (_, dir) => dir.setWritable(false, false) }
      try {
        if (cycle == RedeclareAt && stream.name == "raw.st_feed") {
          spark.sql("DROP STREAMING TABLE IF EXISTS raw.st_feed").collect()
          println(s"LH_STREAM raw.st_feed cycle=$cycle DROPPED")
        }
        val row     = spark.sql(stream.declaration(cycle)).collect().head
        val runId   = row.getAs[String]("run_id")
        val failure = listener.await(row.getAs[String]("query_id"), runId, 30L * 60L * 1000L)
        ids = Some(row.getAs[String]("query_id") -> runId)
        val state   = LhStreamProbe.shown(spark, stream.name, runId)
        if (fault.nonEmpty)
          println(
            s"LH_STREAM ${stream.name} cycle=$cycle FAULTED ${fault.get._1} status=$state " +
              s"terminated=${failure.map(_.take(300)).getOrElse("ok")}"
          )
        else if (failure.nonEmpty || !state.matches("(stopped|completed)/active=false/failure=none")) {
          println(
            s"LH_STREAM ${stream.name} cycle=$cycle UNCLEAN status=$state " +
              s"terminated=${failure.map(_.take(400)).getOrElse("ok")}"
          )
          exit = 1
        }
      } catch {
        case NonFatal(error) =>
          println(s"LH_STREAM ${stream.name} cycle=$cycle ERROR ${LhSession.describe(error).take(700)}")
          exit = 1
      } finally fault.foreach { case (_, dir) => dir.setWritable(true, false) }
      if (fault.isEmpty) exit = math.max(exit, stream.check(spark, cycle))
      println(
        s"LH_STREAM ${stream.name} cycle=$cycle seconds=${(System.nanoTime() - started) / 1000000000L} " +
          manifest(spark, stream.name)
      )
      stateInventory(spark, stream.name).foreach { inventory =>
        val rows = ids.flatMap { case (q, r) => listener.stateRows(q, r) }.map(_.toString).getOrElse("?")
        println(s"LH_STREAM ${stream.name} cycle=$cycle $inventory rows=$rows")
      }
    } finally spark.streams.removeListener(listener)
    views.foreach { view =>
      try {
        spark
          .sql(s"CREATE MATERIALIZED VIEW IF NOT EXISTS ${view.name} REFRESH POLICY INCREMENTAL STRICT AS ${view.query}")
          .collect()
        spark.sql(s"REFRESH MATERIALIZED VIEW ${view.name}").collect()
      } catch {
        case NonFatal(error) =>
          println(s"LH_STREAM ${view.name} cycle=$cycle ERROR ${LhSession.describe(error).take(700)}")
          exit = 1
      }
      exit = math.max(exit, LhStreamProbe.compare(spark, view.name, view.query, view.name, cycle))
    }
    val home = new java.io.File(lake).getParent
    Seq("lh_raw", "lh_dataops").foreach { lh =>
      val archived = LhStreamProbe.archivesUnder(spark, s"$home/$lh/Files/_openivm-archive").mkString(",")
      println(s"LH_STREAM $lh cycle=$cycle archive=$archived ${tree(spark, s"$home/$lh/Files/_openivm-state-sync")}")
    }
    exit
  }

  /** The state tree's published generations: how many, and the newest. */
  private def tree(spark: SparkSession, root: String): String = {
    val glob  = new HPath(s"file:$root/.openivm-state-sync/commits/*.commit")
    val fs    = glob.getFileSystem(spark.sessionState.newHadoopConf())
    val names = Option(fs.globStatus(glob)).map(_.toSeq).getOrElse(Seq.empty).map(_.getPath.getName).sorted
    s"generations=${names.size} newest=${names.lastOption.getOrElse("none")}"
  }

  private def seed(spark: SparkSession, lake: String, oracle: String, root: String): Unit = {
    def sql(text: String): Unit = { spark.sql(text).collect(); () }
    sql(s"CREATE DATABASE IF NOT EXISTS dops LOCATION 'file:$root/lh_dataops/Tables/dbo'")
    Seq("inbox", "inbox_archive", "inbox_u1", "inbox_u2").foreach(d => new java.io.File(s"$root/lh_dataops/Files/$d").mkdirs())
    sql(s"CREATE DATABASE IF NOT EXISTS bronze LOCATION 'file:$lake/Tables/bronze'")
    sql(s"CREATE DATABASE IF NOT EXISTS raw LOCATION 'file:$lake/Tables/dbo'")
    sql(s"CREATE DATABASE IF NOT EXISTS ledger LOCATION 'file:$oracle'")
    val a = "id BIGINT, eventtime TIMESTAMP, region STRING, value DOUBLE, event_year_month STRING, event_date DATE"
    sql(s"CREATE TABLE bronze.a_src ($a) USING DELTA PARTITIONED BY (event_date)")
    sql(s"CREATE TABLE ledger.a ($a) USING DELTA")
    val b = "id BIGINT, machine STRING, observed_at TIMESTAMP, event_date DATE"
    (1 to 3).foreach { i =>
      sql(s"CREATE TABLE bronze.b${i}_src ($b) USING DELTA PARTITIONED BY (event_date)")
      sql(s"CREATE TABLE ledger.b$i ($b) USING DELTA")
    }
    val c = "id BIGINT, metric STRING, val DOUBLE, ts TIMESTAMP, event_date DATE"
    (1 to 3).foreach(i => sql(s"CREATE TABLE bronze.c$i ($c) USING DELTA PARTITIONED BY (event_date)"))
    sql(s"CREATE TABLE ledger.c (src STRING, $c) USING DELTA")
    val d = "key STRING, region STRING, eventtime TIMESTAMP, updated_ts TIMESTAMP, seq INT, value STRING, status STRING"
    Seq("bronze.d_changes", "bronze.d_deletes").foreach(t => sql(s"CREATE TABLE $t ($d) USING DELTA"))
    sql(s"CREATE TABLE ledger.d (is_delete BOOLEAN, $d) USING DELTA")
    sql("CREATE TABLE bronze.e_src (id BIGINT, k STRING, ts TIMESTAMP, event_date DATE) USING DELTA PARTITIONED BY (event_date)")
    sql("CREATE TABLE bronze.e_lookup (k STRING, v INT) USING DELTA")
    sql("INSERT INTO bronze.e_lookup VALUES ('k0', 1), ('k1', 2), ('k1', 3), ('k2', 4)")
    sql("CREATE TABLE ledger.e (id BIGINT, k STRING, ts TIMESTAMP, event_date DATE, n BIGINT, v INT) USING DELTA")
    sql("CREATE TABLE bronze.feed (id BIGINT, v INT, event_date DATE) USING DELTA PARTITIONED BY (event_date)")
    sql("CREATE TABLE ledger.feed (id BIGINT, v INT, event_date DATE) USING DELTA")
    sql("CREATE TABLE ledger.g (line STRING) USING DELTA")
    sql("CREATE TABLE ledger.u (line STRING) USING DELTA")
  }

  /** Cycle `c`'s appends (every source, so both watermarks advance), the lookup's changes, the ledgers, and every
    * seventh cycle a partition-aligned retention delete the streams ignore.
    */
  private def ingest(spark: SparkSession, c: Int, root: String): Unit = {
    def sql(text: String): Unit = { spark.sql(text).collect(); () }
    def both(source: String, ledger: String, rows: Seq[String]): Unit =
      Seq(source, ledger).foreach(t => sql(s"INSERT INTO $t VALUES ${rows.mkString(", ")}"))
    val rng = new Random(5000L + c)
    val at  = day(c)
    val dt  = s"DATE'${date(c)}'"
    val ym  = date(c).toString.take(7).replace("-", "")
    both("bronze.a_src", "ledger.a", (0 until 20).map { i =>
      s"(${c * 1000L + i}, ${ts(at, i)}, 'r${i % 3}', ${rng.nextInt(1000) / 10.0}, '$ym', $dt)"
    })
    (1 to 3).foreach { b =>
      both(s"bronze.b${b}_src", s"ledger.b$b", (0 until 10).map(i => s"(${c * 1000L + i}, 'm${rng.nextInt(7)}', ${ts(at, i)}, $dt)"))
    }
    (1 to 3).foreach { n =>
      val rows = (0 until 8).map(i => s"(${c * 1000L + i}, 'q${rng.nextInt(4)}', ${rng.nextInt(100)}.5, ${ts(at, i)}, $dt)")
      sql(s"INSERT INTO bronze.c$n VALUES ${rows.mkString(", ")}")
      sql(s"INSERT INTO ledger.c VALUES ${rows.map(r => s"('c$n', ${r.drop(1)}").mkString(", ")}")
    }
    def d(i: Int, tag: String): String =
      s"('k${rng.nextInt(5)}', 'r${i % 2}', ${ts(at, i)}, ${ts(at.plusSeconds(17), i)}, $i, '$tag$c-$i', 's${rng.nextInt(3)}')"
    val changes = (0 until 6).map(d(_, "v"))
    val deletes = (0 until 3).map(d(_, "x"))
    sql(s"INSERT INTO bronze.d_changes VALUES ${changes.mkString(", ")}")
    sql(s"INSERT INTO bronze.d_deletes VALUES ${deletes.mkString(", ")}")
    sql(s"INSERT INTO ledger.d VALUES ${(changes.map("(false, " + _.drop(1)) ++ deletes.map("(true, " + _.drop(1))).mkString(", ")}")
    sql(s"INSERT INTO bronze.e_lookup VALUES ('k$c', ${rng.nextInt(50)})")
    if (c % 2 == 0) sql(s"UPDATE bronze.e_lookup SET v = v + 100 WHERE k = 'k${rng.nextInt(c)}'")
    if (c % 3 == 0) sql(s"DELETE FROM bronze.e_lookup WHERE k = 'k${rng.nextInt(c)}'")
    sql(s"INSERT INTO bronze.e_src VALUES ${(0 until 10).map(i => s"(${c * 1000L + i}, 'k${rng.nextInt(c + 3)}', ${ts(at, i)}, $dt)").mkString(", ")}")
    sql(
      "INSERT INTO ledger.e SELECT s.id, s.k, s.ts, s.event_date, l.n, l.v FROM bronze.e_src s " +
        "LEFT JOIN (SELECT k, COUNT(*) AS n, MAX(v) AS v FROM bronze.e_lookup GROUP BY k) l ON s.k = l.k " +
        s"WHERE s.id >= ${c * 1000L} AND s.id < ${c * 1000L + 1000}"
    )
    both("bronze.feed", "ledger.feed", (0 until 8).map(i => s"(${c * 1000L + i}, ${rng.nextInt(100)}, $dt)"))
    // The dataops inbox: two files of OpenLineage-like events per cycle, each line once in the ledger.
    (0 until 2).foreach { k =>
      val lines = (0 until 5).map { i =>
        val ins = Seq.fill(2)("\"ds" + rng.nextInt(9) + "\"").mkString(",")
        s"""{"id":"e${c}_${k}_$i","eventTime":"${at.plusSeconds(i * 61L)}","inputs":[$ins],"outputs":["ds${rng.nextInt(9)}"]}"""
      }
      java.nio.file.Files.write(java.nio.file.Paths.get(s"$root/lh_dataops/Files/inbox/c$c-$k.json"), lines.mkString("\n").getBytes("UTF-8"))
      sql(s"INSERT INTO ledger.g VALUES ${lines.map(l => s"('$l')").mkString(", ")}")
    }
    // Trees seeded before `variant=f5` existed have no union inbox.
    if (new java.io.File(s"$root/lh_dataops/Files/inbox_u1").isDirectory) {
      val lines = (0 until 3).map(i => s"""{"id":"u${c}_$i","eventTime":"${at.plusSeconds(i * 61L)}"}""")
      val file  = java.nio.file.Paths.get(s"$root/lh_dataops/Files/inbox_u1/c$c.json")
      java.nio.file.Files.write(file, lines.mkString("\n").getBytes("UTF-8"))
      sql(s"INSERT INTO ledger.u VALUES ${lines.map(l => s"('$l')").mkString(", ")}")
    }
    if (c % 7 == 0) {
      val cutoff = s"DATE'${date(c - 6)}'"
      (Seq("bronze.a_src", "bronze.e_src", "bronze.feed") ++ (1 to 3).map(i => s"bronze.b${i}_src") ++
        (1 to 3).map(i => s"bronze.c$i")).foreach(t => sql(s"DELETE FROM $t WHERE event_date < $cutoff"))
    }
  }

  /** OPTIMIZE and VACUUM every stream, view and source, as the product's maintenance does between runs. */
  private def maintain(spark: SparkSession): Unit =
    Seq("raw", "dops", "bronze").foreach { db =>
      spark.catalog.listTables(db).collect().foreach { table =>
        def run(statement: String): Boolean = try { spark.sql(statement).collect(); true } catch { case NonFatal(_) => false }
        run(s"OPTIMIZE $db.${table.name}")
        if (!run(s"VACUUM $db.${table.name} LITE RETAIN 168 HOURS")) run(s"VACUUM $db.${table.name} RETAIN 168 HOURS")
      }
    }
}
