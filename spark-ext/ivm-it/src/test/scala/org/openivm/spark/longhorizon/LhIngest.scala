package org.openivm.spark.longhorizon

import java.nio.file.{Files, Path}
import java.sql.{Date, Timestamp}
import java.time.{LocalDate, ZoneOffset}

import scala.jdk.CollectionConverters._
import scala.util.Random

import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.sql.types._

/** Bronze ingestion and between-run maintenance for one simulated day, in a plain Delta application. */
object LhIngest {
  import LhModel.{Bronze, Project, Shadow}

  private val Services = (1 to 8).map(i => f"svc$i%02d")
  private val Areas    = (1 to 12).map(i => f"area$i%02d")
  private val Teams    = Seq("teamA", "teamB", "teamC", "teamD", "teamE")
  private val States   = Seq("New", "Active", "Resolved", "Closed")
  private val Regions  = Seq("eastus", "westus", "northeurope", "westeurope", "southeastasia", "japaneast")

  private val IcmSchema = StructType(
    Seq(
      StructField("incident_id", LongType, nullable = false),
      StructField("event_ts", TimestampType, nullable = false),
      StructField("event_date", DateType, nullable = false),
      StructField("severity", IntegerType, nullable = false),
      StructField("service", StringType, nullable = false),
      StructField("title", StringType, nullable = false),
      StructField("related_item", LongType, nullable = true)
    )
  )

  private val AdoSchema = StructType(
    Seq(
      StructField("id", LongType, nullable = false),
      StructField("rev", IntegerType, nullable = false),
      StructField("changed_ts", TimestampType, nullable = false),
      StructField("state", StringType, nullable = false),
      StructField("area", StringType, nullable = false),
      StructField("priority", IntegerType, nullable = false),
      StructField("created_date", DateType, nullable = false)
    )
  )

  private val Ev2Schema = StructType(
    Seq(
      StructField("rollout_id", StringType, nullable = false),
      StructField("region", StringType, nullable = false),
      StructField("status", StringType, nullable = false),
      StructField("updated_ts", TimestampType, nullable = false),
      StructField("seq", LongType, nullable = false)
    )
  )

  private val FeedSchema = StructType(
    Seq(
      StructField("k", LongType, nullable = false),
      StructField("v", LongType, nullable = false),
      StructField("logged_at", StringType, nullable = false),
      StructField("event_month", StringType, nullable = false)
    )
  )

  private val FeedText = java.time.format.DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss").withZone(ZoneOffset.UTC)

  // A staging feed's row as product feeds land it: a text timestamp and its month partition.
  private def feedRow(k: Long, v: Long, at: Timestamp): Row = {
    val text = FeedText.format(at.toInstant)
    Row(k, v, text, text.take(7).replace("-", ""))
  }

  def main(args: Array[String]): Unit = {
    val a = LhArgs.parse(args)
    val spark =
      LhSession.build(a.root, s"lh-ingest-${a.lane.name}-${a.cycle}", openivm = false, Map.empty)
    var exit = 0
    try run(spark, a)
    catch {
      case error: Throwable =>
        System.err.println(s"LH_INGEST_FAILED ${LhSession.describe(error)}")
        error.printStackTrace()
        exit = 1
    } finally spark.stop()
    sys.exit(exit)
  }

  private def ts(date: LocalDate, seconds: Int): Timestamp =
    Timestamp.from(date.atStartOfDay(ZoneOffset.UTC).toInstant.plusSeconds(seconds.toLong))

  private def frame(spark: SparkSession, rows: Seq[Row], schema: StructType): DataFrame =
    spark.createDataFrame(rows.asJava, schema)

  def run(spark: SparkSession, a: LhArgs): Unit = {
    val lane  = a.lane
    val cycle = a.cycle
    val today = LhModel.simDate(cycle)
    val day   = today.minusDays(1)
    val rng   = new Random(a.seed * 1000003L + cycle)
    def sql(text: String): Unit = { spark.sql(text).collect(); () }

    if (cycle == 0) {
      setUp(spark, lane, rng, today)
      return
    }
    maintain(spark, a, today)

    // ICM: an append-only incident log, with late arrivals and a P180D retention purge.
    val icm = (0 until 45).map { i =>
      val date = if (i < 40) day else today.minusDays(2L + rng.nextInt(9).toLong)
      val id   = 1000000L + cycle * 1000L + i
      Row(
        id,
        ts(date, rng.nextInt(86400)),
        Date.valueOf(date),
        1 + rng.nextInt(4),
        Services(rng.nextInt(Services.size)),
        s"inc-$id",
        if (rng.nextInt(5) == 0) java.lang.Long.valueOf(1L + rng.nextInt(300 + cycle * 15).toLong) else null
      )
    }
    appendRows(spark, lane, "icm_incidents", frame(spark, icm, IcmSchema))
    sql(s"DELETE FROM $Bronze.icm_incidents WHERE event_date < DATE'${today.minusDays(180)}'")

    // ADO: one keyed MERGE that updates existing work items and inserts new ones, plus revision history.
    val current = spark.table(s"$Bronze.ado_workitems").collect().toVector.sortBy(_.getLong(0))
    val updates = rng.shuffle(current).take(30).map { row =>
      val state = row.getString(3) match {
        case "New"      => "Active"
        case "Active"   => if (rng.nextBoolean()) "Resolved" else "Active"
        case "Resolved" => "Closed"
        case _          => if (rng.nextInt(10) == 0) "Active" else "Closed"
      }
      Row(
        row.getLong(0),
        row.getInt(1) + 1,
        ts(day, rng.nextInt(86400)),
        state,
        if (rng.nextInt(20) == 0) Areas(rng.nextInt(Areas.size)) else row.getString(4),
        if (rng.nextInt(10) == 0) 1 + rng.nextInt(4) else row.getInt(5),
        row.getDate(6)
      )
    }
    val inserted = (0 until 15).map { i =>
      Row(
        100000L + cycle * 100L + i,
        1,
        ts(day, rng.nextInt(86400)),
        "New",
        Areas(rng.nextInt(Areas.size)),
        1 + rng.nextInt(4),
        Date.valueOf(day)
      )
    }
    val merged = frame(spark, updates ++ inserted, AdoSchema)
    merged.createOrReplaceTempView("lh_ado_upd")
    sql(s"""MERGE INTO $Bronze.ado_workitems t USING lh_ado_upd s ON t.id = s.id
           |WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *""".stripMargin)
    appendRows(spark, lane, "ado_revisions", merged.drop("created_date"))
    if (cycle % 10 == 5) {
      val fresh = frame(
        spark,
        (0 until 5).map { i =>
          Row(
            200000L + cycle * 100L + i,
            1,
            ts(day, rng.nextInt(86400)),
            "New",
            Areas(rng.nextInt(Areas.size)),
            1 + rng.nextInt(4),
            Date.valueOf(day)
          )
        },
        AdoSchema
      )
      fresh.createOrReplaceTempView("lh_ado_new")
      sql(s"MERGE INTO $Bronze.ado_workitems t USING lh_ado_new s ON t.id = s.id WHEN NOT MATCHED THEN INSERT *")
      if (lane.skip) fresh.write.format("delta").mode("append").insertInto(s"$Shadow.ado_workitems")
      appendRows(spark, lane, "ado_revisions", fresh.drop("created_date"))
    }
    // C66: before the run's refresh, an open item's priority rises to a new maximum and falls back, and an item with
    // a new minimum is written and deleted again, two commits each. A skipping input skips the UPDATEs and the
    // DELETE, so its accepted rows keep the new item.
    val open = spark.table(s"$Bronze.ado_workitems").where("state <> 'Closed'").select("id", "priority").collect()
    if (open.nonEmpty) {
      val peak = open(rng.nextInt(open.length))
      sql(s"UPDATE $Bronze.ado_workitems SET priority = 9 WHERE id = ${peak.getLong(0)}")
      sql(s"UPDATE $Bronze.ado_workitems SET priority = ${peak.getInt(1)} WHERE id = ${peak.getLong(0)}")
    }
    val low = 300000L + cycle
    appendRows(
      spark,
      lane,
      "ado_workitems",
      frame(
        spark,
        Seq(Row(low, 1, ts(day, rng.nextInt(86400)), "New", Areas(rng.nextInt(Areas.size)), 0, Date.valueOf(day))),
        AdoSchema
      )
    )
    sql(s"DELETE FROM $Bronze.ado_workitems WHERE id = $low")
    sql(
      s"DELETE FROM $Bronze.ado_workitems WHERE state = 'Closed' AND created_date < DATE'${today.minusDays(183)}'"
    )
    sql(s"DELETE FROM $Bronze.ado_revisions WHERE changed_ts < TIMESTAMP'${today.minusDays(183)} 00:00:00'")

    // EV2: appended rollout events, with occasional ties on updated_ts broken by seq.
    val known = 50 + 5 * (cycle - 1)
    val ev2 = (0 until 15).map { i =>
      val rollout =
        if (i < 5) s"ro-$cycle-$i"
        else {
          val pick = rng.nextInt(known)
          if (pick < 50) s"ro-0-$pick" else s"ro-${1 + (pick - 50) / 5}-${(pick - 50) % 5}"
        }
      val status = if (i < 5) "Started" else Seq("Progress", "Succeeded", "Failed")(rng.nextInt(3))
      Row(rollout, Regions(rng.nextInt(Regions.size)), status, ts(day, 3600 * rng.nextInt(24)), cycle * 10000L + i)
    }
    appendRows(spark, lane, "ev2_events", frame(spark, ev2, Ev2Schema))

    // Staging feeds: text-stamped appends with late rows, a DELETE of one of the last run's rows and a month purge.
    Seq("feed_a" -> 0L, "feed_b" -> 1L).foreach { case (table, feed) =>
      val rows = (0 until 20).map { i =>
        val date = if (i < 17) day else today.minusDays(2L + rng.nextInt(6).toLong)
        feedRow(feed * 10000000L + 100000L + cycle * 100L + i, rng.nextInt(1000).toLong, ts(date, rng.nextInt(86400)))
      }
      appendRows(spark, lane, table, frame(spark, rows, FeedSchema))
    }
    sql(s"DELETE FROM $Bronze.feed_a WHERE k = ${100000L + (cycle - 1) * 100L + rng.nextInt(17)}")
    val purged = today.minusDays(180)
    sql(f"DELETE FROM $Bronze.feed_b WHERE event_month < '${purged.getYear}%04d${purged.getMonthValue}%02d'")

    // FedRAMP: a daily snapshot that overwrites the whole table; a definition change adds a column.
    writeFedramp(spark, lane, rng, day, addOwner = cycle == 100)

    // Seed: dbt reloads it in place, DELETE then INSERT.
    reloadSeed(spark, cycle)
  }

  private def appendRows(spark: SparkSession, lane: LhLane, table: String, rows: DataFrame): Unit = {
    rows.write.format("delta").mode("append").insertInto(s"$Bronze.$table")
    if (lane.skip) rows.write.format("delta").mode("append").insertInto(s"$Shadow.$table")
  }

  private def fedrampRows(spark: SparkSession, rng: Random, day: LocalDate, owner: Boolean): DataFrame = {
    val fields = Seq(
      StructField("snapshot_date", DateType, nullable = false),
      StructField("control_id", StringType, nullable = false),
      StructField("status", StringType, nullable = false),
      StructField("score", DecimalType(10, 2), nullable = false)
    ) ++ (if (owner) Seq(StructField("owner", StringType, nullable = true)) else Nil)
    val rows = (1 to 100).map { n =>
      val roll   = rng.nextInt(100)
      val status = if (roll < 90) "Pass" else if (roll < 97) "Fail" else "NA"
      val score  = new java.math.BigDecimal(rng.nextInt(100000)).movePointLeft(2)
      val base   = Seq[Any](Date.valueOf(day), f"AC-$n%03d", status, score)
      Row.fromSeq(if (owner) base :+ Teams(n % Teams.size) else base)
    }
    frame(spark, rows, StructType(fields))
  }

  private def writeFedramp(spark: SparkSession, lane: LhLane, rng: Random, day: LocalDate, addOwner: Boolean): Unit = {
    val hasOwner = spark.table(s"$Bronze.fedramp_controls").columns.contains("owner")
    val rows     = fedrampRows(spark, rng, day, hasOwner || addOwner)
    def overwrite(table: String): Unit = {
      val location = spark.sql(s"DESCRIBE DETAIL $table").head().getAs[String]("location")
      val writer   = rows.write.format("delta").mode("overwrite")
      (if (addOwner && !hasOwner) writer.option("overwriteSchema", "true") else writer).save(location)
    }
    overwrite(s"$Bronze.fedramp_controls")
    if (lane.skip) overwrite(s"$Shadow.fedramp_controls")
  }

  private def seedRows(cycle: Int): Seq[(String, String)] = {
    val mapping = scala.collection.mutable.LinkedHashMap(Areas.zipWithIndex.map { case (area, i) =>
      area -> Teams(i % Teams.size)
    }: _*)
    (1 to cycle).filter(_ % 15 == 7).foreach { k =>
      mapping(Areas((k / 15) % Areas.size)) = Teams((k / 15 + 1) % Teams.size)
    }
    mapping.toVector
  }

  private def reloadSeed(spark: SparkSession, cycle: Int): Unit = {
    spark.sql(s"DELETE FROM $Project.seed_area_team").collect()
    val values = seedRows(cycle).map { case (area, team) => s"('$area', '$team')" }.mkString(", ")
    spark.sql(s"INSERT INTO $Project.seed_area_team VALUES $values").collect()
    ()
  }

  private def setUp(spark: SparkSession, lane: LhLane, rng: Random, today: LocalDate): Unit = {
    def sql(text: String): Unit = { spark.sql(text).collect(); () }
    val props = "TBLPROPERTIES ('delta.enableChangeDataFeed'='true', 'delta.enableDeletionVectors'='true')"
    sql(s"CREATE DATABASE IF NOT EXISTS $Bronze")
    sql(s"CREATE DATABASE IF NOT EXISTS $Project")
    sql(s"""CREATE TABLE $Bronze.icm_incidents (incident_id BIGINT NOT NULL, event_ts TIMESTAMP NOT NULL,
           |event_date DATE NOT NULL, severity INT NOT NULL, service STRING NOT NULL, title STRING NOT NULL,
           |related_item BIGINT) USING DELTA PARTITIONED BY (event_date) $props""".stripMargin)
    sql(s"""CREATE TABLE $Bronze.ado_workitems (id BIGINT NOT NULL, rev INT NOT NULL, changed_ts TIMESTAMP NOT NULL,
           |state STRING NOT NULL, area STRING NOT NULL, priority INT NOT NULL, created_date DATE NOT NULL)
           |USING DELTA $props""".stripMargin)
    sql(s"""CREATE TABLE $Bronze.ado_revisions (id BIGINT NOT NULL, rev INT NOT NULL, changed_ts TIMESTAMP NOT NULL,
           |state STRING NOT NULL, area STRING NOT NULL, priority INT NOT NULL) USING DELTA $props""".stripMargin)
    sql(s"""CREATE TABLE $Bronze.ev2_events (rollout_id STRING NOT NULL, region STRING NOT NULL,
           |status STRING NOT NULL, updated_ts TIMESTAMP NOT NULL, seq BIGINT NOT NULL) USING DELTA $props""".stripMargin)
    sql(s"""CREATE TABLE $Bronze.fedramp_controls (snapshot_date DATE NOT NULL, control_id STRING NOT NULL,
           |status STRING NOT NULL, score DECIMAL(10,2) NOT NULL) USING DELTA $props""".stripMargin)
    sql(s"CREATE TABLE $Project.seed_area_team (area STRING, team STRING) USING DELTA $props")
    Seq("feed_a", "feed_b").foreach { table =>
      sql(s"""CREATE TABLE $Bronze.$table (k BIGINT NOT NULL, v BIGINT NOT NULL, logged_at STRING NOT NULL,
             |event_month STRING NOT NULL) USING DELTA PARTITIONED BY (event_month) $props""".stripMargin)
    }
    sql(s"CREATE TABLE $Bronze.feed_dim (feed_name STRING NOT NULL) USING DELTA $props")
    sql(s"INSERT INTO $Bronze.feed_dim VALUES ('f0')")
    Seq("feed_a" -> 0L, "feed_b" -> 1L).foreach { case (table, feed) =>
      val rows = (1 to 12).flatMap { back =>
        val date = today.minusDays(back.toLong)
        (0 until 6).map(i => feedRow(feed * 10000000L + back * 100L + i, rng.nextInt(1000).toLong, ts(date, rng.nextInt(86400))))
      }
      frame(spark, rows, FeedSchema).write.format("delta").mode("append").insertInto(s"$Bronze.$table")
    }

    val icm = (1 to 200).flatMap { back =>
      val date = today.minusDays(back.toLong)
      (0 until 10).map { i =>
        val id = back * 100L + i
        Row(
          id,
          ts(date, rng.nextInt(86400)),
          Date.valueOf(date),
          1 + rng.nextInt(4),
          Services(rng.nextInt(Services.size)),
          s"inc-$id",
          if (rng.nextInt(5) == 0) java.lang.Long.valueOf(1L + rng.nextInt(300).toLong) else null
        )
      }
    }
    frame(spark, icm, IcmSchema).write.format("delta").mode("append").insertInto(s"$Bronze.icm_incidents")
    val ado = (1 to 300).map { id =>
      val created = today.minusDays(1L + rng.nextInt(200).toLong)
      Row(
        id.toLong,
        1,
        ts(created, rng.nextInt(86400)),
        States(rng.nextInt(States.size)),
        Areas(rng.nextInt(Areas.size)),
        1 + rng.nextInt(4),
        Date.valueOf(created)
      )
    }
    val adoFrame = frame(spark, ado, AdoSchema)
    adoFrame.write.format("delta").mode("append").insertInto(s"$Bronze.ado_workitems")
    adoFrame.drop("created_date").write.format("delta").mode("append").insertInto(s"$Bronze.ado_revisions")
    val ev2 = (0 until 50).map { i =>
      Row(
        s"ro-0-$i",
        Regions(rng.nextInt(Regions.size)),
        "Started",
        ts(today.minusDays(1L + rng.nextInt(10).toLong), 3600 * rng.nextInt(24)),
        i.toLong
      )
    }
    frame(spark, ev2, Ev2Schema).write.format("delta").mode("append").insertInto(s"$Bronze.ev2_events")
    fedrampRows(spark, rng, today.minusDays(1), owner = false).write
      .format("delta")
      .mode("append")
      .insertInto(s"$Bronze.fedramp_controls")
    reloadSeed(spark, 0)

    if (lane.skip) {
      sql(s"CREATE DATABASE IF NOT EXISTS $Shadow")
      Seq("icm_incidents", "ado_workitems", "ado_revisions", "ev2_events", "fedramp_controls", "feed_a", "feed_b",
        "feed_dim").foreach { table =>
        sql(s"CREATE TABLE $Shadow.$table USING DELTA AS SELECT * FROM $Bronze.$table")
      }
    }
  }

  /** OPTIMIZE over the last 7 days of stream partitions and VACUUM that keeps 7 simulated days, as the product's
    * maintenance pipelines run between runs.
    */
  private def maintain(spark: SparkSession, a: LhArgs, today: LocalDate): Unit = {
    val retain = vacuumRetainHours(a.root, a.cycle)
    val tables = Seq(Bronze, Project).flatMap { db =>
      spark.catalog.listTables(db).collect().toVector.filter(_.tableType != "VIEW").map(t => s"$db.${t.name}")
    }
    tables.foreach { table =>
      val format =
        try Option(spark.sql(s"DESCRIBE DETAIL $table").head().getAs[String]("format"))
        catch { case scala.util.control.NonFatal(_) => None }
      if (format.contains("delta")) {
        val where =
          if (table == s"$Bronze.icm_incidents") s" WHERE event_date >= DATE'${today.minusDays(7)}'" else ""
        spark.sql(s"OPTIMIZE $table$where").collect()
        retain.foreach(hours => spark.sql(f"VACUUM $table RETAIN $hours%.4f HOURS").collect())
      }
    }
  }

  /** Hours of real time since the cycle seven simulated days ago started, so VACUUM keeps seven cycles of files. */
  private def vacuumRetainHours(root: Path, cycle: Int): Option[Double] = {
    val clock = root.resolve("clock.csv")
    if (cycle < 8 || !Files.exists(clock)) None
    else {
      val starts = Files
        .readAllLines(clock)
        .asScala
        .flatMap { line =>
          line.split(",") match {
            case Array(c, ms) => Some(c.toInt -> ms.toLong)
            case _            => None
          }
        }
        .toMap
      starts.get(cycle - 7).map(ms => math.max(0.0, (System.currentTimeMillis() - ms) / 3600000.0))
    }
  }
}
