package org.openivm.spark.longhorizon

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path, StandardCopyOption}

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.MvCatalog

import scala.util.control.NonFatal

/** Overlapping runs on one state-sync root. Each role is one application, on its own VM with an empty local state
  * root and its own copy of the shared metastore, since Derby admits one JVM and a refresh changes no catalog entry.
  *
  * `root=<dir> role=setup|zombie|successor|next [hold=apply|finalize|none] [rows=<n>] [ttl=<duration>]`. `setup`
  * creates and refreshes the view, then adds `rows` source rows. `zombie` refreshes the view; `lh.sh takeover` stops
  * its JVM inside the view's final write, as a long driver pause does, so its writer lease expires unrenewed.
  * `successor` takes the lease over and refreshes the same view, waiting at `hold` for the driver's go. `next` is the
  * following run: it refreshes the view twice and compares it with its definition after each refresh.
  */
object LhTakeoverProbe {
  private val View  = "proj.tk_proj"
  private val Query = "SELECT k, v FROM bronze.tk_src WHERE v >= 0"

  def main(args: Array[String]): Unit = {
    val a       = LhArgs.parse(args)
    val role    = a("role")
    val markers = a.root.resolve("markers")
    Files.createDirectories(markers)
    val local = a.root.resolve(s"local-$role")
    LhSession.wipe(local.toFile)
    val spark = LhSession.build(
      a.root,
      s"lh-takeover-$role",
      openivm = true,
      Map(
        "spark.openivm.enabled"                       -> "true",
        "spark.openivm.changeFeed.mode"               -> "cdf",
        "spark.openivm.statePath"                     -> local.toString,
        "spark.openivm.stateSync.uri"                 -> ("file:" + a.root.resolve("sync").toString),
        "spark.openivm.stateSync.async.enabled"       -> "false",
        "spark.openivm.stateSync.writerLease.ttl"     -> a.get("ttl").getOrElse("8s"),
        "spark.hadoop.javax.jdo.option.ConnectionURL" ->
          s"jdbc:derby:;databaseName=${a.root.resolve(s"metastore-$role")};create=true"
      )
    )
    def say(line: String): Unit = println(s"LH_TAKEOVER $role $line")
    var exit = 0
    try role match {
      case "setup" => setup(spark, a.get("rows").fold(6000000L)(_.toLong))
      case "zombie" =>
        create(spark)
        val table = location(spark)
        say(refresh(spark, Some("withBeforeRefreshApply" -> (() => mark(markers, "zombie-apply", table)))))
        say(head(spark))
      case "successor" =>
        val hold = a.get("hold").getOrElse("finalize")
        val point = hold match {
          case "apply"    => Some("withBeforeRefreshApply")
          case "finalize" => Some("withBeforeRefreshFinalize")
          case _          => None
        }
        create(spark)
        val pause = () => {
          mark(markers, s"successor-$hold", "")
          await(markers.resolve("successor-go"))
        }
        say(refresh(spark, point.map(_ -> pause)))
        say(head(spark))
      case _ =>
        create(spark)
        Seq(1, 2).foreach { n =>
          say(s"refresh$n ${refresh(spark, None)}")
          say(s"oracle$n ${compare(spark)}")
        }
        history(spark).foreach(say)
    } catch {
      case NonFatal(error) =>
        say(s"ERROR ${LhSession.describe(error).take(700)}")
        exit = 1
    } finally spark.stop()
    sys.exit(exit)
  }

  private def setup(spark: SparkSession, rows: Long): Unit = {
    def sql(text: String): Unit = { spark.sql(text).collect(); () }
    Seq("bronze", "proj").foreach(db => sql(s"CREATE DATABASE IF NOT EXISTS $db"))
    sql("CREATE TABLE bronze.tk_src (k BIGINT, v BIGINT) USING DELTA")
    sql("INSERT INTO bronze.tk_src SELECT id, id % 997 FROM range(1000)")
    create(spark)
    sql(s"REFRESH MATERIALIZED VIEW $View")
    // The change both runs refresh: enough rows that the view's final write takes seconds.
    sql(s"INSERT INTO bronze.tk_src SELECT id + 1000, id % 997 FROM range($rows)")
  }

  // dbt's first statement for an incremental view.
  private def create(spark: SparkSession): Unit = {
    spark.sql(s"CREATE MATERIALIZED VIEW IF NOT EXISTS $View REFRESH POLICY INCREMENTAL STRICT AS $Query").collect()
    ()
  }

  // REFRESH, inside a CommandConcurrencyInjection hook when one is given.
  private def refresh(spark: SparkSession, hook: Option[(String, () => Unit)]): String =
    try {
      val body: () => Unit = () => { spark.sql(s"REFRESH MATERIALIZED VIEW $View").collect(); () }
      hook match {
        case None => body()
        case Some((method, run)) =>
          val injection =
            Class.forName("org.openivm.spark.commands.CommandConcurrencyInjection$").getField("MODULE$").get(null)
          injection.getClass.getMethods
            .find(m => m.getName == method && m.getParameterCount == 2)
            .getOrElse(throw new NoSuchMethodException(method))
            .invoke(injection, run, body)
      }
      "refresh OK"
    } catch {
      case NonFatal(error) => s"refresh ERROR ${LhSession.describe(error).take(900)}"
    }

  private def location(spark: SparkSession): String = {
    val path = MvCatalog.lookup(spark, TableIdentifier("tk_proj", Some("proj"))).get.location
    if (path.startsWith("file:")) new java.net.URI(path).getPath else path
  }

  private def head(spark: SparkSession): String =
    s"table version ${spark.sql(s"DESCRIBE HISTORY delta.`${location(spark)}` LIMIT 1").head().getAs[Long]("version")}"

  private def compare(spark: SparkSession): String = {
    val expected = spark.sql(Query)
    val actual   = spark.sql(s"SELECT k, v FROM $View")
    val (m, e)   = (expected.exceptAll(actual).count(), actual.exceptAll(expected).count())
    s"${if (m == 0L && e == 0L) "PASS" else "FAIL"} missing=$m extra=$e"
  }

  // The view table's commits: version, operation and the refresh evidence each one carries.
  private def history(spark: SparkSession): Seq[String] =
    spark.sql(s"DESCRIBE HISTORY delta.`${location(spark)}`").collect().toSeq.sortBy(_.getAs[Long]("version")).map {
      row =>
        val fields = Option(row.getAs[String]("userMetadata")).getOrElse("").split(";").toSeq.flatMap { field =>
          val at = field.indexOf('=')
          if (at > 0) Some(field.take(at) -> field.drop(at + 1)) else None
        }.toMap
        val shown = Seq("id", "b", "s", "f").flatMap(key => fields.get(key).map(value => s"$key=${value.take(12)}"))
        s"commit ${row.getAs[Long]("version")} ${row.getAs[String]("operation")} ${shown.mkString(" ")}".trim
    }

  private def mark(markers: Path, name: String, content: String): Unit = {
    val staged = markers.resolve(s".$name.tmp")
    Files.write(staged, content.getBytes(UTF_8))
    Files.move(staged, markers.resolve(name), StandardCopyOption.ATOMIC_MOVE)
    ()
  }

  private def await(go: Path): Unit = {
    val deadline = System.nanoTime() + 15L * 60L * 1000000000L
    while (!Files.exists(go)) {
      if (System.nanoTime() > deadline) throw new IllegalStateException(s"no go at $go")
      Thread.sleep(50L)
    }
  }
}
