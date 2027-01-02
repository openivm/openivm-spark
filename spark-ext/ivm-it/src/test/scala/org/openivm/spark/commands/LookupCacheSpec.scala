package org.openivm.spark.commands

import org.apache.hadoop.fs.{FileStatus, FSDataInputStream, LocalFileSystem, Path}
import org.apache.spark.sql.SparkSessionExtensions
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, View}
import org.apache.spark.sql.execution.datasources.LogicalRelation
import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.io.{File, IOException}
import java.util.concurrent.ConcurrentLinkedQueue

import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

/** A refresh with the lookup cache decides, writes and refuses what one without it does, whatever happens to its inputs
  * before and while it runs. Each case runs twice, over tables of its own with the same history.
  */
class LookupCacheSpec extends IvmParitySpecBase("lookup-cache") with CdfMode {
  private val hash = "9d2b7c4e1f3a5b6c8d0e2f4a6b8c0d1e"

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey                    -> "false",
    "spark.databricks.delta.stats.collect"                  -> "true",
    "spark.databricks.delta.retentionDurationCheck.enabled" -> "false",
    "spark.hadoop.fs.file.impl"                             -> classOf[LookupCacheSpec.Files].getName,
    "spark.hadoop.fs.file.impl.disable.cache"               -> "true",
    "spark.sql.extensions" -> ("io.delta.sql.DeltaSparkSessionExtension,org.openivm.spark.OpenIvmSparkExtensions," +
      classOf[LookupCacheSpec.Rights].getName)
  )

  private def query(p: String): String =
    s"SELECT f.id, f.amount, d.v FROM ${p}_fact AS f LEFT JOIN ${p}_dim AS d ON f.k = d.k"

  private def create(p: String): Unit = {
    sql(s"CREATE TABLE ${p}_fact USING DELTA AS SELECT id, id % 4 AS k, id * 10 AS amount FROM range(20)")
    sql(s"CREATE TABLE ${p}_dim USING DELTA AS SELECT id AS k, id * 100 AS v FROM range(4)")
    sql(
      s"CREATE MATERIALIZED VIEW ${p}_view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
        s"REFRESH POLICY INCREMENTAL STRICT AS ${query(p)}"
    )
  }

  private def refresh(p: String): String =
    try
      sql(s"REFRESH MATERIALIZED VIEW ${p}_view EXPECT QUERY HASH '$hash' IF EXISTS").head().getAs[String]("outcome")
    catch {
      case NonFatal(e) =>
        val text = Option(e.getMessage).getOrElse("").replace(p, "").replaceAll("[0-9a-f]{8}-[0-9a-f-]{27}|[0-9]+", "#")
        s"${e.getClass.getSimpleName}: ${text.linesIterator.find(_.trim.nonEmpty).getOrElse("").take(200)}"
    }

  /** What `refreshes` returns for a view without the cache, and that it is the same with it. */
  private def same(name: String)(refreshes: String => Seq[String]): Seq[String] = {
    val Seq(off, on) = Seq("off", "on").map { mode =>
      val p = s"lc_${name}_$mode"
      create(p)
      spark.conf.set(FeatureGate.LookupCacheEnabledKey, (mode == "on").toString)
      try {
        val outcomes = refreshes(p)
        if (!outcomes.last.contains(":")) assertMvCorrect(s"${p}_view", query(p))
        outcomes
      } finally spark.conf.unset(FeatureGate.LookupCacheEnabledKey)
    }
    withClue(s"$name: ")(on shouldBe off)
    info(s"$name: ${off.mkString(", ")}")
    off
  }

  private def change(p: String): Unit = {
    sql(s"INSERT INTO ${p}_fact VALUES (${System.nanoTime() % 1000000L + 1000L}, 1, 5)")
    sql(s"UPDATE ${p}_dim SET v = v + 1 WHERE k = 2")
  }

  private def again(p: String): Unit = {
    val version = sql(s"DESCRIBE HISTORY ${p}_dim").count()
    sql(s"DROP TABLE ${p}_dim")
    sql(s"CREATE TABLE ${p}_dim USING DELTA AS SELECT id AS k, id * 7 AS v FROM range(3)")
    (1L until version).foreach(i => sql(s"INSERT INTO ${p}_dim VALUES (${i + 10}, $i)"))
  }

  it("follows its inputs through every kind of change") {
    same("writes")(p => Seq.fill(3) { change(p); refresh(p) } :+ refresh(p)).last shouldBe "no_pending_deltas"
    same("replaced") { p =>
      change(p)
      val first = refresh(p)
      sql(s"CREATE OR REPLACE TABLE ${p}_dim USING DELTA AS SELECT id AS k, id * 3 AS v FROM range(5)")
      Seq(first, refresh(p), { change(p); refresh(p) })
    }
    same("again") { p =>
      change(p)
      Seq(refresh(p), { again(p); refresh(p) }, { change(p); refresh(p) })
    }
    same("restored") { p =>
      change(p)
      val first = refresh(p)
      change(p)
      sql(s"RESTORE TABLE ${p}_dim TO VERSION AS OF 1")
      Seq(first, refresh(p), { change(p); refresh(p) })
    }
    same("columns") { p =>
      sql(s"ALTER TABLE ${p}_fact ADD COLUMNS (note STRING)")
      sql(s"INSERT INTO ${p}_fact VALUES (100, 1, 5, 'x')")
      Seq(refresh(p), refresh(p))
    }
  }

  it("follows an input whose old commits or files are gone") {
    same("cleaned") { p =>
      sql(s"ALTER TABLE ${p}_fact SET TBLPROPERTIES ('delta.checkpointInterval' = '2')")
      change(p)
      val first = refresh(p)
      (1 to 5).foreach(_ => change(p))
      val log     = new File(warehouseDir, s"${p}_fact/_delta_log")
      val files   = log.listFiles().toSeq
      val newest  = files.map(_.getName).filter(_.contains(".checkpoint.")).map(_.take(20)).max
      files.filter(f => f.getName.endsWith(".json") && f.getName.take(20) < newest).foreach(_.delete())
      Seq(first, refresh(p), { change(p); refresh(p) })
    }
    same("vacuumed") { p =>
      change(p)
      val first = refresh(p)
      change(p)
      sql(s"DELETE FROM ${p}_fact WHERE id < 3")
      sql(s"OPTIMIZE ${p}_fact")
      sql(s"VACUUM ${p}_fact RETAIN 0 HOURS")
      Seq(first, refresh(p), { change(p); refresh(p) })
    }
  }

  it("answers a change made while it runs as a refresh without it does") {
    import CommandConcurrencyInjection._
    val pauses = Seq[(String, (=> Unit) => (=> String) => String)](
      "apply"   -> (hook => body => withBeforeRefreshApply(hook)(body)),
      "collect" -> (hook => body => withAfterRefreshCollect(hook)(body)),
      "final"   -> (hook => body => withBeforeRefreshFinalize(hook)(body)),
      "publish" -> (hook => body => withBeforeRefreshPublication(hook)(body))
    )
    val changes = Seq[(String, String => Unit)]("commit" -> change _, "again" -> again _)
    for ((pause, during) <- pauses; (kind, make) <- changes) same(s"${pause}_$kind") { p =>
      change(p)
      var made  = false
      val first = during(if (!made) { made = true; make(p) })(refresh(p))
      Seq(first, refresh(p), { change(p); refresh(p) })
    }
  }

  it("asks for the user's rights to its inputs in every refresh") {
    for (table <- Seq("fact", "dim")) same(s"rights_$table") { p =>
      change(p)
      val first = refresh(p)
      change(p)
      def denied = LookupCacheSpec.withoutRights(s"${p}_$table")(refresh(p))
      Seq(first, denied, refresh(p))
    }.apply(1) should startWith("SecurityException")
  }

  it("reads a commit once for every view over its table, and again where a look ahead failed") {
    spark.conf.set(FeatureGate.LookupCacheEnabledKey, "true")
    try {
      val p = "lc_shared"
      create(p)
      sql(s"CREATE MATERIALIZED VIEW ${p}_second REFRESH POLICY INCREMENTAL STRICT AS ${query(p)}")
      def commits(view: String): Seq[String] = {
        val read = new ConcurrentLinkedQueue[String]()
        LookupCacheSpec.seeing { path =>
          if (path.toString.contains(s"/${p}_fact/_delta_log/") && path.getName.matches("[0-9]{20}\\.json"))
            read.add(path.getName)
          ()
        }(sql(s"REFRESH MATERIALIZED VIEW $view"))
        read.asScala.toSeq
      }
      (1 to 6).foreach(_ => change(p))
      val first = commits(s"${p}_view")
      first.distinct.size should be >= 6
      first.filter(_ > "00000000000000000000.json").groupBy(identity).values.map(_.size).max should be <= 2
      commits(s"${p}_second").size should be < 6

      change(p)
      LookupCacheSpec.seeing { _ =>
        if (Thread.currentThread().getName.startsWith("openivm-lookup")) throw new IOException("injected")
      }(Seq("view", "second").foreach(view => sql(s"REFRESH MATERIALIZED VIEW ${p}_$view")))
      Seq("view", "second").foreach(view => assertMvCorrect(s"${p}_$view", query(p)))
    } finally spark.conf.unset(FeatureGate.LookupCacheEnabledKey)
  }
}

object LookupCacheSpec {
  @volatile private var denied             = Set.empty[String]
  @volatile private var seen: Path => Unit = (_: Path) => ()

  /** Runs `body` while `look` is told of each file that is opened and each folder that is listed, and can refuse it. */
  def seeing[A](look: Path => Unit)(body: => A): A = {
    seen = look
    try body
    finally seen = (_: Path) => ()
  }

  class Files extends LocalFileSystem {
    override def open(path: Path, bufferSize: Int): FSDataInputStream = { seen(path); super.open(path, bufferSize) }
    override def listStatus(path: Path): Array[FileStatus]            = { seen(path); super.listStatus(path) }
  }

  def withoutRights[A](table: String)(body: => A): A = {
    denied = Set(table)
    try body
    finally denied = Set.empty
  }

  /** Refuses a query that names a table the user has no rights to, as a managed service does when it analyzes one. */
  class Rights extends (SparkSessionExtensions => Unit) {
    override def apply(extensions: SparkSessionExtensions): Unit = extensions.injectCheckRule { _ => plan =>
      if (denied.nonEmpty && Thread.currentThread().getStackTrace.exists(_.getClassName.endsWith(".QueryExecution")))
        names(plan).filter(denied).foreach(table => throw new SecurityException(s"No rights to $table"))
    }

    private def names(plan: LogicalPlan): Seq[String] = plan.collectWithSubqueries {
      case view: View if !view.isTempView => view.desc.identifier.table
      case table: LogicalRelation         => table.catalogTable.fold("")(_.identifier.table)
    }
  }
}