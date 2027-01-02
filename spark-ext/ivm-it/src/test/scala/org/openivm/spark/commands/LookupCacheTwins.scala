package org.openivm.spark.commands

import org.apache.hadoop.fs.{EtagSource, FileStatus, FSDataInputStream, LocalFileSystem, Path}
import org.apache.spark.sql.SparkSessionExtensions
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, View}
import org.apache.spark.sql.execution.datasources.LogicalRelation
import org.openivm.spark.common.{FeatureGate, MvCatalog, StatementSnapshots}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.io.File
import java.nio.file.{Files => LocalFiles}
import java.nio.file.attribute.BasicFileAttributes

import scala.util.control.NonFatal

/** Runs each case twice, with the lookup cache and without it, over tables of its own with the same history, on storage
  * that names files with an ETag as object storage does.
  */
abstract class LookupCacheTwins(slug: String) extends IvmParitySpecBase(slug) with CdfMode {
  private val hash   = "9d2b7c4e1f3a5b6c8d0e2f4a6b8c0d1e"
  private val prefix = slug.split('-').map(_.head).mkString

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey                    -> "false",
    "spark.databricks.delta.stats.collect"                  -> "true",
    "spark.databricks.delta.retentionDurationCheck.enabled" -> "false",
    "spark.hadoop.fs.file.impl"                             -> classOf[LookupCacheTwins.Files].getName,
    "spark.hadoop.fs.file.impl.disable.cache"               -> "true",
    "spark.sql.extensions" -> ("io.delta.sql.DeltaSparkSessionExtension,org.openivm.spark.OpenIvmSparkExtensions," +
      classOf[LookupCacheTwins.Rights].getName)
  )

  protected def query(p: String): String =
    s"SELECT f.id, f.amount, d.v FROM ${p}_fact AS f LEFT JOIN ${p}_dim AS d ON f.k = d.k"

  protected def create(p: String): Unit = {
    sql(s"CREATE TABLE ${p}_fact USING DELTA AS SELECT id, id % 4 AS k, id * 10 AS amount FROM range(20)")
    sql(s"CREATE TABLE ${p}_dim USING DELTA AS SELECT id AS k, id * 100 AS v FROM range(4)")
    sql(
      s"CREATE MATERIALIZED VIEW ${p}_view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
        s"REFRESH POLICY INCREMENTAL STRICT AS ${query(p)}"
    )
  }

  protected def refresh(p: String): String =
    try
      sql(s"REFRESH MATERIALIZED VIEW ${p}_view EXPECT QUERY HASH '$hash' IF EXISTS").head().getAs[String]("outcome")
    catch {
      case NonFatal(e) =>
        val text = Option(e.getMessage).getOrElse("").replace(p, "").replaceAll("[0-9a-f]{8}-[0-9a-f-]{27}|[0-9]+", "#")
        s"${e.getClass.getSimpleName}: ${text.linesIterator.find(_.trim.nonEmpty).getOrElse("").take(200)}"
    }

  /** What `refreshes` returns for a view without the cache. With it, they return the same, and start over without it
    * only to recover (`recovers`). A change that lands `meanwhile` may find the refresh at another point: this or the
    * next one applies a commit, and one refuses another table before or after it read the changes.
    */
  protected def same(name: String, recovers: Boolean = false, meanwhile: Boolean = false)(
      refreshes: String => Seq[String]
  ): Seq[String] = {
    val Seq(off, on) = Seq("off", "on").map { mode =>
      val p = s"${prefix}_${name}_$mode"
      create(p)
      var startedOver = false
      StatementSnapshots.startsOverForTesting = () => startedOver = true
      spark.conf.set(FeatureGate.LookupCacheEnabledKey, (mode == "on").toString)
      try {
        val outcomes = refreshes(p)
        if (!outcomes.last.contains(":")) assertMvCorrect(s"${p}_view", query(p))
        withClue(s"$p starts over: ")(startedOver shouldBe (recovers && mode == "on"))
        if (!meanwhile) outcomes
        else
          outcomes.map {
            case "no_pending_deltas"              => "incremental_executed"
            case refused if refused.contains(":") => "refused"
            case outcome                          => outcome
          }
      } finally {
        spark.conf.unset(FeatureGate.LookupCacheEnabledKey)
        StatementSnapshots.startsOverForTesting = () => ()
      }
    }
    withClue(s"$name: ")(on shouldBe off)
    info(s"$name: ${off.mkString(", ")}")
    off
  }

  protected def change(p: String): Unit = {
    sql(s"INSERT INTO ${p}_fact VALUES (${System.nanoTime() % 1000000L + 1000L}, 1, 5)")
    sql(s"UPDATE ${p}_dim SET v = v + 1 WHERE k = 2")
  }

  private def dimAgain(table: String, commits: Long): Unit = {
    sql(s"CREATE TABLE $table USING DELTA AS SELECT id AS k, id * 7 AS v FROM range(3)")
    (1L until commits).foreach(i => sql(s"INSERT INTO $table VALUES (${i + 10}, $i)"))
  }

  /** The dimension is another table with as many commits, at the same path. */
  protected def again(p: String): Unit = {
    val commits = sql(s"DESCRIBE HISTORY ${p}_dim").count()
    sql(s"DROP TABLE ${p}_dim")
    dimAgain(s"${p}_dim", commits)
  }

  /** The dimension's name leads to another table with as many commits, and the one it led to stays where it is. */
  protected def moved(p: String): Unit = {
    dimAgain(s"${p}_other", sql(s"DESCRIBE HISTORY ${p}_dim").count())
    val path = sql(s"DESCRIBE DETAIL ${p}_other").head().getAs[String]("location")
    sql(s"ALTER TABLE ${p}_dim SET LOCATION '$path'")
  }

  /** Another writer repeats a row of the view's own table. */
  protected def foreign(p: String): Unit = {
    val path = MvCatalog.lookup(spark, TableIdentifier(s"${p}_view")).get.location
    spark.newSession().sql(s"INSERT INTO delta.`$path` SELECT * FROM delta.`$path` LIMIT 1").collect()
  }
}

object LookupCacheTwins {
  @volatile private var denied             = Set.empty[String]
  @volatile private var seen: Path => Unit = (_: Path) => ()
  @volatile private var tags               = true

  /** Runs `body` while `look` is told of each file that is opened and each folder that is listed, and can refuse it. */
  def seeing[A](look: Path => Unit)(body: => A): A = {
    seen = look
    try body
    finally seen = (_: Path) => ()
  }

  def withoutRights[A](table: String)(body: => A): A = {
    denied = Set(table)
    try body
    finally denied = Set.empty
  }

  def withoutTags[A](body: => A): A = {
    tags = false
    try body
    finally tags = true
  }

  class Files extends LocalFileSystem {
    override def open(path: Path, bufferSize: Int): FSDataInputStream = { seen(path); super.open(path, bufferSize) }
    override def getFileStatus(path: Path): FileStatus                = tagged(super.getFileStatus(path))
    override def listStatus(path: Path): Array[FileStatus] = { seen(path); super.listStatus(path).map(tagged) }
  }

  private def tagged(file: FileStatus): FileStatus = if (tags && file.isFile) new Tagged(file) else file

  private final class Tagged(file: FileStatus) extends FileStatus(file) with EtagSource {
    private val tag = {
      val local = new File(file.getPath.toUri).toPath
      s"${LocalFiles.readAttributes(local, classOf[BasicFileAttributes]).fileKey}@${file.getModificationTime}"
    }
    override def getEtag: String = tag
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
