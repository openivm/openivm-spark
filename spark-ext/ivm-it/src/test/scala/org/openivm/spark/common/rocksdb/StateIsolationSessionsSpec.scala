package org.openivm.spark.common.rocksdb

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.openivm.spark.common.{MvCatalog, OpenIvmStatePaths, RocksDbMvCatalogBackend}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.nio.file.{Files, Path, Paths}
import java.util.concurrent.Executors
import scala.concurrent.duration._
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.jdk.CollectionConverters._

/** Two SparkSessions of one application, as notebooks of a high-concurrency session or threads of a dbt run,
  * maintain different materialized views over different sources at the same time.
  */
class StateIsolationSessionsSpec extends IvmParitySpecBase("state-isolation-sessions") with CdfMode {
  override protected def sparkMaster: String = "local[4]"

  // No background compaction or manifest retention may change a store while the spec compares its files.
  override protected def extraSparkConf: Map[String, String] =
    Map(OpenIvmRocksDBConf.MaintenanceIntervalKey -> "1h")

  private def sqlIn(session: SparkSession, query: String): DataFrame =
    session.sql(IvmParitySpecBase.rewriteForMode(query, cdfTblProps))

  private def matches(session: SparkSession, view: String, expected: String): Boolean = {
    val actual = session.table(view).select("id", "s")
    val wanted = session.sql(expected)
    actual.exceptAll(wanted).isEmpty && wanted.exceptAll(actual).isEmpty
  }

  /** Files of `view`'s own state store with their sizes and modification times, without RocksDB's info log. */
  private def stateFiles(view: String): Map[String, (Long, Long)] = {
    val meta  = MvCatalog.list(spark).find(_.name.table == view).getOrElse(fail(s"$view is not registered"))
    val store = Paths.get(OpenIvmStatePaths.perMvDbPath(spark, RocksDbMvCatalogBackend.serializeName(meta.name)))
    val paths = Files.walk(store)
    try
      paths
        .iterator()
        .asScala
        .filter(p => Files.isRegularFile(p) && !p.getFileName.toString.startsWith("LOG"))
        .map((p: Path) => p.toString -> (Files.size(p) -> Files.getLastModifiedTime(p).toMillis))
        .toMap
    finally paths.close()
  }

  private def concurrently[A, B](first: => A, second: => B): (A, B) = {
    val pool                          = Executors.newFixedThreadPool(2)
    implicit val ec: ExecutionContext = ExecutionContext.fromExecutorService(pool)
    try Await.result(Future(first).zip(Future(second)), 10.minutes)
    finally {
      pool.shutdownNow()
      ()
    }
  }

  it("runs CREATE, REFRESH and DROP of different views from two sessions at the same time") {
    val other = spark.newSession()
    sql("CREATE TABLE sis_t (id INT, v INT) USING DELTA")
    sql("INSERT INTO sis_t VALUES (1, 1), (2, 2)")
    sql("CREATE MATERIALIZED VIEW sis_a AS SELECT id, SUM(v) AS s FROM sis_t GROUP BY id")
    sqlIn(other, "CREATE TABLE sis_u (id INT, v INT) USING DELTA")
    sqlIn(other, "INSERT INTO sis_u VALUES (1, 10)")

    val (_, others) = concurrently(
      (1 to 6).foreach { round =>
        SparkSession.setActiveSession(spark)
        spark.sql(s"INSERT INTO sis_t VALUES ($round, $round)")
        spark.sql("REFRESH MATERIALIZED VIEW sis_a").collect()
      },
      (1 to 3).map { round =>
        SparkSession.setActiveSession(other)
        other.sql(s"CREATE MATERIALIZED VIEW sis_b$round AS SELECT id, SUM(v) AS s FROM sis_u GROUP BY id")
        other.sql(s"INSERT INTO sis_u VALUES ($round, $round)")
        other.sql(s"REFRESH MATERIALIZED VIEW sis_b$round").collect()
        val current = matches(other, s"sis_b$round", "SELECT id, SUM(v) AS s FROM sis_u GROUP BY id")
        other.sql(s"DROP MATERIALIZED VIEW sis_b$round")
        current
      }
    )

    others shouldBe Seq(true, true, true)
    assertMvCorrect("sis_a", "SELECT id, SUM(v) AS s FROM sis_t GROUP BY id")
  }

  it("leaves another view's state store unchanged while a second session maintains its own view") {
    val other = spark.newSession()
    sql("CREATE TABLE sis_p (id INT, v INT) USING DELTA")
    sql("INSERT INTO sis_p VALUES (1, 1), (2, 2)")
    sql("CREATE MATERIALIZED VIEW sis_held AS SELECT id, SUM(v) AS s FROM sis_p GROUP BY id")
    val before = stateFiles("sis_held")

    sqlIn(other, "CREATE TABLE sis_q (id INT, v INT) USING DELTA")
    sqlIn(other, "INSERT INTO sis_q VALUES (1, 10)")
    other.sql("CREATE MATERIALIZED VIEW sis_c AS SELECT id, SUM(v) AS s FROM sis_q GROUP BY id")
    other.sql("INSERT INTO sis_q VALUES (2, 20)")
    other.sql("REFRESH MATERIALIZED VIEW sis_c").collect()
    matches(other, "sis_c", "SELECT id, SUM(v) AS s FROM sis_q GROUP BY id") shouldBe true
    other.sql("DROP MATERIALIZED VIEW sis_c")

    stateFiles("sis_held") shouldBe before
    sql("INSERT INTO sis_p VALUES (3, 3)")
    refreshMv("sis_held")
    assertMvCorrect("sis_held", "SELECT id, SUM(v) AS s FROM sis_p GROUP BY id")
  }
}
