package org.openivm.spark.commands

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.catalog.{ExternalCatalog, ExternalCatalogWithListener}
import org.apache.spark.sql.delta.{DeltaLog, DeltaOperations}
import org.openivm.spark.common.MvCatalog
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.lang.reflect.{InvocationTargetException, Method, Proxy}
import java.util.concurrent.atomic.AtomicInteger

/** Pins the catalog calls and Delta log listings of a refresh that finds no change. Each is a remote call on a managed
  * lakehouse, whatever the amount of data. The refresh still looks for a commit or a rebinding by another writer.
  */
class RefreshRoundTripSpec extends IvmParitySpecBase("refresh-round-trip") with CdfMode {
  // With a state sync location, every refresh proves which table its view's name resolves to.
  override protected def extraSparkConf: Map[String, String] =
    DeltaLogListings.SparkConf + ("spark.openivm.stateSync.uri" -> s"file:$warehouseDir/_statesync")

  private val catalogCalls = new AtomicInteger()

  override def beforeAll(): Unit = {
    super.beforeAll()
    val field = classOf[ExternalCatalogWithListener].getDeclaredField("delegate")
    field.setAccessible(true)
    val catalog  = spark.sharedState.externalCatalog
    val delegate = field.get(catalog)
    field.set(
      catalog,
      Proxy.newProxyInstance(
        getClass.getClassLoader,
        Array[Class[_]](classOf[ExternalCatalog]),
        (_: Any, method: Method, args: Array[AnyRef]) => {
          catalogCalls.incrementAndGet()
          try method.invoke(delegate, Option(args).getOrElse(Array.empty[AnyRef]): _*)
          catch { case failed: InvocationTargetException => throw failed.getCause }
        }
      )
    )
  }

  private def location(view: String): Path = new Path(MvCatalog.lookup(spark, TableIdentifier(view)).get.location)

  /** The catalog calls of a refresh of `view`, and how often it listed the log of each of `tables`. */
  private def refreshed(view: String, tables: String*): (Int, Seq[Int]) = {
    catalogCalls.set(0)
    val (_, listed) = DeltaLogListings.counted(refreshMv(view))
    catalogCalls.get() -> tables.map(listed.getOrElse(_, 0))
  }

  private def source(name: String): Unit = {
    sql(s"CREATE TABLE $name (k INT, v INT) USING DELTA")
    sql(s"INSERT INTO $name VALUES (1, 10), (2, 20)")
  }

  it("makes few catalog calls and log listings to find no change") {
    // A view named without its database costs more: its registration is matched to the table by name.
    sql("CREATE DATABASE IF NOT EXISTS rrt")
    source("rrt.src")
    Seq("a", "b").foreach(view => sql(s"CREATE MATERIALIZED VIEW rrt.$view AS SELECT k, v FROM rrt.src"))
    sql("CREATE MATERIALIZED VIEW rrt.joined AS SELECT a.k, a.v, b.v AS w FROM rrt.a a JOIN rrt.b b ON a.k = b.k")
    Seq("rrt.a", "rrt.b", "rrt.joined").foreach(refreshMv)

    // It made 24 calls and listed the view's log 11 times when each step looked for itself.
    val (alone, own) = refreshed("rrt.a", "a", "src")
    info(s"over a table: $alone catalog calls, listings $own")
    alone should be <= 11
    own shouldBe Seq(4, 1)

    val (joined, each) = refreshed("rrt.joined", "joined", "a", "b")
    info(s"over two views: $joined catalog calls, listings $each")
    joined should be <= 18
    each shouldBe Seq(4, 3, 3)
  }

  it("notices another writer's commit made after its first look at its table") {
    source("rrt_late")
    val query = "SELECT k, v FROM rrt_late"
    Seq("", "INSERT INTO rrt_late VALUES (3, 30)").zipWithIndex.foreach { case (change, i) =>
      val view = s"rrt_late_$i"
      sql(s"CREATE MATERIALIZED VIEW $view AS $query")
      if (change.nonEmpty) sql(change)
      val path = location(view)
      // Another instance of the log, so the refresh can learn of its commit only from the log, as from another driver's.
      val writer = DeltaLog.forTable(spark, path, Map("fs.openivm.round.trip.writer" -> "other"))
      SourceRebinding.onNextListing(path.toString) {
        val txn = writer.startTransaction(None, None)
        txn.commit(txn.snapshot.allFiles.collect().toSeq.map(_.remove), DeltaOperations.ManualUpdate)
      }
      try refreshMv(view)
      finally SourceRebinding.disarm() shouldBe true
      assertMvCorrect(view, query)
    }
  }

  it("refuses a view, and a reader of it, whose name another table took") {
    source("rrt_kept")
    source("rrt_other")
    sql("CREATE MATERIALIZED VIEW rrt_moved AS SELECT k, v FROM rrt_kept")
    sql("CREATE MATERIALIZED VIEW rrt_reader AS SELECT k, SUM(v) AS s FROM rrt_moved GROUP BY k")
    val other = spark.sessionState.catalog.getTableMetadata(TableIdentifier("rrt_other")).location
    SourceRebinding.repoint(spark, "rrt_moved", other)
    Seq("rrt_moved", "rrt_reader").foreach { view =>
      withClue(view)(intercept[Exception](refreshMv(view)).getMessage should include("rrt_moved"))
    }
  }
}
