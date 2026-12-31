package org.openivm.spark.commands

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.node.ObjectNode
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.commands.MvCommandHelper.{
  deltaPathLockKey,
  deltaPathLockKeys,
  metaName,
  mvBackingIdentity,
  readMvDependencyMap,
  resolveUpstreamMvDependencyLockKeys,
  DirectMvDependency,
  MvDependencyMapPropertyKey
}
import org.openivm.spark.common.MvCatalog
import org.openivm.spark.common.rocksdb.StrictRefreshLagSpecBase
import org.openivm.spark.testkit.TestPools

import java.util.concurrent.atomic.AtomicReference
import java.util.concurrent.{CountDownLatch, TimeUnit}
import scala.concurrent.duration._
import scala.concurrent.{Await, ExecutionContext, Future}

/** Every spelling of a local managed root names the same Delta tables, so a child must record and lock its managed
  * parent alike under each of them.
  */
abstract class ManagedRootDependencySpec(slug: String, prefix: String, root: String => Option[String])
    extends StrictRefreshLagSpecBase(slug) {
  private def managedRoot = root(warehouseDir)
  override protected def extraSparkConf: Map[String, String] =
    super.extraSparkConf ++ managedRoot.map("spark.openivm.managedTablesRoot" -> _)

  private val budget = 10.minutes

  private def id(name: String)       = spark.sessionState.sqlParser.parseTableIdentifier(name)
  private def lookup(name: String)   = MvCatalog.lookup(spark, id(name)).get
  private def rollup(parent: String) = s"SELECT id, SUM(total) AS total FROM $parent GROUP BY id"

  private def recorded(parent: String): DirectMvDependency = {
    val meta            = lookup(parent)
    val (path, tableId) = mvBackingIdentity(spark, meta).get
    DirectMvDependency(metaName(meta.name), path, tableId)
  }

  private def assertReads(child: String, body: String, parent: Option[String]): Unit = {
    val expected = parent.map(recorded).toSeq
    readMvDependencyMap(lookup(child).properties) shouldBe Right(expected)
    deltaPathLockKeys(spark, spark.sql(body).queryExecution.analyzed) shouldBe
      expected.map(dep => deltaPathLockKey(dep.deltaLogDataPath)).toSet
    resolveUpstreamMvDependencyLockKeys(spark, id(child))._1 shouldBe expected.map(_.key)
  }

  private def queued[A](key: String)(body: => A)(implicit ec: ExecutionContext): Future[A] = {
    val worker   = new AtomicReference[Thread]()
    val finished = new CountDownLatch(1)
    val task = Future {
      worker.set(Thread.currentThread())
      try body
      finally finished.countDown()
    }
    def waiting  = Option(worker.get()).exists(RefreshMutex.hasQueuedThread(key, _))
    val deadline = budget.fromNow
    while (!waiting && !finished.await(10, TimeUnit.MILLISECONDS) && deadline.hasTimeLeft()) ()
    withClue(s"not queued on $key: ${task.value}") { waiting shouldBe true }
    task
  }

  private def legacyMap(view: String, json: String): Unit = {
    val meta = lookup(view)
    MvCatalog.upsert(spark, meta.copy(properties = meta.properties.updated(MvDependencyMapPropertyKey, json)))
  }

  it("records the exact managed parent and its lock keys, and none for base tables") {
    val src   = s"default.${prefix}_shape_src"
    val db    = s"${prefix}_rooted"
    val under = managedRoot.getOrElse(s"file:$warehouseDir/_ivm/views")
    sql(s"CREATE DATABASE $db LOCATION '$under/$db'")
    sql(s"CREATE TABLE $src (id INT, v INT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1, 10), (2, 20), (1, 5)")
    val raw = s"$db.${prefix}_raw"
    sql(s"CREATE TABLE $raw (id INT, v INT) USING DELTA LOCATION '$under/$db/${prefix}_raw'")
    sql(s"INSERT INTO $raw VALUES (3, 30)")
    val parents = Seq(
      s"default.${prefix}_wrapped" -> s"SELECT id, SUM(v) AS total FROM $src GROUP BY id",
      s"default.${prefix}_direct"  -> s"SELECT id, v AS total FROM $src",
      s"$db.${prefix}_direct"      -> s"SELECT id, v AS total FROM $raw"
    )
    parents.foreach { case (parent, body) => sql(s"CREATE MATERIALIZED VIEW $parent AS $body") }
    parents.map(p => lookup(p._1).usesBackingDataTable).toSet shouldBe Set(true, false)
    parents.foreach { case (parent, _) =>
      val child = s"${parent}_child"
      sql(s"CREATE MATERIALIZED VIEW $child AS ${rollup(parent)}")
      withClue(s"$child: ")(assertReads(child, rollup(parent), Some(parent)))
    }
    Seq(src, raw).foreach { base =>
      val view = s"${base}_mv"
      val body = s"SELECT id, SUM(v) AS total FROM $base GROUP BY id"
      sql(s"CREATE MATERIALIZED VIEW $view AS $body")
      withClue(s"$view: ")(assertReads(view, body, None))
    }
  }

  it("makes a child REFRESH wait for its managed parent's lock") {
    val src    = s"default.${prefix}_wait_src"
    val parent = s"${prefix}_wait_totals"
    val child  = s"${prefix}_wait_rollup"
    val body   = totals(src, Seq(parent))
    strict(child, rollup(parent))
    sql(s"INSERT INTO $src VALUES (2, 20), (1, 5)")
    refreshMv(parent)
    val parentKey = metaName(meta(parent).name)
    val session   = spark.newSession()
    TestPools.withPool(1) { implicit ec =>
      val pending = RefreshMutex.withLock(parentKey) {
        queued(parentKey)(session.sql(s"REFRESH MATERIALIZED VIEW $child").collect())
      }
      Await.result(pending, budget)
    }
    assertMvCorrect(child, body)
  }

  it("blocks a child REFRESH and a new CREATE over a parent whose publication was lost") {
    val src    = s"default.${prefix}_lost_src"
    val parent = s"${prefix}_lost_totals"
    val child  = s"${prefix}_lost_rollup"
    val late   = s"${prefix}_lost_late"
    val body   = totals(src, Seq(parent))
    strict(child, rollup(parent))
    sql(s"INSERT INTO $src VALUES (2, 20), (1, 5)")
    losePublication(parent)
    coldStart()

    assertUnchangedAfter(child, meta(child).lastVersion, mvDataVersion(child)) {
      intercept[IllegalStateException](refreshMv(child)).getMessage should include("does not acknowledge")
      val create = intercept[IllegalStateException] {
        sql(s"CREATE MATERIALIZED VIEW $late AS ${rollup(parent)}").collect()
      }.getMessage
      // CREATE refuses a parent with unpublished changes before it checks the acknowledgement.
      withClue(create)(Seq("does not acknowledge", "has unpublished changes").exists(create.contains) shouldBe true)
    }
    spark.catalog.tableExists(late) shouldBe false
    assertReads(child, rollup(parent), Some(parent))
    refreshMv(parent)
    assertMvCorrect(parent, body)
    refreshMv(child)
    assertMvCorrect(child, body)
  }

  it("refuses a previously recorded map that omits a managed parent, and keeps base-only views") {
    val src    = s"default.${prefix}_old_src"
    val parent = s"${prefix}_old_totals"
    val child  = s"${prefix}_old_rollup"
    val base   = s"${prefix}_old_base"
    val body   = totals(src, Seq(parent, base))
    strict(child, rollup(parent))
    sql(s"INSERT INTO $src VALUES (2, 20), (1, 5)")
    refreshMv(parent)
    val json     = new ObjectMapper()
    val unmarked = json.readTree(lookup(child).properties(MvDependencyMapPropertyKey)).asInstanceOf[ObjectNode]
    unmarked.remove("paths")
    val empty = """{"v":1,"deps":[]}"""
    legacyMap(child, empty)
    legacyMap(base, empty)

    assertUnchangedAfter(child, meta(child).lastVersion, mvDataVersion(child)) {
      intercept[SourceIdentityRebindingException](refreshMv(child)).getMessage should (
        include("omits") and include(metaName(meta(parent).name))
      )
    }
    refreshMv(base)
    assertMvCorrect(base, body)
    legacyMap(child, json.writeValueAsString(unmarked))
    resolveUpstreamMvDependencyLockKeys(spark, TableIdentifier(child))._1 shouldBe Seq(metaName(meta(parent).name))
    refreshMv(child)
    assertMvCorrect(child, body)
  }

  it("refreshes a global ordinal whose suffix reads its own rows at the recorded location") {
    val src    = s"default.${prefix}_ordinal_src"
    val parent = s"${prefix}_ordinal_totals"
    val child  = s"${prefix}_ordinal_numbered"
    totals(src, Seq(parent))
    // The child's refresh must bind its previous rows to the Delta table at its location, however the root spells it.
    val body = s"SELECT CAST(ROW_NUMBER() OVER (ORDER BY id) AS INT) AS n, id, total FROM $parent"
    strict(child, body)
    Seq(
      Seq(s"INSERT INTO $src VALUES (2, 20), (3, 30), (1, 5)"),
      Seq(s"UPDATE $src SET v = v + 1 WHERE id = 3", s"DELETE FROM $src WHERE id = 1")
    ).foreach { changes =>
      changes.foreach(sql)
      Seq(parent, child).foreach(refreshMv)
      assertMvCorrect(child, body)
    }
  }

  it("drops a managed parent together with the view that reads it") {
    val src    = s"default.${prefix}_drop_src"
    val parent = s"${prefix}_drop_totals"
    val child  = s"${prefix}_drop_rollup"
    totals(src, Seq(parent))
    strict(child, rollup(parent))
    sql(s"DROP MATERIALIZED VIEW $parent CASCADE")
    Seq(parent, child).filter(spark.catalog.tableExists) shouldBe empty
  }
}

class ManagedRootDependencyUnsetSpec extends ManagedRootDependencySpec("managed-root-unset", "mrdu", _ => None)
class ManagedRootDependencyFileSpec
    extends ManagedRootDependencySpec("managed-root-file", "mrdf", dir => Some(s"file:$dir/Tables"))
class ManagedRootDependencyLocalSpec
    extends ManagedRootDependencySpec("managed-root-local", "mrdl", dir => Some(s"$dir/Tables"))
class ManagedRootDependencyTripleSlashSpec
    extends ManagedRootDependencySpec("managed-root-triple", "mrdt", dir => Some(s"file://$dir/Tables"))
class ManagedRootDependencySpacedSpec
    extends ManagedRootDependencySpec("managed-root-spaced", "mrds", dir => Some(s"$dir/Lake Tables"))
