package org.openivm.spark.common.rocksdb

import org.apache.hadoop.fs.{LocalFileSystem, Path}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.commands.CreatePublicationMutex
import org.openivm.spark.common.{DeltaTableVersion, FeatureGate, MvCatalog}

import java.util.concurrent.atomic.{AtomicInteger, AtomicReference}
import scala.concurrent.duration._
import scala.util.{Failure, Success, Try}

private[rocksdb] object Issue253DeleteFault {
  private val armed = new AtomicReference[Option[(String, Boolean, Boolean)]](None)

  def failNextDelete(path: Path, deleteBeforeReturningFalse: Boolean): Unit =
    arm(path, deleteBeforeReturningFalse, stop = false)

  /** Deletes the path and then fails, as a driver that stops right after the delete. */
  def stopAfterNextDelete(path: Path): Unit = arm(path, delete = true, stop = true)

  private def arm(path: Path, delete: Boolean, stop: Boolean): Unit =
    armed.set(Some((path.toUri.normalize().getPath.stripSuffix("/"), delete, stop)))

  def disarm(): Unit = armed.set(None)

  def trip(path: Path): Option[(Boolean, Boolean)] = {
    val current = armed.get()
    current.filter(_._1 == path.toUri.normalize().getPath.stripSuffix("/")).flatMap { fault =>
      if (armed.compareAndSet(current, None)) Some(fault._2 -> fault._3) else None
    }
  }
}

class Issue253FailingLocalFileSystem extends LocalFileSystem {
  override def delete(path: Path, recursive: Boolean): Boolean =
    Issue253DeleteFault.trip(path) match {
      case Some((deleteFirst, stop)) =>
        if (deleteFirst) super.delete(path, recursive)
        if (stop) throw new java.io.IOException(s"Stopped after deleting $path")
        false
      case None => super.delete(path, recursive)
    }
}

class StateSyncIssue253CreateLifecycleSpec extends StateSyncLostCreateSpec("state-sync-issue253-create-lifecycle") {
  override protected def extraSparkConf: Map[String, String] =
    super.extraSparkConf ++ Map(
      "spark.hadoop.fs.file.impl"               -> classOf[Issue253FailingLocalFileSystem].getName,
      "spark.hadoop.fs.file.impl.disable.cache" -> "true"
    )

  private val Published = "published by an earlier materialized view"

  private def create(view: String, query: String): Unit =
    sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $query").collect()

  private def generation(location: String): (String, Long) = {
    val target = DeltaTableVersion.requireSnapshot(spark, location)
    target.metadata.id -> target.version
  }

  private def rows(location: String): Seq[String] =
    spark.read.format("delta").load(location).collect().map(_.toString).sorted.toSeq

  private def orphanCompleted(view: String): Path = {
    val meta = MvCatalog.lookup(spark, TableIdentifier(view)).getOrElse(fail(s"Missing MV $view"))
    val path = new Path(meta.location)
    if (meta.usesBackingDataTable) {
      sql(s"DROP VIEW $view").collect()
      sql(s"DROP TABLE ${view}__ivm_data").collect()
    } else sql(s"DROP TABLE $view").collect()

    coldStart()
    MvCatalog.lookup(spark, meta.name) shouldBe Some(meta)
    val (recordRemoval, _) = OpenIvmStateSync.prepareDropBackup(spark)
    MvCatalog.removeStored(spark, meta.name)
    recordRemoval()
    MvCatalog.lookupReadOnly(spark, TableIdentifier(view)) shouldBe empty
    spark.catalog.tableExists(view) shouldBe false
    val fs = path.getFileSystem(spark.sessionState.newHadoopConf())
    fs.exists(path) shouldBe true
    path
  }

  private def errorText(error: Throwable): String =
    Iterator
      .iterate(error)(_.getCause)
      .takeWhile(_ != null)
      .map(e => s"${e.getClass.getName}: ${Option(e.getMessage).getOrElse("")}")
      .mkString("\n")

  private def refusedUnchanged(view: String, path: Path, query: String): String = {
    val before     = generation(path.toString)
    val beforeRows = rows(path.toString)
    val outcome    = Try(create(view, query))
    val registered = MvCatalog.lookupReadOnly(spark, TableIdentifier(view)).isDefined
    val exists     = spark.catalog.tableExists(view)
    val unchanged  = generation(path.toString) == before && rows(path.toString) == beforeRows
    outcome match {
      case Failure(error) if !registered && !exists && unchanged && errorText(error).contains(Published) =>
        "refused without mutation"
      case Failure(error) =>
        s"$view refusal: registered=$registered relation=$exists unchanged=$unchanged; ${errorText(error)}"
      case Success(_) =>
        val visible = if (exists) spark.table(view).collect().map(_.toString).sorted.mkString(", ") else "<missing>"
        s"$view adopted a published orphan: registered=$registered rows=[$visible]"
    }
  }

  // A cold restart is a new driver process, which has no memory of this one's failed CREATE publications.
  private def forgetFailedPublications(): Unit = {
    val field = CreatePublicationMutex.getClass.getDeclaredFields.find(_.getName.endsWith("locks")).get
    field.setAccessible(true)
    field.get(CreatePublicationMutex).asInstanceOf[java.util.Map[_, _]].clear()
  }

  private def awaitBackups(): Unit = {
    val deadline = 30.seconds.fromNow
    while (!OpenIvmStateSync.allBackupStatesIdleForTesting && deadline.hasTimeLeft()) Thread.sleep(20L)
    OpenIvmStateSync.allBackupStatesIdleForTesting shouldBe true
  }

  it("refuses an orphan whose CREATE an async backup published before a cold restart") {
    val view   = "i253_async_published"
    val source = "default.i253_async_published_src"
    val query  = s"SELECT id, v FROM $source"
    sql(s"CREATE TABLE $source USING DELTA AS SELECT * FROM VALUES (1, 'old') AS t(id, v)").collect()
    spark.conf.set(FeatureGate.StateSyncAsyncEnabledKey, "true")
    try {
      create(view, query)
      awaitBackups()
    } finally spark.conf.set(FeatureGate.StateSyncAsyncEnabledKey, "false")
    coldStart()
    MvCatalog.lookup(spark, TableIdentifier(view)) should not be empty
    sql(s"INSERT INTO $source VALUES (2, 'new')").collect()
    val path = orphanCompleted(view)

    refusedUnchanged(view, path, query) shouldBe "refused without mutation"
    remove(path)
    create(view, query)
    assertMvCorrect(view, query)
  }

  it("refuses completed direct and backed orphans for matching, changed, and changed-schema declarations") {
    val direct = Seq("same", "changed", "schema").map { kind =>
      val view   = s"i253_direct_$kind"
      val source = s"default.${view}_int"
      val old    = s"SELECT id, v FROM $source"
      val next = kind match {
        case "same"    => old
        case "changed" => s"SELECT id, UPPER(v) AS v FROM $source"
        case _         => s"SELECT id, v, id * 10 AS w FROM $source"
      }
      sql(s"CREATE TABLE $source USING DELTA AS SELECT * FROM VALUES (1, 'old') AS t(id, v)").collect()
      create(view, old)
      sql(s"INSERT INTO $source VALUES (2, 'new')").collect()
      refusedUnchanged(view, orphanCompleted(view), next)
    }
    val backed = Seq("same", "changed", "schema").map { kind =>
      val view   = s"i253_backed_$kind"
      val source = s"default.${view}_int"
      val old    = s"SELECT id, SUM(v) AS total FROM $source GROUP BY id"
      val next = kind match {
        case "same"    => old
        case "changed" => s"SELECT id, SUM(v) AS total FROM $source WHERE v > 10 GROUP BY id"
        case _         => s"SELECT id, SUM(v) AS total, COUNT(*) AS n FROM $source GROUP BY id"
      }
      sql(s"CREATE TABLE $source USING DELTA AS SELECT * FROM VALUES (1, 10), (1, 20) AS t(id, v)").collect()
      create(view, old)
      sql(s"INSERT INTO $source VALUES (2, 40)").collect()
      refusedUnchanged(view, orphanCompleted(view), next)
    }
    val unexpected = (direct ++ backed).filterNot(_ == "refused without mutation")
    withClue(unexpected.mkString("\n")) { unexpected shouldBe empty }
  }

  it("reuses the rows of a first CREATE whose sync or async publication failed, after a cold restart") {
    val directSource = "default.i253_lost_direct_int"
    val directQuery  = s"SELECT id, v FROM $directSource"
    val backedSource = "default.i253_lost_backed_int"
    val backedQuery  = s"SELECT id, SUM(v) AS total FROM $backedSource GROUP BY id"
    sql(s"CREATE TABLE $directSource USING DELTA AS SELECT * FROM VALUES (1, 'old') AS t(id, v)").collect()
    sql(s"CREATE TABLE $backedSource USING DELTA AS SELECT * FROM VALUES (1, 10), (1, 20) AS t(id, v)").collect()
    create("i253_lost_seed", directQuery)

    val failed = new AtomicInteger()
    OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting { () =>
      failed.incrementAndGet()
      throw new java.io.IOException("injected sync publication failure")
    }
    try intercept[Exception](create("i253_lost_direct", directQuery))
    finally OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(null)
    failed.get() should be > 0
    losePublication(create("i253_lost_backed", backedQuery))
    val locations = Seq("i253_lost_direct", "i253_lost_backed").map(view => view -> mvDataLocation(view)).toMap
    val loaded    = locations.map { case (view, location) => view -> generation(location) }

    forgetFailedPublications()
    coldStart()
    locations.keys.foreach(view => MvCatalog.lookupReadOnly(spark, TableIdentifier(view)) shouldBe empty)
    sql("DROP TABLE i253_lost_direct").collect()
    sql("DROP VIEW i253_lost_backed").collect()
    sql(s"INSERT INTO $directSource VALUES (2, 'new')").collect()
    sql(s"INSERT INTO $backedSource VALUES (2, 40)").collect()

    create("i253_lost_direct", directQuery)
    create("i253_lost_backed", backedQuery)
    locations.foreach { case (view, location) => generation(location) shouldBe loaded(view) }
    assertMvCorrect("i253_lost_direct", "SELECT * FROM VALUES (1, 'old') AS t(id, v)")
    assertMvCorrect("i253_lost_backed", "SELECT * FROM VALUES (1, 30L) AS t(id, total)")
    refreshMv("i253_lost_direct")
    refreshMv("i253_lost_backed")
    assertMvCorrect("i253_lost_direct", directQuery)
    assertMvCorrect("i253_lost_backed", backedQuery)
  }

  private def failDropAndRetry(
      view: String,
      source: String,
      query: String,
      createSourceAs: String,
      appendValues: String
  ): Unit = {
    sql(s"CREATE TABLE $source USING DELTA AS $createSourceAs").collect()
    create(view, query)
    val meta       = MvCatalog.lookup(spark, TableIdentifier(view)).getOrElse(fail(s"Missing MV $view"))
    val path       = new Path(meta.location)
    val fs         = path.getFileSystem(spark.sessionState.newHadoopConf())
    val before     = generation(path.toString)
    val beforeRows = rows(path.toString)

    Issue253DeleteFault.failNextDelete(path, deleteBeforeReturningFalse = false)
    try {
      val failure = intercept[Exception](sql(s"DROP MATERIALIZED VIEW $view").collect())
      errorText(failure) should include("registration retained")
    } finally Issue253DeleteFault.disarm()

    MvCatalog.lookupReadOnly(spark, TableIdentifier(view)) should not be empty
    spark.catalog.tableExists(view) shouldBe true
    if (meta.usesBackingDataTable) spark.catalog.tableExists(s"${view}__ivm_data") shouldBe true
    fs.exists(path) shouldBe true
    generation(path.toString) shouldBe before
    rows(path.toString) shouldBe beforeRows

    sql(s"INSERT INTO $source VALUES $appendValues").collect()
    Issue253DeleteFault.failNextDelete(path, deleteBeforeReturningFalse = true)
    try sql(s"DROP MATERIALIZED VIEW $view").collect()
    finally Issue253DeleteFault.disarm()

    MvCatalog.lookupReadOnly(spark, TableIdentifier(view)) shouldBe empty
    fs.exists(path) shouldBe false
    create(view, query)
    assertMvCorrect(view, query)
  }

  private def stopDropAfterDeletion(
      view: String,
      source: String,
      query: String,
      createSourceAs: String,
      backed: Boolean
  ): Unit = {
    sql(s"CREATE TABLE $source USING DELTA AS $createSourceAs").collect()
    create(view, query)
    val meta = MvCatalog.lookup(spark, TableIdentifier(view)).getOrElse(fail(s"Missing MV $view"))
    meta.usesBackingDataTable shouldBe backed
    val path = new Path(meta.location)

    Issue253DeleteFault.stopAfterNextDelete(path)
    try errorText(intercept[Exception](sql(s"DROP MATERIALIZED VIEW $view").collect())) should include("Stopped after")
    finally Issue253DeleteFault.disarm()
    path.getFileSystem(spark.sessionState.newHadoopConf()).exists(path) shouldBe false
    // Spark 4.1 answers spark.catalog.tableExists by analyzing the relation, which fails without its storage.
    spark.sessionState.catalog.tableExists(TableIdentifier(if (backed) s"${view}__ivm_data" else view)) shouldBe true

    sql(s"DROP MATERIALIZED VIEW $view").collect()
    MvCatalog.lookupReadOnly(spark, TableIdentifier(view)) shouldBe empty
    spark.catalog.tableExists(view) shouldBe false
    spark.catalog.tableExists(s"${view}__ivm_data") shouldBe false
    create(view, query)
    assertMvCorrect(view, query)
  }

  it("retries direct and backed DROPs that stopped after deleting the owned storage") {
    val directSource = "default.i253_stop_direct_int"
    stopDropAfterDeletion(
      "i253_stop_direct",
      directSource,
      s"SELECT id, v FROM $directSource",
      "SELECT * FROM VALUES (1, 'old') AS t(id, v)",
      backed = false
    )
    val backedSource = "default.i253_stop_backed_int"
    stopDropAfterDeletion(
      "i253_stop_backed",
      backedSource,
      s"SELECT id, SUM(v) AS total FROM $backedSource GROUP BY id",
      "SELECT * FROM VALUES (1, 10), (1, 20) AS t(id, v)",
      backed = true
    )
  }

  it("retains direct and backed registrations when deletion returns false and the owned path remains") {
    val directSource = "default.i253_drop_direct_int"
    failDropAndRetry(
      "i253_drop_direct",
      directSource,
      s"SELECT id, v FROM $directSource",
      "SELECT * FROM VALUES (1, 'old') AS t(id, v)",
      "(2, 'new')"
    )
    val backedSource = "default.i253_drop_backed_int"
    failDropAndRetry(
      "i253_drop_backed",
      backedSource,
      s"SELECT id, SUM(v) AS total FROM $backedSource GROUP BY id",
      "SELECT * FROM VALUES (1, 10), (1, 20) AS t(id, v)",
      "(2, 50)"
    )
  }

  it("refuses a published Delta-catalog orphan and reuses one that stopped before publication") {
    val saved = spark.conf.getOption(FeatureGate.CatalogBackendKey)
    spark.conf.set(FeatureGate.CatalogBackendKey, "delta")
    try {
      val source = "default.i253_delta_catalog_src"
      val query  = s"SELECT id, v FROM $source"
      sql(s"CREATE TABLE $source USING DELTA AS SELECT * FROM VALUES (1, 'old') AS t(id, v)").collect()
      val results = Seq("i253_delta_published", "i253_delta_interrupted").map { view =>
        create(view, query)
        val meta = MvCatalog.lookup(spark, TableIdentifier(view)).getOrElse(fail(s"Missing MV $view"))
        sql(s"DROP TABLE $view").collect()
        MvCatalog.removeStored(spark, meta.name)
        view -> new Path(meta.location)
      }
      sql(s"INSERT INTO $source VALUES (2, 'new')").collect()

      val (published, publishedPath) = results.head
      refusedUnchanged(published, publishedPath, query) shouldBe "refused without mutation"

      // A driver that stopped after the proof and before the marker leaves no publication record.
      val (interrupted, interruptedPath) = results(1)
      val loaded                         = generation(interruptedPath.toString)
      remove(new Path(interruptedPath, "_openivm-create-published-v1"))
      create(interrupted, query)
      generation(interruptedPath.toString) shouldBe loaded
      assertMvCorrect(interrupted, "SELECT * FROM VALUES (1, 'old') AS t(id, v)")
      refreshMv(interrupted)
      assertMvCorrect(interrupted, query)
    } finally
      saved.fold(spark.conf.unset(FeatureGate.CatalogBackendKey))(spark.conf.set(FeatureGate.CatalogBackendKey, _))
  }
}
