package org.openivm.spark.commands

import java.io.File
import java.net.URI
import java.nio.file.Files
import java.util.UUID

import com.fasterxml.jackson.databind.node.ObjectNode
import io.delta.storage.LocalLogStore
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.{DeltaLog, DeltaOperations}
import org.apache.spark.sql.delta.actions.{CommitInfo, Metadata}
import org.apache.spark.sql.delta.util.JsonUtils
import org.openivm.spark.common.{DeltaSourceChanges, DeltaSourcePolicy, FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** Names commits as Fabric's runtime does: Delta's automatic OPTIMIZE becomes the V-Order rewrite that Fabric's
  * auto-compaction commits, and a Manual Update commit takes the name [[FabricRewriteLogStore.manual]] holds.
  */
class FabricRewriteLogStore(conf: Configuration) extends LocalLogStore(conf) {
  override def write(
      path: Path,
      actions: java.util.Iterator[String],
      overwrite: java.lang.Boolean,
      hadoopConf: Configuration
  ): Unit = {
    val named = new java.util.Iterator[String] {
      override def hasNext: Boolean = actions.hasNext
      override def next(): String   = FabricRewriteLogStore.name(actions.next())
    }
    super.write(path, named, overwrite, hadoopConf)
  }
}

private[commands] object FabricRewriteLogStore {
  val VOrderRewrite = "OPTIMIZE_VORDER_FAST_REWRITE"

  @volatile var manual: Option[String] = None

  private def name(line: String): String =
    if (!line.startsWith("{\"commitInfo\"")) line
    else {
      val root      = JsonUtils.mapper.readTree(line)
      val info      = root.get("commitInfo").asInstanceOf[ObjectNode]
      val operation = info.path("operation").asText
      val renamed =
        if (operation == "OPTIMIZE" && info.path("operationParameters").path("auto").asText == "true")
          Some(VOrderRewrite)
        else if (operation == "Manual Update") manual
        else None
      renamed.fold(line) { op =>
        info.put("operation", op)
        if (op == VOrderRewrite || op == "REORG") {
          val params = info.get("operationParameters") match {
            case existing: ObjectNode => existing
            case _                    => info.putObject("operationParameters")
          }
          if (op == "REORG") params.put("applyPurge", "true")
          else params.put("vorder", "true")
        }
        JsonUtils.mapper.writeValueAsString(root)
      }
    }
}

abstract class VOrderViewSpec(slug: String) extends IvmParitySpecBase(slug) with CdfMode {
  protected val hash = "9e1d3c5b7a0f2e4d6c8b1a3f5e7d9c0b"

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey   -> "false",
    "spark.databricks.delta.stats.collect" -> "true",
    "spark.delta.logStore.file.impl"       -> classOf[FabricRewriteLogStore].getName
  )

  protected def guarded(view: String): String =
    spark
      .sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS")
      .head()
      .getAs[String]("outcome")

  protected def create(view: String, body: String): Unit = {
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
        s"REFRESH POLICY INCREMENTAL STRICT AS $body"
    ).collect()
    ()
  }

  protected def lastVersion(view: String): Long = MvCatalog.lookupStored(spark, TableIdentifier(view)).get.lastVersion
}

/** Fabric commits its V-Order compaction of a table as OPTIMIZE_VORDER_FAST_REWRITE: each file it rewrites removed, and
  * its rows added back in new files, every action with dataChange=false. On a view's own table that is maintenance, as
  * OPTIMIZE is, which the view's refreshes and its readers pass over. A commit whose row counts show fewer rows, whose
  * files change data, or whose name is outside the OPTIMIZE family is not.
  */
class VOrderRewriteTargetSpec extends VOrderViewSpec("vorder-rewrite-target") {
  private val same: Option[Long => Long] = Some((n: Long) => n)

  /** Commits, as `operation`, a rewrite of every file of `view`'s table: each file removed with dataChange=false and a
    * copy of it added with `dataChange`. `rows` maps each copy's row count from its original's, or leaves both files
    * without stats. An `auto` rewrite is Fabric's auto-compaction, and `properties` are set in the same commit, as
    * Fabric records the adaptive file size there. Returns the commit's version.
    */
  private def rewrite(
      view: String,
      operation: String = FabricRewriteLogStore.VOrderRewrite,
      rows: Option[Long => Long] = same,
      dataChange: Boolean = false,
      auto: Boolean = false,
      properties: Map[String, String] = Map.empty
  ): Long = {
    val location = mvDataLocation(view)
    val dir      = if (location.startsWith("file:")) new File(new URI(location)) else new File(location)
    val log      = DeltaLog.forTable(spark, location)
    val before   = log.update()
    val txn      = log.startTransaction(None, None)
    val now      = System.currentTimeMillis()
    if (properties.nonEmpty)
      txn.updateMetadata(before.metadata.copy(configuration = before.metadata.configuration ++ properties))
    val files = if (operation.startsWith("VACUUM ")) Nil else before.allFiles.collect().toSeq
    val actions = files.flatMap { file =>
      val count = Option(file.stats).map(JsonUtils.mapper.readTree(_).get("numRecords").asLong)
      count shouldBe defined
      val copy = s"vorder-${UUID.randomUUID()}.parquet"
      Files.copy(new File(dir, file.path).toPath, new File(dir, copy).toPath)
      val removed = file.removeWithTimestamp(now, dataChange = false)
      val stats   = rows.map(f => if (f(count.get) == count.get) file.stats else s"""{"numRecords":${f(count.get)}}""")
      Seq(
        if (rows.isEmpty) removed.copy(stats = null) else removed,
        file.copy(path = copy, modificationTime = now, dataChange = dataChange, stats = stats.orNull)
      )
    }
    if (auto) txn.commit(actions, DeltaOperations.Optimize(Nil, auto = true))
    else {
      FabricRewriteLogStore.manual = Some(operation)
      try txn.commit(actions, DeltaOperations.ManualUpdate)
      finally FabricRewriteLogStore.manual = None
    }
  }

  it("keeps STRICT views incremental across PURGE and other proven maintenance commits") {
    val src = "vrt_purge_src"
    sql(s"CREATE TABLE $src (k INT, v INT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1,10),(1,20),(2,30)")
    val views = Seq(
      ("vrt_purge_window", s"SELECT k,v,SUM(v) OVER (PARTITION BY k) AS total FROM $src", None),
      ("vrt_purge_group", s"SELECT k,SUM(v) AS total,COUNT(*) AS n FROM $src GROUP BY k", None),
      ("vrt_purge_project", s"SELECT k,v FROM $src", None),
      (
        "vrt_purge_local",
        s"SELECT k,v FROM $src",
        Some(s"SELECT k,v FROM $src WITH ('changeFeedMode'='log','skipChangeCommits'='false')")
      )
    )
    views.foreach { case (name, query, local) => create(name, local.getOrElse(query)) }
    val local = MvCatalog.lookupStored(spark, TableIdentifier("vrt_purge_local")).get
    local.properties should contain key DeltaSourcePolicy.Property
    val adaptive = DeltaSourceChanges.AdaptiveFileSize
    val commits = Seq(
      "OPTIMIZE"    -> Map.empty[String, String],
      "OPTIMIZE"    -> Map(adaptive -> "128m"),
      "REORG"       -> Map.empty[String, String],
      "REORG"       -> Map(adaptive -> "256m"),
      "VACUUM END"  -> Map.empty[String, String]
    )
    commits.zipWithIndex.foreach { case ((operation, properties), i) =>
      sql(s"INSERT INTO $src VALUES (1,${40 + i})")
      views.foreach { case (name, query, _) =>
        withClue(s"$name after $operation (metadata: ${properties.nonEmpty}): ") {
          val log     = DeltaLog.forTable(spark, mvDataLocation(name))
          val before  = log.update()
          val version = rewrite(name, operation = operation, properties = properties)
          val actions = log.getChanges(version, failOnDataLoss = true).next()._2
          DeltaSourceChanges.preservesSnapshot(before.metadata, actions) shouldBe true
          DeltaInputRefresh.provesTargetInterval(log, before.version, version, None, Some(before)) shouldBe true
          guarded(name) shouldBe "incremental_executed"
          assertMvCorrect(name, query)
        }
      }
    }

    val name    = "vrt_purge_local"
    val log     = DeltaLog.forTable(spark, mvDataLocation(name))
    val before  = log.update()
    val version = rewrite(name, operation = "VACUUM END", properties = Map(adaptive -> "512m"))
    val actions = log.getChanges(version, failOnDataLoss = true).next()._2
    DeltaSourceChanges.preservesSnapshot(before.metadata, actions) shouldBe false
    DeltaInputRefresh.provesTargetInterval(log, before.version, version, None, Some(before)) shouldBe false
  }

  it("keeps a STRICT view and its reader incremental across Fabric's V-Order rewrites of the view's table") {
    val upBody   = "SELECT k, SUM(v) AS total, COUNT(*) AS n FROM vrt_src GROUP BY k"
    val downBody = "SELECT SUM(total) AS grand, SUM(n) AS cnt FROM vrt_up"
    sql("CREATE TABLE vrt_src (k INT, v BIGINT) USING DELTA")
    sql("INSERT INTO vrt_src VALUES (1, 10), (2, 20)")
    sql("INSERT INTO vrt_src VALUES (3, 30)")
    create("vrt_up", upBody)
    create("vrt_down", downBody)
    sql("INSERT INTO vrt_src VALUES (1, 5), (4, 40)")
    guarded("vrt_up") shouldBe "incremental_executed"
    guarded("vrt_down") shouldBe "incremental_executed"

    // Its reader passes over the rewrite as maintenance before the view refreshes, and the view proves it too.
    rewrite("vrt_up")
    guarded("vrt_down") shouldBe "noop_fast_exit"
    assertMvCorrect("vrt_down", downBody)
    guarded("vrt_up") shouldBe "no_pending_deltas"

    // Fabric's auto-compaction, right after the view's own write, also records the adaptive file size.
    sql("INSERT INTO vrt_src VALUES (2, 2), (5, 50)")
    guarded("vrt_up") shouldBe "incremental_executed"
    val written = lastVersion("vrt_up")
    mvDataVersion("vrt_up") shouldBe written
    val adaptive = "delta.targetFileSize.adaptive"
    rewrite("vrt_up", auto = true, properties = Map(adaptive -> "128m")) shouldBe written + 1
    val log         = DeltaLog.forTable(spark, mvDataLocation("vrt_up"))
    val (at, shape) = log.getChanges(written + 1, failOnDataLoss = true).next()
    at shouldBe written + 1
    shape.collect { case i: CommitInfo => i.operation -> i.operationParameters.get("auto") } shouldBe
      Seq(FabricRewriteLogStore.VOrderRewrite -> Some("true"))
    shape.collect { case m: Metadata => m.configuration } shouldBe
      Seq(log.getSnapshotAt(written).metadata.configuration + (adaptive -> "128m"))
    guarded("vrt_down") shouldBe "incremental_executed"
    sql("INSERT INTO vrt_src VALUES (3, 3), (6, 60)")
    guarded("vrt_up") shouldBe "incremental_executed"
    lastVersion("vrt_up") should be > written + 1
    guarded("vrt_down") shouldBe "incremental_executed"
    assertMvCorrect("vrt_up", upBody)
    assertMvCorrect("vrt_down", downBody)
  }

  it("keeps a view incremental across a rewrite whose files record no row counts, under either name") {
    Seq("vrt_bare" -> "OPTIMIZE", "vrt_bare_vo" -> FabricRewriteLogStore.VOrderRewrite).foreach {
      case (view, operation) =>
        withClue(operation) {
          val body = s"SELECT k, SUM(v) AS total FROM ${view}_src GROUP BY k"
          sql(s"CREATE TABLE ${view}_src (k INT, v BIGINT) USING DELTA")
          sql(s"INSERT INTO ${view}_src VALUES (1, 10), (2, 20)")
          create(view, body)
          rewrite(view, operation, rows = None)
          sql(s"INSERT INTO ${view}_src VALUES (3, 30)")
          guarded(view) shouldBe "incremental_executed"
          assertMvCorrect(view, body)
        }
    }
  }

  it("refuses a rewrite that loses rows, changes data or is named outside the OPTIMIZE family") {
    val fewer: Option[Long => Long] = Some((n: Long) => n - 1L)
    Seq(
      ("vrt_fewer", FabricRewriteLogStore.VOrderRewrite, fewer, false),
      ("vrt_fewer_opt", "OPTIMIZE", fewer, false),
      ("vrt_changed", FabricRewriteLogStore.VOrderRewrite, same, true),
      ("vrt_named", "VORDER_FAST_REWRITE", same, false)
    ).foreach { case (view, operation, rows, dataChange) =>
      withClue(view) {
        val body = s"SELECT k, SUM(v) AS total FROM ${view}_src GROUP BY k"
        sql(s"CREATE TABLE ${view}_src (k INT, v BIGINT) USING DELTA")
        sql(s"INSERT INTO ${view}_src VALUES (1, 10), (2, 20)")
        create(view, body)
        val before = lastVersion(view)
        rewrite(view, operation, rows, dataChange)
        sql(s"INSERT INTO ${view}_src VALUES (3, 30)")
        val refused = intercept[IllegalStateException](guarded(view)).getMessage
        refused should include("state_lag")
        refused should include(s"($operation)")
        lastVersion(view) shouldBe before
      }
    }
  }
}

/** Fabric's auto-compaction commits the same V-Order rewrite with auto=true, inside the writer, right after a write
  * leaves enough small files. Each refresh of the view is followed by one here, which the next refresh and the view's
  * reader both pass over.
  */
class VOrderAutoCompactTargetSpec extends VOrderViewSpec("vorder-auto-compact") {
  override protected def extraSparkConf: Map[String, String] = super.extraSparkConf ++ Map(
    FeatureGate.DeltaAutoCompactKey                  -> "true",
    "spark.databricks.delta.autoCompact.minNumFiles" -> "1",
    "spark.sql.shuffle.partitions"                   -> "4",
    "spark.sql.files.openCostInBytes"                -> "1024",
    "spark.sql.files.maxPartitionBytes"              -> "1024"
  )

  override def beforeAll(): Unit = {
    super.beforeAll()
    spark.conf.unset("spark.databricks.delta.autoCompact.enabled")
  }

  // Fabric's automatic rewrites of the view's table after version `from`.
  private def autoRewrites(view: String, from: Long): Int = {
    val log = DeltaLog.forTable(spark, mvDataLocation(view))
    log
      .getChanges(from + 1L, failOnDataLoss = true)
      .flatMap(_._2)
      .count {
        case info: CommitInfo =>
          info.operation == FabricRewriteLogStore.VOrderRewrite && info.operationParameters.get("auto").contains("true")
        case _ => false
      }
  }

  it("keeps a STRICT view and its reader incremental and exact across auto-compaction after each refresh write") {
    val upBody   = "SELECT k, SUM(v) AS total, COUNT(*) AS n FROM vac_src GROUP BY k"
    val downBody = "SELECT SUM(total) AS grand, SUM(n) AS cnt FROM vac_up"
    sql("CREATE TABLE vac_src (k INT, v BIGINT) USING DELTA")
    sql("INSERT INTO vac_src SELECT CAST(id % 16 AS INT), id FROM range(0, 64, 1, 4)")
    create("vac_up", upBody)
    create("vac_down", downBody)
    (1 to 3).foreach { round =>
      withClue(s"round $round") {
        val up = lastVersion("vac_up")
        // New groups, so the refresh adds a file beside the view's and auto-compaction has two to rewrite: a write of
        // changed groups rewrites the one file it touches as one file, sized by its bytes.
        sql(
          s"INSERT INTO vac_src SELECT CAST(16 * $round + id % 16 AS INT), id " +
            s"FROM range(${64 * round}, ${64 * round + 64}, 1, 4)"
        )
        guarded("vac_up") shouldBe "incremental_executed"
        autoRewrites("vac_up", up) should be > 0
        guarded("vac_down") shouldBe "incremental_executed"
        assertMvCorrect("vac_up", upBody)
        assertMvCorrect("vac_down", downBody)
      }
    }
  }
}
