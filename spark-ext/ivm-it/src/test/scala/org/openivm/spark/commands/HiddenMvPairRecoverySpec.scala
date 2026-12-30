package org.openivm.spark.commands

import java.nio.file.{Files, Paths}
import java.util.concurrent.{Callable, CountDownLatch, ExecutionException, FutureTask, TimeUnit}

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.{AnalysisException, DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.catalog.{CatalogStorageFormat, CatalogTable, CatalogTableType}
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.types.StructType
import org.openivm.spark.common.{
  CdfWatermarkCatalog,
  ChangeWatermark,
  FeatureGate,
  MvCatalog,
  RefreshPolicy,
  RewriteLineage,
  StagingCatalog
}
import org.scalatest.funspec.AnyFunSpec

object HiddenMvPairRecoveryDriver {
  val coreSql = "SELECT id, SUM(amount) AS total FROM hpr_source GROUP BY id"
  val parentSql = s"WITH core AS ($coreSql) SELECT id, total, current_timestamp() AS tick FROM core " +
    "WHERE total > dayofmonth(current_date())"

  def session(root: java.nio.file.Path, profile: Boolean = false, managedParent: Boolean = false): SparkSession = {
    val builder = SparkSession
      .builder()
      .master("local[1]")
      .appName("hidden-pair-recovery")
      .config("spark.ui.enabled", "false")
      .config("spark.sql.shuffle.partitions", "1")
      .config(
        "spark.sql.extensions",
        "io.delta.sql.DeltaSparkSessionExtension,org.openivm.spark.OpenIvmSparkExtensions"
      )
      .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
      .config("spark.openivm.enabled", "true")
      .config("spark.openivm.changeFeed.mode", "cdf")
      .config(FeatureGate.ProfileRefreshKey, profile.toString)
      .config("spark.sql.warehouse.dir", root.resolve("warehouse").toString)
      .config(FeatureGate.StatePathKey, root.resolve("state").toString)
    if (managedParent) {
      builder.config("spark.openivm.managedTablesRoot", root.resolve("Tables").toString)
      builder.config("spark.hadoop.fs.file.impl", classOf[ManagedCreateDiscoveryDisk].getName)
      builder.config("spark.hadoop.fs.file.impl.disable.cache", "true")
    }
    val spark = builder.getOrCreate()
    MvCatalog.ensureTables(spark)
    CdfWatermarkCatalog.ensureTables(spark)
    StagingCatalog.ensureTables(spark)
    spark
  }

  def main(args: Array[String]): Unit = run(args, publicParent = false)

  def run(
      args: Array[String],
      publicParent: Boolean,
      profile: Boolean = false,
      managedParent: Boolean = false,
      beforeCrash: SparkSession => Unit = _ => ()
  ): Unit = {
    val root  = Paths.get(args(0))
    val phase = args(1)
    val stop  = args(2)
    val spark = session(root, profile = profile, managedParent = managedParent)
    try {
      val sourcePath = root.resolve("source").toUri.toString
      if (phase == "crash") {
        spark.sql(
          s"CREATE TABLE hpr_source (id INT, amount BIGINT) USING DELTA LOCATION '$sourcePath' " +
            "TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')"
        )
        spark.sql("INSERT INTO hpr_source VALUES (1, 10), (1, 20), (2, 5)")
      } else spark.sql(s"CREATE TABLE hpr_source USING DELTA LOCATION '$sourcePath'")
      val parent = TableIdentifier("hpr_parent", Some("default"))
      val child  = TableIdentifier("hpr_child", Some("default"))
      val parentPath =
        if (publicParent) MvCommandHelper.mvLocation(spark, parent)
        else root.resolve("parent").toUri.toString
      val childPath   = root.resolve("child").toUri.toString
      val managedRoot = ReservedCreate.managedStagingRoot(spark, parent.database, parentPath)
      require(managedRoot.isDefined == managedParent, "Managed parent did not resolve the managed staging root")
      val pair = ReservedCreate.reserveDiscoverablePair(spark, parentSql, parentPath, childPath, managedRoot)
      def requireUndiscovered(): Unit = {
        val path = new Path(parentPath)
        require(
          !path.getFileSystem(spark.sessionState.newHadoopConf()).exists(path),
          "Parent appeared under Tables before promotion"
        )
        require(!spark.catalog.tableExists("default.hpr_parent"), "Parent was catalog-visible before promotion")
        require(
          ReservedCreate.loadManagedDiscovery(spark, parentPath, managedRoot.get).contains(pair),
          "No recoverable managed CREATE intent before promotion"
        )
      }
      if (managedParent && phase == "crash") requireUndiscovered()
      if (managedParent && phase == "recover" && stop == "parent-written") {
        // Fabric can register the physical name as soon as the staged directory is promoted.
        spark.sessionState.catalog.createTable(
          CatalogTable(
            identifier = parent,
            tableType = CatalogTableType.MANAGED,
            storage = CatalogStorageFormat.empty.copy(locationUri = Some(new Path(parentPath).toUri)),
            schema = new StructType(),
            provider = Some("delta"),
            properties = Map("trident.autodiscovered.table" -> "true")
          ),
          ignoreIfExists = false,
          validateLocation = false
        )
      }
      def halt(point: String): Unit = if (phase == "crash" && stop == point) {
        beforeCrash(spark)
        Runtime.getRuntime.halt(73)
      }
      if (managedParent && phase == "crash" && stop == "parent-interrupted") {
        // The reserved-files receipt follows the data write but precedes the Delta commit on both runtimes.
        ManagedCreateDiscoveryDisk.onRename = path =>
          if (path.getName == s"${pair.parent.writeToken}.files") {
            requireUndiscovered()
            halt("parent-interrupted")
          }
      }
      halt("reserved")
      val operation = RewriteLineage.sha256Utf8(pair.binding)
      if (ReservedCreate.recoverInput(spark, pair, operation).isEmpty) {
        val plan                   = spark.sql(coreSql).queryExecution.analyzed
        val (names, schemas, _, _) = MvCommandHelper.collectSourceSchemas(plan)
        val cut                    = CdfCreateSnapshots.capture(spark, names, schemas, Nil, plan)
        ReservedCreate.recordInput(
          spark,
          pair,
          ReservedCreate.PairInput(
            operation,
            -1L,
            -1L,
            cut.properties(CdfCreateSnapshots.Property),
            cut.sources.map(s => s.name -> s.schema.json).toMap,
            1700000000000000L
          )
        )
        spark.sql("INSERT INTO hpr_source VALUES (1, 7), (3, 99)")
      }
      halt("inputs")
      val input  = ReservedCreate.recoverInput(spark, pair, operation).get
      val cut    = CdfCreateSnapshots.fromJournal(input.sourceCut, input.schemas)
      val target = HiddenMvTarget.Target(parent, child, pair, inputOperation = Some(operation))
      def exact(actual: DataFrame, expected: DataFrame): Unit =
        require(
          actual.exceptAll(expected).count() == 0L && expected.exceptAll(actual).count() == 0L,
          "Recovered pair rows differ from its journaled input and clock"
        )
      def command(session: SparkSession, ifNotExists: Boolean): CreateMaterializedViewCommand =
        CreateMaterializedViewCommand(
          parent,
          session.sessionState.sqlParser.parseQuery(parentSql),
          Map.empty,
          ifNotExists,
          Some("delta"),
          parentSql,
          refreshPolicy = RefreshPolicy.IncrementalStrict,
          inputDefaults = false
        )
      val competing = new CountDownLatch(1)
      val competitor = new FutureTask(new Callable[Unit] {
        override def call(): Unit = {
          val session = spark.newSession()
          val create  = command(session, ifNotExists = false)
          competing.countDown()
          create.run(session)
          ()
        }
      })
      HiddenMvTarget.withOwner(spark, target, input.clockMicros) {
        val token = HiddenMvTarget(spark, target) {
          if (MvCatalog.lookupStored(spark, child).isEmpty) {
            CommandConcurrencyInjection.withAfterCreateDataWrite(halt("child-write")) {
              CreateMaterializedViewCommand(
                child,
                spark.sessionState.sqlParser.parseQuery(coreSql),
                target.properties,
                ifNotExists = true,
                Some("delta"),
                coreSql,
                refreshPolicy = RefreshPolicy.IncrementalStrict,
                inputDefaults = false
              ).run(spark)
            }
          }
          halt("child-published")
          val meta = MvCatalog.lookupStored(spark, child).get
          require(meta.refreshPolicy == RefreshPolicy.IncrementalStrict, "Private core lost STRICT policy")
          exact(
            HiddenMvTarget.rows(spark, child, meta.lastVersion),
            cut.initialRows(spark, spark.sql(coreSql).queryExecution.analyzed)
          )
          val parentLog = DeltaLog.forTable(spark, new Path(pair.parent.path))
          val before    = parentLog.update()
          val token =
            if (before.version < 0L) HiddenMvTarget.consumption(spark, child, input.clockMicros)
            else before.metadata.configuration(ReservedCreate.ConsumedKey)
          val consumed = ReservedCreate.recoverConsumption(spark, pair, token)
          require(consumed.input == operation, "Recovered parent consumed a different input operation")
          halt("consumed")
          val plan  = spark.sql(parentSql).queryExecution.analyzed
          val split = ClockFreeCore.split(spark, parentSql, plan).get
          if (!publicParent && before.version < 0L)
            ReservedCreate.write(
              spark,
              pair.parent.path,
              HiddenMvTarget.parentRows(spark, child, split, token),
              Map(CreateCommitReceipt.TokenKey -> pair.parent.writeToken),
              Nil,
              Nil,
              Set.empty,
              pair.binding,
              "",
              Some(pair),
              Some(token)
            )
          if (!publicParent) halt("parent-written")
          token
        }
        val plan = spark.sql(parentSql).queryExecution.analyzed
        if (publicParent) {
          val split = ClockFreeCore.split(spark, parentSql, plan).get
          HiddenMvParent.publishCreate(spark, parent, parentSql, split, token) {
            CommandConcurrencyInjection.withBeforeCreateDataWrite {
              if (managedParent) {
                requireUndiscovered()
                halt("before-parent-staging")
              }
            } {
              CommandConcurrencyInjection.withBeforeManagedPromotion {
                if (managedParent) {
                  requireUndiscovered()
                  halt("parent-staged")
                  if (phase == "crash" && stop == "concurrent") {
                    val thread = new Thread(competitor)
                    thread.setDaemon(true)
                    thread.start()
                    require(competing.await(30, TimeUnit.SECONDS), "Competing CREATE did not start")
                  }
                }
              } {
                CommandConcurrencyInjection.withAfterCreateDataWrite {
                  if (managedParent && phase == "crash" && stop == "parent-written") {
                    val receipt = CreateCommitReceipt.read(spark, parentPath, pair.parent.writeToken)
                    Files.writeString(root.resolve("promoted-commit"), receipt.commits.head)
                  }
                  halt("parent-written")
                } {
                  command(spark, ifNotExists = true).run(spark)
                }
              }
            }
          }
          halt("parent-published")
          val meta = MvCatalog.lookupStored(spark, parent).get
          require(
            meta.properties(ReservedCreate.ConsumedKey) == token &&
              meta.properties(HiddenMvParent.PairKey) == pair.token &&
              meta.changeWatermarks == cut.versions.map { case (source, version) =>
                source -> ChangeWatermark.DeltaVersion(version)
              },
            "Recovered parent metadata differs from its consumed input cut"
          )
        }
        val committed = DeltaLog.forTable(spark, new Path(pair.parent.path)).update()
        require(
          committed.version == 0L && committed.metadata.id == pair.parent.tableId,
          "Recovery replaced the parent generation"
        )
        if (managedParent && phase == "recover" && stop == "parent-written")
          require(
            CreateCommitReceipt.read(spark, parentPath, pair.parent.writeToken).commits ==
              Vector(Files.readString(root.resolve("promoted-commit"))),
            "Recovery rewrote the promoted Delta commit"
          )
        require(
          committed.metadata.configuration(ReservedCreate.ConsumedKey) == token,
          "Recovery substituted the consumed child"
        )
        exact(
          if (publicParent) spark.table(parent.unquotedString) else spark.read.format("delta").load(pair.parent.path),
          cut.initialRows(spark, ClockWindow.freeze(spark, plan, EvaluationClock.now()).get)
        )
        require(
          !spark.catalog.tableExists("default.hpr_child") &&
            !spark.catalog.tableExists("default.hpr_child__ivm_data"),
          "Private child became public"
        )
      }
      if (managedParent && phase == "crash" && stop == "concurrent") {
        try {
          competitor.get(60, TimeUnit.SECONDS)
          throw new AssertionError("Competing CREATE took the managed parent")
        } catch {
          case error: ExecutionException =>
            require(error.getCause.isInstanceOf[AnalysisException], s"Unexpected CREATE failure: $error")
        }
        halt("concurrent")
      }
    } finally spark.stop()
  }
}

object HiddenMvPublicRecoveryDriver {
  def main(args: Array[String]): Unit = HiddenMvPairRecoveryDriver.run(args, publicParent = true)
}

object HiddenMvManagedRecoveryDriver {
  def main(args: Array[String]): Unit = HiddenMvPairRecoveryDriver.run(args, publicParent = true, managedParent = true)
}

class HiddenMvManagedPairRecoverySpec extends AnyFunSpec {
  it("refuses a competing CREATE while an identical declaration is staged against the same public name") {
    PairRecoveryJvm.run("org.openivm.spark.commands.HiddenMvManagedRecoveryDriver", "concurrent")
  }

  Seq("before-parent-staging", "parent-interrupted", "parent-staged", "parent-written", "parent-published").foreach {
    point =>
      it(s"promotes the same reserved managed pair across fresh drivers after $point") {
        PairRecoveryJvm.run("org.openivm.spark.commands.HiddenMvManagedRecoveryDriver", point)
      }
  }
}

class HiddenMvPairRecoverySpec extends AnyFunSpec {
  Seq("reserved", "inputs", "child-write", "child-published", "consumed", "parent-written", "parent-published")
    .foreach { point =>
      it(s"recovers the same private core and clock layer in a fresh JVM after $point") {
        PairRecoveryJvm.run("org.openivm.spark.commands.HiddenMvPublicRecoveryDriver", point)
      }
    }
}
