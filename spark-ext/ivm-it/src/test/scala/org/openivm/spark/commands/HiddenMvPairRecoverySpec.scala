package org.openivm.spark.commands

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Paths}

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{
  CdfWatermarkCatalog,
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

  def session(root: java.nio.file.Path): SparkSession = {
    val spark = SparkSession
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
      .config("spark.sql.warehouse.dir", root.resolve("warehouse").toString)
      .config(FeatureGate.StatePathKey, root.resolve("state").toString)
      .getOrCreate()
    MvCatalog.ensureTables(spark)
    CdfWatermarkCatalog.ensureTables(spark)
    StagingCatalog.ensureTables(spark)
    spark
  }

  def main(args: Array[String]): Unit = {
    val root  = Paths.get(args(0))
    val phase = args(1)
    val stop  = args(2)
    val spark = session(root)
    try {
      val sourcePath = root.resolve("source").toUri.toString
      if (phase == "crash") {
        spark.sql(
          s"CREATE TABLE hpr_source (id INT, amount BIGINT) USING DELTA LOCATION '$sourcePath' " +
            "TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')"
        )
        spark.sql("INSERT INTO hpr_source VALUES (1, 10), (1, 20), (2, 5)")
      } else spark.sql(s"CREATE TABLE hpr_source USING DELTA LOCATION '$sourcePath'")
      val parent     = TableIdentifier("hpr_parent", Some("default"))
      val child      = TableIdentifier("hpr_child", Some("default"))
      val parentPath = root.resolve("parent").toUri.toString
      val childPath  = root.resolve("child").toUri.toString
      val pair = if (phase == "crash") {
        val reserved = ReservedCreate.reservePair(spark, parentSql, parentPath, childPath)
        Files.write(root.resolve("token"), reserved.token.getBytes(UTF_8))
        reserved
      } else
        ReservedCreate.recoverPair(
          spark,
          new String(Files.readAllBytes(root.resolve("token")), UTF_8),
          parentSql,
          parentPath,
          childPath
        )
      def halt(point: String): Unit = if (phase == "crash" && stop == point) Runtime.getRuntime.halt(73)
      val operation                 = RewriteLineage.sha256Utf8(pair.binding)
      if (phase == "crash") {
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
      HiddenMvTarget(spark, target) {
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
        def exact(actual: DataFrame, expected: DataFrame): Unit =
          require(
            actual.exceptAll(expected).count() == 0L && expected.exceptAll(actual).count() == 0L,
            "Recovered pair rows differ from its journaled input and clock"
          )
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
        if (before.version < 0L)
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
        halt("parent-written")
        val committed = parentLog.update()
        require(
          committed.version == 0L && committed.metadata.id == pair.parent.tableId,
          "Recovery replaced the parent generation"
        )
        require(
          committed.metadata.configuration(ReservedCreate.ConsumedKey) == token,
          "Recovery substituted the consumed child"
        )
        exact(
          spark.read.format("delta").load(pair.parent.path),
          cut.initialRows(spark, ClockWindow.freeze(spark, plan, input.clockMicros).get)
        )
        require(
          !spark.catalog.tableExists("default.hpr_child") &&
            !spark.catalog.tableExists("default.hpr_child__ivm_data"),
          "Private child became public"
        )
      }
    } finally spark.stop()
  }
}

class HiddenMvPairRecoverySpec extends AnyFunSpec {
  Seq("inputs", "child-write", "child-published", "consumed", "parent-written").foreach { point =>
    it(s"recovers the same private core and clock layer in a fresh JVM after $point") {
      PairRecoveryJvm.run("org.openivm.spark.commands.HiddenMvPairRecoveryDriver", point)
    }
  }
}
