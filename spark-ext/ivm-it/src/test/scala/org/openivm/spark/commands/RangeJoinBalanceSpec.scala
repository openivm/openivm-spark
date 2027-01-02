package org.openivm.spark.commands

import org.apache.hadoop.fs.Path
import org.apache.parquet.hadoop.ParquetFileReader
import org.apache.parquet.hadoop.util.HadoopInputFile
import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.sql.catalyst.CatalystTypeConverters
import org.apache.spark.sql.catalyst.expressions.{And, GreaterThan, Literal, Rand}
import org.apache.spark.sql.catalyst.plans.physical.UnknownPartitioning
import org.apache.spark.sql.delta.files.TahoeFileIndex
import org.apache.spark.sql.execution.{FileSourceScanExec, SparkPlan}
import org.apache.spark.sql.execution.adaptive.{AdaptiveSparkPlanExec, QueryStageExec}
import org.apache.spark.sql.execution.exchange.ValidateRequirements
import org.apache.spark.sql.execution.joins.{
  BalancedJoinInputExec,
  BroadcastNestedLoopJoinExec,
  CartesianProductExec,
  SortMergeJoinExec
}
import org.apache.spark.sql.execution.window.WindowExec
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.openivm.SparkSessionAccess
import org.apache.spark.storage.StorageLevel
import org.openivm.spark.common.FeatureGate
import org.openivm.spark.optimizer.{BalanceRangeJoinInputs, BroadcastBoundedSides}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import scala.jdk.CollectionConverters._

class RangeJoinBalanceSpec extends IvmParitySpecBase("range-join-balance") with CdfMode {
  override protected def sparkMaster: String = "local[4]"
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.sql.adaptive.enabled"                    -> "false",
    "spark.sql.adaptive.coalescePartitions.enabled" -> "false",
    "spark.sql.shuffle.partitions"                  -> "4",
    "spark.sql.autoBroadcastJoinThreshold"          -> "-1",
    "spark.sql.adaptive.autoBroadcastJoinThreshold" -> "-1",
    "spark.sql.files.maxPartitionBytes"             -> "131072",
    "spark.sql.files.openCostInBytes"               -> "0",
    "spark.databricks.delta.stats.collect"          -> "true",
    FeatureGate.TextScanGuardEnabledKey             -> "false"
  )

  private val rowCount = 1310720L
  private val skewed   = "rjb_skewed"
  private val balanced = "rjb_balanced"
  private val small    = "rjb_small"
  private val bounds   = "rjb_bounds"

  override def beforeAll(): Unit = {
    super.beforeAll()
    val source = spark
      .range(0L, rowCount, 1L, 1)
      .selectExpr(
        "id AS uid",
        "CAST(CASE WHEN id % 16 < 2 THEN NULL ELSE id DIV 2 END AS INT) AS k",
        "CAST(CASE WHEN id % 32 < 4 THEN NULL ELSE (id DIV 2) % 7 END AS INT) AS payload",
        "xxhash64(id) AS ballast",
        "xxhash64(id + 1) AS ballast_more"
      )
    // A single large row group makes nominal file splits a poor measure of runnable work.
    val hadoop         = spark.sparkContext.hadoopConfiguration
    val savedBlockSize = Option(hadoop.get("parquet.block.size"))
    try {
      hadoop.setLong("parquet.block.size", 134217728L)
      source.write.format("delta").saveAsTable(skewed)
      hadoop.setLong("parquet.block.size", 1048576L)
      source.write.format("delta").saveAsTable(balanced)
    } finally savedBlockSize.fold(hadoop.unset("parquet.block.size"))(hadoop.set("parquet.block.size", _))
    spark
      .range(0L, 256L, 1L, 1)
      .selectExpr("CAST(id AS INT) AS k", "CAST(id % 7 AS INT) AS payload")
      .write
      .format("delta")
      .saveAsTable(small)
    spark
      .range(0L, 2L, 1L, 1)
      .selectExpr(
        s"CAST(id * ${rowCount / 4} AS INT) AS lo",
        s"CAST((id + 1) * ${rowCount / 4} AS INT) AS hi"
      )
      .createOrReplaceTempView(bounds)
    Seq(skewed, balanced).foreach { table =>
      val scan = nodes(spark.table(table).queryExecution.executedPlan)
        .collectFirst { case scan: FileSourceScanExec =>
          scan
        }
        .getOrElse(fail(s"$table did not plan a file scan"))
      val index = scan.relation.location match {
        case index: TahoeFileIndex => index
        case other                 => fail(s"$table planned ${other.getClass.getName}, not a Delta file index")
      }
      val files = index.matchingFiles(scan.partitionFilters, scan.dataFilters)
      files.size shouldBe 1
      withClue(s"$table selected Delta statistics: ") {
        files.head.numLogicalRecords.foreach(_ shouldBe rowCount)
        files.head.size should be >= (16L << 20)
      }
      val path   = new Path(spark.table(table).inputFiles.head)
      val reader = ParquetFileReader.open(HadoopInputFile.fromPath(path, hadoop))
      try {
        val groups = reader.getFooter.getBlocks.asScala
        withClue(s"$table row-group counts: ${groups.map(_.getRowCount).mkString(",")}: ") {
          groups.map(_.getRowCount).sum shouldBe rowCount
          if (table == skewed) groups.size shouldBe 1
          else groups.size should be >= 4
        }
      } finally reader.close()
    }
  }

  private def nodes(plan: SparkPlan): Seq[SparkPlan] = plan +: (plan match {
    case adaptive: AdaptiveSparkPlanExec => nodes(adaptive.executedPlan)
    case stage: QueryStageExec           => nodes(stage.plan)
    case other                           => other.children.flatMap(nodes)
  })

  private def wrappers(plan: SparkPlan): Seq[BalancedJoinInputExec] =
    nodes(plan).collect { case input: BalancedJoinInputExec => input }

  private def cartesian(table: String = skewed): String =
    s"""SELECT /*+ SHUFFLE_REPLICATE_NL(b) */ s.k, s.payload, b.lo
       |FROM $table s JOIN $bounds b ON s.k >= b.lo AND s.k <= b.hi""".stripMargin

  private def nested(join: String): String = join match {
    case "right outer" =>
      s"""SELECT /*+ BROADCAST(b) */ s.k, s.payload, b.lo
         |FROM $bounds b RIGHT OUTER JOIN $skewed s ON s.k >= b.lo AND s.k <= b.hi""".stripMargin
    case "left anti" =>
      s"""SELECT /*+ BROADCAST(b) */ s.k, s.payload
         |FROM $skewed s LEFT ANTI JOIN $bounds b ON s.k >= b.lo AND s.k <= b.hi""".stripMargin
    case _ =>
      s"""SELECT /*+ BROADCAST(b) */ s.k, s.payload, b.lo
         |FROM $skewed s LEFT OUTER JOIN $bounds b ON s.k >= b.lo AND s.k <= b.hi""".stripMargin
  }

  private def owned[A](settings: Map[String, String] = Map.empty)(body: SparkSession => A): A =
    SparkSessionAccess.withIsolatedSession(spark) { session =>
      settings.foreach { case (key, value) => session.conf.set(key, value) }
      withClue("engine clone scope before planning: ") {
        SparkSession.getActiveSession shouldBe Some(session)
        SQLConf.get.getConfString(FeatureGate.TextScanGuardScopeKey, "false") shouldBe
          settings.getOrElse(FeatureGate.TextScanGuardScopeKey, "true")
      }
      body(session)
    }

  private def materialized[A](rows: DataFrame)(body: (DataFrame, Seq[Long], SparkPlan) => A): A = {
    // Cache the RDD, not the logical query: Spark's shared SQL cache would let the owned query reuse the baseline.
    val schema = rows.schema
    val rdd = rows.queryExecution.toRdd
      .mapPartitions { input =>
        val toRow = CatalystTypeConverters.createToScalaConverter(schema)
        input.map(row => toRow(row).asInstanceOf[Row])
      }
      .persist(StorageLevel.MEMORY_AND_DISK)
    try {
      val counts = rdd
        .mapPartitions { input =>
          var count = 0L
          while (input.hasNext) {
            input.next()
            count += 1L
          }
          Iterator.single(count)
        }
        .collect()
        .toSeq
      body(spark.createDataFrame(rdd, schema), counts, rows.queryExecution.executedPlan)
    } finally rdd.unpersist(blocking = true)
  }

  private def same(actual: DataFrame, expected: DataFrame): Unit = {
    actual.exceptAll(expected).count() shouldBe 0L
    expected.exceptAll(actual).count() shouldBe 0L
  }

  private def check(
      query: String,
      settings: Map[String, String] = Map.empty
  )(inspect: (DataFrame, Seq[Long], Seq[Long], SparkPlan) => Unit): Unit =
    materialized(spark.sql(query)) { (expected, before, baseline) =>
      wrappers(baseline) shouldBe empty
      owned(settings) { session =>
        materialized(session.sql(query)) { (actual, after, plan) =>
          inspect(actual, before, after, plan)
          same(actual, expected)
        }
      }
    }

  private def assertSpread(before: Seq[Long], after: Seq[Long], plan: SparkPlan): Unit = {
    before.size should be > 4
    before.count(_ > 0L) shouldBe 1
    after.count(_ > 0L) should be > 1
    after.size should be <= spark.sparkContext.defaultParallelism
    after.sum shouldBe before.sum
    after.max should be <= before.max / 2L
    val inputs = wrappers(plan)
    inputs should not be empty
    inputs.foreach { input =>
      input.outputPartitioning shouldBe a[UnknownPartitioning]
      input.outputOrdering shouldBe empty
      input.metrics("balancedPartitions").value should be > 1L
    }
  }

  it("balances real record-bearing Cartesian tasks under AQE and non-AQE without changing duplicate rows") {
    Seq(false, true).foreach { adaptive =>
      withClue(s"adaptive=$adaptive: ") {
        check(cartesian(), Map("spark.sql.adaptive.enabled" -> adaptive.toString)) { (_, before, after, plan) =>
          nodes(plan).exists(_.isInstanceOf[CartesianProductExec]) shouldBe true
          assertSpread(before, after, plan)
        }
      }
    }
  }

  it("balances native preserved outer and anti inputs without losing NULLs or duplicate multiplicities") {
    Seq("left outer", "right outer", "left anti").zipWithIndex.foreach { case (join, index) =>
      withClue(s"$join: ") {
        check(nested(join), Map("spark.sql.adaptive.enabled" -> (index % 2 == 0).toString)) {
          (actual, before, after, plan) =>
            nodes(plan).exists(_.isInstanceOf[BroadcastNestedLoopJoinExec]) shouldBe true
            assertSpread(before, after, plan)
            actual.where("k IS NULL").count() should be > 0L
        }
      }
    }
  }

  it("does not shuffle a large single file whose record-bearing partitions are already balanced") {
    check(cartesian(balanced)) { (_, before, after, plan) =>
      before.count(_ > 0L) should be >= 4
      before.max should be <= before.sum / 2L
      after shouldBe before
      val inputs = wrappers(plan)
      inputs should not be empty
      inputs.foreach(_.metrics("balancedPartitions").value shouldBe 0L)
    }
  }

  it("leaves both small metadata inputs and large files filtered below the measured threshold unshuffled") {
    check(cartesian(small)) { (_, before, after, plan) =>
      after shouldBe before
      wrappers(plan) shouldBe empty
    }
    check(cartesian(s"(SELECT k, payload FROM $skewed WHERE k < 32)")) { (_, before, after, plan) =>
      before.sum should be > 0L
      before.sum should be < 1048576L
      after shouldBe before
      val inputs = wrappers(plan)
      inputs should not be empty
      inputs.foreach { input =>
        input.metrics("profiledRows").value should be > 0L
        input.metrics("profiledRows").value should be < 1048576L
        input.metrics("balancedPartitions").value shouldBe 0L
      }
    }
  }

  it("keeps user-session, feature-disabled and nondeterministic joins on native unbalanced inputs") {
    def unchanged(settings: Map[String, String]): Unit =
      withClue(s"$settings: ") {
        check(cartesian(), settings) { (_, before, after, plan) =>
          before.size should be > 4
          before.count(_ > 0L) shouldBe 1
          after shouldBe before
          wrappers(plan) shouldBe empty
        }
      }
    unchanged(Map(FeatureGate.TextScanGuardScopeKey -> "false"))
    val conf     = SparkSessionAccess.contextConf(spark)
    val previous = conf.getOption(FeatureGate.EnabledKey)
    try {
      conf.set(FeatureGate.EnabledKey, "false")
      unchanged(Map.empty)
    } finally {
      previous.fold(conf.remove(FeatureGate.EnabledKey))(conf.set(FeatureGate.EnabledKey, _))
    }
    val candidates = Seq(cartesian(), nested("left outer")).map(query => spark.sql(query).queryExecution.executedPlan)
    owned() { session =>
      val rule = new BalanceRangeJoinInputs(session)
      candidates.foreach { native =>
        wrappers(rule(native)) should not be empty
        // Spark rejects RAND in a SQL ON clause; inject it into the otherwise eligible native physical join.
        val random = GreaterThan(Rand(Literal(7L)), Literal(0.5d))
        val nondeterministic = native.transformUp {
          case join: CartesianProductExec =>
            join.copy(condition = Some(And(join.condition.getOrElse(Literal(true)), random)))
          case join: BroadcastNestedLoopJoinExec =>
            join.copy(condition = Some(And(join.condition.getOrElse(Literal(true)), random)))
        }
        val unchanged = rule(nondeterministic)
        unchanged.fastEquals(nondeterministic) shouldBe true
        unchanged.outputPartitioning shouldBe nondeterministic.outputPartitioning
        unchanged.outputOrdering shouldBe nondeterministic.outputOrdering
        wrappers(unchanged) shouldBe empty
      }
    }
  }

  it("preserves parent aggregate distributions and global ordering after balancing the join input") {
    val query = s"""SELECT payload, COUNT(*) AS n, SUM(k) AS total
                   |FROM (${cartesian()}) r
                   |GROUP BY payload ORDER BY payload NULLS LAST""".stripMargin
    Seq(false, true).foreach { adaptive =>
      check(query, Map("spark.sql.adaptive.enabled" -> adaptive.toString)) { (actual, _, _, plan) =>
        val inputs = wrappers(plan)
        inputs should not be empty
        inputs.foreach(_.metrics("balancedPartitions").value should be > 1L)
        val keys = actual.collect().map(row => if (row.isNullAt(0)) Int.MaxValue else row.getInt(0)).toSeq
        keys shouldBe keys.sorted
      }
    }

    it("adds neither a count pass nor an exchange when round-robin input sorting is disabled") {
      val settings = Map("spark.sql.execution.sortBeforeRepartition" -> "false")
      val query = s"""SELECT /*+ BROADCAST(b) */ s.uid, s.k, b.lo
                     |FROM $skewed s LEFT JOIN $bounds b ON s.k >= b.lo AND s.k <= b.hi""".stripMargin
      check(query, settings) { (_, before, after, plan) =>
        before.sum should be >= rowCount
        after shouldBe before
        wrappers(plan) shouldBe empty
      }
      owned(settings) { session =>
        val scan = nodes(session.table(skewed).queryExecution.executedPlan)
          .collectFirst { case file: FileSourceScanExec => file }
          .getOrElse(fail("missing Delta scan"))
        val original = scan.execute()
        val input    = BalancedJoinInputExec(scan, 4)
        input.execute() should be theSameInstanceAs original
        input.metrics.values.foreach(_.value shouldBe 0L)
      }
    }

    it("retains window ordering and co-partitioning above an outer range join and a forced merge join") {
      val query =
        s"""WITH ranged AS (
           |  SELECT /*+ BROADCAST(b) */ s.uid, s.k, s.payload, b.lo
           |  FROM $skewed s LEFT JOIN $bounds b ON s.k >= b.lo AND s.k <= b.hi
           |), ranked AS (
           |  SELECT k, ROW_NUMBER() OVER (PARTITION BY k ORDER BY uid, lo) AS rn FROM ranged
           |), totals AS (
           |  SELECT k, COUNT(*) AS n, SUM(rn) AS rank_sum FROM ranked GROUP BY k
           |), lookup AS (
           |  SELECT /*+ REPARTITION(7, k) */ CAST(id AS INT) AS k FROM range(0, ${rowCount / 2}, 1, 9)
           |)
           |SELECT /*+ MERGE(t, d) */ t.k, t.n, t.rank_sum
           |FROM totals t JOIN lookup d ON t.k = d.k""".stripMargin
      check(
        query,
        Map(
          "spark.sql.adaptive.enabled"                    -> "true",
          "spark.sql.adaptive.coalescePartitions.enabled" -> "true",
          "spark.sql.adaptive.skewJoin.enabled"           -> "true",
          BroadcastBoundedSides.BudgetKey                 -> "0"
        )
      ) { (_, _, _, plan) =>
        wrappers(plan) should not be empty
        wrappers(plan).foreach(_.metrics("balancedPartitions").value should be > 1L)
        nodes(plan).exists(_.isInstanceOf[WindowExec]) shouldBe true
        val merges = nodes(plan).collect { case join: SortMergeJoinExec => join }
        merges should not be empty
        merges.foreach(join => ValidateRequirements.validate(join) shouldBe true)
      }
    }
  }
}
