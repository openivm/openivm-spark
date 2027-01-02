package org.apache.spark.sql.execution.joins

import org.apache.spark.rdd.RDD
import org.apache.spark.ShuffleDependency
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{
  Add,
  Alias,
  And,
  AttributeReference,
  GreaterThanOrEqual,
  LessThanOrEqual,
  Literal,
  Rand
}
import org.apache.spark.sql.catalyst.optimizer.{BuildLeft, BuildRight, BuildSide}
import org.apache.spark.sql.catalyst.plans._
import org.apache.spark.sql.execution.{
  CoalescedPartitionSpec,
  CollapseCodegenStages,
  LocalTableScanExec,
  ProjectExec,
  RDDScanExec,
  SparkPlan,
  WholeStageCodegenExec
}
import org.apache.spark.sql.execution.adaptive.{
  AdaptiveSparkPlanExec,
  AQEShuffleReadExec,
  QueryStageExec,
  ShuffleQueryStageExec
}
import org.apache.spark.sql.execution.exchange.EnsureRequirements
import org.apache.spark.sql.openivm.{SparkSessionAccess, StreamingDatasetAccess}
import org.apache.spark.sql.types.{BooleanType, StructField, StructType}
import org.apache.spark.storage.StorageLevel
import org.openivm.spark.common.FeatureGate
import org.openivm.spark.optimizer.BroadcastBoundedSides
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class BudgetedHashJoinBalanceSpec extends IvmParitySpecBase("budgeted-join-balance") with CdfMode {
  override protected def sparkMaster: String = "local[4]"
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey            -> "false",
    "spark.sql.adaptive.enabled"                    -> "true",
    "spark.sql.adaptive.coalescePartitions.enabled" -> "false",
    "spark.sql.adaptive.localShuffleReader.enabled" -> "false",
    "spark.sql.autoBroadcastJoinThreshold"          -> "-1",
    "spark.sql.adaptive.autoBroadcastJoinThreshold" -> "-1",
    "spark.sql.shuffle.partitions"                  -> "4",
    "spark.buffer.pageSize"                         -> "1m"
  )

  private val rowCount = 1310720L
  private val reducers = 32
  private val budget   = 33554432L

  private def withSettings[T](settings: Map[String, String])(body: => T): T = {
    val previous = settings.keys.map(key => key -> spark.conf.getOption(key)).toMap
    try {
      settings.foreach { case (key, value) => spark.conf.set(key, value) }
      body
    } finally previous.foreach { case (key, value) => value.fold(spark.conf.unset(key))(spark.conf.set(key, _)) }
  }

  private def shuffleStages(plan: SparkPlan): Seq[ShuffleQueryStageExec] = plan match {
    case stage: ShuffleQueryStageExec    => Seq(stage)
    case adaptive: AdaptiveSparkPlanExec => shuffleStages(adaptive.executedPlan)
    case stage: QueryStageExec           => shuffleStages(stage.plan)
    case other                           => other.children.flatMap(shuffleStages)
  }

  private def materializedStage(count: Long): ShuffleQueryStageExec = {
    val source = spark
      .range(0L, count, 1L, 4)
      .selectExpr(
        "CAST(CASE WHEN id % 16 < 2 THEN NULL ELSE (id DIV 2) % 17 END AS INT) AS probe_key",
        "CAST(CASE WHEN id % 32 < 4 THEN NULL ELSE (id DIV 2) % 7 END AS INT) AS probe_value"
      )
      .repartition(reducers)
    val plan = source.queryExecution.executedPlan
    plan shouldBe a[AdaptiveSparkPlanExec]
    // AQE completes the native map stage before returning its RDD; no probe-row collect or cache is needed.
    plan.execute()
    val stages = shuffleStages(plan)
    stages.size shouldBe 1
    val stage = stages.head
    stage.isMaterialized shouldBe true
    stage.getRuntimeStatistics.rowCount shouldBe Some(BigInt(count))
    val bytes = stage.mapStats.get.bytesByPartitionId
    bytes.length shouldBe reducers
    bytes.min should be > 0L
    bytes.max should be <= bytes.sum / 8L
    stage
  }

  private lazy val largeStage = materializedStage(rowCount)
  private lazy val smallStage = materializedStage(524288L)

  private def reader(stage: ShuffleQueryStageExec, concentrated: Boolean = true): AQEShuffleReadExec = {
    val ranges =
      if (concentrated) Seq(0 -> 25) ++ (25 until reducers).map(i => i -> (i + 1))
      else (0 until reducers by 4).map(i => i -> (i + 4))
    val bytes = stage.mapStats.get.bytesByPartitionId
    val specs = ranges.map { case (start, end) =>
      CoalescedPartitionSpec(start, end, bytes.slice(start, end).sum)
    }
    val readerBytes = specs.map(spec => bytes.slice(spec.startReducerIndex, spec.endReducerIndex).sum)
    if (concentrated) readerBytes.max should be > readerBytes.sum / 2L
    else readerBytes.max should be <= readerBytes.sum / 4L
    AQEShuffleReadExec(stage, specs)
  }

  private def partitionCounts(rows: RDD[InternalRow]): Seq[Long] =
    rows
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

  private def shuffleIds(rows: RDD[_]): Set[Int] =
    rows.dependencies.flatMap {
      case dependency: ShuffleDependency[_, _, _] => shuffleIds(dependency.rdd) + dependency.shuffleId
      case dependency                             => shuffleIds(dependency.rdd)
    }.toSet

  private def check(
      probe: SparkPlan,
      kind: JoinType = Inner,
      side: BuildSide = BuildRight,
      balanced: Boolean = true,
      settings: Map[String, String] = Map.empty,
      deterministic: Boolean = true,
      fallback: Boolean = false
  ): Unit = withSettings(
    Map(
      FeatureGate.TextScanGuardScopeKey -> "true",
      BroadcastBoundedSides.BudgetKey   -> (if (fallback) "1" else budget.toString)
    ) ++ settings
  ) {
    val build = sql(
      """SELECT * FROM VALUES
      (1, 2), (1, 2), (1, 4), (2, 1), (4, 9), (NULL, 8), (1, NULL) AS t(build_key, build_value)"""
    ).queryExecution.executedPlan
    build shouldBe a[LocalTableScanExec]
    val (left, right) = if (side == BuildLeft) (build, probe) else (probe, build)
    val residual      = LessThanOrEqual(probe.output(1), build.output(1))
    val condition =
      if (deterministic) residual
      else And(residual, GreaterThanOrEqual(Rand(Literal(7L)), Literal(0.0d)))
    val join = BudgetedHashJoinExec(
      Seq(left.output.head),
      Seq(right.output.head),
      kind,
      side,
      Some(condition),
      left,
      right
    )
    // Keep prepared probe pipelines intact and the oracle outside the budgeted-join strategy.
    val nativeProbe =
      RDDScanExec(probe.output, probe.execute(), "native probe", probe.outputPartitioning, probe.outputOrdering)
    val (nativeLeft, nativeRight) = if (side == BuildLeft) (build, nativeProbe) else (nativeProbe, build)
    val native = CollapseCodegenStages().apply(
      EnsureRequirements().apply(
        BroadcastHashJoinExec(
          Seq(left.output.head),
          Seq(right.output.head),
          kind,
          side,
          Some(condition),
          nativeLeft,
          nativeRight
        )
      )
    )
    val actualRows = join.execute().map(_.copy()).persist(StorageLevel.MEMORY_AND_DISK)
    try {
      val after        = partitionCounts(actualRows)
      val expectedRows = native.execute().map(_.copy())
      if (settings.get("spark.sql.execution.sortBeforeRepartition").contains("false"))
        shuffleIds(actualRows) shouldBe shuffleIds(expectedRows)
      val before   = partitionCounts(expectedRows)
      val schema   = StructType(join.output.map(a => StructField(a.name, a.dataType, a.nullable)))
      val actual   = StreamingDatasetAccess.fromInternalRows(spark, actualRows, schema)
      val expected = StreamingDatasetAccess.fromInternalRows(spark, expectedRows, schema)
      actual.exceptAll(expected).count() shouldBe 0L
      expected.exceptAll(actual).count() shouldBe 0L
      before.sum should be > 0L
      after.sum shouldBe before.sum
      if (balanced) {
        before.size should be > spark.sparkContext.defaultParallelism
        before.max should be > before.sum / 2L
        after.size should be > 1
        after.size should be <= spark.sparkContext.defaultParallelism
        after.count(_ > 0L) shouldBe after.size
        after.max should be <= before.max / 2L
        after.max should be <= (after.sum / after.size) * 11L / 10L + 1L
        join.metrics("probePartitions").value shouldBe after.size.toLong
      } else {
        join.metrics("probePartitions").value shouldBe 0L
        if (!fallback) after shouldBe before
      }
      join.metrics("fallback").value shouldBe (if (fallback) 1L else 0L)
      if (fallback) join.metrics("dataSize").value shouldBe 0L
      else {
        join.metrics("dataSize").value should be > 0L
        join.metrics("dataSize").value should be <= budget
      }
    } finally actualRows.unpersist(blocking = true)
  }

  it("spreads admitted probes for both build directions using actual coalesced reader ranges, not reducer maxima") {
    val read   = reader(largeStage)
    val before = partitionCounts(read.execute())
    before.sum shouldBe rowCount
    before.max shouldBe rowCount * 25L / reducers
    Seq(BuildLeft, BuildRight).foreach { side =>
      withClue(s"$side: ") {
        val probe =
          if (side == BuildLeft)
            CollapseCodegenStages().apply(
              ProjectExec(
                Seq(
                  Alias(read.output.head, "probe_key")(),
                  Alias(Add(read.output(1), Literal(1)), "probe_value")()
                ),
                read
              )
            )
          else read
        if (side == BuildLeft) probe shouldBe a[WholeStageCodegenExec]
        check(probe, side = side)
      }
    }
  }

  it("preserves exact duplicate and NULL bags with residuals for outer, semi, anti and existence joins") {
    val shapes: Seq[(JoinType, BuildSide)] = Seq(
      (LeftOuter, BuildRight),
      (RightOuter, BuildLeft),
      (LeftSemi, BuildRight),
      (LeftAnti, BuildRight),
      (ExistenceJoin(AttributeReference("found", BooleanType, nullable = false)()), BuildRight)
    )
    shapes.foreach { case (kind, side) =>
      withClue(s"$kind $side: ") { check(reader(largeStage), kind, side) }
    }
  }

  it("leaves ordinary, disabled, nondeterministic and unmeasured probes on their original reader tasks") {
    check(reader(largeStage), balanced = false, settings = Map(FeatureGate.TextScanGuardScopeKey -> "false"))
    check(
      reader(largeStage),
      balanced = false,
      settings = Map("spark.sql.execution.sortBeforeRepartition" -> "false")
    )
    val conf     = SparkSessionAccess.contextConf(spark)
    val previous = conf.getOption(FeatureGate.EnabledKey)
    try {
      conf.set(FeatureGate.EnabledKey, "false")
      check(reader(largeStage), balanced = false)
    } finally {
      previous.fold(conf.remove(FeatureGate.EnabledKey))(conf.set(FeatureGate.EnabledKey, _))
    }
    check(reader(largeStage), balanced = false, deterministic = false)
    val read = reader(largeStage)
    check(RDDScanExec(read.output, read.execute(), "unmeasured probe"), balanced = false)
  }

  it("does not repartition a measured large probe whose actual reader ranges are already balanced") {
    check(reader(largeStage, concentrated = false), balanced = false)
  }

  it("does not repartition a concentrated native shuffle below the measured row threshold") {
    val read   = reader(smallStage)
    val before = partitionCounts(read.execute())
    before.sum shouldBe 524288L
    before.max should be > before.sum / 2L
    check(read, balanced = false)
  }

  it("preserves the exact fallback bag without probe balancing when a one-byte budget refuses admission") {
    Seq(BuildLeft, BuildRight).foreach { side =>
      withClue(s"$side: ") { check(reader(largeStage), side = side, balanced = false, fallback = true) }
    }
  }
}
