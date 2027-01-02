package org.apache.spark.sql.execution.joins

import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.catalyst.CatalystTypeConverters
import org.apache.spark.sql.catalyst.optimizer.{BuildLeft, BuildRight, BuildSide}
import org.apache.spark.sql.catalyst.expressions.{AttributeReference, LessThanOrEqual}
import org.apache.spark.sql.catalyst.plans._
import org.apache.spark.sql.execution.{LocalTableScanExec, WholeStageCodegenExec}
import org.apache.spark.sql.types.{BooleanType, StructField, StructType}
import org.openivm.spark.common.FeatureGate
import org.openivm.spark.optimizer.BroadcastBoundedSides
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class BudgetedHashJoinCodegenSpec extends IvmParitySpecBase("budgeted-join-codegen") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey   -> "false",
    BroadcastBoundedSides.BudgetKey        -> "1048576",
    "spark.sql.adaptive.enabled"           -> "false",
    "spark.sql.autoBroadcastJoinThreshold" -> "-1",
    "spark.sql.shuffle.partitions"         -> "2",
    "spark.buffer.pageSize"                -> "1m"
  )

  private def generated(rows: RDD[_]): Boolean =
    rows.scope.exists(_.name.startsWith("WholeStageCodegen")) || rows.dependencies.exists(d => generated(d.rdd))

  private def withSettings[T](settings: Map[String, String])(body: => T): T = {
    val previous = settings.keys.map(key => key -> spark.conf.getOption(key)).toMap
    try {
      settings.foreach { case (key, value) => spark.conf.set(key, value) }
      body
    } finally previous.foreach { case (key, value) => value.fold(spark.conf.unset(key))(spark.conf.set(key, _)) }
  }

  private def inputs(prepared: Boolean): (DataFrame, DataFrame) = {
    val left =
      if (prepared)
        spark.range(0L, 24L, 1L, 2).selectExpr("CAST(id % 5 AS INT) AS lk", "CAST(id % 7 AS INT) AS lv")
      else
        sql("""SELECT * FROM VALUES
          (1, 1), (1, 3), (1, 3), (2, 2), (3, 5), (NULL, 1), (1, NULL) AS t(lk, lv)""")
    val right = sql("""SELECT * FROM VALUES
      (1, 2), (1, 2), (1, 4), (2, 1), (4, 9), (NULL, 8), (1, NULL) AS t(rk, rv)""")
    left.createOrReplaceTempView("bhjcg_left")
    right.createOrReplaceTempView("bhjcg_right")
    (left, right)
  }

  private def check(
      kind: JoinType,
      side: BuildSide,
      joinSql: String,
      codegen: Boolean,
      fallback: Boolean = false,
      prepared: Boolean = false
  ): Unit = {
    val (left, right) = inputs(prepared)
    val lp            = left.queryExecution.executedPlan
    val rp            = right.queryExecution.executedPlan
    if (prepared) assert(lp.isInstanceOf[WholeStageCodegenExec])
    else assert(lp.isInstanceOf[LocalTableScanExec])
    assert(rp.isInstanceOf[LocalTableScanExec])
    val join = BudgetedHashJoinExec(
      Seq(lp.output.head),
      Seq(rp.output.head),
      kind,
      side,
      Some(LessThanOrEqual(lp.output(1), rp.output(1))),
      lp,
      rp
    )
    val rows = join.execute()
    if (!prepared && !fallback) generated(rows) shouldBe codegen
    val schema  = StructType(join.output.map(a => StructField(a.name, a.dataType, a.nullable)))
    val convert = CatalystTypeConverters.createToScalaConverter(schema)
    val copied  = rows.map(_.copy()).collect().toSeq.map(row => convert(row).asInstanceOf[Row])
    val actual  = spark.createDataFrame(spark.sparkContext.parallelize(copied, 1), schema)
    val expected = withSettings(Map(BroadcastBoundedSides.BudgetKey -> "-1")) {
      val query =
        if (kind.isInstanceOf[ExistenceJoin])
          sql("""SELECT l.*, EXISTS (
            SELECT 1 FROM bhjcg_right r WHERE l.lk = r.rk AND l.lv <= r.rv) AS found FROM bhjcg_left l""")
        else sql(s"SELECT * FROM bhjcg_left l $joinSql JOIN bhjcg_right r ON l.lk = r.rk AND l.lv <= r.rv")
      spark.createDataFrame(spark.sparkContext.parallelize(query.collect().toSeq, 1), query.schema)
    }
    actual.exceptAll(expected).count() shouldBe 0L
    expected.exceptAll(actual).count() shouldBe 0L
    join.metrics("fallback").value shouldBe (if (fallback) 1L else 0L)
    if (fallback) join.metrics("dataSize").value shouldBe 0L
    else {
      join.metrics("dataSize").value should be > 0L
      join.metrics("dataSize").value should be <= 1048576L
    }
  }

  private def shapes: Seq[(JoinType, BuildSide, String)] = Seq(
    (Inner, BuildLeft, "INNER"),
    (Inner, BuildRight, "INNER"),
    (LeftOuter, BuildRight, "LEFT OUTER"),
    (RightOuter, BuildLeft, "RIGHT OUTER"),
    (LeftSemi, BuildRight, "LEFT SEMI"),
    (LeftAnti, BuildRight, "LEFT ANTI"),
    (ExistenceJoin(AttributeReference("found", BooleanType, nullable = false)()), BuildRight, "")
  )

  it("generates admitted join loops with residuals, duplicate matches, NULLs and every supported join shape") {
    shapes.foreach { case (kind, side, sql) =>
      withClue(s"$kind $side: ") { check(kind, side, sql, codegen = true) }
    }
  }

  it("keeps an already prepared streamed pipeline outside the runtime codegen boundary") {
    check(LeftOuter, BuildRight, "LEFT OUTER", codegen = true, prepared = true)
  }

  it("respects disabled whole-stage generation and the native no-codegen factory mode") {
    Seq("spark.sql.codegen.wholeStage" -> "false", "spark.sql.codegen.factoryMode" -> "NO_CODEGEN").foreach {
      case setting =>
        withSettings(Map(setting)) {
          check(LeftOuter, BuildRight, "LEFT OUTER", codegen = false)
        }
    }
  }

  it("still refuses an over-budget build and preserves shuffle fallback rows for every supported join shape") {
    withSettings(Map(BroadcastBoundedSides.BudgetKey -> "1")) {
      shapes.foreach { case (kind, side, sql) =>
        withClue(s"$kind $side: ") { check(kind, side, sql, codegen = false, fallback = true) }
      }
    }
  }
}
