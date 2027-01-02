package org.openivm.spark.commands

import org.apache.spark.sql.{SparkSession, SparkSessionExtensions}
import org.apache.spark.sql.catalyst.expressions.{Alias, Literal}
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, Project}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.openivm.SparkSessionAccess
import org.openivm.spark.common.{MvCatalog, MvMetadata}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import scala.collection.mutable

object ClockWindowDefinitionAnalyses {
  val observed = new ThreadLocal[mutable.Map[String, Int]]
}

class ClockWindowDefinitionObserver extends (SparkSessionExtensions => Unit) {
  override def apply(extensions: SparkSessionExtensions): Unit =
    extensions.injectPostHocResolutionRule { _ =>
      new Rule[LogicalPlan] {
        override def apply(plan: LogicalPlan): LogicalPlan = {
          val counts = ClockWindowDefinitionAnalyses.observed.get()
          if (counts != null)
            plan match {
              case Project(columns, _) =>
                columns
                  .collectFirst { case Alias(Literal(value, _), "cwab_definition") => value.toString }
                  .foreach(name => counts.update(name, counts.getOrElse(name, 0) + 1))
              case _ => ()
            }
          plan
        }
      }
    }
}

class ClockWindowAdmissionBudgetSpec extends IvmParitySpecBase("clock-window-admission-budget") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.sql.extensions" ->
      ("io.delta.sql.DeltaSparkSessionExtension,org.openivm.spark.OpenIvmSparkExtensions," +
        classOf[ClockWindowDefinitionObserver].getName)
  )

  private def body(name: String, inputs: Seq[String], bounded: Boolean = false): String = {
    val rows   = inputs.map(input => s"SELECT id, ts FROM $input").mkString(" UNION ALL ")
    val window = if (bounded) " WHERE ts >= current_timestamp() - INTERVAL 7 DAYS" else ""
    s"SELECT id, ts, current_timestamp() AS as_of, '$name' AS cwab_definition FROM ($rows) rows$window"
  }

  private def create(name: String, query: String): Unit = {
    sql(s"CREATE MATERIALIZED VIEW $name AS $query").collect()
    ()
  }

  private lazy val levels: Seq[Seq[String]] = {
    sql("CREATE TABLE cwab_events (id INT, ts TIMESTAMP) USING DELTA")
    sql("INSERT INTO cwab_events SELECT 1, current_timestamp()")
    val levels = (1 to 4).map(level => (1 to 3).map(branch => s"cwab_${level}_$branch"))
    levels.zipWithIndex.foreach { case (names, index) =>
      val inputs = if (index == 0) Seq("cwab_events") else levels(index - 1)
      names.foreach(name => create(name, body(name, inputs, bounded = index == 0)))
    }
    levels
  }

  private def row(name: String): MvMetadata =
    MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(name)).get

  /** Leaves `name` the row an older build writes, which records no window. */
  private def forget(name: String): Unit = {
    val recorded = row(name)
    MvCatalog.upsert(spark, recorded.copy(properties = recorded.properties - ClockWindow.OutputWindowProperty))
  }

  private def admission(
      inputs: Seq[String],
      session: SparkSession = spark
  ): (ClockWindow.Admission, Map[String, Int]) = {
    val plan   = session.sql(body("cwab_top", inputs)).queryExecution.analyzed
    val counts = mutable.Map.empty[String, Int]
    ClockWindowDefinitionAnalyses.observed.set(counts)
    try {
      val result = ClockWindow
        .admit(
          session,
          plan,
          inputs.map("default." + _),
          refuseOversized = false,
          properties = Map(ClockWindow.LookupLimitProperty -> "1")
        )
        .fold(refusal => fail(refusal.message), identity)
      result -> counts.toMap
    } finally ClockWindowDefinitionAnalyses.observed.remove()
  }

  it("takes the window of each view from its row, while that is the row's definition") {
    val (accepted, analyses) = admission(levels.last)
    accepted.lookups shouldBe empty
    analyses shouldBe empty

    val leaf  = levels.head.head
    val saved = row(leaf)
    MvCatalog.upsert(spark, saved.copy(querySql = body(leaf, Seq("default.cwab_events"))))
    try {
      val (changed, again) = admission(levels.last)
      changed.lookups.map(_.input).toSet shouldBe levels.last.map("default." + _).toSet
      again shouldBe Map(leaf -> 1)
    } finally MvCatalog.upsert(spark, saved)
  }

  it("analyzes a shared four-level graph once per input without reusing ancestry-dependent answers") {
    levels.flatten.foreach(forget)
    val (accepted, counts) = admission(levels.last)
    accepted.lookups shouldBe empty
    counts.keySet shouldBe levels.flatten.toSet
    counts.values.toSet shouldBe Set(1)
    SparkSessionAccess.withIsolatedSession(spark) { isolated =>
      val (warm, reanalyses) = admission(levels.last, isolated)
      warm.lookups shouldBe empty
      reanalyses shouldBe empty

    }
    admission(levels.last, spark.newSession())._2 shouldBe empty

    // What a temporary view of one session bounds says nothing of the rows the view holds.
    val first = row(levels.head.head)
    MvCatalog.upsert(spark, first.copy(querySql = body("cwab_shadowed", Seq("cwab_events"))))
    try {
      SparkSessionAccess.withIsolatedSession(spark) { isolated =>
        isolated
          .sql("CREATE TEMP VIEW cwab_events AS " + body("cwab_temp", Seq("default.cwab_events"), bounded = true))
          .collect()
        admission(levels.last, isolated)._1.lookups shouldBe empty
      }
      val (unshadowed, analyses) = admission(levels.last)
      unshadowed.lookups.map(_.input).toSet shouldBe levels.last.map("default." + _).toSet
      analyses shouldBe Map("cwab_shadowed" -> 1)
    } finally MvCatalog.upsert(spark, first)

    create("cwab_extra", body("cwab_extra", levels.last))
    val (depthLimited, _) = admission(Seq("cwab_extra", levels.head.head))
    depthLimited.lookups.map(_.input) shouldBe Seq("default.cwab_extra")

    val saved = row(levels.head.head)
    // Historical metadata can contain a cycle even though new declarations refuse one.
    MvCatalog.upsert(
      spark,
      saved.copy(querySql = body(levels.head.head, levels.last), sourceTables = levels.last.map("default." + _))
    )
    try {
      val (cyclic, cycleCounts) = admission(levels.last)
      cyclic.lookups.map(_.input).toSet shouldBe levels.last.map("default." + _).toSet
      cycleCounts shouldBe Map(levels.head.head -> 1)
    } finally MvCatalog.upsert(spark, saved)

    val leaf      = levels.head.head
    val unbounded = body(leaf, Seq("cwab_events"))
    sql(s"CREATE OR REPLACE MATERIALIZED VIEW $leaf AS $unbounded").collect()
    forget(leaf)
    val (replaced, replacementAnalyses) = admission(levels.last)
    replaced.lookups.map(_.input).toSet shouldBe levels.last.map("default." + _).toSet
    replacementAnalyses(leaf) shouldBe 1
  }
}
