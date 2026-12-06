package org.openivm.spark.streaming

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.catalyst.plans.logical.{EventTimeWatermark, Filter}
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.openivm.spark.commands.CreateStreamingTableCommand
import org.openivm.spark.common.{ChangeFeedMode, FeatureGate}
import org.scalatest.funspec.AnyFunSpec

class ArnWindowCdfSpec       extends ArnWindowFinalitySpec(ChangeFeedMode.Cdf)
class ArnWindowInterceptSpec extends ArnWindowFinalitySpec(ChangeFeedMode.Intercept)

abstract class ArnWindowFinalitySpec(mode: ChangeFeedMode) extends AnyFunSpec with StreamingSqlTestSupport {

  override protected def beforeAll(): Unit = {
    val key      = FeatureGate.ChangeFeedModeKey
    val previous = sys.props.put(key, mode.value)
    try super.beforeAll()
    finally previous.fold(sys.props.remove(key))(sys.props.put(key, _))
    ChangeFeedMode.fromSession(spark) shouldBe mode
  }

  it(s"publishes only final ARN day winners through an AvailableNow restart and strict MV in ${mode.value} mode") {
    val prefix  = s"arn_final_${mode.value}"
    val upsert  = s"${prefix}_upsert"
    val delete  = s"${prefix}_delete"
    val root    = s"${prefix}_root"
    val control = s"${prefix}_raw"
    val mv      = s"${prefix}_mv"
    val cols    = "entity_id, is_delete, day_end, payload"
    val sources = Seq(upsert, delete)
    sources.foreach { source =>
      spark.sql(
        s"CREATE TABLE $source (entity_id INT, event_time TIMESTAMP, payload STRING) USING DELTA " +
          "TBLPROPERTIES ('delta.enableChangeDataFeed'='true')"
      )
    }

    def candidates(streaming: Boolean): String =
      sources
        .map { source =>
          val relation =
            if (streaming)
              s"STREAM($source) WITH ('ignoreChanges'='true', 'ignoreDeletes'='true', " +
                "'maxFilesPerTrigger'='1000000') WATERMARK event_time DELAY OF INTERVAL 1 DAY"
            else source
          s"SELECT entity_id, ${source == delete} AS is_delete, event_time, payload FROM $relation AS s"
        }
        .mkString(" UNION ALL ")
    def winners(streaming: Boolean): String =
      s"""WITH change_candidates AS (${candidates(streaming)})
         |SELECT entity_id, is_delete, window(event_time, '1 day').end AS day_end,
         |       max_by(payload, event_time) AS payload
         |FROM change_candidates GROUP BY entity_id, is_delete, window(event_time, '1 day')""".stripMargin
    def run(table: String, query: String): SqlCompletedRun =
      createStreamingSqlToCompletion(
        s"CREATE STREAMING TABLE $table " +
          s"TBLPROPERTIES ('trigger'='availableNow', 'outputMode'='append', 'delta.enableChangeDataFeed'='true') AS $query"
      )
    def append(day: Int, hour: Int, payload: String, id: Int = 1): Unit =
      sources.foreach { source =>
        insertRows(source, f"($id, TIMESTAMP '2024-01-$day%02d $hour%02d:00:00', '$payload')")
      }
    def watermark(run: SqlCompletedRun): String =
      run.progress.flatMap(p => Option(p.eventTime.get("watermark"))).last
    def batch: DataFrame    = spark.sql(winners(streaming = false))
    def rootRows: DataFrame = spark.sql(s"SELECT $cols FROM $root")
    def mvRows: DataFrame   = spark.sql(s"SELECT $cols FROM $mv")
    def controlRun(): Unit = {
      run(control, candidates(streaming = true))
      assertFramesBagEqual(spark.table(control), spark.sql(candidates(streaming = false)))
    }

    append(1, 12, "first")
    append(3, 12, "pending")
    val first = run(root, winners(streaming = true))
    watermark(first) shouldBe "2024-01-02T12:00:00.000Z"
    assertFramesBagEqual(rootRows, batch.where("payload = 'first'"))
    controlRun()
    spark.sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS SELECT $cols FROM $root").collect()
    assertFramesBagEqual(mvRows, rootRows)

    append(3, 14, "revised")
    append(5, 12, "tail")
    val second = run(root, winners(streaming = true))
    second.status.queryId shouldBe first.status.queryId
    watermark(second) shouldBe "2024-01-04T12:00:00.000Z"
    second.progress.flatMap(_.stateOperators).map(_.numRowsDroppedByWatermark).sum shouldBe 0L
    controlRun()
    spark.sql(s"REFRESH MATERIALIZED VIEW $mv").collect()
    assertFramesBagEqual(mvRows, rootRows)
    rootRows.exceptAll(batch).count() shouldBe 0L
    val tail = batch.where("payload = 'tail'")
    tail.count() shouldBe 2L
    assertFramesBagEqual(batch.exceptAll(rootRows), tail)

    run(root, winners(streaming = true)).inputRows shouldBe 0L
    assertFramesBagEqual(batch.exceptAll(rootRows), tail)

    // Advance both branch watermarks, and introduce an explicitly late row as a separate control.
    append(8, 12, "advance")
    append(1, 10, "late", id = 2)
    val advanced = run(root, winners(streaming = true))
    advanced.progress.flatMap(_.stateOperators).map(_.numRowsDroppedByWatermark).sum shouldBe 2L
    assertFramesBagEqual(rootRows, batch.where("payload NOT IN ('advance', 'late')"))
    controlRun()
  }

  it(s"pins the min watermark at epoch when a UNION branch filters out every row in ${mode.value} mode") {
    val prefix  = s"arn_filter_${mode.value}"
    val upsert  = s"${prefix}_upsert"
    val delete  = s"${prefix}_delete"
    val root    = s"${prefix}_root"
    val sources = Seq(upsert, delete)
    spark.conf.get("spark.sql.streaming.multipleWatermarkPolicy") shouldBe "min"
    sources.foreach { source =>
      spark.sql(
        s"CREATE TABLE $source (entity_id INT, event_time TIMESTAMP, payload STRING, resource_type STRING) " +
          "USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true')"
      )
    }

    def candidates(streaming: Boolean): String =
      sources
        .map { source =>
          val relation =
            if (streaming)
              s"STREAM($source) WITH ('ignoreChanges'='true', 'ignoreDeletes'='true', " +
                "'maxFilesPerTrigger'='1000000') WATERMARK event_time DELAY OF INTERVAL 1 DAY"
            else source
          val filter = if (source == delete) " WHERE LOWER(CAST(resource_type AS STRING)) = 'wanted'" else ""
          s"SELECT entity_id, ${source == delete} AS is_delete, event_time, payload FROM $relation AS s$filter"
        }
        .mkString(" UNION ALL ")
    def winners(streaming: Boolean): String =
      s"""WITH change_candidates AS (${candidates(streaming)})
         |SELECT entity_id, is_delete, window(event_time, '1 day').end AS day_end,
         |       max_by(payload, event_time) AS payload
         |FROM change_candidates GROUP BY entity_id, is_delete, window(event_time, '1 day')""".stripMargin
    def createSql: String =
      s"CREATE STREAMING TABLE $root " +
        "TBLPROPERTIES ('trigger'='availableNow', 'outputMode'='append', 'delta.enableChangeDataFeed'='true') AS " +
        winners(streaming = true)
    def run(): SqlCompletedRun = createStreamingSqlToCompletion(createSql)
    def append(day: Int, hour: Int, payload: String): Unit =
      sources.foreach { source =>
        val resourceType = if (source == delete) "unrelated" else "wanted"
        insertRows(source, f"(1, TIMESTAMP '2024-01-$day%02d $hour%02d:00:00', '$payload', '$resourceType')")
      }
    def batch: DataFrame    = spark.sql(winners(streaming = false))
    def rootRows: DataFrame = spark.table(root)
    def assertPinned(completed: SqlCompletedRun, groups: Long, latestEvent: String): Unit = {
      completed.progress should not be empty
      completed.progress.flatMap(p => Option(p.eventTime.get("watermark"))).distinct shouldBe
        Seq("1970-01-01T00:00:00.000Z")
      completed.progress.flatMap(p => Option(p.eventTime.get("max"))) should contain(latestEvent)
      completed.progress.flatMap(_.stateOperators).map(_.numRowsDroppedByWatermark).sum shouldBe 0L
      completed.progress.last.stateOperators.map(_.numRowsTotal).sum shouldBe groups
      completed.progress.last.stateOperators.map(_.numRowsRemoved).sum shouldBe 0L
      batch.count() shouldBe groups
      assertFramesBagEqual(rootRows, batch.limit(0))
      assertFramesBagEqual(batch.exceptAll(rootRows), batch)
    }

    append(1, 12, "first")
    append(3, 12, "pending")
    val query = spark.sessionState.sqlParser.parsePlan(createSql) match {
      case command: CreateStreamingTableCommand => command.spec.query
      case other                                => fail(s"Expected a streaming CREATE, got ${other.nodeName}")
    }
    val analyzed =
      StreamingDatasetAccess.ofRows(spark, StreamingViewResolver.expand(spark, query)).queryExecution.analyzed
    analyzed.collect {
      case filter: Filter
          if filter.condition.references.exists(_.name == "resource_type") &&
            filter.child.exists(_.isInstanceOf[EventTimeWatermark]) =>
        filter
    }.size shouldBe 1
    val watermarks = spark.sessionState.optimizer.execute(analyzed).collect { case mark: EventTimeWatermark => mark }
    watermarks.size shouldBe 2
    watermarks.count(_.child.exists {
      case filter: Filter => filter.condition.references.exists(_.name == "resource_type")
      case _              => false
    }) shouldBe 1

    val first = run()
    assertPinned(first, groups = 2L, latestEvent = "2024-01-03T12:00:00.000Z")

    append(3, 14, "revised")
    append(8, 12, "advance")
    val second = run()
    second.status.queryId shouldBe first.status.queryId
    assertPinned(second, groups = 3L, latestEvent = "2024-01-08T12:00:00.000Z")
    second.progress
      .flatMap(_.sources)
      .groupBy(_.description)
      .values
      .map(_.map(_.numInputRows).sum)
      .toSeq
      .sorted shouldBe
      Seq(2L, 2L)
    spark.table(delete).count() shouldBe 4L
    spark.table(delete).where("LOWER(CAST(resource_type AS STRING)) = 'wanted'").count() shouldBe 0L

    val retry = run()
    retry.status.queryId shouldBe first.status.queryId
    retry.inputRows shouldBe 0L
    assertFramesBagEqual(rootRows, batch.limit(0))
    assertFramesBagEqual(batch.exceptAll(rootRows), batch)
  }
}
