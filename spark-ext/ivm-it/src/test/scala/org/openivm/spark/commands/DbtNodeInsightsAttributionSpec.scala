package org.openivm.spark.commands

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.apache.spark.sql.Row
import org.openivm.spark.common.FeatureGate
import org.openivm.spark.insights.OpenIvmInsightsContract.{CaptureStatus, Code, EventType, FailureCode, Operation}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}
import org.openivm.spark.testkit.TestPools

import java.io.File
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.Files
import java.util.UUID
import java.util.concurrent.{Callable, ExecutionException, Executors, TimeUnit}
import scala.concurrent.duration._
import scala.concurrent.{Await, Future}

/** A Py4J JavaGateway, as Fabric uses, serves each call on whichever of its threads is free, so dbt's BEGIN for a node
  * and that node's statements run on different JVM threads. Each dbt node's statements name it in dbt's query comment,
  * and the engine attributes them by that, not by the request identity the serving thread holds.
  */
class DbtNodeInsightsAttributionSpec extends IvmParitySpecBase("dbt-node-attribution") with CdfMode {
  import DbtNodeInsightsAttributionSpec.Node

  override protected def sparkMaster: String = "local[4,4]"

  private def telemetryDir = s"$warehouseDir/telemetry"

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    FeatureGate.ProfileRefreshKey        -> "false",
    FeatureGate.OneLakeTelemetryDirKey   -> telemetryDir
  )

  private val mapper     = new ObjectMapper()
  private val invocation = UUID.randomUUID().toString
  private val SpanPrefix = "OPENIVM_EXECUTION_SPAN "

  describe("OpenIVM statements of dbt nodes on a shared gateway") {
    it("attributes each concurrent node's statements to its own request, whichever gateway thread serves them") {
      val nodes = Seq(Node("a"), Node("b"), Node("c"))
      nodes.foreach(createSource)
      withGateway(nodes.size) { gateway =>
        nodes.zipWithIndex.foreach { case (node, thread) => gateway.on(thread)(sql(begin(node)).collect()) }
        // The materialization's statements when the view's query hash is missing, each on a thread that began
        // another node and has served other nodes' statements.
        val sequences = nodes.map { node =>
          Seq(
            s"CREATE MATERIALIZED VIEW IF NOT EXISTS ${node.view} AS ${node.query}",
            s"SHOW TBLPROPERTIES ${node.view} ('dbt_query_hash')",
            annotation(node),
            s"DROP MATERIALIZED VIEW ${node.view}",
            s"CREATE MATERIALIZED VIEW ${node.view} AS ${node.query}"
          ).map(prepended(node.nodeId, _))
        }
        TestPools.withPool(nodes.size) { implicit ec =>
          val runs = sequences.zipWithIndex.map { case (statements, first) =>
            Future(statements.zipWithIndex.foreach { case (statement, step) =>
              gateway.on(first + 1 + step % 2)(spark.sql(statement).collect())
            })
          }
          Await.result(Future.sequence(runs), 10.minutes)
        }
        nodes.zipWithIndex.foreach { case (node, thread) => gateway.on(thread + 2)(sql(end(node)).collect()) }
        (0 until nodes.size).foreach(thread => gateway.on(thread)(threadIdentity()) shouldBe empty)
      }

      nodes.foreach { node =>
        val (status, events) = released(node)
        status.getAs[String]("capture_status") shouldBe CaptureStatus.Complete
        assertOwnViews(events, node)
        completed(events) should contain allOf (Operation.Create, Operation.Drop)
        codesOf(events) should contain allOf (Code.MvQueryHashDecisionAnnotated, Code.DropCascadePlan)
        val creates = spans(node.view, Operation.Create)
        creates should have size 2
        creates.foreach(span => identity(span) shouldBe (node.requestId -> node.nodeId))
      }
    }

    it("binds a node's statements whether dbt prepends or appends its query comment") {
      val head = Node("head")
      val tail = Node("tail")
      Seq(head, tail).foreach { node =>
        createSource(node)
        sql(s"CREATE MATERIALIZED VIEW ${node.view} AS ${node.query}").collect()
        sql(s"INSERT INTO ${node.source} VALUES (1, 5), (3, 30)")
      }
      def statements(node: Node, place: (String, String) => String) =
        Seq(
          s"CREATE MATERIALIZED VIEW IF NOT EXISTS ${node.view} AS ${node.query}",
          s"REFRESH MATERIALIZED VIEW ${node.view}"
        ).map(place(node.nodeId, _))
      withGateway(2) { gateway =>
        gateway.on(0)(sql(begin(head)).collect())
        gateway.on(1)(sql(begin(tail)).collect())
        TestPools.withPool(2) { implicit ec =>
          val runs = Seq(
            Future(statements(head, prepended).foreach(s => gateway.on(1)(spark.sql(s).collect()))),
            Future(statements(tail, appended).foreach(s => gateway.on(0)(spark.sql(s).collect())))
          )
          Await.result(Future.sequence(runs), 10.minutes)
        }
        gateway.on(1)(sql(end(head)).collect())
        gateway.on(0)(sql(end(tail)).collect())
      }

      Seq(head, tail).foreach { node =>
        val (status, events) = released(node)
        status.getAs[String]("capture_status") shouldBe CaptureStatus.Complete
        assertOwnViews(events, node)
        completed(events) should contain allOf (Operation.Create, Operation.Refresh)
        identity(onlySpan(node.view, Operation.Refresh)) shouldBe (node.requestId -> node.nodeId)
        assertMvCorrect(node.view, node.query)
      }
    }

    it("refuses an annotation whose query comment names a node without a running request") {
      val annotated = Node("annotated")
      sql(begin(annotated)).collect()
      try {
        // The annotation names a running request of another node than its comment names.
        val missing = intercept[Exception](sql(prepended("model.dna.absent", annotation(annotated))).collect())
        rootMessage(missing) should include(FailureCode.NodeRequestMissing)
        // Comments that name two nodes name neither.
        val twoNodes = intercept[Exception] {
          sql(appended("model.dna.absent", prepended(annotated.nodeId, annotation(annotated)))).collect()
        }
        rootMessage(twoNodes) should include(FailureCode.NodeRequestAmbiguous)
      } finally sql(end(annotated)).collect()
      codesOf(released(annotated)._2) should not contain Code.MvQueryHashDecisionAnnotated
    }

    it("refuses a second request for a running node and attributes the node's statements to neither") {
      val first = Node("twice")
      createSource(first)
      sql(begin(first)).collect()
      try {
        val second = Node("twice")
        rootMessage(intercept[Exception](sql(begin(second)).collect())) should include(
          FailureCode.NodeRequestConflict
        )
        val (status, _) = page(first.requestId)
        status.getAs[String]("capture_status") shouldBe CaptureStatus.Degraded
        status.getAs[String]("code") shouldBe FailureCode.NodeRequestAmbiguous
        rootMessage(intercept[Exception](sql(prepended(first.nodeId, annotation(first))).collect())) should include(
          FailureCode.NodeRequestAmbiguous
        )
        // The node's model statement still runs, even with a durable export, which it is no request's to make.
        withDurableExport {
          sql(prepended(first.nodeId, s"CREATE MATERIALIZED VIEW ${first.view} AS ${first.query}")).collect()
        }
        val created = identity(onlySpan(first.view, Operation.Create))._1
        Seq(first.requestId, second.requestId) should not contain created
      } finally sql(end(first)).collect()
      released(first)

      // Once the first request ends, the node begins again and its statements reach the new request.
      val again = Node("twice")
      sql(begin(again)).collect()
      sql(prepended(again.nodeId, s"REFRESH MATERIALIZED VIEW ${again.view}")).collect()
      sql(end(again)).collect()
      completed(released(again)._2) should contain(Operation.Refresh)
      identity(onlySpan(again.view, Operation.Refresh)) shouldBe (again.requestId -> again.nodeId)
    }

    it("leaves uncommented statements to thread-bound requests and keeps node-keyed BEGIN off the thread") {
      val keyed = Node("keyed")
      val bound = Node("bound")
      Seq(keyed, bound).foreach(createSource)
      sql(begin(keyed)).collect()
      threadIdentity() shouldBe empty
      sql(s"CREATE MATERIALIZED VIEW ${keyed.view} AS ${keyed.query}").collect()
      // RUN is not a dbt invocation UUID, so this request is bound to its thread.
      sql(
        s"OPENIVM INSIGHTS BEGIN REQUEST '${bound.requestId}' RUN 'run-bound' NODE '${bound.nodeId}' " +
          s"MATERIALIZATION 'materialized_view' TARGET '${bound.view}'"
      ).collect()
      sql(s"CREATE MATERIALIZED VIEW ${bound.view} AS ${bound.query}").collect()
      sql(end(bound)).collect()
      threadIdentity() shouldBe empty
      sql(end(keyed)).collect()

      viewsOf(released(keyed)._2) shouldBe empty
      val (status, events) = released(bound)
      status.getAs[String]("capture_status") shouldBe CaptureStatus.Complete
      assertOwnViews(events, bound)
      identity(onlySpan(bound.view, Operation.Create)) shouldBe (bound.requestId -> bound.nodeId)
    }

    it("restores the serving thread's own request after a node's statement succeeds or fails") {
      val legacy = Node("legacy")
      val node   = Node("served")
      createSource(node)
      withGateway(1) { gateway =>
        gateway.on(0)(
          sql(
            s"OPENIVM INSIGHTS BEGIN REQUEST '${legacy.requestId}' RUN 'run-legacy' NODE '${legacy.nodeId}' " +
              s"MATERIALIZATION 'materialized_view' TARGET '${legacy.view}'"
          ).collect()
        )
        val held = gateway.on(0)(threadIdentity())
        held shouldBe Seq(legacy.requestId, "run-legacy", legacy.nodeId)
        sql(begin(node)).collect()
        gateway.on(0)(
          spark.sql(prepended(node.nodeId, s"CREATE MATERIALIZED VIEW ${node.view} AS ${node.query}")).collect()
        )
        gateway.on(0)(threadIdentity()) shouldBe held
        intercept[Exception](
          gateway.on(0)(spark.sql(prepended(node.nodeId, s"REFRESH MATERIALIZED VIEW ${node.view}_absent")).collect())
        )
        gateway.on(0)(threadIdentity()) shouldBe held
        sql(end(node)).collect()
        gateway.on(0)(sql(end(legacy)).collect())
        gateway.on(0)(threadIdentity()) shouldBe empty
      }

      viewsOf(released(legacy)._2) shouldBe empty
      completed(released(node)._2) should contain(Operation.Create)
      identity(onlySpan(node.view, Operation.Create)) shouldBe (node.requestId -> node.nodeId)
    }

    it("keeps a comment-bound statement's request over a running request that targets its relation") {
      val owner = Node("owner")
      val rival = Node("rival")
      createSource(owner)
      sql(begin(rival)).collect()
      sql(begin(owner)).collect()
      // The owner's statement builds the relation that the rival request targets.
      sql(prepended(owner.nodeId, s"CREATE MATERIALIZED VIEW ${rival.view} AS ${owner.query}")).collect()
      sql(end(owner)).collect()
      sql(end(rival)).collect()

      identity(onlySpan(rival.view, Operation.Create)) shouldBe (owner.requestId -> owner.nodeId)
      viewsOf(released(rival)._2) shouldBe empty
      viewsOf(released(owner)._2) shouldBe Set(rival.view)
    }
  }

  // Single-thread executors standing in for the gateway's connection threads.
  private final class Gateway(size: Int) {
    private val threads = Vector.fill(size)(Executors.newSingleThreadExecutor())

    def on[A](thread: Int)(body: => A): A =
      try threads(thread % size).submit(new Callable[A] { override def call(): A = body }).get(5, TimeUnit.MINUTES)
      catch { case error: ExecutionException if error.getCause != null => throw error.getCause }

    def close(): Unit = threads.foreach(TestPools.drain(_))
  }

  private def withGateway[A](size: Int)(body: Gateway => A): A = {
    val gateway = new Gateway(size)
    try body(gateway)
    finally gateway.close()
  }

  // A campaign-scoped durable span export, which requires each exported span's request and node identity.
  private def withDurableExport[A](body: => A): A = {
    val settings = Map(
      FeatureGate.TelemetryUriKey        -> s"$warehouseDir/durable-telemetry",
      FeatureGate.TelemetryCampaignIdKey -> "dna-campaign",
      FeatureGate.TelemetryPhaseKey      -> "dna-phase"
    )
    settings.foreach { case (key, value) => spark.conf.set(key, value) }
    try body
    finally settings.keys.foreach(spark.conf.unset)
  }

  private def createSource(node: Node): Unit = {
    sql(s"CREATE TABLE ${node.source} (k INT, v BIGINT) USING DELTA")
    sql(s"INSERT INTO ${node.source} VALUES (1, 10), (2, 20)")
  }

  // dbt's default query comment, which dbt places before the statement or, with `append: true`, after it.
  private def comment(nodeId: String): String =
    s"""/* {"app": "dbt", "dbt_version": "1.9.4", "profile_name": "dna", "target_name": "dev", "node_id": "$nodeId"} */"""

  private def prepended(nodeId: String, statement: String): String = s"${comment(nodeId)}\n$statement"

  private def appended(nodeId: String, statement: String): String = s"$statement\n${comment(nodeId)};"

  private def begin(node: Node): String =
    s"OPENIVM INSIGHTS BEGIN REQUEST '${node.requestId}' RUN '$invocation' NODE '${node.nodeId}' " +
      s"MATERIALIZATION 'materialized_view' TARGET '${node.view}'"

  private def end(node: Node): String = s"OPENIVM INSIGHTS END REQUEST '${node.requestId}' STATUS SUCCEEDED"

  private def annotation(node: Node): String =
    s"OPENIVM INSIGHTS ANNOTATE MATERIALIZED VIEW QUERY HASH TARGET '${node.view}' OLD 'missing' " +
      "NEW '0123456789abcdef0123456789abcdef' POLICY 'rebuild' DECISION 'rebuild' REASON 'query_hash_missing' " +
      s"FOR REQUEST '${node.requestId}'"

  private def threadIdentity(): Seq[String] =
    Seq("openivm.request_id", "openivm.run_id", "openivm.node_id").flatMap(key =>
      Option(spark.sparkContext.getLocalProperty(key))
    )

  private def page(requestId: String): (Row, Seq[Row]) = {
    val rows = sql(s"SHOW OPENIVM INSIGHTS FOR REQUEST '$requestId' AFTER 0 LIMIT 1000").collect().toSeq
    rows.head -> rows.tail
  }

  private def released(node: Node): (Row, Seq[Row]) =
    try page(node.requestId)
    finally sql(s"OPENIVM INSIGHTS RELEASE REQUEST '${node.requestId}'").collect()

  private def shortName(name: String): String =
    name.split('.').last.stripPrefix("`").stripSuffix("`").toLowerCase(java.util.Locale.ROOT)

  private def viewsOf(events: Seq[Row]): Set[String] =
    events.flatMap(event => Option(event.getAs[String]("materialized_view"))).map(shortName).toSet

  // Each of the node's events that names a relation names the node's own view.
  private def assertOwnViews(events: Seq[Row], node: Node): Unit = {
    val views = viewsOf(events)
    views should contain(node.view)
    all(views) should include(node.view)
  }

  private def codesOf(events: Seq[Row]): Set[String] = events.map(_.getAs[String]("code")).toSet

  private def completed(events: Seq[Row]): Set[String] =
    events.filter(_.getAs[String]("event_type") == EventType.OperationCompleted).map(_.getAs[String]("operation")).toSet

  private def spans(view: String, operation: String): Seq[JsonNode] =
    Option(new File(telemetryDir).listFiles())
      .map(_.toSeq)
      .getOrElse(Seq.empty)
      .filter(_.getName.endsWith(".jsonl"))
      .flatMap(file => new String(Files.readAllBytes(file.toPath), UTF_8).split("\n").toSeq)
      .map(_.trim)
      .filter(_.startsWith(SpanPrefix))
      .map(line => mapper.readTree(line.stripPrefix(SpanPrefix)))
      .filter(span =>
        span.path("operation").asText() == operation && shortName(span.path("materialized_view").asText()) == view
      )

  private def onlySpan(view: String, operation: String): JsonNode = {
    val found = spans(view, operation)
    found should have size 1
    found.head
  }

  private def identity(span: JsonNode): (String, String) =
    span.path("request_id").asText() -> span.path("dbt_node_id").asText()

  private def rootMessage(error: Throwable): String =
    Iterator.iterate(error)(_.getCause).takeWhile(_ != null).map(e => String.valueOf(e.getMessage)).mkString("\n")
}

private object DbtNodeInsightsAttributionSpec {

  final case class Node(name: String) {
    val nodeId: String    = s"model.dna.$name"
    val requestId: String = s"dna-$name-${UUID.randomUUID().toString.take(8)}"
    val view: String      = s"dna_${name}_mv"
    val source: String    = s"dna_${name}_src"
    val query: String     = s"SELECT k, SUM(v) AS total FROM $source GROUP BY k"
  }
}
