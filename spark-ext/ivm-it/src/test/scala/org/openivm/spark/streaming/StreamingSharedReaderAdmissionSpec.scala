package org.openivm.spark.streaming

import java.util.concurrent.{Callable, CountDownLatch, Executors, TimeUnit}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicLong}

import org.apache.spark.sql.Row
import org.openivm.spark.commands.CommandConcurrencyInjection
import org.openivm.spark.telemetry.OpenIvmExecutionSpan
import org.scalatest.funspec.AnyFunSpec

class StreamingSharedReaderAdmissionSpec extends AnyFunSpec with StreamingSqlTestSupport {

  private def roots(prefix: String, n: Int): Seq[String] = {
    createDeltaSource(s"${prefix}_src", "id INT, v INT")
    insertRows(s"${prefix}_src", "(1, 10), (1, 10), (2, NULL), (NULL, 30)")
    val names = (0 until n).map(i => s"${prefix}_$i")
    names.foreach { name =>
      process(createStreamingSql(s"CREATE STREAMING TABLE $name AS SELECT id, v FROM STREAM ${prefix}_src"))
    }
    val union = names.map(name => s"SELECT id, v FROM $name").mkString(" UNION ALL ")
    spark.sql(s"CREATE MATERIALIZED VIEW ${prefix}_shared AS $union").collect()
    spark.sql(s"CREATE MATERIALIZED VIEW ${prefix}_leaf AS SELECT id, v FROM ${prefix}_shared").collect()
    names
  }

  private def changed(name: String, source: String): String =
    s"CREATE STREAMING TABLE $name OPTIONS ('onQueryChange'='rebuild') AS " +
      s"SELECT id + 10 AS id, v FROM STREAM $source"

  it("admits eight changed streams with shared two-level readers once in one concurrent round") {
    val prefix   = "ssra_eight"
    val names    = roots(prefix, 8)
    val targets  = names.map(n => StreamingTableMetadata.resolveDeltaTarget(spark, Seq(n), requireTableIdMarker = true))
    val previous = spark.streams.active.map(_.id).toSet
    val ready    = new CountDownLatch(8)
    val start    = new CountDownLatch(1)
    val planned  = new CountDownLatch(8)
    val until    = new AtomicLong()
    val workers  = Executors.newFixedThreadPool(8)
    StreamingTableManager.setAfterRebuildPlanHookForTesting { () =>
      until.compareAndSet(0L, System.nanoTime() + TimeUnit.SECONDS.toNanos(15))
      planned.countDown()
      // Old admissions must all capture the shared readers before the first reset removes them.
      planned.await(math.max(0L, until.get() - System.nanoTime()), TimeUnit.NANOSECONDS)
      ()
    }
    try {
      val pending = names.map { name =>
        workers.submit(new Callable[Array[Row]] {
          override def call(): Array[Row] = {
            ready.countDown()
            assert(start.await(30, TimeUnit.SECONDS))
            val span = OpenIvmExecutionSpan.start(name, "create")
            try {
              val rows = spark.sql(changed(name, s"${prefix}_src")).collect()
              span.complete("created", Thread.currentThread().getName)
              rows
            } finally OpenIvmExecutionSpan.finishActive("failed", Thread.currentThread().getName)
          }
        })
      }
      ready.await(30, TimeUnit.SECONDS) shouldBe true
      start.countDown()
      pending.map(_.get(180, TimeUnit.SECONDS)).foreach { rows =>
        rows should have size 1
        val query = spark.streams.get(rows.head.getAs[String]("query_id"))
        process(query)
      }
      names.zip(targets).foreach { case (name, original) =>
        assertBagEqual(name, s"SELECT id + 10 AS id, v FROM ${prefix}_src")
        val archives = archivedManagedTargets(original.name, original.identity)
        archives should have size 1
        checkpointArchiveReason(archives.head) shouldBe "rebuild"
        StreamingTableMetadata.pendingResetIntent(spark, original.identity) shouldBe None
      }
      Seq("shared", "leaf").foreach(n => spark.catalog.tableExists(s"${prefix}_$n") shouldBe false)
    } finally {
      start.countDown()
      StreamingTableManager.setAfterRebuildPlanHookForTesting(() => ())
      workers.shutdownNow()
      workers.awaitTermination(60, TimeUnit.SECONDS)
      spark.streams.active.filterNot(q => previous(q.id)).foreach(_.stop())
    }
  }

  it("admits a rebuild after a managed CASCADE removes its shared readers") {
    val prefix = "ssra_cascade"
    val names  = roots(prefix, 2)
    val root   = StreamingTableMetadata.resolveDeltaTarget(spark, Seq(names.head), requireTableIdMarker = true)
    StreamingTableManager.setAfterRebuildPlanHookForTesting { () =>
      spark.sql(s"DROP MATERIALIZED VIEW ${prefix}_shared CASCADE").collect()
    }
    try process(createStreamingSql(changed(names.head, s"${prefix}_src")))
    finally StreamingTableManager.setAfterRebuildPlanHookForTesting(() => ())
    assertBagEqual(names.head, s"SELECT id + 10 AS id, v FROM ${prefix}_src")
    assertBagEqual(names.last, s"SELECT id, v FROM ${prefix}_src")
    archivedManagedTargets(root.name, root.identity) should have size 1
    Seq("shared", "leaf").foreach(n => spark.catalog.tableExists(s"${prefix}_$n") shouldBe false)
  }

  it("admits two streaming drops after one removes their shared readers") {
    val prefix  = "ssra_drop"
    val names   = roots(prefix, 2)
    val planned = new CountDownLatch(2)
    val workers = Executors.newFixedThreadPool(2)
    try {
      val pending = names.map { name =>
        workers.submit(new Callable[Array[Row]] {
          override def call(): Array[Row] =
            CommandConcurrencyInjection.sampleStage.withValue(Some { stage =>
              if (stage == "streaming_drop_plan") {
                planned.countDown()
                assert(planned.await(30, TimeUnit.SECONDS))
              }
            })(spark.sql(s"DROP STREAMING TABLE $name").collect())
        })
      }
      pending.foreach(_.get(180, TimeUnit.SECONDS) should have size 1)
      (names ++ Seq(s"${prefix}_shared", s"${prefix}_leaf"))
        .foreach(n => spark.catalog.tableExists(n) shouldBe false)
    } finally {
      workers.shutdownNow()
      workers.awaitTermination(60, TimeUnit.SECONDS)
    }
  }

  it("refuses a recreated reader before stopping the original writers") {
    val prefix   = "ssra_recreated"
    val names    = roots(prefix, 2)
    val original = StreamingTableMetadata.resolveDeltaTarget(spark, Seq(names.head), requireTableIdMarker = true)
    val writers  = spark.streams.active.map(_.id).toSet
    StreamingTableManager.setAfterRebuildPlanHookForTesting { () =>
      spark.sql(s"DROP MATERIALIZED VIEW ${prefix}_shared CASCADE").collect()
      spark.sql(s"CREATE MATERIALIZED VIEW ${prefix}_shared AS SELECT id, v FROM ${names.head}").collect()
    }
    val error =
      try intercept[org.apache.spark.sql.AnalysisException](spark.sql(changed(names.head, s"${prefix}_src")).collect())
      finally StreamingTableManager.setAfterRebuildPlanHookForTesting(() => ())
    error.getMessage should include("changed during rebuild admission")
    spark.streams.active.map(_.id).toSet shouldBe writers
    StreamingTableMetadata.pendingResetIntent(spark, original.identity) shouldBe None
    archivedManagedTargets(original.name, original.identity) shouldBe empty
    StreamingTableMetadata.resolveDeltaTarget(spark, Seq(names.head), requireTableIdMarker = true) shouldBe original
    names.foreach(name => assertBagEqual(name, s"SELECT id, v FROM ${prefix}_src"))
    assertBagEqual(s"${prefix}_shared", s"SELECT id, v FROM ${prefix}_src")
  }

  it("retries a first inventory only after the sibling cascade finishes") {
    val prefix      = "ssra_inventory"
    val names       = roots(prefix, 2)
    val previous    = spark.streams.active.map(_.id).toSet
    val listed      = new CountDownLatch(1)
    val removedLeaf = new CountDownLatch(1)
    val retry       = new CountDownLatch(1)
    val finish      = new CountDownLatch(1)
    val first       = new AtomicBoolean(true)
    val workers     = Executors.newFixedThreadPool(2)
    StreamingTableManager.setBeforeCascadeDropHookForTesting { target =>
      if (target.name.last == s"${prefix}_shared") {
        removedLeaf.countDown()
        assert(finish.await(60, TimeUnit.SECONDS))
      }
    }
    try {
      val b = workers.submit(new Callable[Row] {
        override def call(): Row =
          CommandConcurrencyInjection.sampleStage.withValue(Some { stage =>
            if (stage == "cascade_registered" && first.compareAndSet(true, false)) {
              listed.countDown()
              assert(removedLeaf.await(60, TimeUnit.SECONDS))
            }
            if (stage == "cascade_retry") retry.countDown()
          })(spark.sql(changed(names.last, s"${prefix}_src")).collect().head)
      })
      listed.await(30, TimeUnit.SECONDS) shouldBe true
      val a = workers.submit(new Callable[Row] {
        override def call(): Row = spark.sql(changed(names.head, s"${prefix}_src")).collect().head
      })
      val retried = retry.await(60, TimeUnit.SECONDS)
      if (!retried && b.isDone) b.get(1, TimeUnit.SECONDS)
      retried shouldBe true
      b.isDone shouldBe false
      finish.countDown()
      Seq(a, b).foreach { pending =>
        val row = pending.get(180, TimeUnit.SECONDS)
        process(spark.streams.get(row.getAs[String]("query_id")))
      }
      names.foreach { name =>
        assertBagEqual(name, s"SELECT id + 10 AS id, v FROM ${prefix}_src")
        val target = StreamingTableMetadata.resolveDeltaTarget(spark, Seq(name), requireTableIdMarker = true)
        archivedManagedTargets(target.name, target.identity) should have size 1
      }
    } finally {
      finish.countDown()
      removedLeaf.countDown()
      StreamingTableManager.setBeforeCascadeDropHookForTesting((_: StreamingTableCascadeTarget) => ())
      workers.shutdownNow()
      workers.awaitTermination(60, TimeUnit.SECONDS)
      spark.streams.active.filterNot(q => previous(q.id)).foreach(_.stop())
    }
  }
}
