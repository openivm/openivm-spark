package org.openivm.spark.common.rocksdb

import java.io.File
import java.nio.file.Files
import java.util.concurrent.{CountDownLatch, ExecutionException, FutureTask, TimeUnit}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger}
import org.apache.hadoop.fs.Path
import org.apache.logging.log4j.Level
import org.apache.logging.log4j.core.{LogEvent, LoggerContext}
import org.apache.logging.log4j.core.appender.AbstractAppender
import org.apache.logging.log4j.core.config.Property
import org.apache.logging.log4j.core.layout.PatternLayout
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.commands.{
  CommandConcurrencyInjection,
  DropMaterializedViewCommand,
  OpenIvmCascadeDroppedException
}
import org.openivm.spark.common.{FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, InterceptMode, IvmParityMode, IvmParitySpecBase}
import org.scalatest.LoneElement._
import org.scalatest.concurrent.Eventually.{eventually, timeout}
import org.scalatest.time.{Seconds, Span}

import scala.jdk.CollectionConverters._

private[rocksdb] object MaterializedDropProofs {
  def targets(warehouse: String): Set[String] = {
    val dir = new File(warehouse, "_openivm-materialized-drops-v1").toPath
    if (Files.notExists(dir)) return Set.empty
    val files = Files.walk(dir)
    try
      files.iterator().asScala.filter(p => Files.isRegularFile(p)).map(_.getParent.getParent.getFileName.toString).toSet
    finally files.close()
  }
}

abstract class MaterializedDropCascadeScenarios extends IvmParitySpecBase("mv-drop-cascade") {
  self: IvmParityMode =>

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StatePathKey    -> new File(warehouseDir, "state").getAbsolutePath,
    FeatureGate.StateSyncUriKey -> new File(warehouseDir, "remote").toURI.toString
  )

  it("replans an overlapping CASCADE after another DROP removes their shared reader") {
    spark.conf.set(FeatureGate.StateSyncAsyncEnabledKey, "false")
    val db = s"mdc_overlap_$modeLabel"
    sql(s"CREATE DATABASE $db")
    sql(s"CREATE TABLE $db.src USING DELTA AS SELECT 1 AS id")
    for (view <- Seq("a", "b", "keep"))
      sql(s"CREATE MATERIALIZED VIEW $db.$view AS SELECT id FROM $db.src")
    sql(s"CREATE MATERIALIZED VIEW $db.shared AS SELECT a.id FROM $db.a a JOIN $db.b b ON a.id = b.id")
    sql(s"CREATE MATERIALIZED VIEW $db.only_a AS SELECT id FROM $db.a")

    def drop(view: String): Seq[String] =
      sql(s"DROP MATERIALIZED VIEW $db.$view CASCADE").collect().toSeq.map(_.getString(0))

    val discovered = new CountDownLatch(1)
    val resume     = new CountDownLatch(1)
    val firstPlan  = new AtomicBoolean(true)
    val first = new FutureTask[Seq[String]](() =>
      CommandConcurrencyInjection.sampleStage.withValue(Some { stage =>
        if (stage == "cascade_readers" && firstPlan.compareAndSet(true, false)) {
          discovered.countDown()
          assert(resume.await(90, TimeUnit.SECONDS))
        }
      })(drop("a"))
    )
    val planner = new Thread(first, "overlapping-cascade")
    planner.setDaemon(true)
    planner.start()
    try {
      discovered.await(30, TimeUnit.SECONDS) shouldBe true
      drop("b") shouldBe Seq(s"spark_catalog.$db.shared")
      for (behaviour <- Seq("CASCADE", "RESTRICT"))
        intercept[AnalysisException](
          sql(s"DROP MATERIALIZED VIEW $db.shared $behaviour").collect()
        ).getSqlState shouldBe "42P01"
      resume.countDown()
      first.get(90, TimeUnit.SECONDS) shouldBe Seq(s"spark_catalog.$db.only_a")
      assertMvCorrect(s"$db.keep", "SELECT 1 AS id")
    } finally {
      resume.countDown()
      planner.join(90000L)
    }
  }

  it("refuses a CASCADE when another session creates a reader after its plan") {
    spark.conf.set(FeatureGate.StateSyncAsyncEnabledKey, "false")
    val db = s"mdc_late_$modeLabel"
    sql(s"CREATE DATABASE $db")
    sql(s"CREATE TABLE $db.src USING DELTA AS SELECT 1 AS id")
    sql(s"CREATE MATERIALIZED VIEW $db.p AS SELECT id FROM $db.src")
    sql(s"CREATE MATERIALIZED VIEW $db.leaf AS SELECT id FROM $db.p")

    val planned = new CountDownLatch(1)
    val resume  = new CountDownLatch(1)
    val listed  = new AtomicInteger()
    val drop = new FutureTask[Unit](() =>
      CommandConcurrencyInjection.sampleStage.withValue(Some { stage =>
        // The second listing is the leaf's: the readers of p are already in the plan.
        if (stage == "cascade_readers" && listed.incrementAndGet() == 2) {
          planned.countDown()
          assert(resume.await(90, TimeUnit.SECONDS))
        }
      }) { sql(s"DROP MATERIALIZED VIEW $db.p CASCADE").collect(); () }
    )
    val session = new Thread(drop, "late-reader-cascade")
    session.setDaemon(true)
    session.start()
    try {
      planned.await(30, TimeUnit.SECONDS) shouldBe true
      sql(s"CREATE MATERIALIZED VIEW $db.late AS SELECT id FROM $db.p")
      resume.countDown()
      val refusal = intercept[ExecutionException](drop.get(90, TimeUnit.SECONDS)).getCause
      refusal.getMessage should include("dependencies changed during DROP admission")
      for (view <- Seq("p", "leaf", "late")) assertMvCorrect(s"$db.$view", "SELECT 1 AS id")
    } finally {
      resume.countDown()
      session.join(90000L)
    }
  }

  Seq("late", "leaf", "stream").foreach { reader =>
    it(s"refuses a CASCADE whose first plan failed when '$reader' was created after it listed the readers") {
      spark.conf.set(FeatureGate.StateSyncAsyncEnabledKey, "false")
      val db = s"mdc_failed_${reader}_$modeLabel"
      sql(s"CREATE DATABASE $db")
      sql(s"CREATE TABLE $db.src USING DELTA AS SELECT 1 AS id")
      sql(s"CREATE MATERIALIZED VIEW $db.p AS SELECT id FROM $db.src")
      sql(s"CREATE MATERIALIZED VIEW $db.leaf AS SELECT id FROM $db.p")
      val changed = new AtomicBoolean()
      val session = spark.newSession()
      val archive = FeatureGate.StreamingCheckpointArchiveUriKey
      for (s <- Seq(spark, session)) s.conf.set(archive, new File(warehouseDir, "archive").toURI.toString)
      val create  = if (reader == "stream") "STREAMING TABLE" else "MATERIALIZED VIEW"
      val source  = if (reader == "stream") s"STREAM $db.p" else s"$db.p"
      def writers = session.streams.active.toSeq
      try
        intercept[AnalysisException] {
          CommandConcurrencyInjection.sampleStage.withValue(Some { stage =>
            if (stage == "cascade_readers" && changed.compareAndSet(false, true)) {
              val other = new FutureTask[Unit](() => {
                session.sql(s"DROP MATERIALIZED VIEW $db.leaf").collect()
                session.sql(s"CREATE $create $db.$reader AS SELECT id FROM $source").collect()
                writers.foreach(_.processAllAvailable())
                ()
              })
              new Thread(other).start()
              other.get(90, TimeUnit.SECONDS)
            }
          })(sql(s"DROP MATERIALIZED VIEW $db.p CASCADE").collect())
        }.getMessage should include("dependencies changed during DROP admission")
      finally {
        spark.conf.unset(archive)
        writers.foreach(_.stop())
      }
      for (view <- Seq("p", reader)) assertMvCorrect(s"$db.$view", "SELECT 1 AS id")
    }
  }

  Seq(false, true).foreach { async =>
    it(s"reports a parent DROP, rebuilds both models and drops a three-level chain with IF EXISTS (async $async)") {
      spark.conf.set(FeatureGate.StateSyncAsyncEnabledKey, async.toString)
      val db = s"mdc_${modeLabel}_$async"
      sql(s"CREATE DATABASE $db")
      sql(s"CREATE TABLE $db.src (k INT, v INT) USING DELTA")
      sql(s"INSERT INTO $db.src VALUES (1, 10), (2, 20), (2, 5)")
      val child = s"SELECT k, s FROM $db.p WHERE s > 0"
      sql(s"CREATE MATERIALIZED VIEW $db.p AS SELECT k, SUM(v) AS s FROM $db.src GROUP BY k")
      sql(s"CREATE MATERIALIZED VIEW $db.c AS $child")

      def drop(statement: String, expected: Seq[String]): Unit = {
        val targets = (expected :+ "p").map(t => MvCatalog.lookupStored(spark, TableIdentifier(t, Some(db))).get)
        val rows    = sql(statement).collect().toSeq
        if (async) eventually(timeout(Span(30, Seconds))) {
          OpenIvmStateSync.allBackupStatesIdleForTesting shouldBe true
        }
        MaterializedDropProofs.targets(warehouseDir) shouldBe empty
        rows.map(_.getAs[String]("dropped_dependent")) shouldBe expected.map(t => s"spark_catalog.$db.$t")
        targets.foreach { meta =>
          MvCatalog.lookupStored(spark, meta.name) shouldBe empty
          spark.catalog.tableExists(s"$db.${meta.name.table}") shouldBe false
          spark.catalog.tableExists(s"$db.${meta.name.table}__ivm_data") shouldBe false
          val path = new Path(meta.location)
          path.getFileSystem(spark.sessionState.newHadoopConf()).exists(path) shouldBe false
        }
      }

      def restrict(statement: String, dependents: String*): Unit = {
        val refusal = intercept[AnalysisException](sql(statement).collect()).getMessage
        Seq("OPENIVM_DROP_RESTRICTED", "retained-only history", "CASCADE", "root first").foreach(part =>
          refusal should include(part)
        )
        dependents.foreach(t => refusal should include(s"$db.$t"))
        assertMvCorrect(s"$db.c", child)
      }
      restrict(s"DROP MATERIALIZED VIEW $db.p", "c")
      drop(s"DROP MATERIALIZED VIEW $db.p CASCADE", Seq("c"))
      def guardedRefresh(table: String) = sql(
        s"REFRESH MATERIALIZED VIEW $db.$table EXPECT QUERY HASH '0123456789abcdef0123456789abcdef' IF EXISTS"
      ).head()
      def removed() = intercept[OpenIvmCascadeDroppedException](guardedRefresh("c"))
      val receipt   = removed()
      receipt.root should include(s"$db.p")
      receipt.condition shouldBe "OPENIVM_CASCADE_DROPPED"
      intercept[AnalysisException](sql(s"REFRESH MATERIALIZED VIEW $db.c").collect()).getSqlState shouldBe "42P01"
      guardedRefresh("never").getAs[String]("status") shouldBe "absent"
      val changed = s"SELECT k, SUM(v) AS s, COUNT(*) AS n, MAX(v) AS mx FROM $db.src GROUP BY k"
      sql(s"CREATE MATERIALIZED VIEW $db.p AS $changed")
      removed().operationId shouldBe receipt.operationId
      sql(s"CREATE MATERIALIZED VIEW IF NOT EXISTS $db.c AS $child")
      sql(s"INSERT INTO $db.src VALUES (1, 1), (3, 30)")
      sql(s"REFRESH MATERIALIZED VIEW $db.p")
      sql(s"REFRESH MATERIALIZED VIEW $db.c")
      assertMvCorrect(s"$db.p", changed)
      assertMvCorrect(s"$db.c", s"SELECT k, s FROM ($changed) p WHERE s > 0")

      sql(s"CREATE MATERIALIZED VIEW $db.d AS SELECT k FROM $db.c")
      val guarded = s"DROP MATERIALIZED VIEW IF EXISTS $db.p"
      restrict(guarded, "c", "d")
      spark.conf.set(FeatureGate.DropDefaultBehaviorKey, "cascade")
      val warnings = List.newBuilder[String]
      val logger   = LoggerContext.getContext(false).getLogger(classOf[DropMaterializedViewCommand].getName)
      val capture = new AbstractAppender(db, null, PatternLayout.createDefaultLayout(), false, Property.EMPTY_ARRAY) {
        override def append(event: LogEvent): Unit =
          if (event.getLevel == Level.WARN) warnings += event.getMessage.getFormattedMessage
      }
      capture.start()
      logger.addAppender(capture)
      try {
        restrict(s"$guarded RESTRICT", "c", "d")
        drop(guarded, Seq("d", "c"))
        sql(guarded).collect() shouldBe empty
      } finally {
        spark.conf.unset(FeatureGate.DropDefaultBehaviorKey)
        logger.removeAppender(capture)
        capture.stop()
      }
      warnings.result().loneElement should (include(s"spark_catalog.$db.p") and include(
        s"spark_catalog.$db.d, spark_catalog.$db.c"
      ))
    }

    it(s"names the streaming grandchild before stopping any writer and reports the mixed DROP (async $async)") {
      spark.conf.set(FeatureGate.StateSyncAsyncEnabledKey, async.toString)
      val archive = FeatureGate.StreamingCheckpointArchiveUriKey
      val db      = s"mds_${modeLabel}_$async"
      sql(s"CREATE DATABASE $db")
      sql(s"CREATE TABLE $db.src (id INT) USING DELTA")
      sql(s"INSERT INTO $db.src VALUES (1), (2)")
      sql(s"CREATE MATERIALIZED VIEW $db.p AS SELECT id FROM $db.src")
      sql(s"CREATE MATERIALIZED VIEW $db.c AS SELECT id FROM $db.p")
      val id     = sql(s"CREATE STREAMING TABLE $db.s AS SELECT id FROM STREAM $db.c").head().getAs[String]("query_id")
      val writer = Option(spark.streams.get(id)).getOrElse(fail("No streaming writer"))
      val drop   = s"DROP MATERIALIZED VIEW IF EXISTS $db.p CASCADE"
      try {
        writer.processAllAvailable()
        val restricted = intercept[AnalysisException](sql(s"DROP MATERIALIZED VIEW $db.p")).getMessage
        restricted should (include("OPENIVM_DROP_RESTRICTED") and include(s"$db.s"))
        writer.isActive shouldBe true
        val failure = intercept[AnalysisException](sql(drop).collect())
        Seq(s"$db.p", s"spark_catalog.$db.c", s"spark_catalog.$db.s", archive, "required by streaming table").foreach {
          part =>
            failure.getMessage should include(part)
        }
        writer.isActive shouldBe true
        Seq("p", "c", "s").foreach(t => assertMvCorrect(s"$db.$t", s"SELECT id FROM $db.src"))
        spark.conf.set(archive, new File(warehouseDir, "archive").toURI.toString)
        sql(drop).collect().map(r => r.getString(0) -> r.getAs[String]("kind")).toSeq shouldBe
          Seq(s"spark_catalog.$db.s" -> "streaming", s"spark_catalog.$db.c" -> "materialized")
        writer.isActive shouldBe false
        Seq("p", "c", "s").foreach(t => spark.catalog.tableExists(s"$db.$t") shouldBe false)
      } finally {
        spark.conf.unset(archive)
        writer.stop()
      }
    }
  }
}

class MaterializedDropCascadeSpec    extends MaterializedDropCascadeScenarios with InterceptMode
class MaterializedDropCascadeCdfSpec extends MaterializedDropCascadeScenarios with CdfMode
