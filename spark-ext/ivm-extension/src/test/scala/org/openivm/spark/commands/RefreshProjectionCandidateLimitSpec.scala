package org.openivm.spark.commands

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.spark.sql.{SparkSession, SparkSessionExtensions}
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.openivm.SparkSessionAccess
import org.openivm.spark.common.{FeatureGate, MvCatalog, RefreshProfileCatalog, StagingCatalog}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

import java.io.File
import java.security.MessageDigest
import java.util.UUID
import java.util.concurrent.{ConcurrentLinkedQueue, CyclicBarrier, Executors, TimeUnit}
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.concurrent.duration._
import scala.jdk.CollectionConverters._

/** Records the projection-candidate limit each optimizer run observes. */
object ProjectionLimitRecorder {
  val seen = new ConcurrentLinkedQueue[String]()

  object RecordingRule extends Rule[LogicalPlan] {
    override def apply(plan: LogicalPlan): LogicalPlan = {
      seen.add(SQLConf.get.getConfString(FeatureGate.ProjectionCandidateLimitSparkKey))
      plan
    }
  }
}

class ProjectionLimitRecorderExtension extends (SparkSessionExtensions => Unit) {
  override def apply(extensions: SparkSessionExtensions): Unit =
    extensions.injectOptimizerRule(_ => ProjectionLimitRecorder.RecordingRule)
}

class RefreshProjectionCandidateLimitSpec extends AnyFunSpec with Matchers with BeforeAndAfterAll {

  private val LimitKey = FeatureGate.ProjectionCandidateLimitSparkKey
  private val GateKey  = FeatureGate.ProjectionCandidateLimitEnabledKey

  private val warehouse           = new File(s"target/test-warehouse-pcl-${UUID.randomUUID().toString.take(8)}")
  private var spark: SparkSession = _

  override def beforeAll(): Unit = {
    super.beforeAll()
    warehouse.mkdirs()
    spark = SparkSession
      .builder()
      .master("local[1]")
      .appName("openivm-spark-ProjectionCandidateLimitSpec")
      .config(
        "spark.sql.extensions",
        "io.delta.sql.DeltaSparkSessionExtension,org.openivm.spark.OpenIvmSparkExtensions," +
          classOf[ProjectionLimitRecorderExtension].getName
      )
      .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
      .config("spark.openivm.enabled", "true")
      .config("spark.openivm.profile.refresh", "true")
      .config(FeatureGate.StateSyncAsyncEnabledKey, "false")
      .config("spark.sql.warehouse.dir", warehouse.getAbsolutePath)
      .config("spark.ui.enabled", "false")
      .config("spark.sql.shuffle.partitions", "1")
      .getOrCreate()
    MvCatalog.ensureTables(spark)
    StagingCatalog.ensureTables(spark)
    RefreshProfileCatalog.ensureTables(spark)
  }

  override def afterAll(): Unit =
    try {
      if (spark != null) {
        spark.stop()
        SparkSession.clearActiveSession()
        SparkSession.clearDefaultSession()
      }
      deleteDir(warehouse)
    } finally super.afterAll()

  private def deleteDir(file: File): Unit = {
    if (file.isDirectory) Option(file.listFiles()).toSeq.flatten.foreach(deleteDir)
    file.delete()
    ()
  }

  private def profileRows = spark.sql("SHOW OPENIVM REFRESH PROFILE").collect().toSeq

  private def stepDetails(step: String): Seq[String] =
    profileRows.filter(_.getString(4) == step).map(_.getString(6))

  private def assertMvCorrect(mv: String, expectedSql: String): Unit = {
    val actual   = spark.sql(s"SELECT k, s FROM $mv")
    val expected = spark.sql(expectedSql)
    actual.exceptAll(expected).count() shouldBe 0L
    expected.exceptAll(actual).count() shouldBe 0L
  }

  private def withSessionConf[A](key: String, value: String)(body: => A): A = {
    val prior = spark.conf.getOption(key)
    spark.conf.set(key, value)
    try body
    finally prior.fold(spark.conf.unset(key))(spark.conf.set(key, _))
  }

  private def observedDuring(body: => Any): Set[String] = {
    ProjectionLimitRecorder.seen.clear()
    body
    ProjectionLimitRecorder.seen.asScala.toSet
  }

  describe("FeatureGate.projectionCandidateLimitEnabled") {
    it("defaults OFF and follows the session conf") {
      val session = spark.newSession()
      FeatureGate.projectionCandidateLimitEnabled(session) shouldBe false
      session.conf.set(GateKey, "true")
      FeatureGate.projectionCandidateLimitEnabled(session) shouldBe true
      session.conf.set(GateKey, "false")
      FeatureGate.projectionCandidateLimitEnabled(session) shouldBe false
    }
  }

  describe("RefreshProjectionCandidateLimit on an isolated session") {
    it("preserves an inherited value when the gate is off") {
      val caller = spark.newSession()
      caller.conf.set(LimitKey, "7")
      SparkSessionAccess.withIsolatedSession(caller) { clone =>
        val outcome = RefreshProjectionCandidateLimit(clone)
        outcome.applied shouldBe false
        outcome.detail shouldBe "gate=off;applied=false;reason=gate_disabled;effective=7"
        clone.conf.get(LimitKey) shouldBe "7"
      }
      caller.conf.get(LimitKey) shouldBe "7"
    }

    it("caps only the clone when the gate is on") {
      val caller = spark.newSession()
      val before = caller.conf.get(LimitKey)
      caller.conf.set(GateKey, "true")
      SparkSessionAccess.withIsolatedSession(caller) { clone =>
        val outcome = RefreshProjectionCandidateLimit(clone)
        outcome.applied shouldBe true
        outcome.detail shouldBe s"gate=on;applied=true;inherited=$before;effective=1"
        clone.conf.get(LimitKey) shouldBe "1"
      }
      caller.conf.get(LimitKey) shouldBe before
      spark.conf.get(LimitKey) shouldBe before
    }

    it("leaves the caller and its active session untouched when the refresh fails") {
      val caller = spark.newSession()
      val before = caller.conf.get(LimitKey)
      caller.conf.set(GateKey, "true")
      SparkSessionAccess.withActiveSession(caller) {
        intercept[IllegalStateException] {
          SparkSessionAccess.withIsolatedSession(caller) { clone =>
            RefreshProjectionCandidateLimit(clone).applied shouldBe true
            throw new IllegalStateException("refresh failed")
          }
        }.getMessage shouldBe "refresh failed"
        SparkSession.getActiveSession shouldBe Some(caller)
      }
      caller.conf.get(LimitKey) shouldBe before
    }

    it("keeps concurrent clones of one caller isolated") {
      val caller                        = spark.newSession()
      val before                        = caller.conf.get(LimitKey)
      val barrier                       = new CyclicBarrier(2)
      def sync(): Unit                  = { barrier.await(30, TimeUnit.SECONDS); () }
      val pool                          = Executors.newFixedThreadPool(2)
      implicit val ec: ExecutionContext = ExecutionContext.fromExecutor(pool)
      try {
        val capped = Future {
          SparkSessionAccess.withIsolatedSession(caller) { clone =>
            clone.conf.set(GateKey, "true")
            RefreshProjectionCandidateLimit(clone).applied shouldBe true
            sync()
            val during = clone.conf.get(LimitKey)
            sync()
            during
          }
        }
        val sibling = Future {
          SparkSessionAccess.withIsolatedSession(caller) { clone =>
            sync()
            val during = clone.conf.get(LimitKey)
            RefreshProjectionCandidateLimit(clone).applied shouldBe false
            sync()
            (during, clone.conf.get(LimitKey))
          }
        }
        Await.result(capped, 60.seconds) shouldBe "1"
        Await.result(sibling, 60.seconds) shouldBe ((before, before))
        caller.conf.get(LimitKey) shouldBe before
      } finally pool.shutdownNow()
    }
  }

  describe("persisted-state digests under the cap") {
    // The settings digest as frozen main computed it, before the cap existed, leaving out the keys in `without`.
    def frozenDigest(session: SparkSession, without: Set[String] = Set.empty): String = {
      val conf    = session.sessionState.conf
      val defined = conf.getAllDefinedConfs.map(entry => entry._1 -> entry._2).toMap
      val sql = (defined ++ conf.getAllConfs).toVector
        .filter { case (key, _) =>
          key.startsWith("spark.sql.") && !without(key) &&
          !Seq("spark.sql.adaptive.", "spark.sql.autoBroadcastJoinThreshold", "spark.sql.optimizer.runtime")
            .exists(key.startsWith)
        }
        .sortBy(_._1)
      val encoded = new ObjectMapper().writeValueAsBytes(sql.map { case (key, value) => Array(key, value) }.toArray)
      session.version + ":" + MessageDigest.getInstance("SHA-256").digest(encoded).map(b => f"${b & 255}%02x").mkString
    }

    def digest(session: SparkSession): String =
      FullSourceSnapshot
        .capture(session, Seq("pcl_t_snap"), session.table("pcl_t_snap").queryExecution.analyzed)
        .map(_.settings)
        .get

    // Every recorded settings digest a FULL snapshot taken in `session` matches.
    def accepted(session: SparkSession): List[String] =
      FullSourceSnapshot.settingsCandidates(session, plans = Seq(session.table("pcl_t_snap").queryExecution.analyzed))

    val callerLimits = Seq(None, Some("31"))

    it("keeps the FULL snapshot digest of frozen main, with the gate off or on and the key unset or explicit") {
      spark.sql("CREATE TABLE pcl_t_snap (k INT, v INT) USING DELTA")
      spark.sql("INSERT INTO pcl_t_snap VALUES (1, 10)")
      callerLimits.foreach { explicit =>
        val caller = spark.newSession()
        explicit.foreach(caller.conf.set(LimitKey, _))
        val actual = digest(caller)
        val frozen = frozenDigest(caller)
        // A new digest leaves out only the warehouse location, and a view main recorded still matches.
        actual shouldBe frozenDigest(caller, without = Set("spark.sql.warehouse.dir"))
        accepted(caller) should contain(frozen)
        SparkSessionAccess.withIsolatedSession(caller) { clone =>
          clone.conf.set(GateKey, "true")
          RefreshProjectionCandidateLimit(clone).applied shouldBe true
          clone.conf.get(LimitKey) shouldBe "1"
          digest(clone) shouldBe actual
          accepted(clone) should contain(frozen)
          SparkSessionAccess.withIsolatedSession(clone) { nested =>
            RefreshProjectionCandidateLimit(nested).applied shouldBe true
            digest(nested) shouldBe actual
            accepted(nested) should contain(frozen)
          }
        }
        SparkSessionAccess.withIsolatedSession(caller) { clone =>
          RefreshProjectionCandidateLimit(clone).applied shouldBe false
          digest(clone) shouldBe actual
          accepted(clone) should contain(frozen)
        }
      }
    }

    it("still tracks a changed limit that no refresh injected, and settings that change rows") {
      val untouched = spark.newSession()
      val raw       = spark.newSession()
      raw.conf.set(LimitKey, "1")
      digest(raw) should not be digest(untouched)
      val ansi = spark.newSession()
      ansi.conf.set("spark.sql.ansi.enabled", (!ansi.conf.get("spark.sql.ansi.enabled").toBoolean).toString)
      digest(ansi) should not be digest(untouched)
    }

    it("hits the FULL source snapshot on an unchanged source with the gate on, key unset or explicit") {
      callerLimits.zip(Seq("unset", "explicit")).foreach { case (explicit, label) =>
        val source  = s"pcl_t_full_$label"
        val view    = s"pcl_mv_full_$label"
        val body    = s"SELECT k, SUM(v) AS s FROM $source GROUP BY k"
        val hash    = "c3e97ab4070c4c018aff2d0fc3a78f2a"
        val refresh = s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS"
        spark.sql(s"CREATE TABLE $source (k INT, v INT) USING DELTA")
        spark.sql(s"INSERT INTO $source VALUES (1, 10), (2, 20)")
        explicit.foreach(spark.conf.set(LimitKey, _))
        try {
          val properties = s"TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}' = '$hash')"
          spark.sql(s"CREATE MATERIALIZED VIEW $view $properties REFRESH POLICY FULL AS $body")
          withSessionConf(GateKey, "true") {
            val unchanged = spark.sql(refresh).head()
            unchanged.getAs[String]("outcome") shouldBe "no_pending_deltas"
            unchanged.getAs[String]("reason") shouldBe "policy_full"
            spark.sql(s"INSERT INTO $source VALUES (3, 30)")
            val changed = spark.sql(refresh).head()
            changed.getAs[String]("outcome") shouldBe "full_refresh_executed"
            val reused = spark.sql(refresh).head()
            reused.getAs[String]("outcome") shouldBe "no_pending_deltas"
          }
          assertMvCorrect(view, body)
        } finally spark.conf.unset(LimitKey)
      }
    }
  }

  describe("REFRESH MATERIALIZED VIEW") {
    it("plans under the cap only when the gate is on, and records it") {
      spark.sql("CREATE TABLE pcl_t_on (k INT, v INT) USING DELTA")
      spark.sql("INSERT INTO pcl_t_on VALUES (1, 10), (2, 20)")
      spark.sql("CREATE MATERIALIZED VIEW pcl_mv_on AS SELECT k, SUM(v) AS s FROM pcl_t_on GROUP BY k")
      spark.sql("INSERT INTO pcl_t_on VALUES (1, 5), (3, 7)")
      val before = spark.conf.get(LimitKey)
      RefreshProfileCatalog.removeAll(spark)

      val seen = withSessionConf(GateKey, "true") {
        observedDuring(spark.sql("REFRESH MATERIALIZED VIEW pcl_mv_on").collect())
      }

      seen should contain("1")
      spark.conf.get(LimitKey) shouldBe before
      stepDetails(RefreshProjectionCandidateLimit.StepName) shouldBe
        Seq(s"gate=on;applied=true;inherited=$before;effective=1")
      stepDetails("execute_refresh_sql_stmt") should not be empty
      stepDetails("execute_full_refresh_attempt") shouldBe empty
      assertMvCorrect("pcl_mv_on", "SELECT k, SUM(v) AS s FROM pcl_t_on GROUP BY k")
      observedDuring(spark.sql("SELECT k, s FROM pcl_mv_on").collect()) shouldBe Set(before)
    }

    it("leaves a caller-set value alone when the gate is off") {
      spark.sql("CREATE TABLE pcl_t_off (k INT, v INT) USING DELTA")
      spark.sql("INSERT INTO pcl_t_off VALUES (1, 10), (2, 20)")
      spark.sql("CREATE MATERIALIZED VIEW pcl_mv_off AS SELECT k, SUM(v) AS s FROM pcl_t_off GROUP BY k")
      spark.sql("INSERT INTO pcl_t_off VALUES (1, 5), (3, 7)")
      RefreshProfileCatalog.removeAll(spark)

      val seen = withSessionConf(LimitKey, "7") {
        observedDuring(spark.sql("REFRESH MATERIALIZED VIEW pcl_mv_off").collect())
      }

      seen should contain("7")
      seen should not contain "1"
      val details = stepDetails(RefreshProjectionCandidateLimit.StepName)
      details should have size 1
      details.head should endWith("status=skipped;gate=off;applied=false;reason=gate_disabled;effective=7")
      stepDetails("execute_refresh_sql_stmt") should not be empty
      stepDetails("execute_full_refresh_attempt") shouldBe empty
      assertMvCorrect("pcl_mv_off", "SELECT k, SUM(v) AS s FROM pcl_t_off GROUP BY k")
    }

    it("does not cap CREATE MATERIALIZED VIEW") {
      spark.sql("CREATE TABLE pcl_t_create (k INT, v INT) USING DELTA")
      spark.sql("INSERT INTO pcl_t_create VALUES (1, 10), (2, 20)")

      val seen = withSessionConf(GateKey, "true") {
        observedDuring(
          spark.sql("CREATE MATERIALIZED VIEW pcl_mv_create AS SELECT k, SUM(v) AS s FROM pcl_t_create GROUP BY k")
        )
      }

      seen should not contain "1"
      assertMvCorrect("pcl_mv_create", "SELECT k, SUM(v) AS s FROM pcl_t_create GROUP BY k")
    }
  }
}
