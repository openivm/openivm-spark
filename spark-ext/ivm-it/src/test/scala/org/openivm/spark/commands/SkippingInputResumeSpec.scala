package org.openivm.spark.commands

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{
  DeltaSourcePolicy,
  FeatureGate,
  MvCatalog,
  MvMetadata,
  OpenIvmInputRebaselineRequiredException,
  RefreshPolicy,
  RetainedDeltaRows
}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** ALTER MATERIALIZED VIEW ... RESUME INPUTS FROM CURRENT SNAPSHOT (#518). A view over skip-listed inputs whose refresh
  * refuses with OPENIVM_INPUT_REBASELINE_REQUIRED resumes from its inputs' current snapshots: exactly where the
  * commits it skipped can still be read, and as those snapshots hold the rows where they cannot, which its cut reports.
  */
class SkippingInputResumeSpec extends IvmParitySpecBase("skipping-input-resume") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.DeltaAutoCompactKey                         -> "false",
    FeatureGate.StateSyncAsyncEnabledKey                    -> "false",
    FeatureGate.DeltaInputsSkipChangeCommitsDatabasesKey    -> "sir_landing",
    "spark.databricks.delta.retentionDurationCheck.enabled" -> "false"
  )

  private val json = new ObjectMapper()

  override def beforeAll(): Unit = {
    super.beforeAll()
    spark.sql("CREATE DATABASE IF NOT EXISTS sir_landing")
    ()
  }

  /** A skip-listed input, and a ledger of the rows a reader that skips its change commits accepts. */
  private final class Feed(name: String) {
    val input  = s"sir_landing.$name"
    val ledger = s"${name}_ledger"
    Seq(input, ledger).foreach { table =>
      sql(s"CREATE TABLE $table (k INT, v INT) USING DELTA")
      sql(s"INSERT INTO $table VALUES (1, 10), (2, 20)")
    }

    def append(rows: String): Unit = Seq(input, ledger).foreach(table => sql(s"INSERT INTO $table VALUES $rows"))

    /** A change commit the view skips. */
    def skip(statement: String): Unit = spark.sql(statement.replace("$input", input)).collect()

    // A week without a refresh: maintenance compacts the input and VACUUM deletes every file it no longer reads.
    def compactAndVacuum(): Unit = {
      spark.sql(s"OPTIMIZE $input").collect()
      spark.sql(s"VACUUM $input RETAIN 0 HOURS").collect()
    }
  }

  private def create(view: String, query: String): Unit =
    sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $query").collect()

  private def resume(view: String): Unit =
    sql(s"ALTER MATERIALIZED VIEW $view RESUME INPUTS FROM CURRENT SNAPSHOT").collect()

  private def entry(view: String): JsonNode =
    json
      .readTree(MvCatalog.lookup(spark, TableIdentifier(view)).get.properties(DeltaSourcePolicy.Property))
      .get("sources")
      .get(0)

  private def causes(error: Throwable): List[Throwable] =
    Iterator.iterate(error)(_.getCause).takeWhile(_ != null).toList

  /** The refresh refuses with the typed condition, names the statement that resumes the view, and changes nothing. */
  private def refused(view: String): Unit = {
    val before   = (entry(view).toString, mvDataVersion(view))
    val failure  = intercept[Exception](refreshMv(view))
    val messages = causes(failure).map(e => String.valueOf(e.getMessage))
    withClue(messages.mkString("\n")) {
      causes(failure).exists(_.isInstanceOf[OpenIvmInputRebaselineRequiredException]) shouldBe true
      messages.exists(_.contains(OpenIvmInputRebaselineRequiredException.remedy(view))) shouldBe true
    }
    (entry(view).toString, mvDataVersion(view)) shouldBe before
  }

  it("resumes a view whose unread appends VACUUM removed with every row it accepted") {
    val feed                 = new Feed("sir_appends")
    def query(table: String) = s"SELECT k, COUNT(*) AS n, SUM(v) AS s FROM $table GROUP BY k"
    create("sir_appends_mv", query(feed.input))
    // A view that can refresh resumes as a refresh does.
    resume("sir_appends_mv")
    entry("sir_appends_mv").has("resumed") shouldBe false
    // The row a DELETE the view read and skipped removed stays accepted.
    feed.skip("DELETE FROM $input WHERE k = 2")
    refreshMv("sir_appends_mv")
    feed.append("(1, 5)")
    feed.append("(3, 30)")
    feed.append("(2, 2)")
    feed.compactAndVacuum()
    refused("sir_appends_mv")
    resume("sir_appends_mv")
    assertMvCorrect("sir_appends_mv", query(feed.ledger))
    val kept = entry("sir_appends_mv").get("resumed")
    (
      kept.get("accepted_rows").asText(),
      kept.get("accepted_commits").asLong(),
      kept.get("unread_skipped_commits").asInt()
    ) shouldBe
      (("compensated_snapshot", 3L, 0))
    MvCatalog
      .lookup(spark, TableIdentifier("sir_appends_mv"))
      .get
      .refreshPolicy shouldBe RefreshPolicy.IncrementalStrict
    feed.append("(4, 40)")
    refreshMv("sir_appends_mv")
    entry("sir_appends_mv").has("resumed") shouldBe false
    assertMvCorrect("sir_appends_mv", query(feed.ledger))
  }

  it("resumes past a skipped commit whose files VACUUM removed unread, and reports it") {
    val feed                 = new Feed("sir_unread")
    def query(table: String) = s"SELECT k, v FROM $table"
    MvCommandHelper.withSessionConf(spark, Map(FeatureGate.RetainedCopyEnabledKey -> "true")) {
      create("sir_unread_mv", query(feed.input))
    }
    feed.skip("DELETE FROM $input WHERE k = 1")
    val deleted = spark.sql(s"DESCRIBE HISTORY ${feed.input} LIMIT 1").head().getAs[Long]("version")
    feed.append("(3, 30)")
    feed.compactAndVacuum()
    refused("sir_unread_mv")
    resume("sir_unread_mv")
    // The old accepted row stays, and the current snapshot supplies the append.
    assertMvCorrect("sir_unread_mv", query(feed.ledger))
    entry("sir_unread_mv").get("resumed").get("accepted_rows").asText() shouldBe "merged_copy"
    val kept = entry("sir_unread_mv").get("resumed")
    kept.get("unread_skipped_commits").asInt() shouldBe 1
    kept.get("unread_skipped_versions").get(0).asLong() shouldBe deleted
    feed.append("(4, 40)")
    refreshMv("sir_unread_mv")
    assertMvCorrect("sir_unread_mv", query(feed.ledger))
  }

  it("resumes without a compensation that a foreign write changed") {
    val feed                 = new Feed("sir_forged")
    def query(table: String) = s"SELECT k, v FROM $table"
    create("sir_forged_mv", query(feed.input))
    feed.skip("DELETE FROM $input WHERE k = 1")
    refreshMv("sir_forged_mv")
    spark.sql(s"INSERT INTO delta.`${entry("sir_forged_mv").get("compensation").get("path").asText()}` SELECT 9, 90, 1")
    feed.append("(3, 30)")
    refused("sir_forged_mv")
    resume("sir_forged_mv")
    // Reconstruct the accepted rows instead of trusting the modified compensation.
    assertMvCorrect("sir_forged_mv", query(feed.ledger))
    entry("sir_forged_mv").get("resumed").get("accepted_rows").asText() shouldBe "merged_copy"
  }

  it("restates a strict view from an exact retained copy when skipped history is unreadable") {
    val feed                 = new Feed("sir_cine_copy")
    def query(table: String) = s"SELECT k, v FROM $table"
    def cine(): Unit =
      sql(
        s"CREATE MATERIALIZED VIEW IF NOT EXISTS sir_cine_copy_mv REFRESH POLICY INCREMENTAL STRICT AS ${query(feed.input)}"
      )
        .collect()
    MvCommandHelper.withSessionConf(spark, Map(FeatureGate.RetainedCopyEnabledKey -> "true"))(cine())
    feed.skip("DELETE FROM $input WHERE k = 1")
    val deleted = spark.sql(s"DESCRIBE HISTORY ${feed.input} LIMIT 1").head().getAs[Long]("version")
    feed.append("(3, 30)")
    feed.compactAndVacuum()
    cine()
    assertMvCorrect("sir_cine_copy_mv", query(feed.ledger))
    val resumed = entry("sir_cine_copy_mv").get("resumed")
    resumed.get("accepted_rows").asText() shouldBe "merged_copy"
    resumed.get("unread_skipped_commits").asInt() shouldBe 1
    resumed.get("unread_skipped_versions").get(0).asLong() shouldBe deleted
    feed.append("(4, 40)")
    refreshMv("sir_cine_copy_mv")
    assertMvCorrect("sir_cine_copy_mv", query(feed.ledger))
    entry("sir_cine_copy_mv").has("resumed") shouldBe false
  }

  it("refuses a restating CREATE when unread skipped history has no retained copy") {
    val feed                 = new Feed("sir_cine_missing")
    def query(table: String) = s"SELECT k, v FROM $table"
    def cine(): Unit =
      sql(
        s"CREATE MATERIALIZED VIEW IF NOT EXISTS sir_cine_missing_mv REFRESH POLICY INCREMENTAL STRICT AS ${query(feed.input)}"
      )
        .collect()
    cine()
    feed.skip("DELETE FROM $input WHERE k = 1")
    feed.append("(3, 30)")
    feed.compactAndVacuum()
    val before = (
      entry("sir_cine_missing_mv").toString,
      mvDataVersion("sir_cine_missing_mv"),
      spark.table("sir_cine_missing_mv").collect().toVector
    )
    val failure = intercept[Exception](cine())
    causes(failure).exists(_.isInstanceOf[OpenIvmInputRebaselineRequiredException]) shouldBe true
    (
      entry("sir_cine_missing_mv").toString,
      mvDataVersion("sir_cine_missing_mv"),
      spark.table("sir_cine_missing_mv").collect().toVector
    ) shouldBe before
  }

  it("starts a fresh snapshot baseline only when a skipped file is missing and the operator opts in") {
    val feed    = new Feed("sir_fresh")
    val view    = "sir_fresh_mv"
    val sqlBody = s"SELECT k, v FROM ${feed.input}"
    val hash    = "0123456789abcdef0123456789abcdef"
    def declare(): Unit = {
      sql(
        s"CREATE MATERIALIZED VIEW IF NOT EXISTS $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
          s"REFRESH POLICY INCREMENTAL STRICT AS $sqlBody"
      ).collect()
      ()
    }
    def guarded(): Unit = {
      sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").collect()
      ()
    }
    declare()
    feed.skip("DELETE FROM $input WHERE k = 1")
    feed.append("(3, 30)")
    feed.compactAndVacuum()
    refused(view)
    intercept[Exception](declare()).getMessage should include("freshSnapshotOnExpiredSkip.enabled=true")
    val id = MvCatalog.lookup(spark, TableIdentifier(view)).get.properties(MvMetadata.TargetDeltaTableIdKey)
    MvCommandHelper.withSessionConf(
      spark,
      Map("spark.openivm.deltaInputs.freshSnapshotOnExpiredSkip.enabled" -> "true")
    ) {
      val stopped = new IllegalStateException("stopped before fresh snapshot publication")
      CommandConcurrencyInjection.withBeforeRefreshFinalize(throw stopped) {
        causes(intercept[Exception] { declare(); guarded() }) should contain(stopped)
      }
    }
    val written = mvDataVersion(view)
    val intent  = json.readTree(RetainedDeltaRows.pending(spark, view).get)
    val point   = json.readTree(intent.get("cut").asText()).get("sources").get(0)
    point.path("resumed").path("accepted_rows").asText() shouldBe "fresh_snapshot"
    point.get("baseline_version").asLong() shouldBe point.get("version").asLong()
    declare(); guarded()
    mvDataVersion(view) shouldBe written
    RetainedDeltaRows.pending(spark, view) shouldBe None
    entry(view).get("baseline_version") shouldBe point.get("baseline_version")
    assertMvCorrect(view, sqlBody)
    val after = MvCatalog.lookup(spark, TableIdentifier(view)).get
    after.refreshPolicy shouldBe RefreshPolicy.IncrementalStrict
    after.properties(MvMetadata.TargetDeltaTableIdKey) shouldBe id
    feed.skip("UPDATE $input SET v=200 WHERE k=2")
    feed.append("(4, 40)")
    declare(); guarded()
    assertMvCorrect(view, "SELECT * FROM VALUES (2,20),(3,30),(4,40) AS t(k,v)")
  }

  it("merges a copy of a skip-listed input with its current snapshot when it resumes the input") {
    val feed                 = new Feed("sir_copy")
    def query(table: String) = s"SELECT k, v FROM $table"
    MvCommandHelper.withSessionConf(spark, Map(FeatureGate.RetainedCopyEnabledKey -> "true")) {
      create("sir_copy_mv", query(feed.input))
      feed.skip("DELETE FROM $input WHERE k = 1")
      refreshMv("sir_copy_mv")
      feed.append("(3, 30)")
      feed.append("(4, 40)")
      feed.compactAndVacuum()
      refused("sir_copy_mv")
      resume("sir_copy_mv")
      // Every row the copy accepted stays, and the appends it never read come from the snapshot.
      assertMvCorrect("sir_copy_mv", query(feed.ledger))
      entry("sir_copy_mv").get("resumed").get("accepted_rows").asText() shouldBe "merged_copy"
      feed.append("(5, 50)")
      refreshMv("sir_copy_mv")
      assertMvCorrect("sir_copy_mv", query(feed.ledger))
    }
  }
}
