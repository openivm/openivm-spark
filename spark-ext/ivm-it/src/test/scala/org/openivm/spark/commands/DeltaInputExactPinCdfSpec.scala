package org.openivm.spark.commands

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{DeltaSourcePolicy, FeatureGate, MvCatalog, MvMetadata}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import scala.jdk.CollectionConverters._

/** A definition whose written options only pin its reads exact, `WITH ('skipChangeCommits'='false')`, keeps the usual
  * path when relation-local inputs cannot serve it, as the same definition without annotations does. The usual path
  * reads every input exactly. Every other written option still refuses such a definition.
  */
class DeltaInputExactPinCdfSpec extends IvmParitySpecBase("delta-input-exact-pin") with CdfMode {

  private val Listed = FeatureGate.DeltaInputsSkipChangeCommitsDatabasesKey
  private val Cdf    = "TBLPROPERTIES ('delta.enableChangeDataFeed'='true')"
  private val Pin    = "WITH ('skipChangeCommits' = 'false')"
  private val mapper = new ObjectMapper()

  private def withConf[A](settings: (String, String)*)(body: => A): A = {
    settings.foreach { case (key, value) => spark.conf.set(key, value) }
    try body
    finally settings.foreach { case (key, _) => spark.conf.unset(key) }
  }

  private def table(name: String, columns: String, properties: String = "")(rows: String): Unit = {
    name.split('.').dropRight(1).foreach(db => spark.sql(s"CREATE DATABASE IF NOT EXISTS $db"))
    spark.sql(s"CREATE TABLE $name ($columns) USING DELTA $properties")
    spark.sql(s"INSERT INTO $name VALUES $rows")
    ()
  }

  private def meta(view: String): MvMetadata =
    MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get

  private def explained(view: String, query: String): JsonNode =
    mapper.readTree(sql(s"EXPLAIN CREATE MATERIALIZED VIEW $view AS $query").head().getString(0))

  private def messages(error: Throwable): String =
    Iterator.iterate(error)(_.getCause).takeWhile(_ != null).map(e => String.valueOf(e.getMessage)).mkString(" | ")

  // The latest rows of the newest partition: a window over all rows, which relation-local inputs cannot serve.
  private def latest(source: String, options: String = ""): String =
    s"""WITH ranked AS (SELECT k, ts, MAX(ts) OVER () AS latest FROM $source $options
       |  WHERE p = (SELECT MAX(p) FROM $source $options))
       |SELECT k, ts FROM ranked WHERE ts = latest""".stripMargin

  it("keeps the usual path for exact pins that relation-local inputs cannot serve, as without annotations") {
    table("xpin_src.xpin_t", "k STRING, ts INT, p INT", Cdf)("('a', 1, 1), ('b', 2, 1), ('c', 3, 2), ('d', 3, 2)")
    val (pinned, plain) = (latest("xpin_src.xpin_t", Pin), latest("xpin_src.xpin_t"))
    withConf(Listed -> "xpin_src", FeatureGate.CreateDefaultRefreshPolicyKey -> "INCREMENTAL STRICT") {
      val preview = explained("xpin_pinned_preview", pinned)
      messages(intercept[Exception](explained("xpin_plain_preview", plain))) should include(
        "OPENIVM_SKIP_PLAN_REQUIRED"
      )
      val inputs = preview.get("delta_inputs")
      inputs.get("relation_local").asBoolean() shouldBe false
      inputs.get("inputs").elements().asScala.map(_.get("options").asText()).toSet shouldBe Set("session")
      sql(s"CREATE MATERIALIZED VIEW xpin_pinned_mv AS $pinned")
      val rejected = messages(intercept[Exception](sql(s"CREATE MATERIALIZED VIEW xpin_refused_mv AS $plain")))
      rejected should include("xpin_src.xpin_t")
      rejected should include("no signed Delta input plan")
      MvCatalog.lookupReadOnly(spark, TableIdentifier("xpin_refused_mv")) shouldBe None
    }
    sql(s"CREATE MATERIALIZED VIEW xpin_plain_mv REFRESH POLICY INCREMENTAL STRICT AS $plain")
    meta("xpin_pinned_mv").properties should not contain key(DeltaSourcePolicy.Property)
    meta("xpin_pinned_mv").refreshTypeName shouldBe meta("xpin_plain_mv").refreshTypeName
    Seq(
      "INSERT INTO xpin_src.xpin_t VALUES ('e', 4, 2)",
      "UPDATE xpin_src.xpin_t SET ts = 5 WHERE k = 'c'",
      "DELETE FROM xpin_src.xpin_t WHERE k = 'c'",
      "INSERT INTO xpin_src.xpin_t VALUES ('f', 1, 3)"
    ).foreach { write =>
      spark.sql(write)
      Seq("xpin_pinned_mv", "xpin_plain_mv").foreach { view =>
        refreshMv(view)
        withClue(s"$view after $write: ")(assertMvCorrect(view, plain))
      }
    }
  }

  it("does not let an exact pin on one input discard another input's skip policy") {
    table("xpin_mix.xpin_facts", "k STRING, ts INT", Cdf)("('a', 1), ('b', 2)")
    table("xpin_mix.xpin_names", "k STRING, label STRING", Cdf)("('a', 'x'), ('b', 'y')")
    def query(options: String) =
      s"""WITH ranked AS (SELECT k, ts, MAX(ts) OVER () AS latest FROM xpin_mix.xpin_facts $options)
         |SELECT r.k, r.ts, n.label FROM ranked r JOIN xpin_mix.xpin_names n ON r.k = n.k
         |WHERE r.ts = r.latest""".stripMargin
    withConf(Listed -> "xpin_mix") {
      val refused = messages(intercept[Exception](sql(s"CREATE MATERIALIZED VIEW xpin_mix_mv AS ${query(Pin)}")))
      refused should include("OPENIVM_SKIP_PLAN_REQUIRED")
      refused should include("xpin_mix.xpin_names")
      MvCatalog.lookupReadOnly(spark, TableIdentifier("xpin_mix_mv")) shouldBe None
    }
  }

  it("keeps an exact pin that relation-local inputs serve relation-local") {
    table("xpin_keep.xpin_rows", "k STRING, v INT", Cdf)("('a', 1), ('b', 2)")
    withConf(Listed -> "xpin_keep") {
      sql(s"CREATE MATERIALIZED VIEW xpin_keep_mv AS SELECT k, v FROM xpin_keep.xpin_rows $Pin WHERE v > 0")
    }
    DeltaInputs.recordedPolicies(meta("xpin_keep_mv")).map { case (name, policy) =>
      name.split('.').last -> (policy.mode -> policy.skip)
    } shouldBe Map("xpin_rows" -> ("cdf" -> false))
    spark.sql("UPDATE xpin_keep.xpin_rows SET v = 5 WHERE k = 'a'")
    spark.sql("DELETE FROM xpin_keep.xpin_rows WHERE k = 'b'")
    refreshMv("xpin_keep_mv")
    assertMvCorrect("xpin_keep_mv", "SELECT k, v FROM xpin_keep.xpin_rows WHERE v > 0")
  }

  it("still refuses every other written option that relation-local inputs cannot serve") {
    table("xpin_ctl.xpin_cdf", "k STRING, ts INT, p INT", Cdf)("('a', 1, 1), ('b', 2, 1)")
    table("xpin_ctl.xpin_log", "k STRING, ts INT, p INT")("('a', 1, 1), ('b', 2, 1)")
    Seq(
      "xpin_skip_mv"  -> latest("xpin_ctl.xpin_cdf", "WITH ('changeFeedMode' = 'cdf', 'skipChangeCommits' = 'true')"),
      "xpin_mode_mv"  -> latest("xpin_ctl.xpin_cdf", "WITH ('changeFeedMode' = 'cdf', 'skipChangeCommits' = 'false')"),
      "xpin_nocdf_mv" -> latest("xpin_ctl.xpin_log", Pin)
    ).foreach { case (view, query) =>
      withClue(s"$view: ") {
        messages(intercept[Exception](sql(s"CREATE MATERIALIZED VIEW $view AS $query"))) should
          include("MATERIALIZED_VIEW_NOT_INCREMENTALIZABLE")
        MvCatalog.lookup(spark, TableIdentifier(view)) shouldBe None
      }
    }
  }
}
