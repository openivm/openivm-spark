package org.openivm.spark.commands

import org.apache.spark.sql.AnalysisException
import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, InterceptMode, IvmParityMode, IvmParitySpecBase}

/** A view that declares a unique key keeps its published rows when a refresh that would repeat the key is refused: the
  * refresh's commits and the RESTORE that takes them back out change no rows, so the views that read it keep refreshing
  * against them (#462). When the refused refresh stops before its RESTORE, its rows stay in the table unchecked: readers
  * wait with an error that names the refusal, and the view's next refresh restores and replays instead of publishing
  * them.
  */
abstract class RefusedKeyedUpstreamScenarios extends IvmParitySpecBase("refused-keyed-upstream") {
  self: IvmParityMode =>

  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")

  private val Violation = "MATERIALIZED_VIEW_UNIQUE_KEY_VIOLATED"
  private val Refused   = "MATERIALIZED_VIEW_UPSTREAM_REFRESH_REFUSED"

  private def join(p: String): String =
    s"SELECT f.id, f.k, f.amt, d.name FROM ${p}_fact f LEFT JOIN ${p}_dim d ON f.k = d.k"

  private def ranked(p: String): String =
    s"SELECT ROW_NUMBER() OVER (ORDER BY k, STRUCT(*)) AS sk, k, name FROM ${p}_dim"

  /** A dimension keyed on `k` and the views that read it, each with its query, refreshed once. */
  private def readers(p: String): Seq[(String, String)] = {
    sql(s"CREATE TABLE ${p}_seed (k STRING, name STRING) USING DELTA")
    sql(s"CREATE TABLE ${p}_fact (id INT, k STRING, amt INT) USING DELTA")
    sql(s"INSERT INTO ${p}_seed VALUES ('s1', 'one'), ('s2', 'two')")
    sql(s"INSERT INTO ${p}_fact VALUES (1, 's1', 10), (2, 's2', 20), (3, 's9', 30)")
    sql(
      s"""CREATE MATERIALIZED VIEW ${p}_dim TBLPROPERTIES ('openivm.contract.uniqueKey' = '["k"]')
         |REFRESH POLICY INCREMENTAL STRICT AS SELECT k, name FROM ${p}_seed""".stripMargin
    )
    val views = Seq(
      (s"${p}_join", "INCREMENTAL STRICT", join(p)),
      (s"${p}_auto", "AUTO", join(p)),
      (s"${p}_rank", "INCREMENTAL STRICT", ranked(p))
    )
    views.foreach { case (view, policy, query) =>
      sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY $policy AS $query")
    }
    sql(s"INSERT INTO ${p}_seed VALUES ('s3', 'three')")
    sql(s"INSERT INTO ${p}_fact VALUES (4, 's3', 40)")
    refreshMv(s"${p}_dim")
    val read = views.map { case (view, _, query) => view -> query }
    caughtUp(read)
    read
  }

  private def caughtUp(views: Seq[(String, String)]): Unit =
    views.foreach { case (view, query) =>
      refreshMv(view)
      withClue(s"$view: ")(assertMvCorrect(view, query))
    }

  private def refuse(p: String): Unit =
    intercept[AnalysisException](refreshMv(s"${p}_dim")).getMessage should include(
      s"$Violation: `${p}_dim` declares the unique key (k)"
    )

  it("refreshes the views that read a keyed view against its published rows while its refreshes are refused") {
    val views     = readers("rku_a")
    val published = spark.table("rku_a_dim").collect().toSet
    sql("INSERT INTO rku_a_seed VALUES ('s1', 'dup')")
    sql("INSERT INTO rku_a_fact VALUES (5, 's2', 50)")
    refuse("rku_a")
    caughtUp(views)
    // The next refusal takes its commits back out to the version the first RESTORE wrote.
    sql("INSERT INTO rku_a_fact VALUES (6, 's1', 60)")
    refuse("rku_a")
    caughtUp(views)
    spark.table("rku_a_dim").collect().toSet shouldBe published
    sql(s"CREATE MATERIALIZED VIEW rku_a_late REFRESH POLICY INCREMENTAL STRICT AS ${join("rku_a")}")
    assertMvCorrect("rku_a_late", join("rku_a"))
    sql("DELETE FROM rku_a_seed WHERE name = 'dup'")
    refreshMv("rku_a_dim")
    assertMvCorrect("rku_a_dim", "SELECT k, name FROM rku_a_seed")
    caughtUp(views :+ ("rku_a_late" -> join("rku_a")))
  }

  it("makes readers wait, naming the refusal, on rows a refused refresh stopped before taking back out") {
    val views     = readers("rku_b")
    val published = spark.table("rku_b_dim").collect().toSet
    sql("INSERT INTO rku_b_seed VALUES ('s1', 'dup')")
    sql("INSERT INTO rku_b_fact VALUES (5, 's2', 50)")
    CommandConcurrencyInjection.withBeforeRefusalRestore(throw new IllegalStateException("stopped")) {
      refuse("rku_b")
    }
    views.foreach { case (view, _) =>
      withClue(s"$view: ") {
        val error = intercept[AnalysisException](refreshMv(view)).getMessage
        error should include(s"$Refused: ")
        error should include("`rku_b_dim`")
        error should include("2 of its rows share the value ('s1')")
      }
    }
    // The view's next refresh doesn't publish the rows it never checked: it restores them and is refused again.
    refuse("rku_b")
    spark.table("rku_b_dim").collect().toSet shouldBe published
    caughtUp(views)
    sql("DELETE FROM rku_b_seed WHERE name = 'dup'")
    refreshMv("rku_b_dim")
    assertMvCorrect("rku_b_dim", "SELECT k, name FROM rku_b_seed")
    caughtUp(views)
  }
}

class RefusedKeyedUpstreamCdfSpec extends RefusedKeyedUpstreamScenarios with CdfMode

class RefusedKeyedUpstreamSpec extends RefusedKeyedUpstreamScenarios with InterceptMode
