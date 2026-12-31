package org.openivm.spark.commands

/** A new driver has proven no view's stored rows, as every scheduled dbt run starts, so a source VACUUM alone, with no
  * commit on the view's own table, strands the views whose history it removed (#413).
  */
class SourceHistoryLossSessionCdfSpec extends SourceHistoryLossScenarios("source-history-loss-session") {

  it("rebuilds in a new session after Fabric's maintenance VACUUMed its source, or refuses under STRICT") {
    val views = stranded("shls", deletionVectors = true)
    ExactTextCdf.forgetProofsForTesting()
    recovers(views)
    incremental("shls", views)
  }

  it("rebuilds each view on a same-SQL CREATE OR REPLACE in a new session") {
    val views = stranded("shlr")
    ExactTextCdf.forgetProofsForTesting()
    views.foreach { case (view, query, policy) =>
      withClue(s"$view: ") {
        if (policy == "AUTO") create(view, policy, query, orReplace = true)
        else {
          val before = backingVersion(view)
          intercept[Exception](create(view, policy, query, orReplace = true)).getMessage should include(
            "cdf_change_data_unavailable"
          )
          backingVersion(view) shouldBe before
          sql(s"REFRESH MATERIALIZED VIEW $view FULL")
        }
        assertMvCorrect(view, query)
      }
    }
    incremental("shlr", views)
  }
}
