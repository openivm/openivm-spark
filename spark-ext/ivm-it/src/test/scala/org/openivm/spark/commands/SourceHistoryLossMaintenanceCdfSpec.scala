package org.openivm.spark.commands

/** A maintenance commit on the view's own table moves the version its proof reads, as #413 measured. */
class SourceHistoryLossMaintenanceCdfSpec extends SourceHistoryLossScenarios("source-history-loss-maintenance") {

  it("rebuilds after its source lost unread history and its own table was rewritten, or refuses under STRICT") {
    val views = stranded("shlo")
    views.foreach { case (view, _, _) =>
      val before = backingVersion(view)
      sql(s"OPTIMIZE delta.`${meta(view).location}`")
      withClue(s"$view: ")(backingVersion(view) should be > before)
    }
    recovers(views)
    incremental("shlo", views)
  }
}
