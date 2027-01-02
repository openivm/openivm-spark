package org.openivm.spark.autoscaler

import org.apache.spark.{Resubmitted, Success}
import org.apache.spark.openivm.TaskEvents
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

class DemandListenerSpec extends AnyFunSpec with Matchers {
  it("counts a finished task as open again when its output was lost, and not as ended twice") {
    val listener = new DemandListener((_, _, _) => (), () => ())
    val tasks    = Seq(0, 1).map(TaskEvents.task)
    def demand   = listener.demand(nowMs = 1000L, tasksPerSecond = 1e6)
    listener.onStageSubmitted(TaskEvents.stage(tasks.size))
    tasks.foreach(task => listener.onTaskStart(TaskEvents.start(task)))
    listener.onTaskEnd(TaskEvents.end(tasks.head, Success))
    (demand.running, demand.cores) shouldBe ((1, 1.0))
    listener.onTaskEnd(TaskEvents.end(tasks.head, Resubmitted))
    (demand.running, demand.cores) shouldBe ((1, 2.0))
  }

  it("names a pipeline's step after the view its statement maintains, else after its dbt node") {
    val plan =
      """== Physical Plan ==
        |Execute RefreshMaterializedViewCommand (1)
        |   +- RefreshMaterializedViewCommand (2)
        |
        |(2) RefreshMaterializedViewCommand
        |Arguments: `lake`.`dbo`.`daily_sales`, 59226, false, false, false
        |""".stripMargin
    val notebook = "Job group for statement 6:\nrun('model.shop.other')"
    DemandListener.stepOf("Execute RefreshMaterializedViewCommand", plan, notebook) shouldBe Some("daily_sales")
    DemandListener.stepOf("Execute CreateMaterializedViewCommand", "Arguments: `v`, x", null) shouldBe Some("create v")
    DemandListener.stepOf("CommandResult", "", "model.shop.daily_sales") shouldBe Some("daily_sales")
    DemandListener.stepOf("CommandResult", "", "Delta: model.shop.daily_sales: statistics") shouldBe Some("daily_sales")
    DemandListener.stepOf("CommandResult", "", notebook) shouldBe None
    DemandListener.stepOf("CommandResult", "", null) shouldBe None
  }
}
