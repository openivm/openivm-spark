package org.openivm.spark.common.rocksdb

class StrictUpstreamAcknowledgementSpec extends StrictRefreshLagSpecBase("strict-upstream-ack") {
  private def rollup(parent: String): String = s"SELECT id, SUM(total) AS total FROM $parent GROUP BY id"

  // A child REFRESH and a new CREATE over `parent` both refuse, and neither changes the child nor creates the view.
  private def assertBlocked(parent: String, child: String, late: String): Unit = {
    val before  = meta(child)
    val read    = cursors(child)
    val version = mvDataVersion(child)
    intercept[IllegalStateException](refreshMv(child)).getMessage should include("does not acknowledge")
    // CREATE checks its sources for unpublished refresh commits before it checks acknowledgement.
    val create = intercept[IllegalStateException] {
      sql(s"CREATE MATERIALIZED VIEW $late AS ${rollup(parent)}").collect()
    }.getMessage
    withClue(create)(Seq("does not acknowledge", "has unpublished changes").exists(create.contains) shouldBe true)
    spark.catalog.tableExists(late) shouldBe false
    meta(child).lastVersion shouldBe before.lastVersion
    meta(child).changeWatermarks shouldBe before.changeWatermarks
    cursors(child) shouldBe read
    mvDataVersion(child) shouldBe version
  }

  it("blocks a child REFRESH and a new CREATE over a refresh whose state publication was lost") {
    val src    = "default.sua_lost_src"
    val parent = "sua_lost_totals"
    val child  = "sua_lost_rollup"
    val body   = totals(src, Seq(parent))
    strict(child, rollup(parent))
    sql(s"INSERT INTO $src VALUES (2, 20), (1, 5)")
    losePublication(parent)

    coldStart()
    assertBlocked(parent, child, "sua_lost_late")
    refreshMv(parent)
    assertMvCorrect(parent, body)
    refreshMv(child)
    assertMvCorrect(child, body)
    strict("sua_lost_after", rollup(parent))
    assertMvCorrect("sua_lost_after", body)
  }

  it("rejects a child REFRESH and a new CREATE over upstream history that is gone or has a gap") {
    val src     = "default.sua_history_src"
    val cleaned = "sua_cleaned"
    val gapped  = "sua_gapped"
    val parents = Seq(cleaned, gapped)
    totals(src, parents, "USING DELTA TBLPROPERTIES ('delta.checkpointInterval'='1')")
    // AUTO children would recompute from whatever rows the parent's target holds.
    parents.foreach(parent => sql(s"CREATE MATERIALIZED VIEW ${parent}_rollup AS ${rollup(parent)}"))
    val recorded = parents.map(parent => parent -> meta(parent).lastVersion).toMap
    loseTwice(src, parents)
    cleanLog(meta(cleaned).location)
    removeCommit(meta(gapped).location, restoreVersion(gapped, recorded(gapped)))
    val live = parents.map(parent => parent -> mvDataVersion(parent)).toMap

    coldStart()
    parents.foreach { parent =>
      withClue(s"$parent: ") {
        assertBlocked(parent, s"${parent}_rollup", s"${parent}_late")
        assertRefused(parent, recorded(parent), live(parent))
      }
    }
  }

  it("does not take an untagged write to an upstream's rows for an acknowledged state") {
    val src      = "default.sua_foreign_src"
    val strictly = "sua_foreign_strict"
    val auto     = "sua_foreign_auto"
    val parents  = Seq(strictly, auto)
    val body     = totals(src, Seq(strictly))
    sql(s"CREATE MATERIALIZED VIEW $auto AS $body")
    parents.foreach(parent => sql(s"CREATE MATERIALIZED VIEW ${parent}_rollup AS ${rollup(parent)}"))
    sql(s"INSERT INTO $src VALUES (2, 20), (1, 5)")
    parents.foreach(refreshMv)
    val recorded = parents.map(parent => parent -> meta(parent).lastVersion).toMap
    parents.foreach(parent => foreignWrite(meta(parent).location, ""))
    val live = parents.map(parent => parent -> mvDataVersion(parent)).toMap

    parents.foreach(parent => withClue(s"$parent: ")(assertBlocked(parent, s"${parent}_rollup", s"${parent}_late")))
    assertRefused(strictly, recorded(strictly), live(strictly))
    refreshMv(auto)
    assertMvCorrect(auto, body)
    refreshMv(s"${auto}_rollup")
    assertMvCorrect(s"${auto}_rollup", body)
    sql(s"CREATE MATERIALIZED VIEW ${auto}_after AS ${rollup(auto)}")
    assertMvCorrect(s"${auto}_after", body)
  }

  it("lets a child REFRESH and a new CREATE read through row-neutral maintenance of their upstream") {
    val src    = "default.sua_maint_src"
    val parent = "sua_maint_totals"
    val child  = "sua_maint_rollup"
    val body   = totals(src, Seq(parent))
    strict(child, rollup(parent))
    Seq("(2, 20)", "(3, 30)").foreach { rows =>
      sql(s"INSERT INTO $src VALUES $rows")
      refreshMv(parent)
    }
    val recorded = meta(parent).lastVersion
    mvDataVersion(parent) shouldBe recorded
    sql(s"OPTIMIZE delta.`${meta(parent).location}`").collect()
    mvDataVersion(parent) shouldBe recorded + 1
    commits(parent, recorded).map(_._1) shouldBe Seq("OPTIMIZE")
    meta(parent).lastVersion shouldBe recorded

    refreshMv(child)
    assertMvCorrect(child, body)
    strict("sua_maint_late", rollup(parent))
    assertMvCorrect("sua_maint_late", body)
  }
}
