package org.openivm.spark.commands

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.AnalysisException
import org.openivm.spark.common.{DeltaTableVersion, MvCatalog, MvMetadata}
import org.openivm.spark.common.rocksdb.StateSyncLostCreateSpec
import org.openivm.spark.streaming.StreamingTableMetadata

class RestoredDropGenerationSpec extends StateSyncLostCreateSpec("restored-drop-generation") {
  private def stored(view: String): Option[MvMetadata] =
    MvCatalog.lookupStored(spark, spark.sessionState.sqlParser.parseTableIdentifier(view))

  private def create(view: String, body: String): Unit =
    sql(s"CREATE MATERIALIZED VIEW $view AS $body").collect()

  // Only a driver without the name-reuse fence publishes a CREATE over a lost DROP (MvNameReuseRestoreSpec).
  private def losePair(view: String, body: String): Unit = {
    losePublication(sql(s"DROP MATERIALIZED VIEW $view").collect())
    losePublication(CommandConcurrencyInjection.withoutNameReuseFence(create(view, body)))
  }

  private def scenario(slug: String, qualified: Boolean, same: Boolean, child: Boolean, history: Int): Unit = {
    val db = if (qualified) s"rdg_$slug." else ""
    if (qualified) sql(s"CREATE DATABASE rdg_$slug")
    val base   = s"${db}rdg_${slug}_src"
    val parent = s"${db}rdg_${slug}_parent"
    val view   = s"${db}rdg_${slug}_mv"
    sql(s"CREATE TABLE $base (id INT, v INT) USING DELTA")
    sql(s"INSERT INTO $base VALUES (1,10),(2,-20),(3,10)")
    if (child) create(parent, s"SELECT id, v FROM $base")
    val source = if (child) parent else base
    val old    = s"SELECT id, v FROM $source"
    val next   = if (same) old else s"$old WHERE v > 0"
    create(view, old)
    if (history < 0) {
      sql(s"INSERT INTO $base VALUES (4,40)")
      refreshMv(view)
    }
    val original = stored(view).get
    losePair(view, next)
    if (history > 0) {
      sql(s"INSERT INTO $base VALUES (5,50)")
      losePublication(refreshMv(view))
    }
    val path = original.location
    val live = DeltaTableVersion.requireSnapshot(spark, path)
    original.properties(MvMetadata.TargetDeltaTableIdKey) should not be live.metadata.id
    live.version.compare(original.lastVersion) shouldBe history
    coldStart()
    stored(view) shouldBe Some(original)
    sql(s"INSERT INTO $base VALUES (9,90),(10,-100)")
    val expected = s"SELECT * FROM ($next) n WHERE id < 9"
    intercept[IllegalStateException](MvStateLag.detect(spark, original, live)).getMessage should include(
      "nothing was modified"
    )
    intercept[IllegalStateException](MvStateLag.unacknowledged(spark, original)).getMessage should include(
      "nothing was modified"
    )
    intercept[IllegalStateException](refreshMv(view)).getMessage should include("Delta table ID")
    stored(view) shouldBe Some(original)
    assertMvCorrect(view, expected)
    val clause = if (same) "IF EXISTS " else ""
    if (child) {
      intercept[AnalysisException](sql(s"DROP MATERIALIZED VIEW $clause$view").collect())
      stored(view) shouldBe Some(original)
      assertMvCorrect(view, expected)
      return
    }
    sql(s"DROP MATERIALIZED VIEW $clause$view").collect()
    coldStart()
    stored(view) shouldBe empty
    val after = DeltaTableVersion.requireSnapshot(spark, path)
    (after.metadata.id, after.version) shouldBe ((live.metadata.id, live.version))
    assertMvCorrect(view, expected)
    create(view, next)
    stored(view).get.properties(MvMetadata.TargetDeltaTableIdKey) should not be live.metadata.id
    assertMvCorrect(view, next)
    sql(s"DROP MATERIALIZED VIEW $view").collect()
    create(view, next)
    assertMvCorrect(view, next)
    DeltaTableVersion.requireSnapshot(spark, path).metadata.id shouldBe live.metadata.id
  }

  it("retires the stale qualified registration without applying the older SQL over a new load") {
    scenario("older", qualified = true, same = false, child = false, history = -1)
  }

  it("keeps a newer replacement's already refreshed rows on DROP IF EXISTS") {
    scenario("newer", qualified = true, same = true, child = false, history = 1)
  }

  it("distinguishes equal versions and identical declarations under a bare name") {
    scenario("bare", qualified = false, same = true, child = false, history = 0)
  }

  it("refuses a stale-only release that would strand a replacement child's managed edge") {
    scenario("child", qualified = true, same = false, child = true, history = 0)
  }

  it("does not use a different generation's DROP receipt to release a restored registration") {
    val view = "default.rdg_other_mv"
    val body = "SELECT id FROM default.rdg_other_src"
    sql("CREATE TABLE default.rdg_other_src USING DELTA AS SELECT 1 AS id")
    create(view, body)
    val original = stored(view).get
    losePair(view, body)
    losePair(view, body)
    val live = DeltaTableVersion.requireSnapshot(spark, original.location)
    coldStart()
    intercept[AnalysisException](sql(s"DROP MATERIALIZED VIEW IF EXISTS $view").collect())
    stored(view) shouldBe Some(original)
    val after = DeltaTableVersion.requireSnapshot(spark, original.location)
    (after.metadata.id, after.version) shouldBe ((live.metadata.id, live.version))
    assertMvCorrect(view, body)
  }

  it("does not release an unsealed successor or fall back to adoption on a changed orphan record") {
    val view = "default.rdg_proof_mv"
    val body = "SELECT id FROM default.rdg_proof_src"
    sql("CREATE TABLE default.rdg_proof_src USING DELTA AS SELECT 12 AS id")
    create(view, body)
    val original = stored(view).get
    val path     = StreamingTableMetadata.normalizePath(spark, original.location)
    val index    = StreamingTableMetadata.resetIndexPath(spark, path)
    val fs       = index.getFileSystem(spark.sessionState.newHadoopConf())
    def seals = fs.listStatus(index.getParent).map(_.getPath).filter(_.getName.startsWith("mv-registration-v1-")).toSet
    val prior = seals
    losePair(view, body)
    val added = seals -- prior
    added.size shouldBe 1
    val seal   = added.head
    val hidden = new Path(seal.getParent, "held-generation-proof")
    val live   = DeltaTableVersion.requireSnapshot(spark, path)
    coldStart()
    fs.rename(seal, hidden) shouldBe true
    intercept[AnalysisException](sql(s"DROP MATERIALIZED VIEW $view").collect())
    stored(view) shouldBe Some(original)
    fs.rename(hidden, seal) shouldBe true
    sql(s"DROP MATERIALIZED VIEW $view").collect()
    val entry = new Path(index.getParent, s"mv-orphan-v1-${index.getName}")
    fs.exists(entry) shouldBe true
    val out = fs.create(entry, true)
    try out.writeUTF("changed")
    finally out.close()
    intercept[IllegalStateException](create(view, body)).getMessage should include("Changed archived registration")
    stored(view) shouldBe empty
    val after = DeltaTableVersion.requireSnapshot(spark, path)
    (after.metadata.id, after.version) shouldBe ((live.metadata.id, live.version))
    assertMvCorrect(view, body)
  }

  // DDL outside OpenIVM dropped the view's table, and its storage went with it (#433). The DROP that released it
  // recorded the retirement that its restored registration needs once a lost CREATE built the view again.
  it("releases the restored registration of a view whose table and storage were dropped outside OpenIVM") {
    val view = "default.rdg_lost_mv"
    val body = "SELECT id, v FROM default.rdg_lost_src"
    sql("CREATE TABLE default.rdg_lost_src (id INT, v INT) USING DELTA")
    sql("INSERT INTO default.rdg_lost_src VALUES (1,10),(2,-20),(3,10)")
    create(view, body)
    val original = stored(view).get
    sql(s"DROP TABLE $view")
    remove(new Path(original.location))
    losePair(view, body)
    val live = DeltaTableVersion.requireSnapshot(spark, original.location)
    original.properties(MvMetadata.TargetDeltaTableIdKey) should not be live.metadata.id
    coldStart()
    stored(view) shouldBe Some(original)
    sql(s"DROP MATERIALIZED VIEW $view").collect()
    coldStart()
    stored(view) shouldBe empty
    val after = DeltaTableVersion.requireSnapshot(spark, original.location)
    (after.metadata.id, after.version) shouldBe ((live.metadata.id, live.version))
    assertMvCorrect(view, body)
    create(view, body)
    sql("INSERT INTO default.rdg_lost_src VALUES (4,40)")
    refreshMv(view)
    assertMvCorrect(view, body)
  }
}
