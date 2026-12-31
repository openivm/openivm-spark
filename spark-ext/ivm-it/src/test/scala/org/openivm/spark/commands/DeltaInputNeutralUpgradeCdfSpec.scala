package org.openivm.spark.commands

import org.openivm.spark.common.{DeltaTableVersion, FeatureGate}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class DeltaInputNeutralUpgradeCdfSpec extends IvmParitySpecBase("delta-input-neutral-upgrade-cdf") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StrictRepairEnabledKey                         -> "false",
    "spark.databricks.delta.delete.deletionVectors.persistent" -> "true"
  )

  private val Skip = "WITH ('changeFeedMode'='log','skipChangeCommits'='true')"

  private def createViews(prefix: String, source: String): Seq[String] = {
    val views = Seq(s"${prefix}_strict" -> "INCREMENTAL STRICT", s"${prefix}_auto" -> "AUTO")
    views.foreach { case (view, policy) =>
      sql(
        s"CREATE MATERIALIZED VIEW $view REFRESH POLICY $policy AS SELECT id, v FROM $source $Skip"
      ).collect()
    }
    views.map(_._1)
  }

  private def expectedRows(ids: Seq[Int]): String =
    ids.map(id => s"SELECT $id AS id, ${id * 10} AS v").mkString(" UNION ALL ")

  private def appendAndCheck(
      views: Seq[String],
      insert: String,
      ids: Seq[Int],
      appendedId: Int
  ): Unit = {
    val before = views.map(view => view -> mvDataVersion(view)).toMap
    sql(insert).collect()
    views.foreach { view =>
      refreshMv(view)
      assertMvCorrect(view, expectedRows(ids))
      assertSignedCdf(view, before(view), s"SELECT $appendedId AS id, ${appendedId * 10} AS v, 1 AS sign")
    }
  }

  private def assertSignedCdf(view: String, before: Long, expectedSql: String): Unit = {
    val after = mvDataVersion(view)
    val feed = spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", before + 1)
      .option("endingVersion", after)
      .load(mvDataLocation(view))
    val signed = feed.selectExpr(
      "id",
      "v",
      "CASE WHEN _change_type IN ('delete', 'update_preimage') THEN -1 ELSE 1 END AS sign"
    )
    val expected = sql(expectedSql)
    signed.exceptAll(expected).count() shouldBe 0L
    expected.exceptAll(signed).count() shouldBe 0L
  }

  private def assertNoTargetWrites(views: Seq[String], expectedSql: String): Unit = {
    val before = views.map(view => view -> mvDataVersion(view)).toMap
    views.foreach { view =>
      refreshMv(view)
      assertMvCorrect(view, expectedSql)
      mvDataVersion(view) shouldBe before(view)
    }
  }

  it("keeps skip-listed STRICT and AUTO views exact across DV enablement and later skipped DV mutations") {
    val source = "dinu_dv_source"
    sql(s"CREATE TABLE $source (id INT, v INT) USING DELTA")
    sql(s"INSERT INTO $source VALUES (1,10),(2,20)")
    val views = createViews("dinu_dv", source)

    sql(s"ALTER TABLE $source SET TBLPROPERTIES ('delta.enableDeletionVectors'='true')").collect()
    appendAndCheck(views, s"INSERT INTO $source VALUES (3,30)", Seq(1, 2, 3), 3)

    val retained = expectedRows(Seq(1, 2, 3))
    sql(s"DELETE FROM $source WHERE id=1").collect()
    sql(s"UPDATE $source SET v=200 WHERE id=2").collect()
    DeltaTableVersion
      .deltaLogFor(spark, source)
      .update()
      .allFiles
      .collect()
      .exists(_.deletionVector != null) shouldBe true
    assertNoTargetWrites(views, retained)

    appendAndCheck(views, s"INSERT INTO $source VALUES (4,40)", Seq(1, 2, 3, 4), 4)
  }

  it("ignores IDENTITY high-water-mark changes across repeated skip-listed appends") {
    val source = "dinu_identity_source"
    sql(s"CREATE TABLE $source (id BIGINT GENERATED ALWAYS AS IDENTITY, v INT) USING DELTA")
    sql(s"INSERT INTO $source (v) VALUES (10),(20)")
    val views = createViews("dinu_identity", source)

    appendAndCheck(views, s"INSERT INTO $source (v) VALUES (30)", Seq(1, 2, 3), 3)
    appendAndCheck(views, s"INSERT INTO $source (v) VALUES (40)", Seq(1, 2, 3, 4), 4)
  }

  it("keeps an IDENTITY skip-listed source incremental across DV enablement and skipped DV deletes and updates") {
    val source = "dinu_identity_dv_source"
    sql(s"CREATE TABLE $source (id BIGINT GENERATED ALWAYS AS IDENTITY, v INT) USING DELTA")
    sql(s"INSERT INTO $source (v) VALUES (10),(20)")
    val views = createViews("dinu_identity_dv", source)

    sql(s"ALTER TABLE $source SET TBLPROPERTIES ('delta.enableDeletionVectors'='true')").collect()
    appendAndCheck(views, s"INSERT INTO $source (v) VALUES (30)", Seq(1, 2, 3), 3)

    val retained = expectedRows(Seq(1, 2, 3))
    sql(s"DELETE FROM $source WHERE id=1").collect()
    sql(s"UPDATE $source SET v=200 WHERE id=2").collect()
    DeltaTableVersion
      .deltaLogFor(spark, source)
      .update()
      .allFiles
      .collect()
      .exists(_.deletionVector != null) shouldBe true
    assertNoTargetWrites(views, retained)

    appendAndCheck(views, s"INSERT INTO $source (v) VALUES (40)", Seq(1, 2, 3, 4), 4)
  }

  it("keeps skip-listed views exact across read-neutral Delta feature and checkpoint upgrades") {
    val source = "dinu_features_source"
    sql(s"CREATE TABLE $source (id INT, v INT) USING DELTA")
    sql(s"INSERT INTO $source VALUES (1,10)")
    val views  = createViews("dinu_features", source)
    val spark4 = org.apache.spark.SPARK_VERSION.startsWith("4.")
    val upgrades = Seq(
      ("v2 checkpoint", true, s"ALTER TABLE $source SET TBLPROPERTIES ('delta.checkpointPolicy'='v2')"),
      ("row tracking", true, s"ALTER TABLE $source SET TBLPROPERTIES ('delta.enableRowTracking'='true')"),
      ("domain metadata", true, s"ALTER TABLE $source SET TBLPROPERTIES ('delta.feature.domainMetadata'='supported')"),
      ("timestamp NTZ", true, s"ALTER TABLE $source ADD COLUMNS (unused_ntz TIMESTAMP_NTZ)"),
      (
        "type widening enablement",
        spark4,
        s"ALTER TABLE $source SET TBLPROPERTIES ('delta.enableTypeWidening'='true')"
      ),
      ("unread VARIANT", spark4, s"ALTER TABLE $source ADD COLUMNS (unused_variant VARIANT)"),
      (
        "column mapping",
        true,
        s"ALTER TABLE $source SET TBLPROPERTIES ('delta.columnMapping.mode'='name', " +
          "'delta.minReaderVersion'='2', 'delta.minWriterVersion'='5')"
      )
    )
    var ids = Vector(1)
    upgrades.filter(_._2).foreach { case (name, _, upgrade) =>
      withClue(s"$name: ") {
        sql(upgrade).collect()
        val appended = ids.last + 1
        ids :+= appended
        appendAndCheck(
          views,
          s"INSERT INTO $source (id,v) VALUES ($appended,${appended * 10})",
          ids,
          appended
        )
      }
    }
  }
}
