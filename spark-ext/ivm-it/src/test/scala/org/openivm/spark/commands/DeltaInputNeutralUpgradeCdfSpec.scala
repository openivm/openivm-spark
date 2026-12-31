package org.openivm.spark.commands

import io.delta.tables.DeltaTable
import org.apache.spark.sql.delta.{DeltaLog, DeltaOperations}
import org.apache.spark.sql.types.{IntegerType, LongType, MetadataBuilder, StructField, StructType}
import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class DeltaInputNeutralUpgradeCdfSpec extends IvmParitySpecBase("delta-input-neutral-upgrade-cdf") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StrictRepairEnabledKey                         -> "false",
    "spark.databricks.delta.delete.deletionVectors.persistent" -> "true",
    "spark.databricks.delta.update.deletionVectors.persistent" -> "true",
    "spark.databricks.delta.merge.deletionVectors.persistent"  -> "true"
  )

  private val Skip = "WITH ('changeFeedMode'='log','skipChangeCommits'='true')"

  private def location(table: String): String =
    spark.sessionState.catalog
      .getTableMetadata(spark.sessionState.sqlParser.parseTableIdentifier(table))
      .location
      .toString

  private def log(table: String): DeltaLog = DeltaLog.forTable(spark, location(table))

  private def createIdentitySource(table: String): Unit = {
    val identity = new MetadataBuilder()
      .putLong("delta.identity.start", 1L)
      .putLong("delta.identity.step", 1L)
      .putBoolean("delta.identity.allowExplicitInsert", true)
      .putLong("delta.identity.highWaterMark", 0L)
      .build()
    DeltaTable
      .create(spark)
      .tableName(table)
      .addColumn(StructField("id", LongType, nullable = false, identity))
      .addColumn("v", IntegerType)
      .property("delta.enableChangeDataFeed", "true")
      .execute()
    val snapshot = log(table).update()
    snapshot.metadata.schema("id").metadata.contains("delta.identity.start") shouldBe true
    snapshot.protocol.minWriterVersion should be >= 4
    ()
  }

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

  private def identityHighWaterMark(table: String): Long = {
    val metadata = log(table).update().metadata.schema("id").metadata
    if (metadata.contains("delta.identity.highWaterMark")) metadata.getLong("delta.identity.highWaterMark") else 0L
  }

  private def advanceIdentityHighWaterMark(table: String, value: Long): Unit = {
    val deltaLog = log(table)
    val before   = deltaLog.update().metadata
    val updated = StructType(before.schema.fields.map { field =>
      if (field.name == "id") {
        val metadata =
          new MetadataBuilder().withMetadata(field.metadata).putLong("delta.identity.highWaterMark", value).build()
        field.copy(metadata = metadata)
      } else field
    })
    val catalogTable =
      spark.sessionState.catalog.getTableMetadata(spark.sessionState.sqlParser.parseTableIdentifier(table))
    val transaction = deltaLog.startTransaction(Some(catalogTable))
    transaction.commit(Seq(before.copy(schemaString = updated.json)), DeltaOperations.ManualUpdate)
  }

  private def appendIdentityAndCheck(
      source: String,
      views: Seq[String],
      insert: String,
      ids: Seq[Int],
      appendedId: Int
  ): Unit = {
    val beforeVersion     = views.map(view => view -> mvDataVersion(view)).toMap
    val previousWatermark = identityHighWaterMark(source)
    sql(insert).collect()
    advanceIdentityHighWaterMark(source, appendedId.toLong)
    identityHighWaterMark(source) shouldBe appendedId.toLong
    identityHighWaterMark(source) should be > previousWatermark
    views.foreach { view =>
      refreshMv(view)
      assertMvCorrect(view, expectedRows(ids))
      assertSignedCdf(view, beforeVersion(view), s"SELECT $appendedId AS id, ${appendedId * 10} AS v, 1 AS sign")
    }
  }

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
    sql(s"INSERT INTO $source VALUES (1,10),(2,20),(3,30),(4,40)")
    val views = createViews("dinu_dv", source)

    sql(s"ALTER TABLE $source SET TBLPROPERTIES ('delta.enableDeletionVectors'='true')").collect()
    appendAndCheck(views, s"INSERT INTO $source VALUES (5,50)", Seq(1, 2, 3, 4, 5), 5)

    val retained = expectedRows(Seq(1, 2, 3, 4, 5))
    sql(s"DELETE FROM $source WHERE id=1").collect()
    sql(s"UPDATE $source SET v=200 WHERE id=2").collect()
    log(source)
      .update()
      .allFiles
      .collect()
      .exists(_.deletionVector != null) shouldBe true
    assertNoTargetWrites(views, retained)

    appendAndCheck(views, s"INSERT INTO $source VALUES (6,60)", Seq(1, 2, 3, 4, 5, 6), 6)
  }

  it("ignores IDENTITY high-water-mark changes across repeated skip-listed appends") {
    val source = "dinu_identity_source"
    createIdentitySource(source)
    sql(s"INSERT INTO $source VALUES (1,10),(2,20)")
    val views = createViews("dinu_identity", source)

    appendIdentityAndCheck(source, views, s"INSERT INTO $source VALUES (3,30)", Seq(1, 2, 3), 3)
    appendIdentityAndCheck(source, views, s"INSERT INTO $source VALUES (4,40)", Seq(1, 2, 3, 4), 4)
  }

  it("keeps an IDENTITY skip-listed source incremental across DV enablement and skipped DV deletes and updates") {
    val source = "dinu_identity_dv_source"
    createIdentitySource(source)
    sql(s"INSERT INTO $source VALUES (1,10),(2,20),(3,30),(4,40)")
    val views = createViews("dinu_identity_dv", source)

    sql(s"ALTER TABLE $source SET TBLPROPERTIES ('delta.enableDeletionVectors'='true')").collect()
    appendIdentityAndCheck(source, views, s"INSERT INTO $source VALUES (5,50)", Seq(1, 2, 3, 4, 5), 5)

    val retained = expectedRows(Seq(1, 2, 3, 4, 5))
    sql(s"DELETE FROM $source WHERE id=1").collect()
    sql(s"UPDATE $source SET v=200 WHERE id=2").collect()
    log(source)
      .update()
      .allFiles
      .collect()
      .exists(_.deletionVector != null) shouldBe true
    assertNoTargetWrites(views, retained)

    appendIdentityAndCheck(source, views, s"INSERT INTO $source VALUES (6,60)", Seq(1, 2, 3, 4, 5, 6), 6)
  }

}
