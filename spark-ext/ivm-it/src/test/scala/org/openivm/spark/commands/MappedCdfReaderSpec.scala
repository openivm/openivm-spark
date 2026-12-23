package org.openivm.spark.commands

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.delta.Snapshot
import org.openivm.spark.common.{
  CdfChangeBatch,
  CollectedChangeFeed,
  DeltaTableVersion,
  FeatureGate,
  MvProjectionSource,
  PublicOutputNames
}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

abstract class MappedCdfScenarios(slug: String) extends IvmParitySpecBase(slug) with CdfMode {
  protected val edits = Seq(
    ("rename", "c", Seq("RENAME COLUMN b TO b_new")),
    ("drop", "c", Seq("DROP COLUMN b")),
    ("trip", "c", Seq("RENAME COLUMN b TO b_old", "RENAME COLUMN b_old TO b")),
    ("readd", "a", Seq("RENAME COLUMN c TO c_old", "ADD COLUMNS (c INT)", "DROP COLUMN c_old")),
    (
      "swap",
      "c",
      Seq("RENAME COLUMN a TO tmp", "RENAME COLUMN b TO a", "RENAME COLUMN tmp TO b", "ALTER COLUMN a AFTER id")
    )
  )

  protected def source(table: String): Unit = {
    spark.sql(
      s"CREATE TABLE $table (id INT, a INT, b INT, c INT, label STRING) USING DELTA " +
        "TBLPROPERTIES ('delta.enableChangeDataFeed'='true', 'delta.columnMapping.mode'='name', " +
        "'delta.minReaderVersion'='2', 'delta.minWriterVersion'='5')"
    )
    sql(s"INSERT INTO $table VALUES (1, 10, 20, 30, 'seed')")
  }

  protected def evolve(table: String, changes: Seq[String]): Unit =
    changes.foreach(change => sql(s"ALTER TABLE $table $change").collect())
}

abstract class MappedCdfReaderCases(prefix: String, byteExact: Boolean) extends MappedCdfScenarios(prefix) {
  protected def read(table: String, field: String, first: Long, end: Snapshot): DataFrame = {
    if (!byteExact)
      CollectedChangeFeed
        .read(spark, table, first, end)
        .select("id", field, "_change_type", "_commit_timestamp", "_commit_version")
    else {
      val query     = s"SELECT $field AS value FROM $table WHERE id > dayofmonth(current_date())"
      val program   = ClockedCdf.prepare(spark, query, sql(query).queryExecution.analyzed, Seq(table)).get
      val projected = ClockedCdf.projectedSchemas(spark, program.plan.frozen, Seq(table))
      val input = CdfCreateSnapshots.Source(
        table,
        end.deltaLog.dataPath.toString,
        end.metadata.id,
        end.version,
        spark.table(table).schema,
        tracked = true
      )
      ClockedCdf
        .readChanges(
          spark,
          input,
          projected(input),
          CdfChangeBatch(table, first - 1L, end.version),
          Map.empty,
          byteExact = true,
          includeTimestamp = true
        )
        .select("id", field, "_change_type", "_commit_timestamp")
    }
  }

  protected def assertChanges(rows: DataFrame, expected: DataFrame): Unit = {
    val actual = rows.withColumn("_commit_timestamp", rows("_commit_timestamp").isNotNull)
    val values = if (byteExact) expected.drop("version") else expected
    actual.exceptAll(values).count() shouldBe 0L
    values.exceptAll(actual).count() shouldBe 0L
  }

  edits.foreach { case (edit, field, changes) =>
    it(s"projects stable columns across an unread $edit with and without an earlier pending INSERT") {
      val table = s"${prefix}_$edit"
      source(table)
      sql(s"INSERT INTO $table (id, $field) VALUES (2, NULL), (2, NULL)")
      val insert = DeltaTableVersion.requireSnapshot(spark, table).version
      evolve(table, changes)
      sql(s"INSERT INTO $table (id, $field) VALUES (3, 90)")
      val end = DeltaTableVersion.requireSnapshot(spark, table)
      for (pending <- Seq(false, true)) {
        val prior =
          if (pending) s", (2, NULL, 'insert', true, ${insert}L), (2, NULL, 'insert', true, ${insert}L)" else ""
        val expected = sql(
          s"SELECT * FROM VALUES (3, 90, 'insert', true, ${end.version}L)$prior AS t(id, value, kind, stamped, version)"
        )
        withClue(s"pending=$pending: ") {
          assertChanges(read(table, field, if (pending) insert else insert + 1L, end), expected)
        }
      }
    }
  }

  it("preserves update images and deletes in the intermediate schema") {
    val table = s"${prefix}_images"
    source(table)
    val start = DeltaTableVersion.requireSnapshot(spark, table).version + 1L
    evolve(table, Seq("RENAME COLUMN b TO b_old"))
    sql(s"UPDATE $table SET c = 45 WHERE id = 1")
    val update = DeltaTableVersion.requireSnapshot(spark, table).version
    evolve(table, Seq("RENAME COLUMN b_old TO b"))
    sql(s"DELETE FROM $table WHERE id = 1")
    val end = DeltaTableVersion.requireSnapshot(spark, table)
    val expected = sql(
      s"SELECT * FROM VALUES (1, 30, 'update_preimage', true, ${update}L), " +
        s"(1, 45, 'update_postimage', true, ${update}L), (1, 45, 'delete', true, ${end.version}L) " +
        "AS t(id, value, kind, stamped, version)"
    )
    assertChanges(read(table, "c", start, end), expected)
  }

  Seq("rename" -> "b_new", "trip" -> "b", "swap" -> "a").foreach { case (edit, field) =>
    it(s"refuses a projected column affected by a $edit") {
      val table = s"${prefix}_unsafe_$edit"
      source(table)
      val first = DeltaTableVersion.requireSnapshot(spark, table).version
      evolve(table, edits.find(_._1 == edit).get._3)
      val end   = DeltaTableVersion.requireSnapshot(spark, table)
      val error = intercept[CollectedChangeFeed.IncompatibleSchema](read(table, field, first, end).collect())
      (error.first, error.last) shouldBe ((first, end.version))
      error.getMessage should include(s"column '$field'")
    }
  }
}

class MappedCdfReaderSpec extends MappedCdfReaderCases("mcfr", byteExact = false)

class MappedCdfByteExactSpec extends MappedCdfReaderCases("mcfx", byteExact = true) {
  it("retains distinct invalid UTF-8 bytes across a schema boundary") {
    val table = "mcfx_bytes"
    source(table)
    sql(s"INSERT INTO $table (id, label) VALUES (2, CAST(X'80' AS STRING))")
    val first = DeltaTableVersion.requireSnapshot(spark, table).version
    evolve(table, Seq("DROP COLUMN b"))
    sql(s"INSERT INTO $table (id, label) VALUES (3, CAST(X'FF' AS STRING))")
    val mapping = PublicOutputNames(Seq("openivm_label" -> "label")).properties(PublicOutputNames.CatalogProperty)
    sql(
      s"CREATE VIEW mcfx_public TBLPROPERTIES ('${MvProjectionSource.CatalogProperty}'='true', " +
        s"'${PublicOutputNames.CatalogProperty}'='$mapping') AS SELECT id, label AS openivm_label, a FROM $table"
    )
    val rows     = read("mcfx_public", "openivm_label", first, DeltaTableVersion.requireSnapshot(spark, table))
    val actual   = rows.selectExpr("id", "hex(openivm_label)")
    val expected = sql("SELECT * FROM VALUES (2, '80'), (3, 'FF')")
    actual.exceptAll(expected).count() shouldBe 0L
    expected.exceptAll(actual).count() shouldBe 0L
  }
}

class MappedCdfViewSpec extends MappedCdfScenarios("mcfv") {
  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")
  private val hash                                           = "0123456789abcdef0123456789abcdef"

  for {
    (edit, field, changes) <- edits
    pending                <- Seq(false, true)
  } {
    it(s"refreshes AUTO and STRICT projections across an unread $edit (pending INSERT: $pending)") {
      val table = s"mcfv_${edit}_$pending"
      source(table)
      val query = s"SELECT id, $field FROM $table"
      val views = Seq(s"${table}_auto" -> "", s"${table}_strict" -> "REFRESH POLICY INCREMENTAL STRICT")
      views.foreach { case (view, policy) =>
        sql(
          s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') $policy AS $query"
        )
      }
      if (pending) sql(s"INSERT INTO $table (id, $field) VALUES (2, 60)")
      evolve(table, changes)
      sql(s"INSERT INTO $table (id, $field) VALUES (3, 90)")
      views.foreach { case (view, _) =>
        val result = sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()
        result.getAs[String]("outcome") shouldBe "incremental_executed"
        assertMvCorrect(view, query)
      }
    }
  }
}
