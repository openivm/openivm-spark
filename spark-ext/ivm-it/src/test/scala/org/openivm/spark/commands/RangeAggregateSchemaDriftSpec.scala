package org.openivm.spark.commands

import java.nio.charset.StandardCharsets
import java.security.MessageDigest

import org.openivm.spark.common.{MvCatalog, MvMetadata, MvProjectionSource, RefreshProfileCatalog, SourceColumns}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** Range groups stay incremental across source edits that no group reads (#297). */
class RangeAggregateSchemaDriftSpec extends IvmParitySpecBase("range-schema-drift") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map("spark.openivm.profile.refresh" -> "true")

  private val mapped =
    "'delta.columnMapping.mode' = 'name', 'delta.minReaderVersion' = '2', 'delta.minWriterVersion' = '5'"

  private final class Views(prefix: String) {
    val segments = s"${prefix}_segments"
    val entries  = s"${prefix}_entries"
    val strict   = s"${prefix}_strict"
    val auto     = s"${prefix}_auto"
    val ranges = s"""
      |WITH marks AS (
      |  SELECT k, a AS pos, 1 AS sign FROM $segments
      |  UNION ALL SELECT k, b + 1 AS pos, -1 AS sign FROM $segments
      |), totals AS (
      |  SELECT k, pos, SUM(sign) AS change FROM marks GROUP BY k, pos
      |), population AS (
      |  SELECT k, COUNT(*) AS n FROM $entries GROUP BY k
      |)
      |SELECT t.k, t.pos, p.n, SUM(change) OVER (
      |  PARTITION BY t.k ORDER BY t.pos, p.n ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
      |) AS active
      |FROM totals t LEFT JOIN population p ON t.k <=> p.k
      |""".stripMargin
    val strictSql =
      s"SELECT pos, SUM(n) AS listed, SUM(active) AS live, CURRENT_TIMESTAMP() AS as_of FROM ($ranges) r GROUP BY pos"
    val autoSql = ranges.replace("AS active", "AS active, CURRENT_TIMESTAMP() AS as_of")
  }

  private def meta(view: String): MvMetadata =
    MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get

  private def steps(view: String, name: String): Int =
    RefreshProfileCatalog.scanAll(spark).count(r => r.viewName.split('.').last == view && r.stepName == name)

  private def create(v: Views): Unit = {
    sql(s"CREATE TABLE ${v.segments} (k STRING, a INT, b INT, note STRING) USING DELTA TBLPROPERTIES ($mapped)")
    sql(s"CREATE TABLE ${v.entries} (k STRING) USING DELTA")
    sql(s"INSERT INTO ${v.segments} VALUES ('a',1,3,'x'),('a',2,1,'y'),('b',2,4,'z')")
    sql(s"INSERT INTO ${v.entries} VALUES ('a'),('a'),('b')")
    sql(s"CREATE MATERIALIZED VIEW ${v.strict} REFRESH POLICY INCREMENTAL STRICT AS ${v.strictSql}")
    sql(s"CREATE MATERIALIZED VIEW ${v.auto} REFRESH POLICY AUTO AS ${v.autoSql}")
    sql(s"INSERT INTO ${v.segments} (k, a, b) VALUES ('a',5,7)")
    sql(s"DELETE FROM ${v.entries} WHERE k = 'b'")
    refresh(v)
  }

  private def refresh(v: Views): Unit = {
    refreshMv(v.strict)
    refreshMv(v.auto)
    val micros = org.apache.spark.sql.catalyst.util.DateTimeUtils.instantToMicros(
      ClockedCdf.recordedInstant(meta(v.strict)).get
    )
    assertMvCorrect(v.strict, v.strictSql.replace("CURRENT_TIMESTAMP()", s"timestamp_micros($micros)"))
    assertMvCorrect(v.auto, v.ranges)
  }

  /** The edit is the first pending commit; both views must keep their range groups and stay exact. */
  private def survives(prefix: String, edit: Views => String): Unit = {
    val v = new Views(prefix)
    create(v)
    val applied = steps(v.auto, "range_input_groups_apply")
    val stamp   = meta(v.strict).properties(RangeAggregateState.Property)
    sql(edit(v))
    sql(s"INSERT INTO ${v.segments} (k, a, b) VALUES ('b',1,2),('c',3,3)")
    sql(s"INSERT INTO ${v.entries} VALUES ('c')")
    refresh(v)
    meta(v.strict).properties(RangeAggregateState.Property) should not be stamp
    steps(v.auto, "range_input_groups_apply") shouldBe applied + 1
    sql(s"UPDATE ${v.segments} SET a = 0 WHERE k = 'a' AND a = 1")
    refresh(v)
    steps(v.auto, "range_input_groups_apply") shouldBe applied + 2
    steps(v.auto, "range_input_groups_rebaseline") shouldBe 0
  }

  it("keeps strict and auto range groups across a comment on a read column") {
    survives("rgd_comment", v => s"ALTER TABLE ${v.segments} CHANGE COLUMN a COMMENT 'documented by persist_docs'")
  }

  it("keeps strict and auto range groups across an added column") {
    survives("rgd_add", v => s"ALTER TABLE ${v.segments} ADD COLUMNS (extra INT)")
  }

  it("keeps strict and auto range groups across a renamed unread column") {
    survives("rgd_rename", v => s"ALTER TABLE ${v.segments} RENAME COLUMN note TO note_renamed")
  }

  it("keeps strict and auto range groups across a dropped unread column") {
    survives("rgd_drop", v => s"ALTER TABLE ${v.segments} DROP COLUMN note")
  }

  it("refuses strict range groups and rebuilds auto ones after a read column is dropped and added again") {
    val v = new Views("rgd_identity")
    create(v)
    val before  = meta(v.strict)
    val applied = steps(v.auto, "range_input_groups_apply")
    sql(s"ALTER TABLE ${v.segments} DROP COLUMN b")
    sql(s"ALTER TABLE ${v.segments} ADD COLUMNS (b INT)")
    sql(s"INSERT INTO ${v.segments} (k, a, b) VALUES ('b',1,2)")
    intercept[Exception](refreshMv(v.strict))
    meta(v.strict).lastVersion shouldBe before.lastVersion
    meta(v.strict).changeWatermarks shouldBe before.changeWatermarks
    meta(v.strict).properties(RangeAggregateState.Property) shouldBe before.properties(RangeAggregateState.Property)
    refreshMv(v.auto)
    steps(v.auto, "range_input_groups_apply") shouldBe applied
    assertMvCorrect(v.auto, v.ranges)
  }

  // The signature a generation carried before #297: every source column with its comment, and key positions.
  private def legacySignature(m: MvMetadata, readColumns: Boolean = false): String = {
    def hash(data: String): String =
      MessageDigest
        .getInstance("SHA-256")
        .digest(data.getBytes(StandardCharsets.UTF_8))
        .map(b => f"$b%02x")
        .mkString
    val conf = spark.sessionState.conf
    val settings = Seq(
      spark.version,
      conf.ansiEnabled.toString,
      conf.caseSensitiveAnalysis.toString,
      conf.sessionLocalTimeZone,
      spark.conf.get("spark.sql.storeAssignmentPolicy")
    ).map(hash).mkString
    val query     = spark.sql(m.querySql).queryExecution.analyzed
    val schemas   = m.sourceTables.map(n => n -> spark.table(n).schema).toMap
    val snapshots = CdfCreateSnapshots.capture(spark, m.sourceTables, schemas, Nil, query)
    val plan      = RangeAggregateState.analyze(spark, snapshots, query).get
    val read      = SourceReadColumns.of(query)
    val versions = snapshots.sources.sortBy(_.name).map { s =>
      val schema = if (readColumns) {
        val physical = org.apache.spark.sql.delta.DeltaLog
          .forTable(spark, new org.apache.hadoop.fs.Path(s.dataPath))
          .getSnapshotAt(s.version)
          .metadata
          .schema
        Seq(
          SourceColumns.withoutComments(SourceColumns.readOnly(s.schema, read.get(s.name))).json,
          SourceColumns.readOnly(SourceColumns.withIdentityOnly(physical), read.get(s.name)).json
        )
      } else Seq(s.schema.json)
      (Seq(s.name, s.dataPath, s.tableId) ++ schema ++
        Seq(s.version.toString, MvProjectionSource.outputNames(spark, s.name).toString)).map(hash).mkString
    }
    val groups = plan.inputs.map { in =>
      val keys = if (readColumns) {
        Seq(in.positive, in.negative).map { positions =>
          positions
            .map(k => s"${in.source.schema(k.position).name}${if (k.plusOne) "+1" else ""}")
            .mkString("[", ",", "]")
        }
      } else Seq(in.positive.toString, in.negative.toString)
      (in.source.name +: keys).map(hash).mkString
    }
    hash(settings + versions.mkString + groups.mkString)
  }

  it("reuses same-build range state signed with the full Spark version before semantic fingerprints") {
    val v = new Views("rgd_frozen")
    create(v)
    val applied = steps(v.auto, "range_input_groups_apply")
    Seq(v.strict, v.auto).foreach { view =>
      val m                   = meta(view)
      val Array(id, table, _) = m.properties(RangeAggregateState.Property).split(":", -1)
      val stamp               = s"$id:$table:${legacySignature(m, readColumns = true)}"
      stamp should not be m.properties(RangeAggregateState.Property)
      MvCatalog.upsert(spark, m.copy(properties = m.properties + (RangeAggregateState.Property -> stamp)))
    }
    sql(s"INSERT INTO ${v.segments} (k, a, b) VALUES ('b', 1, 2)")
    refresh(v)
    steps(v.auto, "range_input_groups_apply") shouldBe applied + 1
    steps(v.auto, "range_input_groups_rebaseline") shouldBe 0
  }

  it("accepts range groups stamped before #297 and signs them anew after a comment") {
    val v = new Views("rgd_legacy")
    create(v)
    val applied = steps(v.auto, "range_input_groups_apply")
    val legacy = Seq(v.strict, v.auto).map { view =>
      val m                   = meta(view)
      val Array(id, table, _) = m.properties(RangeAggregateState.Property).split(":", -1)
      val stamp               = s"$id:$table:${legacySignature(m)}"
      MvCatalog.upsert(spark, m.copy(properties = m.properties + (RangeAggregateState.Property -> stamp)))
      view -> stamp
    }.toMap
    sql(s"ALTER TABLE ${v.segments} CHANGE COLUMN a COMMENT 'documented by persist_docs'")
    sql(s"INSERT INTO ${v.segments} (k, a, b) VALUES ('b',1,2)")
    refresh(v)
    steps(v.auto, "range_input_groups_apply") shouldBe applied + 1
    steps(v.auto, "range_input_groups_rebaseline") shouldBe 0
    Seq(v.strict, v.auto).foreach { view =>
      val signed = meta(view).properties(RangeAggregateState.Property)
      signed should not be legacy(view)
      signed.split(":", -1).last should not be legacySignature(meta(view))
    }
    sql(s"ALTER TABLE ${v.segments} ADD COLUMNS (extra INT)")
    sql(s"INSERT INTO ${v.segments} (k, a, b) VALUES ('c',2,5)")
    refresh(v)
    steps(v.auto, "range_input_groups_apply") shouldBe applied + 2
  }
}
