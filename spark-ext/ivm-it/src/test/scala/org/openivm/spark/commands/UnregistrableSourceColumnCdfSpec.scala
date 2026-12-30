package org.openivm.spark.commands

import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{MvCatalog, RefreshTypeCode}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A source column of a type the incremental compiler can't register, a TIMESTAMP_NTZ or a VARIANT, no longer fails
  * CREATE untyped (#568). A view that leaves the column out compiles as it would without it. One that reads it
  * recomputes under AUTO, keeping the column's own name and type, and is refused, naming the column, under
  * INCREMENTAL STRICT.
  */
class UnregistrableSourceColumnCdfSpec extends IvmParitySpecBase("unregistrable-source-column") with CdfMode {

  private final class Kind(val sqlType: String, val typeName: String, val literal: Int => String) {
    def require(): Unit =
      if (typeName == "variant")
        assume(!org.apache.spark.SPARK_VERSION.startsWith("3."), "Spark 3.5 has no VARIANT type")
    // Spark's set operations can't compare a VARIANT, so the oracle compares its JSON.
    def compared(column: String): Set[String] = if (typeName == "variant") Set(column) else Set.empty
  }

  private val Ntz     = new Kind("TIMESTAMP_NTZ", "timestamp_ntz", i => s"TIMESTAMP_NTZ'2026-01-0$i 10:00:00'")
  private val Variant = new Kind("VARIANT", "variant", i => s"""parse_json('{"k":$i}')""")

  private def refreshType(view: String): Int =
    MvCatalog.lookup(spark, TableIdentifier(view)).getOrElse(fail(s"$view is not registered")).refreshType

  /** A source with a change data feed and an `x` column of `kind`. */
  private def source(table: String, kind: Kind): Unit = {
    sql(s"CREATE TABLE $table (id INT, grp STRING, v INT, x ${kind.sqlType}) USING DELTA")
    spark.sql(
      s"INSERT INTO $table VALUES " + (1 to 3)
        .map(i => s"($i, 'g${i % 2}', ${i * 10}, ${kind.literal(i)})")
        .mkString(", ")
    )
  }

  private def change(table: String, kind: Kind): Unit = {
    spark.sql(s"INSERT INTO $table VALUES (4, 'g0', 40, ${kind.literal(4)})")
    spark.sql(s"UPDATE $table SET v = v + 1, x = ${kind.literal(5)} WHERE id = 1")
    spark.sql(s"DELETE FROM $table WHERE id = 2")
  }

  private def leftOut(prefix: String, kind: Kind): Unit = {
    kind.require()
    val query = s"SELECT grp, SUM(v) AS s, COUNT(*) AS n FROM ${prefix}_src GROUP BY grp"
    source(s"${prefix}_src", kind)
    sql(s"CREATE MATERIALIZED VIEW ${prefix}_mv REFRESH POLICY INCREMENTAL STRICT AS $query")
    refreshType(s"${prefix}_mv") should not be RefreshTypeCode.FullRefresh
    change(s"${prefix}_src", kind)
    refreshMv(s"${prefix}_mv")
    assertMvCorrect(s"${prefix}_mv", query)
  }

  private def readThroughStar(prefix: String, kind: Kind): Unit = {
    kind.require()
    val query = s"SELECT * FROM ${prefix}_src"
    source(s"${prefix}_src", kind)
    sql(s"CREATE MATERIALIZED VIEW ${prefix}_mv REFRESH POLICY AUTO AS $query")
    refreshType(s"${prefix}_mv") shouldBe RefreshTypeCode.FullRefresh
    val schema = spark.table(s"${prefix}_mv").schema
    schema.fieldNames.filter(_.contains("unregistrable")) shouldBe empty
    schema("x").dataType.typeName shouldBe kind.typeName
    assertMvCorrect(s"${prefix}_mv", query, kind.compared("x"))
    change(s"${prefix}_src", kind)
    refreshMv(s"${prefix}_mv")
    assertMvCorrect(s"${prefix}_mv", query, kind.compared("x"))
  }

  private def readByName(prefix: String, kind: Kind): Unit = {
    kind.require()
    source(s"${prefix}_src", kind)
    val refused = intercept[AnalysisException] {
      sql(
        s"CREATE MATERIALIZED VIEW ${prefix}_mv REFRESH POLICY INCREMENTAL STRICT AS " +
          s"SELECT id, x FROM ${prefix}_src WHERE v > 0"
      )
    }.getMessage
    refused should include("MATERIALIZED_VIEW_NOT_INCREMENTALIZABLE")
    refused should include(s"${prefix}_src.x (${kind.typeName})")
    refused should not include "unregistrable_"
    spark.catalog.tableExists(s"${prefix}_mv") shouldBe false
  }

  // The shape #568 reported: a keyed dimension over a seed, read from its Delta log, whose extra column it leaves out.
  private def dimension(roster: String, sightings: String): String =
    s"""WITH roster AS (SELECT LOWER(TRIM(alias)) AS owner_alias, display_name, active FROM $roster),
       |all_aliases AS (SELECT owner_alias FROM roster UNION SELECT owner_alias FROM $sightings),
       |unified AS (
       |  SELECT a.owner_alias, r.display_name, r.active, s.n
       |  FROM all_aliases a
       |  LEFT JOIN roster r ON a.owner_alias = r.owner_alias
       |  LEFT JOIN $sightings s ON a.owner_alias = s.owner_alias)
       |SELECT CAST(ROW_NUMBER() OVER (ORDER BY owner_alias, STRUCT(*)) AS INT) AS owner_key,
       |  owner_alias, display_name, active, COALESCE(n, 0) AS n
       |FROM unified""".stripMargin

  private def seededDimension(prefix: String, kind: Kind): String = {
    spark.sql(
      s"CREATE TABLE ${prefix}_roster (alias STRING, display_name STRING, active BOOLEAN, x ${kind.sqlType}) " +
        "USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='false')"
    )
    spark.sql(
      s"INSERT INTO ${prefix}_roster VALUES ('Ann', 'Ann A', true, ${kind.literal(1)}), " +
        s"('bob ', 'Bob B', false, ${kind.literal(2)})"
    )
    sql(s"CREATE TABLE ${prefix}_events (owner_alias STRING, kind STRING) USING DELTA")
    sql(s"INSERT INTO ${prefix}_events VALUES ('ann', 'x'), ('cy', 'y'), ('cy', 'z')")
    sql(
      s"CREATE MATERIALIZED VIEW ${prefix}_seen AS " +
        s"SELECT owner_alias, COUNT(*) AS n FROM ${prefix}_events GROUP BY owner_alias"
    )
    dimension(s"${prefix}_roster", s"${prefix}_seen")
  }

  it("keeps a STRICT view that leaves out a TIMESTAMP_NTZ column incremental and exact") {
    leftOut("usc_ntz", Ntz)
  }

  it("keeps a STRICT view that leaves out a VARIANT column incremental and exact") {
    leftOut("usc_var", Variant)
  }

  it("accepts the keyed dimension over a seed whose TIMESTAMP_NTZ column it leaves out, and keeps it exact") {
    val query = seededDimension("usc_ntzd", Ntz)
    sql(s"CREATE MATERIALIZED VIEW usc_ntzd_dim REFRESH POLICY INCREMENTAL STRICT AS $query")
    assertMvCorrect("usc_ntzd_dim", query)
    spark.sql(s"INSERT INTO usc_ntzd_roster VALUES ('dee', 'Dee D', true, ${Ntz.literal(3)})")
    sql("INSERT INTO usc_ntzd_events VALUES ('eve', 'x'), ('ann', 'y')")
    refreshMv("usc_ntzd_seen")
    refreshMv("usc_ntzd_dim")
    assertMvCorrect("usc_ntzd_dim", query)
  }

  it("refuses, typed, the keyed dimension over a seed with a VARIANT column, as for a MAP column") {
    Variant.require()
    val query = seededDimension("usc_vard", Variant)
    val refused = intercept[AnalysisException] {
      sql(s"CREATE MATERIALIZED VIEW usc_vard_dim REFRESH POLICY INCREMENTAL STRICT AS $query")
    }
    refused.getMessage should include("delta.enableChangeDataFeed")
    refused.getMessage should include("usc_vard_roster")
    spark.catalog.tableExists("usc_vard_dim") shouldBe false
  }

  it("recomputes an AUTO view that reads a TIMESTAMP_NTZ column through *, with its own name and type") {
    readThroughStar("usc_ntzs", Ntz)
  }

  it("recomputes an AUTO view that reads a VARIANT column through *, with its own name and type") {
    readThroughStar("usc_vars", Variant)
  }

  it("refuses a STRICT view that reads a TIMESTAMP_NTZ column, naming it") {
    readByName("usc_ntzr", Ntz)
  }

  it("refuses a STRICT view that reads a VARIANT column, naming it") {
    readByName("usc_varr", Variant)
  }
}
