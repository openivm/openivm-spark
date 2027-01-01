package org.openivm.spark.commands

import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class DerivedTextCdfSpec extends IvmParitySpecBase("derived-text-cdf") with CdfMode {
  override protected def extraSparkConf: Map[String, String] =
    Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")

  it("publishes malformed text from an exact incremental backing refresh") {
    val hash = "0123456789abcdef0123456789abcdef"
    sql("CREATE TABLE dtc_pub_input(p BINARY) USING DELTA")
    sql(
      "CREATE MATERIALIZED VIEW dtc_pub_backing TBLPROPERTIES ('openivm.publish.table'='dtc_pub_output'," +
        s"'${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
        "REFRESH POLICY INCREMENTAL STRICT AS SELECT CAST(p AS STRING) AS k FROM dtc_pub_input"
    )
    sql("INSERT INTO dtc_pub_input VALUES (X'80')")
    sql(s"REFRESH MATERIALIZED VIEW dtc_pub_backing EXPECT QUERY HASH '$hash' IF EXISTS")
      .head()
      .getAs[String]("outcome") shouldBe "incremental_executed"
    val expected = sql("SELECT hex(p) FROM dtc_pub_input")
    for (table <- Seq("dtc_pub_backing", "dtc_pub_output")) withClue(s"$table: ") {
      val actual = sql(s"SELECT hex(CAST(k AS BINARY)) FROM $table")
      actual.exceptAll(expected).count() shouldBe 0L
      expected.exceptAll(actual).count() shouldBe 0L
    }
  }

  it("preserves malformed text in nested projected values on incremental append") {
    val hash = "0123456789abcdef0123456789abcdef"
    val byte = "CAST(X'FF' AS STRING)"
    val shapes = Seq(
      ("map", "MAP<STRING,STRING>", s"map($byte,$byte)", Seq("map_keys(payload)[0]", "map_values(payload)[0]")),
      ("array", "ARRAY<STRING>", s"array($byte)", Seq("payload[0]")),
      ("struct", "STRUCT<tag:STRING>", s"named_struct('tag',$byte)", Seq("payload.tag"))
    )
    for ((label, dataType, value, fields) <- shapes) withClue(s"$label: ") {
      val src = s"dtc_nested_${label}_src"
      val mv  = s"dtc_nested_$label"
      sql(s"CREATE TABLE $src (p $dataType) USING DELTA")
      sql(
        s"CREATE MATERIALIZED VIEW $mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
          s"REFRESH POLICY INCREMENTAL STRICT AS SELECT p AS payload FROM $src"
      )
      sql(s"INSERT INTO $src VALUES ($value),($value),(NULL)")
      sql(s"REFRESH MATERIALIZED VIEW $mv EXPECT QUERY HASH '$hash' IF EXISTS")
        .head()
        .getAs[String]("outcome") shouldBe "incremental_executed"
      val bytes = fields.map(f => s"hex(CAST($f AS BINARY))").mkString(",")
      val got   = sql(s"SELECT $bytes FROM $mv")
      val want  = sql(s"SELECT $bytes FROM (SELECT p AS payload FROM $src)")
      got.exceptAll(want).count() shouldBe 0L
      want.exceptAll(got).count() shouldBe 0L
    }
  }

  it("preserves expression-derived text keys through duplicate inserts and byte-changing retractions") {
    val shapes = Seq(
      ("map", "MAP<STRING,STRING>", "element_at(s.v,'tag')", (v: String) => s"map('tag',$v)"),
      ("array", "ARRAY<STRING>", "element_at(s.v,1)", (v: String) => s"array($v)"),
      ("struct", "STRUCT<tag:STRING>", "s.v.tag", (v: String) => s"named_struct('tag',$v)"),
      ("substring", "STRING", "substring(s.v,1,1)", (v: String) => v),
      ("json", "STRING", "get_json_object(s.v,'$.tag')", (v: String) => s"""concat('{"tag":"',$v,'"}')"""),
      ("concat", "STRING", "concat(s.v,'')", (v: String) => v),
      ("case", "STRING", "CASE WHEN s.id >= 0 THEN s.v ELSE NULL END", (v: String) => v),
      ("binary", "BINARY", "CAST(s.v AS STRING)", (v: String) => s"CAST($v AS BINARY)")
    )
    val hash = "0123456789abcdef0123456789abcdef"
    for ((label, dataType, key, wrap) <- shapes) {
      val src                        = s"dtc_${label}_src"
      val peer                       = s"dtc_${label}_peer"
      def value(hex: String): String = wrap(s"CAST(X'$hex' AS STRING)")
      sql(s"CREATE TABLE $src (id INT, v $dataType) USING DELTA")
      sql(s"INSERT INTO $src VALUES (1,${value("81")}),(2,${value("EFBFBD")}),(3,NULL),(4,${value("61")})")
      sql(s"CREATE TABLE $peer USING DELTA AS SELECT * FROM $src")
      sql(s"INSERT INTO $peer VALUES (6,${value("82")})")
      val queries = Seq(
        "distinct" -> s"SELECT DISTINCT $key AS k FROM $src s",
        "group"    -> s"SELECT $key AS k, COUNT(*) AS n FROM $src s GROUP BY $key",
        "join" -> s"SELECT s.id, $key AS k, d.id AS peer FROM $src s JOIN $peer d ON $key = ${key.replace("s.", "d.")}",
        "window" -> s"SELECT id, $key AS k, ROW_NUMBER() OVER (PARTITION BY $key ORDER BY id) AS rn FROM $src s",
        "union_all" -> s"SELECT id,$key AS k FROM $src s WHERE id<3 UNION ALL SELECT id,$key AS k FROM $src s WHERE id>=3",
        "union" -> s"SELECT $key AS k FROM $src s WHERE id<3 UNION SELECT $key AS k FROM $src s WHERE id>=3"
      )
      queries.foreach { case (kind, query) =>
        val mv = s"dtc_${label}_$kind"
        sql(
          s"CREATE MATERIALIZED VIEW $mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
            s"REFRESH POLICY INCREMENTAL STRICT AS $query"
        )
      }
      def check(): Unit = queries.foreach { case (kind, query) =>
        val mv = s"dtc_${label}_$kind"
        withClue(s"$label/$kind: ") {
          sql(s"REFRESH MATERIALIZED VIEW $mv EXPECT QUERY HASH '$hash' IF EXISTS")
            .head()
            .getAs[String]("outcome") shouldBe "incremental_executed"
          assertMvCorrect(mv, query)
        }
      }
      sql(s"INSERT INTO $src VALUES (5,${value("81")}),(5,${value("81")})")
      check()
      sql(s"UPDATE $src SET v=${value("82")} WHERE id=1")
      sql(s"DELETE FROM $src WHERE id IN (4,5)")
      check()
      queries.foreach { case (kind, _) => sql(s"DROP MATERIALIZED VIEW dtc_${label}_$kind") }
    }
  }
}
