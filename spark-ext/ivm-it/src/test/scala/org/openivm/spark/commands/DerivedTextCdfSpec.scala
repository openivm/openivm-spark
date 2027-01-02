package org.openivm.spark.commands

import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{FeatureGate, MvCatalog, MvMetadata}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class DerivedTextCdfSpec extends IvmParitySpecBase("derived-text-cdf") with CdfMode {
  override protected def extraSparkConf: Map[String, String] =
    Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")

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

  it("refreshes derived text of a view registered without its table ID") {
    sql("CREATE TABLE dtl_src (id INT, v STRING) USING DELTA")
    sql("CREATE TABLE dtl_peer (id INT, v STRING) USING DELTA")
    for (t <- Seq("dtl_src", "dtl_peer")) sql(s"INSERT INTO $t VALUES (1,'a'),(2,NULL)")
    val queries = Seq(
      "join"  -> "SELECT upper(s.v) AS u FROM dtl_src s JOIN dtl_peer d ON s.id = d.id",
      "union" -> "SELECT v FROM dtl_src WHERE id<2 UNION ALL SELECT v FROM dtl_src WHERE id>=2"
    )
    for ((kind, query) <- queries; policy <- Seq("AUTO", "INCREMENTAL STRICT")) {
      val mv = s"dtl_${kind}_${policy.takeRight(6).toLowerCase}"
      sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY $policy AS $query")
      val meta = MvCatalog.lookup(spark, TableIdentifier(mv)).get
      MvCatalog.upsert(spark, meta.copy(properties = meta.properties - MvMetadata.TargetDeltaTableIdKey))
    }
    sql("INSERT INTO dtl_src VALUES (1,'b'),(3,'c')")
    ExactTextCdf.forgetProofsForTesting()
    for ((kind, query) <- queries; policy <- Seq("auto", "strict")) withClue(s"$kind/$policy: ") {
      refreshMv(s"dtl_${kind}_$policy")
      assertMvCorrect(s"dtl_${kind}_$policy", query)
    }
  }
}
