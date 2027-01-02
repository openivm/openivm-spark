package org.openivm.spark.commands

import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{FeatureGate, MvCatalog, MvMetadata}
import org.openivm.spark.compiler.SparkExpressionPrepass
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

  it("proves the distinct text of a binary column when Spark drops the grouping columns") {
    MvCommandHelper.withSessionConf(spark, Map("spark.sql.retainGroupColumns" -> "false")) {
      sql("CREATE TABLE dtr_src (a BINARY, b BINARY) USING DELTA")
      sql("INSERT INTO dtr_src VALUES (X'61',X'62'),(X'61',X'62')")
      val query = "SELECT DISTINCT CAST(a AS STRING) AS j, CAST(b AS STRING) AS k FROM dtr_src"
      sql(s"CREATE MATERIALIZED VIEW dtr_mv REFRESH POLICY INCREMENTAL STRICT AS $query")
      for (row <- Seq("(X'63',NULL)", "(X'64',X'65')")) {
        sql(s"INSERT INTO dtr_src VALUES $row")
        ExactTextCdf.forgetProofsForTesting()
        refreshMv("dtr_mv")
        assertMvCorrect("dtr_mv", query)
      }
    }
  }

  it("refreshes derived text of a view that an earlier build registered without its records") {
    sql("CREATE TABLE dtl_src (id INT, v STRING, m MAP<STRING,STRING>) USING DELTA")
    sql("CREATE TABLE dtl_peer (id INT, v STRING) USING DELTA")
    sql("INSERT INTO dtl_src VALUES (1,'a',map('k','x')),(2,NULL,NULL)")
    sql("INSERT INTO dtl_peer VALUES (1,'a'),(2,NULL)")
    val join       = "join"  -> "SELECT upper(s.v) AS u FROM dtl_src s JOIN dtl_peer d ON s.id = d.id"
    val group      = "group" -> "SELECT COUNT(*) AS n FROM dtl_src GROUP BY element_at(m,'k')"
    val union      = "union" -> "SELECT v FROM dtl_src WHERE id<2 UNION ALL SELECT v FROM dtl_src WHERE id>=2"
    val map        = "map"   -> "SELECT id, element_at(m,'k') AS k FROM dtl_src"
    val identities = Set(MvMetadata.TargetDeltaTableIdKey, CdfCreateSnapshots.Property)
    val load       = identities + SparkExpressionPrepass.RestoredInitialLoadProperty
    val all        = load ++ WindowPartitionKeys.SettingsKeys
    val cases =
      Seq(join, group, union, map).flatMap(q =>
        Seq("AUTO", "INCREMENTAL STRICT").map(policy => (q, policy, identities, false))
      ) ++ Seq((group, "AUTO", load, false), (group, "INCREMENTAL STRICT", load, true)) ++
        Seq(join, group).flatMap(q =>
          Seq("AUTO" -> false, "INCREMENTAL" -> false, "INCREMENTAL STRICT" -> true).map { case (policy, refused) =>
            (q, policy, all, refused)
          }
        )
    val views = cases.zipWithIndex.map { case (((kind, query), policy, absent, refused), i) =>
      val mv = s"dtl_${kind}_$i"
      sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY $policy AS $query")
      val meta = MvCatalog.lookup(spark, TableIdentifier(mv)).get
      MvCatalog.upsert(spark, meta.copy(properties = meta.properties -- absent))
      (mv, query, s"$mv ($policy, without ${absent.size} records)", refused)
    }
    sql("INSERT INTO dtl_src VALUES (1,'b',map('k','y')),(3,'c',NULL)")
    ExactTextCdf.forgetProofsForTesting()
    views.foreach { case (mv, query, clue, refused) =>
      withClue(s"$clue: ") {
        if (refused) {
          intercept[Exception](refreshMv(mv)).getMessage should include("INCREMENTAL STRICT")
          sql(s"REFRESH MATERIALIZED VIEW $mv FULL")
        } else refreshMv(mv)
        assertMvCorrect(mv, query)
      }
    }
  }
}
