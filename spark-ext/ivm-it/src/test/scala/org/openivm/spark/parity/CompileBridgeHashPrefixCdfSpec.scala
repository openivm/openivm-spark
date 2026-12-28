package org.openivm.spark.parity

import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class CompileBridgeHashPrefixCdfSpec extends IvmParitySpecBase("compile-bridge-hash-prefix") with CdfMode {
  private def checkMixedRefresh(label: String, body: String, liveClock: Boolean = false): Unit = {
    val src = s"cbhp_${label}_src"
    val ref = s"cbhp_${label}_ref"
    val mv  = s"cbhp_${label}_mv"
    sql(s"CREATE TABLE $src (id INT, scope STRING, name STRING, n INT) USING DELTA")
    sql(s"CREATE TABLE $ref (id INT, scope STRING, pattern STRING, match_type STRING) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1, 'db', 'a_1', 11), (2, 'db', 'b1', NULL), (3, 'db', NULL, NULL)")
    sql(s"""INSERT INTO $ref VALUES (1, 'db', 'a_', 'prefix'), (2, 'db', 'b1', 'exact'),
      |(3, 'db', NULL, 'prefix'), (4, 'db', NULL, 'default')""".stripMargin)
    val query    = body.replace("@src", src).replace("@ref", ref)
    val policy   = if (liveClock) "AUTO" else "INCREMENTAL STRICT"
    val expected = if (liveClock) s"SELECT id, rule_id, prefix_match FROM ($query) AS expected" else query
    sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY $policy AS $query")
    assertMvCorrect(mv, expected)
    sql(s"INSERT INTO $src VALUES (4, 'db', 'aX1', 42), (5, 'db', 'a_2', NULL), (6, 'db', NULL, NULL)")
    sql(s"UPDATE $src SET name = 'c_1', n = NULL WHERE id = 1")
    sql(s"DELETE FROM $src WHERE id = 2")
    refreshMv(mv)
    assertMvCorrect(mv, expected)
  }

  it("binds ENCODE as binary inside BASE64 through incremental refresh") {
    checkMixedRefresh("encode_binary", "SELECT id, BASE64(ENCODE(name, 'UTF-8')) AS encoded FROM @src")
  }

  it("restores Spark hash in the lineage identity projection with nullable arguments") {
    checkMixedRefresh(
      "identity",
      """WITH candidates AS (
        | SELECT o.id, o.name, o.n, r.pattern,
        |        ROW_NUMBER() OVER (PARTITION BY o.id ORDER BY r.id DESC, o.name, o.n, r.pattern) AS match_rank
        | FROM @src o LEFT JOIN @ref r ON o.name = r.pattern
        |), identified AS (
        | SELECT id, COALESCE(pattern, name) AS dataset_uri, n FROM candidates WHERE match_rank = 1
        |)
        |SELECT id, XXHASH64(dataset_uri) AS dataset_key, XXHASH64(dataset_uri, n, id) AS multikey
        |FROM identified""".stripMargin
    )
  }

  it("restores Spark hash in a lineage union projection and correlated exclusion") {
    checkMixedRefresh(
      "dataset",
      """WITH summary AS (
        | SELECT id, pattern AS dataset_uri, XXHASH64(pattern) AS dataset_key FROM @ref WHERE pattern IS NOT NULL
        |), all_datasets AS (
        | SELECT id, dataset_uri, dataset_key FROM summary
        | UNION ALL
        | SELECT d.id, d.name, XXHASH64(d.name) FROM @src d
        | WHERE d.name IS NOT NULL AND NOT EXISTS (
        |   SELECT 1 FROM summary WHERE summary.dataset_key = XXHASH64(d.name)
        | )
        |)
        |SELECT id, dataset_uri, dataset_key FROM (
        | SELECT *, ROW_NUMBER() OVER (PARTITION BY dataset_key ORDER BY id, dataset_uri) AS dataset_rank
        | FROM all_datasets
        |) ranked WHERE dataset_rank = 1""".stripMargin
    )
  }

  it("refreshes STRICT partition SLA matches with a column prefix in the OR join predicate") {
    checkMixedRefresh(
      "sla",
      """WITH governed AS (
        | SELECT id, scope, name AS governed_table_name FROM @src
        |)
        |SELECT g.id, r.id AS rule_id, STARTSWITH(g.governed_table_name, r.pattern) AS prefix_match
        |FROM governed g INNER JOIN @ref r ON g.scope = r.scope AND (
        | r.match_type = 'default'
        | OR (r.match_type = 'exact' AND g.governed_table_name = r.pattern)
        | OR (r.match_type = 'prefix' AND STARTSWITH(g.governed_table_name, r.pattern))
        | OR (r.match_type = 'regex' AND g.governed_table_name RLIKE CONCAT('^(?:', r.pattern, ')$'))
        |)""".stripMargin
    )
  }

  it("preserves both prefix join predicates in the AUTO owner view with a live timestamp") {
    checkMixedRefresh(
      "owner",
      """WITH location_candidates AS (
        | SELECT observed.id, observed.scope, observed.table_path AS table_name
        | FROM (SELECT id, scope, name AS table_path FROM @src) observed
        | LEFT JOIN (SELECT pattern AS location FROM @ref) declared
        | ON STARTSWITH(observed.table_path, declared.location)
        |)
        |SELECT t.id, owner_rule.id AS rule_id,
        |       STARTSWITH(t.table_name, owner_rule.pattern) OR ENDSWITH(t.table_name, '/') AS prefix_match,
        |       CURRENT_TIMESTAMP() AS dbt_loaded_at
        |FROM location_candidates t INNER JOIN @ref owner_rule ON t.scope = owner_rule.scope AND (
        | owner_rule.match_type = 'default'
        | OR (owner_rule.match_type = 'exact' AND t.table_name = owner_rule.pattern)
        | OR (owner_rule.match_type = 'prefix' AND STARTSWITH(t.table_name, owner_rule.pattern))
        | OR t.table_name RLIKE CASE WHEN owner_rule.match_type = 'regex' THEN owner_rule.pattern END
        |)""".stripMargin,
      liveClock = true
    )
  }

  it("restores Spark sorted collection in STRICT SLA matching sources") {
    checkMixedRefresh(
      "sla_sources",
      """SELECT scope, CONCAT_WS(', ', SORT_ARRAY(COLLECT_LIST(name))) AS sources
        |FROM @src GROUP BY scope""".stripMargin
    )
  }

  it("preserves TRUNC formats and implicit date casts through incremental refresh") {
    val src = "cbhp_trunc_src"
    val mv  = "cbhp_trunc_mv"
    sql(s"CREATE TABLE $src (id INT, fmt STRING, d DATE, ts TIMESTAMP, text STRING) USING DELTA")
    sql(s"""INSERT INTO $src
      |SELECT id, fmt, DATE '2024-05-19', TIMESTAMP '2024-05-19 23:30:00', '2024-05-19T23:30:00'
      |FROM VALUES (1, 'YeAr'), (2, 'YYYY'), (3, 'yy'), (4, 'QuArTeR'), (5, 'MONTH'), (6, 'mon'),
      | (7, 'MM'), (8, 'wEeK'), (9, 'day'), (10, ' year'), (11, NULL) AS formats(id, fmt)""".stripMargin)
    val body = s"""SELECT id, fmt, TRUNC(d, fmt) AS dynamic_date, TRUNC(ts, fmt) AS dynamic_timestamp,
      | TRUNC(text, fmt) AS dynamic_text, TRUNC(d, 'YEAR') AS year_start, TRUNC(d, 'WEEK') AS monday
      |FROM $src""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS $body")
    assertMvCorrect(mv, body)
    sql(s"""INSERT INTO $src
      |SELECT id + 20, fmt, d, ts, text FROM $src WHERE id <= 11""".stripMargin)
    sql(s"INSERT INTO $src VALUES (12, 'week', NULL, NULL, NULL)")
    sql(s"UPDATE $src SET d = DATE '1969-01-05', fmt = 'WEEK' WHERE id = 1")
    sql(s"DELETE FROM $src WHERE id = 2")
    refreshMv(mv)
    assertMvCorrect(mv, body)
  }

  it("restores Spark INITCAP over known and observed names through mixed DML") {
    checkMixedRefresh(
      "initcap",
      """WITH names AS (
        | SELECT DISTINCT name FROM @src
        | UNION
        | SELECT name FROM VALUES ('known ENV'), ('b1') AS seeds(name)
        |)
        |SELECT CAST(ROW_NUMBER() OVER (ORDER BY name) AS INT) AS environment_key, name,
        |       CASE name WHEN 'b1' THEN 'B1' ELSE INITCAP(CONCAT(name, ' mIxEd')) END AS display_name,
        |       CONCAT('__openivm_spark_initcap__', name) AS user_prefix
        |FROM names""".stripMargin
    )
  }

  it("restores UNIX_DATE as nullable INT epoch days through incremental refresh") {
    val src = "cbhp_unix_date_src"
    val mv  = "cbhp_unix_date_mv"
    sql(s"CREATE TABLE $src (id INT, observed_on STRING) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1, '1969-12-31'), (2, '1970-01-01'), (3, NULL)")
    val body = s"SELECT id, UNIX_DATE(CAST(observed_on AS DATE)) AS epoch_day FROM $src"
    sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS $body")
    assertMvCorrect(mv, body)
    sql(s"INSERT INTO $src VALUES (4, '1970-01-02'), (5, NULL), (6, '1969-12-30')")
    sql(s"UPDATE $src SET observed_on = '1970-01-03' WHERE id = 1")
    sql(s"DELETE FROM $src WHERE id = 2")
    refreshMv(mv)
    spark.table(mv).schema("epoch_day").dataType.typeName shouldBe "integer"
    assertMvCorrect(mv, body)
  }
}
