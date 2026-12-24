package org.openivm.spark.parity

import org.openivm.spark.parity.base.{CdfMode, InterceptMode, IvmParityMode}

import scala.util.Try

/** A datetime call that reads its format from each row, as the dataops model's `TRY_TO_TIMESTAMP(p.partition_value,
  * f.format_string)` over partitions joined with their tables' formats, didn't compile: DuckDB's strptime takes one
  * constant format. AUTO fell back to a full refresh and INCREMENTAL STRICT refused it (#361). Spark now evaluates each
  * such call, so each view keeps its incremental refresh and returns Spark's rows at CREATE and after every refresh,
  * with ANSI on and off. A call into TIMESTAMP_NTZ still compiles only to a full recompute, which STRICT refuses with its
  * reason. Every string either matches its format or fails to parse under both of Spark 3.5's parsers, whose
  * disagreement fails Spark's own query.
  */
abstract class CompileBridgePerRowFormatScenarios(name: String) extends CompileBridgeRefreshScenarios(name) {
  self: IvmParityMode =>

  private def sources(prefix: String, ansi: Boolean): Seq[Seq[String]] = {
    sql(s"CREATE TABLE ${prefix}_src (k INT, v STRING, f STRING, n BIGINT, t TIMESTAMP) USING DELTA")
    sql(
      s"INSERT INTO ${prefix}_src VALUES " +
        "(1, '2024', 'yyyy', 1700000000, TIMESTAMP '2024-01-02 03:04:05'), " +
        "(2, '2024-02-03', 'yyyy-MM-dd', 1700003600, TIMESTAMP '2024-02-03 04:05:06'), " +
        "(3, '2024-03-04 05:06', 'yyyy-MM-dd HH:mm', 1700007200, TIMESTAMP '2024-03-04 05:06:07'), " +
        "(4, '20240405', 'yyyyMMdd', 1712300000, TIMESTAMP '2024-04-05 06:07:08'), " +
        "(5, NULL, 'yyyy', NULL, NULL), " +
        "(6, '2024-06-07', NULL, 1717700000, TIMESTAMP '2024-06-07 08:09:10')" +
        (if (ansi) "" else ", (7, 'x', 'yyyy-MM-dd', 1, NULL)")
    )
    Seq(
      Seq(
        s"INSERT INTO ${prefix}_src VALUES (8, '2024-08-09', 'yyyy-MM-dd', 1723200000, TIMESTAMP '2024-08-09 10:11:12'), " +
          "(9, '202409', 'yyyyMM', 1725100000, TIMESTAMP '2024-09-01 00:00:00')"
      ),
      Seq(s"UPDATE ${prefix}_src SET f = 'yyyy-MM-dd' WHERE k = 6", s"DELETE FROM ${prefix}_src WHERE k = 2"),
      Seq(s"UPDATE ${prefix}_src SET v = '2025' WHERE k = 1")
    )
  }

  private def ansiModes(body: (Boolean, String) => Unit): Unit =
    Seq(false, true).foreach { ansi =>
      withClue(s"ANSI $ansi: ") {
        spark.conf.set("spark.sql.ansi.enabled", ansi.toString)
        body(ansi, if (ansi) "on" else "off")
      }
    }

  it("maintains the dataops per-row TRY_TO_TIMESTAMP join and its latest partition incrementally") {
    ansiModes { (_, mode) =>
      val prefix = s"cpf_d$mode"
      sql(s"CREATE TABLE ${prefix}_part (table_name STRING, partition_value STRING) USING DELTA")
      sql(s"CREATE TABLE ${prefix}_fmt (table_name STRING, format_string STRING) USING DELTA")
      sql(
        s"INSERT INTO ${prefix}_part VALUES ('t1', '2024-01-05'), ('t1', '2024-01-06'), ('t2', '20240107'), " +
          "('t3', '2023'), ('t4', 'x')"
      )
      sql(s"INSERT INTO ${prefix}_fmt VALUES ('t1', 'yyyy-MM-dd'), ('t2', 'yyyyMMdd'), ('t3', 'yyyy'), ('t4', 'yyyy')")
      val join = s"FROM ${prefix}_part p JOIN ${prefix}_fmt f ON p.table_name = f.table_name"
      check(
        prefix,
        Seq(
          (
            "v1",
            "SELECT p.table_name, p.partition_value, TRY_TO_TIMESTAMP(p.partition_value, f.format_string) " +
              s"AS partition_ts $join",
            "SIMPLE_PROJECTION"
          ),
          (
            "v2",
            "SELECT p.table_name, MAX(TRY_TO_TIMESTAMP(p.partition_value, f.format_string)) AS latest_partition_ts " +
              s"$join GROUP BY p.table_name",
            "AGGREGATE_GROUP"
          )
        ),
        Seq(
          Seq(
            s"INSERT INTO ${prefix}_part VALUES ('t2', '20240108'), ('t1', '2024-01-07'), ('t5', '2024-05')",
            s"INSERT INTO ${prefix}_fmt VALUES ('t5', 'yyyy-MM')"
          ),
          Seq(
            s"UPDATE ${prefix}_fmt SET format_string = 'yyyy-MM-dd' WHERE table_name = 't2'",
            s"DELETE FROM ${prefix}_part WHERE partition_value = '2024-01-05'"
          ),
          Seq(s"UPDATE ${prefix}_part SET partition_value = '2022' WHERE table_name = 't3'")
        )
      )
    }
  }

  it("parses each row with the format the row gives, as Spark does") {
    ansiModes { (ansi, mode) =>
      val prefix = s"cpf_p$mode"
      val rounds = sources(prefix, ansi)
      val src    = s"${prefix}_src"
      check(
        prefix,
        Seq(
          (
            "v1",
            "SELECT k, TRY_TO_TIMESTAMP(v, CASE WHEN k = 1 THEN 'yyyy' WHEN k = 3 THEN 'yyyy-MM-dd HH:mm' " +
              s"ELSE 'yyyy-MM-dd' END) AS ts FROM $src",
            "SIMPLE_PROJECTION"
          ),
          (
            "v2",
            s"SELECT k, to_timestamp(v, f) AS a, to_date(v, f) AS b, to_timestamp_ltz(v, f) AS c FROM $src",
            "SIMPLE_PROJECTION"
          ),
          (
            "v3",
            s"SELECT k, v FROM $src WHERE try_to_timestamp(v, f) >= TIMESTAMP '2024-02-01 00:00:00'",
            "SIMPLE_PROJECTION"
          )
        ),
        rounds
      )
    }
  }

  it("converts epoch seconds and datetimes with any format, as Spark does") {
    ansiModes { (ansi, mode) =>
      val prefix = s"cpf_e$mode"
      val rounds = sources(prefix, ansi)
      check(
        prefix,
        Seq(
          (
            "v1",
            "SELECT k, to_unix_timestamp(v, f) AS a, from_unixtime(n, f) AS b, from_unixtime(n) AS c, " +
              s"unix_timestamp(v, f) AS d, date_format(t, f) AS e FROM ${prefix}_src",
            "SIMPLE_PROJECTION"
          )
        ),
        rounds
      )
    }
  }

  it("refuses a per-row format into TIMESTAMP_NTZ under INCREMENTAL STRICT, and AUTO keeps it exact") {
    spark.conf.set("spark.sql.ansi.enabled", "false")
    sources("cpf_n", ansi = false)
    val query = "SELECT k, to_timestamp_ntz(v, f) AS ts FROM cpf_n_src"
    val reason =
      "OPERATOR_NOT_INCREMENTALIZABLE: to_timestamp_ntz(...) reads its format from each row (f) into TIMESTAMP_NTZ"
    sql(s"EXPLAIN CREATE MATERIALIZED VIEW cpf_n_e REFRESH POLICY INCREMENTAL STRICT AS $query")
      .head()
      .getAs[String]("plan") should include(reason)
    Try(create("cpf_n_s", "INCREMENTAL STRICT", query)).failed.get.getMessage should include(reason)
    create("cpf_n_a", "AUTO", query)
    spark.table("cpf_n_a").exceptAll(spark.sql(query)).count() shouldBe 0L
    spark.sql(query).exceptAll(spark.table("cpf_n_a")).count() shouldBe 0L
  }

  it("fails a CREATE or a refresh on an unparsable string with ANSI on exactly where Spark's query fails") {
    spark.conf.set("spark.sql.ansi.enabled", "true")
    sources("cpf_r", ansi = true)
    val query = "SELECT k, to_timestamp(v, f) AS ts FROM cpf_r_src"
    Seq("AUTO" -> "a", "INCREMENTAL STRICT" -> "s").foreach { case (policy, suffix) =>
      create(s"cpf_r_v1_$suffix", policy, query)
    }
    sql("INSERT INTO cpf_r_src VALUES (10, 'x', 'yyyy-MM-dd', 1, NULL)")
    Try(spark.sql(query).collect()).isFailure shouldBe true
    Seq("a", "s").foreach { suffix =>
      withClue(s"cpf_r_v1_$suffix: ")(Try(refresh(s"cpf_r_v1_$suffix")).isFailure shouldBe true)
    }
    Seq("AUTO" -> "a", "INCREMENTAL STRICT" -> "s").foreach { case (policy, suffix) =>
      withClue(s"cpf_r_v2_$suffix: ")(Try(create(s"cpf_r_v2_$suffix", policy, query)).isFailure shouldBe true)
    }
  }
}

class CompileBridgePerRowFormatSpec
    extends CompileBridgePerRowFormatScenarios("compile-bridge-per-row-format")
    with InterceptMode

class CompileBridgePerRowFormatCdfSpec
    extends CompileBridgePerRowFormatScenarios("compile-bridge-per-row-format")
    with CdfMode
