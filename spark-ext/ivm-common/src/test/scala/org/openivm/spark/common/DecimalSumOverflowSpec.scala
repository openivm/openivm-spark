package org.openivm.spark.common

import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.analysis.caseInsensitiveResolution
import org.apache.spark.sql.execution.SparkSqlParser
import org.apache.spark.sql.types.{DataType, DecimalType, DoubleType, LongType, StringType, StructField, StructType}
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

class DecimalSumOverflowSpec extends AnyFunSpec with Matchers {

  private val parser = new SparkSqlParser()
  private val marker = s"raise_error('${DecimalSumOverflow.Marker}: the DECIMAL sum"

  private def schema(columns: (String, DataType)*) =
    StructType(columns.map { case (name, dataType) => StructField(name, dataType) })

  it("recognizes a guard's error, but not Spark's own error quoting the guard's SQL") {
    val sql   = s"SELECT CASE WHEN x IS NULL THEN $marker x overflowed its type') ELSE x END"
    val ansi  = new ArithmeticException(s"[NUMERIC_VALUE_OUT_OF_RANGE] 1e36 cannot be represented. == SQL ==\n$sql")
    val guard = new RuntimeException(s"[USER_RAISED_EXCEPTION] ${DecimalSumOverflow.Marker}: the DECIMAL sum x")
    DecimalSumOverflow.raised(new RuntimeException("Incremental refresh failed", ansi)) shouldBe false
    DecimalSumOverflow.raised(new RuntimeException(s"Incremental refresh failed: $sql", guard)) shouldBe true
  }

  describe("guard") {
    val target = TableIdentifier("mv__ivm_data", Some("db"))
    val ctas   = "CREATE OR REPLACE TABLE delta.`/vd` USING DELTA AS SELECT grp, s, k, cnt FROM `mv__ivm_data`"
    val counted = "COALESCE(v.openivm_nonnull_sum_count_1 + d.openivm_nonnull_sum_count_1, " +
      "v.openivm_nonnull_sum_count_1, d.openivm_nonnull_sum_count_1)"
    val merge =
      "WITH refresh_cte AS (select grp, sum(openivm_multiplicity * s) as s, sum(openivm_multiplicity * " +
        "openivm_nonnull_sum_count_1) as openivm_nonnull_sum_count_1, sum(openivm_multiplicity * cnt) as cnt from " +
        "delta.`/vd` group by grp) MERGE INTO `mv__ivm_data` v USING refresh_cte d ON v.grp <=> d.grp " +
        s"WHEN MATCHED THEN UPDATE SET s = CASE WHEN $counted = 0 THEN NULL ELSE COALESCE(v.s + d.s, v.s, d.s) END, " +
        s"openivm_nonnull_sum_count_1 = $counted, cnt = COALESCE(v.cnt + d.cnt, v.cnt, d.cnt) " +
        "WHEN NOT MATCHED THEN INSERT (grp, s, openivm_nonnull_sum_count_1, cnt) VALUES (d.grp, CASE WHEN " +
        "d.openivm_nonnull_sum_count_1 = 0 THEN NULL ELSE d.s END, d.openivm_nonnull_sum_count_1, d.cnt)"
    val remove = "delete from `mv__ivm_data` where COALESCE(cnt, 0) = 0"
    val grouped = schema(
      "grp"                         -> StringType,
      "s"                           -> DecimalType(38, 2),
      "openivm_nonnull_sum_count_1" -> LongType,
      "cnt"                         -> LongType
    )

    it("fails a grouped sum's write on an overflow or a lost stored sum, and the MERGE still folds") {
      val guarded = DecimalSumOverflow.guard(parser, Seq(ctas, merge, remove), target, "/mv", grouped).get
      guarded.sums shouldBe Seq(DecimalSumOverflow.Sum("s", Some("openivm_nonnull_sum_count_1"), DecimalType(38, 2)))
      (guarded.statements.head, guarded.statements(2)) shouldBe ((ctas, remove))
      val upsert = guarded.statements(1)
      upsert should include(
        "WHEN MATCHED THEN UPDATE SET s = CASE WHEN (`v`.`s` IS NULL AND " +
          "COALESCE(`v`.`openivm_nonnull_sum_count_1`, 0) <> 0) OR ((v.s) IS NOT NULL AND (d.s) IS NOT NULL AND " +
          "(((v.s) + (d.s)) IS NULL OR CAST(((v.s) + (d.s)) AS DECIMAL(38,2)) IS NULL)) OR ((CASE WHEN"
      )
      upsert should include(s"openivm_nonnull_sum_count_1 = $counted, cnt = COALESCE(v.cnt + d.cnt, v.cnt, d.cnt)")
      val inserted = "CASE WHEN d.openivm_nonnull_sum_count_1 = 0 THEN NULL ELSE d.s END"
      upsert should include(
        s"VALUES (d.grp, CASE WHEN (($inserted) IS NOT NULL AND CAST(($inserted) AS DECIMAL(38,2)) IS NULL) THEN " +
          s"$marker s overflowed its type') ELSE ($inserted) END, d.openivm_nonnull_sum_count_1, d.cnt)"
      )
      upsert should include(
        "(CASE WHEN count_if((openivm_multiplicity * `s`) IS NULL AND " +
          "COALESCE(`openivm_nonnull_sum_count_1`, 0) <> 0) > 0 OR (sum(openivm_multiplicity * `s`) IS NULL AND " +
          s"count_if(COALESCE(`openivm_nonnull_sum_count_1`, 0) <> 0) > 0) THEN $marker s overflowed its type') " +
          "ELSE sum(openivm_multiplicity * `s`) END) as s"
      )
      upsert should include("sum(openivm_multiplicity * cnt) as cnt")
      EmptyGroupDelete.fold(parser, guarded.statements, target, None).map(_.index) shouldBe Some(1)
    }

    it("leaves a write that sets a sum without adding to it, and a program without DECIMAL sums, as written") {
      val view = "openivm_repair_rows_0123456789abcdef"
      val repair = Seq(
        s"CREATE OR REPLACE TEMP VIEW $view AS SELECT grp, sum(x) AS s, count(x) AS openivm_nonnull_sum_count_1, " +
          "count(*) AS cnt FROM `default`.`src` GROUP BY grp",
        s"MERGE INTO `mv__ivm_data` openivm_target USING $view openivm_repaired ON openivm_target.`grp` <=> " +
          "openivm_repaired.`grp` WHEN MATCHED THEN UPDATE SET `s` = openivm_repaired.`s`, " +
          "`openivm_nonnull_sum_count_1` = openivm_repaired.`openivm_nonnull_sum_count_1`, `cnt` = " +
          "openivm_repaired.`cnt`",
        s"DROP VIEW IF EXISTS $view"
      )
      DecimalSumOverflow
        .guard(parser, Seq(ctas, merge) ++ repair, target, "/mv", grouped)
        .get
        .statements
        .drop(2) shouldBe
        repair
      val counts =
        schema("grp" -> StringType, "s" -> DoubleType, "openivm_nonnull_sum_count_1" -> LongType, "cnt" -> LongType)
      DecimalSumOverflow.guard(parser, Seq(ctas, merge, remove), target, "/mv", counts) shouldBe None
    }

    it("fails a scalar sum's UPDATE the same way, and the UPDATEs still fuse into one MERGE") {
      val sum = (c: String) => s"COALESCE((SELECT SUM(openivm_multiplicity * $c) FROM delta.`/vd`), 0)"
      val sums = s"UPDATE `mv_s__ivm_data` SET n = COALESCE(n, 0) + ${sum("n")}, s = CASE WHEN " +
        s"COALESCE(openivm_nonnull_sum_count_1, 0) + ${sum("openivm_nonnull_sum_count_1")} = 0 THEN NULL ELSE " +
        s"COALESCE(s, 0) + ${sum("s")} END, openivm_sum_a = COALESCE(openivm_sum_a, 0) + ${sum("openivm_sum_a")}, " +
        s"openivm_count_a = COALESCE(openivm_count_a, 0) + ${sum("openivm_count_a")}, openivm_nonnull_sum_count_1 = " +
        s"COALESCE(openivm_nonnull_sum_count_1, 0) + ${sum("openivm_nonnull_sum_count_1")}"
      val average = "UPDATE `mv_s__ivm_data` SET a = CASE WHEN (openivm_count_a) > (CAST(0 AS BIGINT)) THEN " +
        "(CAST(openivm_sum_a AS DOUBLE) / CAST(openivm_count_a AS DOUBLE)) ELSE CAST(NULL AS DOUBLE) END"
      val columns: Seq[(String, DataType)] = Seq(
        "n"                           -> LongType,
        "s"                           -> DecimalType(38, 2),
        "a"                           -> DoubleType,
        "openivm_sum_a"               -> DecimalType(20, 2),
        "openivm_count_a"             -> LongType,
        "openivm_nonnull_sum_count_1" -> LongType
      )
      val guarded = DecimalSumOverflow
        .guard(parser, Seq(sums, average), TableIdentifier("mv_s__ivm_data"), "/mv_s", schema(columns: _*))
        .get
      guarded.sums.map(s => s.column -> s.count) shouldBe
        Seq("s" -> Some("openivm_nonnull_sum_count_1"), "openivm_sum_a" -> Some("openivm_count_a"))
      guarded.statements(1) shouldBe average
      guarded.statements.head should include(
        "openivm_sum_a = CASE WHEN (`openivm_sum_a` IS NULL AND " +
          "COALESCE(`openivm_count_a`, 0) <> 0) OR ((COALESCE(openivm_sum_a, 0)) IS NOT NULL AND (COALESCE((SELECT"
      )
      guarded.statements.head should include(" OR ((COALESCE(openivm_sum_a, 0) + COALESCE((SELECT (CASE WHEN")
      guarded.statements.head should include(
        s"AS DECIMAL(20,2)) IS NULL) THEN $marker openivm_sum_a overflowed its type')"
      )
      guarded.statements.head should include(s"n = COALESCE(n, 0) + ${sum("n")}")
      val fused = SparkRefreshRewriter
        .fuseUpdates(parser, guarded.statements, Seq("`mv_s__ivm_data`"), columns, caseInsensitiveResolution)
        .getOrElse(fail("the guarded UPDATEs were not fused"))
      fused.statements shouldBe 2
      fused.sql should include(marker)
      parser.parsePlan(fused.sql)
    }

    it("adds a sum with more than 6 fractional digits exactly in every write that reads it, and the MERGE folds") {
      val sum   = "COALESCE(v.openivm_sum_a + d.openivm_sum_a, v.openivm_sum_a, d.openivm_sum_a)"
      val count = "COALESCE(v.openivm_count_a + d.openivm_count_a, v.openivm_count_a, d.openivm_count_a)"
      val upsert =
        "WITH refresh_cte AS (select grp, sum(openivm_multiplicity * a) as a, sum(openivm_multiplicity * " +
          "openivm_sum_a) as openivm_sum_a, sum(openivm_multiplicity * openivm_count_a) as openivm_count_a, " +
          "sum(openivm_multiplicity * cnt) as cnt from delta.`/vd` group by grp) MERGE INTO `mv__ivm_data` v USING " +
          s"refresh_cte d ON v.grp <=> d.grp WHEN MATCHED THEN UPDATE SET a = CAST($sum AS DOUBLE) / NULLIF($count, " +
          s"0), openivm_sum_a = $sum, openivm_count_a = $count, cnt = COALESCE(v.cnt + d.cnt, v.cnt, d.cnt) WHEN NOT " +
          "MATCHED THEN INSERT (grp, a, openivm_sum_a, openivm_count_a, cnt) VALUES (d.grp, d.a, d.openivm_sum_a, " +
          "d.openivm_count_a, d.cnt)"
      def columns(scale: Int, average: DataType = DoubleType) = schema(
        "grp"             -> StringType,
        "a"               -> average,
        "openivm_sum_a"   -> DecimalType(38, scale),
        "openivm_count_a" -> LongType,
        "cnt"             -> LongType
      )
      val guarded = DecimalSumOverflow.guard(parser, Seq(ctas, upsert, remove), target, "/mv", columns(18)).get
      val merge   = guarded.statements(1)
      val wide    = "DECIMAL(38,18)"
      val zero    = s"CAST(0 AS $wide)"
      val digit   = "CAST('0.00000000000000001' AS DECIMAL(17,17))"
      val scale   = s"$marker openivm_sum_a overflowed its type or could not keep its scale')"
      val added = "COALESCE(try_cast((v.openivm_sum_a) AS DECIMAL(37,18)) + try_cast((d.openivm_sum_a) AS " +
        s"DECIMAL(37,18)), CASE WHEN (d.openivm_sum_a) = $zero THEN CAST((v.openivm_sum_a) AS $wide) WHEN " +
        s"(v.openivm_sum_a) = $zero THEN CAST((d.openivm_sum_a) AS $wide) WHEN ((v.openivm_sum_a) % $digit + " +
        s"(d.openivm_sum_a) % $digit) % $digit = $zero THEN try_cast(CAST((v.openivm_sum_a) AS $wide) + " +
        s"CAST((d.openivm_sum_a) AS $wide) AS $wide) END, CASE WHEN (v.openivm_sum_a) IS NOT NULL AND " +
        s"(d.openivm_sum_a) IS NOT NULL THEN $scale END)"
      val stored = s"COALESCE($added, v.openivm_sum_a, d.openivm_sum_a)"
      merge should include(
        s"SET a = CAST($stored AS DOUBLE) / NULLIF($count, 0), openivm_sum_a = CASE WHEN (`v`.`openivm_sum_a` IS " +
          s"NULL AND COALESCE(`v`.`openivm_count_a`, 0) <> 0) THEN $scale ELSE CAST(($stored) AS $wide) END, " +
          s"openivm_count_a = $count"
      )
      merge should include(
        "(CASE WHEN count_if((CASE WHEN openivm_multiplicity = 1 THEN `openivm_sum_a` ELSE COALESCE(CASE WHEN " +
          "openivm_multiplicity = -1 THEN CAST(0 AS DECIMAL(1,1)) - try_cast(`openivm_sum_a` AS DECIMAL(37,18)) END, " +
          "CASE WHEN openivm_multiplicity BETWEEN -99 AND 99 THEN try_cast(`openivm_sum_a` AS DECIMAL(35,18)) * " +
          "try_cast(openivm_multiplicity AS DECIMAL(2,0)) END, "
      )
      merge should not include "v.openivm_sum_a + d.openivm_sum_a"
      merge should not include "sum(openivm_multiplicity * `openivm_sum_a`)"
      EmptyGroupDelete.fold(parser, guarded.statements, target, None).map(_.index) shouldBe Some(1)
      // Spark keeps 6 fractional digits, all a sum of DECIMAL(38,6) has.
      DecimalSumOverflow
        .guard(parser, Seq(ctas, upsert, remove), target, "/mv", columns(6))
        .get
        .statements(1) should include(s"SET a = CAST($sum AS DOUBLE) / NULLIF($count, 0), openivm_sum_a = CASE WHEN")
      // A DECIMAL AVG beside its sum and count divides the sum; the program never adds to it.
      val average =
        DecimalSumOverflow.guard(parser, Seq(ctas, upsert, remove), target, "/mv", columns(18, DecimalType(38, 22))).get
      average.sums.map(_.column) shouldBe Seq("openivm_sum_a")
      average.statements(1) should include("sum(openivm_multiplicity * a) as a")
    }

    it("adds each sum's batch exactly in a column a MERGE source derives, and leaves arithmetic between sums") {
      def stored(n: Int): String = {
        val (sum, count) = (s"openivm_aggregate_input_$n", s"openivm_nonnull_sum_count_$n")
        s"CASE WHEN COALESCE(v.$count + d.$count, v.$count, d.$count) = 0 THEN NULL ELSE " +
          s"COALESCE(v.$sum + d.$sum, v.$sum, d.$sum) END"
      }
      val batch = Seq(
        "n",
        "openivm_aggregate_input_1",
        "openivm_aggregate_input_2",
        "openivm_nonnull_sum_count_1",
        "openivm_nonnull_sum_count_2"
      ).map(c => s"sum(openivm_multiplicity * $c) as $c")
      val upsert = s"WITH refresh_cte AS (select grp, ${batch.mkString(", ")} from delta.`/vd` group by grp) " +
        "MERGE INTO `mv__ivm_data` v USING (SELECT d.*, CASE WHEN COALESCE(v.n + d.n, v.n, d.n) > 0 THEN " +
        s"(${stored(1)}) + (${stored(2)}) ELSE NULL END AS s FROM refresh_cte d LEFT JOIN `mv__ivm_data` v ON " +
        "v.grp <=> d.grp) d ON v.grp <=> d.grp WHEN MATCHED THEN UPDATE SET n = COALESCE(v.n + d.n, v.n, d.n), " +
        s"s = d.s, openivm_aggregate_input_1 = ${stored(1)}, openivm_aggregate_input_2 = ${stored(2)} " +
        "WHEN NOT MATCHED THEN INSERT (grp, n, s, openivm_aggregate_input_1, openivm_aggregate_input_2) VALUES " +
        "(d.grp, d.n, d.s, d.openivm_aggregate_input_1, d.openivm_aggregate_input_2)"
      val columns = schema(
        "grp"                         -> StringType,
        "n"                           -> LongType,
        "s"                           -> DecimalType(38, 17),
        "openivm_aggregate_input_1"   -> DecimalType(38, 18),
        "openivm_aggregate_input_2"   -> DecimalType(38, 18),
        "openivm_nonnull_sum_count_1" -> LongType,
        "openivm_nonnull_sum_count_2" -> LongType
      )
      val guarded = DecimalSumOverflow.guard(parser, Seq(upsert), target, "/mv", columns).get
      guarded.sums.map(_.column) shouldBe Seq("openivm_aggregate_input_1", "openivm_aggregate_input_2")
      val merge = guarded.statements.head
      // Each sum adds its batch exactly; Spark adds the two sums, rounding as the definition's SUM(a) + SUM(b) does.
      Seq(1, 2).foreach { n =>
        merge should not include s"v.openivm_aggregate_input_$n + d.openivm_aggregate_input_$n"
        merge should include(s"try_cast((v.openivm_aggregate_input_$n) AS DECIMAL(37,18))")
      }
      merge should include("END) + (CASE WHEN")
      parser.parsePlan(merge)
    }

    it("reads each sum at its own type where a column subtracts one from another, as the query's SUM does") {
      def stored(n: Int): String = {
        val (sum, count) = (s"openivm_aggregate_input_$n", s"openivm_nonnull_sum_count_$n")
        s"CASE WHEN COALESCE(v.$count + d.$count, v.$count, d.$count) = 0 THEN NULL ELSE " +
          s"COALESCE(v.$sum + d.$sum, v.$sum, d.$sum) END"
      }
      def inserted(n: Int): String =
        s"CASE WHEN d.openivm_nonnull_sum_count_$n = 0 THEN NULL ELSE d.openivm_aggregate_input_$n END"
      val batch = Seq(
        "n",
        "openivm_aggregate_input_1",
        "openivm_aggregate_input_2",
        "openivm_nonnull_sum_count_1",
        "openivm_nonnull_sum_count_2"
      ).map(c => s"sum(openivm_multiplicity * $c) as $c")
      val upsert = s"WITH refresh_cte AS (select grp, ${batch.mkString(", ")} from delta.`/vd` group by grp) " +
        "MERGE INTO `mv__ivm_data` v USING refresh_cte d ON v.grp <=> d.grp WHEN MATCHED THEN UPDATE SET " +
        s"u = (${stored(1)}) - (${stored(2)}), n = COALESCE(v.n + d.n, v.n, d.n), " +
        s"openivm_aggregate_input_1 = ${stored(1)}, openivm_aggregate_input_2 = ${stored(2)} " +
        "WHEN NOT MATCHED THEN INSERT (grp, n, u, openivm_aggregate_input_1, openivm_aggregate_input_2) VALUES " +
        s"(d.grp, d.n, (${inserted(1)}) - (${inserted(2)}), d.openivm_aggregate_input_1, d.openivm_aggregate_input_2)"
      val columns = schema(
        "grp"                         -> StringType,
        "n"                           -> LongType,
        "u"                           -> DecimalType(31, 10),
        "openivm_aggregate_input_1"   -> DecimalType(30, 10),
        "openivm_aggregate_input_2"   -> DecimalType(30, 10),
        "openivm_nonnull_sum_count_1" -> LongType,
        "openivm_nonnull_sum_count_2" -> LongType
      )
      val merge = DecimalSumOverflow.guard(parser, Seq(upsert), target, "/mv", columns).get.statements.head
      // Beside a DECIMAL(38,10) batch sum, DECIMAL(30,10) sums would subtract in DECIMAL(38,9).
      Seq(1, 2).foreach { n =>
        merge should include(s"CAST(d.openivm_aggregate_input_$n AS DECIMAL(30,10))")
        merge should include(s"try_cast((CAST(v.openivm_aggregate_input_$n AS DECIMAL(30,10))) AS DECIMAL(37,10))")
        // Each sum's own assignment adds its batch exactly, as written.
        merge should include(s"try_cast((v.openivm_aggregate_input_$n) AS DECIMAL(37,10))")
      }
      parser.parsePlan(merge)
    }

    it("adds a scalar sum through a zero of its own type, and fails a DECIMAL(38,38) addition it cannot check") {
      val update = "UPDATE `mv_s__ivm_data` SET s = COALESCE(s, 0) + " +
        "COALESCE((SELECT SUM(openivm_multiplicity * s) FROM delta.`/vd`), 0)"
      def guarded(scale: Int) = DecimalSumOverflow
        .guard(parser, Seq(update), TableIdentifier("mv_s__ivm_data"), "/mv_s", schema("s" -> DecimalType(38, scale)))
        .get
        .statements
        .head
      // Spark 4 widens a DECIMAL beside an INT 0 to DECIMAL(38,28): each zero the sum meets takes its scale.
      guarded(34) should include("try_cast((COALESCE(s, CAST(0 AS DECIMAL(38,34)))) AS DECIMAL(37,34))")
      guarded(34) should include("FROM delta.`/vd`), CAST(0 AS DECIMAL(38,34)))) AS DECIMAL(37,34))")
      Seq(34, 38).foreach(scale => guarded(scale) should not include ") = 0 THEN")
      // Spark adds two values of scale 38, and their last digits, in DECIMAL(38,37): only adding 0 is exact.
      guarded(38) should include("WHEN (COALESCE(s, CAST(0 AS DECIMAL(38,38)))) = CAST(0 AS DECIMAL(38,38)) THEN")
      guarded(38) should not include "DECIMAL(37,37)"
    }
  }
}
