package org.openivm.spark.common

import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.parser.CatalystSqlParser
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

class EmptyGroupDeleteSpec extends AnyFunSpec with Matchers {

  private val merge =
    "WITH refresh_cte AS (select grp, sum(openivm_multiplicity * cnt) as cnt from delta.`/vd` group by grp) " +
      "MERGE INTO `mv__ivm_data` v USING refresh_cte d ON v.grp IS NOT DISTINCT FROM d.grp " +
      "WHEN MATCHED THEN UPDATE SET cnt = COALESCE(v.cnt + d.cnt, v.cnt, d.cnt) " +
      "WHEN NOT MATCHED THEN INSERT (grp, cnt) VALUES (d.grp, d.cnt)"
  private val ctas   = "CREATE OR REPLACE TABLE delta.`/vd` USING DELTA AS SELECT grp, cnt FROM `mv__ivm_data`"
  private val delete = "delete from `mv__ivm_data` where COALESCE(openivm_count_1, 0) = 0 and COALESCE(cnt, 0) = 0"

  describe("fold") {
    val remove = "delete from `mv__ivm_data` where COALESCE(cnt, 0) = 0"
    def fold(cleanup: Option[String], program: String*) =
      EmptyGroupDelete.fold(CatalystSqlParser, program.toList, TableIdentifier("mv__ivm_data", Some("db")), cleanup)

    it("deletes a group in the MERGE when the cleanup holds for its updated or inserted values") {
      val folded = fold(None, ctas, merge, "DROP VIEW IF EXISTS openivm_delta_src", remove).get
      (folded.index, folded.deletes, folded.keys) shouldBe ((1, Seq(3), Seq("grp")))
      folded.merge should include(
        "WHEN MATCHED AND (COALESCE((COALESCE(v.cnt + d.cnt, v.cnt, d.cnt)), 0) = 0) THEN DELETE " +
          "WHEN MATCHED THEN UPDATE"
      )
      folded.merge should include("WHEN NOT MATCHED AND NOT COALESCE((COALESCE((d.cnt), 0) = 0), FALSE) THEN INSERT")
      folded.stale should endWith("WHEN NOT MATCHED BY SOURCE AND (COALESCE(`v`.`cnt`, 0) = 0) THEN DELETE")
      folded.staleRows shouldBe "SELECT 1 FROM `mv__ivm_data` WHERE COALESCE(cnt, 0) = 0 LIMIT 1"
      folded.nullGroup should startWith("WITH refresh_cte AS (")
      folded.nullGroup should endWith("SELECT 1 FROM refresh_cte `d` WHERE `d`.`grp` IS NULL LIMIT 1")
      folded.unmatchedGroup should endWith(
        "SELECT 1 FROM refresh_cte `d` WHERE `d`.`grp` IS NULL AND COALESCE((COALESCE((d.cnt), 0) = 0), FALSE) AND " +
          "NOT EXISTS (SELECT 1 FROM `mv__ivm_data` `v` WHERE `v`.`grp` IS NULL) LIMIT 1"
      )
      folded.unmatchedRow should endWith(
        "SELECT 1 FROM `mv__ivm_data` `v` WHERE `v`.`grp` IS NULL AND NOT COALESCE((COALESCE(`v`.`cnt`, 0) = 0), " +
          "FALSE) AND NOT EXISTS (SELECT 1 FROM refresh_cte `d` WHERE `d`.`grp` IS NULL) LIMIT 1"
      )
      Seq(folded.unmatchedGroup, folded.unmatchedRow).foreach(CatalystSqlParser.parsePlan)
    }

    it("folds the cleanup after the program through backquoted names and derived values") {
      val derived = merge
        .replace("SET cnt = ", "SET avg = CAST(v.`s` + d.`s` AS DOUBLE) / NULLIF(v.cnt + d.cnt, 0), `cnt` = ")
        .replace("(grp, cnt) VALUES (d.grp, d.cnt)", "(grp, avg, `cnt`) VALUES (d.grp, d.`s` / d.cnt, d.`cnt`)")
      fold(Some("cnt"), ctas, derived).map(_.deletes) shouldBe Some(Nil)
      fold(Some("cnt"), ctas, derived, remove.replace("(cnt", "(`cnt`")).get.merge should include(
        "WHEN MATCHED AND ((COALESCE((COALESCE(v.cnt + d.cnt, v.cnt, d.cnt)), 0) = 0) OR " +
          "((COALESCE(v.cnt + d.cnt, v.cnt, d.cnt)) = 0)) THEN DELETE"
      )
    }

    it("keeps the statements when the cleanup cannot run right after the MERGE or the MERGE is not a plain upsert") {
      fold(Some("cnt"), ctas, merge, "INSERT INTO delta.`/out` SELECT * FROM `mv__ivm_data`") shouldBe None
      fold(None, ctas, merge, "UPDATE `mv__ivm_data` SET cnt = 1", remove) shouldBe None
      fold(None, ctas, merge, remove, merge) shouldBe None
      fold(None, ctas, merge.replace("WHEN MATCHED THEN", "WHEN MATCHED AND d.cnt > 0 THEN"), remove) shouldBe None
      fold(None, ctas, merge.replace("IS NOT DISTINCT FROM", "="), remove) shouldBe None
      fold(None, ctas, merge, remove.replace("`mv__ivm_data`", "`other`.`mv__ivm_data`")) shouldBe None
      fold(None, ctas, merge, remove.replace("COALESCE(cnt, 0) = 0", "cnt IN (SELECT 0)")) shouldBe None
      // The MERGE does not insert the count the cleanup also reads.
      fold(None, ctas, merge, delete) shouldBe None
    }

    val floating =
      "WITH refresh_cte AS (select grp, sum(openivm_multiplicity * s) as s, sum(openivm_multiplicity * cnt) as cnt " +
        "from delta.`/vd` group by grp) MERGE INTO `mv__ivm_data` v USING refresh_cte d ON v.grp <=> d.grp " +
        "WHEN MATCHED THEN UPDATE SET s = COALESCE(v.s + d.s, v.s, d.s), cnt = COALESCE(v.cnt + d.cnt, v.cnt, d.cnt) " +
        "WHEN NOT MATCHED THEN INSERT (grp, s, cnt) VALUES (d.grp, d.s, d.cnt)"
    val view = "openivm_repair_rows_0123456789abcdef"
    val repair = Seq(
      s"CREATE OR REPLACE TEMP VIEW $view AS WITH openivm_repair_scope AS (SELECT openivm_bad.`grp` FROM " +
        "`mv__ivm_data` openivm_bad WHERE true AND EXISTS (SELECT 1 FROM delta.`/vd` openivm_changed WHERE " +
        "openivm_bad.`grp` <=> openivm_changed.`grp`)) SELECT openivm_fresh.* FROM (WITH t0_scan (grp, x) AS " +
        "(SELECT `grp`, `x` FROM `default`.`src` WHERE (EXISTS (SELECT 1 FROM openivm_repair_scope))) SELECT grp " +
        "AS `grp`, sum(x) AS `s`, count(*) AS `cnt` FROM t0_scan GROUP BY grp) openivm_fresh WHERE EXISTS " +
        "(SELECT 1 FROM openivm_repair_scope openivm_bad WHERE true AND openivm_fresh.`grp` <=> openivm_bad.`grp`)",
      s"MERGE INTO `mv__ivm_data` openivm_target USING $view openivm_repaired ON openivm_target.`grp` <=> " +
        "openivm_repaired.`grp` WHEN MATCHED THEN UPDATE SET `s` = openivm_repaired.`s`, `cnt` = openivm_repaired.`cnt`",
      s"DROP VIEW IF EXISTS $view"
    )
    def repaired(edits: (Int, String, String)*) = {
      val edited = edits.foldLeft(Seq(ctas, floating) ++ repair :+ remove) { case (program, (at, from, to)) =>
        program.updated(at, program(at).replace(from, to))
      }
      fold(None, edited: _*)
    }

    it("replaces a floating-point repair and the cleanup with one MERGE of the recomputed groups") {
      val folded = repaired().getOrElse(fail("the repair was not folded"))
      (folded.index, folded.deletes, folded.keys) shouldBe ((1, Seq(5), Seq("grp")))
      folded.repair.map(r => (r.statements, r.keys)) shouldBe Some((Seq(2, 3, 4), Seq("grp")))
      val rows = folded.repair.get.rows
      rows should startWith(
        "WITH openivm_repair_scope AS (SELECT DISTINCT openivm_changed.`grp` AS `grp` FROM `delta`.`/vd` " +
          "openivm_changed) SELECT openivm_fresh.* FROM (WITH t0_scan"
      )
      folded.merge shouldBe Seq(
        "MERGE INTO `mv__ivm_data` `v` USING (",
        "SELECT a.`grp`, n.`s` AS `s`, n.`cnt` AS `cnt`, n.__openivm_aggregate_present",
        "FROM (SELECT DISTINCT openivm_changed.`grp` AS `grp` FROM `delta`.`/vd` openivm_changed) a",
        s"LEFT JOIN (SELECT r.*, TRUE AS __openivm_aggregate_present FROM ($rows) r) n",
        "ON a.`grp` <=> n.`grp`",
        ") `d` ON `v`.`grp` <=> `d`.`grp`",
        "WHEN MATCHED AND (`d`.__openivm_aggregate_present IS NULL OR COALESCE((COALESCE(`d`.`cnt`, 0) = 0), FALSE)) " +
          "THEN DELETE",
        "WHEN MATCHED THEN UPDATE SET `s` = `d`.`s`, `cnt` = `d`.`cnt`",
        "WHEN NOT MATCHED AND `d`.__openivm_aggregate_present IS NOT NULL AND NOT COALESCE((COALESCE(`d`.`cnt`, 0) " +
          "= 0), FALSE) THEN",
        "  INSERT (`grp`, `s`, `cnt`) VALUES (`d`.`grp`, `d`.`s`, `d`.`cnt`)"
      ).mkString("\n")
      folded.stale shouldBe s"${folded.merge}\nWHEN NOT MATCHED BY SOURCE AND (COALESCE(`v`.`cnt`, 0) = 0) THEN DELETE"
      folded.nullGroup shouldBe
        "SELECT 1 FROM `delta`.`/vd` openivm_changed WHERE openivm_changed.`grp` IS NULL LIMIT 1"
      folded.unmatchedGroup shouldBe Seq(
        "SELECT 1 FROM (",
        "SELECT a.`grp`, n.`s` AS `s`, n.`cnt` AS `cnt`, n.__openivm_aggregate_present",
        "FROM (SELECT DISTINCT openivm_changed.`grp` AS `grp` FROM `delta`.`/vd` openivm_changed) a",
        s"LEFT JOIN (SELECT r.*, TRUE AS __openivm_aggregate_present FROM ($rows) r) n",
        "ON a.`grp` <=> n.`grp`",
        ") `d` WHERE `d`.`grp` IS NULL AND (`d`.__openivm_aggregate_present IS NULL OR " +
          "COALESCE((COALESCE(`d`.`cnt`, 0) = 0), FALSE)) AND NOT EXISTS (SELECT 1 FROM `mv__ivm_data` `v` WHERE " +
          "`v`.`grp` IS NULL) LIMIT 1"
      ).mkString("\n")
      folded.unmatchedRow shouldBe
        "SELECT 1 FROM `mv__ivm_data` `v` WHERE `v`.`grp` IS NULL AND NOT COALESCE((COALESCE(`v`.`cnt`, 0) = 0), " +
        "FALSE) AND NOT EXISTS (SELECT 1 FROM `delta`.`/vd` openivm_changed WHERE openivm_changed.`grp` IS NULL) LIMIT 1"
      Seq(folded.unmatchedGroup, folded.unmatchedRow).foreach(CatalystSqlParser.parsePlan)
    }

    it("folds the repair of an insert-only batch, whose program has no cleanup") {
      val folded = fold(None, Seq(ctas, floating) ++ repair: _*).getOrElse(fail("the repair was not folded"))
      (folded.deletes, folded.repair.map(_.statements)) shouldBe ((Nil, Some(Seq(2, 3, 4))))
      folded.merge should include("WHEN MATCHED AND (`d`.__openivm_aggregate_present IS NULL) THEN DELETE")
      folded.merge should include("WHEN NOT MATCHED AND `d`.__openivm_aggregate_present IS NOT NULL THEN")
      folded.stale shouldBe folded.merge
      folded.staleRows shouldBe "SELECT 1 FROM `mv__ivm_data` WHERE false LIMIT 1"
      folded.unmatchedRow shouldBe folded.staleRows
    }

    it("keeps a floating-point repair whose groups the MERGE does not write") {
      // The repair recomputes the groups of other changes, or of a scope it joins rather than tests.
      repaired((2, "FROM delta.`/vd` openivm_changed", "FROM delta.`/other` openivm_changed")) shouldBe None
      repaired((2, "GROUP BY grp)", "JOIN openivm_repair_scope ON true GROUP BY grp)")) shouldBe None
      // The repair leaves a column the MERGE writes, or the MERGE groups its changes by more than its keys.
      repaired((3, ", `cnt` = openivm_repaired.`cnt`", "")) shouldBe None
      repaired((1, "group by grp", "group by grp, s")) shouldBe None
    }
  }

  describe("programDeletesEmptyGroups") {
    it("accepts a trailing emptied-group delete over the count column") {
      EmptyGroupDelete.programDeletesEmptyGroups(Seq(ctas, merge, delete), "mv__ivm_data", "cnt") shouldBe true
      EmptyGroupDelete.programDeletesEmptyGroups(Seq(ctas, merge, delete), "MV__IVM_DATA", "`cnt`") shouldBe true
    }

    it("accepts a qualified target and a single conjunct") {
      val qualified = "DELETE FROM `default`.`mv__ivm_data` WHERE COALESCE(`openivm_count_star`, 0) = 0;"
      EmptyGroupDelete.programDeletesEmptyGroups(Seq(merge, qualified), "mv__ivm_data", "openivm_count_star") shouldBe
        true
    }

    it("rejects a delete that does not cover the count column") {
      EmptyGroupDelete.programDeletesEmptyGroups(Seq(merge, delete), "mv__ivm_data", "openivm_count_star") shouldBe
        false
    }

    it("rejects a program whose last target write is not the delete") {
      val laterInsert = "INSERT INTO `mv__ivm_data` SELECT * FROM openivm_new_mv"
      EmptyGroupDelete.programDeletesEmptyGroups(Seq(merge, delete, laterInsert), "mv__ivm_data", "cnt") shouldBe false
      EmptyGroupDelete.programDeletesEmptyGroups(Seq(delete, merge), "mv__ivm_data", "cnt") shouldBe false
    }

    it("rejects deletes with other predicates or another target") {
      val otherPredicate = "delete from `mv__ivm_data` where COALESCE(cnt, 0) = 0 or grp IS NULL"
      val notZero        = "delete from `mv__ivm_data` where COALESCE(cnt, 0) = 1"
      val otherTarget    = "delete from `other__ivm_data` where COALESCE(cnt, 0) = 0"
      Seq(otherPredicate, notZero).foreach { sql =>
        EmptyGroupDelete.programDeletesEmptyGroups(Seq(merge, sql), "mv__ivm_data", "cnt") shouldBe false
      }
      EmptyGroupDelete.programDeletesEmptyGroups(Seq(merge, otherTarget), "mv__ivm_data", "cnt") shouldBe false
    }

    it("rejects a program without a delete") {
      EmptyGroupDelete.programDeletesEmptyGroups(Seq(ctas, merge), "mv__ivm_data", "cnt") shouldBe false
      EmptyGroupDelete.programDeletesEmptyGroups(Seq.empty, "mv__ivm_data", "cnt") shouldBe false
    }
  }
}
