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
