package org.openivm.spark.commands

import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

class WindowResultDiffProgramSpec extends AnyFunSpec with Matchers {
  private val query =
    "WITH t0_scan (d, k) AS (SELECT d, k FROM `default`.`c` WHERE note = ')'), " +
      "t1 (d, k, w) AS (SELECT d, k, row_number() OVER (PARTITION BY d, k ORDER BY d) FROM t0_scan) " +
      "SELECT d, k FROM t1 WHERE ((w) = (CAST(1 AS BIGINT)))"
  private val target   = "`v__ivm_data`"
  private val previous = "delta.`file:/w/_ivm/views/v__ivm_data` VERSION AS OF 3"
  private val exists =
    "EXISTS (SELECT 1 FROM openivm_affected_v openivm_aff WHERE openivm_aff.d  <=>  openivm_target.d " +
      "AND openivm_aff.k  <=>  openivm_target.k)"

  private val program = Seq(
    s"CREATE OR REPLACE TEMPORARY VIEW openivm_affected_v AS WITH openivm_window_current AS ($query), " +
      s"openivm_window_previous AS (SELECT * FROM $previous openivm_old_rows) SELECT DISTINCT d, k FROM " +
      "((SELECT * FROM openivm_window_current EXCEPT ALL SELECT * FROM openivm_window_previous) UNION ALL " +
      "(SELECT * FROM openivm_window_previous EXCEPT ALL SELECT * FROM openivm_window_current)) openivm_changed_rows",
    s"CREATE OR REPLACE TEMPORARY VIEW openivm_old_v AS SELECT * FROM $previous openivm_target WHERE $exists",
    s"CREATE OR REPLACE TEMPORARY VIEW openivm_new_v AS SELECT * FROM ($query) openivm_target WHERE $exists",
    s"MERGE INTO $target AS v USING openivm_affected_v AS d ON d.d  <=>  v.d AND d.k  <=>  v.k WHEN MATCHED THEN DELETE",
    s"INSERT INTO $target SELECT * FROM openivm_new_v",
    "CREATE OR REPLACE TABLE delta.`file:/w/_ivm/view_deltas/v/x` USING DELTA AS SELECT *, CAST(-1 AS INTEGER) AS " +
      "openivm_multiplicity FROM openivm_old_v UNION ALL SELECT *, CAST(1 AS INTEGER) AS openivm_multiplicity " +
      "FROM openivm_new_v",
    "DROP VIEW IF EXISTS `openivm_old_v`",
    "DROP VIEW IF EXISTS `openivm_new_v`",
    "DROP VIEW IF EXISTS `openivm_affected_v`"
  )

  describe("WindowResultDiffProgram.wholeTarget") {
    it("drops the key scope from a composite result-diff program") {
      WindowResultDiffProgram.wholeTarget(program, "v", target) shouldBe Some(
        Seq(
          s"CREATE OR REPLACE TEMPORARY VIEW openivm_old_v AS\nSELECT * FROM $previous openivm_target",
          s"CREATE OR REPLACE TEMPORARY VIEW openivm_new_v AS\nSELECT * FROM ($query) openivm_target",
          s"DELETE FROM $target"
        ) ++ program.drop(4)
      )
    }

    it("keeps any other program") {
      def rejects(statements: Seq[String]): Unit =
        WindowResultDiffProgram.wholeTarget(statements, "v", target) shouldBe None
      // A lineage-scoped key view, not a result diff.
      rejects(program.updated(0, "CREATE OR REPLACE TEMPORARY VIEW openivm_affected_v AS SELECT DISTINCT k FROM d"))
      // Another statement reads the key view.
      rejects(program :+ "INSERT INTO log SELECT * FROM openivm_affected_v")
      // The new snapshot carries a predicate besides the key scope.
      rejects(program.updated(2, program(2).replace(s"WHERE $exists", s"WHERE $exists AND openivm_target.k > 0")))
      // The delete targets another table or is not a whole-match delete.
      rejects(program.updated(3, program(3).replace(target, "`other`")))
      rejects(program.updated(3, program(3).replace("THEN DELETE", "THEN UPDATE SET k = d.k")))
      // A second scoped program.
      rejects(program ++ program.take(1))
      // Another view's program.
      WindowResultDiffProgram.wholeTarget(program, "w", target) shouldBe None
    }
  }

  describe("WindowResultDiffProgram.affectedSnapshot") {
    it("recognizes the single-key IN and NULL probes only when both snapshots use the same key and stage") {
      val membership =
        "(openivm_target.k IN (SELECT openivm_aff.k FROM openivm_affected_v openivm_aff) OR " +
          "(openivm_target.k IS NULL AND EXISTS (SELECT 1 FROM openivm_affected_v openivm_aff WHERE openivm_aff.k IS NULL)))"
      val single = program.map(
        _.replace(exists, membership)
          .replace("DISTINCT d, k", "DISTINCT k")
          .replace("d.d  <=>  v.d AND ", "")
      )
      def recognized(sql: Seq[String]) = WindowResultDiffProgram.affectedSnapshot(sql, "v", target).nonEmpty
      recognized(single) shouldBe true
      for (index <- Seq(1, 2)) {
        val sql = single(index)
        recognized(single.updated(index, sql.replace("openivm_affected_v", "openivm_affected_v2"))) shouldBe false
        recognized(single.updated(index, sql.replace("openivm_aff.k IS NULL", "openivm_aff.d IS NULL"))) shouldBe false
        recognized(single.updated(index, sql.replace(".k", ".d"))) shouldBe false
        recognized(single.updated(index, sql + " AND openivm_target.k > 0")) shouldBe false
      }
    }

    it("reuses a result-diff key stage for both writes") {
      val (index, snapshot) = WindowResultDiffProgram.affectedSnapshot(program, "v", target).get
      index shouldBe 0
      snapshot.name shouldBe "openivm_affected_v"
      program(index) shouldBe s"CREATE OR REPLACE TEMPORARY VIEW ${snapshot.name} AS ${snapshot.body}"
      WindowResultDiffProgram.affectedSnapshot(
        program.updated(0, "CREATE OR REPLACE TEMPORARY VIEW openivm_affected_v AS SELECT DISTINCT k FROM d"),
        "v",
        target
      ) shouldBe None
    }
  }

  describe("WindowResultDiffProgram.shareCurrent") {
    val snapshot = "delta.`file:/w/current`"

    it("reuses the current query in the diff and the scoped replacement") {
      val shared = WindowResultDiffProgram.shareCurrent(program, "v", target, snapshot).get
      shared.query shouldBe query
      shared.affected shouldBe 0
      shared.replacement shouldBe 2
      shared.affectedSql should include(s"openivm_window_current AS (SELECT * FROM $snapshot)")
      shared.replacementSql shouldBe program(2).replace(s"($query)", snapshot)
      shared.previousQuery shouldBe Some(s"SELECT * FROM $previous openivm_target" -> Seq("d", "k"))
    }

    it("keeps the diff's value identity projection and rejects a different query") {
      val current =
        s"SELECT *, CASE WHEN d = 0 THEN concat(d, '') LIKE '-%' ELSE FALSE END FROM ($query) openivm_current_rows"
      val augmented = program.updated(0, program(0).replace(s"AS ($query)", s"AS ($current)"))
      val shared    = WindowResultDiffProgram.shareCurrent(augmented, "v", target, snapshot).get
      shared.affectedSql should include(current.replace(s"($query)", snapshot))
      val changed =
        augmented.updated(0, augmented(0).replace(s"$previous openivm_old_rows", "`other` openivm_old_rows"))
      WindowResultDiffProgram.shareCurrent(changed, "v", target, snapshot).get.previousQuery shouldBe None
      WindowResultDiffProgram.shareCurrent(
        program.updated(2, program(2).replace("note = ')'", "note = '('")),
        "v",
        target,
        snapshot
      ) shouldBe None
    }
  }

  describe("WindowResultDiffProgram.compositeKeys") {
    it("recognizes the shared key tuple in both snapshots and the delete") {
      WindowResultDiffProgram.compositeKeys(program, "v", target) shouldBe
        Some(WindowResultDiffProgram.CompositeKeys(0, 3, "openivm_affected_v", Seq("d", "k")))
    }

    it("rejects mismatched key predicates and nonstandard inserts") {
      def rejects(statements: Seq[String]): Unit =
        WindowResultDiffProgram.compositeKeys(statements, "v", target) shouldBe None

      rejects(program.updated(1, program(1).replace(" AND openivm_aff.k  <=>  openivm_target.k", "")))
      rejects(program.updated(2, program(2).replace("openivm_target.k", "openivm_target.d")))
      rejects(program.updated(3, program(3).replace(" AND d.k  <=>  v.k", "")))
      rejects(program.updated(4, program(4) + " WHERE k IS NOT NULL"))
    }
  }
}
