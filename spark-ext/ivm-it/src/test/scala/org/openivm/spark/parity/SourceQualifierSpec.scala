package org.openivm.spark.parity

import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, InterceptMode, IvmParityMode, IvmParitySpecBase}

/** A grouped view whose IN filter feeds a join recomputes its affected groups from its own definition text. A refresh
  * reads each source of that text through a relation of another name, which must keep the name the text qualifies the
  * source's columns by (#409). CREATE and every refresh read a VERSION AS OF source at its verified Delta path, which
  * keeps the name the same way (#421).
  */
abstract class SourceQualifierScenarios extends IvmParitySpecBase("source-qualifier") {
  self: IvmParityMode =>
  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")
  override protected def compiledProgramOnly: Boolean        = true

  private val hash = "0123456789abcdef0123456789abcdef"

  private def version(table: String): Long =
    sql(s"DESCRIBE HISTORY $table").selectExpr("max(version)").head().getLong(0)

  /** Creates `query` under AUTO and INCREMENTAL STRICT, and refreshes both after each change: incrementally, or with
    * nothing to apply after a change to the `pinned` table, and equal to the query.
    */
  private def maintains(prefix: String, query: String, changes: Seq[String], pinned: Option[String] = None): Unit = {
    val views = Seq("AUTO", "INCREMENTAL STRICT").map { policy =>
      val view = s"${prefix}_${policy.split(' ').last.toLowerCase}"
      sql(
        s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash') " +
          s"REFRESH POLICY $policy AS $query"
      )
      view
    }
    changes.foreach { change =>
      sql(change)
      val outcome = if (pinned.exists(change.contains)) "no_pending_deltas" else "incremental_executed"
      views.foreach { view =>
        IvmParitySpecBase.keepCompiledProgram(spark, view)
        val refresh = sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()
        withClue(s"$view after $change: ")(refresh.getAs[String]("outcome") shouldBe outcome)
        assertMvCorrect(view, query)
      }
    }
  }

  private def groupedInFilter(form: String, pinned: Boolean = false)(
      query: (String, String, String) => String
  ): Unit = {
    val prefix                   = s"sq_${modeLabel}_$form"
    val (facts, allowed, labels) = (s"${prefix}_facts", s"${prefix}_allowed", s"${prefix}_labels")
    sql(s"CREATE TABLE $facts (k INT, sid STRING) USING DELTA")
    sql(s"CREATE TABLE $allowed (k INT) USING DELTA")
    sql(s"CREATE TABLE $labels (t INT, label STRING) USING DELTA")
    sql(s"INSERT INTO $facts VALUES (1, 's1'), (2, 's2'), (3, 's3'), (5, 's1')")
    sql(s"INSERT INTO $allowed VALUES (1), (2), (5)")
    sql(s"INSERT INTO $labels VALUES (1, 'one'), (2, 'two')")
    maintains(
      prefix,
      query(facts, allowed, labels),
      Seq(
        s"INSERT INTO $facts VALUES (4, 's4')",
        s"INSERT INTO $allowed VALUES (4)",
        s"INSERT INTO $labels VALUES (3, 'three')",
        s"UPDATE $labels SET label = 'uno' WHERE t = 1",
        s"DELETE FROM $allowed WHERE k = 5",
        s"UPDATE $facts SET sid = 's2' WHERE k = 1",
        s"DELETE FROM $labels WHERE t = 2"
      ),
      Some(labels).filter(_ => pinned)
    )
  }

  it("refreshes a grouped IN filter whose columns are unqualified") {
    groupedInFilter("bare") { (facts, allowed, labels) =>
      s"SELECT sid, n, label FROM (SELECT sid, COUNT(*) AS n FROM $facts WHERE k IN (SELECT k FROM $allowed) " +
        s"GROUP BY sid) g LEFT JOIN $labels ON n = t"
    }
  }

  it("refreshes a grouped IN filter whose columns are qualified by their own table names") {
    groupedInFilter("self") { (facts, allowed, labels) =>
      s"SELECT g.sid, g.n, $labels.label FROM (SELECT $facts.sid, COUNT(*) AS n FROM $facts WHERE $facts.k IN " +
        s"(SELECT $allowed.k FROM $allowed) GROUP BY $facts.sid) g LEFT JOIN $labels ON g.n = $labels.t"
    }
  }

  it("refreshes a grouped IN filter whose columns are qualified by aliases") {
    groupedInFilter("alias") { (facts, allowed, labels) =>
      s"SELECT g.sid, g.n, y.label FROM (SELECT x.sid, COUNT(*) AS n FROM $facts x WHERE x.k IN " +
        s"(SELECT z.k FROM $allowed z) GROUP BY x.sid) g LEFT JOIN $labels y ON g.n = y.t"
    }
  }

  it("creates and refreshes a grouped IN filter joined to a pinned table qualified by its own name") {
    groupedInFilter("pinned", pinned = true) { (facts, allowed, labels) =>
      s"SELECT g.sid, g.n, $labels.label FROM (SELECT $facts.sid, COUNT(*) AS n FROM $facts WHERE $facts.k IN " +
        s"(SELECT $allowed.k FROM $allowed) GROUP BY $facts.sid) g LEFT JOIN $labels VERSION AS OF " +
        s"${version(labels)} ON g.n = $labels.t"
    }
  }

  it("refreshes a LEFT JOIN and an IN filter over pinned tables qualified by their own names") {
    Seq[(String, (String, String, Long) => String)](
      "pinjoin" -> ((facts, labels, v) =>
        s"SELECT $facts.sid, $facts.k, $labels.label FROM $facts LEFT JOIN $labels VERSION AS OF $v " +
          s"ON $facts.k = $labels.t"
      ),
      "pinin" -> ((facts, labels, v) =>
        s"SELECT $facts.sid, $facts.k FROM $facts WHERE $facts.k IN (SELECT $labels.t FROM $labels VERSION AS OF $v)"
      )
    ).foreach { case (form, query) =>
      val prefix          = s"sq_${modeLabel}_$form"
      val (facts, labels) = (s"${prefix}_facts", s"${prefix}_labels")
      sql(s"CREATE TABLE $facts (k INT, sid STRING) USING DELTA")
      sql(s"CREATE TABLE $labels (t INT, label STRING) USING DELTA")
      sql(s"INSERT INTO $facts VALUES (1, 's1'), (2, 's2'), (3, 's3')")
      sql(s"INSERT INTO $labels VALUES (1, 'one'), (2, 'two')")
      maintains(
        prefix,
        query(facts, labels, version(labels)),
        Seq(
          s"INSERT INTO $facts VALUES (4, 's4')",
          s"INSERT INTO $labels VALUES (3, 'three'), (4, 'four')",
          s"UPDATE $facts SET k = 2 WHERE k = 1",
          s"DELETE FROM $labels WHERE t = 2",
          s"DELETE FROM $facts WHERE k = 3"
        ),
        Some(labels)
      )
    }
  }

  it("refreshes a LEFT JOIN whose lookup is qualified by its own table name") {
    val prefix          = s"sq_${modeLabel}_lookup"
    val (facts, labels) = (s"${prefix}_facts", s"${prefix}_labels")
    sql(s"CREATE TABLE $facts (k INT, sid STRING) USING DELTA")
    sql(s"CREATE TABLE $labels (t INT, label STRING) USING DELTA")
    sql(s"INSERT INTO $facts VALUES (1, 's1'), (2, 's2'), (3, 's3')")
    sql(s"INSERT INTO $labels VALUES (1, 'one'), (2, 'two')")
    maintains(
      prefix,
      s"SELECT $facts.sid, $facts.k, $labels.label FROM $facts LEFT JOIN $labels ON $facts.k = $labels.t",
      Seq(
        s"INSERT INTO $facts VALUES (4, 's4')",
        s"INSERT INTO $labels VALUES (3, 'three')",
        s"UPDATE $labels SET label = 'uno' WHERE t = 1",
        s"DELETE FROM $labels WHERE t = 2",
        s"UPDATE $facts SET k = 2 WHERE k = 1"
      )
    )
  }
}

class SourceQualifierSpec    extends SourceQualifierScenarios with InterceptMode
class SourceQualifierCdfSpec extends SourceQualifierScenarios with CdfMode
