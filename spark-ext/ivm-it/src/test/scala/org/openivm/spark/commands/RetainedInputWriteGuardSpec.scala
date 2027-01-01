package org.openivm.spark.commands

import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.analyzer.RetainedInputWriteGuard
import org.openivm.spark.common.{
  DeltaSourceChanges,
  DeltaTableVersion,
  FeatureGate,
  MvCatalog,
  OpenIvmRetainedInputWriteException
}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class RetainedInputWriteGuardSpec extends IvmParitySpecBase("retained-input-write-guard") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.DeltaInputsSkipChangeCommitsDatabasesKey -> "riwg_landing",
    FeatureGate.StateSyncAsyncEnabledKey                 -> "false",
    FeatureGate.DeltaAutoCompactKey                      -> "false"
  )

  override def beforeAll(): Unit = {
    super.beforeAll()
    sql("CREATE DATABASE IF NOT EXISTS riwg_landing")
    ()
  }

  private def input(suffix: String, properties: String = ""): String = {
    val name = s"riwg_landing.riwg_$suffix"
    sql(s"CREATE TABLE $name (k INT, v INT) USING DELTA $properties")
    sql(s"INSERT INTO $name VALUES (1, 10), (2, 20)")
    sql(s"CREATE MATERIALIZED VIEW riwg_${suffix}_mv AS SELECT k, v FROM $name")
    name
  }

  private def location(name: String): String =
    DeltaTableVersion.requireSnapshot(spark, name).deltaLog.dataPath.toString

  private def version(name: String): Long = DeltaTableVersion.requireLatest(spark, name)

  private def overwrite(
      name: String,
      query: String = "SELECT 3 AS k, 30 AS v",
      replaceSchema: Boolean = false
  ): Unit = {
    val writer = spark.sql(query).write.format("delta").mode("overwrite")
    if (replaceSchema) writer.option("overwriteSchema", "true")
    writer.save(location(name))
  }

  private def guarded[A](body: => A): A =
    MvCommandHelper.withSessionConf(
      spark,
      Map(RetainedInputWriteGuard.EnabledSetting -> "true", RetainedInputWriteGuard.ApprovalSetting -> "")
    )(body)

  private def refused(name: String)(write: => Any): OpenIvmRetainedInputWriteException = {
    val before  = version(name)
    val failure = intercept[Exception](write)
    val typed = Iterator
      .iterate[Throwable](failure)(_.getCause)
      .takeWhile(_ != null)
      .collectFirst { case error: OpenIvmRetainedInputWriteException => error }
      .getOrElse(throw failure)
    typed.getErrorClass shouldBe OpenIvmRetainedInputWriteException.Condition
    typed.getSqlState shouldBe "55000"
    typed.dependentViews should not be empty
    version(name) shouldBe before
    typed
  }

  it("leaves the guard off by default and ignores inputs without a skipping subscription") {
    val table = input("off")
    sql(s"DELETE FROM $table")
    spark.table(table).count() shouldBe 0L
    sql("CREATE TABLE riwg_exact (k INT) USING DELTA")
    sql("INSERT INTO riwg_exact VALUES (1)")
    sql("CREATE MATERIALIZED VIEW riwg_exact_mv AS SELECT k FROM riwg_exact")
    guarded {
      sql("DELETE FROM riwg_exact")
      spark.table("riwg_exact").count() shouldBe 0L
    }
  }

  it("refuses destructive SQL through aliases, paths and table replacements without a commit") {
    val table = input("reset")
    guarded {
      Seq(
        s"DELETE FROM $table",
        "DELETE FROM spark_catalog.RIWG_LANDING.RIWG_RESET WHERE k > 0",
        s"DELETE FROM delta.`${location(table)}`",
        s"TRUNCATE TABLE $table",
        s"INSERT OVERWRITE $table SELECT 3, 30",
        s"CREATE OR REPLACE TABLE $table USING DELTA AS SELECT 3 AS k, 30 AS v",
        s"REPLACE TABLE $table (k INT, v INT) USING DELTA"
      ).foreach { statement =>
        withClue(statement) { refused(table)(sql(statement).collect()) }
      }
      refused(table)(overwrite(table))
      refused(table)(spark.sql("SELECT 3 AS k, 30 AS v").write.format("delta").mode("overwrite").saveAsTable(table))
      assertMvCorrect("riwg_reset_mv", s"SELECT k, v FROM $table")
    }
  }

  it("allows partial changes and additive evolution with deletion vectors, but not an emptying DELETE") {
    val table = input("safe", "TBLPROPERTIES ('delta.enableDeletionVectors' = 'true')")
    guarded {
      sql(s"DELETE FROM $table WHERE k = 1")
      sql(s"UPDATE $table SET v = 21 WHERE k = 2")
      sql(s"ALTER TABLE $table ADD COLUMNS (extra STRING)")
      sql(s"INSERT INTO $table VALUES (3, 30, 'new')")
      refused(table)(sql(s"DELETE FROM $table WHERE k IN (2, 3)").collect())
      refreshMv("riwg_safe_mv")
      assertMvCorrect("riwg_safe_mv", "SELECT * FROM VALUES (1, 10), (2, 20), (3, 30) AS expected(k, v)")
    }
  }

  it("binds approval to the input and proposed definition and consumes it only once") {
    val table = input("approved")
    val other = input("other")
    guarded {
      val denied   = refused(table)(overwrite(table))
      val metadata = MvCatalog.lookup(spark, TableIdentifier("riwg_approved_mv")).get
      spark.conf.set(RetainedInputWriteGuard.ApprovalSetting, denied.approval)
      refused(other)(overwrite(other))
      refused(table)(
        overwrite(table, "SELECT 3L AS k, 30 AS v", replaceSchema = true)
      )
      sql(s"INSERT INTO $table VALUES (4, 40)")
      val fresh = refused(table)(overwrite(table))
      fresh.definitionHash should not be denied.definitionHash
      spark.conf.set(RetainedInputWriteGuard.ApprovalSetting, fresh.approval)
      overwrite(table)
      spark.conf.getOption(RetainedInputWriteGuard.ApprovalSetting) shouldBe None
      refused(table)(overwrite(table))
      MvCatalog.lookup(spark, TableIdentifier("riwg_approved_mv")).get.properties shouldBe metadata.properties
      assertMvCorrect("riwg_approved_mv", "SELECT * FROM VALUES (1, 10), (2, 20) AS expected(k, v)")
      MvCommandHelper.withSessionConf(spark, Map(FeatureGate.SkipOnResetKey -> "fail")) {
        val failure = intercept[Exception](refreshMv("riwg_approved_mv"))
        Iterator
          .iterate[Throwable](failure)(_.getCause)
          .takeWhile(_ != null)
          .exists(_.isInstanceOf[DeltaSourceChanges.DestructiveReset]) shouldBe true
        assertMvCorrect("riwg_approved_mv", "SELECT * FROM VALUES (1, 10), (2, 20) AS expected(k, v)")
      }
    }
  }

  it("refuses dropped and nested type-changing definitions but allows nested additions") {
    val table = "riwg_landing.riwg_nested"
    sql(s"CREATE TABLE $table (k INT, item STRUCT<a:INT,b:STRING>) USING DELTA")
    sql(s"INSERT INTO $table SELECT 1, named_struct('a', 2, 'b', 'kept')")
    sql(s"CREATE MATERIALIZED VIEW riwg_nested_mv AS SELECT k, item FROM $table")
    guarded {
      val changed = refused(table)(
        overwrite(table, "SELECT 1 AS k, named_struct('a', 2L, 'b', 'kept') AS item", replaceSchema = true)
      )
      changed.schemaChanges.exists(_.contains("item.a")) shouldBe true
      val dropped = refused(table)(
        overwrite(table, "SELECT 1 AS k", replaceSchema = true)
      )
      dropped.schemaChanges.exists(_.contains("item")) shouldBe true
      sql(s"ALTER TABLE $table ADD COLUMNS (item.c INT)")
      assertMvCorrect("riwg_nested_mv", "SELECT 1 AS k, named_struct('a', 2, 'b', 'kept') AS item")
    }
  }

  it("refuses a metadata-only column drop on a mapped input") {
    val table = input("mapped", "TBLPROPERTIES ('delta.columnMapping.mode' = 'name')")
    guarded {
      val failure = refused(table)(sql(s"ALTER TABLE $table DROP COLUMN v").collect())
      failure.schemaChanges should contain("dropped column v")
      assertMvCorrect("riwg_mapped_mv", s"SELECT k, v FROM $table")
    }
  }

}
