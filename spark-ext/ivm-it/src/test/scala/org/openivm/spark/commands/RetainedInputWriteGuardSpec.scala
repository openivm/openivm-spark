package org.openivm.spark.commands

import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog
import org.apache.hadoop.fs.Path
import org.openivm.spark.analyzer.RetainedInputWriteGuard
import org.openivm.spark.common.{
  DeltaSourceChanges,
  DeltaSourcePolicy,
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

  private def input(suffix: String): String = {
    val name = s"riwg_landing.riwg_$suffix"
    sql(s"CREATE TABLE $name (k INT, v INT) USING DELTA")
    sql(s"INSERT INTO $name VALUES (1, 10), (2, 20)")
    sql(s"CREATE MATERIALIZED VIEW riwg_${suffix}_mv AS SELECT k, v FROM $name")
    name
  }

  private def location(name: String): String =
    spark.sessionState.catalog
      .getTableMetadata(spark.sessionState.sqlParser.parseTableIdentifier(name))
      .location
      .toString

  private def version(name: String): Long = DeltaLog.forTable(spark, new Path(location(name))).update().version

  private def guarded[A](body: => A): A = {
    spark.conf.set(RetainedInputWriteGuard.EnabledSetting, "true")
    try body
    finally {
      spark.conf.unset(RetainedInputWriteGuard.EnabledSetting)
      spark.conf.unset(RetainedInputWriteGuard.ApprovalSetting)
    }
  }

  private def refused(name: String)(write: => Any): OpenIvmRetainedInputWriteException = {
    val before  = version(name)
    val failure = intercept[Exception](write)
    val typed = Iterator
      .iterate[Throwable](failure)(_.getCause)
      .takeWhile(_ != null)
      .collectFirst { case error: OpenIvmRetainedInputWriteException =>
        error
      }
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

  it("refuses unconditional and predicate-emptying DELETE under catalog aliases without a commit") {
    val table = input("delete")
    guarded {
      refused(table)(sql(s"DELETE FROM $table").collect())
      refused(table)(sql("DELETE FROM spark_catalog.RIWG_LANDING.RIWG_DELETE WHERE k > 0").collect())
      refused(table)(sql(s"DELETE FROM delta.`${location(table)}`").collect())
      assertMvCorrect("riwg_delete_mv", s"SELECT k, v FROM $table")
    }
  }

  it("refuses truncate, SQL overwrites, path overwrites and table replacements") {
    val table = input("reset")
    guarded {
      refused(table)(sql(s"TRUNCATE TABLE $table").collect())
      refused(table)(sql(s"INSERT OVERWRITE $table SELECT 3, 30").collect())
      refused(table)(spark.sql("SELECT 3 AS k, 30 AS v").write.format("delta").mode("overwrite").save(location(table)))
      refused(table)(spark.sql("SELECT 3 AS k, 30 AS v").write.format("delta").mode("overwrite").saveAsTable(table))
      refused(table)(sql(s"CREATE OR REPLACE TABLE $table USING DELTA AS SELECT 3 AS k, 30 AS v").collect())
      refused(table)(sql(s"REPLACE TABLE $table (k INT, v INT) USING DELTA").collect())
      assertMvCorrect("riwg_reset_mv", s"SELECT k, v FROM $table")
    }
  }

  it("allows appends, partial changes and additive schema evolution") {
    val table = input("safe")
    guarded {
      sql(s"DELETE FROM $table WHERE k = 1")
      sql(s"UPDATE $table SET v = 21 WHERE k = 2")
      sql(s"ALTER TABLE $table ADD COLUMNS (extra STRING)")
      sql(s"INSERT INTO $table VALUES (3, 30, 'new')")
      refreshMv("riwg_safe_mv")
      assertMvCorrect("riwg_safe_mv", "SELECT * FROM VALUES (1, 10), (2, 20), (3, 30) AS expected(k, v)")
    }
  }

  it("binds approval to the input and proposed definition and consumes it only once") {
    val table = input("approved")
    val other = input("other")
    guarded {
      def overwrite(name: String): Unit =
        spark.sql("SELECT 3 AS k, 30 AS v").write.format("delta").mode("overwrite").save(location(name))
      val denied   = refused(table)(overwrite(table))
      val metadata = MvCatalog.lookup(spark, TableIdentifier("riwg_approved_mv")).get
      val cut      = metadata.properties(DeltaSourcePolicy.Property)
      spark.conf.set(RetainedInputWriteGuard.ApprovalSetting, denied.approval)
      refused(other)(overwrite(other))
      refused(table)(
        spark
          .sql("SELECT 3L AS k, 30 AS v")
          .write
          .format("delta")
          .mode("overwrite")
          .option("overwriteSchema", "true")
          .save(location(table))
      )
      overwrite(table)
      spark.conf.getOption(RetainedInputWriteGuard.ApprovalSetting) shouldBe None
      refused(table)(overwrite(table))
      MvCatalog
        .lookup(spark, TableIdentifier("riwg_approved_mv"))
        .get
        .properties(DeltaSourcePolicy.Property) shouldBe cut
      assertMvCorrect("riwg_approved_mv", "SELECT * FROM VALUES (1, 10), (2, 20) AS expected(k, v)")
      spark.conf.set(FeatureGate.SkipOnResetKey, "fail")
      try {
        val failure = intercept[Exception](refreshMv("riwg_approved_mv"))
        Iterator
          .iterate[Throwable](failure)(_.getCause)
          .takeWhile(_ != null)
          .exists(_.isInstanceOf[DeltaSourceChanges.DestructiveReset]) shouldBe true
        assertMvCorrect("riwg_approved_mv", "SELECT * FROM VALUES (1, 10), (2, 20) AS expected(k, v)")
      } finally spark.conf.unset(FeatureGate.SkipOnResetKey)
    }
  }

  it("refuses dropped and nested type-changing definitions but allows nested additions") {
    val table = "riwg_landing.riwg_nested"
    sql(s"CREATE TABLE $table (k INT, item STRUCT<a:INT,b:STRING>) USING DELTA")
    sql(s"INSERT INTO $table SELECT 1, named_struct('a', 2, 'b', 'kept')")
    sql(s"CREATE MATERIALIZED VIEW riwg_nested_mv AS SELECT k, item FROM $table")
    guarded {
      val changed = refused(table)(
        spark
          .sql("SELECT 1 AS k, named_struct('a', 2L, 'b', 'kept') AS item")
          .write
          .format("delta")
          .mode("overwrite")
          .option("overwriteSchema", "true")
          .save(location(table))
      )
      changed.schemaChanges.exists(_.contains("item.a")) shouldBe true
      val dropped = refused(table)(
        spark
          .sql("SELECT 1 AS k")
          .write
          .format("delta")
          .mode("overwrite")
          .option("overwriteSchema", "true")
          .save(location(table))
      )
      dropped.schemaChanges.exists(_.contains("item")) shouldBe true
      sql(s"ALTER TABLE $table ADD COLUMNS (item.c INT)")
      assertMvCorrect("riwg_nested_mv", "SELECT 1 AS k, named_struct('a', 2, 'b', 'kept') AS item")
    }
  }

  it("refuses an emptying deletion-vector DELETE but permits a partial one") {
    val table = "riwg_landing.riwg_dv"
    sql(s"CREATE TABLE $table (k INT, v INT) USING DELTA TBLPROPERTIES ('delta.enableDeletionVectors' = 'true')")
    sql(s"INSERT INTO $table VALUES (1, 10), (2, 20)")
    sql(s"CREATE MATERIALIZED VIEW riwg_dv_mv AS SELECT k, v FROM $table")
    guarded {
      sql(s"DELETE FROM $table WHERE k = 1")
      refused(table)(sql(s"DELETE FROM $table WHERE k = 2").collect())
      refreshMv("riwg_dv_mv")
      assertMvCorrect("riwg_dv_mv", "SELECT * FROM VALUES (1, 10), (2, 20) AS expected(k, v)")
    }
  }

  it("refuses a metadata-only column drop on a mapped input") {
    val table = "riwg_landing.riwg_mapped"
    sql(s"CREATE TABLE $table (k INT, v INT) USING DELTA TBLPROPERTIES ('delta.columnMapping.mode' = 'name')")
    sql(s"INSERT INTO $table VALUES (1, 10)")
    sql(s"CREATE MATERIALIZED VIEW riwg_mapped_mv AS SELECT k, v FROM $table")
    guarded {
      val failure = refused(table)(sql(s"ALTER TABLE $table DROP COLUMN v").collect())
      failure.schemaChanges should contain("dropped column v")
      assertMvCorrect("riwg_mapped_mv", s"SELECT k, v FROM $table")
    }
  }

  it("rejects a previously offered reset approval after the source advances") {
    val table = input("stale")
    guarded {
      def overwrite(): Unit =
        spark.sql("SELECT 3 AS k, 30 AS v").write.format("delta").mode("overwrite").save(location(table))
      val failure = refused(table)(overwrite())
      sql(s"INSERT INTO $table VALUES (4, 40)")
      spark.conf.set(RetainedInputWriteGuard.ApprovalSetting, failure.approval)
      refused(table)(overwrite()).definitionHash should not be failure.definitionHash
      refreshMv("riwg_stale_mv")
      assertMvCorrect("riwg_stale_mv", s"SELECT k, v FROM $table")
    }
  }
}
