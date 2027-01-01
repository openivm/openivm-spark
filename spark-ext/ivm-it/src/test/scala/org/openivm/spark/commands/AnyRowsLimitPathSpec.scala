package org.openivm.spark.commands

import java.io.File

import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.FeatureGate

class AnyRowsLimitPathSpec extends AnyRowsLimitFixture("any-rows-limit-path") {
  it("maintains projected occurrences, not distinct values, through deletes, filter changes, shrink and regrowth") {
    val src   = new Source("arl_changes", deletionVectors = true)
    val view  = "arl_changes_mv"
    val child = "arl_changes_counts"
    src.append("(1,NULL,true),(2,NULL,true),(3,7,true),(4,8,false)")
    create(view, s"${src.body(src.ref)} LIMIT 3")
    val counts = s"SELECT v, COUNT(*) AS n FROM $view GROUP BY v"
    create(child, counts)

    def verify(): Unit = {
      check(view, 3, src, src.version)
      refreshMv(child)
      assertMvCorrect(child, counts)
    }
    verify()
    val held = backing(view, mvDataVersion(view))
    src.append("(5,9,true),(6,10,true),(7,NULL,false)")
    refreshMv(view)
    verify()
    assertBag(spark.table(view).select("v"), held)

    // Two visible NULL occurrences initially have different source identities. Only one is deleted.
    spark.sql(s"DELETE FROM ${src.ref} WHERE id = 1")
    refreshMv(view)
    verify()
    sql(s"SELECT v FROM $view WHERE v IS NULL").count() shouldBe 1L
    DeltaLog
      .forTable(spark, src.path)
      .update()
      .allFiles
      .toDF()
      .where("deletionVector IS NOT NULL")
      .count() should be > 0L

    Seq(
      s"UPDATE ${src.ref} SET v = 17 WHERE id = 3",
      s"UPDATE ${src.ref} SET live = NOT live WHERE id IN (3,4)",
      s"DELETE FROM ${src.ref} WHERE id <> 2",
      s"DELETE FROM ${src.ref}",
      s"INSERT INTO ${src.ref} VALUES (10,8,true),(11,8,true),(12,NULL,false),(13,8,true),(14,2,true)"
    ).foreach { change =>
      spark.sql(change)
      refreshMv(view)
      verify()
    }
    sql(s"REFRESH MATERIALIZED VIEW $view FULL").collect()
    verify()
  }

  it("reads no source payload for a zero bound or for a full sample advancing across a pure append") {
    val src = new Source("arl_quiet")
    src.append("(1,1,true),(2,2,true),(3,3,true),(4,4,true)")
    val zero = "arl_quiet_zero"
    val full = "arl_quiet_full"
    src.withoutPayload { create(zero, s"${src.body(src.ref)} LIMIT 0") }
    create(full, s"${src.body(src.ref)} LIMIT 2")
    check(zero, 0, src, src.version)
    check(full, 2, src, src.version)
    val held = backing(full, mvDataVersion(full))
    src.append("(5,5,true),(6,6,true)")
    val other = spark.newSession()
    other.conf.set(gate, "false")
    src.withoutPayload {
      Seq(zero, full).foreach(view => other.sql(s"REFRESH MATERIALIZED VIEW $view").collect())
    }
    check(zero, 0, src, src.version)
    check(full, 2, src, src.version)
    assertBag(spark.table(full).select("v"), held)
  }

  it("keeps its projected schema after an unread column addition and advances past compacted, vacuumed files") {
    val src  = new Source("arl_layout")
    val view = "arl_layout_mv"
    src.append("(1,5,true),(2,NULL,true)")
    src.append("(3,9,false),(4,5,true)")
    create(view, s"${src.body(src.ref)} LIMIT 1000")
    check(view, 1000, src, src.version)
    val held = backing(view, mvDataVersion(view))
    compactAndVacuum(src.ref)
    refreshMv(view)
    check(view, 1000, src, src.version)
    assertBag(spark.table(view).select("v"), held)
    spark.sql(s"ALTER TABLE ${src.ref} ADD COLUMNS (unused STRING)")
    src.append("(5,18,true,'new'),(6,18,true,NULL)")
    refreshMv(view)
    check(view, 1000, src, src.version)
  }

  it("honors the listed folder, re-seeds at its last reset and feeds the actual sample to an intercept child") {
    val db = "arl_listing"
    spark.sql(s"CREATE DATABASE $db LOCATION '${new File(warehouseDir, db).toURI}'")
    val src   = new Source(s"$db/orders")
    val view  = "arl_listed_mv"
    val child = "arl_listed_counts"
    src.append("(1,1,true),(2,1,true),(3,0,false)")
    MvCommandHelper.withSessionConf(spark, Map(FeatureGate.ChangeFeedModeKey -> "intercept")) {
      MvCommandHelper.withSessionConf(spark, Map(FeatureGate.DeltaInputsSkipChangeCommitsDatabasesKey -> db)) {
        create(view, s"${src.body(src.ref)} LIMIT 3")
      }
      val counts = s"SELECT v, COUNT(*) AS n FROM $view GROUP BY v"
      create(child, counts)
      spark.sql(s"INSERT OVERWRITE TABLE ${src.ref} VALUES (10,4,true),(11,4,true)")
      spark.sql(s"UPDATE ${src.ref} SET v = 99 WHERE id = 10")
      src.append("(12,7,true)")
      refreshMv(view)
      frontier(view) shouldBe src.version
      assertSample(view, 3, sql("SELECT v FROM VALUES (4),(4),(7) AS t(v)"))
      refreshMv(child)
      assertMvCorrect(child, counts)
    }
  }

  it("fills vacancies only from accepted history, then skips changed files without opening them") {
    val src  = new Source("arl_retained")
    val view = "arl_retained_mv"
    src.append("(1,NULL,true),(2,NULL,true),(3,1,false)")
    create(view, s"${src.body(src.skip)} LIMIT 4")
    val initial = src.at(src.version)
    assertSample(view, 4, initial)
    spark.sql(s"DELETE FROM ${src.ref} WHERE id = 1")
    spark.sql(s"UPDATE ${src.ref} SET live = true, v = 999 WHERE id = 3")
    src.append("(4,6,true),(5,6,true)")
    refreshMv(view)
    val accepted = sql("SELECT v FROM VALUES (CAST(NULL AS INT)),(NULL),(6),(6) AS accepted(v)")
    frontier(view) shouldBe src.version
    assertSample(view, 4, accepted)
    val held = backing(view, mvDataVersion(view))
    spark.sql(s"UPDATE ${src.ref} SET v = 777 WHERE live")
    src.append("(6,8,true),(7,8,true)")
    src.withoutPayload { refreshMv(view) }
    frontier(view) shouldBe src.version
    assertBag(spark.table(view).select("v"), held)
    val ledger = accepted.unionAll(sql("SELECT v FROM VALUES (8),(8) AS accepted(v)"))
    assertSample(view, 4, ledger)
    sql(s"REFRESH MATERIALIZED VIEW $view FULL").collect()
    assertSample(view, 4, ledger)
  }
}
