package org.openivm.spark.commands

import org.openivm.spark.common.{MvCatalog, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class CalendarJoinAppendCdfSpec extends IvmParitySpecBase("calendar-joins") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.sql.session.timeZone"    -> "UTC",
    "spark.sql.shuffle.partitions"  -> "1",
    "spark.openivm.profile.refresh" -> "true",
    AppendOnlyProjection.EnabledKey -> "true"
  )

  it("appends across a rolling lookup chain only if the lookups have no net projected changes") {
    sql("CREATE TABLE driving (id INT, day_key DATE, arm STRING) USING DELTA")
    sql("INSERT INTO driving VALUES (1,current_date(),' A '),(2,current_date(),'b'),(3,current_date(),NULL)")
    sql("CREATE TABLE tags_raw (arm STRING, group_id INT, active BOOLEAN, generation INT) USING DELTA")
    sql("INSERT INTO tags_raw VALUES ('a',21,true,1),('a',21,true,2),('a',22,false,3),(NULL,22,true,4)")
    sql("CREATE TABLE category_raw (c INT, label STRING) USING DELTA")
    sql("INSERT INTO category_raw VALUES (21,'left'),(22,'right')")
    sql("CREATE MATERIALIZED VIEW events REFRESH POLICY INCREMENTAL STRICT AS SELECT * FROM driving")
    sql("CREATE MATERIALIZED VIEW tags REFRESH POLICY FULL AS SELECT * FROM tags_raw")
    sql("CREATE MATERIALIZED VIEW categories REFRESH POLICY FULL AS SELECT * FROM category_raw")
    val view = "rolling_machines"
    val body = """WITH result AS (
      | SELECT f.id, f.arm, t.group_id, coalesce(c.label, '-1') AS label
      | FROM events f LEFT JOIN tags t ON lower(trim(f.arm)) <=> t.arm AND t.active
      | LEFT JOIN categories c ON t.group_id=c.c
      | WHERE f.day_key BETWEEN date_sub(current_date(),179) AND current_date())
      | SELECT * FROM result""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY AUTO AS $body")
    val id = spark.sessionState.sqlParser.parseTableIdentifier(view)
    MvCatalog.lookup(spark, id).get.properties.contains(CalendarMultiSourceAppend.Property) shouldBe true
    def count = RefreshProfileCatalog.scanAll(spark).count(_.stepName == "calendar_join_append")
    def check(i: Int, expected: Int): Unit = {
      sql(
        s"INSERT INTO driving VALUES ($i,current_date(),'A'),($i,current_date(),'A'),($i,current_date(),'b'),($i,date_add(current_date(),1),'a')"
      )
      refreshMv("events")
      refreshMv("tags")
      refreshMv("categories")
      refreshMv(view)
      assertMvCorrect(view, body)
      count shouldBe expected
    }
    check(4, 1)
    sql("UPDATE tags_raw SET generation=99")
    check(5, 2)
    sql("UPDATE tags_raw SET active=true WHERE group_id=22")
    check(6, 2)
    sql("UPDATE category_raw SET label='new' WHERE c=21")
    check(7, 2)
    sql("INSERT INTO tags_raw VALUES ('b',21,true,5)")
    check(8, 2)
    sql("DELETE FROM tags_raw WHERE arm='a'")
    check(9, 2)
    check(10, 3)
    sql("DELETE FROM driving WHERE id=2")
    check(11, 3)
  }
}
