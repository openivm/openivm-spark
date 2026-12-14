package org.openivm.spark.commands

import org.openivm.spark.common.{MvCatalog, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}
import java.time.{LocalDate, ZoneId}

class RollingSetAppendCdfSpec extends IvmParitySpecBase("calendar-set") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.sql.session.timeZone"            -> "UTC",
    "spark.sql.shuffle.partitions"          -> "1",
    "spark.openivm.profile.refresh"         -> "true",
    AppendOnlyProjection.EnabledKey         -> "true",
    AppendOnlyProjection.CdfUnionEnabledKey -> "true"
  )

  it("adds only new distinct rows, preserves a colliding constant and rebaselines on deletes") {
    val feeds = Seq("calendar_a", "calendar_b", "calendar_c")
    val names = feeds.map(_ + "_stage")
    val view  = "calendar_dimension"
    val arms  = names.map(n => s"SELECT lower(trim(region)) AS k FROM $n WHERE day_key <= current_date()")
    val body  = arms.mkString(" UNION ")
    val query = s"""WITH members AS ($body)
      |SELECT sha2(k,256) as id,k FROM members WHERE nullif(k,'') IS NOT NULL
      |UNION ALL SELECT '${org.apache.commons.codec.digest.DigestUtils
                    .sha256Hex("sentinel")}' AS id,'sentinel' AS k""".stripMargin
    feeds.foreach { n =>
      sql(s"CREATE TABLE $n (region STRING,day_key DATE) USING DELTA")
      sql(s"INSERT INTO $n VALUES (' London ',current_date()), (NULL,current_date()), ('',current_date())")
      sql(s"CREATE MATERIALIZED VIEW ${n}_stage REFRESH POLICY INCREMENTAL STRICT AS SELECT * FROM $n")
    }
    sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY AUTO AS $query")
    val id    = spark.sessionState.sqlParser.parseTableIdentifier(view)
    def stamp = MvCatalog.lookup(spark, id).get.properties.get(RollingSetAppend.Property)
    def count = RefreshProfileCatalog.scanAll(spark).count(_.stepName == "calendar_set_append")
    stamp.isDefined shouldBe true
    val before = mvDataVersion(view)
    feeds.foreach { n =>
      sql(
        s"INSERT INTO $n VALUES ('London',current_date()),('SENTINEL',current_date()),('new',current_date()),('future',date_add(current_date(),2))"
      )
      refreshMv(s"${n}_stage")
    }
    refreshMv(view)
    assertMvCorrect(view, query)
    count shouldBe 1
    val cdf = spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", before + 1L)
      .load(mvDataLocation(view))
    cdf.groupBy("_change_type").count().collect().map(_.toSeq).toSeq shouldBe Seq(Seq("insert", 2L))
    sql("INSERT INTO calendar_b VALUES ('new',current_date()),('extra',current_date())")
    refreshMv(names(1))
    refreshMv(view)
    assertMvCorrect(view, query)
    count shouldBe 2
    val current = MvCatalog.lookup(spark, id).get
    MvCatalog.upsert(spark, current.copy(properties = current.properties - RollingSetAppend.Property))
    sql("DELETE FROM calendar_b WHERE region = 'extra'")
    refreshMv(names(1))
    refreshMv(view)
    assertMvCorrect(view, query)
    count shouldBe 2
    stamp.isDefined shouldBe true
    sql("INSERT INTO calendar_b VALUES ('another',current_date())")
    refreshMv(names(1))
    refreshMv(view)
    assertMvCorrect(view, query)
    count shouldBe 3

    // Both time zones straddle UTC midnight. Even an insert-only batch must
    // refresh the entire set if the current date changed since its baseline.
    sql("INSERT INTO calendar_b VALUES ('tomorrow',date_add(current_date(),1))")
    refreshMv(names(1))
    val zoneKey = "spark.sql.session.timeZone"
    val zone    = spark.conf.get(zoneKey)
    val today   = LocalDate.now(ZoneId.of(zone))
    try {
      spark.conf.set(
        zoneKey,
        Seq("Pacific/Kiritimati", "Etc/GMT+12").find(z => LocalDate.now(ZoneId.of(z)) != today).get
      )
      refreshMv(view)
      assertMvCorrect(view, query)
      count shouldBe 3
    } finally spark.conf.set(zoneKey, zone)
  }

  it("declines a projection that collapses two different members onto the same output") {
    val view = "lossy_set"
    val query = """WITH members AS (
      |SELECT k FROM left_members WHERE d <= current_date() UNION
      |SELECT k FROM right_members WHERE d <= current_date())
      |SELECT substring(k,1,1) AS initial FROM members
      |UNION ALL SELECT '-' AS initial""".stripMargin
    Seq("left", "right").foreach { side =>
      sql(s"CREATE TABLE ${side}_base (k STRING,d DATE) USING DELTA")
      sql(s"INSERT INTO ${side}_base VALUES ('abc',current_date())")
      sql(s"CREATE MATERIALIZED VIEW ${side}_members REFRESH POLICY INCREMENTAL STRICT AS SELECT * FROM ${side}_base")
    }
    sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY AUTO AS $query")
    val id = spark.sessionState.sqlParser.parseTableIdentifier(view)
    MvCatalog.lookup(spark, id).get.properties.contains(RollingSetAppend.Property) shouldBe false
    sql("INSERT INTO right_base VALUES ('abd',current_date())")
    refreshMv("right_members")
    refreshMv(view)
    assertMvCorrect(view, query)
    sql(s"SELECT * FROM $view WHERE initial = 'a'").count() shouldBe 2L
  }
}
