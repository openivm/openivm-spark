package org.openivm.spark.commands

import org.openivm.spark.common.{DeltaTableVersion, MvCatalog, RefreshProfileCatalog}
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

  it("keeps appending after a comment on a staged view column") {
    val feeds = Seq("calendar_doc_a", "calendar_doc_b")
    val names = feeds.map(_ + "_stage")
    val view  = "calendar_doc_dimension"
    val arms  = names.map(n => s"SELECT lower(trim(region)) AS k FROM $n WHERE day_key <= current_date()")
    val query = s"""WITH members AS (${arms.mkString(" UNION ")})
      |SELECT sha2(k,256) as id,k FROM members WHERE nullif(k,'') IS NOT NULL
      |UNION ALL SELECT '${org.apache.commons.codec.digest.DigestUtils
                    .sha256Hex("sentinel")}' AS id,'sentinel' AS k""".stripMargin
    feeds.foreach { n =>
      sql(s"CREATE TABLE $n (region STRING,day_key DATE) USING DELTA")
      sql(s"INSERT INTO $n VALUES (' London ',current_date()), (NULL,current_date()), ('',current_date())")
      sql(s"CREATE MATERIALIZED VIEW ${n}_stage REFRESH POLICY INCREMENTAL STRICT AS SELECT * FROM $n")
    }
    sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY AUTO AS $query")
    def count = RefreshProfileCatalog
      .scanAll(spark)
      .count(r => r.viewName.split('.').last == view && r.stepName == "calendar_set_append")
    sql(s"ALTER TABLE ${names.head} CHANGE COLUMN region COMMENT 'documented by persist_docs'")
    sql(s"INSERT INTO ${feeds.head} VALUES ('London',current_date()),('new',current_date())")
    refreshMv(names.head)
    assertMvCorrect(names.head, s"SELECT * FROM ${feeds.head}")
    refreshMv(view)
    assertMvCorrect(view, query)
    count shouldBe 1
  }

  it("checks an input's read columns by physical identity before appending") {
    val mapped = "'delta.columnMapping.mode'='name', 'delta.minReaderVersion'='2', 'delta.minWriterVersion'='5'"
    sql(s"CREATE TABLE calendar_id_src (region STRING,day_key DATE,note STRING) USING DELTA TBLPROPERTIES ($mapped)")
    sql("INSERT INTO calendar_id_src VALUES ('London',current_date(),'x')")
    val query = """WITH members AS (
      |SELECT lower(trim(region)) AS k FROM calendar_id_src WHERE day_key <= current_date())
      |SELECT sha2(k,256) as id,k FROM members UNION ALL SELECT 'sentinel-id' AS id,'sentinel' AS k""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW calendar_id_view REFRESH POLICY AUTO AS $query")
    val meta   = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier("calendar_id_view")).get
    val source = meta.sourceTables.head
    val log    = DeltaTableVersion.deltaLogOption(spark, source).get
    val start  = log.update()
    // RollingSetAppend.Plan.changes verifies each input's history exactly this way.
    def verify(): Long = CdfCreateSnapshots.verifyChanges(
      log,
      start.metadata.id,
      start.version,
      log.update().version,
      allowMaintenance = true,
      read = SourceReadColumns.ofView(spark, meta).get(source)
    )
    sql("ALTER TABLE calendar_id_src DROP COLUMN note")
    verify()
    sql("ALTER TABLE calendar_id_src DROP COLUMN region")
    sql("ALTER TABLE calendar_id_src ADD COLUMNS (region STRING)")
    intercept[IllegalArgumentException](verify())
  }
}
