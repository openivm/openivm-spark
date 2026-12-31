package org.openivm.spark.commands

import java.time.Instant

import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{FeatureGate, MvCatalog, RefreshTypeCode, RewriteLineage}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class HiddenMvAutomaticAdmissionDefaultOffSpec
    extends IvmParitySpecBase("hidden-mv-auto-admission-default-off")
    with CdfMode {
  private val target = TableIdentifier("hmaod_parent", Some("default"))
  private val body = "WITH core AS (SELECT l.id, l.amount + r.adjustment AS total " +
    "FROM hmaod_left l JOIN hmaod_right r ON l.id = r.id) " +
    "SELECT total, current_timestamp() AS tick FROM core"
  private val create = "CREATE MATERIALIZED VIEW default.hmaod_parent " +
    s"TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='${RewriteLineage.sha256Utf8(body)}') " +
    s"REFRESH POLICY INCREMENTAL STRICT AS $body"

  private def assertAt(at: Instant): Unit = {
    val actual   = spark.table("default.hmaod_parent")
    val expected = spark.sql(body.replace("current_timestamp()", s"TIMESTAMP '${at.toString}'"))
    assert(actual.exceptAll(expected).count() == 0L)
    assert(expected.exceptAll(actual).count() == 0L)
  }

  it("leaves an eligible clocked view unpaired when automatic admission is unset") {
    assert(spark.conf.getOption(FeatureGate.HiddenMvAutoAdmissionEnabledKey).isEmpty)
    assert(spark.sparkContext.getConf.getOption(FeatureGate.HiddenMvAutoAdmissionEnabledKey).isEmpty)
    assert(!FeatureGate.hiddenMvAutoAdmissionEnabled(spark))
    assert(FeatureGate.clockWindowEnabled(spark))

    sql(
      "CREATE TABLE hmaod_left (id INT, amount BIGINT) USING DELTA " +
        "TBLPROPERTIES ('delta.enableChangeDataFeed'='true')"
    )
    sql(
      "CREATE TABLE hmaod_right (id INT, adjustment BIGINT) USING DELTA " +
        "TBLPROPERTIES ('delta.enableChangeDataFeed'='true')"
    )
    sql("INSERT INTO hmaod_left VALUES (1, 10), (2, 20)")
    sql("INSERT INTO hmaod_right VALUES (1, 1), (2, 2)")

    val first  = Instant.parse("2025-01-01T00:00:00Z")
    val second = Instant.parse("2025-01-02T00:00:00Z")
    EvaluationClock.withFixedClock(first)(sql(create))
    val metadata = MvCatalog.lookupStored(spark, target).get
    assert(metadata.refreshType == RefreshTypeCode.ClockWindowRecompute)
    assert(!HiddenMvAdmission.automatic(metadata))
    assert(!metadata.properties.contains(HiddenMvParent.PairKey))
    assertAt(first)

    sql("UPDATE hmaod_left SET amount = 42 WHERE id = 1")
    EvaluationClock.withFixedClock(second)(sql("REFRESH MATERIALIZED VIEW default.hmaod_parent"))
    assertAt(second)
  }
}
