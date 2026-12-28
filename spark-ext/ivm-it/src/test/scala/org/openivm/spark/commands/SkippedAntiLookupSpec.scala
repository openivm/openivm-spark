package org.openivm.spark.commands

import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class SkippedAntiLookupSpec extends IvmParitySpecBase("skipped-anti-lookup") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.DeltaInputsSkipChangeCommitsDatabasesKey -> "ska_inputs",
    FeatureGate.StateSyncAsyncEnabledKey                 -> "false"
  )

  for (ranked <- Seq(false, true)) {
    it(s"keeps computed anti-lookup owners at their accepted cut (ranked=$ranked)") {
      sql("CREATE DATABASE IF NOT EXISTS ska_inputs")
      val facts  = s"ska_inputs.f_$ranked"
      val lookup = s"ska_inputs.d_$ranked"
      val ledger = s"ska_l_$ranked"
      val mv     = s"ska_m_$ranked"
      sql(s"CREATE TABLE $facts (id STRING, target STRING, t INT) USING DELTA")
      sql(s"INSERT INTO $facts VALUES ('Blocked','Target',1), ('Keep',NULL,1), ('Keep',NULL,2), ('Untouched',NULL,2)")
      Seq(lookup, ledger).foreach { name =>
        sql(s"CREATE TABLE $name (id STRING) USING DELTA")
        sql(s"INSERT INTO $name VALUES ('blocked'), ('BLOCKED'), (NULL)")
      }
      def query(d: String): String = {
        val anti = s"SELECT e.id,e.t FROM $facts e WHERE e.id IS NOT NULL AND NOT EXISTS " +
          s"(SELECT 1 FROM (SELECT DISTINCT LOWER(id) AS k FROM $d WHERE id IS NOT NULL) l WHERE l.k=LOWER(e.id))"
        if (!ranked) anti
        else
          s"WITH u AS ($anti UNION ALL SELECT target,t FROM $facts WHERE target IS NOT NULL), " +
            "r AS (SELECT id,t,ROW_NUMBER() OVER (PARTITION BY id ORDER BY t DESC) AS n FROM u) SELECT id,t FROM r WHERE n=1"
      }
      sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS ${query(lookup)}")
      sql(s"UPDATE $lookup SET id='untouched' WHERE id='BLOCKED'")
      sql(s"REFRESH MATERIALIZED VIEW $mv").collect()
      assertMvCorrect(mv, query(ledger))
      Seq(lookup, ledger).foreach(d => sql(s"INSERT INTO $d VALUES ('KEEP')"))
      sql(s"INSERT INTO $facts VALUES ('KeEp',NULL,3), ('Fresh',NULL,4)")
      sql(s"REFRESH MATERIALIZED VIEW $mv").collect()
      assertMvCorrect(mv, query(ledger))
    }
  }
}
