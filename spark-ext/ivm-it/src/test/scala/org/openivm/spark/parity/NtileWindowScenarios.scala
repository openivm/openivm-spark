package org.openivm.spark.parity

import org.openivm.spark.parity.base.{CdfMode, InterceptMode, IvmParityMode, IvmParitySpecBase}

/** CREATE analyzes the compiled initial load, where DuckDB binds NTILE's bucket count as a BIGINT that Spark's NTILE
  * rejects. Each NTILE view must be created, and an append that moves existing rows to another bucket must refresh
  * exactly.
  */
abstract class NtileWindowScenarios extends IvmParitySpecBase("ntile-window") {
  self: IvmParityMode =>

  private val windows = Seq(
    "NTILE(2) OVER (PARTITION BY g ORDER BY v DESC, id)",
    "NTILE(2) OVER (PARTITION BY g ORDER BY v, id)",
    "NTILE(2) OVER (ORDER BY v, id, g)",
    "NTILE(3) OVER (PARTITION BY g ORDER BY v, id)"
  )

  for {
    (window, wi) <- windows.zipWithIndex
    (policy, p)  <- Seq("AUTO" -> "a", "INCREMENTAL STRICT" -> "s")
  } it(s"creates and refreshes $window under $policy") {
    val src  = s"nt_$p${wi}_src"
    val mv   = s"nt_$p${wi}_mv"
    val body = s"SELECT id, g, v, $window AS t FROM $src"
    sql(s"CREATE TABLE $src (id INT, g INT, v INT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1,1,10),(2,1,20),(3,2,30),(4,2,40),(5,2,50)")
    sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY $policy AS $body")
    assertMvCorrect(mv, body)
    sql(s"INSERT INTO $src VALUES (6,1,30),(7,2,60)")
    refreshMv(mv)
    assertMvCorrect(mv, body)
  }
}

class NtileWindowSpec    extends NtileWindowScenarios with InterceptMode
class NtileWindowCdfSpec extends NtileWindowScenarios with CdfMode
