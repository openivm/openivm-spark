package org.openivm.spark.commands

class AnyRowsLimitRecoverySpec extends AnyRowsLimitFixture("any-rows-limit-recovery") {
  for (point <- Seq("held", "candidate", "commit", "cascade", "full"))
    it(s"retries from the acknowledged bag after stopping at $point") {
      val src   = new Source(s"arr_${point}_src")
      val view  = s"arr_${point}_mv"
      val child = s"arr_${point}_counts"
      src.append("(1,1,true),(2,1,true)")
      create(view, s"${src.body(src.ref)} LIMIT 2")
      val counts = s"SELECT v, COUNT(*) AS n FROM $view GROUP BY v"
      create(child, counts)
      src.append("(3,3,true),(4,4,true),(5,5,true)")
      refreshMv(view)
      val base = mvDataVersion(view)
      val cut  = frontier(view)
      spark.sql(s"DELETE FROM ${src.ref} WHERE id <= 2")
      def run(): Unit = if (point == "full") sql(s"REFRESH MATERIALIZED VIEW $view FULL").collect() else refreshMv(view)
      final class Stop extends RuntimeException
      intercept[Stop] {
        point match {
          case "commit" | "full" => CommandConcurrencyInjection.withBeforeRefreshFinalize(throw new Stop)(run())
          case "cascade"         => CommandConcurrencyInjection.withBeforeRefreshPublication(throw new Stop)(run())
          case _ =>
            CommandConcurrencyInjection.sampleStage.withValue(Some(label => if (label == point) throw new Stop))(run())
        }
      }
      frontier(view) shouldBe cut
      val staged = point == "held" || point == "candidate"
      val after  = mvDataVersion(view)
      after shouldBe (if (staged) base else base + 1L)
      if (staged) assertBag(spark.table(view).select("v"), backing(view, base))
      refreshMv(view)
      check(view, 2, src, src.version)
      mvDataVersion(view) shouldBe base + 1L
      if (!staged) assertBag(spark.table(view).select("v"), backing(view, after))
      refreshMv(child)
      assertMvCorrect(child, counts)
      refreshMv(view)
      mvDataVersion(view) shouldBe base + 1L
    }
}
