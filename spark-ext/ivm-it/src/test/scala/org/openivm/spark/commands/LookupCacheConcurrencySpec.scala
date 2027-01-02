package org.openivm.spark.commands

import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{FeatureGate, MvCatalog, StatementSnapshots}

/** A refresh with the lookup cache takes a change that another session makes while it runs as one without it does. */
class LookupCacheConcurrencySpec extends LookupCacheTwins("lookup-cache-concurrency") {
  import CommandConcurrencyInjection._

  // Once a refresh has read its changes, only its writes remain to be protected.
  private val pauses = Seq[(String, (=> Unit) => (=> String) => String, Seq[String])](
    ("apply", hook => body => withBeforeRefreshApply(hook)(body), Seq("commit", "again", "moved", "foreign")),
    ("collect", hook => body => withAfterRefreshCollect(hook)(body), Seq("commit", "again", "moved", "foreign")),
    ("final", hook => body => withBeforeRefreshFinalize(hook)(body), Seq("moved", "foreign")),
    ("publish", hook => body => withBeforeRefreshPublication(hook)(body), Seq("foreign"))
  )
  private val changes =
    Map[String, String => Unit]("commit" -> change _, "again" -> again _, "moved" -> moved _, "foreign" -> foreign _)

  private def atFirstLook(hook: => Unit)(body: => String): String = {
    StatementSnapshots.afterReadForTesting = log =>
      if (log.dataPath.getName.endsWith("_fact")) StatementSnapshots.outside(hook)
    try body
    finally StatementSnapshots.afterReadForTesting = _ => ()
  }

  private def once(make: => Unit): () => Unit = {
    var made = false
    () => if (!made) { made = true; make }
  }

  // A refresh that reads another table than it planned with starts over.
  private def replacesInput(kind: String): Boolean = kind == "again" || kind == "moved"

  for ((pause, during, kinds) <- pauses) it(s"answers a change made at its $pause pause as a refresh without it does") {
    for (kind <- kinds)
      same(s"${pause}_$kind", startsOver = pause == "apply" && replacesInput(kind), meanwhile = kind == "commit") { p =>
        change(p)
        val made = once(changes(kind)(p))
        Seq(during(made())(refresh(p)), refresh(p), { change(p); refresh(p) })
      }
  }

  it("answers a change made while it finds nothing to do as a refresh without it does") {
    for ((pause, during, _) <- pauses.filter(p => p._1 == "apply" || p._1 == "final"); kind <- Seq("moved", "foreign"))
      same(s"idle_${pause}_$kind", startsOver = pause == "apply" && replacesInput(kind)) { p =>
        change(p)
        val first = refresh(p)
        val made  = once(changes(kind)(p))
        Seq(first, during(made())(refresh(p)), refresh(p), { change(p); refresh(p) })
      }
  }

  // Once when the refresh first looks at the view's input, before it checks who owns its table, and once after.
  for (
    (when, during) <- Seq[(String, (=> Unit) => (=> String) => String)](
      "checks"  -> (hook => body => atFirstLook(hook)(body)),
      "planned" -> (hook => body => withBeforeRefreshApply(hook)(body))
    )
  ) it(s"writes to no other table that the view's name leads to by the time it $when") {
    spark.conf.set(FeatureGate.LookupCacheEnabledKey, "true")
    try {
      val p = s"lcc_target_$when"
      create(p, s"SELECT id, amount FROM ${p}_fact")
      sql(s"CREATE TABLE ${p}_copy SHALLOW CLONE ${p}_view")
      val copy = sql(s"DESCRIBE DETAIL ${p}_copy").head().getAs[String]("location")
      change(p)
      refresh(p) shouldBe "incremental_executed"
      change(p)
      def state  = MvCatalog.lookup(spark, TableIdentifier(s"${p}_view"))
      val before = state
      val move   = once(sql(s"ALTER TABLE ${p}_view SET LOCATION '$copy'"))
      during(move())(refresh(p)) should include(":")
      sql(s"DESCRIBE HISTORY ${p}_copy").count() shouldBe 1L
      state shouldBe before
    } finally spark.conf.unset(FeatureGate.LookupCacheEnabledKey)
  }

  it("starts over without it where it must recover a refresh that stopped") {
    same("stopped", startsOver = true) { p =>
      change(p)
      val stopped = withBeforeRefreshPublication(throw new SimulatedCrash("commit"))(refresh(p))
      Seq(stopped, refresh(p), { change(p); refresh(p) })
    }
  }
}
