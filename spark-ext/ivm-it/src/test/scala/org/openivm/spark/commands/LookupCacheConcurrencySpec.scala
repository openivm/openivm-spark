package org.openivm.spark.commands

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

  private def once(make: => Unit): () => Unit = {
    var made = false
    () => if (!made) { made = true; make }
  }

  for ((pause, during, kinds) <- pauses) it(s"answers a change made at its $pause pause as a refresh without it does") {
    for (kind <- kinds) same(s"${pause}_$kind", meanwhile = pause == "apply" || kind == "commit") { p =>
      change(p)
      val made = once(changes(kind)(p))
      Seq(during(made())(refresh(p)), refresh(p), { change(p); refresh(p) })
    }
  }

  it("answers a change made before it acknowledges that nothing changed as a refresh without it does") {
    for (kind <- Seq("moved", "foreign")) same(s"idle_$kind") { p =>
      change(p)
      val first = refresh(p)
      val made  = once(changes(kind)(p))
      Seq(first, withBeforeRefreshFinalize(made())(refresh(p)), refresh(p), { change(p); refresh(p) })
    }
  }

  it("starts over without it where it must recover a refresh that stopped") {
    same("stopped", recovers = true) { p =>
      change(p)
      val stopped = withBeforeRefreshPublication(throw new SimulatedCrash("commit"))(refresh(p))
      Seq(stopped, refresh(p), { change(p); refresh(p) })
    }
  }
}
