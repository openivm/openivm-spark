package org.openivm.spark.commands

/** Test-only fault seam between the two steps of a paired REFRESH. It fires once the owned child's refresh has
  * committed and published, before the outer prepares its inputs or writes.
  *
  * The hook runs on the refresh's thread: a hook that halts the JVM stops the driver between the steps, one that
  * throws ends the refresh there, and one that blocks holds the refresh, with its locks, until it returns.
  */
private[spark] object OwnedPairFaults {
  @volatile private var afterChild: () => Unit = null

  def withAfterChildCommit[A](hook: => Unit)(body: => A): A = synchronized {
    val previous = afterChild
    afterChild = () => hook
    try body
    finally afterChild = previous
  }

  private[commands] def afterChildCommit(): Unit = {
    val hook = afterChild
    if (hook != null) hook()
  }
}
