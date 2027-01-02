package org.openivm.spark.autoscaler

import org.apache.spark.SparkConf

import java.net.URI
import scala.concurrent.duration._
import scala.util.Try

/** `spark.openivm.autoscaler.*`, read once when the application starts.
  *
  * @param minimum   the fewest executors to hold while the application runs. The configured
  *                  `spark.dynamicAllocation.minExecutors` is only what it starts with.
  * @param maximum   the most executors to hold; the configured `spark.dynamicAllocation.maxExecutors` still applies
  * @param history   the folder of the run records that the next run is predicted from, None to predict nothing
  * @param arrival   how long an executor takes from the order until it runs tasks
  * @param comeback  how long it takes after the cluster has shrunk, which can be much longer
  * @param deltaStates whether an executor may be retired that holds cached states of Delta tables and nothing else
  * @param tasksPerSecond tasks the driver starts and finishes in a second. More executors than that keeps busy only wait.
  * @param slowdown  how much longer a run may take than with as many executors as it has work for: 0.1 is a tenth. The
  *                  maximum is then learned from earlier runs. None leaves it alone.
  * @param limitOnly whether only the maximum moves and Spark does everything else. The configured maximum stays as it is
  *                  for everyone who reads it, such as the engine that files its measured times under it.
  */
private[autoscaler] final case class Settings(
    minimum: Int,
    maximum: Int,
    history: Option[String],
    arrival: FiniteDuration,
    comeback: FiniteDuration,
    deltaStates: Boolean,
    tasksPerSecond: Double,
    slowdown: Option[Double] = None,
    limitOnly: Boolean = false,
    failAfter: Option[FiniteDuration] = None
) {

  /** A need that is over sooner isn't worth an order. */
  val lasting: FiniteDuration = arrival / 5

  /** How long before it's needed an executor is ordered. */
  val ahead: FiniteDuration = arrival + lasting * 2 / 3

  /** How long an executor stays after it was last needed. What was needed once is often needed again, in this run more
    * than in the one it's predicted from.
    */
  val after: FiniteDuration = comeback * 2

  /** The time one entry of a run record covers. */
  val step: FiniteDuration = lasting / 3

  /** Some clusters serve an order only once all of it fits. After this long without a new executor, ask for half. */
  val patience: FiniteDuration = arrival * 8 / 5

  val headroom: Double = 1.2
}

private[autoscaler] object Settings {
  private val Prefix       = "spark.openivm.autoscaler."
  val EnabledKey: String   = Prefix + "enabled"
  val MinimumKey: String   = Prefix + "minExecutors"
  val MaximumKey: String   = Prefix + "maxExecutors"
  val HistoryKey: String   = Prefix + "historyUri"
  val ArrivalKey: String   = Prefix + "arrivalTime"
  val ComebackKey: String  = Prefix + "comebackTime"
  val StatesKey: String    = Prefix + "retireDeltaStates.enabled"
  val TaskRateKey: String  = Prefix + "tasksPerSecond"
  val SlowdownKey: String  = Prefix + "slowdown"
  val LimitOnlyKey: String = Prefix + "limitOnly"
  val FailAfterKey: String = Prefix + "test.failAfter"

  private val StateKey = "spark.openivm.stateSync.uri"
  private val Folder   = "_openivm-autoscaler"

  def enabled(conf: SparkConf): Boolean = conf.getBoolean(EnabledKey, defaultValue = false)

  /** @param defaultFs the application's default file system */
  def of(conf: SparkConf, defaultFs: String): Settings = {
    def text(key: String) = conf.getOption(key).map(_.trim).filter(_.nonEmpty)
    val besideState = text(StateKey).map(_.stripSuffix("/")).collect {
      case state if state.lastIndexOf('/') > 0 => s"${state.take(state.lastIndexOf('/'))}/$Folder"
    }
    // OpenIVM then keeps its state in the lakehouse of the views. On OneLake, a relative path is in the session's own.
    def inLakehouse =
      if (Try(new URI(defaultFs).getHost.contains("onelake")).getOrElse(false)) Some(s"Files/$Folder") else None
    Settings(
      minimum = conf.getInt(MinimumKey, 1).max(0),
      maximum = conf.getInt(MaximumKey, Int.MaxValue).max(1),
      history = text(HistoryKey).orElse(besideState).orElse(inLakehouse),
      arrival = conf.getTimeAsSeconds(ArrivalKey, "150s").max(1L).seconds,
      comeback = conf.getTimeAsSeconds(ComebackKey, "15m").max(1L).seconds,
      deltaStates = conf.getBoolean(StatesKey, defaultValue = false),
      tasksPerSecond = conf.getDouble(TaskRateKey, 2000).max(1),
      slowdown = text(SlowdownKey).map(_ => conf.getDouble(SlowdownKey, 0).max(0)),
      limitOnly = conf.getBoolean(LimitOnlyKey, defaultValue = false),
      failAfter = text(FailAfterKey).map(_ => conf.getTimeAsSeconds(FailAfterKey).seconds)
    )
  }
}
