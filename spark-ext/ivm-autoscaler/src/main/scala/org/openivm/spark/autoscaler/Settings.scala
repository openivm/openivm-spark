package org.openivm.spark.autoscaler

import org.apache.spark.SparkConf

import scala.concurrent.duration._

/** `spark.openivm.autoscaler.*`, read once when the application starts.
  *
  * @param minimum   the fewest executors to hold while the application runs. The configured
  *                  `spark.dynamicAllocation.minExecutors` is only what it starts with.
  * @param maximum   the most executors to hold; the configured `spark.dynamicAllocation.maxExecutors` still applies
  * @param history   the folder of the run records that the next run is predicted from, None to predict nothing
  * @param arrival   how long an executor takes from the order until it runs tasks
  * @param tasksPerSecond tasks the driver starts and finishes in a second. More executors than that keeps busy only wait.
  */
private[autoscaler] final case class Settings(
    minimum: Int,
    maximum: Int,
    history: Option[String],
    arrival: FiniteDuration,
    tasksPerSecond: Double,
    failAfter: Option[FiniteDuration] = None
) {

  /** A need that is over sooner isn't worth an order. */
  val lasting: FiniteDuration = arrival / 5

  /** An executor that is needed again before a new one could come stays. */
  val ahead: FiniteDuration = arrival + lasting * 2 / 3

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
  val TaskRateKey: String  = Prefix + "tasksPerSecond"
  val FailAfterKey: String = Prefix + "test.failAfter"

  private val StateKey = "spark.openivm.stateSync.uri"
  private val Folder   = "_openivm-autoscaler"

  def enabled(conf: SparkConf): Boolean = conf.getBoolean(EnabledKey, defaultValue = false)

  def of(conf: SparkConf): Settings = {
    def text(key: String) = conf.getOption(key).map(_.trim).filter(_.nonEmpty)
    Settings(
      minimum = conf.getInt(MinimumKey, 1).max(0),
      maximum = conf.getInt(MaximumKey, Int.MaxValue).max(1),
      history = text(HistoryKey).orElse(text(StateKey).map(_.stripSuffix("/")).collect {
        case state if state.lastIndexOf('/') > 0 => s"${state.take(state.lastIndexOf('/'))}/$Folder"
      }),
      arrival = conf.getTimeAsSeconds(ArrivalKey, "150s").max(1L).seconds,
      tasksPerSecond = conf.getDouble(TaskRateKey, 2000).max(1),
      failAfter = text(FailAfterKey).map(_ => conf.getTimeAsSeconds(FailAfterKey).seconds)
    )
  }
}
