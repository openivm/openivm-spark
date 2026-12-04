package org.openivm.spark.commands

import org.apache.spark.sql.SparkSession
import org.openivm.spark.common.{FeatureGate, SqlSettingsDigestInput}

/** Opt-in planning-cost cap for a REFRESH, applied to its isolated session before any refresh planning.
  *
  * The session passed to [[apply]] must be the per-refresh clone: a set on it never reaches the caller,
  * sibling refreshes or CREATE.
  */
private[commands] object RefreshProjectionCandidateLimit {

  val StepName: String = "projection_candidate_limit"

  private val AppliedLimit = "1"

  final case class Outcome(applied: Boolean, detail: String)

  def apply(refreshSession: SparkSession): Outcome = {
    val key       = FeatureGate.ProjectionCandidateLimitSparkKey
    val marker    = FeatureGate.ProjectionCandidateLimitInheritedKey
    val effective = refreshSession.conf.get(key)
    if (FeatureGate.projectionCandidateLimitEnabled(refreshSession)) {
      // A refresh started from an already capped clone keeps the first recorded state.
      val prior     = refreshSession.conf.getOption(marker)
      val inherited = prior.getOrElse(SqlSettingsDigestInput.limitMarker(refreshSession))
      refreshSession.conf.set(marker, inherited)
      refreshSession.conf.set(key, AppliedLimit)
      val shown = prior.fold(effective)(SqlSettingsDigestInput.markerValue)
      Outcome(applied = true, s"gate=on;applied=true;inherited=$shown;effective=$AppliedLimit")
    } else Outcome(applied = false, s"gate=off;applied=false;reason=gate_disabled;effective=$effective")
  }

  def record(profile: RefreshProfile, outcome: Outcome): Unit =
    if (outcome.applied) profile.appendStep(StepName, outcome.detail, 0L)
    else profile.appendObservedSkip(StepName, outcome.detail)
}
