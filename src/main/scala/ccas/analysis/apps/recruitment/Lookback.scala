package ccas.analysis.apps.recruitment

import java.time.Instant
import java.time.temporal.ChronoUnit

/** How far back earlier invites count: towards a cumulative run's target, or in a report of a period. */
enum Lookback {

  /** The UTC day so far. */
  case Today
  case Hours(hours: Int)

  /** Where the count starts, in whole minutes as a report prints it, looking back from `now`: for a run, its start. */
  def start(now: Instant): Instant = this match {
    case Today        => now.truncatedTo(ChronoUnit.DAYS)
    case Hours(hours) => now.minus(hours.toLong, ChronoUnit.HOURS).truncatedTo(ChronoUnit.MINUTES)
  }
}
