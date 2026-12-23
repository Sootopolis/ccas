package ccas.analysis.apps.recruitment

import java.time.Instant
import java.time.temporal.ChronoUnit

/** How far back a cumulative run counts earlier invites towards its target. */
enum Lookback {

  /** The UTC day the run started on. */
  case Today
  case Hours(hours: Int)

  /** Where the count starts, in whole seconds, for a run that started at `runStart`. */
  def start(runStart: Instant): Instant = this match {
    case Today        => runStart.truncatedTo(ChronoUnit.DAYS)
    case Hours(hours) => runStart.minus(hours.toLong, ChronoUnit.HOURS).truncatedTo(ChronoUnit.SECONDS)
  }
}
