package ccas.analysis.apps.stats

import java.time.{Duration, Instant}

import zio.json.{jsonField, JsonCodec}

import ccas.analysis.apps.stats.StatsUtils.MemberContribution
import ccas.api.misc.subtypes.ClubMatchId

/** A club's figures, and what they may leave out.
  *
  * @param unidentifiedBoards
  *   the match of each board counted for nobody, as we can't tell who played it for the club.
  */
final case class StatsAnswer(
  contributions: List[MemberContribution],
  unidentifiedBoards: List[ClubMatchId],
  coverage: StatsCoverage
) derives JsonCodec

/** How far History has read the club's matches. Chess.com's data on a game can take [[StatsApp.SettleHours]] hours to
  * settle, so a run has the games that ended that long before it started, but for those of matches it left unread. Not
  * shown here: an old match named only on a player's list that History can't read (#694).
  *
  * @param windowEndOption
  *   the end of the period asked for, or none for all-time.
  * @param lastRunStartedAtOption
  *   when the last History job to complete for the club started.
  * @param unreadMatches
  *   matches with something left for History to read that the figures should have.
  * @param undatedMatches
  *   finished matches with a result that may be counted in the wrong period, as History has no end date for it.
  * @param runningJobIdOption
  *   the club's History job in progress.
  */
final case class StatsCoverage(
  @jsonField("windowEnd") windowEndOption: Option[Instant],
  @jsonField("lastRunStartedAt") lastRunStartedAtOption: Option[Instant],
  unreadMatches: List[ClubMatchId],
  undatedMatches: List[ClubMatchId],
  @jsonField("runningJobId") runningJobIdOption: Option[String]
) derives JsonCodec {

  /** The time up to which the last completed run has the games of the matches it read. */
  def completeToOption: Option[Instant] =
    lastRunStartedAtOption.map(_.minus(Duration.ofHours(StatsApp.SettleHours)))

  /** Whether that run reaches the end of the period. All-time has no end to reach, so any completed run does. */
  def reachesEnd: Boolean =
    completeToOption.exists(completeTo => windowEndOption.forall(!completeTo.isBefore(_)))

  /** Whether History has nothing left to do for these figures. */
  def covered: Boolean = reachesEnd && unreadMatches.isEmpty && undatedMatches.isEmpty
}
