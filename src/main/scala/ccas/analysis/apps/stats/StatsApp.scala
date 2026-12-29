package ccas.analysis.apps.stats

import java.time.{Duration, Instant}

import zio.{Clock, IO, RIO, ZIO}

import ccas.analysis.apps.stats.StatsUtils.*
import ccas.analysis.tables.{HistoryPendingMatch, Player}
import ccas.analysis.tables.subtypes.JobRunId
import ccas.api.misc.subtypes.{ClubId, ClubMatchId}
import ccas.utils.TimeParser
import ccas.utils.errors.BadRequestException
import ccas.utils.sql.PostgresClient

/** Each member's contribution to a club's daily matches, all-time or over a period, from the match history stored here.
  * It only reads, so `GET /api/stats` answers with it directly rather than running a job.
  */
object StatsApp {

  /** How long ago a period must end, for Chess.com's data on it to have settled. It takes in the hour for which a run
    * may reuse a match page fetched before it.
    */
  val SettleHours = 12

  /** The games that ended from `since` up to, but not at, `until`, whenever their matches end. */
  final case class Period(since: Instant, until: Instant) {

    /** When Chess.com's data on the period's games had settled. */
    def settledAt: Instant = until.plus(Duration.ofHours(SettleHours))
  }

  /** The period a request asks for, or none for all-time. One of `since` and `until` without the other is refused, and
    * so is a period that does not run forwards, or that ends within [[SettleHours]] hours of now, before Chess.com's data
    * has settled.
    */
  def period(since: Option[String], until: Option[String]): IO[BadRequestException, Option[Period]] =
    (since, until) match {
      case (Some(sinceString), Some(untilString)) =>
        for {
          start <- TimeParser.parseField("since", sinceString)
          end   <- TimeParser.parseField("until", untilString)
          _     <- BadRequestException.requireForwards(start, end)
          period = Period(start, end)
          _ <- requireSettled(period)
        } yield Some(period)
      case (None, None) => ZIO.none
      case _            => ZIO.fail(BadRequestException("Both 'since' and 'until' are required for period stats"))
    }

  private def requireSettled(period: Period): IO[BadRequestException, Unit] =
    Clock.instant.flatMap { now =>
      val latestUntil = now.minus(Duration.ofHours(SettleHours))
      ZIO.whenDiscard(period.settledAt.isAfter(now)) {
        ZIO.fail(
          BadRequestException(
            s"'until' must be at least $SettleHours hours before now to account for API data lag (latest allowed: $latestUntil)"
          )
        )
      }
    }

  /** Everyone who has played a board for the club, over `periodOption` or all-time, and what may be missing.
    *
    * @param lastRunStartedAtOption
    *   when the last History job to complete for the club started.
    * @param runningJobIdOption
    *   the club's History job in progress.
    */
  def answer(
    clubId: ClubId,
    periodOption: Option[Period],
    lastRunStartedAtOption: Option[Instant],
    runningJobIdOption: Option[JobRunId]
  ): RIO[PostgresClient, StatsAnswer] =
    for {
      // Before the boards, so that a run storing results in between makes this too cautious, never too sure.
      unread <- ZIO.foreach(lastRunStartedAtOption) { startedAt =>
        HistoryPendingMatch.selectUnreadSince(clubId, readSince(startedAt, periodOption), periodOption.map(_.until))
      }
      // All-time counts a result without an end date, which it doesn't need.
      leftOut <- ZIO.foreach(periodOption)(period => ClubBoard.selectRunningWithUndatedResult(clubId, period.until))
      undated <- ZIO.foreach(periodOption) { period =>
        ClubBoard.selectFinishedWithUndatedResult(clubId, period.since, period.until)
      }
      boards <- periodOption match {
        case Some(period) => ClubBoard.selectClubBoardsInPeriod(clubId, period.since, period.until)
        case None         => ClubBoard.selectClubBoards(clubId)
      }
      displayNames <- Player.selectDisplayNames(boards.flatMap(_.playerIdOption).distinct)
    } yield StatsAnswer(
      contributions = aggregate(boards, displayNames),
      unidentifiedBoards = boards.filter(board => board.playerIdOption.isEmpty && board.hasResult).map(_.matchId),
      coverage = StatsCoverage(
        windowEndOption = periodOption.map(_.until),
        lastRunStartedAtOption = lastRunStartedAtOption,
        unreadMatches = (unread ++ leftOut).flatten.toList.distinct.sortBy(ClubMatchId.unwrap),
        undatedMatches = undated.getOrElse(Nil),
        runningJobIdOption = runningJobIdOption.map(JobRunId.unwrap)
      )
    )

  /** A match read this late has every game the figures should: once the period had settled, or, for all-time and for a
    * period the run doesn't reach the end of, since the run started.
    */
  private def readSince(runStartedAt: Instant, periodOption: Option[Period]): Instant =
    periodOption.map(_.settledAt).filter(_.isBefore(runStartedAt)).getOrElse(runStartedAt)
}
