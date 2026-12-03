package ccas.analysis.apps.stats

import java.time.{Duration, Instant}

import zio.{Clock, IO, RIO, ZIO}

import ccas.analysis.apps.stats.StatsUtils.*
import ccas.analysis.tables.Player
import ccas.api.misc.subtypes.ClubId
import ccas.utils.TimeParser
import ccas.utils.errors.BadRequestException
import ccas.utils.sql.PostgresClient

/** Each member's contribution to a club's matches, all-time or over a period, from the match history stored here. It
  * only reads, so `GET /api/stats` answers with it directly rather than running a job.
  */
object StatsApp {

  /** The matches that ended from `since` up to, but not at, `until`. */
  final case class Period(since: Instant, until: Instant)

  /** The period a request asks for, or none for all-time. One of `since` and `until` without the other is refused, and
    * so is a period that does not run forwards, or that ends within 12 hours of now, before Chess.com's data has
    * settled.
    */
  def period(since: Option[String], until: Option[String]): IO[BadRequestException, Option[Period]] =
    (since, until) match {
      case (Some(sinceString), Some(untilString)) =>
        for {
          start <- TimeParser.parseInstantZIO(sinceString).mapError(e => BadRequestException(s"Invalid 'since': $e"))
          end   <- TimeParser.parseInstantZIO(untilString).mapError(e => BadRequestException(s"Invalid 'until': $e"))
          _     <- checkPeriod(start, end)
        } yield Some(Period(start, end))
      case (None, None) => ZIO.none
      case _            => ZIO.fail(BadRequestException("Both 'since' and 'until' are required for period stats"))
    }

  private def checkPeriod(since: Instant, until: Instant): IO[BadRequestException, Unit] =
    Clock.instant.flatMap { now =>
      val latestUntil = now.minus(Duration.ofHours(12))
      if (!since.isBefore(until)) {
        ZIO.fail(BadRequestException(s"'since' must be before 'until' (got $since .. $until)"))
      } else if (until.isAfter(latestUntil)) {
        ZIO.fail(
          BadRequestException(
            s"'until' must be at least 12 hours before now to account for API data lag (latest allowed: $latestUntil)"
          )
        )
      } else { ZIO.unit }
    }

  /** Everyone who has played a board for the club, over `periodOption` or all-time. */
  def contributions(clubId: ClubId, periodOption: Option[Period]): RIO[PostgresClient, List[MemberContribution]] =
    for {
      boards <- periodOption match {
        case Some(period) => ClubBoard.selectClubBoardsInPeriod(clubId, period.since, period.until)
        case None         => ClubBoard.selectClubBoards(clubId)
      }
      displayNames <- Player.selectDisplayNames(boards.map(_.playerId).distinct)
    } yield aggregate(boards, displayNames)
}
