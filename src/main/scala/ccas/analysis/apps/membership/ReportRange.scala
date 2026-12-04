package ccas.analysis.apps.membership

import java.time.Instant

import zio.{Clock, IO, ZIO}

import ccas.utils.TimeParser
import ccas.utils.errors.BadRequestException

/** The range a date-range report covers, both ends included. Without an `until` it has no end rather than ending now:
  * names are dated by the database's clock and joins by Chess.com's, so one recorded just now can be after our own.
  */
final case class ReportRange(since: Instant, until: Option[Instant]) {

  def contains(at: Instant): Boolean = overlaps(at, Some(at))

  /** Whether a span that began at `start`, and ended at `end` if it has, has any of itself in this range. */
  def overlaps(start: Instant, end: Option[Instant]): Boolean =
    until.forall(!start.isAfter(_)) && end.forall(!_.isBefore(since))
}

object ReportRange {

  /** The range a request asks for, or none for a plain reconcile. An `until` alone is refused, and so is a range that
    * does not run forwards or has not begun.
    */
  def parse(since: Option[String], until: Option[String]): IO[BadRequestException, Option[ReportRange]] =
    (since, until) match {
      case (None, None)    => ZIO.none
      case (None, Some(_)) => ZIO.fail(BadRequestException("'until' requires 'since'"))
      case (Some(sinceString), _) =>
        for {
          start     <- TimeParser.parseField("since", sinceString)
          endOption <- ZIO.foreach(until)(TimeParser.parseField("until", _))
          _         <- ZIO.foreachDiscard(endOption)(BadRequestException.requireForwards(start, _))
          _         <- requirePast(start)
        } yield Some(ReportRange(start, endOption))
    }

  private def requirePast(since: Instant): IO[BadRequestException, Unit] =
    Clock.instant.flatMap { now =>
      ZIO.whenDiscard(!since.isBefore(now)) {
        ZIO.fail(BadRequestException(s"'since' must be in the past (got $since)"))
      }
    }
}
