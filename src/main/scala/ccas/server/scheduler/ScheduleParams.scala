package ccas.server.scheduler

import zio.{IO, Task, ZIO}
import zio.json.JsonCodec

import ccas.analysis.tables.RunTrigger
import ccas.server.jobs.{ClubJobEffect, JobEffect, JobKind}
import ccas.server.jobs.JobOptions.{
  ClubDataOptions,
  HistoryOptions,
  MatchRefOptions,
  MembershipOptions,
  RecruitmentOptions
}
import ccas.utils.errors.BadRequestException

/** Reads a schedule's free-text `params` column as its kind's options (`JobOptions`), and builds the job they
  * describe.
  */
object ScheduleParams {

  enum ScheduledJob {
    case ForClub(effect: ClubJobEffect)
    case Clubless(effect: JobEffect)
  }

  /** The job a schedule of `kind` runs with these `params`. It fails when the scheduler could never build a run from
    * them, so the API refuses a write that fails it (#547), and the scheduler builds each run from it.
    */
  def job(kind: JobKind, params: Option[String]): Task[ScheduledJob] =
    kind match {
      case JobKind.Recruitment =>
        for {
          opts   <- decode(params, RecruitmentOptions.Default)
          effect <- opts.effect(RunTrigger.Scheduled, autoConfirm = true, confirmedCriteriaIdOption = None)
        } yield ScheduledJob.ForClub(effect)
      case JobKind.Membership =>
        for {
          opts   <- decode(params, MembershipOptions.Default)
          _      <- refuseDates(opts)
          effect <- opts.effect(RunTrigger.Scheduled)
        } yield ScheduledJob.ForClub(effect)
      case JobKind.MatchRef =>
        decode(params, MatchRefOptions.Default).map(opts => ScheduledJob.Clubless(opts.effect))
      case JobKind.History =>
        for {
          opts   <- decode(params, HistoryOptions.Default)
          effect <- opts.effect(RunTrigger.Scheduled)
        } yield ScheduledJob.ForClub(effect)
      case JobKind.ClubData =>
        for {
          opts   <- decode(params, ClubDataOptions.Default)
          _      <- refuseClubs(opts)
          effect <- opts.effect
        } yield ScheduledJob.Clubless(effect)
    }

  // Once a run covered a fixed `until`, every later one would report without updating the club.
  private def refuseDates(options: MembershipOptions): IO[BadRequestException, Unit] =
    ZIO.whenDiscard(options.since.nonEmpty || options.until.nonEmpty) {
      ZIO.fail(
        BadRequestException("A Membership schedule takes no 'since' or 'until': each run reports since the last report")
      )
    }

  // A kind without a club has one schedule, so one that named clubs would stop the sweep of every other.
  private def refuseClubs(options: ClubDataOptions): IO[BadRequestException, Unit] =
    ZIO.whenDiscard(options.clubs.nonEmpty) {
      ZIO.fail(BadRequestException("A ClubData schedule takes no 'clubs': it refreshes every known club"))
    }

  /** Decode `params` into `A`, falling back to `default` when absent or blank. */
  private[scheduler] def decode[A](params: Option[String], default: A)(using codec: JsonCodec[A]): Task[A] =
    params match {
      case None                      => ZIO.succeed(default)
      case Some(s) if s.trim.isEmpty => ZIO.succeed(default)
      case Some(s) => ZIO.fromEither(codec.decoder.decodeJson(s)).mapError(IllegalArgumentException(_))
    }
}
