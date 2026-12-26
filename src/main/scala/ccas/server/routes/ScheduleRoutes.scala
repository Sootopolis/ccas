package ccas.server.routes

import java.sql.SQLException
import java.time.Instant

import scala.util.Try

import zio.{Clock, IO, RIO, ZIO}
import zio.http.*
import zio.json.{jsonField, jsonNoExtraFields, DeriveJsonCodec, JsonCodec, SnakeCase}

import ccas.analysis.apps.{ClubQuery, ClubResolution, NamedClub}
import ccas.api.misc.subtypes.ClubId
import ccas.server.jobs.JobKind
import ccas.server.routes.RouteHelpers.*
import ccas.server.scheduler.{JobSchedule, JobScheduler, MisfirePolicy, ScheduleParams, ScheduleTrigger, TriggerType}
import ccas.server.scheduler.ScheduleParams.ScheduledJob
import ccas.utils.client.ChessComClient
import ccas.utils.errors.{safeMessage, BadRequestException, ConflictException, NotFoundException}
import ccas.utils.sql.PostgresClient

object ScheduleRoutes {

  // --- Request/response types ---
  //
  // A schedule is either interval- or cron-triggered. The request is backward compatible: a legacy body with
  // only `intervalHours` (no `triggerType`) decodes the new Option fields as None and defaults to Interval.
  // `triggerType`/`misfire` are typed enums decoded snake_case (`interval`/`cron`, `skip`/`catch_up`); `cron` is the
  // 5-field unix expression users type.

  @jsonNoExtraFields
  private[ccas] case class CreateScheduleRequest(
    kind: String,
    @jsonField("club") clubOption: Option[ClubQuery],
    params: Option[String],
    triggerType: Option[TriggerType],
    intervalHours: Option[Int],
    cron: Option[String],
    timezone: Option[String],
    misfire: Option[MisfirePolicy]
  )
  object CreateScheduleRequest {
    given JsonCodec[CreateScheduleRequest] = DeriveJsonCodec.gen
  }

  @jsonNoExtraFields
  private[ccas] case class UpdateScheduleRequest(
    intervalHours: Option[Int],
    cron: Option[String],
    timezone: Option[String],
    misfire: Option[MisfirePolicy],
    enabled: Option[Boolean],
    params: Option[String]
  )
  object UpdateScheduleRequest {
    given JsonCodec[UpdateScheduleRequest] = DeriveJsonCodec.gen
  }

  private[ccas] case class ScheduleResponse(
    id: Long,
    kind: String,
    @jsonField("clubId") clubIdOption: Option[Long],
    params: Option[String],
    triggerType: String,
    intervalHours: Option[Int],
    cron: Option[String],
    timezone: Option[String],
    misfire: Option[String],
    enabled: Boolean,
    lastRunAt: Option[String]
  )
  object ScheduleResponse {
    given JsonCodec[ScheduleResponse] = DeriveJsonCodec.gen

    def fromSchedule(s: JobSchedule): ScheduleResponse =
      ScheduleResponse(
        id = s.id,
        kind = s.kind.toString,
        clubIdOption = s.clubIdOption.map(ClubId.unwrap),
        params = s.params,
        triggerType = SnakeCase(s.triggerType.toString),
        intervalHours = s.intervalHours.map(_.toInt),
        cron = s.cronExpr.map(denormaliseCron),
        timezone = s.timezone,
        misfire = s.misfirePolicy.map(_.wireName),
        enabled = s.enabled,
        lastRunAt = s.lastRunAt.map(_.toString)
      )
  }

  // A schedule for a named club is created only once that name resolves, the way a submit runs only then; the
  // resolution comes back either way, and is absent exactly when no club was named.
  private[ccas] case class CreateScheduleResponse(
    @jsonField("schedule") scheduleOption: Option[ScheduleResponse],
    @jsonField("resolution") resolutionOption: Option[ClubResolution]
  )
  object CreateScheduleResponse {
    given JsonCodec[CreateScheduleResponse] = DeriveJsonCodec.gen
  }

  // --- Helpers ---

  private def parseJobKind(s: String): Either[String, JobKind] =
    Try(JobKind.valueOf(s)).toEither.left.map { _ =>
      s"Invalid job kind: $s. Valid: ${JobKind.values.mkString(", ")}"
    }

  /** Render the stored 6-field cron back towards the user's 5-field input: drop the leading seconds field and map the
    * injected `?` day-field back to `*` (the form they typed). `?` and `*` are equivalent once the other day field
    * carries the constraint, so this round-trips through [[ScheduleTrigger.validateCron]].
    */
  private def denormaliseCron(stored: String): String =
    stored.trim.split("\\s+").toList match {
      case _ :: rest => rest.map(f => if (f == "?") "*" else f).mkString(" ")
      case Nil       => stored
    }

  private val intervalRangeMsg = s"intervalHours must be between 1 and ${Short.MaxValue}"

  /** Arguments for [[JobSchedule.update]], built by [[buildUpdate]] after trigger-shape validation. */
  private case class UpdateArgs(
    intervalHours: Option[Short],
    cronExpr: Option[String],
    timezone: Option[String],
    misfirePolicy: Option[MisfirePolicy],
    enabled: Option[Boolean],
    params: Option[Option[String]]
  )

  /** Pure validation of a create request into a row naming no club, which the caller fills in once the request's club
    * resolves — only after this passes, since resolving may ask Chess.com and record its answer. `now` stamps a cron
    * row's `last_run_at` so its first fire is the next boundary (no backfire).
    */
  private def buildCreate(kind: JobKind, body: CreateScheduleRequest, now: Instant): Either[String, JobSchedule] =
    body.triggerType.getOrElse(TriggerType.Interval) match {
      case TriggerType.Interval =>
        for {
          _ <- Either.cond(
            test = body.cron.isEmpty && body.timezone.isEmpty && body.misfire.isEmpty,
            right = (),
            left = "interval trigger takes only intervalHours, not cron/timezone/misfire"
          )
          ih <- body.intervalHours.toRight("intervalHours is required for an interval trigger")
          _  <- Either.cond(ih > 0 && ih <= Short.MaxValue, (), intervalRangeMsg)
        } yield JobSchedule.interval(
          id = 0L,
          kind = kind,
          clubIdOption = None,
          params = body.params,
          intervalHours = ih.toShort,
          enabled = true,
          lastRunAt = None
        )

      case TriggerType.Cron =>
        for {
          _    <- Either.cond(body.intervalHours.isEmpty, (), "cron trigger does not take intervalHours")
          raw  <- body.cron.toRight("cron is required for a cron trigger")
          norm <- ScheduleTrigger.validateCron(raw)
          tz   <- ScheduleTrigger.validateZone(body.timezone.getOrElse(ScheduleTrigger.DefaultZone))
          misfire = body.misfire.getOrElse(MisfirePolicy.Default)
        } yield JobSchedule.cron(
          id = 0L,
          kind = kind,
          clubIdOption = None,
          params = body.params,
          cronExpr = norm,
          timezone = tz,
          misfire = misfire,
          enabled = true,
          lastRunAt = Some(now)
        )
    }

  /** Pure validation of an update against an existing row's trigger type. Switching trigger type via PUT is out of
    * scope (delete + recreate); a field that doesn't match the row's type is a 400. Returns the [[UpdateArgs]] passed
    * to [[JobSchedule.update]].
    */
  private def buildUpdate(existing: JobSchedule, body: UpdateScheduleRequest): Either[String, UpdateArgs] =
    existing.triggerType match {
      case TriggerType.Interval =>
        for {
          _ <- Either.cond(
            test = body.cron.isEmpty && body.timezone.isEmpty && body.misfire.isEmpty,
            right = (),
            left = "cannot set cron/timezone/misfire on an interval schedule"
          )
          _ <- Either.cond(body.intervalHours.forall(h => h > 0 && h <= Short.MaxValue), (), intervalRangeMsg)
        } yield UpdateArgs(body.intervalHours.map(_.toShort), None, None, None, body.enabled, body.params.map(Some(_)))

      case TriggerType.Cron =>
        for {
          _ <- Either.cond(body.intervalHours.isEmpty, (), "cannot set intervalHours on a cron schedule")
          normCron <- body.cron.fold[Either[String, Option[String]]](Right(None)) { c =>
            ScheduleTrigger.validateCron(c).map(Some(_))
          }
          tz <- body.timezone.fold[Either[String, Option[String]]](Right(None)) { z =>
            ScheduleTrigger.validateZone(z).map(Some(_))
          }
        } yield UpdateArgs(None, normCron, tz, body.misfire, body.enabled, body.params.map(Some(_)))
    }

  private def checkParams(
    kind: JobKind,
    params: Option[String],
    refusal: String
  ): IO[BadRequestException, ScheduledJob] =
    ScheduleParams.job(kind, params).mapError(e => BadRequestException(s"$refusal: ${e.safeMessage}"))

  /** Writes the update, then checks the row it made. A refusal rolls the write back. */
  private def updateChecked(
    existing: JobSchedule,
    body: UpdateScheduleRequest,
    args: UpdateArgs
  ): RIO[PostgresClient, JobSchedule] =
    PostgresClient.withTransaction {
      for {
        _ <- JobSchedule.update(
          id = existing.id,
          intervalHours = args.intervalHours,
          cronExpr = args.cronExpr,
          timezone = args.timezone,
          misfirePolicy = args.misfirePolicy,
          enabled = args.enabled,
          params = args.params
        )
        updated <- JobSchedule
          .selectId(existing.id)
          .someOrFail(NotFoundException(s"Schedule ${existing.id} not found"))
        _ <- checkUpdated(existing, body, updated)
      } yield updated
    }

  // Checks the row as the update leaves it, stored fields included: a rule tightened since they were written would fail
  // them at every fire. A row left disabled never fires, so disabling one without new params always succeeds (#556).
  private def checkUpdated(
    existing: JobSchedule,
    body: UpdateScheduleRequest,
    updated: JobSchedule
  ): IO[BadRequestException, Unit] = {
    val stored = s"the stored ${existing.kind} params can't run"
    val refusal =
      if (body.params.isDefined) { s"invalid ${existing.kind} params" }
      else if (existing.enabled) { s"$stored (send new params, or \"enabled\": false)" }
      else { s"$stored, so it stays disabled (send new params to enable it)" }
    val orDisable =
      if (existing.enabled) { ", or send \"enabled\": false" }
      else { "" }
    ZIO.whenDiscard(body.params.isDefined || updated.enabled) {
      for {
        job <- checkParams(updated.kind, updated.params, refusal)
        _   <- ZIO.whenDiscard(updated.enabled)(checkStoredClubAndTrigger(updated, job, orDisable))
      } yield ()
    }
  }

  // The request's own cron and timezone have passed by now, so a trigger that can't be read is a stored one (#560).
  private def checkStoredClubAndTrigger(
    updated: JobSchedule,
    job: ScheduledJob,
    orDisable: String
  ): IO[BadRequestException, Unit] = {
    val recreate = s"an update can't change a schedule's club, so remove schedule ${updated.id} and add it again"
    for {
      _ <- checkClub(updated.kind, job, updated.clubIdOption.isDefined)
        .mapError(misfit => BadRequestException(s"$misfit; $recreate$orDisable"))
      _ <- ZIO.attempt(updated.trigger).mapError { e =>
        BadRequestException(s"the stored trigger can't run (${e.safeMessage}): send a new cron or timezone$orDisable")
      }
    } yield ()
  }

  // A club-scoped schedule without a club would fail at every fire, and a clubless one would store a club its job
  // ignores (#551).
  private def checkClub(kind: JobKind, job: ScheduledJob, hasClub: Boolean): IO[String, Unit] =
    job match {
      case _: ScheduledJob.ForClub if !hasClub => ZIO.fail(s"a $kind schedule needs a club")
      case _: ScheduledJob.Clubless if hasClub => ZIO.fail(s"a $kind schedule takes no club: it covers every club")
      case _                                   => ZIO.unit
    }

  private def persist(
    clubless: JobSchedule,
    clubOption: Option[NamedClub]
  ): RIO[JobScheduler & PostgresClient, ScheduleResponse] = {
    val schedule = clubless.copy(clubIdOption = clubOption.map(_.clubId))
    for {
      id <- JobSchedule.insert(schedule).catchSome {
        // Rechecks too: what refuses a retried insert can be the row its first attempt stored before the connection died.
        case e: SQLException if PostgresClient.isUniqueViolation(e) =>
          JobScheduler.recheck *> refuseDuplicate(schedule, clubOption, e)
      }
      _       <- JobScheduler.recheck
      created <- JobSchedule.selectId(id).someOrFail(new Exception("Failed to read back schedule"))
    } yield ScheduleResponse.fromSchedule(created)
  }

  /** Fails with the schedule that holds `refused`'s place, or with `violation` when none does. */
  private def refuseDuplicate(
    refused: JobSchedule,
    clubOption: Option[NamedClub],
    violation: SQLException
  ): RIO[PostgresClient, Nothing] =
    JobSchedule.selectKindAndClub(refused.kind, refused.clubIdOption).someOrFail(violation).flatMap { existing =>
      val forClub = clubOption.fold("")(club => s" for ${club.slug}")
      val disabled =
        if (existing.enabled) { "" }
        else { ", disabled" }
      // An update can't switch the trigger type.
      val changeIt =
        if (existing.triggerType == refused.triggerType) { s"change it with PUT /api/schedules/${existing.id}, or " }
        else { "" }
      // A new interval schedule has no last run, so it is due at once. `buildCreate` gives a cron one the current time.
      val runsAtOnce =
        if (refused.lastRunAt.isEmpty) { ", which runs at the scheduler's next check" }
        else { "" }
      ZIO.fail(
        ConflictException(
          s"a ${refused.kind} schedule$forClub already exists (id ${existing.id}$disabled); " +
            s"${changeIt}remove it and add the new one$runsAtOnce"
        )
      )
    }

  // --- Routes ---

  /** Each write asks the scheduler to recheck, so it doesn't wait for the schedules' next due time to read them again. */
  val routes: Routes[ChessComClient & JobScheduler & PostgresClient, Nothing] = Routes(
    Method.GET / "api" / "schedules" -> handler {
      JobSchedule.selectAll.map(list => jsonResponse(Status.Ok, list.map(ScheduleResponse.fromSchedule)))
    },
    Method.POST / "api" / "schedules" -> handler { (req: Request) =>
      for {
        body             <- parseJsonBody[CreateScheduleRequest](req)
        kind             <- ZIO.fromEither(parseJobKind(body.kind)).mapError(BadRequestException(_))
        now              <- Clock.instant
        clubless         <- ZIO.fromEither(buildCreate(kind, body, now)).mapError(BadRequestException(_))
        job              <- checkParams(kind, body.params, s"invalid $kind params")
        _                <- checkClub(kind, job, body.clubOption.isDefined).mapError(BadRequestException(_))
        resolutionOption <- ZIO.foreach(body.clubOption)(ClubRequest.resolve)
        scheduleOption <- resolutionOption.map(_.runnable) match {
          case Some(Left(_))     => ZIO.none
          case Some(Right(club)) => ClubRequest.requireManaged(club) *> persist(clubless, Some(club)).asSome
          case None              => persist(clubless, None).asSome
        }
        status =
          if (scheduleOption.isDefined) { Status.Created }
          else { Status.Ok }
      } yield jsonResponse(status, CreateScheduleResponse(scheduleOption, resolutionOption))
    },
    Method.PUT / "api" / "schedules" / long("id") -> handler { (id: Long, req: Request) =>
      for {
        body     <- parseJsonBody[UpdateScheduleRequest](req)
        existing <- JobSchedule.selectId(id).someOrFail(NotFoundException(s"Schedule $id not found"))
        args     <- ZIO.fromEither(buildUpdate(existing, body)).mapError(BadRequestException(_))
        updated  <- updateChecked(existing, body, args)
        _        <- JobScheduler.recheck
      } yield jsonResponse(Status.Ok, ScheduleResponse.fromSchedule(updated))
    },
    Method.DELETE / "api" / "schedules" / long("id") -> handler { (id: Long, _: Request) =>
      (JobSchedule.delete(id) *> JobScheduler.recheck).as(Response(status = Status.NoContent))
    }
  ).handleErrorRequestCauseZIO(renderError)
}
