package ccas.server.routes

import java.nio.charset.StandardCharsets

import zio.{IO, NonEmptyChunk, RIO, ZIO}
import zio.http.*
import zio.json.{jsonField, jsonNoExtraFields, DeriveJsonCodec, EncoderOps, JsonCodec}
import zio.stream.ZStream

import ccas.analysis.apps.{ClubQuery, ClubResolution}
import ccas.analysis.apps.recruitment.{Lookback, RecruitmentApp, RecruitmentCriteriaApp}
import ccas.analysis.tables.{PlayerName, RecruitmentCandidate, RecruitmentRun, RunTrigger}
import ccas.analysis.tables.subtypes.{JobRunId, RecruitmentRunId}
import ccas.api.misc.subtypes.{ClubId, Username}
import ccas.server.jobs.*
import ccas.server.jobs.JobOptions.{
  ClubDataOptions,
  HistoryOptions,
  MatchRefOptions,
  MembershipOptions,
  RecruitmentOptions
}
import ccas.server.routes.RouteHelpers.*
import ccas.utils.ApiConcurrency
import ccas.utils.client.ChessComClient
import ccas.utils.errors.{BadRequestException, ConflictException, ErrorResponse, NotFoundException}
import ccas.utils.sql.PostgresClient
import ccas.utils.sql.PostgresClient.withTransaction

object JobRoutes {

  // --- Request types ---

  // Every club-scoped request names its club as a `ClubQuery` — `{"kind":"by_id","clubId":N}` or
  // `{"kind":"by_slug","slug":"…"}` — so a caller can send the stable id (rename-proof, what the CLI has cached for
  // `current_club`) or a name to look up, and cannot send two answers that disagree (ADR 0016, #254).
  // Its kind's `options` are the JSON a schedule's params take (`JobOptions`). The requests refuse unknown keys, so a
  // flat body from before #265 is a 400 rather than a run on defaults.
  @jsonNoExtraFields
  private[ccas] case class RecruitmentRequest(
    club: ClubQuery,
    options: RecruitmentOptions,
    // When Some(false) the scout leaves candidates Deferred for the CLI to confirm; absent/Some(true) auto-confirms
    // (raw API, and non-interactive `ccas recruit`). The interactive CLI sends false.
    autoConfirm: Option[Boolean],
    // The criteria the operator read and confirmed (`CriteriaView.criteriaId`): the run refuses any other, and names
    // these in one line instead of logging them again. Absent for everything but an interactive `ccas recruit`.
    @jsonField("confirmedCriteriaId") confirmedCriteriaIdOption: Option[Long]
  )
  object RecruitmentRequest {
    given JsonCodec[RecruitmentRequest] = DeriveJsonCodec.gen
  }

  // The batch DTOs name each club separately, so a batch can mix ids and names and every element resolves on its own
  // terms. The CLI always submits ONE club per call regardless. See [[RecruitmentRequest]] for the rationale.
  @jsonNoExtraFields
  private[ccas] case class MembershipRequest(clubs: NonEmptyChunk[ClubQuery], options: MembershipOptions)
  object MembershipRequest {
    given JsonCodec[MembershipRequest] = DeriveJsonCodec.gen
  }

  @jsonNoExtraFields
  private[ccas] case class HistoryRequest(clubs: NonEmptyChunk[ClubQuery], options: HistoryOptions)
  object HistoryRequest {
    given JsonCodec[HistoryRequest] = DeriveJsonCodec.gen
  }

  @jsonNoExtraFields
  private[ccas] case class MatchRefRequest(options: MatchRefOptions)
  object MatchRefRequest {
    given JsonCodec[MatchRefRequest] = DeriveJsonCodec.gen
  }

  // The clubs a run is for are among its options, since it is one job however many it names.
  @jsonNoExtraFields
  private[ccas] case class ClubDataRequest(options: ClubDataOptions)
  object ClubDataRequest {
    given JsonCodec[ClubDataRequest] = DeriveJsonCodec.gen
  }

  // --- Response types ---

  /** Result of submitting a job that has no club of its own (matchref, clubdata). */
  private[ccas] case class JobResult(@jsonField("jobId") jobIdOption: Option[String], error: Option[String])
  object JobResult {
    given JsonCodec[JobResult] = DeriveJsonCodec.gen
  }

  /** Result of submitting a club-scoped job (recruitment, membership, history). `club` labels the result for a
    * human — the club's name once resolution found one, else the query as it arrived. `resolution` is how the club was
    * found: the one the job runs against, which the CLI reads to freshen a stale `current_club`, or why it did not run.
    * `error` carries only failures past resolution, such as a job already running.
    */
  private[ccas] case class ClubJobResult(
    club: String,
    @jsonField("jobId") jobIdOption: Option[String],
    error: Option[String],
    resolution: ClubResolution
  ) {

    /** Why the job did not start, if it did not. */
    def failure: Option[String] = error.orElse(resolution.runnable.left.toOption)
  }
  object ClubJobResult {
    given JsonCodec[ClubJobResult] = DeriveJsonCodec.gen
  }

  /** Paste-ready usernames for a completed recruitment job (drives `ccas recruit --stdout` and the interactive
    * confirm flow).
    */
  private[ccas] case class InvitedUsernames(usernames: List[String])
  object InvitedUsernames {
    given JsonCodec[InvitedUsernames] = DeriveJsonCodec.gen
  }

  /** Confirm-endpoint result: `marked` is the number of rows flipped Deferred→Invited, `usernames` the paste-ready
    * names of everyone the run counts. A cumulative run's include earlier invites, so there can be more names than
    * `marked`; a player id that doesn't resolve to a handle is left out, so there can be fewer.
    */
  private[ccas] case class ConfirmResult(marked: Int, usernames: List[String])
  object ConfirmResult {
    given JsonCodec[ConfirmResult] = DeriveJsonCodec.gen
  }

  /** Result of a cancel request: `jobId` echoed back. A 200 means the running job was asked to stop ("cancellation
    * requested"); a missing / already-terminal job is a 404 instead.
    */
  private[ccas] case class CancelResult(jobId: String)
  object CancelResult {
    given JsonCodec[CancelResult] = DeriveJsonCodec.gen
  }

  private[ccas] case class JobStatusResponse(
    id: String,
    kind: String,
    status: String,
    @jsonField("clubId") clubIdOption: Option[Long],
    startedAt: String,
    completedAt: Option[String],
    error: Option[String],
    trigger: String
  )
  object JobStatusResponse {
    given JsonCodec[JobStatusResponse] = DeriveJsonCodec.gen

    def fromJobRun(jr: JobRun): JobStatusResponse =
      JobStatusResponse(
        id = JobRunId.unwrap(jr.id),
        kind = jr.kind.toString,
        status = jr.status.toString,
        clubIdOption = jr.clubIdOption.map(ClubId.unwrap),
        startedAt = jr.startedAt.toString,
        completedAt = jr.completedAt.map(_.toString),
        error = jr.error,
        trigger = jr.trigger.toString
      )
  }

  // --- Routes ---

  val routes: Routes[JobRunner & ChessComClient & PostgresClient, Nothing] = Routes(
    Method.POST / "api" / "jobs" / "recruitment" ->
      handler((req: Request) => submitRecruitment(req)),
    Method.POST / "api" / "jobs" / "membership" ->
      handler((req: Request) => submitMembership(req)),
    Method.POST / "api" / "jobs" / "matchref" ->
      handler((req: Request) => submitMatchRef(req)),
    Method.POST / "api" / "jobs" / "clubdata" ->
      handler((req: Request) => submitClubData(req)),
    Method.POST / "api" / "jobs" / "history" ->
      handler((req: Request) => submitHistory(req)),
    Method.GET / "api" / "jobs" ->
      handler(listJobs),
    Method.GET / "api" / "jobs" / string("jobId") ->
      handler((jobId: String, _: Request) => jobStatus(jobId)),
    Method.POST / "api" / "jobs" / string("jobId") / "cancel" ->
      handler((jobId: String, _: Request) => cancelJob(jobId)),
    Method.GET / "api" / "jobs" / string("jobId") / "logs" ->
      handler((jobId: String, _: Request) => jobLogs(jobId)),
    Method.GET / "api" / "jobs" / string("jobId") / "progress" ->
      handler((jobId: String, _: Request) => jobProgress(jobId)),
    Method.GET / "api" / "jobs" / string("jobId") / "recruitment" / "invited" ->
      handler((jobId: String, _: Request) => invitedForJob(jobId)),
    Method.GET / "api" / "jobs" / string("jobId") / "recruitment" / "found" ->
      handler((jobId: String, _: Request) => foundForJob(jobId)),
    Method.POST / "api" / "jobs" / string("jobId") / "recruitment" / "confirm" ->
      handler((jobId: String, _: Request) => confirmForJob(jobId)),
    Method.GET / "api" / "recruitment" / "latest" / "report" ->
      handler((req: Request) => latestReportForClub(req)),
    Method.GET / "api" / "recruitment" / "runs" / string("runId") / "report" ->
      handler((runId: String, _: Request) => reportForRun(runId))
  ).handleErrorRequestCauseZIO(renderError)

  // --- Job submission ---

  private def submitRecruitment(req: Request): RIO[JobRunner & ChessComClient & PostgresClient, Response] =
    for {
      body   <- parseJsonBody[RecruitmentRequest](req)
      runner <- ZIO.service[JobRunner]
      effect <- body.options.effect(RunTrigger.Api, body.autoConfirm.getOrElse(true), body.confirmedCriteriaIdOption)
      result <- submitClubJob(runner, JobKind.Recruitment, body.club, Some(body.toJson))(effect)
    } yield jsonResponse(Status.Ok, result)

  private def submitMembership(req: Request): RIO[JobRunner & ChessComClient & PostgresClient, Response] =
    for {
      body    <- parseJsonBody[MembershipRequest](req)
      runner  <- ZIO.service[JobRunner]
      effect  <- body.options.effect(RunTrigger.Api)
      results <- submitClubJobs(runner, JobKind.Membership, body.clubs, Some(body.toJson))(effect)
    } yield jsonResponse(Status.Ok, results)

  private def submitMatchRef(req: Request): RIO[JobRunner & PostgresClient, Response] =
    for {
      body   <- parseJsonBody[MatchRefRequest](req)
      result <- submitClublessJob(JobKind.MatchRef, body.toJson, body.options.effect)
    } yield jsonResponse(Status.Ok, result)

  private def submitClubData(req: Request): RIO[JobRunner & PostgresClient, Response] =
    for {
      body   <- parseJsonBody[ClubDataRequest](req)
      effect <- body.options.effect
      result <- submitClublessJob(JobKind.ClubData, body.toJson, effect)
    } yield jsonResponse(Status.Ok, result)

  private def submitHistory(req: Request): RIO[JobRunner & ChessComClient & PostgresClient, Response] =
    for {
      body    <- parseJsonBody[HistoryRequest](req)
      runner  <- ZIO.service[JobRunner]
      effect  <- body.options.effect(RunTrigger.Api)
      results <- submitClubJobs(runner, JobKind.History, body.clubs, Some(body.toJson))(effect)
    } yield jsonResponse(Status.Ok, results)

  // --- Job inspection ---

  private def listJobs: RIO[JobRunner & PostgresClient, Response] =
    for {
      runner <- ZIO.service[JobRunner]
      jobs   <- runner.recentJobs(JobCaps.RecentJobsListed)
    } yield jsonResponse(Status.Ok, jobs.map(JobStatusResponse.fromJobRun))

  private def jobStatus(jobId: String): RIO[JobRunner & PostgresClient, Response] =
    for {
      runner    <- ZIO.service[JobRunner]
      jobOption <- runner.status(JobRunId.wrap(jobId))
    } yield jobOption match {
      case Some(job) => jsonResponse(Status.Ok, JobStatusResponse.fromJobRun(job))
      case None      => jsonResponse(Status.NotFound, ErrorResponse(s"Job $jobId not found"))
    }

  /** Asks a running job to stop its work (async — the job records `Cancelled` itself once its work unwinds). 200 if
    * the job is running here; 404 if the id is unknown, already terminal, or (unsupported multi-server) owned by
    * another instance. POST, not DELETE: the row is retained, this is a state transition.
    */
  private def cancelJob(jobId: String): RIO[JobRunner, Response] =
    for {
      runner    <- ZIO.service[JobRunner]
      cancelled <- runner.cancel(JobRunId.wrap(jobId))
    } yield
      if (cancelled) { jsonResponse(Status.Ok, CancelResult(jobId)) }
      else { jsonResponse(Status.NotFound, ErrorResponse(s"No running job $jobId to cancel")) }

  /** Chunked `text/plain` stream of a job's log lines. Stays open while the job runs (lines arrive as emitted) and
    * closes once the job is terminal and the tail reaches EOF, so a client can treat body-close as "job finished".
    */
  private def jobLogs(jobId: String): RIO[JobRunner & PostgresClient, Response] =
    for {
      runner <- ZIO.service[JobRunner]
      logs   <- runner.logStream(JobRunId.wrap(jobId))
    } yield logs match {
      case JobLogs.NoSuchJob => Response.text(s"Job $jobId not found").status(Status.NotFound)
      // 410 rather than 404: the job is real and its row is still queryable, only its log is not. Retention is the
      // usual cause but not the only one — a sink that never opened writes no file either, so the text hedges.
      case JobLogs.Expired =>
        Response
          .text(s"Job $jobId has no log available — aged out of job_log_retention_days, or never written")
          .status(Status.Gone)
      case JobLogs.Streaming(lines) => lineStream(lines)
    }

  /** Chunked NDJSON stream of a job's live progress: one `ProgressSnapshot` per line (latest-wins), merging the job's
    * app bars with the shared client's API gauge. Live-only — closes when the job is terminal. The following CLI opens
    * this only when it wants bars (interactive TTY, not `--no-progress`); it never affects the `/logs` follow.
    */
  private def jobProgress(jobId: String): RIO[JobRunner & PostgresClient, Response] =
    for {
      runner       <- ZIO.service[JobRunner]
      framesOption <- runner.progressStream(JobRunId.wrap(jobId))
    } yield framesOption match {
      case None         => Response.text(s"Job $jobId not found").status(Status.NotFound)
      case Some(frames) => lineStream(frames)
    }

  // Interleaves a keepalive tick so a job phase silent for >50s can't idle the follower's connection shut (#150).
  private def lineStream(lines: ZStream[Any, Throwable, String]): Response =
    Response(
      status = Status.Ok,
      headers = Headers(Header.ContentType(MediaType.text.`plain`, charset = Some(StandardCharsets.UTF_8))),
      body = Body.fromCharSequenceStreamChunked(JobLogStream.withKeepAlive(lines).map(_ + "\n"), StandardCharsets.UTF_8)
    )

  // --- Recruitment results ---

  /** The invited usernames a job's recruitment run counts, a cumulative run's earlier ones included — the paste-ready
    * payload the CLI fetches once the job is terminal: what `ccas recruit --stdout` prints, and the earlier invites an
    * interactive run adds to its own. 404 if the job id has no recruitment run.
    */
  private def invitedForJob(jobId: String): RIO[PostgresClient, Response] =
    candidatesByJobResponse(jobId, RecruitmentCandidate.selectCountedBy)

  /** Still-deferred candidates for a job's recruitment run — shown by interactive `ccas recruit` before the operator
    * confirms (a deferred-confirm run leaves everything Deferred). 404 if the job has no recruitment run.
    */
  private def foundForJob(jobId: String): RIO[PostgresClient, Response] =
    candidatesByJobResponse(jobId, run => RecruitmentCandidate.selectDeferredByRun(run.runId))

  /** Confirms a deferred-confirm run: flips its Deferred candidates to Invited, records how many, and returns the
    * invited usernames the run counts, as [[invitedForJob]] does. A re-POST finds nothing deferred (flipped = 0) and
    * returns the same list.
    */
  private def confirmForJob(jobId: String): RIO[PostgresClient, Response] =
    withRunForJob(jobId) { run =>
      for {
        // Flip and count-update share one transaction, so a crash can't leave candidates Invited with the run's
        // candidates_found still 0. Nothing reads that total: the invites themselves are counted (`selectCountedBy`).
        flipped <- withTransaction {
          for {
            f <- RecruitmentCandidate.confirmDeferredByRun(run.runId)
            _ <- ZIO.whenDiscard(f > 0)(RecruitmentRun.setCandidatesFound(run.runId, f))
          } yield f
        }
        usernames <- RecruitmentCandidate.selectCountedBy(run).flatMap(usernamesFor)
      } yield jsonResponse(Status.Ok, ConfirmResult(flipped, usernames))
    }

  private val CriteriaParam      = "criteria"
  private val CumulativeParam    = "cumulative"
  private val LookbackHoursParam = "lookbackHours"

  private[ccas] def latestReportPath(
    query: ClubQuery,
    criteriaNameOption: Option[String],
    cumulative: Boolean,
    lookbackHours: Option[Int]
  ): String = {
    val params = ClubRequest.queryString(
      query,
      CriteriaParam      -> criteriaNameOption,
      CumulativeParam    -> Option.when(cumulative)("true"),
      LookbackHoursParam -> lookbackHours.map(_.toString)
    )
    s"/api/recruitment/latest/report?$params"
  }

  /** The report of a club's latest recruitment run — `ccas recruit --report`. `criteria` picks the latest under the
    * criteria of that name, and `cumulative` or `lookbackHours`, meaning what they do to a run, add the period's invites.
    */
  private def latestReportForClub(req: Request): RIO[ChessComClient & PostgresClient, Response] =
    for {
      query              <- ClubRequest.query(req)
      criteriaNameOption <- optionalParam(req, CriteriaParam)
      lookbackOption     <- lookbackParams(req)
      result <- ClubRequest.run(query) { club =>
        // The failure drops the resolution, so it names the club as it was asked for, which the caller recognises.
        val under  = RecruitmentCriteriaApp.under(criteriaNameOption)
        val noRuns = NotFoundException(s"No recruitment runs$under for ${query.describe}")
        RecruitmentApp.latestReport(club.clubId, criteriaNameOption, lookbackOption).someOrElseZIO {
          // `show` refuses a name the club has no criteria under, which says more than that it has no runs.
          ZIO.foreachDiscard(criteriaNameOption)(RecruitmentCriteriaApp.show(club, _)) *> ZIO.fail(noRuns)
        }
      }
    } yield jsonResponse(Status.Ok, result)

  /** The period a report covers, read as a run's options are, so both count back equally far. */
  private def lookbackParams(req: Request): IO[BadRequestException, Option[Lookback]] =
    for {
      cumulative     <- typedParam(req, CumulativeParam, "true or false")(_.toBooleanOption)
      hours          <- typedParam(req, LookbackHoursParam, "a whole number")(_.toIntOption)
      lookbackOption <- RecruitmentOptions.Default.copy(cumulative = cumulative, lookbackHours = hours).checkedLookback
    } yield lookbackOption

  private def typedParam[A](req: Request, name: String, expected: String)(
    read: String => Option[A]
  ): IO[BadRequestException, Option[A]] =
    optionalParam(req, name).flatMap(ZIO.foreach(_) { raw =>
      ZIO.fromOption(read(raw)).orElseFail(BadRequestException(s"'$name' must be $expected, got '$raw'"))
    })

  /** A given recruitment run's report — `ccas recruit --report N`. */
  private def reportForRun(runId: String): RIO[PostgresClient, Response] =
    for {
      id  <- ZIO.fromOption(runId.toLongOption).orElseFail(BadRequestException(s"Invalid run id: $runId"))
      run <- RecruitmentRun.selectId(RecruitmentRunId.wrap(id)).someOrFail(NotFoundException(s"Run $runId not found"))
      report <- RecruitmentApp.report(run)
    } yield jsonResponse(Status.Ok, report)

  // --- Recruitment result helpers ---

  /** Candidate rows' current usernames, paste-ready, as [[PlayerName.selectCurrentNamesOf]] gives them. */
  private def usernamesFor(candidates: List[RecruitmentCandidate]): RIO[PostgresClient, List[String]] =
    PlayerName.selectCurrentNamesOf(candidates.map(_.playerId)).map(_.map(Username.unwrap))

  /** Resolve the recruitment run linked to a job, or 404. Shared by the invited/found/confirm job-scoped endpoints. */
  private def withRunForJob(
    jobId: String
  )(f: RecruitmentRun => RIO[PostgresClient, Response]): RIO[PostgresClient, Response] =
    RecruitmentRun.selectByJobRunId(JobRunId.wrap(jobId)).flatMap {
      case None      => ZIO.succeed(jsonResponse(Status.NotFound, ErrorResponse(s"No recruitment run for job $jobId")))
      case Some(run) => f(run)
    }

  /** 404-or-usernames for a job-linked run, selecting candidate rows with `select` (invited or deferred). */
  private def candidatesByJobResponse(
    jobId: String,
    select: RecruitmentRun => RIO[PostgresClient, List[RecruitmentCandidate]]
  ): RIO[PostgresClient, Response] =
    withRunForJob(jobId) { run =>
      select(run).flatMap(usernamesFor).map(u => jsonResponse(Status.Ok, InvitedUsernames(u)))
    }

  // --- Helpers ---

  /** [[submitResolved]] for each club of a batch request, each resolved on its own terms, but side by side: each may
    * wait on Chess.com, and a request has only so long to answer.
    */
  private def submitClubJobs(
    runner: JobRunner,
    kind: JobKind,
    queries: NonEmptyChunk[ClubQuery],
    params: Option[String]
  )(effect: ClubJobEffect): RIO[ChessComClient & PostgresClient, List[ClubJobResult]] =
    for {
      client <- ZIO.service[ChessComClient]
      resolved <- ZIO
        .foreachPar(queries.toChunk.toList)(query => ClubRequest.resolve(query).map(query -> _))
        .withParallelism(ApiConcurrency.fiberCap(client))
      results <- ZIO.foreach(resolved)(submitResolved(runner, kind, _, _, params)(effect))
    } yield results

  /** Resolves the club a request names (straight through for an id, by name otherwise, then upstream when that answer
    * comes out of local history) and submits a single job built from the *resolved* club, so a job addressed by a
    * former name runs on the club that holds it now instead of 404-ing on the stale one.
    */
  private def submitClubJob(
    runner: JobRunner,
    kind: JobKind,
    query: ClubQuery,
    params: Option[String]
  )(effect: ClubJobEffect): RIO[ChessComClient & PostgresClient, ClubJobResult] =
    ClubRequest.resolve(query).flatMap(submitResolved(runner, kind, query, _, params)(effect))

  private def submitResolved(
    runner: JobRunner,
    kind: JobKind,
    query: ClubQuery,
    resolution: ClubResolution,
    params: Option[String]
  )(effect: ClubJobEffect): RIO[PostgresClient, ClubJobResult] = {
    val unsubmitted = ClubJobResult(
      club = ClubRequest.label(query, resolution),
      jobIdOption = None,
      error = None,
      resolution = resolution
    )
    resolution.runnable match {
      case Left(_) => ZIO.succeed(unsubmitted)
      case Right(club) =>
        ClubRequest.unmanagedRefusal(club).flatMap {
          case Some(refusal) => ZIO.succeed(unsubmitted.copy(error = Some(refusal)))
          case None =>
            jobIdOrConflict(runner.submit(kind, Some(club.clubId), params, RunTrigger.Api, effect(club, _)))
              .map(submitted => unsubmitted.copy(jobIdOption = submitted.toOption, error = submitted.left.toOption))
        }
    }
  }

  private def submitClublessJob(
    kind: JobKind,
    params: String,
    effect: JobEffect
  ): RIO[JobRunner & PostgresClient, JobResult] =
    ZIO.serviceWithZIO[JobRunner] { runner =>
      jobIdOrConflict(runner.submit(kind, clubIdOption = None, Some(params), RunTrigger.Api, effect))
        .map(submitted => JobResult(jobIdOption = submitted.toOption, error = submitted.left.toOption))
    }

  // A job already running is an answer for the caller, not a failed request, so its message goes in the result.
  private def jobIdOrConflict(submit: RIO[PostgresClient, JobRunId]): RIO[PostgresClient, Either[String, String]] =
    submit.map(id => Right(JobRunId.unwrap(id))).catchSome { case e: ConflictException => ZIO.left(e.getMessage) }
}
