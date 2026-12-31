package ccas.server.routes

import java.time.{Instant, LocalDateTime, ZoneOffset}
import java.time.temporal.ChronoUnit

import com.augustnagro.magnum.sql
import zio.{durationInt, Clock, LogLevel, Ref, RIO, Scope, Task, UIO, ULayer, URIO, ZIO, ZLayer}
import zio.http.*
import zio.json.{DecoderOps, EncoderOps}
import zio.stream.ZStream
import zio.test.{assertTrue, Live, Spec, TestAspect, TestClock, ZIOSpecDefault, ZTestLogger}

import ccas.analysis.apps.{ClubCandidate, ClubQuery, ClubRef, ClubResolution, ManagedClubApp, NamedClub}
import ccas.analysis.apps.recruitment.CriteriaSpec
import ccas.analysis.apps.recruitment.RecruitmentReport
import ccas.analysis.apps.recruitment.RecruitmentTestSupport.{
  apiClubJson,
  fakeChessComClient,
  fakeChessComClientFailing,
  seedNamedCriteria
}
import ccas.analysis.tables.*
import ccas.analysis.tables.subtypes.{JobRunId, RecruitmentRunId}
import ccas.api.club.ApiClub
import ccas.api.misc.enums.PlayerStatusCategory
import ccas.api.misc.subtypes.{ClubId, ClubSlug, PlayerId, Username}
import ccas.server.ServerTables
import ccas.server.jobs.*
import ccas.server.routes.HealthRoutes.ReadyResponse
import ccas.server.routes.JobRoutes.{ClubJobResult, ConfirmResult, InvitedUsernames, JobResult}
import ccas.server.scheduler.{JobSchedule, JobScheduler, MisfirePolicy, ScheduleSeed}
import ccas.utils.ProgressDisplay
import ccas.utils.client.{ChessComClient, ChessComUnavailableException, HttpStatusException, TestChessComClientSupport}
import ccas.utils.errors.{ConflictException, ErrorResponse}
import ccas.utils.json.JsonDecodingException
import ccas.utils.sql.{FreshSchemaLayer, PostgresClient, TestDatabases, TestDbCleanup}

object TestRoutes extends ZIOSpecDefault {

  override def spec: Spec[Any, Throwable] = suite("TestRoutes")(
    suiteHealth,
    suiteJobRoutes,
    suiteRenderError,
    suiteScheduleRoutes,
    suiteClubRoutes,
    suiteManagedClubRoutes,
    suiteRecruitmentCriteriaRoutes
  ).provideShared(
    FreshSchemaLayer(schema = "test_routes", onInit = ServerTables.ensureTables),
    fakeJobRunnerLayer,
    recordingSchedulerLayer,
    TestChessComClientSupport.dummyLayer,
    ZTestLogger.default,
    Scope.default
  ) @@ TestAspect.sequential

  // --- Fake JobRunner ---

  private enum Action {
    case Succeed
    case Conflict
    case Fail(msg: String)
  }

  private class FakeJobRunner(
    jobs: Ref[Map[JobRunId, JobRun]],
    nextAction: Ref[Action],
    sweptLogs: Ref[Set[JobRunId]],
    effects: Ref[Map[JobRunId, JobEffect]]
  ) extends JobRunner {

    override def submit(
      kind: JobKind,
      clubIdOption: Option[ClubId],
      params: Option[String],
      trigger: RunTrigger,
      effect: JobEffect
    ): RIO[PostgresClient, JobRunId] =
      nextAction.get.flatMap {
        case Action.Succeed =>
          val id  = JobRunId.generate()
          val now = Instant.now()
          val job = JobRun(id, kind, clubIdOption, trigger, JobRunStatus.Running, params, now, None, None)
          (jobs.update(_ + (id -> job)) *> effects.update(_ + (id -> effect))).as(id)
        case Action.Conflict =>
          ZIO.fail(ConflictException(s"A $kind job is already running"))
        case Action.Fail(msg) =>
          ZIO.fail(new Exception(msg))
      }

    override def status(id: JobRunId): RIO[PostgresClient, Option[JobRun]] =
      jobs.get.map(_.get(id))

    // Flip a stored Running job to Cancelled (returns true); unknown or already-terminal → false. Enough to pin the
    // cancel route's 200/404 without the real fiber-interrupt mechanics (covered against JobRunner.live in TestJobRunner).
    override def cancel(id: JobRunId): UIO[Boolean] =
      jobs.modify { m =>
        m.get(id) match {
          case Some(job) if job.status == JobRunStatus.Running =>
            (true, m + (id -> job.copy(status = JobRunStatus.Cancelled, completedAt = Some(Instant.now()))))
          case _ => (false, m)
        }
      }

    override def interruptAll: UIO[Unit] = ZIO.unit

    override def recentJobs(limit: Int): RIO[PostgresClient, List[JobRun]] =
      jobs.get.map(_.values.toList.sortBy(_.startedAt)(using Ordering[Instant].reverse).take(limit))

    // Canned two-line stream for any known job — enough to pin the route's 200/404/410 + framing without the real
    // file-tailing mechanics (those are covered against JobRunner.live in TestJobRunner).
    override def logStream(id: JobRunId): RIO[PostgresClient, JobLogs] =
      for {
        known <- jobs.get.map(_.contains(id))
        swept <- sweptLogs.get.map(_.contains(id))
      } yield {
        if (!known) { JobLogs.NoSuchJob }
        else if (swept) { JobLogs.Expired }
        else { JobLogs.Streaming(ZStream.fromIterable(List("alpha", "beta"))) }
      }

    // Canned single progress frame for any known job; None for unknown — pins the /progress route's 200/404 + framing.
    override def progressStream(id: JobRunId): RIO[PostgresClient, Option[ZStream[Any, Throwable, String]]] =
      jobs.get.map(_.get(id).map(_ => ZStream.fromIterable(List("""{"bars":[]}"""))))

    override def sweepLogs: URIO[PostgresClient, Int] = ZIO.succeed(0)

    def setNextAction(action: Action): UIO[Unit] = nextAction.set(action)

    def prePopulate(jobRun: JobRun): UIO[Unit] = jobs.update(_ + (jobRun.id -> jobRun))

    /** Runs what was submitted as `id`, which `submit` only records. */
    def runSubmitted(id: JobRunId): RIO[JobEnv, Any] = effects.get.flatMap(_(id)(Some(id)))

    def markLogSwept(id: JobRunId): UIO[Unit] = sweptLogs.update(_ + id)
  }

  private val fakeJobRunnerLayer: ULayer[JobRunner] =
    ZLayer.fromZIO {
      for {
        jobs       <- Ref.make(Map.empty[JobRunId, JobRun])
        nextAction <- Ref.make[Action](Action.Succeed)
        sweptLogs  <- Ref.make(Set.empty[JobRunId])
        effects    <- Ref.make(Map.empty[JobRunId, JobEffect])
      } yield new FakeJobRunner(jobs, nextAction, sweptLogs, effects)
    }

  // --- Recording JobScheduler ---

  private final class RecordingScheduler(rechecks: Ref[Int]) extends JobScheduler {
    override def start: URIO[Scope, Unit] = ZIO.unit
    override def recheck: UIO[Unit]       = rechecks.update(_ + 1)
    def count: UIO[Int]                   = rechecks.get
  }

  private val recordingSchedulerLayer: ULayer[JobScheduler] = ZLayer.fromZIO(Ref.make(0).map(RecordingScheduler(_)))

  private val rechecks: URIO[JobScheduler, Int] =
    ZIO.serviceWithZIO[JobScheduler](_.asInstanceOf[RecordingScheduler].count)

  // --- Request helper ---

  private def jsonRequest(method: Method, path: String, body: String = ""): Request = {
    val url = URL.decode(path).toOption.get
    Request(
      method = method,
      url = url,
      body = if (body.isEmpty) { Body.empty }
      else { Body.fromString(body) }
    )
      .addHeader(Header.ContentType(MediaType.application.json))
  }

  private def getFakeRunner: URIO[JobRunner, FakeJobRunner] =
    ZIO.service[JobRunner].map(_.asInstanceOf[FakeJobRunner])

  // ==========================================================================
  // Suite: HealthRoutes
  // ==========================================================================

  private def suiteHealth = suite("HealthRoutes")(
    testHealthReturns200,
    testHealthReadyReturns200,
    testHealthReadyNamesUnreachableDatabase
  )

  private def testHealthReturns200 = test("GET /health returns 200") {
    for {
      response <- HealthRoutes.routes.runZIO(jsonRequest(Method.GET, "/health"))
    } yield assertTrue(response.status == Status.Ok)
  }

  private def testHealthReadyReturns200 = test("GET /health/ready returns 200 and names the database when DB is up") {
    for {
      addressOption <- ZIO.serviceWith[PostgresClient](_.addressOption)
      response      <- HealthRoutes.routes.runZIO(jsonRequest(Method.GET, "/health/ready"))
      body          <- response.body.asString
    } yield assertTrue(
      response.status == Status.Ok,
      addressOption.isDefined,
      body.fromJson[ReadyResponse].toOption.flatMap(_.databaseOption) == addressOption.map(_.render)
    )
  }

  private def testHealthReadyNamesUnreachableDatabase =
    test("GET /health/ready returns 503 naming the unreachable database, without its credentials") {
      for {
        response <- HealthRoutes.routes.runZIO(jsonRequest(Method.GET, "/health/ready"))
        body     <- response.body.asString
      } yield assertTrue(
        response.status == Status.ServiceUnavailable,
        body.fromJson[ReadyResponse].toOption.flatMap(_.databaseOption).contains("127.0.0.1:1/nowhere"),
        !body.contains("alice"),
        !body.contains("hunter2")
      )
    }.provideSomeLayer[Scope](TestDatabases.unreachablePool(onInit = ZIO.unit))

  // ==========================================================================
  // Suite: JobRoutes
  // ==========================================================================

  private def suiteJobRoutes = suite("JobRoutes")(
    testRecruitmentSuccess,
    testRecruitmentRefusesUnmanagedClub,
    testMembershipRefusesUnmanagedClub,
    testMembershipRefusesDatesThatMakeNoRange,
    testMembershipTakesARange,
    testRecruitmentConflict,
    testRecruitmentBadJson,
    testMembershipSingleClub,
    testMembershipResolvesByIdOverStaleSlug,
    testMembershipEmptyClubSlugs,
    testMembershipMultipleClubs,
    testMembershipWithUnknownClub,
    testMembershipByFormerSlug,
    testHistorySingleClub,
    testMatchrefPassesItsOptions,
    testMatchrefWithoutABodyIsRefused,
    testMatchrefConflict,
    testClubDataNamesClubs,
    testClubDataEmptyClubsIsRefused,
    testClubDataNullClubsIsRefused,
    testGetJobsReturnsList,
    testGetJobByIdReturns200,
    testGetJobByIdReturns404,
    testCancelJobReturns200,
    testCancelJobReturns404,
    testGetJobLogsReturns200,
    testGetJobLogsReturns404,
    testGetJobLogsReturns410ForASweptLog,
    testGetJobProgressReturns200,
    testGetJobProgressReturns404,
    testRecruitmentWithZeroTargetReturns400,
    testRecruitmentInvitedAndFound,
    testRecruitmentConfirmFlipsDeferred,
    testRecruitmentConfirmCumulative,
    testRecruitmentInvitedCumulativeFoundNobody,
    testRecruitmentOwnInvitesOnly,
    testRecruitmentReport,
    testRecruitmentPeriodReport,
    testRecruitmentReportRefusals,
    testUnhandledErrorReturns500AndLogsCause
  )

  private def testRecruitmentSuccess = test("POST /api/jobs/recruitment success") {
    for {
      _    <- ensureManagedClubs
      fake <- getFakeRunner
      _    <- fake.setNextAction(Action.Succeed)
      response <- JobRoutes.routes.runZIO(
        jsonRequest(Method.POST, "/api/jobs/recruitment", s"""{"club":$testClub,"options":{}}""")
      )
      body <- response.body.asString
      parsed = body.fromJson[ClubJobResult]
    } yield assertTrue(
      response.status == Status.Ok,
      parsed.isRight,
      parsed.toOption.get.club == "test-club",
      parsed.toOption.get.jobIdOption.isDefined,
      parsed.toOption.get.error.isEmpty,
      parsed.toOption.get.resolution == ClubResolution.Known(NamedClub(ClubId(200), ClubSlug("test-club")))
    )
  }

  private def testRecruitmentConflict = test("POST /api/jobs/recruitment conflict") {
    for {
      _    <- ensureManagedClubs
      fake <- getFakeRunner
      _    <- fake.setNextAction(Action.Conflict)
      response <- JobRoutes.routes.runZIO(
        jsonRequest(Method.POST, "/api/jobs/recruitment", s"""{"club":$testClub,"options":{}}""")
      )
      body <- response.body.asString
      parsed = body.fromJson[ClubJobResult]
    } yield assertTrue(
      response.status == Status.Ok,
      parsed.isRight,
      parsed.toOption.get.jobIdOption.isEmpty,
      parsed.toOption.get.error.exists(_.contains("already running"))
    )
  }

  private def testRecruitmentRefusesUnmanagedClub =
    test("POST /api/jobs/recruitment refuses a club that is not managed") {
      for {
        _ <- unmanageClubs
        response <- JobRoutes.routes.runZIO(
          jsonRequest(Method.POST, "/api/jobs/recruitment", s"""{"club":$testClub,"options":{}}""")
        )
        parsed <- response.body.asString.map(_.fromJson[ClubJobResult])
      } yield assertTrue(
        response.status == Status.Ok,
        parsed.toOption.get.jobIdOption.isEmpty,
        parsed.toOption.get.error.contains("Club test-club is not managed; add it with 'ccas club add test-club'")
      )
    }

  private def testMembershipRefusesUnmanagedClub =
    test("POST /api/jobs/membership refuses a club that is not managed") {
      for {
        _        <- unmanageClubs
        response <- membershipOn("{}")
        parsed   <- response.body.asString.map(_.fromJson[List[ClubJobResult]])
      } yield assertTrue(
        parsed.toOption.get.head.jobIdOption.isEmpty,
        parsed.toOption.get.head.error.exists(_.contains("is not managed"))
      )
    }

  private def membershipOn(options: String) =
    JobRoutes.routes.runZIO(
      jsonRequest(
        Method.POST,
        "/api/jobs/membership",
        s"""{"clubs":[{"kind":"by_slug","slug":"test-club"}],"options":$options}"""
      )
    )

  private def testMembershipRefusesDatesThatMakeNoRange =
    test("--until without --since, and a range that runs backwards, are refused before a job is submitted") {
      val refusals = List(
        """{"until":"2026-11-01"}"""                      -> "'until' requires 'since'",
        """{"since":"2026-11-02","until":"2026-11-01"}""" -> "'since' must be before 'until'",
        """{"since":"2026-11-01","until":"2026-11-01"}""" -> "'since' must be before 'until'",
        """{"since":"2999-01-01"}"""                      -> "'since' must be in the past",
        """{"since":"2999-01-01","until":"2999-02-01"}""" -> "'since' must be in the past",
        """{"since":""}"""                                -> "Invalid 'since'",
        """{"since":"2026-11-01","until":"1 December"}""" -> "Invalid 'until'"
      )
      for {
        _      <- ensureManagedClubs
        fake   <- getFakeRunner
        _      <- fake.setNextAction(Action.Succeed)
        before <- fake.recentJobs(Int.MaxValue)
        answers <- ZIO.foreach(refusals) { (options, message) =>
          membershipOn(options).flatMap(response => response.body.asString.map((response.status, _, message)))
        }
        after <- fake.recentJobs(Int.MaxValue)
      } yield assertTrue(
        answers.forall((status, body, message) => status == Status.BadRequest && body.contains(message)),
        after.size == before.size
      )
    } @@ TestAspect.withLiveClock

  private def testMembershipTakesARange =
    test("POST /api/jobs/membership takes a range, or a start alone") {
      for {
        _    <- ensureManagedClubs
        fake <- getFakeRunner
        _    <- fake.setNextAction(Action.Succeed)
        responses <- ZIO.foreach(
          List("""{"since":"2025-11-01","until":"2025-12-01T12:00:00Z"}""", """{"since":"2025-11-01"}""")
        )(membershipOn)
        results <- ZIO.foreach(responses)(_.body.asString.map(_.fromJson[List[ClubJobResult]]))
      } yield assertTrue(results.forall(_.exists(_.forall(_.jobIdOption.isDefined))))
    } @@ TestAspect.withLiveClock

  private def testRecruitmentBadJson = test("POST /api/jobs/recruitment bad JSON") {
    for {
      response <- JobRoutes.routes.runZIO(jsonRequest(Method.POST, "/api/jobs/recruitment", "not json"))
    } yield assertTrue(response.status == Status.BadRequest)
  }

  private def testMembershipSingleClub = test("POST /api/jobs/membership single club") {
    for {
      _        <- ensureManagedClubs
      fake     <- getFakeRunner
      _        <- fake.setNextAction(Action.Succeed)
      response <- membershipOn("{}")
      body     <- response.body.asString
      parsed = body.fromJson[List[ClubJobResult]]
    } yield {
      val results = parsed.toOption.get
      assertTrue(
        response.status == Status.Ok,
        parsed.isRight,
        results.size == 1,
        results.head.club == "test-club",
        results.head.jobIdOption.isDefined,
        results.head.error.isEmpty
      )
    }
  }

  private def testMembershipEmptyClubSlugs = test("POST /api/jobs/membership empty clubSlugs") {
    for {
      response <- JobRoutes.routes.runZIO(
        jsonRequest(Method.POST, "/api/jobs/membership", """{"clubs":[],"options":{}}""")
      )
    } yield assertTrue(response.status == Status.BadRequest)
  }

  private def testMembershipMultipleClubs = test("POST /api/jobs/membership multiple clubs") {
    for {
      _    <- ensureManagedClubs
      fake <- getFakeRunner
      _    <- fake.setNextAction(Action.Succeed)
      response <- JobRoutes.routes.runZIO(
        jsonRequest(
          method = Method.POST,
          path = "/api/jobs/membership",
          body =
            """{"clubs":[{"kind":"by_slug","slug":"test-club"},{"kind":"by_slug","slug":"other-club"}],"options":{}}"""
        )
      )
      body <- response.body.asString
      parsed = body.fromJson[List[ClubJobResult]]
    } yield {
      val results = parsed.toOption.get
      assertTrue(
        response.status == Status.Ok,
        parsed.isRight,
        results.size == 2,
        results.map(_.club).toSet == Set("test-club", "other-club"),
        results.forall(r => r.jobIdOption.isDefined && r.error.isEmpty)
      )
    }
  }

  // Case B (#176): the CLI holds a stale slug for a club that has since been renamed, but the correct stable id. The
  // server must resolve by id and report the canonical slug back (for `current_club` refresh), never 404 on the slug.
  private def testMembershipResolvesByIdOverStaleSlug =
    test("POST /api/jobs/membership resolves by clubId even when the slug is stale") {
      for {
        _    <- ensureManagedClubs
        fake <- getFakeRunner
        _    <- fake.setNextAction(Action.Succeed)
        // clubId 200 is "test-club"; the slug sent no longer exists, but the id pins the club.
        response <- JobRoutes.routes.runZIO(
          jsonRequest(Method.POST, "/api/jobs/membership", """{"clubs":[{"kind":"by_id","clubId":200}],"options":{}}""")
        )
        body <- response.body.asString
        parsed = body.fromJson[List[ClubJobResult]]
      } yield {
        val r = parsed.toOption.get.head
        assertTrue(
          response.status == Status.Ok,
          r.club == "test-club", // labelled by the club that ran, which is the point of sending an id
          r.jobIdOption.isDefined,
          r.error.isEmpty,
          // the canonical id and current slug, for current_club refresh
          r.resolution.runnable == Right(NamedClub(ClubId(200), ClubSlug("test-club")))
        )
      }
    }

  private def testMembershipWithUnknownClub = test("POST /api/jobs/membership with unknown club") {
    for {
      _    <- ensureManagedClubs
      fake <- getFakeRunner
      _    <- fake.setNextAction(Action.Succeed)
      response <- JobRoutes.routes.runZIO(
        jsonRequest(
          method = Method.POST,
          path = "/api/jobs/membership",
          body =
            """{"clubs":[{"kind":"by_slug","slug":"test-club"},{"kind":"by_slug","slug":"no-such-club"}],"options":{}}"""
        )
      )
      body <- response.body.asString
      parsed = body.fromJson[List[ClubJobResult]]
    } yield {
      val results  = parsed.toOption.get
      val found    = results.find(_.club == "test-club").get
      val notFound = results.find(_.club == "no-such-club").get
      assertTrue(
        response.status == Status.Ok,
        parsed.isRight,
        results.size == 2,
        found.jobIdOption.isDefined,
        found.error.isEmpty,
        found.resolution.runnable.isRight,
        notFound.jobIdOption.isEmpty,
        notFound.failure.exists(_.startsWith("Club not found")),
        notFound.resolution == ClubResolution.NotLocal(ClubQuery.BySlug(ClubSlug("no-such-club")))
      )
    }
  }

  // #254: a slug the club used to hold still submits the job, against the current slug, flagged Renamed.
  private def testMembershipByFormerSlug =
    test("POST /api/jobs/membership by a former slug runs the job and reports Renamed with the current slug") {
      val club = Club(ClubId(210), t0, ClubSlug("route-current"), "Renamed Route Club", None, None, None, None)
      for {
        _    <- Club.upsert(club.copy(slug = ClubSlug("route-former")))
        _    <- Club.upsert(club)
        _    <- ManagedClub.markManaged(club.clubId, t0)
        fake <- getFakeRunner
        _    <- fake.setNextAction(Action.Succeed)
        response <- JobRoutes.routes.runZIO(
          jsonRequest(
            Method.POST,
            "/api/jobs/membership",
            """{"clubs":[{"kind":"by_slug","slug":"route-former"}],"options":{}}"""
          )
        )
        body <- response.body.asString
        parsed = body.fromJson[List[ClubJobResult]]
      } yield {
        val r = parsed.toOption.get.head
        assertTrue(
          response.status == Status.Ok,
          r.club == "route-current", // the club the job runs against; the resolution carries what was asked for
          r.jobIdOption.isDefined,
          r.error.isEmpty,
          r.resolution == ClubResolution.Renamed(NamedClub(club.clubId, club.slug), ClubSlug("route-former"))
        )
      }
    }

  private def testHistorySingleClub = test("POST /api/jobs/history single club") {
    for {
      _    <- ensureManagedClubs
      fake <- getFakeRunner
      _    <- fake.setNextAction(Action.Succeed)
      response <- JobRoutes.routes.runZIO(
        jsonRequest(
          Method.POST,
          "/api/jobs/history",
          """{"clubs":[{"kind":"by_slug","slug":"test-club"}],"options":{}}"""
        )
      )
      body <- response.body.asString
      parsed = body.fromJson[List[ClubJobResult]]
    } yield {
      val results = parsed.toOption.get
      assertTrue(
        response.status == Status.Ok,
        parsed.isRight,
        results.size == 1,
        results.head.club == "test-club",
        results.head.jobIdOption.isDefined,
        results.head.error.isEmpty
      )
    }
  }

  private def submitClubless(path: String, body: String) =
    for {
      response <- JobRoutes.routes.runZIO(jsonRequest(Method.POST, path, body))
      result   <- response.body.asString.map(_.fromJson[JobResult])
    } yield (response.status, result.toOption)

  // The fake runner only records a submission, so what the options do is seen by running it.
  private def runClubless(path: String, body: String, client: ChessComClient) =
    for {
      fake        <- getFakeRunner
      _           <- fake.setNextAction(Action.Succeed)
      (_, result) <- submitClubless(path, body)
      id = JobRunId.wrap(result.flatMap(_.jobIdOption).get)
      _ <- fake
        .runSubmitted(id)
        .provideSomeLayer[PostgresClient](
          ZLayer.succeed(client) ++ ZLayer.succeed(ProgressDisplay.make(enabled = false))
        )
      job <- fake.status(id)
    } yield job

  private def testMatchrefPassesItsOptions =
    test("POST /api/jobs/matchref passes forceSkipped and upgradeRefs on") {
      val body = """{"options":{"forceSkipped":true,"upgradeRefs":true}}"""
      for {
        _       <- ensureClubs
        now     <- Clock.instant
        _       <- ClubRefSkip.upsert(ClubRefSkip(ClubId(200), RefSkipReason.IdMismatch, None, now))
        client  <- fakeChessComClient(Map.empty)
        job     <- runClubless("/api/jobs/matchref", body, client)
        retried <- ClubRefSkip.selectId(ClubId(200))
        logged  <- ZTestLogger.logOutput.map(_.map(_.message()))
      } yield assertTrue(
        job.exists(j => j.kind == JobKind.MatchRef && j.clubIdOption.isEmpty && j.params.contains(body)),
        !retried.exists(_.reason == RefSkipReason.IdMismatch),
        logged.exists(_.startsWith("Tournament-only players eligible for upgrade"))
      )
    } @@ TestAspect.withLiveClock

  // An empty body must not read as no options: a client that dropped its options would run a plain sweep unawares.
  private def testMatchrefWithoutABodyIsRefused = test("POST /api/jobs/matchref without a body is refused") {
    submitClubless("/api/jobs/matchref", "").map((status, _) => assertTrue(status == Status.BadRequest))
  }

  private def testMatchrefConflict = test("POST /api/jobs/matchref conflict") {
    for {
      fake             <- getFakeRunner
      _                <- fake.setNextAction(Action.Conflict)
      (status, result) <- submitClubless("/api/jobs/matchref", """{"options":{}}""")
    } yield assertTrue(
      status == Status.Ok,
      result.exists(r => r.jobIdOption.isEmpty && r.error.exists(_.contains("already running")))
    )
  }

  private def testClubDataNamesClubs = test("POST /api/jobs/clubdata refreshes only the clubs it names") {
    val body = s"""{"options":{"clubs":[$testClub]}}"""
    val responses =
      Map("club/test-club" -> apiClubJson(200L, "test-club"), "club/other-club" -> apiClubJson(201L, "other-club"))
    def fetchedAt(id: Long) = Club.selectId(ClubId(id)).map(_.flatMap(_.fetchedAt))
    for {
      _          <- ensureClubs
      client     <- fakeChessComClient(responses)
      otherThen  <- fetchedAt(201L)
      job        <- runClubless("/api/jobs/clubdata", body, client)
      named      <- fetchedAt(200L)
      otherAfter <- fetchedAt(201L)
    } yield assertTrue(
      job.exists(j => j.kind == JobKind.ClubData && j.clubIdOption.isEmpty && j.params.contains(body)),
      named.isDefined,
      otherAfter == otherThen
    )
  } @@ TestAspect.withLiveClock

  private def testClubDataEmptyClubsIsRefused =
    test("POST /api/jobs/clubdata with an empty clubs list is refused") {
      submitClubless("/api/jobs/clubdata", """{"options":{"clubs":[]}}""")
        .map((status, _) => assertTrue(status == Status.BadRequest))
    }

  // #568's rule at the API: an empty answer never means every club.
  private def testClubDataNullClubsIsRefused =
    test("POST /api/jobs/clubdata with a null clubs is refused, and one without clubs is not") {
      for {
        nulled  <- submitClubless("/api/jobs/clubdata", """{"options":{"clubs":null}}""")
        omitted <- submitClubless("/api/jobs/clubdata", """{"options":{}}""")
      } yield assertTrue(nulled._1 == Status.BadRequest, omitted._1 == Status.Ok)
    }

  private def testGetJobsReturnsList = test("GET /api/jobs returns list") {
    val t0 = LocalDateTime.of(2025, 6, 1, 0, 0).toInstant(ZoneOffset.UTC)
    val job = JobRun(
      id = JobRunId.wrap("list-id"),
      kind = JobKind.Recruitment,
      clubIdOption = Some(ClubId(200)),
      trigger = RunTrigger.Cli,
      status = JobRunStatus.Completed,
      params = None,
      startedAt = t0,
      completedAt = Some(t0),
      error = None
    )
    for {
      fake     <- getFakeRunner
      _        <- fake.prePopulate(job)
      response <- JobRoutes.routes.runZIO(jsonRequest(Method.GET, "/api/jobs"))
      body     <- response.body.asString
    } yield assertTrue(
      response.status == Status.Ok,
      body.contains("list-id")
    )
  }

  private def testGetJobByIdReturns200 = test("GET /api/jobs/:id returns 200 for existing") {
    val t0 = LocalDateTime.of(2025, 6, 1, 0, 0).toInstant(ZoneOffset.UTC)
    val job = JobRun(
      id = JobRunId.wrap("detail-id"),
      kind = JobKind.Membership,
      clubIdOption = None,
      trigger = RunTrigger.Cli,
      status = JobRunStatus.Running,
      params = None,
      startedAt = t0,
      completedAt = None,
      error = None
    )
    for {
      fake     <- getFakeRunner
      _        <- fake.prePopulate(job)
      response <- JobRoutes.routes.runZIO(jsonRequest(Method.GET, "/api/jobs/detail-id"))
      body     <- response.body.asString
    } yield assertTrue(
      response.status == Status.Ok,
      body.contains("detail-id"),
      body.contains("Membership")
    )
  }

  private def testGetJobByIdReturns404 = test("GET /api/jobs/:id returns 404 for unknown") {
    for {
      response <- JobRoutes.routes.runZIO(jsonRequest(Method.GET, "/api/jobs/nonexistent"))
    } yield assertTrue(response.status == Status.NotFound)
  }

  private def testCancelJobReturns200 = test("POST /api/jobs/:id/cancel returns 200 and cancels a running job") {
    val t0 = LocalDateTime.of(2025, 6, 1, 0, 0).toInstant(ZoneOffset.UTC)
    val job = JobRun(
      id = JobRunId.wrap("cancel-id"),
      kind = JobKind.Membership,
      clubIdOption = None,
      trigger = RunTrigger.Cli,
      status = JobRunStatus.Running,
      params = None,
      startedAt = t0,
      completedAt = None,
      error = None
    )
    for {
      fake     <- getFakeRunner
      _        <- fake.prePopulate(job)
      response <- JobRoutes.routes.runZIO(jsonRequest(Method.POST, "/api/jobs/cancel-id/cancel"))
      body     <- response.body.asString
      after    <- fake.status(JobRunId.wrap("cancel-id"))
    } yield assertTrue(
      response.status == Status.Ok,
      body.contains("cancel-id"),
      after.exists(_.status == JobRunStatus.Cancelled)
    )
  }

  private def testCancelJobReturns404 = test("POST /api/jobs/:id/cancel returns 404 for an unknown or terminal job") {
    for {
      response <- JobRoutes.routes.runZIO(jsonRequest(Method.POST, "/api/jobs/nonexistent/cancel"))
    } yield assertTrue(response.status == Status.NotFound)
  }

  private def testGetJobLogsReturns200 = test("GET /api/jobs/:id/logs streams chunked text/plain for an existing job") {
    val t0 = LocalDateTime.of(2025, 6, 1, 0, 0).toInstant(ZoneOffset.UTC)
    val job = JobRun(
      id = JobRunId.wrap("logs-id"),
      kind = JobKind.Membership,
      clubIdOption = None,
      trigger = RunTrigger.Cli,
      status = JobRunStatus.Completed,
      params = None,
      startedAt = t0,
      completedAt = Some(t0),
      error = None
    )
    for {
      fake     <- getFakeRunner
      _        <- fake.prePopulate(job)
      response <- JobRoutes.routes.runZIO(jsonRequest(Method.GET, "/api/jobs/logs-id/logs"))
      body     <- response.body.asString
    } yield assertTrue(
      response.status == Status.Ok,
      response.header(Header.ContentType).exists(_.mediaType == MediaType.text.`plain`),
      body == "alpha\nbeta\n"
    )
  }

  /** 410 and not 404: the job exists, only its log has aged out — a 404 would send the operator hunting for a typo.
    */
  private def testGetJobLogsReturns410ForASweptLog =
    test("GET /api/jobs/:id/logs returns 410 for a job whose log has aged out") {
      val t0 = LocalDateTime.of(2025, 6, 1, 0, 0).toInstant(ZoneOffset.UTC)
      val job = JobRun(
        id = JobRunId.wrap("swept-id"),
        kind = JobKind.Membership,
        clubIdOption = None,
        trigger = RunTrigger.Cli,
        status = JobRunStatus.Completed,
        params = None,
        startedAt = t0,
        completedAt = Some(t0),
        error = None
      )
      for {
        fake     <- getFakeRunner
        _        <- fake.prePopulate(job)
        _        <- fake.markLogSwept(job.id)
        response <- JobRoutes.routes.runZIO(jsonRequest(Method.GET, "/api/jobs/swept-id/logs"))
        body     <- response.body.asString
      } yield assertTrue(response.status == Status.Gone, body.contains("no log available"))
    }

  private def testGetJobLogsReturns404 = test("GET /api/jobs/:id/logs returns 404 plain text for unknown job") {
    for {
      response <- JobRoutes.routes.runZIO(jsonRequest(Method.GET, "/api/jobs/nonexistent/logs"))
      body     <- response.body.asString
    } yield assertTrue(
      response.status == Status.NotFound,
      body.contains("not found")
    )
  }

  private def testGetJobProgressReturns200 =
    test("GET /api/jobs/:id/progress streams chunked NDJSON for an existing job") {
      val t0 = LocalDateTime.of(2025, 6, 1, 0, 0).toInstant(ZoneOffset.UTC)
      val job = JobRun(
        id = JobRunId.wrap("progress-id"),
        kind = JobKind.Membership,
        clubIdOption = None,
        trigger = RunTrigger.Cli,
        status = JobRunStatus.Completed,
        params = None,
        startedAt = t0,
        completedAt = Some(t0),
        error = None
      )
      for {
        fake     <- getFakeRunner
        _        <- fake.prePopulate(job)
        response <- JobRoutes.routes.runZIO(jsonRequest(Method.GET, "/api/jobs/progress-id/progress"))
        body     <- response.body.asString
      } yield assertTrue(
        response.status == Status.Ok,
        response.header(Header.ContentType).exists(_.mediaType == MediaType.text.`plain`),
        body == "{\"bars\":[]}\n"
      )
    }

  private def testGetJobProgressReturns404 =
    test("GET /api/jobs/:id/progress returns 404 plain text for unknown job") {
      for {
        response <- JobRoutes.routes.runZIO(jsonRequest(Method.GET, "/api/jobs/nonexistent/progress"))
        body     <- response.body.asString
      } yield assertTrue(
        response.status == Status.NotFound,
        body.contains("not found")
      )
    }

  private def testRecruitmentWithZeroTargetReturns400 =
    test("POST /api/jobs/recruitment with a target of 0 returns 400") {
      for {
        _ <- ensureManagedClubs
        response <- JobRoutes.routes.runZIO(
          jsonRequest(Method.POST, "/api/jobs/recruitment", s"""{"club":$testClub,"options":{"target":0}}""")
        )
        body <- response.body.asString
      } yield assertTrue(response.status == Status.BadRequest, body.contains("'target' must be at least 1 (got 0)"))
    }

  private def testUnhandledErrorReturns500AndLogsCause =
    test("unhandled non-user-facing error returns generic 500 and logs cause under the route") {
      val msg = "simulated downstream failure for test"
      for {
        _    <- ensureManagedClubs
        fake <- getFakeRunner
        _    <- fake.setNextAction(Action.Fail(msg))
        response <- JobRoutes.routes.runZIO(
          jsonRequest(Method.POST, "/api/jobs/recruitment", s"""{"club":$testClub,"options":{}}""")
        )
        body <- response.body.asString
        logs <- ZTestLogger.logOutput
        logged = logs.exists { entry =>
          entry.logLevel == LogLevel.Error &&
          entry.message() == "Unhandled error in route POST /api/jobs/recruitment" &&
          entry.cause.failures.exists {
            case t: Throwable => Option(t.getMessage).contains(msg)
            case _            => false
          }
        }
      } yield assertTrue(
        response.status == Status.InternalServerError,
        body == """{"error":"Internal server error"}""",
        logged
      )
    }

  // ==========================================================================
  // Suite: renderError
  // ==========================================================================

  private def suiteRenderError = suite("renderError")(
    testUpstreamFailureRenders502,
    testUnreadableAnswerRenders502,
    testOutageRenders503,
    testDefectRenders500AndLogsCause,
    testInterruptPropagatesWithoutLogging
  )

  private def runFailing(effect: Task[Response]): URIO[Scope, Response] =
    Routes(Method.GET / "failing" -> handler(effect))
      .handleErrorRequestCauseZIO(RouteHelpers.renderError)
      .runZIO(jsonRequest(Method.GET, "/failing"))

  private def testUpstreamFailureRenders502 =
    test("an escaping HttpStatusException renders as 502 carrying its message") {
      val upstream = HttpStatusException(503, URL.decode("https://api.chess.com/pub/x").toOption.get, "down")
      for {
        response <- runFailing(ZIO.fail(upstream))
        body     <- response.body.asString
      } yield assertTrue(
        response.status == Status.BadGateway,
        body.fromJson[ErrorResponse] == Right(ErrorResponse(upstream.getMessage))
      )
    }

  private def testUnreadableAnswerRenders502 =
    test("an escaping JsonDecodingException renders as 502 naming the page and the field") {
      val url = URL.decode("https://api.chess.com/pub/player/x").toOption.get
      for {
        response <- runFailing(ZIO.fail(JsonDecodingException(url, ".player_id(missing)", Some("{}"))))
        body     <- response.body.asString
      } yield assertTrue(
        response.status == Status.BadGateway,
        body.fromJson[ErrorResponse] ==
          Right(ErrorResponse("unreadable answer from https://api.chess.com/pub/player/x: .player_id(missing)"))
      )
    }

  private def testOutageRenders503 =
    test("a Chess.com outage renders as 503 carrying its message, and is logged as a warning") {
      val last   = HttpStatusException(500, URL.decode("https://api.chess.com/pub/x").toOption.get, "down")
      val outage = ChessComUnavailableException.serverErrors(5, last)
      for {
        response <- runFailing(ZIO.die(outage))
        body     <- response.body.asString
        logs     <- ZTestLogger.logOutput
        // A boolean, since a failed assertion over log entries overflows the stack printing their fiber refs.
        warned = logs.exists { e =>
          e.logLevel == LogLevel.Warning && e.message() == s"Route GET /failing: ${outage.getMessage}"
        }
      } yield assertTrue(
        response.status == Status.ServiceUnavailable,
        body.fromJson[ErrorResponse] == Right(ErrorResponse(outage.getMessage)),
        warned
      )
    }

  private def testDefectRenders500AndLogsCause =
    test("a defect renders as a generic 500 and logs its cause under the route") {
      val msg = "simulated route defect for test"
      for {
        response <- runFailing(ZIO.die(new RuntimeException(msg)))
        body     <- response.body.asString
        logs     <- ZTestLogger.logOutput
        logged = logs.exists { entry =>
          entry.logLevel == LogLevel.Error &&
          entry.message() == "Unhandled error in route GET /failing" &&
          entry.cause.defects.exists(_.getMessage == msg)
        }
      } yield assertTrue(
        response.status == Status.InternalServerError,
        body == """{"error":"Internal server error"}""",
        logged
      )
    }

  private def testInterruptPropagatesWithoutLogging =
    test("an interrupted handler propagates through the route table and is not logged as a 500") {
      for {
        logsBefore <- ZTestLogger.logOutput.map(_.size)
        exit       <- runFailing(ZIO.interrupt).exit
        logsAfter  <- ZTestLogger.logOutput.map(_.size)
      } yield assertTrue(exit.isInterrupted, logsAfter == logsBefore)
    }

  // ==========================================================================
  // Suite: ScheduleRoutes
  // ==========================================================================

  private val t0 = LocalDateTime.of(2025, 6, 1, 0, 0).toInstant(ZoneOffset.UTC)

  private val testClub = """{"kind":"by_slug","slug":"test-club"}"""

  private val ensureClubs = for {
    _ <- Club.upsert(Club(ClubId(200), t0, ClubSlug("test-club"), "Test Club", None, None, None, None))
    _ <- Club.upsert(Club(ClubId(201), t0, ClubSlug("other-club"), "Other Club", None, None, None, None))
  } yield ()

  // Job submission and schedules refuse a club that is not managed, so their tests mark both clubs.
  private val ensureManagedClubs = for {
    _ <- ensureClubs
    _ <- ManagedClub.markManaged(ClubId(200), t0)
    _ <- ManagedClub.markManaged(ClubId(201), t0)
  } yield ()

  private val unmanageClubs = for {
    _ <- ensureClubs
    _ <- ManagedClub.delete(ClubId(200))
  } yield ()

  // A club whose former name `renamed-from` only `club_name` still knows. Re-running it renames the club back and
  // forth, which leaves it the one club that ever held either name.
  private val renamedClubId = ClubId(210)
  private val ensureRenamedClub = for {
    _ <- Club.upsert(Club(renamedClubId, t0, ClubSlug("renamed-from"), "Renamed Club", None, None, None, None))
    _ <- Club.upsert(Club(renamedClubId, t0, ClubSlug("renamed-to"), "Renamed Club", None, None, None, None))
  } yield ()

  // Seed a completed recruitment run linked to `jobId` with the given invited/deferred candidates (each a
  // (playerId, username) pair). Distinct ids/jobIds across tests avoid PK collisions on the shared schema.
  private def seedRecruitmentRun(
    jobId: String,
    clubId: ClubId,
    invited: List[(Long, String)],
    deferred: List[(Long, String)]
  ): RIO[PostgresClient, RecruitmentRunId] =
    for {
      _          <- ensureClubs
      criteriaId <- RecruitmentCriteria.insert(RecruitmentCriteria.defaultDaily)
      runId      <- seedRunUnder(criteriaId, jobId, clubId, t0, countedFrom = None, invited, deferred)
    } yield runId

  private def seedRunUnder(
    criteriaId: Long,
    jobId: String,
    clubId: ClubId,
    startedAt: Instant,
    countedFrom: Option[Instant],
    invited: List[(Long, String)],
    deferred: List[(Long, String)]
  ): RIO[PostgresClient, RecruitmentRunId] =
    for {
      runId <- RecruitmentRun.insert(
        clubId = clubId,
        criteriaId = criteriaId,
        trigger = RunTrigger.Api,
        startedAt = startedAt,
        target = None,
        jobRunIdOption = Some(JobRunId.wrap(jobId)),
        countedFrom = countedFrom
      )
      _ <- ZIO.foreachDiscard(invited ++ deferred) { case (pid, name) => seedPlayer(pid, name) }
      _ <- ZIO.foreachDiscard(invited) { case (pid, _) =>
        RecruitmentCandidate.insertIfNew(
          RecruitmentCandidate(runId, PlayerId(pid), t0, CandidateOutcome.Invited, None, None, None)
        )
      }
      _ <- ZIO.foreachDiscard(deferred) { case (pid, _) =>
        RecruitmentCandidate.insertIfNew(
          RecruitmentCandidate(runId, PlayerId(pid), t0, CandidateOutcome.Deferred, None, None, None)
        )
      }
    } yield runId

  private def seedPlayer(pid: Long, name: String): RIO[PostgresClient, Unit] =
    Player.insertIfNew(Player(PlayerId(pid), t0, Username(name), PlayerStatusCategory.Active, None, t0)).unit

  private def testRecruitmentInvitedAndFound =
    test("GET recruitment invited/found split by outcome; 404 for unknown job") {
      for {
        _ <- seedRecruitmentRun(
          jobId = "rr-job-1",
          clubId = ClubId(200),
          invited = List((9001L, "alice")),
          deferred = List((9002L, "bob"))
        )
        invResp   <- JobRoutes.routes.runZIO(jsonRequest(Method.GET, "/api/jobs/rr-job-1/recruitment/invited"))
        invBody   <- invResp.body.asString
        foundResp <- JobRoutes.routes.runZIO(jsonRequest(Method.GET, "/api/jobs/rr-job-1/recruitment/found"))
        foundBody <- foundResp.body.asString
        missResp  <- JobRoutes.routes.runZIO(jsonRequest(Method.GET, "/api/jobs/no-such-job/recruitment/found"))
      } yield assertTrue(
        invResp.status == Status.Ok,
        invBody.fromJson[InvitedUsernames] == Right(InvitedUsernames(List("alice"))),
        foundResp.status == Status.Ok,
        foundBody.fromJson[InvitedUsernames] == Right(InvitedUsernames(List("bob"))),
        missResp.status == Status.NotFound
      )
    }

  private def testRecruitmentConfirmFlipsDeferred =
    test("POST recruitment confirm flips Deferred, records count, idempotent, 404 unknown") {
      for {
        runId <- seedRecruitmentRun(
          jobId = "rr-job-2",
          clubId = ClubId(200),
          invited = Nil,
          deferred = List((9101L, "carol"), (9102L, "dave"))
        )
        resp1    <- JobRoutes.routes.runZIO(jsonRequest(Method.POST, "/api/jobs/rr-job-2/recruitment/confirm"))
        body1    <- resp1.body.asString
        runAfter <- RecruitmentRun.selectId(runId)
        resp2    <- JobRoutes.routes.runZIO(jsonRequest(Method.POST, "/api/jobs/rr-job-2/recruitment/confirm"))
        body2    <- resp2.body.asString
        missResp <- JobRoutes.routes.runZIO(jsonRequest(Method.POST, "/api/jobs/no-such-job/recruitment/confirm"))
      } yield assertTrue(
        resp1.status == Status.Ok,
        body1.fromJson[ConfirmResult] == Right(ConfirmResult(2, List("carol", "dave"))),
        runAfter.exists(_.candidatesFound == 2),
        // Re-POST: nothing left to flip; count stays 2 and the same invited list comes back.
        body2.fromJson[ConfirmResult] == Right(ConfirmResult(0, List("carol", "dave"))),
        missResp.status == Status.NotFound
      )
    }

  // A run that invited `earlier` and left another player deferred, and an hour later the job `jobId`'s run under the
  // same criteria, which if `cumulative` counts from the start of `day`. Each test takes a day of its own, as such a
  // run counts all the club's invites in its period.
  private def seedAfterEarlierRun(
    jobId: String,
    day: Instant,
    cumulative: Boolean,
    earlier: (Long, String),
    invited: List[(Long, String)],
    deferred: List[(Long, String)]
  ): RIO[PostgresClient, RecruitmentRunId] =
    for {
      _          <- ensureClubs
      criteriaId <- seedNamedCriteria(ClubId(200), jobId, RecruitmentCriteria.defaultDaily)
      leftover = (earlier._1 + 5, s"left-${earlier._2}")
      _ <- seedRunUnder(
        criteriaId,
        s"$jobId-earlier",
        ClubId(200),
        day,
        countedFrom = None,
        List(earlier),
        List(leftover)
      )
      countedFrom = Option.when(cumulative)(day)
      runId <- seedRunUnder(criteriaId, jobId, ClubId(200), day.plusSeconds(3600), countedFrom, invited, deferred)
    } yield runId

  private def testRecruitmentConfirmCumulative =
    test("confirming a cumulative run returns the earlier invites too, and marks only its own") {
      for {
        runId <- seedAfterEarlierRun(
          jobId = "rr-job-5",
          day = t0.plus(1, ChronoUnit.DAYS),
          cumulative = true,
          earlier = (9301L, "early-e"),
          invited = Nil,
          deferred = List((9302L, "found-e"), (9303L, "found-f"))
        )
        response <- JobRoutes.routes.runZIO(jsonRequest(Method.POST, "/api/jobs/rr-job-5/recruitment/confirm"))
        body     <- response.body.asString
        run      <- RecruitmentRun.selectId(runId)
      } yield assertTrue(
        body.fromJson[ConfirmResult] == Right(ConfirmResult(2, List("early-e", "found-e", "found-f"))),
        run.exists(_.candidatesFound == 2)
      )
    }

  private def testRecruitmentInvitedCumulativeFoundNobody =
    test("the invited list of a cumulative run that found nobody is the earlier invites") {
      for {
        _ <- seedAfterEarlierRun(
          jobId = "rr-job-6",
          day = t0.plus(2, ChronoUnit.DAYS),
          cumulative = true,
          earlier = (9311L, "early-g"),
          invited = Nil,
          deferred = Nil
        )
        response <- JobRoutes.routes.runZIO(jsonRequest(Method.GET, "/api/jobs/rr-job-6/recruitment/invited"))
        body     <- response.body.asString
      } yield assertTrue(body.fromJson[InvitedUsernames] == Right(InvitedUsernames(List("early-g"))))
    }

  private def testRecruitmentOwnInvitesOnly =
    test("a run that isn't cumulative returns only its own invites, whatever else was invited that day") {
      for {
        _ <- seedAfterEarlierRun(
          jobId = "rr-job-7",
          day = t0.plus(3, ChronoUnit.DAYS),
          cumulative = false,
          earlier = (9321L, "early-h"),
          invited = List((9322L, "own-h")),
          deferred = List((9323L, "found-h"))
        )
        invited     <- JobRoutes.routes.runZIO(jsonRequest(Method.GET, "/api/jobs/rr-job-7/recruitment/invited"))
        invitedBody <- invited.body.asString
        confirm     <- JobRoutes.routes.runZIO(jsonRequest(Method.POST, "/api/jobs/rr-job-7/recruitment/confirm"))
        confirmBody <- confirm.body.asString
      } yield assertTrue(
        invitedBody.fromJson[InvitedUsernames] == Right(InvitedUsernames(List("own-h"))),
        confirmBody.fromJson[ConfirmResult] == Right(ConfirmResult(1, List("own-h", "found-h")))
      )
    }

  private def testRecruitmentReport = test("GET recruitment report by run id or club, by current or former name") {
    for {
      runId <- seedRecruitmentRun(
        jobId = "rr-job-3",
        clubId = ClubId(201),
        invited = List((9201L, "erin")),
        deferred = Nil
      )
      _ <- Club.upsert(Club(ClubId(202), t0, ClubSlug("empty-club"), "Empty Club", None, None, None, None))
      byRun <- JobRoutes.routes.runZIO(
        jsonRequest(Method.GET, s"/api/recruitment/runs/${RecruitmentRunId.unwrap(runId)}/report")
      )
      byRunB  <- byRun.body.asString
      latest  <- JobRoutes.routes.runZIO(jsonRequest(Method.GET, "/api/recruitment/latest/report?slug=other-club"))
      latestB <- latest.body.asString
      badId   <- JobRoutes.routes.runZIO(jsonRequest(Method.GET, "/api/recruitment/runs/not-a-number/report"))
      noRun   <- JobRoutes.routes.runZIO(jsonRequest(Method.GET, "/api/recruitment/runs/999999/report"))
      noClub  <- JobRoutes.routes.runZIO(jsonRequest(Method.GET, "/api/recruitment/latest/report?slug=ghost-club"))
      noClubB <- noClub.body.asString
      noRuns  <- JobRoutes.routes.runZIO(jsonRequest(Method.GET, "/api/recruitment/latest/report?slug=empty-club"))
      unnamed <- JobRoutes.routes.runZIO(jsonRequest(Method.GET, "/api/recruitment/latest/report"))
      _       <- ensureRenamedClub
      unrun   <- JobRoutes.routes.runZIO(jsonRequest(Method.GET, "/api/recruitment/latest/report?slug=renamed-from"))
      unrunB  <- unrun.body.asString
      _ <- seedRecruitmentRun(
        jobId = "rr-job-4",
        clubId = renamedClubId,
        invited = List((9202L, "fay")),
        deferred = Nil
      )
      former  <- JobRoutes.routes.runZIO(jsonRequest(Method.GET, "/api/recruitment/latest/report?slug=renamed-from"))
      formerB <- former.body.asString
    } yield assertTrue(
      byRun.status == Status.Ok,
      byRunB.fromJson[RecruitmentReport].map(_.usernames) == Right(List("erin")),
      // The run is seeded unfinished, so the report says so rather than give a completion time.
      byRunB.fromJson[RecruitmentReport].map(_.lines.take(1)) == Right(List(s"Recruitment run $runId")),
      byRunB.fromJson[RecruitmentReport].exists { r =>
        r.lines.contains("Completed: not finished") && r.lines.contains("Evaluated: 1 | Invited: 1")
      },
      latest.status == Status.Ok,
      latestB.fromJson[ClubResult[RecruitmentReport]].map(_.resultOption.map(_.usernames)) == Right(Some(List("erin"))),
      badId.status == Status.BadRequest,
      noRun.status == Status.NotFound,
      noClub.status == Status.Ok,
      noClubB.fromJson[ClubResult[RecruitmentReport]].map(_.resultOption) == Right(None),
      noRuns.status == Status.NotFound,
      unnamed.status == Status.BadRequest,
      // A failure past resolution carries no resolution, so it names the club the way it was asked for.
      unrun.status == Status.NotFound,
      unrunB.contains("renamed-from"),
      formerB.fromJson[ClubResult[RecruitmentReport]].map(_.resultOption.map(_.usernames)) == Right(Some(List("fay")))
    )
  }

  private def latestReport(params: String) =
    for {
      response <- JobRoutes.routes.runZIO(
        jsonRequest(Method.GET, s"/api/recruitment/latest/report?slug=test-club$params")
      )
      body <- response.body.asString
    } yield (response.status, body)

  private def testRecruitmentPeriodReport =
    test("the latest recruitment report takes a period, counted as a run's is, and a criteria name") {
      val day = t0.plus(10, ChronoUnit.DAYS)
      def names(answer: (Status, String)) =
        answer._2.fromJson[ClubResult[RecruitmentReport]].map(_.resultOption.map(_.usernames))
      for {
        _ <- seedAfterEarlierRun(
          jobId = "rr-job-8",
          day = day,
          cumulative = false,
          earlier = (9331L, "early-i"),
          invited = List((9332L, "own-i")),
          deferred = Nil
        )
        otherId <- seedNamedCriteria(ClubId(200), "rr-other", RecruitmentCriteria.defaultDaily)
        _ <- seedRunUnder(
          criteriaId = otherId,
          jobId = "rr-job-9",
          clubId = ClubId(200),
          startedAt = day.plusSeconds(7200),
          countedFrom = None,
          invited = List((9333L, "other-i")),
          deferred = Nil
        )
        // Two and a half hours after the first run, so the last two hours hold all but its invites.
        _          <- TestClock.setTime(day.plusSeconds(9000))
        plain      <- latestReport("")
        cumulative <- latestReport("&cumulative=true")
        hours      <- latestReport("&cumulative=true&lookbackHours=2")
        ofName     <- latestReport("&criteria=rr-job-8")
        ofNameDay  <- latestReport("&criteria=rr-job-8&cumulative=true")
        notPeriod  <- latestReport("&cumulative=false")
      } yield assertTrue(
        names(plain) == Right(Some(List("other-i"))),
        names(cumulative) == Right(Some(List("early-i", "own-i", "other-i"))),
        names(hours) == Right(Some(List("own-i", "other-i"))),
        names(ofName) == Right(Some(List("own-i"))),
        names(ofNameDay) == Right(Some(List("early-i", "own-i"))),
        notPeriod == plain
      )
    }

  private def testRecruitmentReportRefusals =
    test("a period that can't be read, and criteria with no such name or no runs, are refused, each saying why") {
      for {
        _        <- ensureClubs
        _        <- seedNamedCriteria(ClubId(200), "rr-unused", RecruitmentCriteria.defaultDaily)
        repeated <- latestReport("&lookbackHours=1&lookbackHours=2")
        wordy    <- latestReport("&lookbackHours=soon")
        zero     <- latestReport("&lookbackHours=0")
        perhaps  <- latestReport("&cumulative=perhaps")
        unknown  <- latestReport("&criteria=no-such")
        unused   <- latestReport("&criteria=rr-unused")
      } yield assertTrue(
        List(repeated, wordy, zero, perhaps).forall(_._1 == Status.BadRequest),
        repeated._2.contains("'lookbackHours' must be given only once"),
        wordy._2.contains("'lookbackHours' must be a whole number, got 'soon'"),
        zero._2.contains("'lookbackHours' must be at least 1 (got 0)"),
        perhaps._2.contains("'cumulative' must be true or false, got 'perhaps'"),
        unknown == (Status.NotFound, ErrorResponse("test-club has no criteria named \"no-such\"").toJson),
        unused._1 == Status.NotFound,
        unused._2.fromJson[ErrorResponse].exists(_.error.startsWith("No recruitment runs under \"rr-unused\" for "))
      )
    }

  private val deleteAllSchedules = TestDbCleanup.clearJobSchedules *> ensureManagedClubs

  private def suiteScheduleRoutes = suite("ScheduleRoutes")(
    testGetSchedulesReturnsEmptyList,
    testPostSchedulesCreatesSchedule,
    testGetSchedulesReturnsCreatedSchedule,
    testPutScheduleUpdates,
    testDeleteScheduleRemoves,
    testPostSchedulesInvalidKindReturns400,
    testPostSchedulesNonPositiveIntervalReturns400,
    testPostSchedulesUnknownClubCreatesNothing,
    testPostSchedulesValidatesBeforeResolving,
    testPostSchedulesByFormerName,
    testPutScheduleNonPositiveIntervalReturns400,
    testPutScheduleUnknownIdReturns404,
    testPostCronScheduleCreates,
    testPostCronInvalidExprReturns400,
    testPostCronInvalidTimezoneReturns400,
    testPostBothTriggersReturns400,
    testPostCronMissingExprReturns400,
    testPostSchedulesIntervalOverflowReturns400,
    testScheduleWritesAskForRecheck,
    testPostSchedulesStoresDecodableParams,
    testPostSchedulesUndecodableParamsReturns400,
    testPostSchedulesUnknownKeyReturns400,
    testPostSchedulesUnrunnableParamsReturns400,
    testPostSchedulesStatsReturns400,
    testPostSchedulesChecksParamsBeforeResolving,
    testPutScheduleUndecodableParamsReturns400,
    testPutScheduleUnknownKeyReturns400,
    testPutScheduleRefusesToLeaveUnrunnableEnabled,
    testPutScheduleRefusesToEnableUnrunnable,
    testPutScheduleDisablesUnrunnable,
    testPutScheduleRepairsUnrunnableParams,
    testPutScheduleRefusesUnrunnableParamsWhileDisabling,
    testPutScheduleRefusesToEnableWithoutClub,
    testPutScheduleRefusesToEnableClublessWithClub,
    testPutScheduleRefusesToLeaveUnreadableTriggerEnabled,
    testPutScheduleRepairsUnreadableCron,
    testPutScheduleDisablesMisfitOrUnreadable,
    testPostSchedulesClubKindWithoutClubReturns400,
    testPostSchedulesClublessKindWithClubReturns400,
    testPostSchedulesUnmanagedClubReturns409,
    testPostSchedulesDuplicateClublessReturns409,
    testPostSchedulesDuplicateForClubReturns409,
    testPostSchedulesDuplicateOfDisabledReturns409,
    testPostSchedulesDuplicateAsksForRecheck
  )

  // `params` is JSON carried in a JSON string, so it is encoded as one.
  private def intervalWithParams(kind: String, club: String, params: String): String =
    s"""{"kind":"$kind","club":$club,"intervalHours":24,"params":${params.toJson}}"""

  private def testPostSchedulesStoresDecodableParams =
    test("POST /api/schedules stores params its kind's options decode") {
      val params = """{"refresh":true}"""
      for {
        _ <- deleteAllSchedules
        response <- ScheduleRoutes.routes.runZIO(
          jsonRequest(Method.POST, "/api/schedules", intervalWithParams("History", testClub, params))
        )
        all <- JobSchedule.selectAll
      } yield assertTrue(response.status == Status.Created, all.map(_.params) == List(Some(params)))
    }

  private val formerName = """{"kind":"by_slug","slug":"renamed-from"}"""

  private def postRefused(body: String) =
    for {
      _        <- deleteAllSchedules
      response <- ScheduleRoutes.routes.runZIO(jsonRequest(Method.POST, "/api/schedules", body))
      all      <- JobSchedule.selectAll
    } yield assertTrue(response.status == Status.BadRequest, all.isEmpty)

  // Resolving a former name asks Chess.com who holds it now; the dummy client fails, which the resolver logs.
  private val upstreamAsks = ZTestLogger.logOutput.map(_.count(_.message().contains("Upstream check")))

  // A request that will be refused must not get that far.
  private def postRefusedBeforeResolving(body: String) =
    for {
      _       <- ensureRenamedClub
      before  <- upstreamAsks
      refused <- postRefused(body)
      after   <- upstreamAsks
    } yield refused && assertTrue(after == before)

  // A request body pasted whole into params is the likely mistake; stored, it would never fire (#547).
  private def testPostSchedulesUndecodableParamsReturns400 =
    test("POST /api/schedules refuses params its kind's options can't decode, and stores nothing") {
      postRefused(intervalWithParams("Membership", testClub, """{"options":{}}"""))
    }

  private def testPostSchedulesUnrunnableParamsReturns400 =
    test("POST /api/schedules refuses params that decode but the scheduler couldn't run: a target of 0") {
      postRefused(intervalWithParams("Recruitment", testClub, """{"target":0}"""))
    }

  // Dropped, the misspelt key would leave the schedule on its default, unsaid.
  private def testPostSchedulesUnknownKeyReturns400 =
    test("POST /api/schedules refuses a misspelt key, and stores nothing") {
      postRefused(s"""{"kind":"Membership","club":$testClub,"intervalHours":24,"misfires":"skip"}""")
    }

  private def testPutScheduleUnknownKeyReturns400 =
    test("PUT /api/schedules/:id refuses a misspelt key, and changes nothing") {
      val existing = every24h(JobKind.ClubData, None, enabled = true)
      putOn(existing, """{"intervalHours":48,"enable":false}""").map { outcome =>
        assertTrue(outcome.status == Status.BadRequest, outcome.row == existing.copy(id = outcome.row.id))
      }
    }

  // A job kind until #506, when `GET /api/stats` replaced it.
  private def testPostSchedulesStatsReturns400 = test("a schedule of kind Stats is refused") {
    postRefused(s"""{"kind":"Stats","club":$testClub,"intervalHours":24}""")
  }

  private def testPostSchedulesChecksParamsBeforeResolving =
    test("POST /api/schedules refuses bad params before it resolves the club, so Chess.com is not asked") {
      postRefusedBeforeResolving(intervalWithParams("Membership", formerName, "{not-json"))
    }

  // Stored, it would record a failed run at every fire (#551).
  private def testPostSchedulesClubKindWithoutClubReturns400 =
    test("POST /api/schedules refuses a club-scoped kind with no club, and stores nothing") {
      postRefused("""{"kind":"Membership","intervalHours":24}""")
    }

  private def testPostSchedulesClublessKindWithClubReturns400 =
    test("POST /api/schedules refuses a clubless kind given a club, before resolving it, and stores nothing") {
      postRefusedBeforeResolving(s"""{"kind":"ClubData","club":$formerName,"intervalHours":24}""")
    }

  private def testPostSchedulesUnmanagedClubReturns409 =
    test("POST /api/schedules refuses a club that is not managed, and stores nothing") {
      for {
        _ <- deleteAllSchedules
        _ <- unmanageClubs
        response <- ScheduleRoutes.routes.runZIO(
          jsonRequest(Method.POST, "/api/schedules", s"""{"kind":"History","club":$testClub,"intervalHours":24}""")
        )
        answer <- response.body.asString
        all    <- JobSchedule.selectAll
      } yield assertTrue(
        response.status == Status.Conflict,
        answer.fromJson[ErrorResponse].map(_.error) ==
          Right("Club test-club is not managed; add it with 'ccas club add test-club'"),
        all.isEmpty
      )
    }

  // Stores `existing`, posts `body`, and expects a 409 that leaves `existing` as the only schedule. `message` builds
  // the whole refusal from the id `existing` got.
  private def postDuplicate(existing: JobSchedule, body: String)(message: Long => String) =
    for {
      _        <- deleteAllSchedules
      id       <- JobSchedule.insert(existing)
      response <- ScheduleRoutes.routes.runZIO(jsonRequest(Method.POST, "/api/schedules", body))
      answer   <- response.body.asString
      all      <- JobSchedule.selectAll
    } yield assertTrue(
      response.status == Status.Conflict,
      answer.fromJson[ErrorResponse].map(_.error) == Right(message(id)),
      all == List(existing.copy(id = id))
    )

  private def every24h(kind: JobKind, clubIdOption: Option[ClubId], enabled: Boolean): JobSchedule =
    JobSchedule.interval(
      id = 0L,
      kind = kind,
      clubIdOption = clubIdOption,
      params = None,
      intervalHours = 24,
      enabled = enabled,
      lastRunAt = None
    )

  // A clubless kind's second row was stored, and its sweep ran twice (#552). The existing schedule is an interval one
  // and the new one a cron, which a PUT can't turn it into, so the refusal doesn't suggest one.
  private def testPostSchedulesDuplicateClublessReturns409 =
    test("POST /api/schedules answers 409 for a clubless kind that has a schedule, naming it, and stores nothing") {
      postDuplicate(
        every24h(JobKind.ClubData, None, enabled = true),
        """{"kind":"ClubData","triggerType":"cron","cron":"0 9 * * MON"}"""
      ) { id =>
        s"a ClubData schedule already exists (id $id); remove it and add the new one"
      }
    }

  // A new interval schedule is due at once, which for a sweep is worth knowing before removing the old one.
  private def testPostSchedulesDuplicateForClubReturns409 =
    test("POST /api/schedules answers 409 for a kind and club that have a schedule, naming both") {
      postDuplicate(
        every24h(JobKind.Membership, Some(ClubId(200)), enabled = true),
        s"""{"kind":"Membership","club":$testClub,"intervalHours":12}"""
      ) { id =>
        s"a Membership schedule for test-club already exists (id $id); change it with PUT /api/schedules/$id, " +
          "or remove it and add the new one, which runs at the scheduler's next check"
      }
    }

  private def testPostSchedulesDuplicateOfDisabledReturns409 =
    test("POST /api/schedules says when the schedule that exists is disabled") {
      postDuplicate(
        every24h(JobKind.Membership, Some(ClubId(200)), enabled = false),
        s"""{"kind":"Membership","club":$testClub,"intervalHours":12}"""
      ) { id =>
        s"a Membership schedule for test-club already exists (id $id, disabled); change it with " +
          s"PUT /api/schedules/$id, or remove it and add the new one, which runs at the scheduler's next check"
      }
    }

  private def testPostSchedulesDuplicateAsksForRecheck =
    test("POST /api/schedules asks for a recheck even when refused, as a retried insert may have stored the row") {
      for {
        _      <- deleteAllSchedules
        _      <- JobSchedule.insert(every24h(JobKind.ClubData, None, enabled = true))
        before <- rechecks
        response <- ScheduleRoutes.routes.runZIO(
          jsonRequest(Method.POST, "/api/schedules", """{"kind":"ClubData","intervalHours":24}""")
        )
        after <- rechecks
      } yield assertTrue(response.status == Status.Conflict, after == before + 1)
    }

  private def testPutScheduleUndecodableParamsReturns400 =
    test("PUT /api/schedules/:id refuses params its kind's options can't decode, and keeps the stored ones") {
      val params         = """{"refresh":true}"""
      val clubDataParams = """{"minAgeHours":24}"""
      for {
        _ <- deleteAllSchedules
        created <- ScheduleRoutes.routes.runZIO(
          jsonRequest(Method.POST, "/api/schedules", intervalWithParams("History", testClub, params))
        )
        id <- JobSchedule.selectAll.map(_.head.id)
        response <- ScheduleRoutes.routes.runZIO(
          jsonRequest(Method.PUT, s"/api/schedules/$id", s"""{"params":${clubDataParams.toJson}}""")
        )
        all <- JobSchedule.selectAll
      } yield assertTrue(
        created.status == Status.Created,
        response.status == Status.BadRequest,
        all.map(_.params) == List(Some(params))
      )
    }

  // A negative minAgeHours, refused since #555, as a row written before it would hold. The API won't store it now.
  private val unrunnableParams = """{"minAgeHours":-1}"""
  private val repairedParams   = """{"minAgeHours":24}"""

  private case class PutOutcome(status: Status, answer: String, row: JobSchedule)

  private def putOnUnrunnable(enabled: Boolean, body: String) =
    putOn(every24h(JobKind.ClubData, None, enabled).copy(params = Some(unrunnableParams)), body)

  // Stores `existing`, sends `body` to its PUT, and reads the row back as the PUT left it.
  private def putOn(existing: JobSchedule, body: String) =
    for {
      _        <- deleteAllSchedules
      id       <- JobSchedule.insert(existing)
      response <- ScheduleRoutes.routes.runZIO(jsonRequest(Method.PUT, s"/api/schedules/$id", body))
      answer   <- response.body.asString
      row      <- JobSchedule.selectId(id).someOrFail(new Exception(s"schedule $id vanished"))
    } yield PutOutcome(response.status, answer, row)

  private def testPutScheduleRefusesToLeaveUnrunnableEnabled =
    test("PUT /api/schedules/:id refuses to leave a schedule enabled on stored params the scheduler can't run") {
      putOnUnrunnable(enabled = true, """{"intervalHours":12}""").map { outcome =>
        assertTrue(
          outcome.status == Status.BadRequest,
          outcome.answer.contains("the stored ClubData params can't run (send new params, or"),
          outcome.row.intervalHours.contains(24.toShort),
          outcome.row.enabled
        )
      }
    }

  private def testPutScheduleRefusesToEnableUnrunnable =
    test("PUT /api/schedules/:id refuses to enable a schedule whose stored params the scheduler can't run") {
      putOnUnrunnable(enabled = false, """{"enabled":true}""").map { outcome =>
        assertTrue(
          outcome.status == Status.BadRequest,
          outcome.answer.contains("so it stays disabled"),
          !outcome.row.enabled
        )
      }
    }

  private def testPutScheduleDisablesUnrunnable =
    test("PUT /api/schedules/:id disables a schedule whose stored params the scheduler can't run") {
      putOnUnrunnable(enabled = true, """{"enabled":false}""").map { outcome =>
        assertTrue(outcome.status == Status.Ok, !outcome.row.enabled)
      }
    }

  private def testPutScheduleRepairsUnrunnableParams =
    test("PUT /api/schedules/:id repairs a schedule's unrunnable params by replacing them") {
      putOnUnrunnable(enabled = true, s"""{"params":${repairedParams.toJson}}""").map { outcome =>
        assertTrue(outcome.status == Status.Ok, outcome.row.params.contains(repairedParams))
      }
    }

  private def testPutScheduleRefusesUnrunnableParamsWhileDisabling =
    test("PUT /api/schedules/:id refuses unrunnable params even while disabling") {
      putOnUnrunnable(enabled = true, s"""{"params":${unrunnableParams.toJson},"enabled":false}""").map { outcome =>
        assertTrue(outcome.status == Status.BadRequest, outcome.row.enabled)
      }
    }

  // Rows only SQL can write, or a build before #551 did.
  private def membershipWithoutClub(enabled: Boolean) = every24h(JobKind.Membership, None, enabled)
  private def clubDataWithClub(enabled: Boolean)      = every24h(JobKind.ClubData, Some(ClubId(200)), enabled)

  private def weekly(cronExpr: String, timezone: String, enabled: Boolean): JobSchedule =
    JobSchedule.cron(
      id = 0L,
      kind = JobKind.ClubData,
      clubIdOption = None,
      params = None,
      cronExpr = cronExpr,
      timezone = timezone,
      misfire = MisfirePolicy.Skip,
      enabled = enabled,
      lastRunAt = Some(t0)
    )
  private def unreadableCron(enabled: Boolean) = weekly("0 99 9 ? * MON", "UTC", enabled)
  private def unreadableZone(enabled: Boolean) = weekly("0 0 9 ? * MON", "Mars/Phobos", enabled)

  private def testPutScheduleRefusesToEnableWithoutClub =
    test("PUT /api/schedules/:id refuses to enable a club-scoped schedule that has no club") {
      putOn(membershipWithoutClub(enabled = false), """{"enabled":true}""").map { outcome =>
        assertTrue(
          outcome.status == Status.BadRequest,
          outcome.answer.fromJson[ErrorResponse].map(_.error) == Right(
            "a Membership schedule needs a club; an update can't change a schedule's club, so remove schedule " +
              s"${outcome.row.id} and add it again"
          ),
          !outcome.row.enabled
        )
      }
    }

  private def testPutScheduleRefusesToEnableClublessWithClub =
    test("PUT /api/schedules/:id refuses to enable a clubless schedule that has a club") {
      putOn(clubDataWithClub(enabled = false), """{"enabled":true}""").map { outcome =>
        assertTrue(
          outcome.status == Status.BadRequest,
          outcome.answer.contains("a ClubData schedule takes no club"),
          !outcome.row.enabled
        )
      }
    }

  private def testPutScheduleRefusesToLeaveUnreadableTriggerEnabled =
    test("PUT /api/schedules/:id refuses to leave a schedule enabled on a cron or timezone the scheduler can't read") {
      for {
        cron <- putOn(unreadableCron(enabled = true), """{"misfire":"catch_up"}""")
        zone <- putOn(unreadableZone(enabled = false), """{"enabled":true}""")
      } yield assertTrue(
        cron.status == Status.BadRequest,
        cron.answer.fromJson[ErrorResponse].exists(
          _.error.endsWith("new cron or timezone, or send \"enabled\": false")
        ),
        !cron.answer.contains("cron4s"),
        cron.row.misfirePolicy.contains(MisfirePolicy.Skip),
        zone.status == Status.BadRequest,
        zone.answer.fromJson[ErrorResponse].exists(_.error.endsWith("send a new cron or timezone")),
        zone.answer.contains("Mars/Phobos"),
        !zone.row.enabled
      )
    }

  private def testPutScheduleRepairsUnreadableCron =
    test("PUT /api/schedules/:id repairs an unreadable stored cron by replacing it") {
      putOn(unreadableCron(enabled = false), """{"cron":"0 9 * * MON","enabled":true}""").map { outcome =>
        assertTrue(outcome.status == Status.Ok, outcome.row.enabled, outcome.row.cronExpr.contains("0 0 9 ? * MON"))
      }
    }

  private def testPutScheduleDisablesMisfitOrUnreadable =
    test("PUT /api/schedules/:id disables a schedule whose stored club or trigger can't run") {
      val stored = List(membershipWithoutClub, clubDataWithClub, unreadableCron, unreadableZone).map(_(true))
      // New params are checked even then, and nothing else is.
      val bodies = List("""{"enabled":false}""", """{"enabled":false,"params":"{}"}""")
      ZIO.foreach(stored)(row => ZIO.foreach(bodies)(putOn(row, _))).map { outcomes =>
        assertTrue(outcomes.flatten.forall(outcome => outcome.status == Status.Ok && !outcome.row.enabled))
      }
    }

  private def testScheduleWritesAskForRecheck =
    test("POST, PUT and DELETE /api/schedules each ask the scheduler to recheck") {
      for {
        _      <- deleteAllSchedules
        before <- rechecks
        _ <- ScheduleRoutes.routes.runZIO(
          jsonRequest(Method.POST, "/api/schedules", s"""{"kind":"Recruitment","club":$testClub,"intervalHours":24}""")
        )
        afterPost <- rechecks
        listResp  <- ScheduleRoutes.routes.runZIO(jsonRequest(Method.GET, "/api/schedules"))
        id        <- listResp.body.asString.map(extractFirstId)
        _ <- ScheduleRoutes.routes.runZIO(jsonRequest(Method.PUT, s"/api/schedules/$id", """{"enabled":false}"""))
        afterPut <- rechecks
        _        <- ScheduleRoutes.routes.runZIO(jsonRequest(Method.DELETE, s"/api/schedules/$id"))
        afterDel <- rechecks
      } yield assertTrue(afterPost == before + 1, afterPut == before + 2, afterDel == before + 3)
    }

  private def testGetSchedulesReturnsEmptyList = test("GET /api/schedules returns empty list") {
    for {
      _        <- deleteAllSchedules
      response <- ScheduleRoutes.routes.runZIO(jsonRequest(Method.GET, "/api/schedules"))
      body     <- response.body.asString
    } yield assertTrue(
      response.status == Status.Ok,
      body == "[]"
    )
  }

  private def testPostSchedulesCreatesSchedule = test("POST /api/schedules creates schedule") {
    for {
      _ <- deleteAllSchedules
      response <- ScheduleRoutes.routes.runZIO(
        jsonRequest(
          method = Method.POST,
          path = "/api/schedules",
          body = s"""{"kind":"Recruitment","club":$testClub,"intervalHours":24}"""
        )
      )
      body <- response.body.asString
    } yield assertTrue(
      response.status == Status.Created,
      body.contains("Recruitment"),
      body.contains("200") // clubId
    )
  }

  private def testGetSchedulesReturnsCreatedSchedule = test("GET /api/schedules returns created schedule") {
    for {
      response <- ScheduleRoutes.routes.runZIO(jsonRequest(Method.GET, "/api/schedules"))
      body     <- response.body.asString
    } yield assertTrue(
      response.status == Status.Ok,
      body.contains("Recruitment")
    )
  }

  private def testPutScheduleUpdates = test("PUT /api/schedules/:id updates") {
    for {
      // Get existing schedule id
      listResp <- ScheduleRoutes.routes.runZIO(jsonRequest(Method.GET, "/api/schedules"))
      listBody <- listResp.body.asString
      id = extractFirstId(listBody)
      response <- ScheduleRoutes.routes.runZIO(
        jsonRequest(Method.PUT, s"/api/schedules/$id", """{"intervalHours":48,"enabled":false}""")
      )
      body <- response.body.asString
    } yield assertTrue(
      response.status == Status.Ok,
      body.contains("48"),
      body.contains("false")
    )
  }

  private def testDeleteScheduleRemoves = test("DELETE /api/schedules/:id removes") {
    for {
      listResp <- ScheduleRoutes.routes.runZIO(jsonRequest(Method.GET, "/api/schedules"))
      listBody <- listResp.body.asString
      id = extractFirstId(listBody)
      response <- ScheduleRoutes.routes.runZIO(jsonRequest(Method.DELETE, s"/api/schedules/$id"))
    } yield assertTrue(response.status == Status.NoContent)
  }

  private def testPostSchedulesInvalidKindReturns400 = test("POST /api/schedules with invalid kind returns 400") {
    for {
      response <- ScheduleRoutes.routes.runZIO(
        jsonRequest(Method.POST, "/api/schedules", """{"kind":"InvalidKind","intervalHours":24}""")
      )
    } yield assertTrue(response.status == Status.BadRequest)
  }

  private def testPostSchedulesNonPositiveIntervalReturns400 =
    test("POST /api/schedules with non-positive intervalHours returns 400") {
      for {
        response <- ScheduleRoutes.routes.runZIO(
          jsonRequest(Method.POST, "/api/schedules", s"""{"kind":"Recruitment","club":$testClub,"intervalHours":0}""")
        )
      } yield assertTrue(response.status == Status.BadRequest)
    }

  private def testPostSchedulesUnknownClubCreatesNothing =
    test("POST /api/schedules for a club never ingested creates nothing, and answers with the resolution") {
      val body     = """{"kind":"Recruitment","club":{"kind":"by_slug","slug":"no-such-club"},"intervalHours":24}"""
      val notLocal = ClubResolution.NotLocal(ClubQuery.BySlug(ClubSlug("no-such-club")))
      for {
        _        <- deleteAllSchedules
        response <- ScheduleRoutes.routes.runZIO(jsonRequest(Method.POST, "/api/schedules", body))
        created  <- response.body.asString.map(_.fromJson[ScheduleRoutes.CreateScheduleResponse])
        all      <- JobSchedule.selectAll
      } yield assertTrue(
        response.status == Status.Ok,
        created.exists(_.scheduleOption.isEmpty),
        created.exists(_.resolutionOption.contains(notLocal)),
        all.isEmpty
      )
    }

  // Resolving may ask Chess.com and record what it answers, so a request that will be refused must not get that far.
  private def testPostSchedulesValidatesBeforeResolving =
    test("POST /api/schedules refuses a bad trigger before it resolves the club") {
      val body = """{"kind":"Recruitment","club":{"kind":"by_slug","slug":"no-such-club"},"intervalHours":0}"""
      for {
        response <- ScheduleRoutes.routes.runZIO(jsonRequest(Method.POST, "/api/schedules", body))
      } yield assertTrue(response.status == Status.BadRequest)
    }

  private def testPostSchedulesByFormerName =
    test("POST /api/schedules by a former name schedules the club that holds it now (#254)") {
      val body = """{"kind":"Membership","club":{"kind":"by_slug","slug":"renamed-from"},"intervalHours":24}"""
      for {
        _        <- deleteAllSchedules
        _        <- ensureRenamedClub
        _        <- ManagedClub.markManaged(renamedClubId, t0)
        response <- ScheduleRoutes.routes.runZIO(jsonRequest(Method.POST, "/api/schedules", body))
        all      <- JobSchedule.selectAll
      } yield assertTrue(response.status == Status.Created, all.map(_.clubIdOption) == List(Some(renamedClubId)))
    }

  private def testPutScheduleNonPositiveIntervalReturns400 =
    test("PUT /api/schedules/:id with non-positive intervalHours returns 400") {
      for {
        _ <- deleteAllSchedules
        createResp <- ScheduleRoutes.routes.runZIO(
          jsonRequest(Method.POST, "/api/schedules", s"""{"kind":"Recruitment","club":$testClub,"intervalHours":24}""")
        )
        listResp <- ScheduleRoutes.routes.runZIO(jsonRequest(Method.GET, "/api/schedules"))
        listBody <- listResp.body.asString
        id = extractFirstId(listBody)
        response <- ScheduleRoutes.routes.runZIO(
          jsonRequest(Method.PUT, s"/api/schedules/$id", """{"intervalHours":-1}""")
        )
      } yield assertTrue(createResp.status == Status.Created, response.status == Status.BadRequest)
    }

  private def testPutScheduleUnknownIdReturns404 = test("PUT /api/schedules with unknown id returns 404") {
    for {
      response <- ScheduleRoutes.routes.runZIO(
        jsonRequest(Method.PUT, "/api/schedules/999999", """{"enabled":false}""")
      )
    } yield assertTrue(response.status == Status.NotFound)
  }

  private def testPostCronScheduleCreates = test("POST /api/schedules creates a cron schedule") {
    for {
      _ <- deleteAllSchedules
      response <- ScheduleRoutes.routes.runZIO(
        jsonRequest(
          method = Method.POST,
          path = "/api/schedules",
          body =
            """{"kind":"ClubData","triggerType":"cron","cron":"0 9 * * MON","timezone":"Europe/London","misfire":"catch_up"}"""
        )
      )
      body <- response.body.asString
    } yield assertTrue(
      response.status == Status.Created,
      body.contains("\"triggerType\":\"cron\""),
      body.contains("Europe/London"),
      body.contains("catch_up"),
      body.contains("0 9 * * MON") // de-normalised back to the 5-field input the user typed (seconds dropped, ? -> *)
    )
  }

  private def testPostCronInvalidExprReturns400 = test("POST /api/schedules with an invalid cron returns 400") {
    for {
      response <- ScheduleRoutes.routes.runZIO(
        jsonRequest(Method.POST, "/api/schedules", """{"kind":"ClubData","triggerType":"cron","cron":"99 9 * * *"}""")
      )
    } yield assertTrue(response.status == Status.BadRequest)
  }

  private def testPostCronInvalidTimezoneReturns400 = test("POST /api/schedules with a bad timezone returns 400") {
    for {
      response <- ScheduleRoutes.routes.runZIO(
        jsonRequest(
          method = Method.POST,
          path = "/api/schedules",
          body = """{"kind":"ClubData","triggerType":"cron","cron":"0 9 * * *","timezone":"Mars/Phobos"}"""
        )
      )
    } yield assertTrue(response.status == Status.BadRequest)
  }

  private def testPostBothTriggersReturns400 = test("POST /api/schedules with both intervalHours and cron returns 400") {
    for {
      response <- ScheduleRoutes.routes.runZIO(
        jsonRequest(
          method = Method.POST,
          path = "/api/schedules",
          body = """{"kind":"ClubData","triggerType":"cron","intervalHours":24,"cron":"0 9 * * *"}"""
        )
      )
    } yield assertTrue(response.status == Status.BadRequest)
  }

  private def testPostCronMissingExprReturns400 =
    test("POST /api/schedules cron trigger without a cron expression returns 400") {
      for {
        response <- ScheduleRoutes.routes.runZIO(
          jsonRequest(Method.POST, "/api/schedules", """{"kind":"ClubData","triggerType":"cron","timezone":"UTC"}""")
        )
      } yield assertTrue(response.status == Status.BadRequest)
    }

  private def testPostSchedulesIntervalOverflowReturns400 =
    test("POST /api/schedules with intervalHours above SMALLINT returns 400") {
      for {
        response <- ScheduleRoutes.routes.runZIO(
          jsonRequest(
            method = Method.POST,
            path = "/api/schedules",
            body = s"""{"kind":"Recruitment","club":$testClub,"intervalHours":40000}"""
          )
        )
      } yield assertTrue(response.status == Status.BadRequest)
    }

  // ==========================================================================
  // Suite: RecruitmentCriteriaRoutes
  // ==========================================================================

  private def suiteRecruitmentCriteriaRoutes = suite("RecruitmentCriteriaRoutes")(
    testCriteriaAcrossNames,
    testCriteriaRecap,
    testCriteriaUnknownName,
    testCriteriaUnknownClub,
    testCriteriaValidatesBeforeResolving,
    testCriteriaUnknownSetting,
    testCriteriaSettingOutsideCriteria
  )

  private def testCriteriaValidatesBeforeResolving =
    test("criteria with a blank alias are refused before the club resolves") {
      val criteria = CriteriaSpec.fromCriteria(RecruitmentCriteria.defaultDaily).toJson
      val body     = s"""{"club":{"kind":"by_slug","slug":"no-such-club"},"alias":"  ","criteria":$criteria}"""
      for {
        resp <- RecruitmentCriteriaRoutes.routes.runZIO(jsonRequest(Method.POST, "/api/recruitment-criteria", body))
      } yield assertTrue(resp.status == Status.BadRequest)
    }

  private def testCriteriaUnknownSetting =
    test("criteria with a misspelt setting are refused before the club resolves, and nothing is stored") {
      val criteria = CriteriaSpec.fromCriteria(RecruitmentCriteria.defaultDaily).toJson
        .replace("daysSinceLastInvited", "daysSinceLastInvite")
      val body = s"""{"club":$formerName,"alias":"misspelt","criteria":$criteria}"""
      for {
        _      <- ensureRenamedClub
        before <- upstreamAsks
        resp   <- RecruitmentCriteriaRoutes.routes.runZIO(jsonRequest(Method.POST, "/api/recruitment-criteria", body))
        answer <- resp.body.asString
        after  <- upstreamAsks
        stored <- RecruitmentAlias.selectLatest(renamedClubId, "misspelt")
      } yield assertTrue(
        resp.status == Status.BadRequest,
        answer.contains(".criteria(unknown setting: daysSinceLastInvite)"),
        after == before,
        stored.isEmpty
      )
    }

  private def testCriteriaSettingOutsideCriteria =
    test("a criteria setting put beside the criteria, not in them, is refused, and nothing is stored") {
      val criteria = CriteriaSpec.fromCriteria(RecruitmentCriteria.defaultDaily).toJson
      val club     = s"""{"kind":"by_id","clubId":$renamedClubId}"""
      val body     = s"""{"club":$club,"alias":"beside","maxClubs":20,"criteria":$criteria}"""
      for {
        _      <- ensureRenamedClub
        resp   <- RecruitmentCriteriaRoutes.routes.runZIO(jsonRequest(Method.POST, "/api/recruitment-criteria", body))
        stored <- RecruitmentAlias.selectLatest(renamedClubId, "beside")
      } yield assertTrue(resp.status == Status.BadRequest, stored.isEmpty)
    }

  private def testCriteriaAcrossNames =
    test("criteria set under a former name read back by id and by the current name (#254)") {
      val criteria = CriteriaSpec.fromCriteria(RecruitmentCriteria.defaultDaily).toJson
      val club     = """{"kind":"by_slug","slug":"renamed-from"}"""
      val body     = s"""{"club":$club,"alias":"across-names","criteria":$criteria}"""
      val renamed  = ClubResolution.Renamed(NamedClub(renamedClubId, ClubSlug("renamed-to")), ClubSlug("renamed-from"))
      for {
        _   <- ensureRenamedClub
        set <- RecruitmentCriteriaRoutes.routes.runZIO(jsonRequest(Method.POST, "/api/recruitment-criteria", body))
        show <- RecruitmentCriteriaRoutes.routes.runZIO(
          jsonRequest(Method.GET, s"/api/recruitment-criteria/across-names?clubId=$renamedClubId")
        )
        list <- RecruitmentCriteriaRoutes.routes.runZIO(
          jsonRequest(Method.GET, "/api/recruitment-criteria?slug=renamed-to")
        )
        setResult  <- set.body.asString.map(_.fromJson[ClubResult[RecruitmentCriteriaRoutes.SetCriteriaResponse]])
        showResult <- show.body.asString.map(_.fromJson[ClubResult[RecruitmentCriteriaRoutes.CriteriaView]])
        listResult <- list.body.asString.map(_.fromJson[ClubResult[List[RecruitmentCriteriaRoutes.AliasSummary]]])
      } yield assertTrue(
        setResult.exists(r => r.resolution == renamed && r.resultOption.isDefined),
        showResult.exists(
          _.resultOption.map(_.criteria).contains(CriteriaSpec.fromCriteria(RecruitmentCriteria.defaultDaily))
        ),
        listResult.exists(_.resultOption.exists(_.map(_.alias) == List("across-names")))
      )
    }

  private def testCriteriaRecap =
    test("reading a club's named criteria answers their version and the recap") {
      val criteria = CriteriaSpec.fromCriteria(RecruitmentCriteria.defaultDaily).toJson
      val body     = s"""{"club":{"kind":"by_id","clubId":$renamedClubId},"alias":"two words","criteria":$criteria}"""
      for {
        _     <- ensureRenamedClub
        set   <- RecruitmentCriteriaRoutes.routes.runZIO(jsonRequest(Method.POST, "/api/recruitment-criteria", body))
        today <- Clock.instant.map(_.atOffset(ZoneOffset.UTC).toLocalDate)
        show <- RecruitmentCriteriaRoutes.routes.runZIO(
          jsonRequest(Method.GET, s"/api/recruitment-criteria/two%20words?clubId=$renamedClubId")
        )
        setResult <- set.body.asString.map(_.fromJson[ClubResult[RecruitmentCriteriaRoutes.SetCriteriaResponse]])
        view      <- show.body.asString.map(_.fromJson[ClubResult[RecruitmentCriteriaRoutes.CriteriaView]])
        shown = view.toOption.flatMap(_.resultOption)
        recap = shown.map(_.recap).getOrElse(Nil)
      } yield assertTrue(
        shown.flatMap(_.criteriaIdOption) == setResult.toOption.flatMap(_.resultOption).map(_.criteriaId),
        recap.headOption.exists(_.startsWith(s"renamed-to's criteria \"two words\", version of $today ")),
        recap.headOption.exists(_.endsWith(" UTC:")),
        recap.exists(_.startsWith("  dailyMinElo ")),
        !recap.exists(_.contains("criteria_id"))
      )
    }

  private def testCriteriaUnknownName =
    test("criteria the club has no set of are reported by name, in the operator's words") {
      for {
        _ <- ensureRenamedClub
        show <- RecruitmentCriteriaRoutes.routes.runZIO(
          jsonRequest(Method.GET, s"/api/recruitment-criteria/nope?clubId=$renamedClubId")
        )
        body <- show.body.asString
      } yield assertTrue(
        show.status == Status.NotFound,
        body.fromJson[ErrorResponse] == Right(ErrorResponse("renamed-to has no criteria named \"nope\""))
      )
    }

  private def testCriteriaUnknownClub = test("criteria for a club never ingested answer with no result") {
    for {
      resp <- RecruitmentCriteriaRoutes.routes.runZIO(
        jsonRequest(Method.GET, "/api/recruitment-criteria?slug=no-such-club")
      )
      body <- resp.body.asString
    } yield assertTrue(
      resp.status == Status.Ok,
      body.fromJson[ClubResult[List[RecruitmentCriteriaRoutes.AliasSummary]]].map(_.resultOption) == Right(None)
    )
  }

  // ==========================================================================
  // Suite: ClubRoutes
  // ==========================================================================

  private def suiteClubRoutes = suite("ClubRoutes")(
    testClubsListsNamedSorted,
    testClubsResponseWireShape,
    testResolveByIdOrName,
    testResolveFormerName,
    testResolveAsksChessCom,
    testResolveUnknownClub,
    testResolveNeedsOneClub
  )

  // ==========================================================================
  // Suite: ManagedClubRoutes
  // ==========================================================================

  private val resetManaged =
    PostgresClient.connectZIO(sql"DELETE FROM managed_club".update.run()) *> ensureClubs

  private val markTestClub = s"""{"club":$testClub}"""

  // 203 takes 202's name, so 202 holds none — what the `_stale_` tombstones used to stand in for.
  private val contestName =
    Club.upsert(Club(ClubId(202), t0, ClubSlug("contested-club"), "Losing Club", None, None, None, None)) *>
      Club.upsert(Club(ClubId(203), t0, ClubSlug("contested-club"), "Holding Club", None, None, None, None))

  // Drops the contest's clubs, so they don't leak into the shared schema for any later test.
  private val dropContest = TestDbCleanup.deleteClub(ClubId(202)) *> TestDbCleanup.deleteClub(ClubId(203))

  private val markNamelessManaged = resetManaged *> contestName *> ManagedClub.markManaged(ClubId(202), t0)

  // A finaliser, so a failed step leaks nothing. `managed_club` restricts deleting its club, so the markers go first.
  private val dropNameless = (resetManaged *> dropContest).orDie

  private def suiteManagedClubRoutes = suite("ManagedClubRoutes")(
    testMarkAndList,
    testListNameless,
    testMarkUnseenClub,
    testMarkUnknownClub,
    testMarkNamelessByNewName,
    testMarkUnseenHoldingStaleName,
    testFailedMarkStoresNothing,
    testMarkOtherThanConfirmed,
    testCandidateChangedHands,
    testMarkNameTakenUnnoticed,
    testKnownNameWithoutChessCom,
    testCandidateUnseenClub,
    testCandidateSaysWhetherManaged,
    testCandidateAndMarkSayChessComFailed,
    testCandidateAndMarkInAnOutage,
    testCandidateWhileRefused,
    testKnownCandidateWhileRefused,
    testFormerNamesWhileRefused,
    testMarkByFormerName,
    testUnmarkRemoves,
    testUnmarkNameless,
    testUnmarkUnknownClub,
    testUnmarkClearsSchedules,
    testUnmarkAsksForRecheck,
    testManagedListWireShape
  )

  private def testUnmarkAsksForRecheck = test("DELETE /api/managed-clubs asks the scheduler to recheck") {
    for {
      _      <- resetManaged
      _      <- ManagedClubRoutes.routes.runZIO(jsonRequest(Method.POST, "/api/managed-clubs", markTestClub))
      before <- rechecks
      _      <- ManagedClubRoutes.routes.runZIO(jsonRequest(Method.DELETE, "/api/managed-clubs?clubId=200"))
      after  <- rechecks
    } yield assertTrue(after == before + 1)
  }

  private def testMarkAndList = test("POST marks a club; GET lists it") {
    for {
      _    <- resetManaged
      mark <- ManagedClubRoutes.routes.runZIO(jsonRequest(Method.POST, "/api/managed-clubs", markTestClub))
      list <- ManagedClubRoutes.routes.runZIO(jsonRequest(Method.GET, "/api/managed-clubs"))
      body <- list.body.asString
      parsed = body.fromJson[List[ManagedClubRoutes.ManagedClubResponse]]
    } yield assertTrue(
      mark.status == Status.Ok,
      list.status == Status.Ok,
      parsed.toOption.exists(_.exists(_.slugOption.contains("test-club")))
    )
  }

  private def testListNameless = test("GET lists a managed club that holds no name by its id") {
    (for {
      _    <- markNamelessManaged
      list <- ManagedClubRoutes.routes.runZIO(jsonRequest(Method.GET, "/api/managed-clubs"))
      body <- list.body.asString
      parsed = body.fromJson[List[ManagedClubRoutes.ManagedClubResponse]]
    } yield assertTrue(
      list.status == Status.Ok,
      parsed.map(_.map(c => (c.clubId, c.slugOption, c.name))) == Right(List((202L, None, "Losing Club")))
    )).ensuring(dropNameless)
  }

  private def testUnmarkNameless =
    test("DELETE unmanages a club that holds no name, by its id, and clears its schedules") {
      (for {
        _ <- markNamelessManaged
        _ <- JobSchedule.seedPerClubIfAbsent(
          ClubId(202),
          ScheduleSeed(kind = JobKind.Membership, intervalHours = 24, enabled = true)
        )
        del  <- ManagedClubRoutes.routes.runZIO(jsonRequest(Method.DELETE, "/api/managed-clubs?clubId=202"))
        body <- del.body.asString
        list <- ManagedClub.selectAllWithClub
        all  <- JobSchedule.selectAll
      } yield assertTrue(
        del.status == Status.Ok,
        body.fromJson[ClubResult[Boolean]] ==
          Right(ClubResult("#202", ClubResolution.Nameless(ClubId(202)), Some(true))),
        list.isEmpty,
        !all.exists(_.clubIdOption.contains(ClubId(202)))
      )).ensuring(dropNameless)
    }

  private val unseenClub = ClubQuery.BySlug(ClubSlug("unseen-club"))
  private val unseenId   = ClubId(230)

  // The two routes that ask Chess.com about a club never seen here, as `client` answers it.
  private def markUnseen(client: ChessComClient) =
    ManagedClubRoutes.routes
      .runZIO(jsonRequest(Method.POST, "/api/managed-clubs", s"""{"club":${unseenClub.toJson}}"""))
      .updateService[ChessComClient](_ => client)

  // Through the path the CLI builds, so the two cannot drift apart.
  private def candidate(client: ChessComClient, query: ClubQuery) =
    ManagedClubRoutes.routes
      .runZIO(jsonRequest(Method.GET, ManagedClubRoutes.candidatePath(query)))
      .updateService[ChessComClient](_ => client)

  private val dropUnseen = (resetManaged *> TestDbCleanup.deleteClub(unseenId)).orDie

  private def testMarkUnseenClub = test("POST for a club never seen here stores it, then marks and lists it (#180)") {
    (for {
      _      <- resetManaged
      client <- fakeChessComClient(Map("club/unseen-club" -> apiClubJson(230, "unseen-club")))
      resp   <- markUnseen(client)
      body   <- resp.body.asString
      list   <- ManagedClub.selectAllWithClub
      known = ClubResolution.Known(NamedClub(unseenId, ClubSlug("unseen-club")))
    } yield assertTrue(
      resp.status == Status.Ok,
      body.fromJson[ClubResult[Boolean]] == Right(ClubResult("unseen-club", known, Some(true))),
      list.map(c => (c.clubId, c.slugOption, c.name)) ==
        List((unseenId, Some(ClubSlug("unseen-club")), "Test Club"))
    )).ensuring(dropUnseen)
  }

  private def testMarkUnknownClub = test("POST for a club Chess.com doesn't have marks nothing") {
    for {
      _      <- resetManaged
      client <- fakeChessComClient(Map.empty)
      resp   <- markUnseen(client)
      body   <- resp.body.asString
      list   <- ManagedClub.selectAllWithClub
    } yield assertTrue(
      resp.status == Status.Ok,
      body.fromJson[ClubResult[Boolean]] ==
        Right(ClubResult("unseen-club", ClubResolution.NotLocal(unseenClub), None)),
      list.isEmpty
    )
  }

  private def testMarkNamelessByNewName =
    test("POST under a nameless club's new name gives that club its name back, under its own id") {
      (for {
        _      <- markNamelessManaged
        client <- fakeChessComClient(Map("club/unseen-club" -> apiClubJson(202, "unseen-club")))
        resp   <- markUnseen(client)
        body   <- resp.body.asString
        list   <- ManagedClub.selectAllWithClub
      } yield assertTrue(
        resp.status == Status.Ok,
        body.fromJson[ClubResult[Boolean]].map(_.resultOption) == Right(Some(false)),
        list.map(c => (c.clubId, c.slugOption)) == List((ClubId(202), Some(ClubSlug("unseen-club"))))
      )).ensuring(dropNameless)
    }

  // Nobody here has seen club 231 lose its name, so by that name the server would still reach 231.
  private def testMarkUnseenHoldingStaleName =
    test("POST by a name never seen here manages the club found, though another club here still holds its real name") {
      val stale = ClubId(231)
      (for {
        _      <- resetManaged
        _      <- Club.upsert(Club(stale, t0, ClubSlug("real-name"), "Stale Club", None, None, None, None))
        client <- fakeChessComClient(Map("club/unseen-club" -> apiClubJson(230, "real-name")))
        resp   <- markUnseen(client)
        list   <- ManagedClub.selectAllWithClub
        names  <- ClubName.selectCurrentNames(List(unseenId, stale))
      } yield assertTrue(
        resp.status == Status.Ok,
        list.map(_.clubId) == List(unseenId),
        names == Map(unseenId -> ClubSlug("real-name"))
      )).ensuring(dropUnseen *> TestDbCleanup.deleteClub(stale).orDie)
    }

  // Marking an id that isn't the stored club's breaks the marker's foreign key, after the club is written.
  private def testFailedMarkStoresNothing =
    test("a club never seen here is not left stored when marking it fails") {
      (for {
        client  <- fakeChessComClient(Map("club/unseen-club" -> apiClubJson(230, "unseen-club")))
        apiClub <- ApiClub.get(client, ClubSlug("unseen-club"))
        marked  <- ManagedClubApp.mark(ClubId(999), Some(apiClub)).either
        stored  <- Club.selectId(unseenId)
      } yield assertTrue(marked.isLeft, stored.isEmpty)).ensuring(dropUnseen)
    }

  private val takenName = ClubSlug("taken-name")
  private val renamedId = ClubId(232)

  private val askedTaken: ClubQuery = ClubQuery.BySlug(takenName)

  // 232 once held `taken-name`, so that is whom our own record gives for it.
  private val seedRenamed =
    resetManaged *> ZIO.foreachDiscard(List(takenName, ClubSlug("renamed-since"))) { slug =>
      Club.upsert(Club(renamedId, t0, slug, "Renamed Club", None, None, None, None))
    }

  private val dropRenamed = (resetManaged *> TestDbCleanup.deleteClub(renamedId)).orDie

  // Chess.com answered 230 for the name when it was shown. It can't be asked now, so our own record answers instead.
  private def testMarkOtherThanConfirmed =
    test("POST is refused, and nothing marked, when the name no longer reaches the club that was confirmed") {
      (for {
        _      <- seedRenamed
        client <- fakeChessComClientFailing(Map.empty, _ => ZIO.succeed(true))
        body = s"""{"club":${askedTaken.toJson},"confirmedClubId":230}"""
        resp <- ManagedClubRoutes.routes
          .runZIO(jsonRequest(Method.POST, "/api/managed-clubs", body))
          .updateService[ChessComClient](_ => client)
        text <- resp.body.asString
        list <- ManagedClub.selectAllWithClub
      } yield assertTrue(resp.status == Status.Conflict, text.contains("nothing was added"), list.isEmpty))
        .ensuring(dropRenamed)
    }

  private def testCandidateChangedHands =
    test("the candidate for a name another club has taken since gives that club, and doesn't record it") {
      (for {
        _        <- seedRenamed
        client   <- fakeChessComClient(Map(s"club/$takenName" -> apiClubJson(230, ClubSlug.unwrap(takenName))))
        resp     <- candidate(client, askedTaken)
        body     <- resp.body.asString
        stored   <- Club.selectId(unseenId)
        resolved <- ClubResolution.resolve(askedTaken)
        reached = body.fromJson[ClubResult[ClubCandidate]].toOption.flatMap(_.resolution.runnable.toOption)
      } yield assertTrue(
        reached.contains(NamedClub(unseenId, takenName)),
        stored.isEmpty,
        resolved.runnable.toOption.map(_.clubId).contains(renamedId)
      )).ensuring(dropRenamed)
    }

  // Our record still gives the name to 232. The page a candidate links to is that of whoever holds it now, 230.
  private def testMarkNameTakenUnnoticed =
    test("the candidate and POST go by who holds a name now, though our record still gives it to another club") {
      val current          = ClubSlug("renamed-since")
      val asked: ClubQuery = ClubQuery.BySlug(current)
      val confirmed        = s"""{"club":${asked.toJson},"confirmedClubId":230}"""
      (for {
        _      <- seedRenamed
        client <- fakeChessComClient(Map("club/renamed-since" -> apiClubJson(230, "renamed-since")))
        shown  <- candidate(client, asked).flatMap(_.body.asString)
        before <- ClubResolution.resolve(asked)
        resp <- ManagedClubRoutes.routes
          .runZIO(jsonRequest(Method.POST, "/api/managed-clubs", confirmed))
          .updateService[ChessComClient](_ => client)
        list <- ManagedClub.selectAllWithClub
        reached = shown.fromJson[ClubResult[ClubCandidate]].toOption.flatMap(_.resolution.runnable.toOption)
      } yield assertTrue(
        reached.contains(NamedClub(unseenId, current)),
        before == ClubResolution.Known(NamedClub(renamedId, current)),
        resp.status == Status.Ok,
        list.map(c => (c.clubId, c.slugOption)) == List((unseenId, Some(current)))
      )).ensuring(dropRenamed *> dropUnseen)
    }

  private def testKnownNameWithoutChessCom =
    test("the candidate and POST keep a club known here when Chess.com fails or can't be reached") {
      val known: ClubQuery = ClubQuery.BySlug(ClubSlug("test-club"))
      def reached(client: ChessComClient) =
        for {
          _     <- resetManaged
          shown <- candidate(client, known).flatMap(_.body.asString)
          marked <- ManagedClubRoutes.routes
            .runZIO(jsonRequest(Method.POST, "/api/managed-clubs", markTestClub))
            .updateService[ChessComClient](_ => client)
            .flatMap(_.body.asString)
        } yield (
          shown.fromJson[ClubResult[ClubCandidate]].map(_.resultOption),
          marked.fromJson[ClubResult[Boolean]].map(_.resultOption)
        )
      val kept = (Right(Some(ClubCandidate(name = "Test Club", managed = false))), Right(Some(true)))
      (for {
        failing     <- fakeChessComClientFailing(Map.empty, _ => ZIO.succeed(true)).flatMap(reached)
        unreachable <- TestChessComClientSupport.networkDownClient.flatMap(reached)
      } yield assertTrue(failing == kept, unreachable == kept)).ensuring(resetManaged.orDie)
    } @@ TestAspect.withLiveClock

  private def testCandidateUnseenClub =
    test("the candidate for a club never seen here gives its display name, and stores nothing") {
      for {
        _      <- resetManaged
        client <- fakeChessComClient(Map("club/unseen-club" -> apiClubJson(230, "unseen-club")))
        resp   <- candidate(client, unseenClub)
        body   <- resp.body.asString
        stored <- Club.selectId(unseenId)
      } yield assertTrue(
        resp.status == Status.Ok,
        body.fromJson[ClubResult[ClubCandidate]].map(_.resultOption) ==
          Right(Some(ClubCandidate(name = "Test Club", managed = false))),
        stored.isEmpty
      )
    }

  private def testCandidateSaysWhetherManaged =
    test("the candidate for a club known here gives its stored name, and says whether it is managed already") {
      val byId = ClubQuery.ById(ClubId(200))
      def asked(client: ChessComClient) =
        candidate(client, byId).flatMap(_.body.asString).map(_.fromJson[ClubResult[ClubCandidate]].map(_.resultOption))
      for {
        _      <- resetManaged
        client <- fakeChessComClient(Map.empty)
        before <- asked(client)
        _      <- ManagedClubRoutes.routes.runZIO(jsonRequest(Method.POST, "/api/managed-clubs", markTestClub))
        after  <- asked(client)
      } yield assertTrue(
        before == Right(Some(ClubCandidate(name = "Test Club", managed = false))),
        after == Right(Some(ClubCandidate(name = "Test Club", managed = true)))
      )
    }

  private def testCandidateAndMarkSayChessComFailed =
    test("the candidate and POST answer 502 when Chess.com fails, saying nothing was added, and store nothing") {
      for {
        _        <- resetManaged
        client   <- fakeChessComClientFailing(Map.empty, _ => ZIO.succeed(true))
        shown    <- candidate(client, unseenClub)
        marked   <- markUnseen(client)
        messages <- ZIO.foreach(List(shown, marked))(_.body.asString.map(_.fromJson[ErrorResponse].map(_.error)))
        stored   <- Club.selectId(unseenId)
      } yield assertTrue(
        shown.status == Status.BadGateway,
        marked.status == Status.BadGateway,
        messages.forall(_.exists(_.contains("nothing was added, try again later"))),
        stored.isEmpty
      )
    }

  private def testCandidateAndMarkInAnOutage =
    test("the candidate and POST answer 503 when Chess.com can't be reached, and mark nothing") {
      for {
        _ <- resetManaged
        statuses <- TestChessComClientSupport.networkDownClient.flatMap { client =>
          candidate(client, unseenClub).zipWith(markUnseen(client))((shown, marked) => (shown.status, marked.status))
        }
        list <- ManagedClub.selectAllWithClub
      } yield assertTrue(statuses == (Status.ServiceUnavailable, Status.ServiceUnavailable), list.isEmpty)
    } @@ TestAspect.withLiveClock

  /** What `request` answers 20 s after Chess.com began refusing everything; it fails if it needs longer. */
  private def whileRefused[R, A](request: ChessComClient => RIO[R, A]) =
    for {
      (client, _, _) <- TestChessComClientSupport.makeClient(_ => ZIO.succeed(Response.status(Status.TooManyRequests)))
      fiber          <- request(client).fork
      _              <- TestClock.adjust(20.seconds)
      result         <- Live.live(fiber.join.timeoutFail(new IllegalStateException("no answer after 20 s"))(5.seconds))
    } yield result

  private def testCandidateWhileRefused =
    test("the candidate answers 503 with the time left after 20 s of Chess.com refusing us") {
      for {
        _        <- resetManaged
        response <- whileRefused(candidate(_, unseenClub))
        body     <- response.body.asString
      } yield assertTrue(
        response.status == Status.ServiceUnavailable,
        // Refused at 0 and 10 s, so paused until 30 s.
        body.fromJson[ErrorResponse].map(_.error) ==
          Right("Chess.com is refusing our requests for now; try again in 10 s")
      )
    }

  private def testKnownCandidateWhileRefused =
    test("the candidate for a club we know keeps its local answer after 20 s of Chess.com refusing us") {
      for {
        _        <- resetManaged
        response <- whileRefused(candidate(_, ClubQuery.BySlug(ClubSlug("test-club"))))
        body     <- response.body.asString
      } yield assertTrue(
        response.status == Status.Ok,
        body.fromJson[ClubResult[ClubCandidate]].map(_.resultOption) ==
          Right(Some(ClubCandidate(name = "Test Club", managed = false)))
      )
    }

  private def testFormerNamesWhileRefused =
    test("clubs submitted by former names keep their local answers, all after 20 s of Chess.com refusing us") {
      val renamed = List(231L -> "refused-one", 232L -> "refused-two")
        .map((id, slug) => Club(ClubId(id), t0, ClubSlug(slug), "Renamed Club", None, None, None, None))
      def formerName(club: Club) = ClubSlug(s"${club.slug}-former")
      val queries                = renamed.map(club => ClubQuery.BySlug(formerName(club)): ClubQuery)
      (for {
        _ <- resetManaged
        _ <- ZIO.foreachDiscard(renamed) { club =>
          Club.upsert(club.copy(slug = formerName(club))) *> Club.upsert(club) *>
            ManagedClub.markManaged(club.clubId, t0)
        }
        fake <- getFakeRunner
        _    <- fake.setNextAction(Action.Succeed)
        response <- whileRefused { client =>
          JobRoutes.routes
            .runZIO(jsonRequest(Method.POST, "/api/jobs/membership", s"""{"clubs":${queries.toJson},"options":{}}"""))
            .updateService[ChessComClient](_ => client)
        }
        body <- response.body.asString
        results = body.fromJson[List[ClubJobResult]].getOrElse(Nil)
      } yield assertTrue(
        results.map(_.resolution) ==
          renamed.map(club => ClubResolution.Renamed(NamedClub(club.clubId, club.slug), formerName(club))),
        results.forall(_.jobIdOption.isDefined)
      )).ensuring((resetManaged *> ZIO.foreachDiscard(renamed)(club => TestDbCleanup.deleteClub(club.clubId))).orDie)
    }

  private def testUnmarkRemoves = test("DELETE clears the marker, by id or by name, and says whether there was one") {
    for {
      _       <- resetManaged
      _       <- ManagedClubRoutes.routes.runZIO(jsonRequest(Method.POST, "/api/managed-clubs", markTestClub))
      del     <- ManagedClubRoutes.routes.runZIO(jsonRequest(Method.DELETE, "/api/managed-clubs?clubId=200"))
      delBody <- del.body.asString
      again   <- ManagedClubRoutes.routes.runZIO(jsonRequest(Method.DELETE, "/api/managed-clubs?slug=test-club"))
      agBody  <- again.body.asString
      list    <- ManagedClubRoutes.routes.runZIO(jsonRequest(Method.GET, "/api/managed-clubs"))
      body    <- list.body.asString
      parsed = body.fromJson[List[ManagedClubRoutes.ManagedClubResponse]]
    } yield assertTrue(
      del.status == Status.Ok,
      delBody.fromJson[ClubResult[Boolean]].map(_.resultOption) == Right(Some(true)),
      agBody.fromJson[ClubResult[Boolean]].map(_.resultOption) == Right(Some(false)),
      parsed.toOption.exists(_.isEmpty)
    )
  }

  private def testUnmarkUnknownClub = test("DELETE for a club never ingested unmarks nothing") {
    for {
      _    <- resetManaged
      resp <- ManagedClubRoutes.routes.runZIO(jsonRequest(Method.DELETE, "/api/managed-clubs?slug=no-such-club"))
      body <- resp.body.asString
    } yield assertTrue(
      resp.status == Status.Ok,
      body.fromJson[ClubResult[Boolean]].map(_.resultOption) == Right(None)
    )
  }

  private def testUnmarkClearsSchedules =
    test("DELETE also clears the club's per-club job_schedule rows, leaving other clubs' rows (#106)") {
      for {
        _ <- deleteAllSchedules
        _ <- JobSchedule.seedPerClubIfAbsent(
          ClubId(200),
          ScheduleSeed(kind = JobKind.History, intervalHours = 24, enabled = true)
        )
        _ <- JobSchedule.seedPerClubIfAbsent(
          ClubId(200),
          ScheduleSeed(kind = JobKind.Membership, intervalHours = 24, enabled = true)
        )
        _ <- JobSchedule.seedPerClubIfAbsent(
          ClubId(201),
          ScheduleSeed(kind = JobKind.History, intervalHours = 24, enabled = true)
        )
        del <- ManagedClubRoutes.routes.runZIO(jsonRequest(Method.DELETE, "/api/managed-clubs?slug=test-club"))
        all <- JobSchedule.selectAll
      } yield assertTrue(
        del.status == Status.Ok,
        !all.exists(_.clubIdOption.contains(ClubId(200))),
        all.exists(_.clubIdOption.contains(ClubId(201)))
      )
    }

  private def testMarkByFormerName = test("POST by a former name marks the club that holds it now (#254)") {
    val body = """{"club":{"kind":"by_slug","slug":"renamed-from"}}"""
    for {
      _    <- resetManaged
      _    <- ensureRenamedClub
      resp <- ManagedClubRoutes.routes.runZIO(jsonRequest(Method.POST, "/api/managed-clubs", body))
      list <- ManagedClub.selectAllWithClub
    } yield assertTrue(resp.status == Status.Ok, list.map(_.clubId) == List(renamedClubId))
  }

  private def testManagedListWireShape = test("GET response uses {clubId,slug,name,markedAt} wire shape") {
    for {
      _    <- resetManaged
      _    <- ManagedClubRoutes.routes.runZIO(jsonRequest(Method.POST, "/api/managed-clubs", markTestClub))
      resp <- ManagedClubRoutes.routes.runZIO(jsonRequest(Method.GET, "/api/managed-clubs"))
      body <- resp.body.asString
    } yield assertTrue(
      body.contains("\"clubId\""),
      body.contains("\"slug\""),
      body.contains("\"name\""),
      body.contains("\"markedAt\"")
    )
  }

  private def testClubsListsNamedSorted =
    test("GET /api/clubs lists the clubs that hold a name, sorted by slug") {
      for {
        _ <- ensureClubs
        // 202 holds no name, so it is not offered.
        _        <- contestName
        response <- ClubRoutes.routes.runZIO(jsonRequest(Method.GET, "/api/clubs"))
        body     <- response.body.asString
        _        <- dropContest
        parsed = body.fromJson[ClubRoutes.ClubsResponse]
      } yield {
        val clubs = parsed.toOption.get.clubs
        val slugs = clubs.map(_.slug.value)
        assertTrue(
          response.status == Status.Ok,
          parsed.isRight,
          slugs == slugs.sorted,
          slugs.contains("other-club"),
          slugs.contains("test-club"),
          slugs.count(_ == "contested-club") == 1,
          clubs.find(_.slug.value == "contested-club").exists(_.name == "Holding Club"),
          clubs.find(_.slug.value == "test-club").exists(_.name == "Test Club")
        )
      }
    }

  private def testClubsResponseWireShape =
    test("GET /api/clubs response uses {clubs:[{slug,name}]} wire shape") {
      for {
        _        <- ensureClubs
        response <- ClubRoutes.routes.runZIO(jsonRequest(Method.GET, "/api/clubs"))
        body     <- response.body.asString
      } yield assertTrue(
        response.status == Status.Ok,
        body.contains("\"clubs\""),
        body.contains("\"slug\""),
        body.contains("\"name\"")
      )
    }

  // Through the path the CLI builds, so the two cannot drift apart.
  private def resolveClub(query: ClubQuery) = resolveAt(ClubRoutes.resolvePath(query))

  private def resolveAt(path: String) =
    ClubRoutes.routes
      .runZIO(jsonRequest(Method.GET, path))
      .flatMap(resp => resp.body.asString.map(body => (resp.status, body.fromJson[ClubResult[ClubRoutes.ClubInfo]])))

  private def testResolveByIdOrName =
    test("GET /api/clubs/resolve answers the same club by id and by name, with the club itself (#271)") {
      val known = ClubResolution.Known(NamedClub(ClubId(200), ClubSlug("test-club")))
      val info  = ClubRoutes.ClubInfo(ClubSlug("test-club"), "Test Club")
      for {
        _      <- ensureClubs
        byId   <- resolveClub(ClubQuery.ById(ClubId(200)))
        byName <- resolveClub(ClubQuery.BySlug(ClubSlug("test-club")))
      } yield assertTrue(
        byId == (Status.Ok, Right(ClubResult("test-club", known, Some(info)))),
        byName == (Status.Ok, Right(ClubResult("test-club", known, Some(info))))
      )
    }

  private def testResolveFormerName = test("GET /api/clubs/resolve reaches a club by a former name and says so") {
    val renamed = ClubResolution.Renamed(NamedClub(renamedClubId, ClubSlug("renamed-to")), ClubSlug("renamed-from"))
    for {
      _                 <- ensureRenamedClub
      (status, decoded) <- resolveClub(ClubQuery.BySlug(ClubSlug("renamed-from")))
    } yield assertTrue(
      status == Status.Ok,
      decoded.map(r => (r.resolution, r.resultOption.map(_.name))) == Right((renamed, Some("Renamed Club")))
    )
  }

  // Local data alone says Renamed here, which would preview a club the next command naming it does not act on.
  private def testResolveAsksChessCom =
    test("GET /api/clubs/resolve asks Chess.com who holds a former name now, as a command naming it would") {
      val formerHolder = ClubId(220)
      val movedFrom    = ClubQuery.BySlug(ClubSlug("moved-from"))
      val moved = ClubResolution.Moved(
        club = NamedClub(ClubId(229), ClubSlug("moved-from")),
        requested = ClubSlug("moved-from"),
        previous = List(ClubRef(formerHolder, Some(ClubSlug("moved-to"))))
      )
      for {
        _      <- Club.upsert(Club(formerHolder, t0, ClubSlug("moved-from"), "Moved Club", None, None, None, None))
        _      <- Club.upsert(Club(formerHolder, t0, ClubSlug("moved-to"), "Moved Club", None, None, None, None))
        client <- fakeChessComClient(Map("club/moved-from" -> apiClubJson(229, "moved-from")))
        (status, decoded) <- resolveClub(movedFrom).updateService[ChessComClient](_ => client)
        _                 <- TestDbCleanup.deleteClub(ClubId(229))
        _                 <- TestDbCleanup.deleteClub(formerHolder)
      } yield assertTrue(status == Status.Ok, decoded.map(_.resolution) == Right(moved))
    }

  private def testResolveUnknownClub = test("GET /api/clubs/resolve for a club never ingested answers with no result") {
    val query = ClubQuery.BySlug(ClubSlug("no-such-club"))
    resolveClub(query).map { answer =>
      assertTrue(answer == (Status.Ok, Right(ClubResult("no-such-club", ClubResolution.NotLocal(query), None))))
    }
  }

  private def testResolveNeedsOneClub = test("GET /api/clubs/resolve naming no club, or naming it twice, is refused") {
    for {
      (none, _) <- resolveAt("/api/clubs/resolve")
      (both, _) <- resolveAt("/api/clubs/resolve?clubId=200&slug=test-club")
    } yield assertTrue(none == Status.BadRequest, both == Status.BadRequest)
  }

  /** Extract the first `"id"` value from a JSON array response. */
  private def extractFirstId(json: String): Long = {
    val pattern = """"id"\s*:\s*(\d+)""".r
    pattern.findFirstMatchIn(json).map(_.group(1).toLong).getOrElse(
      throw new RuntimeException(s"Could not extract id from: $json")
    )
  }
}
