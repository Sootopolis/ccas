package ccas.cli

import java.time.Instant

import zio.{durationInt, Promise, Ref, Task, UIO, ZIO}
import zio.http.{handler, string, Method, Request, Response, Routes, Status}
import zio.json.DecoderOps
import zio.test.{assertTrue, Spec, TestAspect, TestConsole, ZIOSpecDefault}

import ccas.analysis.apps.{ClubQuery, ClubResolution, NamedClub}
import ccas.analysis.apps.stats.{StatsAnswer, StatsCoverage, StatsReport}
import ccas.analysis.apps.stats.StatsUtils.{MemberContribution, PlayerBoardStats}
import ccas.api.misc.subtypes.{ClubId, ClubMatchId, ClubSlug, PlayerId}
import ccas.server.jobs.JobOptions.HistoryOptions
import ccas.server.jobs.JobRunStatus
import ccas.server.routes.{ClubRequest, ClubResult}
import ccas.server.routes.JobRoutes.{CancelResult, ClubJobResult, HistoryRequest, JobStatusResponse}

/** `ccas stats` against a scripted server: what it says the figures may leave out, and what `--update` runs first. */
object TestStatsCommand extends ZIOSpecDefault {

  private val club = NamedClub(ClubId(1), ClubSlug("team-alpha"))

  private val until    = Instant.parse("2026-12-01T00:00:00Z")
  private val upToDate = Instant.parse("2026-12-02T08:30:00Z")
  private val behind   = Instant.parse("2026-12-01T11:59:00Z")

  // --- Answers ---

  private def answer(player: String, coverage: StatsCoverage): StatsAnswer = {
    val won = PlayerBoardStats(boards = 1, games = 2, wins = 2, draws = 0, losses = 0, pointsX2 = 4)
    StatsAnswer(List(MemberContribution(PlayerId(1L), player, raw = won, fairPlay = won)), Nil, coverage)
  }

  private def allTime(lastRun: Instant): StatsCoverage =
    StatsCoverage(
      windowEndOption = None,
      lastRunStartedAtOption = Some(lastRun),
      unreadMatches = Nil,
      undatedMatches = Nil,
      runningJobIdOption = None
    )

  private def period(lastRun: Instant): StatsCoverage = allTime(lastRun).copy(windowEndOption = Some(until))

  private def matches(count: Int): List[ClubMatchId] = (1 to count).toList.map(n => ClubMatchId(100L + n))

  // --- The server ---

  private val HistoryPosted = "POST history"

  /** Answers stats requests with `answers` in turn, repeating the last, and ends each job as `ends` has it. Records each
    * request, once it is one the command should send: stats by the club's name first and by its id from then on, and a
    * plain History run of the club. That is job `own`, or is refused if the next answer has a job in progress, or `ends`
    * no job `own`.
    */
  private final class Server(
    answers: Ref[List[StatsAnswer]],
    asked: Ref[Vector[String]],
    ends: Map[String, JobRunStatus],
    onLogs: UIO[Unit]
  ) {
    def requests: UIO[Vector[String]] = asked.get

    val routes: Routes[Any, Response] = Routes(
      Method.GET / "api" / "stats" -> handler { (req: Request) =>
        ClubRequest.query(req).option.zip(asked.get).flatMap { (queryOption, before) =>
          val expected = if (before.isEmpty) { ClubQuery.BySlug(club.slug) }
          else { ClubQuery.ById(club.clubId) }
          if (queryOption.contains(expected)) {
            for {
              next <- answers.getAndUpdate { queued =>
                if (queued.sizeIs > 1) { queued.tail }
                else { queued }
              }
              _ <- asked.update(_ :+ "GET stats")
            } yield FakeCcasServer.json(ClubResult(expected.describe, ClubResolution.Known(club), next.headOption))
          } else { ZIO.succeed(Response.status(Status.BadRequest)) }
        }
      },
      Method.POST / "api" / "jobs" / "history" -> handler { (req: Request) =>
        req.body.asString.orDie.map(_.fromJson[HistoryRequest]).flatMap {
          case Right(HistoryRequest(clubs, HistoryOptions.Default))
              if clubs.toList == List(ClubQuery.ById(club.clubId)) =>
            for {
              _    <- asked.update(_ :+ HistoryPosted)
              next <- answers.get
              busy        = next.headOption.exists(_.coverage.runningJobIdOption.isDefined)
              jobIdOption = Option.when(!busy && ends.contains("own"))("own")
            } yield FakeCcasServer.json(
              List(
                ClubJobResult(
                  club = "1",
                  jobIdOption = jobIdOption,
                  error = Option.when(jobIdOption.isEmpty)("refused"),
                  resolution = ClubResolution.Known(club)
                )
              )
            )
          case _ => ZIO.succeed(Response.status(Status.BadRequest))
        }
      },
      Method.GET / "api" / "jobs" / string("jobId") / "logs" -> handler { (jobId: String, _: Request) =>
        asked.update(_ :+ s"follow $jobId") *> onLogs.as(Response.text(s"[INFO 09:54:06] log of $jobId\n"))
      },
      Method.POST / "api" / "jobs" / string("jobId") / "cancel" -> handler { (jobId: String, _: Request) =>
        asked.update(_ :+ s"cancel $jobId").as(FakeCcasServer.json(CancelResult(jobId)))
      },
      Method.GET / "api" / "jobs" / string("jobId") -> handler { (jobId: String, _: Request) =>
        ends.get(jobId).fold(Response.status(Status.NotFound)) { status =>
          FakeCcasServer.json(
            JobStatusResponse(
              id = jobId,
              kind = "History",
              status = status.toString,
              clubIdOption = Some(1L),
              startedAt = "2026-12-01T00:00:00Z",
              completedAt = None,
              error = None,
              trigger = "Api"
            )
          )
        }
      }
    )
  }

  private val allComplete = Map("own" -> JobRunStatus.Completed, "theirs" -> JobRunStatus.Completed)

  private val theirsFails = allComplete.updated("theirs", JobRunStatus.Failed)

  private def server(answers: StatsAnswer*): UIO[Server] = server(allComplete, ZIO.unit, answers*)

  private def server(ends: Map[String, JobRunStatus], onLogs: UIO[Unit], answers: StatsAnswer*): UIO[Server] =
    Ref.make(answers.toList).zipWith(Ref.make(Vector.empty[String]))(new Server(_, _, ends, onLogs))

  // --- Running it ---

  private val stats = CliCommand.Stats(
    server = FakeCcasServer.Url,
    club = ClubChoice(slugOption = Some("team-alpha"), clubIdOption = None),
    window = CliCommand.DateWindow(since = None, until = None),
    minGames = None,
    limit = None,
    csv = false,
    update = false,
    noProgress = true
  )
  private val november =
    stats.copy(window = CliCommand.DateWindow(since = Some("2026-11-01"), until = Some("2026-12-01")))

  private final case class Ran(code: Int, out: String, err: String, requests: Vector[String])

  private def code(server: Server, cmd: CliCommand.Stats, interactive: Boolean): Task[Int] =
    for {
      wiring <- TempWiring(server.routes)
      api    <- FakeCcasServer.api(server.routes)
      follower = JobFollower(
        api = api,
        maxWait = 1.minute,
        reconnectBackoff = 1.milli,
        maxReconnects = 0,
        showProgress = false,
        recentJobsFile = wiring.recentJobsFile
      )
      code <- StatsCommand.run(wiring, api, follower, None, cmd, interactive)
    } yield code

  private def run(server: Server, cmd: CliCommand.Stats, interactive: Boolean): Task[Ran] =
    for {
      outBefore <- TestConsole.output
      errBefore <- TestConsole.outputErr
      code      <- code(server, cmd, interactive)
      out       <- TestConsole.output
      err       <- TestConsole.outputErr
      requests  <- server.requests
    } yield Ran(code, out.drop(outBefore.size).mkString, err.drop(errBefore.size).mkString, requests)

  // On a terminal.
  private def run(server: Server, cmd: CliCommand.Stats): Task[Ran] = run(server, cmd, interactive = true)

  /** The requests made by the time `cmd`, interrupted as it follows a job, has stopped. */
  private def interrupted(cmd: CliCommand.Stats, stored: StatsAnswer) =
    for {
      following <- Promise.make[Nothing, Unit]
      server    <- server(allComplete, following.succeed(()) *> ZIO.never, stored)
      fiber     <- code(server, cmd, interactive = true).fork
      _         <- following.await
      exit      <- fiber.interrupt
      requests  <- server.requests
    } yield (exit.isInterruptedOnly, requests)

  override def spec: Spec[Any, Throwable] = suite("TestStatsCommand")(
    suite("what the figures may leave out")(
      test(
        "all-time figures say when they are complete to, in the title or on stderr with --csv, and warn of nothing"
      ) {
        val alice = answer("alice", allTime(upToDate))
        for {
          table <- server(alice).flatMap(run(_, stats))
          csv   <- server(alice).flatMap(run(_, stats.copy(csv = true)))
        } yield assertTrue(
          table.out.startsWith("team-alpha, all time, complete to 2026-12-01 20:30 UTC\n"),
          table.err.isEmpty,
          csv.out == StatsReport.allTime(alice.contributions, None, None).csv,
          csv.err == "note: these figures are complete to 2026-12-01 20:30 UTC\n"
        )
      },
      test("a period History has not caught up with warns on stderr and leaves the --csv output unchanged") {
        val short = answer("alice", period(behind))
        for {
          server <- server(short)
          ran    <- run(server, november.copy(csv = true))
        } yield assertTrue(
          ran.code == 0,
          ran.out == StatsReport.period(short.contributions, None, None).csv,
          ran.err == "warning: these figures may be incomplete. History last completed a run started " +
            "2026-12-01 11:59 UTC, which covers games up to 2026-11-30 23:59 UTC. Add --update to run it first.\n"
        )
      },
      test("unread matches and unidentified boards are named, the first five and then a count") {
        val missing = answer("alice", period(upToDate).copy(unreadMatches = matches(7)))
          .copy(unidentifiedBoards = List(ClubMatchId(9L), ClubMatchId(9L)))
        for {
          server <- server(missing)
          ran    <- run(server, november)
        } yield assertTrue(
          ran.err ==
            """warning: these figures may leave out the latest games of 7 matches History has still to read: 101, 102, 103, 104, 105 and 2 more. Add --update to run it first.
              |warning: these figures leave out 2 boards whose player we can't identify, in: 9. Each 'ccas history' run tries to.
              |""".stripMargin
        )
      },
      test("undated matches are named, the first five and then a count, and --update runs History to date them") {
        val undated = answer("before", period(upToDate).copy(undatedMatches = matches(7)))
        val still   = answer("after", period(upToDate).copy(undatedMatches = matches(1)))
        for {
          plain   <- server(undated).flatMap(run(_, november))
          updated <- server(undated, still).flatMap(run(_, november.copy(update = true)))
        } yield assertTrue(
          plain.err == "warning: these figures may count games of 7 matches in the wrong period, as History has no " +
            "end date for them: 101, 102, 103, 104, 105 and 2 more. Add --update to run it first.\n",
          updated.requests == Vector("GET stats", HistoryPosted, "follow own", "GET stats"),
          updated.out.contains("after"),
          updated.err == "warning: these figures may count games of 1 match in the wrong period, as History has no " +
            "end date for them: 101. The next History run tries again.\n"
        )
      },
      test("a club History has never completed a run for is told so") {
        val never = answer("alice", allTime(upToDate).copy(lastRunStartedAtOption = None))
        for {
          server <- server(never)
          ran    <- run(server, stats)
        } yield assertTrue(
          ran.out.startsWith("team-alpha, all time\n"),
          ran.err == "warning: these figures may be incomplete. History has never completed a run for this club. " +
            "Add --update to run it first.\n"
        )
      },
      test("a warning while History runs suggests waiting for that run") {
        val running = answer("alice", period(behind).copy(runningJobIdOption = Some("theirs")))
        for {
          server <- server(running)
          ran    <- run(server, november)
        } yield assertTrue(ran.err.endsWith("History is running now; add --update to wait for it.\n"))
      }
    ),
    suite("--update")(
      test("--update on a covered period prints without starting a job") {
        for {
          server <- server(answer("alice", period(upToDate)))
          ran    <- run(server, november.copy(update = true))
        } yield assertTrue(ran.code == 0, ran.out.contains("alice"), ran.requests == Vector("GET stats"))
      },
      test("--update on a period not covered runs History, then prints the new figures") {
        for {
          server <- server(answer("before", period(behind)), answer("after", period(upToDate)))
          ran    <- run(server, november.copy(update = true))
        } yield assertTrue(
          ran.code == 0,
          ran.requests == Vector("GET stats", HistoryPosted, "follow own", "GET stats"),
          ran.out.contains("after"),
          !ran.out.contains("before"),
          ran.err.isEmpty
        )
      },
      test("--update over all time runs History even when the last run left nothing unread") {
        for {
          server <- server(answer("before", allTime(behind)), answer("after", allTime(upToDate)))
          ran    <- run(server, stats.copy(update = true))
        } yield assertTrue(
          ran.requests == Vector("GET stats", HistoryPosted, "follow own", "GET stats"),
          ran.out.contains("complete to 2026-12-01 20:30 UTC")
        )
      },
      test("--update waits for a run in progress, and starts another only if that one left the period short") {
        val running = answer("before", period(behind).copy(runningJobIdOption = Some("theirs")))
        val covered = answer("after", period(upToDate))
        val waited  = Vector("GET stats", "follow theirs", "GET stats")
        for {
          enough <- server(running, covered).flatMap(run(_, november.copy(update = true)))
          // Our own run would do no better with a match that one could not read.
          unread <- server(running, answer("after", period(upToDate).copy(unreadMatches = matches(1))))
            .flatMap(run(_, november.copy(update = true)))
          // A run that fails may have read the matches that were missing all the same.
          failed <- server(theirsFails, ZIO.unit, running, covered).flatMap(run(_, november.copy(update = true)))
          short <- ZIO.foreach(List(allComplete, theirsFails)) { ends =>
            server(ends, ZIO.unit, running, answer("between", period(behind)), covered)
              .flatMap(run(_, november.copy(update = true)))
          }
        } yield assertTrue(
          enough.requests == waited,
          unread.requests == waited,
          unread.err.contains("1 match History has still to read: 101."),
          failed.requests == waited,
          short.forall(_.requests == waited ++ Vector(HistoryPosted, "follow own", "GET stats")),
          (List(enough, unread, failed) ++ short).forall(ran => ran.code == 0 && ran.out.contains("after"))
        )
      },
      test("--update over all time takes a run in progress as enough, and starts its own if that one fails") {
        val running = answer("before", allTime(behind).copy(runningJobIdOption = Some("theirs")))
        val after   = answer("after", allTime(upToDate))
        for {
          done   <- server(running, after).flatMap(run(_, stats.copy(update = true)))
          failed <- server(theirsFails, ZIO.unit, running, after).flatMap(run(_, stats.copy(update = true)))
        } yield assertTrue(
          done.requests == Vector("GET stats", "follow theirs", "GET stats"),
          failed.requests == Vector("GET stats", "follow theirs", HistoryPosted, "follow own", "GET stats"),
          List(done, failed).forall(ran => ran.code == 0 && ran.out.contains("after"))
        )
      },
      test("--update waits for a job that started before its own could, and gives up if none is running") {
        val before  = answer("before", period(behind))
        val running = answer("before", period(behind).copy(runningJobIdOption = Some("theirs")))
        val between = answer("between", period(behind))
        val covered = answer("after", period(upToDate))
        val refused = Vector("GET stats", HistoryPosted, "GET stats")
        for {
          enough <- server(before, running, covered).flatMap(run(_, november.copy(update = true)))
          failed <- server(theirsFails, ZIO.unit, before, running, between, covered)
            .flatMap(run(_, november.copy(update = true)))
          none <- server(Map.empty, ZIO.unit, before).flatMap(run(_, november.copy(update = true)))
        } yield assertTrue(
          enough.requests == refused ++ Vector("follow theirs", "GET stats"),
          failed.requests == refused ++
            Vector("follow theirs", "GET stats", HistoryPosted, "follow own", "GET stats"),
          List(enough, failed).forall { ran =>
            ran.code == 0 && ran.out.contains("after") && !ran.err.contains("refused")
          },
          none.requests == refused,
          none.code == 1,
          none.err.contains("refused")
        )
      },
      test("--update gives up on a job in progress whose log ends while it still runs, having followed it once") {
        val running = answer("before", period(behind).copy(runningJobIdOption = Some("theirs")))
        for {
          server <- server(allComplete.updated("theirs", JobRunStatus.Running), ZIO.unit, running)
          ran    <- run(server, november.copy(update = true))
        } yield assertTrue(
          ran.requests == Vector("GET stats", "follow theirs", "GET stats", HistoryPosted, "GET stats"),
          ran.code == 1,
          !ran.out.contains("before")
        )
        // Following it again would never end.
      } @@ TestAspect.timeout(20.seconds),
      test("--update prints no figures and exits 1 when the History job fails") {
        for {
          server <- server(Map("own" -> JobRunStatus.Failed), ZIO.unit, answer("before", period(behind)))
          ran    <- run(server, november.copy(update = true))
        } yield assertTrue(
          ran.code == 1,
          !ran.out.contains("before"),
          ran.err.endsWith("no figures shown, as History did not complete; leave out --update for those stored\n"),
          ran.requests == Vector("GET stats", HistoryPosted, "follow own")
        )
      },
      test(
        "figures a completed --update still can't complete are printed with a warning that doesn't suggest it again"
      ) {
        val unread = answer("alice", period(upToDate).copy(unreadMatches = matches(1)))
        for {
          server <- server(unread)
          ran    <- run(server, november.copy(update = true))
        } yield assertTrue(
          ran.code == 0,
          ran.out.contains("alice"),
          ran.err == "warning: these figures may leave out the latest games of 1 match History has still to read: " +
            "101. The next History run tries again.\n"
        )
      },
      test("the job's log goes to stderr with --csv or no terminal, and to stdout otherwise") {
        def logOf(cmd: CliCommand.Stats, interactive: Boolean, runningOption: Option[String]) =
          for {
            server <- server(
              answer("a", period(behind).copy(runningJobIdOption = runningOption)),
              answer("a", period(upToDate))
            )
            ran <- run(server, cmd.copy(update = true), interactive)
          } yield (ran.out.contains("log of"), ran.err.contains("log of"))
        for {
          terminal   <- logOf(november, true, None)
          csv        <- logOf(november.copy(csv = true), true, None)
          redirected <- logOf(november, false, None)
          watchedCsv <- logOf(november.copy(csv = true), true, Some("theirs"))
        } yield assertTrue(
          terminal == (true, false),
          List(csv, redirected, watchedCsv).forall(_ == (false, true))
        )
      },
      test("interrupting --update cancels the job it started, and leaves one already in progress running") {
        val stored  = answer("before", period(behind))
        val running = answer("before", period(behind).copy(runningJobIdOption = Some("theirs")))
        for {
          own    <- interrupted(november.copy(update = true), stored)
          theirs <- interrupted(november.copy(update = true), running)
          err    <- TestConsole.outputErr
        } yield assertTrue(
          own == (true, Vector("GET stats", HistoryPosted, "follow own", "cancel own")),
          theirs == (true, Vector("GET stats", "follow theirs")),
          err.exists(_.contains("theirs: left running"))
        )
      }
    )
  )
}
