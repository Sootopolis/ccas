package ccas.cli

import zio.{ExitCode, Ref, Task}
import zio.http.{handler, string, Method, Request, Response, Routes}
import zio.test.{assertTrue, Spec, TestConsole, ZIOSpecDefault}

import ccas.analysis.apps.{ClubResolution, NamedClub}
import ccas.analysis.apps.recruitment.RecruitmentReport
import ccas.api.misc.subtypes.{ClubId, ClubSlug}
import ccas.server.routes.ClubResult

/** `ccas recruit --report` through [[Dispatcher.dispatch]], against a [[FakeCcasServer]] that answers run 152's report,
  * asked for by id or as the club's latest, with no terminal, so nothing is copied.
  */
object TestRecruitReport extends ZIOSpecDefault {

  private val reportLines = List(
    "Recruitment run 152",
    "team-alpha's criteria \"default\", version of 2026-03-18 09:00 UTC:",
    "  maxClubs  40  in at most this many clubs",
    "",
    "Started:   2026-11-22T14:05:55Z",
    "Completed: 2026-11-22T14:08:35Z",
    "Duration:  2m 40s",
    "",
    "Evaluated: 5 | Invited: 2",
    "",
    "Rejected: 3",
    "  maxClubs  3"
  )

  private val noScouting = CliCommand.Scouting(
    criteriaNameOption = None,
    target = None,
    cumulative = false,
    lookbackHours = None,
    sourceClubs = Nil,
    timeLimitMinutes = None,
    explore = None
  )

  private def recruit(stdout: Boolean): CliCommand.Recruit =
    CliCommand.Recruit(
      server = FakeCcasServer.Url,
      club = ClubChoice(slugOption = None, clubIdOption = None),
      scouting = noScouting,
      stdout = stdout,
      report = true,
      runIdOption = Some(152),
      noProgress = true
    )

  private case class Printed(code: ExitCode, out: String, err: String)

  /** Runs `ccas recruit --report 152` against a server whose run 152 has `report`. */
  private def reportOf(report: RecruitmentReport, stdout: Boolean): Task[Printed] = {
    val route = Method.GET / "api" / "recruitment" / "runs" / string("runId") / "report" -> handler {
      (_: String, _: Request) => FakeCcasServer.json(report)
    }
    run(recruit(stdout), Routes(route))
  }

  private def run(command: CliCommand.Recruit, routes: Routes[Any, Response]): Task[Printed] =
    for {
      wiring <- TempWiring(routes)
      code   <- Dispatcher.dispatch(wiring)(command, None, FakeCcasServer.Url)
      out    <- TestConsole.output
      err    <- TestConsole.outputErr
    } yield Printed(code, out.mkString, err.mkString)

  private val teamAlpha = NamedClub(ClubId(621), ClubSlug("team-alpha"))

  /** The report `ccas recruit --report --club-id 621` prints with `scouting`'s options, and the parameters it sends. */
  private def latestReportOf(
    scouting: CliCommand.Scouting,
    usernames: List[String],
    stdout: Boolean
  ): Task[(Printed, Map[String, String])] =
    for {
      asked <- Ref.make(Map.empty[String, String])
      route = Method.GET / "api" / "recruitment" / "latest" / "report" -> handler { (req: Request) =>
        val report = RecruitmentReport(reportLines, usernames)
        asked.set(req.url.queryParams.map.map((name, values) => name -> values.mkString("|")))
          .as(FakeCcasServer.json(ClubResult("team-alpha", ClubResolution.Known(teamAlpha), Some(report))))
      }
      command = recruit(stdout).copy(
        club = ClubChoice(slugOption = None, clubIdOption = Some(621L)),
        scouting = scouting,
        runIdOption = None
      )
      printed <- run(command, Routes(route))
      params  <- asked.get
    } yield (printed, params)

  override def spec: Spec[Any, Throwable] = suite("TestRecruitReport")(
    test("recruit --report prints the run's criteria, timing, counts and rejections above the names") {
      for {
        printed <- reportOf(RecruitmentReport(reportLines, List("alice", "bob")), stdout = false)
        names = "alice bob\n\nalice https://www.chess.com/member/alice\nbob https://www.chess.com/member/bob"
      } yield assertTrue(
        printed.code == ExitCode.success,
        printed.out == reportLines.mkString("\n") + "\n\n" + names + "\n"
      )
    },
    test("recruit --report --stdout still prints only the names") {
      for {
        printed <- reportOf(RecruitmentReport(reportLines, List("alice", "bob")), stdout = true)
      } yield assertTrue(printed.code == ExitCode.success, printed.out == "alice\nbob\n")
    },
    test("recruit --report on a run that invited no one prints its report, with no names block") {
      for {
        printed <- reportOf(RecruitmentReport(reportLines, Nil), stdout = false)
      } yield assertTrue(
        printed.code == ExitCode.success,
        printed.out == reportLines.mkString("\n") + "\n",
        printed.err.isEmpty
      )
    },
    test("recruit --report sends the period and the criteria given, and nothing when given neither") {
      val scouting = noScouting.copy(criteriaNameOption = Some("1500-1900 & up"))
      for {
        (_, plain)      <- latestReportOf(noScouting, Nil, stdout = false)
        (_, cumulative) <- latestReportOf(noScouting.copy(cumulative = true), Nil, stdout = false)
        (_, hours)      <- latestReportOf(scouting.copy(lookbackHours = Some(12)), Nil, stdout = false)
      } yield assertTrue(
        plain == Map("clubId" -> "621"),
        cumulative == Map("clubId" -> "621", "cumulative" -> "true"),
        hours == Map("clubId" -> "621", "criteria" -> "1500-1900 & up", "lookbackHours" -> "12")
      )
    },
    test("a period report with --stdout prints only its names") {
      latestReportOf(noScouting.copy(cumulative = true), List("alice", "bob"), stdout = true).map { (printed, _) =>
        assertTrue(printed.code == ExitCode.success, printed.out == "alice\nbob\n")
      }
    },
    test("a period report with --stdout and no names says the period had none, under the criteria if named") {
      val period = noScouting.copy(lookbackHours = Some(12))
      for {
        (all, _)   <- latestReportOf(period, Nil, stdout = true)
        _          <- TestConsole.clearOutput
        (named, _) <- latestReportOf(period.copy(criteriaNameOption = Some("default")), Nil, stdout = true)
      } yield assertTrue(
        all.out.isEmpty,
        all.err == "no invited usernames in that period\n",
        named.out.isEmpty,
        named.err.endsWith("no invited usernames in that period under \"default\"\n")
      )
    }
  )
}
