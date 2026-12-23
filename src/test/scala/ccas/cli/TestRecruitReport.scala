package ccas.cli

import zio.{ExitCode, Task}
import zio.http.{handler, string, Method, Request, Routes}
import zio.test.{assertTrue, Spec, TestConsole, ZIOSpecDefault}

import ccas.analysis.apps.recruitment.RecruitmentReport

/** `ccas recruit --report N` through [[Dispatcher.dispatch]], against a [[FakeCcasServer]] that answers run 152's
  * report, with no terminal, so nothing is copied.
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

  private def recruit(stdout: Boolean): CliCommand.Recruit =
    CliCommand.Recruit(
      server = FakeCcasServer.Url,
      club = ClubChoice(slugOption = None, clubIdOption = None),
      scouting = CliCommand.Scouting(
        criteriaNameOption = None,
        target = None,
        cumulative = false,
        lookbackHours = None,
        sourceClubs = Nil,
        timeLimitMinutes = None,
        explore = None
      ),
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
    for {
      wiring <- TempWiring(Routes(route))
      code   <- Dispatcher.dispatch(wiring)(recruit(stdout), None, FakeCcasServer.Url)
      out    <- TestConsole.output
      err    <- TestConsole.outputErr
    } yield Printed(code, out.mkString, err.mkString)
  }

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
    }
  )
}
