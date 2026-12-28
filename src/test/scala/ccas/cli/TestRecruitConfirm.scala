package ccas.cli

import zio.{durationInt, ExitCode, Ref, Task, UIO, ZIO}
import zio.http.{handler, string, Method, Request, Response, Route, Routes, Status}
import zio.json.DecoderOps
import zio.test.{assertTrue, Spec, TestConsole, ZIOSpecDefault}

import ccas.analysis.apps.{ClubQuery, ClubResolution, NamedClub}
import ccas.analysis.apps.recruitment.CriteriaSpec
import ccas.analysis.tables.RecruitmentCriteria
import ccas.api.misc.subtypes.{ClubId, ClubSlug}
import ccas.server.routes.{ClubRequest, ClubResult}
import ccas.server.routes.JobRoutes.{ClubJobResult, ConfirmResult, InvitedUsernames, RecruitmentRequest}
import ccas.server.routes.RecruitmentCriteriaRoutes.CriteriaView

/** An interactive `ccas recruit` shows the criteria it would run under and asks before submitting, then asks before
  * marking invites (#485), calling the operator back to that second question (#533): through
  * [[Dispatcher.confirmCriteria]] with a submit that records what it was asked to run, through [[Dispatcher.scout]]
  * for what a confirmed run sends, through [[Dispatcher.dispatch]] for a run with no terminal, and through
  * [[Dispatcher.confirmFlow]] for the invite prompt and what it copies (#708), against a [[FakeCcasServer]] that knows
  * one set of criteria of one club.
  */
object TestRecruitConfirm extends ZIOSpecDefault {

  private val alpha       = NamedClub(ClubId(1), ClubSlug("team-alpha"))
  private val byAlphaName = ClubQuery.BySlug(alpha.slug)
  private val named       = ClubTarget(byAlphaName, "team-alpha")
  private val shownId     = 7L
  private val recap =
    List("team-alpha's criteria \"default\", version of 2026-03-18:", "  maxClubs  40  in at most this many clubs")

  // Answers the criteria named `default` for the club named `team-alpha` as `resolution` resolves it, and 400 for
  // anything else, so a case pins the name and the club the command asked about. Counts the requests it answers.
  private def criteriaRoute(resolution: ClubResolution, asked: Ref[Int]): Route[Any, Nothing] =
    Method.GET / "api" / "recruitment-criteria" / string("name") -> handler { (name: String, req: Request) =>
      val view = CriteriaView(Some(shownId), CriteriaSpec.fromCriteria(RecruitmentCriteria.defaultDaily), recap)
      asked.update(_ + 1) *> ClubRequest.query(req).option.map { queryOption =>
        if (name == "default" && queryOption.contains(byAlphaName)) {
          FakeCcasServer.json(ClubResult(byAlphaName.describe, resolution, resolution.runnable.toOption.map(_ => view)))
        } else { Response.status(Status.BadRequest) }
      }
    }

  /** Runs the confirmation with a submit that records the club and criteria it was asked to run, and answers 7. */
  private def confirm(
    resolution: ClubResolution,
    nonDefaultServerOption: Option[String]
  ): Task[(Int, List[(ClubTarget, Option[Long])])] =
    for {
      asked     <- Ref.make(0)
      submitted <- Ref.make(List.empty[(ClubTarget, Option[Long])])
      routes = Routes(criteriaRoute(resolution, asked))
      wiring <- TempWiring(routes)
      api    <- FakeCcasServer.api(routes)
      code <- Dispatcher.confirmCriteria(wiring, api, None, nonDefaultServerOption, named, "default") {
        (target, criteriaId) =>
          submitted.update(_ :+ (target -> criteriaId)).as(7)
      }
      targets <- submitted.get
    } yield (code, targets)

  // The recruit submit route, recording each request and answering that no job started, so nothing is followed.
  private def recruitSubmit(sent: Ref[List[RecruitmentRequest]]): Route[Any, Nothing] =
    Method.POST / "api" / "jobs" / "recruitment" -> handler { (req: Request) =>
      for {
        body <- req.body.asString.orElseSucceed("")
        _    <- ZIO.foreachDiscard(body.fromJson[RecruitmentRequest].toOption)(r => sent.update(_ :+ r))
      } yield FakeCcasServer.json(
        ClubJobResult(byAlphaName.describe, None, Some("refused by the test"), ClubResolution.Known(alpha))
      )
    }

  private def recruit: CliCommand.Recruit =
    CliCommand.Recruit(
      server = FakeCcasServer.Url,
      club = ClubChoice(slugOption = Some("team-alpha"), clubIdOption = None),
      scouting = CliCommand.Scouting(
        criteriaNameOption = None,
        target = None,
        cumulative = false,
        lookbackHours = None,
        sourceClubs = Nil,
        timeLimitMinutes = None,
        explore = None
      ),
      stdout = false,
      report = false,
      runIdOption = None,
      noProgress = true
    )

  private def output: UIO[String] = TestConsole.output.map(_.mkString)

  override def spec: Spec[Any, Throwable] = suite("TestRecruitConfirm")(
    test("a declined confirmation starts no run and names the command that edits the criteria") {
      for {
        _                   <- TestConsole.feedLines("n")
        (code, submittedTo) <- confirm(ClubResolution.Known(alpha), None)
        out                 <- output
      } yield assertTrue(
        code == 0,
        submittedTo.isEmpty,
        out.contains(recap.mkString("\n")),
        out.contains("Run with these criteria? [Y/n]"),
        out.contains("Not started. Edit the criteria with: "),
        out.contains("ccas recruitment-criteria set --club team-alpha default")
      )
    },
    test("a declined confirmation against a server other than the default names it in the command") {
      for {
        _   <- TestConsole.feedLines("n")
        _   <- confirm(ClubResolution.Known(alpha), Some("http://localhost:8081"))
        out <- output
      } yield assertTrue(
        out.contains("ccas recruitment-criteria set --server http://localhost:8081 --club team-alpha default")
      )
    },
    test("a confirmed run is submitted, by id, to the club settled while confirming") {
      val renamed = ClubResolution.Renamed(NamedClub(ClubId(1), ClubSlug("team-alpha-now")), alpha.slug)
      for {
        _                   <- TestConsole.feedLines("")
        (code, submittedTo) <- confirm(renamed, None)
        out                 <- output
      } yield assertTrue(
        code == 7,
        submittedTo.map(_._1.query) == List(ClubQuery.ById(ClubId(1))),
        !out.contains("Not started.")
      )
    },
    test("a confirmed run sends the version of the criteria it showed") {
      for {
        _     <- TestConsole.feedLines("y")
        asked <- Ref.make(0)
        sent  <- Ref.make(List.empty[RecruitmentRequest])
        routes = Routes(criteriaRoute(ClubResolution.Known(alpha), asked), recruitSubmit(sent))
        wiring <- TempWiring(routes)
        api    <- FakeCcasServer.api(routes)
        follower = JobFollower(api, 1.minute, 1.milli, 3, showProgress = false, wiring.recentJobsFile)
        _         <- Dispatcher.scout(wiring, api, follower, recruit, None, None, interactiveConfirm = true)
        submitted <- sent.get
      } yield assertTrue(submitted.map(_.confirmedCriteriaIdOption) == List(Some(shownId)))
    },
    test("criteria the server has no club for stop the run before it asks") {
      for {
        exit <- confirm(ClubResolution.NotLocal(byAlphaName), None).exit
        out  <- output
      } yield assertTrue(exit.isFailure, !out.contains("Run with these criteria?"))
    },
    test("a recruit with no terminal submits without reading, asking about or vouching for the criteria") {
      for {
        asked <- Ref.make(0)
        sent  <- Ref.make(List.empty[RecruitmentRequest])
        routes = Routes(criteriaRoute(ClubResolution.Known(alpha), asked), recruitSubmit(sent))
        wiring    <- TempWiring(routes)
        code      <- Dispatcher.dispatch(wiring)(recruit, None, FakeCcasServer.Url)
        askedFor  <- asked.get
        submitted <- sent.get
        out       <- output
      } yield assertTrue(
        code == ExitCode(1),
        askedFor == 0,
        submitted.map(r => (r.club, r.confirmedCriteriaIdOption)) == List((byAlphaName, None)),
        !out.contains("Run with these criteria?")
      )
    },
    test("source clubs given as their pages' addresses are sent as slugs, confirmed or not") {
      val pasted = recruit.copy(scouting =
        recruit.scouting.copy(sourceClubs = List("team-beta", "https://www.chess.com/club/Devon-Chess"))
      )
      for {
        _     <- TestConsole.feedLines("y")
        asked <- Ref.make(0)
        sent  <- Ref.make(List.empty[RecruitmentRequest])
        routes = Routes(criteriaRoute(ClubResolution.Known(alpha), asked), recruitSubmit(sent))
        wiring <- TempWiring(routes)
        api    <- FakeCcasServer.api(routes)
        follower = JobFollower(api, 1.minute, 1.milli, 3, showProgress = false, wiring.recentJobsFile)
        _         <- Dispatcher.scout(wiring, api, follower, pasted, None, None, interactiveConfirm = true)
        _         <- Dispatcher.dispatch(wiring)(pasted, None, FakeCcasServer.Url)
        submitted <- sent.get
        slugs = Some(List(ClubSlug("team-beta"), ClubSlug("devon-chess")))
      } yield assertTrue(submitted.map(_.options.sourceClubs) == List(slugs, slugs))
    },
    test("the invite prompt names the club the candidates are invited to") {
      for {
        prompted <- invitePrompt(found = List("alice"), earlier = Nil, answer = "n")
      } yield assertTrue(
        prompted.output.contains("Mark all 1 as invited to team-alpha and copy to clipboard? [Y/n]"),
        prompted.output.contains("Left 1 as deferred")
      )
    },
    test("the invite prompt alerts as it opens, naming how many candidates wait and for which club") {
      for {
        prompted <- invitePrompt(found = List("alice", "bob"), earlier = Nil, answer = "n")
      } yield assertTrue(prompted.alerts == List("2 found for team-alpha: confirm the invites"))
    },
    test("a run that found no candidates raises no alert, and with no earlier invites copies nothing") {
      for {
        prompted <- invitePrompt(found = Nil, earlier = Nil, answer = "y")
      } yield assertTrue(
        prompted.output.contains("No candidates found."),
        !prompted.output.contains("Invited earlier"),
        prompted.alerts.isEmpty,
        prompted.copied.isEmpty
      )
    },
    test("confirming a run that counts only itself prints and copies its own invites") {
      for {
        prompted <- invitePrompt(found = List("alice", "bob"), earlier = Nil, answer = "y")
      } yield assertTrue(
        prompted.output.contains("Marked 2 as invited.\nalice bob\n"),
        prompted.copied.map(_.names) == List("alice bob"),
        prompted.copied.map(_.summary) == List("2 usernames + profile URLs")
      )
    },
    test("the invite prompt says how many earlier invites will be copied too") {
      for {
        prompted <- invitePrompt(found = List("alice", "bob"), earlier = List("carol"), answer = "n")
      } yield assertTrue(
        prompted.output.contains(
          "Mark all 2 as invited to team-alpha and copy to clipboard with the 1 invited earlier? [Y/n]"
        )
      )
    },
    test("confirming prints and copies everyone the run counts") {
      for {
        prompted <- invitePrompt(found = List("alice", "bob"), earlier = List("carol"), answer = "y")
      } yield assertTrue(
        prompted.output.contains("Marked 2 as invited.\nAll 3, earlier invites included:\ncarol alice bob\n"),
        prompted.copied.map(_.names) == List("carol alice bob"),
        prompted.copied.map(_.summary) == List("3 usernames + profile URLs")
      )
    },
    test("a run that finds nobody new still prints and copies the earlier invites, without asking") {
      for {
        prompted <- invitePrompt(found = Nil, earlier = List("carol", "dave"), answer = "n")
      } yield assertTrue(
        prompted.output.contains("No candidates found.\nInvited earlier: 2\ncarol dave\n"),
        !prompted.output.contains("[Y/n]"),
        prompted.alerts.isEmpty,
        prompted.copied.map(_.names) == List("carol dave")
      )
    },
    test("declining copies nothing, earlier invites included") {
      for {
        prompted <- invitePrompt(found = List("alice"), earlier = List("carol"), answer = "n")
      } yield assertTrue(prompted.output.contains("Left 1 as deferred"), prompted.copied.isEmpty)
    }
  )

  private case class Copied(payload: String, summary: String) {

    /** The paste-ready line the copied block opens with. */
    def names: String = payload.takeWhile(_ != '\n')
  }

  private case class Prompted(output: String, alerts: List[String], copied: List[Copied])

  /** Runs the invite prompt for a job that found `found` and counts `earlier` as already invited, answering it with
    * `answer`, and returns what it printed, each alert and each copy.
    */
  private def invitePrompt(found: List[String], earlier: List[String], answer: String): Task[Prompted] = {
    val routes = Routes(
      Method.GET / "api" / "jobs" / string("jobId") / "recruitment" / "found" -> handler { (_: String, _: Request) =>
        FakeCcasServer.json(InvitedUsernames(found))
      },
      Method.GET / "api" / "jobs" / string("jobId") / "recruitment" / "invited" -> handler { (_: String, _: Request) =>
        FakeCcasServer.json(InvitedUsernames(earlier))
      },
      Method.POST / "api" / "jobs" / string("jobId") / "recruitment" / "confirm" -> handler { (_: String, _: Request) =>
        FakeCcasServer.json(ConfirmResult(found.size, earlier ++ found))
      }
    )
    for {
      alerts <- Ref.make(List.empty[String])
      copied <- Ref.make(List.empty[Copied])
      _      <- TestConsole.feedLines(answer)
      api    <- FakeCcasServer.api(routes)
      _ <- Dispatcher.confirmFlow(
        api,
        "team-alpha",
        "job-1",
        alert = text => alerts.update(_ :+ text),
        copy = (payload, summary) => copied.update(_ :+ Copied(payload, summary))
      )
      out    <- output
      sent   <- alerts.get
      copies <- copied.get
    } yield Prompted(out, sent, copies)
  }
}
