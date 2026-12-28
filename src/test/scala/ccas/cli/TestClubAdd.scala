package ccas.cli

import zio.{Ref, Task, ZIO}
import zio.http.{handler, Method, Request, Routes}
import zio.json.DecoderOps
import zio.test.{assertTrue, Spec, TestConsole, ZIOSpecDefault}

import ccas.analysis.apps.{ClubCandidate, ClubQuery, ClubRef, ClubResolution, NamedClub}
import ccas.api.misc.subtypes.{ClubId, ClubSlug}
import ccas.server.routes.{ClubRequest, ClubResult}
import ccas.server.routes.ManagedClubRoutes.{ManagedClubResponse, MarkManagedRequest}

/** An interactive `ccas club add` shows which club the name reaches and asks before managing it (#180): through
  * [[Dispatcher.addClub]] with answers fed to the console, and through [[Dispatcher.dispatch]] for a run with no
  * terminal, against a fake server that answers only the names a case gives it.
  */
object TestClubAdd extends ZIOSpecDefault {

  // A slug that says nothing of the club, as Chess.com gives one named in styled letters.
  private val styled     = NamedClub(ClubId(77), ClubSlug("e-e-1"))
  private val styledName = "𝑪𝒉𝒆𝒔𝒔 𝑩é𝒏é𝓕𝒊𝒄𝒆"
  private val question   = "Manage this club? [Y/n] "
  private val shown      = Vector(s"$styledName\n", "https://www.chess.com/club/e-e-1\n", question)

  private def named(slug: String): ClubQuery = ClubQuery.BySlug(ClubSlug(slug))

  /** What a command left behind, `shownFor` and `sent` being what the server was asked, in order. */
  private final case class Ran(
    result: Either[Throwable, Int],
    out: Vector[String],
    err: Vector[String],
    shownFor: List[ClubQuery],
    sent: List[MarkManagedRequest],
    pointerOption: Option[String]
  )

  /** Adds the club typed as `slug`, with `answers` typed at the terminal and `pointerOption` as `current_club`. Each
    * name in `resolutions` resolves so, on both routes, and any other is not found.
    */
  private def add(
    slug: String,
    resolutions: Map[ClubQuery, ClubResolution],
    candidate: ClubCandidate,
    pointerOption: Option[String],
    answers: String*
  ): Task[Ran] = addAs(clubsAdd(slug), resolutions, candidate, pointerOption, answers*)

  private def addAs(
    cmd: CliCommand.ClubsAdd,
    resolutions: Map[ClubQuery, ClubResolution],
    candidate: ClubCandidate,
    pointerOption: Option[String],
    answers: String*
  ): Task[Ran] =
    withServer(resolutions, candidate, pointerOption) { (wiring, api) =>
      TestConsole.feedLines(answers*) *> Dispatcher.addClub(wiring, api, pointerOption, cmd, interactive = true)
    }

  private def withServer(
    resolutions: Map[ClubQuery, ClubResolution],
    candidate: ClubCandidate,
    pointerOption: Option[String]
  )(command: (CliWiring, CcasApiClient) => Task[Int]): Task[Ran] = {
    def answer[A](query: ClubQuery, acted: A): ClubResult[A] = {
      val resolution = resolutions.getOrElse(query, ClubResolution.NotLocal(query))
      ClubResult("x", resolution, resolution.runnable.toOption.map(_ => acted))
    }
    for {
      shownFor <- Ref.make(List.empty[ClubQuery])
      sent     <- Ref.make(List.empty[MarkManagedRequest])
      routes = Routes(
        Method.GET / "api" / "managed-clubs" / "candidate" -> handler { (req: Request) =>
          for {
            query <- ClubRequest.query(req).orDie
            _     <- shownFor.update(_ :+ query)
          } yield FakeCcasServer.json(answer(query, candidate))
        },
        Method.POST / "api" / "managed-clubs" -> handler { (req: Request) =>
          for {
            body <- req.body.asString.orDie
            mark <- ZIO.fromEither(body.fromJson[MarkManagedRequest]).orDieWith(new RuntimeException(_))
            _    <- sent.update(_ :+ mark)
          } yield FakeCcasServer.json(answer(mark.club, !candidate.managed))
        },
        Method.GET / "api" / "managed-clubs" -> handler(FakeCcasServer.json(List.empty[ManagedClubResponse]))
      )
      wiring  <- TempWiring(routes)
      _       <- TempWiring.storePointer(wiring, pointerOption)
      api     <- FakeCcasServer.api(routes)
      result  <- command(wiring, api).either
      out     <- TestConsole.output
      err     <- TestConsole.outputErr
      shown   <- shownFor.get
      added   <- sent.get
      pointer <- TempWiring.storedPointer(wiring)
    } yield Ran(result = result, out = out, err = err, shownFor = shown, sent = added, pointerOption = pointer)
  }

  private def clubsAdd(slug: String): CliCommand.ClubsAdd =
    CliCommand.ClubsAdd(server = FakeCcasServer.Url, slugOption = Some(slug), clubIdOption = None)

  private val byId: ClubQuery = ClubQuery.ById(styled.clubId)

  private val known: Map[ClubQuery, ClubResolution] =
    Map(named("e-e-1") -> ClubResolution.Known(styled), byId -> ClubResolution.Known(styled))

  private val unmanaged = ClubCandidate(name = styledName, managed = false)
  private val managed   = unmanaged.copy(managed = true)

  // A yes sends what reached the club, with the id of the club that was shown.
  private def confirmed(query: ClubQuery) = MarkManagedRequest(query, Some(styled.clubId))

  override def spec: Spec[Any, Throwable] = suite("TestClubAdd")(
    test("club add shows the club's display name and URL before asking, and a yes adds it") {
      add("e-e-1", known, unmanaged, pointerOption = None, "").map { ran =>
        assertTrue(
          ran.result == Right(0),
          ran.out == shown :+ "now managing e-e-1\n",
          ran.sent == List(confirmed(named("e-e-1")))
        )
      }
    },
    test("a no adds nothing, and leaves current_club alone") {
      add("e-e-1", known, unmanaged, pointerOption = Some("e-e-1"), "n").map { ran =>
        assertTrue(
          ran.result == Right(0),
          ran.out == shown :+ "Not added.\n",
          ran.sent.isEmpty,
          ran.pointerOption.contains("e-e-1")
        )
      }
    },
    test("a terminal that closes at the question adds nothing") {
      add("e-e-1", known, unmanaged, pointerOption = None).map { ran =>
        assertTrue(ran.result == Right(0), ran.sent.isEmpty)
      }
    },
    test("a yes adds the club that was shown, an ambiguous name being settled only once") {
      val holders     = List(ClubRef(ClubId(76), Some(ClubSlug("other-now"))), ClubRef.of(styled))
      val resolutions = known + (named("shared") -> ClubResolution.Ambiguous(ClubSlug("shared"), holders))
      add("shared", resolutions, unmanaged, pointerOption = None, "2", "y").map { ran =>
        assertTrue(
          ran.out == shown :+ "now managing e-e-1\n",
          ran.shownFor == List(named("shared"), byId),
          ran.sent == List(confirmed(byId))
        )
      }
    },
    // The slug shown may still be another club's name on the server, and the id may reach nothing there yet.
    test("a yes sends the name that found the club, not the slug shown, with the id of the club shown") {
      val renamed = ClubResolution.Renamed(styled, ClubSlug("typed"))
      add("typed", Map(named("typed") -> renamed), unmanaged, pointerOption = None, "y").map { ran =>
        assertTrue(ran.out == shown :+ "now managing e-e-1\n", ran.sent == List(confirmed(named("typed"))))
      }
    },
    test("a former name is noted once, and takes a current_club holding it along") {
      val renamed = ClubResolution.Renamed(styled, ClubSlug("old-name"))
      add("old-name", known + (named("old-name") -> renamed), unmanaged, Some("old-name"), "y").map { ran =>
        assertTrue(
          ran.err == Vector("note: 'old-name' is a former name of 'e-e-1'; using 'e-e-1'\n"),
          ran.pointerOption.contains("77:e-e-1")
        )
      }
    },
    test("a name that has changed hands says so once, and that it took current_club with it") {
      val moved =
        ClubResolution.Moved(styled, ClubSlug("taken"), List(ClubRef(ClubId(76), Some(ClubSlug("other-now")))))
      add("taken", known + (named("taken") -> moved), unmanaged, Some("taken"), "y").map { ran =>
        assertTrue(
          ran.err.size == 2,
          ran.err.head.contains("'taken' now belongs to club #77 (now e-e-1) on Chess.com, not to #76 (now other-now)"),
          ran.err.last.contains("your current club, 'taken', now means club #77 (now e-e-1)"),
          ran.pointerOption.contains("77:e-e-1")
        )
      }
    },
    // Sending it is what gives a managed club that lost its name the new one it was just found under.
    test("a club already managed is not asked about, but is still sent") {
      add("e-e-1", known, managed, pointerOption = None).map { ran =>
        assertTrue(
          ran.result == Right(0),
          ran.out == Vector("already managing e-e-1\n"),
          ran.sent == List(confirmed(named("e-e-1")))
        )
      }
    },
    test("a club Chess.com doesn't have fails without a question, or a hint to run club add for the current club") {
      add("nobody", known, unmanaged, pointerOption = Some("nobody"), "y").map { ran =>
        assertTrue(
          ran.result == Left(CliError("Club not found: nobody", 1)),
          ran.out.isEmpty,
          ran.err.isEmpty,
          ran.sent.isEmpty
        )
      }
    },
    test("a current club this server has no record of keeps its hint, since club add can't reach it by id") {
      val unknownId = CliCommand.ClubsAdd(server = FakeCcasServer.Url, slugOption = None, clubIdOption = Some(5L))
      addAs(unknownId, known, unmanaged, pointerOption = Some("5:foo")).map { ran =>
        assertTrue(
          ran.result == Left(CliError("Club not found: #5", 1)),
          ran.err.exists(_.contains("'foo' is your current club, #5, which this server has no record of"))
        )
      }
    },
    test("with no terminal, club add asks nothing and adds the club") {
      withServer(known, unmanaged, pointerOption = None) { (wiring, _) =>
        Dispatcher.dispatch(wiring)(clubsAdd("e-e-1"), None, FakeCcasServer.Url).map(_.code)
      }.map { ran =>
        assertTrue(
          ran.result == Right(0),
          ran.out == Vector("now managing e-e-1\n"),
          ran.shownFor.isEmpty,
          ran.sent == List(MarkManagedRequest(named("e-e-1"), confirmedClubIdOption = None))
        )
      }
    }
  )
}
