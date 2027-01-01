package ccas.cli

import java.nio.file.{Files, Path}
import java.nio.file.attribute.FileTime
import java.time.Instant

import scala.jdk.CollectionConverters.*

import zio.{ExitCode, NonEmptyChunk, Ref, Task, UIO, ZIO}
import zio.http.{handler, string, Method, Request, Response, Route, Routes, Status}
import zio.json.{DecoderOps, JsonDecoder}
import zio.test.{assertTrue, Spec, TestAspect, TestConsole, ZIOSpecDefault}

import ccas.analysis.apps.{ClubQuery, ClubRef, ClubResolution, NamedClub}
import ccas.analysis.apps.stats.{StatsAnswer, StatsCoverage, StatsReport}
import ccas.analysis.apps.stats.StatsUtils.{MemberContribution, PlayerBoardStats}
import ccas.api.misc.subtypes.{ClubId, ClubSlug, PlayerId, Username}
import ccas.server.jobs.JobOptions.{ClubDataOptions, MatchRefOptions, MembershipOptions}
import ccas.server.routes.{ClubRequest, ClubResult}
import ccas.server.routes.BlacklistRoutes.{BlacklistEntryResponse, CreateBlacklistRequest}
import ccas.server.routes.ClubRoutes.{ClubInfo, ClubsResponse}
import ccas.server.routes.JobRoutes.{ClubDataRequest, ClubJobResult, JobResult, MatchRefRequest, MembershipRequest}
import ccas.server.routes.ManagedClubRoutes.{ManagedClubResponse, MarkManagedRequest}
import ccas.server.routes.RecruitmentCriteriaRoutes.AliasSummary
import ccas.server.routes.SettingRoutes.{SetSettingRequest, SettingState, SettingView}
import ccas.server.scheduler.MisfirePolicy
import ccas.utils.errors.ErrorResponse

/** Runs whole commands through [[Dispatcher.dispatch]] against a [[FakeCcasServer]] and a [[TempWiring]], and pins what
  * each leaves behind: the `current_club` stored, the names cached for completion, and the job ids recorded.
  * `blacklist list` stands in for the synchronous commands that name a club and `membership --detach` for a submit,
  * beside `club add` and `remove`, so no case reaches a prompt, a progress bar or the clipboard.
  */
object TestDispatcherEndToEnd extends ZIOSpecDefault {

  private val alphaSlug = ClubSlug("team-alpha")
  private val alpha     = NamedClub(ClubId(1), alphaSlug)
  private val beta      = NamedClub(ClubId(2), ClubSlug("team-beta"))

  private val byAlphaName: ClubQuery = ClubQuery.BySlug(alphaSlug)

  private def managed(club: NamedClub): ManagedClubResponse =
    ManagedClubResponse(
      clubId = ClubId.unwrap(club.clubId),
      slugOption = Some(ClubSlug.unwrap(club.slug)),
      name = s"Club ${ClubId.unwrap(club.clubId)}",
      markedAt = "2026-11-01T00:00:00Z"
    )

  // --- The fake server ---

  // Each club-naming route answers only the query the test expects, and 400 to any other, so a case pins what the
  // command asked as well as what it did with the answer.
  private def onlyFor(asked: ClubQuery, answer: => Response)(queryOption: Option[ClubQuery]): Response =
    if (queryOption.contains(asked)) { answer }
    else { Response.status(Status.BadRequest) }

  private def paramsNaming(req: Request): UIO[Option[ClubQuery]] = ClubRequest.query(req).option

  private def bodyNaming[A: JsonDecoder](req: Request)(club: A => ClubQuery): UIO[Option[ClubQuery]] =
    req.body.asString.map(_.fromJson[A].toOption.map(club)).orElseSucceed(None)

  private def blacklistList(asked: ClubQuery, resolution: ClubResolution): Route[Any, Nothing] =
    Method.GET / "api" / "blacklist" -> handler { (req: Request) =>
      val entries = resolution.runnable.toOption.map(_ => List.empty[BlacklistEntryResponse])
      paramsNaming(req).map(onlyFor(asked, FakeCcasServer.json(ClubResult(asked.describe, resolution, entries))))
    }

  // Answers with the usernames it was sent, as the server does for players who haven't been renamed.
  private val blacklistAdd: Route[Any, Nothing] =
    Method.POST / "api" / "blacklist" -> handler { (req: Request) =>
      req.body.asString.orDie.map(_.fromJson[CreateBlacklistRequest].toOption).map { bodyOption =>
        val names = bodyOption.map(_.usernames.map(Username.unwrap))
        val added = FakeCcasServer.json(ClubResult(byAlphaName.describe, ClubResolution.Known(alpha), names))
        onlyFor(byAlphaName, added)(bodyOption.map(_.club))
      }
    }

  private def blacklistRemove(username: String): Route[Any, Nothing] =
    Method.DELETE / "api" / "blacklist" / string("username") -> handler { (asked: String, req: Request) =>
      val removed = FakeCcasServer.json(ClubResult(byAlphaName.describe, ClubResolution.Known(alpha), Some(true)))
      paramsNaming(req).map(queryOption => onlyFor(byAlphaName, removed)(queryOption.filter(_ => asked == username)))
    }

  private def clubAdd(asked: ClubQuery, resolution: ClubResolution): Route[Any, Nothing] =
    Method.POST / "api" / "managed-clubs" -> handler { (req: Request) =>
      val added = resolution.runnable.toOption.map(_ => true)
      bodyNaming[MarkManagedRequest](req)(_.club)
        .map(onlyFor(asked, FakeCcasServer.json(ClubResult(asked.describe, resolution, added))))
    }

  private def clubRemove(asked: ClubQuery, resolution: ClubResolution): Route[Any, Nothing] =
    Method.DELETE / "api" / "managed-clubs" -> handler { (req: Request) =>
      val removed = resolution.reachedOption.map(_ => true)
      paramsNaming(req).map(onlyFor(asked, FakeCcasServer.json(ClubResult(asked.describe, resolution, removed))))
    }

  // Answers only the options it expects, as it does the club.
  private def membershipSubmit(
    asked: ClubQuery,
    resolution: ClubResolution,
    options: MembershipOptions,
    jobId: String
  ): Route[Any, Nothing] =
    Method.POST / "api" / "jobs" / "membership" -> handler { (req: Request) =>
      val result = ClubJobResult(
        club = asked.describe,
        jobIdOption = resolution.runnable.toOption.map(_ => jobId),
        error = None,
        resolution = resolution
      )
      req.body.asString.orDie
        .map(_.fromJson[MembershipRequest].toOption.filter(_.options == options).map(_.clubs.head))
        .map(onlyFor(asked, FakeCcasServer.json(List(result))))
    }

  // Records each body it can read, and answers with `jobId`.
  private def clublessSubmit[A: JsonDecoder](kind: String, bodies: Ref[List[A]], jobId: String): Route[Any, Nothing] =
    Method.POST / "api" / "jobs" / kind -> handler { (req: Request) =>
      req.body.asString.orDie.map(_.fromJson[A]).flatMap {
        case Right(body) => bodies.update(_ :+ body).as(FakeCcasServer.json(JobResult(Some(jobId), None)))
        case Left(_)     => ZIO.succeed(Response.status(Status.BadRequest))
      }
    }

  // Answers only the dates it expects, as it does the club, with figures that leave nothing out.
  private def stats(
    asked: ClubQuery,
    since: Option[String],
    until: Option[String],
    players: List[MemberContribution]
  ): Route[Any, Nothing] =
    Method.GET / "api" / "stats" -> handler { (req: Request) =>
      val coverage = StatsCoverage(
        windowEndOption = until.map(_ => Instant.parse("2026-12-01T06:00:00Z")),
        lastRunStartedAtOption = Some(Instant.parse("2026-12-02T08:30:00Z")),
        unreadMatches = Nil,
        undatedMatches = Nil,
        runningJobIdOption = None
      )
      val figures = StatsAnswer(players, unidentifiedBoards = Nil, coverage)
      val answer  = FakeCcasServer.json(ClubResult(asked.describe, ClubResolution.Known(alpha), Some(figures)))
      val dated   = req.queryParam("since") == since && req.queryParam("until") == until
      paramsNaming(req).map(queryOption => onlyFor(asked, answer)(queryOption.filter(_ => dated)))
    }

  private def managedClubs(clubs: List[NamedClub]): Route[Any, Nothing] =
    Method.GET / "api" / "managed-clubs" -> handler(FakeCcasServer.json(clubs.map(managed)))

  // Fails for a club it isn't given, and answers for one that holds no name as the server does, with no result.
  private def criteria(byClub: (ClubResolution, List[String])*): Route[Any, Nothing] =
    Method.GET / "api" / "recruitment-criteria" -> handler { (req: Request) =>
      paramsNaming(req).map { queryOption =>
        byClub
          .find((club, _) => club.reachedOption.exists(ref => queryOption.contains(ClubQuery.ById(ref.clubId))))
          .fold(Response.status(Status.InternalServerError)) { (club, names) =>
            val listed = names.map(AliasSummary(_, "2026-11-01T00:00:00Z", 1L))
            FakeCcasServer.json(ClubResult("asked", club, club.runnable.toOption.map(_ => listed)))
          }
      }
    }

  private def allClubs(clubs: List[NamedClub]): Route[Any, Nothing] =
    Method.GET / "api" / "clubs" -> handler {
      FakeCcasServer.json(ClubsResponse(clubs.map(club => ClubInfo(club.slug, "Some Club"))))
    }

  // Stores a value for `key` it is sent whole, and refuses any other with `refusal`, as the server would.
  private def settingPut(key: String, value: String, refusal: String): Route[Any, Nothing] =
    Method.PUT / "api" / "settings" / string("key") -> handler { (asked: String, req: Request) =>
      req.body.asString.orDie.map(_.fromJson[SetSettingRequest]).map {
        case Right(body) if asked == key && body.value == value =>
          FakeCcasServer.json(SettingView(key, Some(value), Some("60"), SettingState.Stored))
        case _ => FakeCcasServer.json(ErrorResponse(refusal)).status(Status.BadRequest)
      }
    }

  // --- Running a command ---

  private val membership = CliCommand.Membership(
    server = FakeCcasServer.Url,
    clubs = ClubsChoice(slugs = List("team-alpha"), clubIdOption = None, all = false),
    window = CliCommand.DateWindow(since = None, until = None),
    following = CliCommand.Following(noProgress = false, detach = true)
  )

  private val clubData = CliCommand.AdminClubData(
    server = FakeCcasServer.Url,
    clubs = Nil,
    clubIdOption = None,
    minAgeHours = None,
    following = CliCommand.Following(noProgress = false, detach = true)
  )

  private val matchRef = CliCommand.AdminMatchRef(
    server = FakeCcasServer.Url,
    forceSkipped = false,
    upgradeRefs = false,
    following = CliCommand.Following(noProgress = false, detach = true)
  )

  /** What a command left behind. `cachedOption` is `None` when there is no clubs cache at all, and `criteriaOption` when
    * there is none of criteria names.
    */
  private final case class Ran(
    code: ExitCode,
    out: Vector[String],
    err: Vector[String],
    pointerOption: Option[String],
    cachedOption: Option[List[String]],
    criteriaOption: Option[List[String]],
    recentJobs: List[String]
  )

  /** Runs `cmd` with `pointerOption` stored as `current_club`, as `Main` would have loaded it, then reads the files. */
  private def run(wiring: CliWiring, pointerOption: Option[String], cmd: CliCommand.ServerCommand): Task[Ran] =
    for {
      _       <- TempWiring.storePointer(wiring, pointerOption)
      code    <- Dispatcher.dispatch(wiring)(cmd, pointerOption, FakeCcasServer.Url)
      out     <- TestConsole.output
      err     <- TestConsole.outputErr
      pointer <- TempWiring.storedPointer(wiring)
      cached  <- linesIfPresent(wiring.clubsFile)
      names   <- linesIfPresent(wiring.criteriaFile)
      jobs    <- linesIfPresent(wiring.recentJobsFile)
    } yield Ran(
      code = code,
      out = out,
      err = err,
      pointerOption = pointer,
      cachedOption = cached,
      criteriaOption = names,
      recentJobs = jobs.getOrElse(Nil)
    )

  private def linesIfPresent(file: Path): Task[Option[List[String]]] =
    ZIO.attemptBlocking(Option.when(Files.exists(file))(Files.readAllLines(file).asScala.toList))

  private def listBlacklist(clubOption: Option[String]): CliCommand.BlacklistList =
    CliCommand.BlacklistList(server = FakeCcasServer.Url, club = ClubChoice(clubOption, None))

  private def addClub(slug: String): CliCommand.ClubsAdd =
    CliCommand.ClubsAdd(server = FakeCcasServer.Url, slugOption = Some(slug), clubIdOption = None)

  private def removeClub(slug: String): CliCommand.ClubsRemove =
    CliCommand.ClubsRemove(server = FakeCcasServer.Url, slugOption = Some(slug), clubIdOption = None)

  private val allTimeStats: CliCommand.Stats =
    CliCommand.Stats(
      server = FakeCcasServer.Url,
      club = ClubChoice(slugOption = Some("team-alpha"), clubIdOption = None),
      window = CliCommand.DateWindow(since = None, until = None),
      minGames = None,
      limit = None,
      csv = false,
      update = false,
      noProgress = false
    )

  private def players(count: Int): List[MemberContribution] =
    (1 to count).toList.map { n =>
      val won = PlayerBoardStats(boards = n, games = n, wins = n, draws = 0, losses = 0, pointsX2 = 2 * n)
      MemberContribution(PlayerId(n.toLong), s"player-$n", raw = won, fairPlay = won)
    }

  /** A server that manages `clubs` and has the criteria names given, for a command that changes none of them. */
  private def criteriaWiring(clubs: List[NamedClub])(byClub: (ClubResolution, List[String])*): UIO[CliWiring] =
    TempWiring(
      Routes(blacklistList(byAlphaName, ClubResolution.Known(alpha)), managedClubs(clubs), criteria(byClub*))
    )

  /** Stores `slugs` as a clubs cache written just now, so the TTL alone would keep it. */
  private def freshCache(wiring: CliWiring, slugs: List[String]): UIO[Unit] =
    CompletionCache.writeNames(wiring.clubsFile, slugs).unit

  override def spec: Spec[Any, Throwable] = suite("TestDispatcherEndToEnd")(
    test("--misfire reads each policy as the server spells it, or without its underscore, and refuses another") {
      for {
        read    <- ZIO.foreach(List("skip", "catch_up", "CatchUp", " catchup "))(Dispatcher.parseMisfire)
        refused <- Dispatcher.parseMisfire("later").either
      } yield assertTrue(
        read == List(MisfirePolicy.Skip, MisfirePolicy.CatchUp, MisfirePolicy.CatchUp, MisfirePolicy.CatchUp),
        refused == Left(CliError("invalid --misfire 'later' (expected skip or catch_up)", 2))
      )
    },
    suite("current_club")(
      test("an id pointer to a renamed club is rewritten with the name the club holds now") {
        val renamed = NamedClub(ClubId(1), ClubSlug("new-name"))
        for {
          wiring <- TempWiring(
            Routes(blacklistList(ClubQuery.ById(ClubId(1)), ClubResolution.Known(renamed)), managedClubs(Nil))
          )
          ran <- run(wiring, Some("1:old-name"), listBlacklist(None))
        } yield assertTrue(ran.code == ExitCode.success, ran.pointerOption.contains("1:new-name"))
      },
      test("a bare pointer gains its club's id from the first command that reaches it") {
        for {
          wiring <- TempWiring(Routes(blacklistList(byAlphaName, ClubResolution.Known(alpha)), managedClubs(Nil)))
          ran    <- run(wiring, Some("team-alpha"), listBlacklist(None))
        } yield assertTrue(ran.code == ExitCode.success, ran.pointerOption.contains("1:team-alpha"))
      },
      // #386: holding the pointer back once did not keep it, so it follows the name and says so.
      test("a bare pointer whose name moved is repointed at the club holding it, and says so") {
        val holder = NamedClub(ClubId(8), alphaSlug)
        val moved  = ClubResolution.Moved(club = holder, requested = alphaSlug, previous = List(ClubRef.of(alpha)))
        for {
          wiring <- TempWiring(Routes(blacklistList(byAlphaName, moved), managedClubs(Nil)))
          ran    <- run(wiring, Some("team-alpha"), listBlacklist(None))
          // The move's own note, then the pointer's, each once; their wording is pinned in TestDispatcherResolution.
          notes = Dispatcher.nameChangeNote(moved).toList ++ Dispatcher.followedNameNote(Some("team-alpha"), moved)
        } yield assertTrue(
          ran.code == ExitCode.success,
          ran.pointerOption.contains("8:team-alpha"),
          notes.size == 2,
          ran.err == notes.map(note => s"$note\n").toVector
        )
      },
      test("a command naming another club with --club leaves current_club alone") {
        val byBetaName = ClubQuery.BySlug(beta.slug)
        for {
          wiring <- TempWiring(Routes(blacklistList(byBetaName, ClubResolution.Known(beta)), managedClubs(Nil)))
          ran    <- run(wiring, Some("team-alpha"), listBlacklist(Some("team-beta")))
        } yield assertTrue(ran.code == ExitCode.success, ran.pointerOption.contains("team-alpha"))
      },
      test("club remove clears a current_club that means the removed club") {
        for {
          wiring <- TempWiring(Routes(clubRemove(byAlphaName, ClubResolution.Known(alpha)), managedClubs(Nil)))
          ran    <- run(wiring, Some("1:team-alpha"), removeClub("team-alpha"))
        } yield assertTrue(
          ran.code == ExitCode.success,
          ran.pointerOption.isEmpty,
          ran.out.exists(_.startsWith("that was your current club; cleared it"))
        )
      },
      test("club remove leaves a current_club that means another club") {
        for {
          wiring <- TempWiring(Routes(clubRemove(byAlphaName, ClubResolution.Known(alpha)), managedClubs(Nil)))
          ran    <- run(wiring, Some("2:team-beta"), removeClub("team-alpha"))
        } yield assertTrue(ran.code == ExitCode.success, ran.pointerOption.contains("2:team-beta"))
      }
    ),
    suite("criteria cache")(
      test("a successful command fills a missing criteria cache with every managed club's names, each once") {
        for {
          wiring <- criteriaWiring(List(alpha, beta))(
            ClubResolution.Known(alpha) -> List("default", "weekend long"),
            ClubResolution.Known(beta)  -> List("1500-1900", "default")
          )
          ran <- run(wiring, None, listBlacklist(Some("team-alpha")))
        } yield assertTrue(
          ran.code == ExitCode.success,
          ran.criteriaOption.contains(List("1500-1900", "default", "weekend long"))
        )
      },
      test("a managed club that holds no name keeps no other club's criteria names from the cache") {
        for {
          wiring <- criteriaWiring(List(alpha, beta))(
            ClubResolution.Known(alpha)          -> List("default"),
            ClubResolution.Nameless(beta.clubId) -> Nil
          )
          ran <- run(wiring, None, listBlacklist(Some("team-alpha")))
        } yield assertTrue(ran.code == ExitCode.success, ran.criteriaOption.contains(List("default")))
      },
      test("a fresh clubs cache does not stop a missing criteria cache from being filled") {
        for {
          wiring <- criteriaWiring(List(alpha))(ClubResolution.Known(alpha) -> List("default"))
          _      <- freshCache(wiring, List("team-beta"))
          ran    <- run(wiring, None, listBlacklist(Some("team-alpha")))
        } yield assertTrue(
          ran.cachedOption.contains(List("team-beta")),
          ran.criteriaOption.contains(List("default"))
        )
      },
      test("an ordinary command leaves a fresh criteria cache alone") {
        for {
          wiring <- criteriaWiring(List(alpha))(ClubResolution.Known(alpha) -> List("default"))
          _      <- CompletionCache.writeNames(wiring.criteriaFile, List("weekend long"))
          ran    <- run(wiring, None, listBlacklist(Some("team-alpha")))
        } yield assertTrue(ran.code == ExitCode.success, ran.criteriaOption.contains(List("weekend long")))
      },
      test("a criteria refresh that fails for one club leaves the cache as it was, and the command succeeds") {
        for {
          wiring <- criteriaWiring(List(alpha, beta))(ClubResolution.Known(alpha) -> List("default"))
          _      <- CompletionCache.writeNames(wiring.criteriaFile, List("weekend long"))
          // `TestClock` starts at the epoch, and the cache is stale after six hours.
          old = FileTime.from(Instant.EPOCH.minusSeconds(7 * 3600))
          _   <- ZIO.attemptBlocking(Files.setLastModifiedTime(wiring.criteriaFile, old))
          ran <- run(wiring, None, listBlacklist(Some("team-alpha")))
        } yield assertTrue(
          ran.code == ExitCode.success,
          ran.err.isEmpty,
          ran.criteriaOption.contains(List("weekend long"))
        )
      },
      test("club add keeps the criteria names it had when it can't fetch the new ones") {
        for {
          wiring <- TempWiring(Routes(clubAdd(byAlphaName, ClubResolution.Known(alpha)), managedClubs(List(alpha))))
          _      <- CompletionCache.writeNames(wiring.criteriaFile, List("weekend long"))
          ran    <- run(wiring, None, addClub("team-alpha"))
          stale  <- CompletionCache.stale(wiring.criteriaFile)
        } yield assertTrue(
          ran.code == ExitCode.success,
          ran.criteriaOption.contains(List("weekend long")),
          stale
        )
      },
      test("club add and club remove refill a fresh criteria cache") {
        for {
          wiring <- TempWiring(
            Routes(
              clubAdd(byAlphaName, ClubResolution.Known(alpha)),
              clubRemove(byAlphaName, ClubResolution.Known(alpha)),
              managedClubs(List(alpha)),
              criteria(ClubResolution.Known(alpha) -> List("default"))
            )
          )
          _       <- CompletionCache.writeNames(wiring.criteriaFile, List("weekend long"))
          added   <- run(wiring, None, addClub("team-alpha"))
          _       <- CompletionCache.writeNames(wiring.criteriaFile, List("weekend long"))
          removed <- run(wiring, None, removeClub("team-alpha"))
        } yield assertTrue(
          added.criteriaOption.contains(List("default")),
          removed.criteriaOption.contains(List("default"))
        )
      }
    ),
    suite("clubs cache")(
      test("a successful command fills a missing clubs cache with the managed clubs") {
        for {
          wiring <- TempWiring(
            Routes(blacklistList(byAlphaName, ClubResolution.Known(alpha)), managedClubs(List(alpha, beta)))
          )
          ran <- run(wiring, None, listBlacklist(Some("team-alpha")))
        } yield assertTrue(ran.code == ExitCode.success, ran.cachedOption.contains(List("team-alpha", "team-beta")))
      },
      test("with nothing managed, the clubs cache falls back to every club the server knows") {
        for {
          wiring <- TempWiring(
            Routes(
              blacklistList(byAlphaName, ClubResolution.Known(alpha)),
              managedClubs(Nil),
              allClubs(List(alpha, beta))
            )
          )
          ran <- run(wiring, None, listBlacklist(Some("team-alpha")))
        } yield assertTrue(ran.code == ExitCode.success, ran.cachedOption.contains(List("team-alpha", "team-beta")))
      },
      test("an ordinary command leaves a fresh clubs cache alone") {
        for {
          wiring <- TempWiring(
            Routes(blacklistList(byAlphaName, ClubResolution.Known(alpha)), managedClubs(List(beta)))
          )
          _   <- freshCache(wiring, List("team-alpha"))
          ran <- run(wiring, None, listBlacklist(Some("team-alpha")))
        } yield assertTrue(ran.code == ExitCode.success, ran.cachedOption.contains(List("team-alpha")))
      },
      // The command fails on the miss, so its own refresh never runs: the next command's does.
      test("a club the server can't reach drops a fresh clubs cache") {
        for {
          wiring <- TempWiring(
            Routes(blacklistList(byAlphaName, ClubResolution.NotLocal(byAlphaName)), managedClubs(List(beta)))
          )
          _   <- freshCache(wiring, List("team-alpha"))
          ran <- run(wiring, None, listBlacklist(Some("team-alpha")))
        } yield assertTrue(ran.code == ExitCode(1), ran.cachedOption.isEmpty)
      },
      // The command succeeds, so its own refresh finds the cache gone and rewrites it at once.
      test("a former name acted on swaps a fresh clubs cache for the managed clubs") {
        val oldName = ClubSlug("old-name")
        for {
          wiring <- TempWiring(
            Routes(
              blacklistList(ClubQuery.BySlug(oldName), ClubResolution.Renamed(alpha, oldName)),
              managedClubs(List(alpha))
            )
          )
          _   <- freshCache(wiring, List("old-name"))
          ran <- run(wiring, None, listBlacklist(Some("old-name")))
        } yield assertTrue(ran.code == ExitCode.success, ran.cachedOption.contains(List("team-alpha")))
      },
      test("club add rewrites a fresh clubs cache with the managed set") {
        for {
          wiring <- TempWiring(
            Routes(clubAdd(byAlphaName, ClubResolution.Known(alpha)), managedClubs(List(alpha, beta)))
          )
          _   <- freshCache(wiring, List("team-beta"))
          ran <- run(wiring, None, addClub("team-alpha"))
        } yield assertTrue(
          ran.code == ExitCode.success,
          ran.out == Vector("now managing team-alpha\n"),
          ran.cachedOption.contains(List("team-alpha", "team-beta"))
        )
      },
      // #181: an unwritable cache directory would otherwise leave completion dead with nothing said.
      test("club add says when the clubs cache can't be written, and still succeeds") {
        for {
          dir     <- TempWiring.tempDir
          blocker <- TempWiring.blocker(dir)
          wiring = TempWiring
            .in(dir, Routes(clubAdd(byAlphaName, ClubResolution.Known(alpha)), managedClubs(List(alpha))))
            .copy(clubsFile = blocker.resolve("clubs.txt"))
          ran <- run(wiring, None, addClub("team-alpha"))
        } yield assertTrue(
          ran.code == ExitCode.success,
          ran.err.exists(_.startsWith(s"warning: could not update the club cache at ${wiring.clubsFile}"))
        )
      }
    ),
    test("blacklist add and remove send the username a profile's address names") {
      val club = ClubChoice(slugOption = Some("team-alpha"), clubIdOption = None)
      val add = CliCommand.BlacklistAdd(
        server = FakeCcasServer.Url,
        club = club,
        usernames = List("alice", "https://www.chess.com/member/Bob"),
        reason = None,
        months = None
      )
      val remove = CliCommand.BlacklistRemove(FakeCcasServer.Url, club, "https://www.chess.com/member/Bob")
      for {
        wiring  <- TempWiring(Routes(blacklistAdd, blacklistRemove("bob"), managedClubs(Nil)))
        added   <- run(wiring, None, add)
        removed <- run(wiring, None, remove)
      } yield assertTrue(
        added.code == ExitCode.success,
        added.out == Vector("blacklisted alice, bob for team-alpha\n"),
        removed.code == ExitCode.success,
        removed.out.lastOption.contains("removed bob from team-alpha blacklist\n")
      )
    },
    // The query would otherwise swallow the club, and the server refuse the request for naming none.
    test("blacklist remove sends a name holding a ? whole") {
      val club   = ClubChoice(slugOption = Some("team-alpha"), clubIdOption = None)
      val remove = CliCommand.BlacklistRemove(FakeCcasServer.Url, club, "alice?tab=games")
      for {
        wiring  <- TempWiring(Routes(blacklistRemove("alice?tab=games"), managedClubs(Nil)))
        removed <- run(wiring, None, remove)
      } yield assertTrue(removed.code == ExitCode.success)
    },
    test("membership sends its dates") {
      val dated   = membership.copy(window = CliCommand.DateWindow(Some("2026-11-01"), Some("2026-12-01")))
      val options = MembershipOptions(since = dated.window.since, until = dated.window.until)
      val submit  = membershipSubmit(byAlphaName, ClubResolution.Known(alpha), options, "job-8")
      for {
        wiring <- TempWiring(Routes(submit, managedClubs(Nil)))
        ran    <- run(wiring, None, dated)
      } yield assertTrue(ran.code == ExitCode.success, ran.recentJobs == List("job-8"))
    },
    test("a detached submit records its job id for completion") {
      val submit = membershipSubmit(byAlphaName, ClubResolution.Known(alpha), MembershipOptions.Default, "job-7")
      val routes = Routes(submit, managedClubs(Nil))
      for {
        wiring <- TempWiring(routes)
        ran    <- run(wiring, None, membership)
      } yield assertTrue(
        ran.code == ExitCode.success,
        ran.out.exists(_.contains("submitted (detached): job-7")),
        ran.recentJobs == List("job-7")
      )
    },
    suite("admin")(
      test("admin club-data without --club ignores the current club and refreshes every club") {
        for {
          bodies <- Ref.make(List.empty[ClubDataRequest])
          wiring <- TempWiring(Routes(clublessSubmit("clubdata", bodies, "job-9"), managedClubs(Nil)))
          ran    <- run(wiring, Some("1:team-alpha"), clubData)
          sent   <- bodies.get
        } yield assertTrue(
          ran.code == ExitCode.success,
          sent == List(ClubDataRequest(ClubDataOptions(minAgeHours = None, clubs = None))),
          ran.out.exists(_.startsWith("club-data for every known club submitted (detached): job-9")),
          ran.pointerOption.contains("1:team-alpha")
        )
      },
      test("admin club-data sends the clubs it names and --min-age-hours") {
        val named = clubData.copy(clubs = List("team-alpha", "team-beta"), minAgeHours = Some(24))
        val clubs = NonEmptyChunk(byAlphaName, ClubQuery.BySlug(beta.slug))
        for {
          bodies <- Ref.make(List.empty[ClubDataRequest])
          wiring <- TempWiring(Routes(clublessSubmit("clubdata", bodies, "job-9"), managedClubs(Nil)))
          ran    <- run(wiring, None, named)
          sent   <- bodies.get
        } yield assertTrue(
          ran.code == ExitCode.success,
          sent == List(ClubDataRequest(ClubDataOptions(minAgeHours = Some(24), clubs = Some(clubs)))),
          ran.out.exists(_.startsWith("club-data for team-alpha, team-beta submitted (detached): job-9"))
        )
      },
      // #568: the mistake would be costliest here, since no club at all means all of them.
      test("admin club-data with a blank --club is refused rather than refreshing every club") {
        for {
          bodies <- Ref.make(List.empty[ClubDataRequest])
          wiring <- TempWiring(Routes(clublessSubmit("clubdata", bodies, "job-9"), managedClubs(Nil)))
          ran    <- run(wiring, None, clubData.copy(clubs = List("")))
          sent   <- bodies.get
        } yield assertTrue(ran.code == ExitCode(2), sent.isEmpty)
      },
      test("admin match-ref sends its switches, and --detach records the job id for completion") {
        for {
          bodies  <- Ref.make(List.empty[MatchRefRequest])
          wiring  <- TempWiring(Routes(clublessSubmit("matchref", bodies, "job-10"), managedClubs(Nil)))
          _       <- run(wiring, None, matchRef.copy(forceSkipped = true))
          ran     <- run(wiring, None, matchRef.copy(upgradeRefs = true))
          options <- bodies.get.map(_.map(_.options))
        } yield assertTrue(
          ran.code == ExitCode.success,
          options == List(MatchRefOptions(Some(true), None), MatchRefOptions(None, Some(true))),
          ran.out.exists(_.startsWith("match-ref submitted (detached): job-10")),
          ran.recentJobs.contains("job-10")
        )
      }
    ),
    suite("stats")(
      test("stats prints the first 20 players, the total and how many more there are") {
        for {
          wiring <- TempWiring(Routes(stats(byAlphaName, None, None, players(25)), managedClubs(Nil)))
          ran    <- run(wiring, None, allTimeStats)
          lines = ran.out.map(_.stripLineEnd)
        } yield assertTrue(
          ran.code == ExitCode.success,
          lines.take(2) == Vector("team-alpha, all time, complete to 2026-12-01 20:30 UTC", "25 players"),
          lines.count(_.contains("player-")) == 20,
          lines(lines.size - 2).contains("TOTAL"),
          lines.last == "… 5 more; raise --limit, or use --csv for all"
        )
      },
      test("stats --csv prints only the CSV to stdout, with every player") {
        for {
          wiring <- TempWiring(Routes(stats(byAlphaName, None, None, players(25)), managedClubs(Nil)))
          ran    <- run(wiring, None, allTimeStats.copy(csv = true))
        } yield assertTrue(
          ran.code == ExitCode.success,
          ran.out.mkString == StatsReport.allTime(players(25), None, None).csv
        )
      },
      test("stats --csv keeps to a --min-games and a --limit it is given") {
        for {
          wiring <- TempWiring(Routes(stats(byAlphaName, None, None, players(25)), managedClubs(Nil)))
          ran    <- run(wiring, None, allTimeStats.copy(csv = true, minGames = Some(4), limit = Some(3)))
        } yield assertTrue(
          ran.code == ExitCode.success,
          ran.out.mkString == StatsReport.allTime(players(25), Some(4), Some(3)).csv
        )
      },
      test(
        "stats over a date window sends the dates as typed, and shows the period's columns for those with --min-games"
      ) {
        val (since, until) = (Some("2026-11-01"), Some("2026-12-01T06:00:00Z"))
        for {
          wiring <- TempWiring(Routes(stats(byAlphaName, since, until, players(3)), managedClubs(Nil)))
          ran <- run(
            wiring,
            None,
            allTimeStats.copy(window = CliCommand.DateWindow(since, until), minGames = Some(2), limit = Some(1))
          )
          expected = StatsReport
            .period(players(3), Some(2), Some(1))
            .lines("team-alpha, 2026-11-01 to 2026-12-01T06:00:00Z")
        } yield assertTrue(ran.code == ExitCode.success, ran.out == expected.map(line => s"$line\n").toVector)
      }
    ),
    suite("settings")(
      test("settings list prints each setting's value, its default and an unknown row") {
        val views = List(
          SettingView("cache_retention_days", None, Some("60"), SettingState.Default),
          SettingView("job_log_retention_days", Some("30"), Some("14"), SettingState.Stored),
          SettingView("progress_refresh_interval_ms", Some("5"), Some("100"), SettingState.Unreadable),
          SettingView("cache_retention_day", Some("14"), None, SettingState.Unknown)
        )
        val listing = Method.GET / "api" / "settings" -> handler(FakeCcasServer.json(views))
        for {
          wiring <- TempWiring(Routes(listing, managedClubs(Nil)))
          ran    <- run(wiring, None, CliCommand.SettingsList(FakeCcasServer.Url))
        } yield assertTrue(
          ran.code == ExitCode.success,
          ran.out.map(_.stripLineEnd) == Vector(
            "cache_retention_days          60  default",
            "job_log_retention_days        30  set (default 14)",
            "progress_refresh_interval_ms  5   unreadable: using the default, 100",
            "cache_retention_day           14  unknown: has no effect (ccas settings unset cache_retention_day)"
          )
        )
      },
      test("settings list against a server other than the default names it in the command it suggests") {
        val typo    = List(SettingView("cache_retention_day", Some("14"), None, SettingState.Unknown))
        val listing = Method.GET / "api" / "settings" -> handler(FakeCcasServer.json(typo))
        for {
          wiring <- TempWiring(Routes(listing, managedClubs(Nil)))
          code <- Dispatcher.dispatch(wiring)(CliCommand.SettingsList(FakeCcasServer.Url), None, "http://default.test")
          out  <- TestConsole.output
        } yield assertTrue(
          code == ExitCode.success,
          out.exists(_.contains(s"(ccas settings unset --server ${FakeCcasServer.Url} cache_retention_day)"))
        )
      },
      test("settings set prints the stored value beside its default") {
        for {
          wiring <- TempWiring(Routes(settingPut("cache_retention_days", "30", "refused"), managedClubs(Nil)))
          ran    <- run(wiring, None, CliCommand.SettingsSet(FakeCcasServer.Url, "cache_retention_days", "30"))
        } yield assertTrue(
          ran.code == ExitCode.success,
          ran.out.map(_.stripLineEnd) == Vector("cache_retention_days = 30 (default 60)")
        )
      },
      test("settings set prints the server's refusal and exits 1") {
        val refusal = "cache_retention_days takes a whole number of days, from 1 to 1000000, not '0'"
        for {
          wiring <- TempWiring(Routes(settingPut("cache_retention_days", "30", refusal), managedClubs(Nil)))
          ran    <- run(wiring, None, CliCommand.SettingsSet(FakeCcasServer.Url, "cache_retention_days", "0"))
        } yield assertTrue(ran.code == ExitCode(1), ran.out.isEmpty, ran.err.exists(_.contains(refusal)))
      }
    )
  ) @@ TestAspect.withLiveClock
}
