package ccas.analysis.apps.recruitment

import java.nio.file.Files
import java.time.{Duration, Instant, LocalDate, YearMonth, ZoneOffset}

import com.augustnagro.magnum.sql
import zio.{durationInt, Clock, Fiber, Promise, Ref, RIO, Scope, Semaphore, Task, Trace, UIO, ZEnvironment, ZIO}
import zio.http.*

import ccas.analysis.apps.TestTimes
import ccas.analysis.apps.recruitment.RecruitmentFilterDefs.CheckAdminOfDiscoveredClub.FetchedAdminClubs
import ccas.analysis.tables.*
import ccas.analysis.tables.subtypes.RecruitmentRunId
import ccas.api.club.ApiClubMatches
import ccas.api.misc.enums.{ClubMatchStatus, PlayerStatusCategory, TimeClass}
import ccas.api.misc.subtypes.{ClubId, ClubMatchId, ClubSlug, Elo, PlayerId, Username}
import ccas.utils.ProgressDisplay
import ccas.utils.client.{
  BodyStore,
  ChessComClient,
  ClientStatsAccumulator,
  ServerErrorStreak,
  TestChessComClientSupport
}
import ccas.utils.sql.{PostgresClient, TestDbCleanup}

object RecruitmentTestSupport {

  // Back-compat alias so test files that wildcard-import this object still resolve `Times.t0`. New tests should
  // reference `TestTimes` directly.
  val Times = TestTimes

  // --- IDs ---

  val clubId   = ClubId(500)
  val clubSlug = ClubSlug("test-club")
  val club     = Club(clubId, TestTimes.t0, clubSlug, "Test Club", None, None, None)

  val sourceClubId    = ClubId(600)
  val intSourceClubId = ClubId(901)

  val blacklistClubId = ClubId(700)
  val sizableClubId   = ClubId(800)

  val pid0 = PlayerId(200)
  val pid1 = PlayerId(201)
  val pid2 = PlayerId(202)
  val pid3 = PlayerId(203)

  // --- Criteria files ---

  /** `json` as a criteria file for `use`, deleted afterwards. */
  def withCriteriaFile[A](json: String)(use: String => Task[A]): Task[A] =
    ZIO.acquireReleaseWith(ZIO.attemptBlocking(Files.writeString(Files.createTempFile("criteria", ".json"), json)))(
      file => ZIO.attemptBlocking(Files.deleteIfExists(file)).ignore
    )(file => use(file.toString))

  // --- JSON builders ---

  def apiPlayerJson(
    playerId: Long,
    username: String,
    status: String = "basic",
    joined: Long = TestTimes.t0.getEpochSecond,
    country: String = "US",
    lastOnline: Option[Long] = None
  ): String = {
    val effectiveLastOnline = lastOnline.getOrElse(joined)
    val fields = List(
      s""""player_id": $playerId""",
      s""""username": "$username"""",
      s""""country": "https://api.chess.com/pub/country/$country"""",
      s""""status": "$status"""",
      s""""joined": $joined""",
      s""""last_online": $effectiveLastOnline""",
      s""""followers": 0""",
      s""""is_streamer": false""",
      s""""verified": false""",
      s""""league": "Wood""""
    )
    fields.mkString("{\n", ",\n", "\n}")
  }

  def apiClubJson(clubId: Long, slug: String, admins: List[String] = Nil, membersCount: Int = 10): String = {
    val adminJson = admins.map(u => s""""https://api.chess.com/pub/player/$u"""").mkString("[", ",", "]")
    s"""{
       |  "@id": "https://api.chess.com/pub/club/$slug",
       |  "name": "Test Club",
       |  "club_id": $clubId,
       |  "country": "https://api.chess.com/pub/country/US",
       |  "average_daily_rating": 1200,
       |  "members_count": $membersCount,
       |  "created": ${TestTimes.t0.getEpochSecond},
       |  "last_activity": ${TestTimes.t1.getEpochSecond},
       |  "visibility": "public",
       |  "join_request": "https://api.chess.com/pub/club/$slug/join",
       |  "admin": $adminJson,
       |  "description": "A test club"
       |}""".stripMargin
  }

  def apiClubMatchesJson(
    registeredIds: List[String] = Nil,
    finishedIds: List[Long] = Nil,
    inProgressIds: List[Long] = Nil
  ): String = {
    val regs = registeredIds.map { id =>
      s"""{"name": "match", "@id": "$id", "opponent": "https://api.chess.com/pub/club/other", "time_class": "daily"}"""
    }
    val finished = finishedIds.map { matchId =>
      s"""{"name": "Match $matchId", "@id": "https://api.chess.com/pub/match/$matchId", "opponent": "https://api.chess.com/pub/club/other", "time_class": "daily", "start_time": ${TestTimes.t0.getEpochSecond}, "result": "win"}"""
    }
    val inProgress = inProgressIds.map { matchId =>
      s"""{"name": "Match $matchId", "@id": "https://api.chess.com/pub/match/$matchId", "opponent": "https://api.chess.com/pub/club/other", "time_class": "daily", "start_time": ${TestTimes.t1.getEpochSecond}}"""
    }
    s"""{"finished": [${finished.mkString(",")}], "in_progress": [${inProgress.mkString(
        ","
      )}], "registered": [${regs.mkString(",")}]}"""
  }

  def apiPlayerMatchesJson(registeredIds: List[String] = Nil): String = {
    val regs = registeredIds.map { id =>
      s"""{"name": "match", "url": "https://chess.com/match/1", "@id": "$id", "club": "https://api.chess.com/pub/club/test", "board": "https://chess.com/board/1"}"""
    }
    s"""{"finished": [], "in_progress": [], "registered": [${regs.mkString(",")}]}"""
  }

  val emptyClubMatchesJson: String =
    """{"finished": [], "in_progress": [], "registered": []}"""

  val emptyPlayerMatchesJson: String =
    """{"finished": [], "in_progress": [], "registered": []}"""

  def apiPlayerClubsJson(clubs: List[String] = Nil): String = {
    val clubJsons = clubs.map { name =>
      s"""{"name": "$name", "last_activity": 0, "url": "https://api.chess.com/pub/club/$name", "joined": 0}"""
    }
    s"""{"clubs": [${clubJsons.mkString(",")}]}"""
  }

  def apiPlayerStatsJson(
    dailyElo: Int = 1200,
    timeoutPct: Double = 0.0,
    wins: Int = 100,
    losses: Int = 50,
    draws: Int = 10,
    timePerMove: Int = 86400
  ): String =
    s"""{
       |  "chess_daily": {
       |    "last": {"rating": $dailyElo, "date": 0, "rd": 0},
       |    "best": {"rating": $dailyElo, "date": 0, "game": "https://chess.com/game/1"},
       |    "record": {"win": $wins, "loss": $losses, "draw": $draws, "time_per_move": $timePerMove, "timeout_percent": $timeoutPct}
       |  },
       |  "chess960_daily": {
       |    "last": {"rating": 0, "date": 0, "rd": 0},
       |    "best": {"rating": 0, "date": 0, "game": "https://chess.com/game/1"},
       |    "record": {"win": 0, "loss": 0, "draw": 0, "time_per_move": 0, "timeout_percent": 0}
       |  },
       |  "chess_rapid": {
       |    "last": {"rating": 0, "date": 0, "rd": 0},
       |    "best": {"rating": 0, "date": 0, "game": "https://chess.com/game/1"},
       |    "record": {"win": 0, "loss": 0, "draw": 0}
       |  },
       |  "chess_blitz": {
       |    "last": {"rating": 0, "date": 0, "rd": 0},
       |    "best": {"rating": 0, "date": 0, "game": "https://chess.com/game/1"},
       |    "record": {"win": 0, "loss": 0, "draw": 0}
       |  },
       |  "chess_bullet": {
       |    "last": {"rating": 0, "date": 0, "rd": 0},
       |    "best": {"rating": 0, "date": 0, "game": "https://chess.com/game/1"},
       |    "record": {"win": 0, "loss": 0, "draw": 0}
       |  }
       |}""".stripMargin

  val emptyCurrentGamesJson: String = """{"games": []}"""

  /** `username`'s current daily games: `total` of them, the first `teamMatches` in a team match. */
  def currentGamesJson(username: String, total: Int, teamMatches: Int): String = {
    val games = (1 to total).map { n =>
      val matchField = if (n <= teamMatches) s""", "match": "https://api.chess.com/pub/match/$n"""" else ""
      s"""{"white": "https://api.chess.com/pub/player/$username", "black": "https://api.chess.com/pub/player/opponent",
         | "url": "https://www.chess.com/game/daily/$n", "fen": "", "pgn": "", "move_by": 0, "last_activity": 0,
         | "start_time": 0, "time_control": "1/86400", "rated": true$matchField}""".stripMargin
    }
    s"""{"games": [${games.mkString(",")}]}"""
  }

  val emptyArchiveJson: String = """{"games": []}"""

  def archiveGameJson(
    white: String,
    black: String,
    whiteResult: String = "win",
    blackResult: String = "checkmated",
    endTime: Long = TestTimes.t2.getEpochSecond,
    matchUrl: Option[String] = None,
    timeClass: String = "daily",
    rated: Boolean = true,
    rules: String = "chess",
    blackRating: Int = 1500
  ): String = {
    val matchField = matchUrl.fold("")(u => s""", "match": "$u"""")
    s"""{
       |  "url": "https://www.chess.com/game/daily/1",
       |  "pgn": "",
       |  "time_control": "1/259200",
       |  "end_time": $endTime,
       |  "rated": $rated,
       |  "tcn": "",
       |  "uuid": "00000000-0000-0000-0000-000000000001",
       |  "initial_setup": "",
       |  "fen": "",
       |  "start_time": ${endTime - 86400},
       |  "time_class": "$timeClass",
       |  "rules": "$rules",
       |  "white": {
       |    "rating": 1500,
       |    "result": "$whiteResult",
       |    "@id": "https://api.chess.com/pub/player/$white",
       |    "username": "$white",
       |    "uuid": "00000000-0000-0000-0000-000000000002"
       |  },
       |  "black": {
       |    "rating": $blackRating,
       |    "result": "$blackResult",
       |    "@id": "https://api.chess.com/pub/player/$black",
       |    "username": "$black",
       |    "uuid": "00000000-0000-0000-0000-000000000003"
       |  }$matchField
       |}""".stripMargin
  }

  def archiveJson(games: List[String]): String =
    s"""{"games": [${games.mkString(",")}]}"""

  /** The fake client's key for `username`'s archive of the month `now` falls in. */
  def currentMonthArchiveKey(username: String, now: Instant): String = {
    val ym = YearMonth.from(LocalDate.ofInstant(now, ZoneOffset.UTC))
    s"player/$username/games/${ym.getYear}/${f"${ym.getMonthValue}%02d"}"
  }

  /** Serves `archive` as every month of `username`'s 90-day archive window ending at `now`. */
  def archivesInWindow(username: String, now: Instant, archive: String): Map[String, String] =
    RecruitmentStatsHelpers.recentArchiveMonths(now, 90).map { ym =>
      s"player/$username/games/${ym.getYear}/${"%02d".format(ym.getMonthValue)}" -> archive
    }.toMap

  def apiPlayerMatchesJsonWithFinished(
    finishedMatches: List[(Long, Int)] = Nil,
    registeredIds: List[String] = Nil
  ): String = {
    val finished = finishedMatches.map { (matchId, boardIdx) =>
      s"""{"name": "match", "url": "https://chess.com/match/$matchId", "@id": "https://api.chess.com/pub/match/$matchId", "club": "https://api.chess.com/pub/club/some-club", "board": "https://api.chess.com/pub/match/$matchId/$boardIdx"}"""
    }
    val regs = registeredIds.map { id =>
      s"""{"name": "match", "url": "https://chess.com/match/1", "@id": "$id", "club": "https://api.chess.com/pub/club/test", "board": "https://chess.com/board/1"}"""
    }
    s"""{"finished": [${finished.mkString(",")}], "in_progress": [], "registered": [${regs.mkString(",")}]}"""
  }

  def apiDailyMatchJson(
    matchId: Long,
    team1Club: String,
    team2Club: String,
    team1Players: List[(String, Int)],
    team2Players: List[(String, Int)]
  ): String = {
    def playerJson(username: String, boardIdx: Int): String =
      s"""{"username": "$username", "stats": "https://api.chess.com/pub/player/$username/stats", "status": "basic", "played_as_white": "win", "played_as_black": "win", "board": "https://api.chess.com/pub/match/$matchId/$boardIdx"}"""
    def teamJson(club: String, players: List[(String, Int)], result: String): String = {
      val playersStr = players.map((u, b) => playerJson(u, b)).mkString(",")
      s"""{"@id": "https://api.chess.com/pub/club/$club", "name": "${club.capitalize}", "url": "https://www.chess.com/club/$club", "score": 10.0, "result": "$result", "players": [$playersStr], "fair_play_removals": []}"""
    }
    s"""{"@id": "https://api.chess.com/pub/match/$matchId", "name": "Match $matchId", "url": "https://www.chess.com/club/matches/$matchId", "status": "finished", "start_time": ${TestTimes.t0.getEpochSecond}, "end_time": ${TestTimes.t1.getEpochSecond}, "boards": ${(team1Players ++ team2Players).size}, "settings": {"rules": "chess", "time_class": "daily", "time_control": "1/259200", "min_required_games": 0}, "teams": {"team1": ${teamJson(
        club = team1Club,
        players = team1Players,
        result = "win"
      )}, "team2": ${teamJson(team2Club, team2Players, "lose")}}}"""
  }

  /** Builds an `ApiMatchBoard` JSON response with exactly two games (white/black swapped), where team1's player is white
    * in game 1 and black in game 2. Each side may be rendered as a full `ApiBoardPlayer` object (the default) or as a
    * bare URL string (the closed-account shape that decodes as `Left(URL)`).
    */
  def apiMatchBoardJson(
    matchId: Long,
    board: Int,
    team1Username: String,
    team2Username: String,
    team1AsUrl: Boolean = false,
    team2AsUrl: Boolean = false
  ): String = {
    def side(username: String, asUrl: Boolean, result: String): String =
      if (asUrl) { s""""https://api.chess.com/pub/player/$username"""" }
      else {
        s"""{"username": "$username", "rating": 1500, "result": "$result", "@id": "https://api.chess.com/pub/player/$username"}"""
      }
    val gameUrl   = s"https://www.chess.com/game/daily/${matchId}00$board"
    val endTime   = TestTimes.t1.getEpochSecond
    val startTime = TestTimes.t0.getEpochSecond
    def gameJson(whiteSide: String, blackSide: String, gameIdSuffix: Int): String =
      s"""{
         |  "white": $whiteSide,
         |  "black": $blackSide,
         |  "url": "$gameUrl$gameIdSuffix",
         |  "fen": "",
         |  "pgn": "",
         |  "start_time": $startTime,
         |  "end_time": $endTime,
         |  "time_control": "1/259200",
         |  "time_class": "daily",
         |  "rules": "chess",
         |  "rated": true
         |}""".stripMargin
    val game1 = gameJson(
      whiteSide = side(team1Username, team1AsUrl, "win"),
      blackSide = side(team2Username, team2AsUrl, "checkmated"),
      gameIdSuffix = 1
    )
    val game2 = gameJson(
      whiteSide = side(team2Username, team2AsUrl, "win"),
      blackSide = side(team1Username, team1AsUrl, "checkmated"),
      gameIdSuffix = 2
    )
    s"""{
       |  "board_scores": {"$team1Username": 1, "$team2Username": 1},
       |  "games": [$game1, $game2]
       |}""".stripMargin
  }

  def apiClubMembersJson(members: List[(String, Long)]): String = {
    val memberJsons = members.map { (username, joined) =>
      s"""{"username": "$username", "joined": $joined}"""
    }
    s"""{"weekly": [${memberJsons.mkString(",")}], "monthly": [], "all_time": []}"""
  }

  // --- Fake HTTP clients ---

  // Mirrors Chess.com's canonical "X \"id\" not found." 404 body. Tests that rely on rename recovery firing on a
  // 404 need this body shape so the throw site dispatches to `ReportedNotFound` rather than the base
  // HttpStatusException. Substring match in HttpStatusException.classify keys on "not found.".
  val notFoundBody: String       = """{"code": 0, "message": "Resource \"\" not found."}"""
  val notFoundResponse: Response = Response.json(notFoundBody).copy(status = Status.NotFound)

  private def buildRoutes(
    responses: Map[String, String],
    failures: Set[String] = Set.empty,
    notFound: Set[String] = Set.empty,
    serverErrors: Set[String] = Set.empty,
    unreportedNotFound: Set[String] = Set.empty,
    playerProfileOverride: Option[Route[Any, Response]] = None,
    clubProfileOverride: Option[Route[Any, Response]] = None
  ): Routes[Any, Response] = {
    // Centralised failures gate. Every `/pub/player/$user/*` sub-route 404s when `user ∈ failures`, which keeps the
    // resolver's rename recovery path live across the whole player namespace. `notFound` 404s single paths, and
    // `serverErrors` 500s them, keyed like `responses`, e.g. a sub-route that fails while the profile still answers;
    // `unreportedNotFound` answers them with a 404 Chess.com did not report.
    def playerRoute(username: String, key: String)(default: => Response): Response =
      if (failures.contains(username) || notFound.contains(key)) { notFoundResponse }
      else if (serverErrors.contains(key)) { Response.status(Status.InternalServerError) }
      else if (unreportedNotFound.contains(key)) {
        Response.json(TestChessComClientSupport.internalErrorBody).copy(status = Status.NotFound)
      } else { responses.get(key).fold(default)(Response.json(_)) }

    val defaultPlayerRoute =
      Method.GET / "pub" / "player" / string("username") -> handler { (username: String, _: Request) =>
        playerRoute(username, s"player/$username")(notFoundResponse)
      }
    Routes(
      Method.GET / "pub" / "player" / string("username") / "stats" -> handler { (username: String, _: Request) =>
        playerRoute(username, s"player/$username/stats")(Response.json(apiPlayerStatsJson()))
      },
      Method.GET / "pub" / "player" / string("username") / "clubs" -> handler { (username: String, _: Request) =>
        playerRoute(username, s"player/$username/clubs")(Response.json(apiPlayerClubsJson()))
      },
      Method.GET / "pub" / "player" / string("username") / "matches" -> handler { (username: String, _: Request) =>
        playerRoute(username, s"player/$username/matches")(Response.json(emptyPlayerMatchesJson))
      },
      Method.GET / "pub" / "player" / string("username") / "games" -> handler { (username: String, _: Request) =>
        playerRoute(username, s"player/$username/games")(Response.json(emptyCurrentGamesJson))
      },
      Method.GET / "pub" / "player" / string("username") / "games" / string("year") / string("month") -> handler {
        (username: String, year: String, month: String, _: Request) =>
          playerRoute(username, s"player/$username/games/$year/$month")(Response.json(emptyArchiveJson))
      },
      playerProfileOverride.getOrElse(defaultPlayerRoute),
      Method.GET / "pub" / "club" / string("club") / "matches" -> handler { (clubName: String, _: Request) =>
        responses.get(s"club/$clubName/matches").fold(Response.json(emptyClubMatchesJson))(Response.json(_))
      },
      Method.GET / "pub" / "club" / string("club") / "members" -> handler { (clubName: String, _: Request) =>
        responses.get(s"club/$clubName/members").fold(notFoundResponse)(Response.json(_))
      },
      clubProfileOverride.getOrElse(
        Method.GET / "pub" / "club" / string("club") -> handler { (clubName: String, _: Request) =>
          responses.get(s"club/$clubName").fold(notFoundResponse)(Response.json(_))
        }
      ),
      Method.GET / "pub" / "match" / long("matchId") -> handler { (matchId: Long, _: Request) =>
        responses.get(s"match/$matchId").fold(notFoundResponse)(Response.json(_))
      },
      Method.GET / "pub" / "match" / long("matchId") / long("board") -> handler {
        (matchId: Long, board: Long, _: Request) =>
          responses.get(s"match/$matchId/$board").fold(notFoundResponse)(Response.json(_))
      }
    )
  }

  def fakeChessComClient(
    responses: Map[String, String],
    failures: Set[String] = Set.empty,
    notFound: Set[String] = Set.empty,
    serverErrors: Set[String] = Set.empty,
    unreportedNotFound: Set[String] = Set.empty
  ): RIO[PostgresClient & BodyStore, ChessComClient] =
    TestChessComClientSupport.fakeClient(buildRoutes(responses, failures, notFound, serverErrors, unreportedNotFound))

  /** [[fakeChessComClient]], with the requests `isDown` picks failing as in a network outage. */
  def fakeChessComClientWithOutage(
    responses: Map[String, String],
    isDown: Request => Boolean
  ): RIO[Scope & PostgresClient & BodyStore, ChessComClient] =
    TestChessComClientSupport.clientWithOutage(buildRoutes(responses), isDown)

  /** [[fakeChessComClient]], running `onProfile` with the username before it answers each player profile request. */
  def fakeChessComClientOnProfile(
    responses: Map[String, String],
    onProfile: String => UIO[Unit]
  ): RIO[PostgresClient & BodyStore, ChessComClient] = {
    val profileRoute = Method.GET / "pub" / "player" / string("username") -> handler { (username: String, _: Request) =>
      onProfile(username).as(responses.get(s"player/$username").fold(notFoundResponse)(Response.json(_)))
    }
    TestChessComClientSupport.fakeClient(buildRoutes(responses = responses, playerProfileOverride = Some(profileRoute)))
  }

  /** A client, and the names whose profile was asked for, in order: one for each candidate a run evaluated,
    * and one more for a new name it finds them under.
    */
  def recordingClient(
    responses: Map[String, String]
  ): RIO[PostgresClient & BodyStore, (ChessComClient, Ref[List[String]])] =
    for {
      asked  <- Ref.make(List.empty[String])
      client <- fakeChessComClientOnProfile(responses, name => asked.update(_ :+ name))
    } yield (client, asked)

  /** [[fakeChessComClient]], with the path of every request made, in order. */
  def pathRecordingClient(
    responses: Map[String, String],
    failures: Set[String]
  ): RIO[PostgresClient & BodyStore, (ChessComClient, Ref[List[String]])] =
    TestChessComClientSupport.recordingClient(buildRoutes(responses, failures))

  /** [[fakeChessComClient]], answering each player's profile once; any later request for it fails with a 500. */
  def fakeChessComClientProfileOnce(responses: Map[String, String]): RIO[PostgresClient & BodyStore, ChessComClient] =
    Ref.make(Set.empty[String]).flatMap { answered =>
      fakeChessComClientFailing(
        responses,
        key => if (key.startsWith("player/")) answered.getAndUpdate(_ + key).map(_(key)) else ZIO.succeed(false)
      )
    }

  /** [[fakeChessComClient]], with a player's or a club's profile failing with a 500 whenever `fails` says so at the
    * request. `fails` takes the key `responses` would answer it under, such as `player/alice` or `club/some-club`.
    */
  def fakeChessComClientFailing(
    responses: Map[String, String],
    fails: String => UIO[Boolean]
  ): RIO[PostgresClient & BodyStore, ChessComClient] = {
    def answer(key: String): UIO[Response] =
      fails(key).map { failing =>
        if (failing) { Response.status(Status.InternalServerError) }
        else { responses.get(key).fold(notFoundResponse)(Response.json(_)) }
      }
    val playerRoute = Method.GET / "pub" / "player" / string("username") -> handler { (username: String, _: Request) =>
      answer(s"player/$username")
    }
    val clubRoute = Method.GET / "pub" / "club" / string("club") -> handler { (club: String, _: Request) =>
      answer(s"club/$club")
    }
    TestChessComClientSupport.fakeClient(
      buildRoutes(
        responses = responses,
        playerProfileOverride = Some(playerRoute),
        clubProfileOverride = Some(clubRoute)
      )
    )
  }

  /** A variant of fakeChessComClient where the Nth player profile request blocks. After `blockAfterN` successful player
    * profile fetches, the next fetch completes `reached` and then awaits `gate` before responding. This ensures exactly
    * `blockAfterN` candidates have had their profiles fetched (and thus fully evaluated, since concurrency = 1) before
    * the block occurs, regardless of Set iteration order.
    */
  def fakeChessComClientWithBlock(
    responses: Map[String, String],
    blockAfterN: Int,
    reached: Promise[Nothing, Unit],
    gate: Promise[Nothing, Unit]
  ): RIO[PostgresClient & BodyStore, ChessComClient] =
    for {
      pgClient      <- ZIO.service[PostgresClient]
      bodyStore     <- ZIO.service[BodyStore]
      stateRef      <- Ref.make(ChessComClient.ThrottleState(5, 0, Vector.empty))
      activeRef     <- Ref.make(0)
      rateLimitGate <- Semaphore.make(1)
      lastReqRef    <- Ref.make(0L)
      streakRef     <- Ref.make(ServerErrorStreak.answered)
      // No scope finaliser for this ref (this factory isn't scoped): the block/JSON route fakes return no 429s, so the
      // failure window never triggers a throttle-down and no recovery fiber is ever forked. See `fakeClient`.
      recoveryFiberRef <- Ref.make(Option.empty[Fiber.Runtime[Throwable, Unit]])
      bar              <- ProgressDisplay.make(enabled = false).addBar
      stats            <- Ref.make(ClientStatsAccumulator())
      playerCount      <- Ref.make(0)
    } yield {
      val blockingPlayerRoute =
        Method.GET / "pub" / "player" / string("username") -> handler { (username: String, _: Request) =>
          val resp = responses.get(s"player/$username").fold(notFoundResponse)(Response.json(_))
          playerCount.getAndUpdate(_ + 1).flatMap { count =>
            if (count >= blockAfterN)
              reached.succeed(()) *> gate.await.as(resp)
            else
              ZIO.succeed(resp)
          }
        }.sandbox
      val routes = buildRoutes(responses = responses, playerProfileOverride = Some(blockingPlayerRoute))
      val driver = new ZClient.Driver[Any, Scope, Throwable] {
        override def request(
          version: Version,
          method: Method,
          url: URL,
          headers: Headers,
          body: Body,
          sslConfig: Option[ClientSSLConfig],
          proxy: Option[Proxy]
        )(implicit trace: Trace): ZIO[Scope, Throwable, Response] =
          routes.runZIO(Request(method = method, url = url, headers = headers, body = body))

        override def socket[Env1 <: Any](
          version: Version,
          url: URL,
          headers: Headers,
          app: WebSocketApp[Env1]
        )(implicit
          trace: Trace,
          ev: Scope =:= Scope
        ): ZIO[Env1 & Scope, Throwable, Response] =
          ZIO.die(new UnsupportedOperationException)
      }
      val refs = ChessComClient.ThrottleRefs(
        stateRef = stateRef,
        activeRef = activeRef,
        rateLimitGate = rateLimitGate,
        lastRequestRef = lastReqRef,
        serverErrorStreakRef = streakRef
      )
      ChessComClient(
        client = ZClient.fromDriver(driver),
        pgClient = pgClient,
        bodyStore = bodyStore,
        headers = Headers.empty,
        throttle = refs,
        statsRef = stats,
        progressBar = bar,
        config = ChessComClient.ThrottleConfig(
          recoveryTiers = Vector(2, 5),
          cooldown = 30.seconds,
          cfCooldown = 5.seconds,
          retryBase = 1.second,
          cfRetryDelay = 10.seconds,
          connectionRetryBase = 1.second,
          max429Retries = 5,
          maxCfRetries = 2,
          maxConnectionRetries = 3,
          serverErrorRetryBase = 1.second,
          maxServerErrorRetries = 4,
          failureWindowSize = 20,
          failureThreshold = 0.2,
          minSampleSize = 10,
          minRequestDelayMs = 0,
          minTierObservation = Duration.ZERO,
          emaTauMs = 500L
        ),
        recoveryFiberRef = recoveryFiberRef
      )
    }

  // --- DB seeders ---

  def seedCriteria(criteria: RecruitmentCriteria): RIO[PostgresClient, Long] =
    seedNamedCriteria(clubId, "default", criteria)

  def seedNamedCriteria(clubId: ClubId, name: String, criteria: RecruitmentCriteria): RIO[PostgresClient, Long] =
    for {
      criteriaId <- RecruitmentCriteria.insert(criteria)
      _          <- RecruitmentAlias.insert(RecruitmentAlias(clubId, name, Instant.now(), criteriaId))
    } yield criteriaId

  def seedDb: RIO[PostgresClient, Unit] =
    for {
      // Clean up test data
      _ <- PostgresClient.connectZIO(sql"DELETE FROM recruitment_candidate".update.run())
      _ <- PostgresClient.connectZIO(sql"DELETE FROM recruitment_run".update.run())
      _ <- PostgresClient.connectZIO(sql"DELETE FROM recruitment_blacklist".update.run())
      _ <- PostgresClient.connectZIO(sql"DELETE FROM recruitment_alias".update.run())
      _ <- PostgresClient.connectZIO(sql"DELETE FROM recruitment_criteria".update.run())
      _ <- PostgresClient.connectZIO(sql"DELETE FROM player_recruitment_cache".update.run())
      _ <- PostgresClient.connectZIO(sql"DELETE FROM api_fetch_failure".update.run())
      _ <- PostgresClient.connectZIO(sql"DELETE FROM api_response_cache".update.run())
      _ <- PostgresClient.connectZIO(sql"DELETE FROM api_response_body".update.run())
      _ <- PostgresClient.connectZIO(sql"DELETE FROM club_admin WHERE club_id = $sizableClubId".update.run())
      _ <- PostgresClient.connectZIO(sql"DELETE FROM club_member WHERE club_id = $clubId".update.run())
      _ <- PostgresClient.connectZIO(sql"DELETE FROM club_member WHERE club_id = $sourceClubId".update.run())
      _ <- PostgresClient.connectZIO(sql"DELETE FROM club_member WHERE club_id = $intSourceClubId".update.run())
      _ <- PostgresClient.connectZIO(
        sql"DELETE FROM club_match_ref WHERE club_id IN ($clubId, $sizableClubId)".update.run()
      )
      _ <- PostgresClient.connectZIO(
        sql"DELETE FROM club_match_board WHERE match_id IN (8001, 8002, 9001)".update.run()
      )
      _ <- PostgresClient.connectZIO(sql"DELETE FROM club_match WHERE match_id IN (8001, 8002, 9001)".update.run())
      _ <- ZIO.foreachDiscard(
        List(
          blacklistClubId,
          sizableClubId,
          ClubId(701),
          ClubId(702),
          ClubId(777),
          ClubId(801),
          ClubId(802),
          intSourceClubId
        )
      )(TestDbCleanup.deleteClub)
      _ <- ZIO.foreachDiscard(
        List(
          PlayerId(199),
          pid0,
          pid1,
          pid2,
          pid3,
          PlayerId(210),
          PlayerId(211),
          PlayerId(220),
          PlayerId(221),
          PlayerId(222),
          PlayerId(223),
          PlayerId(250),
          PlayerId(251),
          PlayerId(252),
          PlayerId(253),
          PlayerId(300),
          PlayerId(301),
          PlayerId(302),
          PlayerId(303),
          PlayerId(304),
          PlayerId(999)
        )
      ) { pid =>
        PostgresClient.connectZIO(
          sql"DELETE FROM club_match_board WHERE team1_player_id = $pid OR team2_player_id = $pid".update.run()
        ) *>
          PostgresClient.connectZIO(sql"DELETE FROM player_match_ref WHERE player_id = $pid".update.run()) *>
          PostgresClient.connectZIO(sql"DELETE FROM player_snapshot WHERE player_id = $pid".update.run()) *>
          TestDbCleanup.deletePlayer(pid)
      }
      _ <- Club.upsert(club)
    } yield ()

  def seedPlayer(playerId: PlayerId): RIO[PostgresClient, Unit] =
    seedNamed(playerId, s"player_${PlayerId.unwrap(playerId)}")

  def seedNamed(playerId: PlayerId, name: String): RIO[PostgresClient, Unit] =
    Player.insertIfNew(
      Player(playerId, TestTimes.t0, Username(name), PlayerStatusCategory.Active, None, TestTimes.t0)
    ).unit

  def insertRun(criteriaId: Long, runBy: ClubId = clubId): RIO[PostgresClient, RecruitmentRunId] =
    RecruitmentRun.insert(runBy, criteriaId, RunTrigger.Cli, Times.t0, None, None, None)

  def insertCandidate(
    runId: RecruitmentRunId,
    playerId: PlayerId,
    evaluatedAt: Instant,
    outcome: CandidateOutcome,
    source: Option[CandidateSource]
  ): RIO[PostgresClient, Unit] = {
    val reason = Option.when(outcome == CandidateOutcome.Rejected)(RejectionReason.DailyMinElo)
    RecruitmentCandidate.insertIfNew(
      RecruitmentCandidate(runId, playerId, evaluatedAt, outcome, reason, errorMessage = None, source = source)
    ).unit
  }

  /** A player a source lists by name alone, as a club's member list does. */
  def byName(username: String): ListedPlayer = ListedPlayer(Username(username), playerIdOption = None)

  /** Test-side helper that calls real production code: builds a RunContext, filter chain, and loops evaluateCandidate —
    * matching what the explore loop does.
    */
  def evalCandidates(
    client: ChessComClient,
    runId: RecruitmentRunId,
    candidates: List[Username],
    criteria: RecruitmentCriteria,
    target: Int = 30
  ): RIO[ProgressDisplay & PostgresClient, List[Username]] =
    for {
      runCtx <- runContextFor(client, criteria)
      filters = RecruitmentFilters.buildFilterChain(criteria)
      revInvited <- ZIO.foldLeft(candidates)(List.empty[Username]) { case (invited, username) =>
        if (invited.size >= target) ZIO.succeed(invited)
        else
          RecruitmentFilters
            .evaluateCandidate(runId, ListedPlayer(username, None), CandidateSource.SourceClub, runCtx, filters)
            .map(foundOption => foundOption.fold(invited)(_.username :: invited))
      }
    } yield revInvited.reverse

  /** The RunContext [[evalCandidates]] builds, for a test that evaluates candidates one at a time with one run's state. */
  def runContextFor(client: ChessComClient, criteria: RecruitmentCriteria): RIO[PostgresClient, RunContext] =
    for {
      now         <- Clock.instant
      clubMatches <- client.get[ApiClubMatches](ApiClubMatches.getUrl(clubSlug))
      targetMatchIds = (clubMatches.registered.map(_.`@id`) ++ clubMatches.inProgress.map(_.`@id`)).toSet
      formerMemberIds <-
        if (criteria.excludeFormerMembers) RecruitmentApp.formerMembersOf(clubId)
        else ZIO.succeed(Set.empty[PlayerId])
      adminExcludedPlayerIds <-
        criteria.avoidAdminMinClubSize.fold(ZIO.succeed(Set.empty[PlayerId]))(
          ClubAdmin.selectPlayerIdsForSizableClubs(_, now)
        )
      discoveredOpponents <- Ref.make(Set.empty[Username])
      failedAdminSlugs    <- Ref.make(Set.empty[ClubSlug])
      fetchedAdminClubs   <- Ref.make(FetchedAdminClubs.empty)
      excludedSlugs <- ZIO.foreach(criteria.excludeClubs)(Club.selectId)
        .map(_.flatten.map(_.slug).toSet)
    } yield RunContext(
      client = client,
      criteria = criteria,
      clubId = clubId,
      clubMatchIds = targetMatchIds,
      formerMemberIds = formerMemberIds,
      adminExcludedPlayerIds = adminExcludedPlayerIds,
      excludedSlugs = excludedSlugs,
      now = now,
      discoveredOpponents = discoveredOpponents,
      failedAdminSlugs = failedAdminSlugs,
      fetchedAdminClubs = fetchedAdminClubs
    )

  /** A stored row's outcome and rejection reason, which the filter tests compare. */
  type Recorded = (CandidateOutcome, Option[RejectionReason])

  def recordedOf(row: RecruitmentCandidate): Recorded = (row.outcome, row.rejectionReason)

  val passed: Recorded = (CandidateOutcome.Deferred, None)

  def rejectedFor(reason: RejectionReason): Recorded = (CandidateOutcome.Rejected, Some(reason))

  def rejectedFromCacheFor(reason: RejectionReason): Recorded = (CandidateOutcome.RejectedFromCache, Some(reason))

  /** Run 152 of club 1, started at `TestTimes.t0`: a past run to report on, finished or not. */
  def reportedRun(completedAt: Option[Instant]): RecruitmentRun =
    RecruitmentRun(
      runId = RecruitmentRunId.wrap(152L),
      clubId = ClubId(1),
      criteriaId = 1,
      trigger = RunTrigger.Api,
      startedAt = TestTimes.t0,
      completedAt = completedAt,
      candidatesFound = 0,
      target = None,
      jobRunIdOption = None,
      countedFrom = None
    )

  def makeCriteria(
    excludeClubs: List[ClubId] = Nil,
    excludeFormerMembers: Boolean = false,
    daysSinceRejected: Option[Int] = None
  ): RecruitmentCriteria =
    RecruitmentCriteria(
      criteriaId = 0,
      minDaysSinceRegistration = None,
      daysSinceLastInvited = None,
      daysSinceRejected = daysSinceRejected,
      nationalityExclude = false,
      nationalityCountries = Nil,
      excludeClubs = excludeClubs,
      maxClubs = None,
      excludeSourceAdmins = true,
      avoidAdminMinClubSize = None,
      excludeFormerMembers = excludeFormerMembers,
      dailyMinElo = None,
      dailyMaxElo = None,
      dailyMinScoreRate = None,
      dailyMaxScoreRate = None,
      dailyMinGamesFinished = None,
      dailyMinTmGamesFinished = None,
      dailyMaxTimeoutPercent = None,
      dailyMaxTmTimeoutPercent = None,
      dailyMaxHoursPerMove = None,
      dailyMinOngoingGames = None,
      dailyMaxOngoingGames = None,
      dailyMinOngoingTeamMatches = None
    )

  /** Criteria that set only a rating band, 1500 to 1900. */
  val bandCriteria: RecruitmentCriteria =
    makeCriteria().copy(dailyMinElo = Some(Elo(1500)), dailyMaxElo = Some(Elo(1900)))

  // --- App entrypoint helpers ---

  def seedMatchWithBoard(
    matchId: ClubMatchId,
    team1ClubIdOption: Option[ClubId],
    team1PlayerIdOption: PlayerId,
    team2PlayerIdOption: PlayerId
  ): ZIO[PostgresClient, Throwable, Unit] =
    for {
      _ <- ClubMatch.upsert(
        ClubMatch(
          matchId = matchId,
          name = s"Match ${ClubMatchId.unwrap(matchId)}",
          status = ClubMatchStatus.Finished,
          timeClass = TimeClass.Daily,
          startTime = Some(TestTimes.t0),
          endTime = Some(TestTimes.t1),
          boards = 1,
          team1ClubIdOption = team1ClubIdOption,
          team1ScoreX2 = 20,
          team2ClubIdOption = None,
          team2ScoreX2 = 10,
          fetchedAt = TestTimes.t0,
          processedBodyHash = None
        )
      )
      _ <- ClubMatchBoard.insertBatch(
        List(ClubMatchBoard(matchId, 1, Some(team1PlayerIdOption), false, Some(team2PlayerIdOption), false, 2, 0))
      )
    } yield ()

  def runRecruit(
    client: ChessComClient,
    sourceClubs: List[ClubSlug] = Nil,
    target: Option[Int] = None,
    explore: Boolean = false,
    alias: String = "default",
    trigger: RunTrigger = RunTrigger.Api,
    autoConfirm: Boolean = true,
    lookbackOption: Option[Lookback] = None,
    confirmedCriteriaIdOption: Option[Long] = None
  ): ZIO[ProgressDisplay & PostgresClient, Throwable, RecruitmentRun] =
    for {
      xa      <- ZIO.service[PostgresClient]
      display <- ZIO.service[ProgressDisplay]
      result <- RecruitmentApp
        .recruit(
          clubSlug = clubSlug,
          expectedClubIdOption = None,
          alias = alias,
          target = target,
          lookbackOption = lookbackOption,
          sourceClubs = sourceClubs,
          timeLimitMinutes = None,
          explore = explore,
          trigger = trigger,
          autoConfirm = autoConfirm,
          jobRunIdOption = None,
          confirmedCriteriaIdOption = confirmedCriteriaIdOption
        )
        .provideEnvironment(ZEnvironment(client, xa, display))
    } yield result
}
