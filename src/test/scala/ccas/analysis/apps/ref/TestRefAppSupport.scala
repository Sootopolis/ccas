package ccas.analysis.apps.ref

import java.time.{Instant, LocalDateTime, ZoneOffset}

import com.augustnagro.magnum.sql
import zio.{LogLevel, Ref, RIO, Scope, UIO, ZIO, ZLayer}
import zio.http.*
import zio.test.ZTestLogger

import ccas.analysis.apps.recruitment.RecruitmentTestSupport.{apiClubJson, apiDailyMatchJson, apiPlayerClubsJson}
import ccas.analysis.tables.*
import ccas.api.misc.enums.PlayerStatusCategory.Active
import ccas.api.misc.subtypes.{ClubId, ClubSlug, PlayerId, Username}
import ccas.utils.ProgressDisplay
import ccas.utils.client.{BodyStore, ChessComClient, TestChessComClientSupport}
import ccas.utils.sql.{PostgresClient, TestDbCleanup}
import ccas.utils.sql.DbCodecs.given
import ccas.utils.sql.PostgresClient.connectZIO

object TestRefAppSupport {

  // --- Timestamps ---

  val t0: Instant = LocalDateTime.of(2025, 6, 1, 0, 0).toInstant(ZoneOffset.UTC)

  // --- IDs ---

  val pid0: PlayerId = PlayerId(300)
  val pid1: PlayerId = PlayerId(301)
  val pid2: PlayerId = PlayerId(302)

  /** An account no test has on record, for a name that has passed to someone else. */
  val strangerId: PlayerId = PlayerId(303)

  val clubId0: ClubId     = ClubId(700)
  val clubId1: ClubId     = ClubId(701)
  val clubSlug0: ClubSlug = ClubSlug("our-club")
  val clubSlug1: ClubSlug = ClubSlug("other-club")

  /** A club that no test starts with, for one that turns up under another's name. */
  val takerClubId: ClubId = ClubId(702)

  val matchId1 = 9001L
  val matchId2 = 9002L

  // --- JSON builders ---

  def apiPlayerMatchesJson(finished: List[(Long, Option[Int])]): String = {
    val items = finished.map { (matchId, boardOption) =>
      val boardField = boardOption.fold("")(b => s""", "board": "https://api.chess.com/pub/match/$matchId/$b"""")
      s"""{
        "name": "Match $matchId",
        "url": "https://www.chess.com/club/matches/$matchId",
        "@id": "https://api.chess.com/pub/match/$matchId",
        "club": "https://api.chess.com/pub/club/some-club"$boardField
      }"""
    }
    s"""{"finished": [${items.mkString(",")}], "in_progress": [], "registered": []}"""
  }

  def apiClubMatchesJson(finishedIds: List[Long]): String = {
    val items = finishedIds.map { matchId =>
      s"""{
        "name": "Match $matchId",
        "@id": "https://api.chess.com/pub/match/$matchId",
        "opponent": "https://api.chess.com/pub/club/opponent-club",
        "time_class": "daily",
        "start_time": ${t0.getEpochSecond},
        "result": "win"
      }"""
    }
    s"""{"finished": [${items.mkString(",")}], "in_progress": [], "registered": []}"""
  }

  def apiPlayerTournamentsJson(finished: List[(String, Int)]): String = {
    val items = finished.map { (slug, totalPlayers) =>
      s"""{
        "url": "https://www.chess.com/tournament/$slug",
        "@id": "https://api.chess.com/pub/tournament/$slug",
        "wins": 1, "losses": 0, "draws": 0,
        "points_awarded": 1.0, "placement": 1, "status": "eliminated", "total_players": $totalPlayers
      }"""
    }
    s"""{"finished": [${items.mkString(",")}], "in_progress": [], "registered": []}"""
  }

  def apiTournamentRoundJson(players: List[String]): String = {
    val items = players.map(u => s"""{"username": "$u"}""")
    s"""{"groups": [], "players": [${items.mkString(",")}]}"""
  }

  val emptyPlayerMatchesJson     = """{"finished": [], "in_progress": [], "registered": []}"""
  val emptyPlayerTournamentsJson = """{"finished": [], "in_progress": [], "registered": []}"""
  val emptyClubMatchesJson       = """{"finished": [], "in_progress": [], "registered": []}"""

  /** Canonical Chess.com 404 body: matches `HttpStatusException.classify`'s `not found."` substring,
    * stamps as `ReportedNotFound` at the throw site. Wire shape mirrors prod, e.g.
    * `reportedNotFoundBody("Player", "alice")` → `{"code": 0, "message": "Player \"alice\" not found."}`.
    */
  def reportedNotFoundBody(kind: String, id: String): String =
    s"""{"code": 0, "message": "$kind \\"$id\\" not found."}"""

  /** Transient Chess.com 404 body (code 3024 / "internal error"): does NOT trigger `ReportedNotFound`;
    * stays as base `HttpStatusException`, so callers handling it route the failure to `RefSkipReason.ApiError`
    * rather than `NotFound` (issue #3).
    */
  val transientInternalErrorBody: String =
    """{"code": 3024, "message": "An internal error has occurred. Please contact admin."}"""

  // --- The fake's responses, by path ---

  def matchPage(matchId: Long, players: String*): (String, String) =
    s"match/$matchId" -> apiDailyMatchJson(
      matchId = matchId,
      team1Club = "our-club",
      team2Club = "other-club",
      team1Players = players.toList.map(_ -> 3),
      team2Players = List(("opponent1", 1))
    )

  def roundPage(slug: String, players: String*): (String, String) =
    s"tournament/$slug/1" -> apiTournamentRoundJson(players.toList)

  def matchList(username: String, matchIds: Long*): (String, String) =
    s"player/$username/matches" -> apiPlayerMatchesJson(matchIds.toList.map(_ -> Some(3)))

  def tournamentList(username: String, slugs: String*): (String, String) =
    s"player/$username/tournaments" -> apiPlayerTournamentsJson(slugs.toList.map(_ -> 5))

  /** The profile `username` answers with, when it isn't that of the seeded player of that name. */
  def profile(username: String, playerId: PlayerId): (String, String) =
    s"player/$username" -> apiPlayerJson(username, PlayerId.unwrap(playerId))

  // --- Fake client ---

  def fakeChessComClient(
    responses: Map[String, String],
    failures: Set[String] = Set.empty,
    notFound: Map[String, String] = Map.empty
  ): RIO[PostgresClient & BodyStore, ChessComClient] =
    TestChessComClientSupport.fakeClient(routes = refRoutes(responses, failures, notFound), maxInFlight = 5)

  /** [[fakeChessComClient]], with the path of every request made, in order. */
  def recordingChessComClient(
    responses: Map[String, String],
    notFound: Map[String, String]
  ): RIO[PostgresClient & BodyStore, (ChessComClient, Ref[List[String]])] =
    TestChessComClientSupport.recordingClient(refRoutes(responses, Set.empty, notFound))

  /** A client that serves `responses` normally but fails the requests matching `isDown` with a DNS error. Lets a test
    * exercise the outage reaching a deeper fetch (e.g. a served match-listing whose per-match fetch is down).
    */
  def chessComClientWithOutage(
    responses: Map[String, String],
    isDown: Request => Boolean,
    failures: Set[String] = Set.empty,
    notFound: Map[String, String] = Map.empty
  ): RIO[Scope & PostgresClient & BodyStore, ChessComClient] =
    TestChessComClientSupport.clientWithOutage(refRoutes(responses, failures, notFound), isDown)

  private def refRoutes(
    responses: Map[String, String],
    failures: Set[String],
    notFound: Map[String, String]
  ): Routes[Any, Response] = {
    def maybeNotFound(key: String): Option[Response] =
      notFound.get(key).map(body => Response.json(body).copy(status = Status.NotFound))
    def answer(key: String)(default: => Response): Response =
      maybeNotFound(key).orElse(responses.get(key).map(Response.json(_))).getOrElse(default)
    def missing(kind: String, id: String): Response =
      Response.json(reportedNotFoundBody(kind, id)).copy(status = Status.NotFound)
    Routes(
      Method.GET / "pub" / "player" / string("username") / "tournaments" -> handler { (username: String, _: Request) =>
        if (failures.contains(username)) Response(status = Status.InternalServerError)
        else answer(s"player/$username/tournaments")(Response.json(emptyPlayerTournamentsJson))
      },
      Method.GET / "pub" / "player" / string("username") / "matches" -> handler { (username: String, _: Request) =>
        if (failures.contains(username)) Response(status = Status.InternalServerError)
        else answer(s"player/$username/matches")(Response.json(emptyPlayerMatchesJson))
      },
      Method.GET / "pub" / "player" / string("username") / "clubs" -> handler { (username: String, _: Request) =>
        responses.get(s"player/$username/clubs").fold(Response.json(apiPlayerClubsJson(Nil)))(Response.json(_))
      },
      Method.GET / "pub" / "player" / string("username") -> handler { (username: String, _: Request) =>
        if (failures.contains(username)) Response(status = Status.InternalServerError)
        else
          answer(s"player/$username") {
            val pid = playerIdByUsername.getOrElse(username.toLowerCase, 0L)
            Response.json(apiPlayerJson(username, pid))
          }
      },
      Method.GET / "pub" / "club" / string("club") / "matches" -> handler { (clubName: String, _: Request) =>
        answer(s"club/$clubName/matches")(Response.json(emptyClubMatchesJson))
      },
      Method.GET / "pub" / "club" / string("club") -> handler { (clubName: String, _: Request) =>
        if (failures.contains(clubName)) { Response(status = Status.InternalServerError) }
        else {
          answer(s"club/$clubName") {
            seededClubProfiles.get(clubName).fold(missing("Club", clubName))(Response.json(_))
          }
        }
      },
      Method.GET / "pub" / "match" / long("matchId") -> handler { (matchId: Long, _: Request) =>
        answer(s"match/$matchId")(missing("Resource", ""))
      },
      Method.GET / "pub" / "tournament" / string("slug") / int("round") -> handler {
        (slug: String, round: Int, _: Request) => answer(s"tournament/$slug/$round")(missing("Resource", ""))
      }
    )
  }

  // --- DB helpers ---

  private val playerIdByUsername: Map[String, Long] = Map(
    "alice"   -> PlayerId.unwrap(pid0),
    "alice-2" -> PlayerId.unwrap(pid0), // alice after a rename
    "bob"     -> PlayerId.unwrap(pid1),
    "bob-2"   -> PlayerId.unwrap(pid1),
    "charlie" -> PlayerId.unwrap(pid2)
  )

  private val seededClubProfiles: Map[String, String] =
    List(clubSlug0 -> clubId0, clubSlug1 -> clubId1).map { (slug, clubId) =>
      slug.value -> apiClubJson(ClubId.unwrap(clubId), slug.value)
    }.toMap

  private def apiPlayerJson(username: String, playerId: Long): String =
    s"""{"player_id":$playerId,"username":"$username","country":"https://api.chess.com/pub/country/XX",
       |"status":"premium","joined":1000000000,"last_online":1000000000,"followers":0,"is_streamer":false,"verified":false}""".stripMargin

  private val testPlayerIds = List(pid0, pid1, pid2)
  private val testClubIds   = List(clubId0, clubId1, takerClubId)

  def seedDb: RIO[PostgresClient, Unit] =
    for {
      // Clean in FK-safe order
      _ <- connectZIO(sql"DELETE FROM api_fetch_failure".update.run())
      _ <- connectZIO(sql"DELETE FROM api_response_cache".update.run())
      _ <- connectZIO(sql"DELETE FROM api_response_body".update.run())
      _ <- connectZIO(sql"DELETE FROM player_ref_skip".update.run())
      _ <- connectZIO(sql"DELETE FROM club_ref_skip".update.run())
      _ <- connectZIO(sql"DELETE FROM player_match_ref".update.run())
      _ <- connectZIO(sql"DELETE FROM player_tournament_ref".update.run())
      _ <- connectZIO(sql"DELETE FROM club_match_ref".update.run())
      _ <- connectZIO(sql"DELETE FROM club_admin".update.run())
      _ <- ZIO.foreachDiscard(testPlayerIds) { pid =>
        connectZIO(sql"DELETE FROM player_snapshot WHERE player_id = $pid".update.run())
      }
      _ <- ZIO.foreachDiscard(testPlayerIds)(TestDbCleanup.deletePlayer)
      _ <- ZIO.foreachDiscard(testClubIds)(TestDbCleanup.deleteClub)
      // Insert test data
      _ <- Player.insertIfNew(Player(pid0, t0, Username("alice"), Active, None, t0))
      _ <- Player.insertIfNew(Player(pid1, t0, Username("bob"), Active, None, t0))
      _ <- Player.insertIfNew(Player(pid2, t0, Username("charlie"), Active, None, t0))
      _ <- Club.upsert(Club(clubId0, t0, clubSlug0, "Club 0", None, None, None, None))
      _ <- Club.upsert(Club(clubId1, t0, clubSlug1, "Club 1", None, None, None, None))
      // Names held since long before a test backdates a skip, so that the skip was made under them.
      _ <- connectZIO(sql"UPDATE player_name SET since = $t0 WHERE player_id = ANY($testPlayerIds)".update.run())
      _ <- connectZIO(sql"UPDATE club_name SET since = $t0 WHERE club_id = ANY($testClubIds)".update.run())
    } yield ()

  /** The warnings logged so far, under a test's own `ZTestLogger.default`. */
  val loggedWarnings: UIO[List[String]] =
    ZTestLogger.logOutput.map(_.filter(_.logLevel == LogLevel.Warning).map(_.message().trim).toList)

  def runPopulate(
    client: ChessComClient,
    forceSkipped: Boolean,
    upgradeRefs: Boolean
  ): RIO[Scope & PostgresClient, Unit] =
    RefApp
      .populate(forceSkipped = forceSkipped, upgradeRefs = upgradeRefs)
      .provideSomeLayer(ZLayer.succeed(client) ++ ZLayer.succeed(ProgressDisplay.make(enabled = false)))
}
