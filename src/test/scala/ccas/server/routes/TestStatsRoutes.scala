package ccas.server.routes

import java.time.{Duration, Instant}

import zio.{RIO, Scope, Task, ZIO}
import zio.http.*
import zio.json.DecoderOps
import zio.test.{assertTrue, Spec, TestAspect, TestClock, ZIOSpecDefault, ZTestLogger}

import ccas.analysis.apps.{ClubQuery, ClubResolution, NamedClub}
import ccas.analysis.apps.stats.StatsAnswer
import ccas.analysis.tables.*
import ccas.api.misc.enums.{BoardGameWinner, ClubMatchStatus, PlayerStatusCategory, TimeClass}
import ccas.api.misc.subtypes.{ClubId, ClubMatchId, ClubSlug, PlayerId, Username}
import ccas.server.ServerTables
import ccas.utils.client.{ChessComClient, TestChessComClientSupport}
import ccas.utils.errors.ErrorResponse
import ccas.utils.sql.{FreshSchemaLayer, PostgresClient}

object TestStatsRoutes extends ZIOSpecDefault {

  private val t0          = Instant.parse("2026-01-01T00:00:00Z")
  private val now         = Instant.parse("2026-06-01T00:00:00Z")
  private val club        = NamedClub(ClubId(1), ClubSlug("team-alpha"))
  private val opponent    = NamedClub(ClubId(2), ClubSlug("opponent"))
  private val renamedId   = ClubId(3)
  private val renamedFrom = ClubSlug("renamed-from")
  private val alice       = PlayerId(11L)
  private val bob         = PlayerId(12L)

  private val byName = ClubQuery.BySlug(club.slug)

  override def spec: Spec[Any, Throwable] = (suite("TestStatsRoutes")(
    testPeriodAndAllTime,
    testUnmanagedRefused,
    testBadPeriodsRefused,
    testRepeatedDateRefused,
    testPeriodCheckedBeforeClub,
    testUnknownClub
  ) @@ TestAspect.before(TestClock.setTime(now))).provideShared(
    FreshSchemaLayer(
      schema = "test_stats_routes",
      onInit = ServerTables.ensureTables *> seed
    ),
    TestChessComClientSupport.dummyLayer,
    ZTestLogger.default,
    Scope.default
  ) @@ TestAspect.sequential

  // Alice won on the managed club's board in a match that ended in January, and Bob in one that ended in March.
  private def seed: RIO[PostgresClient, Unit] =
    for {
      _ <- ZIO.foreachDiscard(List(club, opponent)) { c =>
        Club.upsert(Club(c.clubId, t0, c.slug, c.slug.value, None, None, None, None))
      }
      _ <- ManagedClub.markManaged(club.clubId, t0)
      // Leaves `renamedFrom` a former name, which only `club_name` still knows.
      _ <- ZIO.foreachDiscard(List(renamedFrom, ClubSlug("renamed-to"))) { slug =>
        Club.upsert(Club(renamedId, t0, slug, "Renamed Club", None, None, None, None))
      }
      _ <- wonBoard(ClubMatchId(101L), alice, "alice", endTime = Instant.parse("2026-01-20T00:00:00Z"))
      _ <- wonBoard(ClubMatchId(102L), bob, "bob", endTime = Instant.parse("2026-03-20T00:00:00Z"))
    } yield ()

  private def wonBoard(
    matchId: ClubMatchId,
    playerId: PlayerId,
    username: String,
    endTime: Instant
  ): RIO[PostgresClient, Unit] =
    for {
      _ <- Player.insertIfNew(Player(playerId, t0, Username(username), PlayerStatusCategory.Active, None, t0))
      _ <- ClubMatch.upsert(
        ClubMatch(
          matchId = matchId,
          name = s"Match $matchId",
          status = ClubMatchStatus.Finished,
          timeClass = TimeClass.Daily,
          startTime = Some(endTime.minus(Duration.ofDays(5))),
          endTime = Some(endTime),
          boards = 1,
          team1ClubIdOption = Some(club.clubId),
          team1ScoreX2 = 2,
          team2ClubIdOption = Some(opponent.clubId),
          team2ScoreX2 = 0,
          fetchedAt = endTime,
          processedBodyHash = None
        )
      )
      _ <- ClubMatchBoard.insertBatch(List(ClubMatchBoard(matchId, 1, Some(playerId), false, None, false, 2, 0)))
      _ <- ClubMatchGame.insertBatch(
        List(ClubMatchGame(matchId, 1, true, None, None, None, Some(BoardGameWinner.Team1), None, None, None))
      )
    } yield ()

  private def get(path: String): RIO[Scope & ChessComClient & PostgresClient, Response] =
    ZIO
      .fromEither(URL.decode(path))
      .flatMap(url => StatsRoutes.routes.runZIO(Request(method = Method.GET, url = url)))

  private[routes] def ask(
    query: ClubQuery,
    since: Option[String],
    until: Option[String]
  ): RIO[Scope & ChessComClient & PostgresClient, Response] =
    get(StatsRoutes.path(query, since, until))

  private[routes] def result(response: Response): Task[ClubResult[StatsAnswer]] =
    response.body.asString.flatMap { body =>
      ZIO
        .fromEither(body.fromJson[ClubResult[StatsAnswer]])
        .mapError(message => new IllegalStateException(s"${response.status}: $message"))
    }

  private def error(response: Response): Task[String] =
    response.body.asString.map(body => body.fromJson[ErrorResponse].fold(_ => body, _.error))

  private def testPeriodAndAllTime =
    test("GET /api/stats returns each player's figures for a period, and all-time without one") {
      for {
        allTime <- ask(byName, None, None).flatMap(result)
        january <- ask(byName, Some("2026-01-01"), Some("2026-02-01T00:00:00Z")).flatMap(result)
      } yield assertTrue(
        allTime.resolution == ClubResolution.Known(club),
        allTime.resultOption.exists(_.contributions.map(_.displayName) == List("alice", "bob")),
        january.resultOption.exists(
          _.contributions.map(mc => (mc.displayName, mc.raw.games, mc.raw.wins)) == List(("alice", 1, 1))
        )
      )
    }

  private def testUnmanagedRefused = test("GET /api/stats refuses a club that is not managed") {
    for {
      response <- ask(ClubQuery.BySlug(opponent.slug), None, None)
      message  <- error(response)
    } yield assertTrue(
      response.status == Status.Conflict,
      message == "Club opponent is not managed; add it with 'ccas club add opponent'"
    )
  }

  // A blank date is what an unset shell variable sends: refused, not read as all-time.
  private def testBadPeriodsRefused =
    test("GET /api/stats refuses a half-given or blank period, a bad date, and a period ending within 12 hours") {
      val asked = List(
        (Some("2026-01-01"), None),
        (None, Some("2026-02-01")),
        (Some(""), Some("")),
        (Some("not-a-date"), Some("2026-02-01")),
        (Some("2026-01-01"), Some("2026-05-31T12:00:01Z"))
      )
      ZIO.foreach(asked) { case (since, until) => ask(byName, since, until).map(_.status) }.map { statuses =>
        assertTrue(statuses == asked.map(_ => Status.BadRequest))
      }
    }

  private def testRepeatedDateRefused = test("GET /api/stats refuses a repeated since or until") {
    val path = StatsRoutes.path(byName, Some("2026-01-01"), Some("2026-02-01"))
    for {
      since <- get(s"$path&since=2026-01-15")
      until <- get(s"$path&until=2026-03-01")
    } yield assertTrue(since.status == Status.BadRequest, until.status == Status.BadRequest)
  }

  // Resolving a former name asks Chess.com who holds it now; the dummy client fails, which the resolver logs.
  private def testPeriodCheckedBeforeClub =
    test("GET /api/stats refuses a bad period before it resolves the club, so Chess.com is not asked") {
      val formerName   = ClubQuery.BySlug(renamedFrom)
      val upstreamAsks = ZTestLogger.logOutput.map(_.count(_.message().contains("Upstream check")))
      for {
        before   <- upstreamAsks
        refused  <- ask(formerName, Some("2026-01-01"), None)
        afterBad <- upstreamAsks
        _        <- ask(formerName, None, None)
        afterAny <- upstreamAsks
      } yield assertTrue(refused.status == Status.BadRequest, afterBad == before, afterAny == before + 1)
    }

  private def testUnknownClub = test("GET /api/stats for a club never ingested answers not_local, with no figures") {
    val query = ClubQuery.BySlug(ClubSlug("nowhere"))
    ask(query, None, None).flatMap(result).map { answered =>
      assertTrue(answered.resolution == ClubResolution.NotLocal(query), answered.resultOption.isEmpty)
    }
  }
}
