package ccas.analysis.apps.history

import java.time.Instant

import com.augustnagro.magnum.sql
import zio.{Chunk, Ref, RIO, ZIO, ZLayer}
import zio.http.*
import zio.test.{assertTrue, Spec, TestAspect, ZIOSpecDefault}

import ccas.analysis.apps.recruitment.RecruitmentTestSupport.*
import ccas.analysis.tables.*
import ccas.api.misc.enums.{ClubMatchStatus, PlayerStatusCategory, TimeClass, Title}
import ccas.api.misc.subtypes.{ClubId, ClubMatchId, ClubSlug, PlayerId, Username}
import ccas.utils.ProgressDisplay
import ccas.utils.client.{BodyStore, ChessComClient, TestChessComClientSupport}
import ccas.utils.sql.{ForcedOverlap, FreshSchemaLayer, PostgresClient, TestDbCleanup}
import ccas.utils.sql.PostgresClient.connectZIO

object TestHistorySeeding extends ZIOSpecDefault {

  override def spec: Spec[Any, Throwable] = suite("TestHistorySeeding")(
    suiteRetryUnresolvedPlayers,
    suiteSeedFromMemberMatchesNamelessSkip,
    suiteSeedFromMemberMatchesCounts
  ).provideShared(
    FreshSchemaLayer(schema = "test_history_seeding", onInit = Tables.ensureTables),
    ZLayer.succeed(ProgressDisplay.make(enabled = false))
  ) @@ TestAspect.sequential @@ TestAspect.withLiveClock

  // ==========================================================================
  // Fixtures
  // ==========================================================================

  private val matchId         = ClubMatchId(777_001)
  private val boardNum: Short = 1
  private val ourPlayerId     = PlayerId(50_001)
  private val oppPlayerId     = PlayerId(50_002)
  private val oldUsername     = Username.wrap("alice-old")
  private val newUsername     = Username.wrap("alice-new")
  private val oppUsername     = Username.wrap("bob")
  private val t0              = Instant.parse("2025-01-01T00:00:00Z")
  private val t1              = Instant.parse("2025-06-01T00:00:00Z")

  // FK order matters: `unresolved_board_player` and `history_member_query` go before the club and player helpers.
  private val clearTables: ZIO[PostgresClient, Throwable, Unit] =
    for {
      _ <- connectZIO(sql"DELETE FROM unresolved_board_player".update.run())
      _ <- connectZIO(sql"DELETE FROM history_member_query".update.run())
      _ <- TestDbCleanup.clearClub
      _ <- TestDbCleanup.clearPlayer
    } yield ()

  private def seedClubMatch: RIO[PostgresClient, Unit] =
    ClubMatch.upsert(
      ClubMatch(
        matchId = matchId,
        name = s"Match ${ClubMatchId.unwrap(matchId)}",
        status = ClubMatchStatus.Finished,
        timeClass = TimeClass.Daily,
        startTime = Some(t0),
        endTime = Some(t1),
        boards = 1,
        team1ClubIdOption = None,
        team1ScoreX2 = 10,
        team2ClubIdOption = None,
        team2ScoreX2 = 10,
        fetchedAt = t1,
        processedBodyHash = None
      )
    ).unit

  private def seedBoardRow(
    team1Pid: Option[PlayerId],
    team2Pid: Option[PlayerId]
  ): RIO[PostgresClient, Unit] =
    ClubMatchBoard.insertBatch(
      List(
        ClubMatchBoard(
          matchId = matchId,
          board = boardNum,
          team1PlayerIdOption = team1Pid,
          team1FairPlay = false,
          team2PlayerIdOption = team2Pid,
          team2FairPlay = false,
          team1ScoreX2 = 1,
          team2ScoreX2 = 1
        )
      )
    ).unit

  private def seedUnresolved(username: Username): RIO[PostgresClient, Unit] =
    UnresolvedBoardPlayer.insert(
      matchId = matchId,
      board = boardNum,
      isTeam1 = true,
      username = username,
      firstSeen = t0
    )
      .unit

  private def seedPlayer(
    playerId: PlayerId,
    username: Username,
    title: Option[Title] = None,
    since: Instant = t0
  ): RIO[PostgresClient, Unit] =
    Player.insertIfNew(
      Player(playerId, t0, username, PlayerStatusCategory.Active, title, since)
    ).unit

  private def playerRow(playerId: PlayerId): RIO[PostgresClient, Option[Player]] =
    Player.selectId(playerId)

  private def snapshotCount(playerId: PlayerId): RIO[PostgresClient, Int] =
    PlayerSnapshot.selectId(playerId).map(_.size)

  private def unresolvedCount: RIO[PostgresClient, Int] =
    UnresolvedBoardPlayer.selectAll.map(_.size)

  private def boardTeam1Pid: RIO[PostgresClient, Option[PlayerId]] =
    ClubMatchBoard.selectMatch(matchId).map(_.find(_.board == boardNum).flatMap(_.team1PlayerIdOption))

  // ==========================================================================
  // Fake HTTP client
  // ==========================================================================

  private val notFoundBody: String       = """{"code": 0, "message": "Resource \"\" not found."}"""
  private val notFoundResponse: Response = Response.json(notFoundBody).copy(status = Status.NotFound)
  // Only NotFound gets a body — other statuses (e.g. InternalServerError) ride empty since no caller relies on
  // their body shape today.
  private def errorResponse(status: Status): Response =
    if (status == Status.NotFound) notFoundResponse else Response(status = status)

  private def fakeClient(
    responses: Map[String, String],
    playerErrors: Map[String, Status] = Map.empty
  ): RIO[PostgresClient & BodyStore, ChessComClient] = {
    val routes: Routes[Any, Response] = Routes(
      Method.GET / "pub" / "player" / string("username") -> handler { (username: String, _: Request) =>
        playerErrors.get(username) match {
          case Some(status) => errorResponse(status)
          case None =>
            responses.get(s"player/$username") match {
              case Some(json) => Response.json(json)
              case None       => notFoundResponse
            }
        }
      },
      Method.GET / "pub" / "match" / long("id") / int("board") -> handler { (id: Long, board: Int, _: Request) =>
        responses.get(s"match/$id/$board") match {
          case Some(json) => Response.json(json)
          case None       => notFoundResponse
        }
      },
      Method.GET / "pub" / "match" / long("id") -> handler { (id: Long, _: Request) =>
        responses.get(s"match/$id") match {
          case Some(json) => Response.json(json)
          case None       => notFoundResponse
        }
      }
    )
    TestChessComClientSupport.fakeClient(routes)
  }

  private def runRetry(
    client: ChessComClient
  ): RIO[ProgressDisplay & PostgresClient, Int] =
    HistorySeeding.retryUnresolvedPlayers(client)

  private val matchIdL = ClubMatchId.unwrap(matchId)

  private val newPlayerJson =
    apiPlayerJson(PlayerId.unwrap(ourPlayerId), newUsername.value)

  private val boardJsonRenamed =
    apiMatchBoardJson(matchIdL, boardNum.toInt, newUsername.value, oppUsername.value)

  private val boardJsonStale =
    apiMatchBoardJson(matchIdL, boardNum.toInt, oldUsername.value, oppUsername.value)

  private val matchJsonForRecovery =
    apiDailyMatchJson(
      matchId = matchIdL,
      team1Club = "our-club",
      team2Club = "their-club",
      team1Players = List((oldUsername.value, boardNum.toInt)),
      team2Players = List((oppUsername.value, boardNum.toInt))
    )

  // ==========================================================================
  // Tests
  // ==========================================================================

  private def suiteRetryUnresolvedPlayers = suite("retryUnresolvedPlayers")(
    test("404 + opposing side resolved in DB + board shows new username → DB-first recovery resolves the row") {
      val responses = Map(
        s"player/${newUsername.value}"       -> newPlayerJson,
        s"match/$matchIdL/${boardNum.toInt}" -> boardJsonRenamed
      )
      for {
        _          <- clearTables
        _          <- seedClubMatch
        _          <- seedPlayer(oppPlayerId, oppUsername)
        _          <- seedBoardRow(team1Pid = None, team2Pid = Some(oppPlayerId))
        _          <- seedUnresolved(oldUsername)
        client     <- fakeClient(responses = responses, playerErrors = Map(oldUsername.value -> Status.NotFound))
        resolved   <- runRetry(client)
        unresolved <- unresolvedCount
        team1Pid   <- boardTeam1Pid
        snaps      <- snapshotCount(ourPlayerId)
      } yield assertTrue(
        resolved == 1,
        unresolved == 0,
        team1Pid.contains(ourPlayerId),
        snaps == 0 // fresh player discovered via recovery → no fabricated snapshot
      )
    },
    test("404 + player already in DB under stale username → archive-and-update writes exactly one snapshot") {
      val responses = Map(
        s"player/${newUsername.value}"       -> newPlayerJson,
        s"match/$matchIdL/${boardNum.toInt}" -> boardJsonRenamed
      )
      for {
        _      <- clearTables
        _      <- seedClubMatch
        _      <- seedPlayer(oppPlayerId, oppUsername)
        _      <- seedPlayer(ourPlayerId, oldUsername) // known with old username
        _      <- seedBoardRow(team1Pid = None, team2Pid = Some(oppPlayerId))
        _      <- seedUnresolved(oldUsername)
        client <- fakeClient(responses = responses, playerErrors = Map(oldUsername.value -> Status.NotFound))
        // First retry: does the recovery + archive-and-update
        _           <- runRetry(client)
        snapsAfter1 <- snapshotCount(ourPlayerId)
        playerAfter <- playerRow(ourPlayerId)
        // Reinsert unresolved row and retry again to verify PK-dedup (snapshot count stays at 1)
        _           <- seedUnresolved(newUsername) // now the username on the row is current
        _           <- runRetry(client)
        snapsAfter2 <- snapshotCount(ourPlayerId)
      } yield assertTrue(
        snapsAfter1 == 1,
        snapsAfter2 == 1,
        playerAfter.exists(_.username == newUsername)
      )
    },
    test("404 + both sides unresolved, match endpoint identifies opposing → recovery via match-endpoint fallback") {
      val responses = Map(
        s"player/${newUsername.value}"       -> newPlayerJson,
        s"match/$matchIdL/${boardNum.toInt}" -> boardJsonRenamed,
        s"match/$matchIdL"                   -> matchJsonForRecovery
      )
      for {
        _          <- clearTables
        _          <- seedClubMatch
        _          <- seedBoardRow(team1Pid = None, team2Pid = None) // both sides unresolved
        _          <- seedUnresolved(oldUsername)
        client     <- fakeClient(responses = responses, playerErrors = Map(oldUsername.value -> Status.NotFound))
        resolved   <- runRetry(client)
        unresolved <- unresolvedCount
        team1Pid   <- boardTeam1Pid
      } yield assertTrue(
        resolved == 1,
        unresolved == 0,
        team1Pid.contains(ourPlayerId)
      )
    },
    test("404 + board endpoint cached with stale username → row persists, no loop") {
      val responses = Map(
        s"match/$matchIdL/${boardNum.toInt}" -> boardJsonStale,
        s"match/$matchIdL"                   -> matchJsonForRecovery
      )
      for {
        _          <- clearTables
        _          <- seedClubMatch
        _          <- seedPlayer(oppPlayerId, oppUsername)
        _          <- seedBoardRow(team1Pid = None, team2Pid = Some(oppPlayerId))
        _          <- seedUnresolved(oldUsername)
        client     <- fakeClient(responses = responses, playerErrors = Map(oldUsername.value -> Status.NotFound))
        resolved   <- runRetry(client)
        unresolved <- unresolvedCount
        team1Pid   <- boardTeam1Pid
      } yield assertTrue(
        resolved == 0,
        unresolved == 1,
        team1Pid.isEmpty
      )
    },
    test("Non-404 error on happy-path fetch → no recovery attempted, row persists") {
      for {
        _ <- clearTables
        _ <- seedClubMatch
        _ <- seedBoardRow(team1Pid = None, team2Pid = None)
        _ <- seedUnresolved(oldUsername)
        client <- fakeClient(
          responses = Map.empty,
          playerErrors = Map(oldUsername.value -> Status.InternalServerError)
        )
        resolved   <- runRetry(client)
        unresolved <- unresolvedCount
      } yield assertTrue(
        resolved == 0,
        unresolved == 1
      )
    },
    test("Happy path: stale username still valid on API + player row has different title → snapshot of prior state") {
      // Player in DB had title FM, API now returns no title. Happy-path fetch succeeds (no 404).
      val happyPlayerJson =
        apiPlayerJson(PlayerId.unwrap(ourPlayerId), oldUsername.value) // status=basic, no title
      val responses = Map(s"player/${oldUsername.value}" -> happyPlayerJson)
      for {
        _      <- clearTables
        _      <- seedClubMatch
        _      <- seedPlayer(playerId = ourPlayerId, username = oldUsername, title = Some(Title.FM))
        _      <- seedBoardRow(team1Pid = None, team2Pid = None)
        _      <- seedUnresolved(oldUsername)
        client <- fakeClient(responses)
        _      <- runRetry(client)
        snaps  <- snapshotCount(ourPlayerId)
        player <- playerRow(ourPlayerId)
      } yield assertTrue(
        snaps == 1,
        player.exists(_.title.isEmpty)
      )
    },
    test("a player found while another run writes their board back without one is linked once it has") {
      for {
        _       <- clearTables *> seedClubMatch *> seedPlayer(oppPlayerId, oppUsername)
        _       <- seedBoardRow(team1Pid = None, team2Pid = Some(oppPlayerId)) *> seedUnresolved(newUsername)
        client  <- fakeClient(responses = Map(s"player/${newUsername.value}" -> newPlayerJson))
        display <- ZIO.service[ProgressDisplay]
        _ <- ForcedOverlap.run(
          first = ClubMatch.selectFetchedAtForUpdate(matchId) *> ClubMatchBoard.deleteBoards(matchId, List(boardNum)) *>
            seedBoardRow(team1Pid = None, team2Pid = Some(oppPlayerId)).orDie,
          second = runRetry(client).provideSomeEnvironment[PostgresClient](_.add[ProgressDisplay](display)).orDie
        )
        team1Pid   <- boardTeam1Pid
        unresolved <- unresolvedCount
      } yield assertTrue(team1Pid.contains(ourPlayerId), unresolved == 0)
    },
    test("a retry doesn't deadlock with a run saving the same player on the same match") {
      for {
        _       <- clearTables *> seedClubMatch *> seedPlayer(ourPlayerId, oldUsername)
        _       <- seedBoardRow(team1Pid = None, team2Pid = None) *> seedUnresolved(newUsername)
        client  <- fakeClient(responses = Map(s"player/${newUsername.value}" -> newPlayerJson))
        display <- ZIO.service[ProgressDisplay]
        _ <- ForcedOverlap.runOn(
          first = ClubMatch.selectFetchedAtForUpdate(matchId),
          second = runRetry(client).provideSomeEnvironment[PostgresClient](_.add[ProgressDisplay](display)).orDie,
          // Needs the player's row, which the retry has just updated.
          firstGoesOn = ClubMatchBoard.deleteBoards(matchId, List(boardNum)) *>
            seedBoardRow(team1Pid = Some(ourPlayerId), team2Pid = None).orDie
        )
        team1Pid   <- boardTeam1Pid
        player     <- playerRow(ourPlayerId)
        unresolved <- unresolvedCount
      } yield assertTrue(
        team1Pid.contains(ourPlayerId),
        player.exists(_.username == newUsername),
        unresolved == 0
      )
    },
    test("an entry whose board has gained a player since is dropped, keeping that player and counting nothing") {
      for {
        _          <- clearTables *> seedClubMatch *> seedPlayer(oppPlayerId, oppUsername)
        _          <- seedBoardRow(team1Pid = Some(oppPlayerId), team2Pid = None) *> seedUnresolved(newUsername)
        client     <- fakeClient(responses = Map(s"player/${newUsername.value}" -> newPlayerJson))
        resolved   <- runRetry(client)
        team1Pid   <- boardTeam1Pid
        unresolved <- unresolvedCount
      } yield assertTrue(resolved == 0, team1Pid.contains(oppPlayerId), unresolved == 0)
    }
  )

  // ==========================================================================
  // Suite: seedFromMemberMatches skips a member holding no name
  //
  // Regression for issue #22, restated for `player_name` (#254): the names come from what members hold now, so a
  // member holding no name is never queried under the name it still stores, which now answers for another player.
  // ==========================================================================

  private def suiteSeedFromMemberMatchesNamelessSkip = suite("seedFromMemberMatches skips a member holding no name")(
    test("member holding no name skipped: no fetch under the name it lost") {
      val clubId         = ClubId(900_500)
      val clubSlug       = ClubSlug("nameless-test-club")
      val activePid      = PlayerId(900_001)
      val namelessPid    = PlayerId(900_002)
      val takerPid       = PlayerId(900_003)
      val activeUsername = Username("active-member")
      val lostUsername   = Username("lost-member")

      val members = List(
        ClubMember.joined(clubId = clubId, playerId = activePid, since = t0),
        ClubMember.joined(clubId = clubId, playerId = namelessPid, since = t0)
      )
      val activePlayer = Player(activePid, t0, activeUsername, PlayerStatusCategory.Active, None, t0)
      val nameless     = Player(namelessPid, t0, lostUsername, PlayerStatusCategory.Active, None, t0)
      val taker        = Player(takerPid, t0, lostUsername, PlayerStatusCategory.Active, None, t0)

      // Request-counting fake: records every URL path. The /pub/player/$user/matches route is the only one
      // seedFromMemberMatches actually fans out across; serve an empty list so seeding completes cleanly.
      for {
        _           <- clearTables
        _           <- Club.upsert(Club(clubId, t0, clubSlug, "Nameless test", None, None, None, None))
        _           <- Player.writeBatch(inserted = List(activePlayer, nameless), updated = Nil)
        _           <- Player.insertIfNew(taker)
        _           <- ClubMember.insertBatch(members)
        memberNames <- PlayerName.selectCurrentNames(members.map(_.playerId))
        progressRef <- Ref.make(HistoryUtils.MemberSeedResult.empty)
        requested   <- Ref.make(Chunk.empty[String])
        routes: Routes[Any, Response] = Routes(
          Method.GET / "pub" / "player" / string("username") / "matches" -> handler { (username: String, _: Request) =>
            requested.update(_ :+ username).as(Response.json(emptyPlayerMatchesJson))
          },
          Method.GET / "pub" / "player" / string("username") -> handler { (username: String, _: Request) =>
            requested.update(_ :+ s"player:$username").as(notFoundResponse)
          }
        )
        client <- TestChessComClientSupport.fakeClient(routes)
        _ <- HistorySeeding.seedFromMemberMatches(
          client = client,
          clubId = clubId,
          clubSlug = clubSlug,
          memberIds = members.map(_.playerId).toSet,
          queriedIds = Set.empty,
          memberNames = memberNames,
          excludeMatchIds = Set.empty,
          progress = progressRef
        )
        fetchedUsernames <- requested.get
      } yield assertTrue(
        fetchedUsernames.contains(activeUsername.value),
        !fetchedUsernames.exists(_.contains(lostUsername.value))
      )
    }
  )

  private def suiteSeedFromMemberMatchesCounts = suite("seedFromMemberMatches counts its members")(
    test("a member whose match list fails is counted as failed, and one queried by an earlier run as skipped") {
      val clubId   = ClubId(900_600)
      val clubSlug = ClubSlug("counted-test-club")
      val fine     = Player(PlayerId(900_011), t0, Username("fine-member"), PlayerStatusCategory.Active, None, t0)
      val broken   = Player(PlayerId(900_012), t0, Username("broken-member"), PlayerStatusCategory.Active, None, t0)
      val earlier  = Player(PlayerId(900_013), t0, Username("earlier-member"), PlayerStatusCategory.Active, None, t0)
      val members =
        List(fine, broken, earlier).map(p => ClubMember.joined(clubId = clubId, playerId = p.playerId, since = t0))
      val routes: Routes[Any, Response] = Routes(
        Method.GET / "pub" / "player" / string("username") / "matches" -> handler { (username: String, _: Request) =>
          if (username == broken.username.value) { Response.status(Status.InternalServerError) }
          else { Response.json(emptyPlayerMatchesJson) }
        }
      )
      for {
        _           <- clearTables
        _           <- Club.upsert(Club(clubId, t0, clubSlug, "Counted test", None, None, None, None))
        _           <- Player.writeBatch(inserted = List(fine, broken, earlier), updated = Nil)
        _           <- ClubMember.insertBatch(members)
        memberNames <- PlayerName.selectCurrentNames(members.map(_.playerId))
        progressRef <- Ref.make(HistoryUtils.MemberSeedResult.empty)
        client      <- TestChessComClientSupport.fakeClient(routes)
        result <- HistorySeeding.seedFromMemberMatches(
          client = client,
          clubId = clubId,
          clubSlug = clubSlug,
          memberIds = members.map(_.playerId).toSet,
          queriedIds = Set(earlier.playerId),
          memberNames = memberNames,
          excludeMatchIds = Set.empty,
          progress = progressRef
        )
      } yield assertTrue(result == HistoryUtils.MemberSeedResult(seeded = 0, queried = 1, failed = 1, skipped = 1))
    }
  )
}
